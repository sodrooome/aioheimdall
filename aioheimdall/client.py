"""
aioheimdall, an asynchronous port of Gojek/heimdall which previously written in Go.
Using standard library only (avoid excessive dependencies) and it must requires Python 3.10+
"""

from __future__ import annotations
import asyncio
import gzip
import json
import logging
import random
import ssl
import time
import zlib
import inspect
from collections import deque
from dataclasses import dataclass, field
from typing import (
    Any,
    Awaitable,
    Callable,
    Iterable,
    Mapping,
    Optional,
    Protocol,
    Union,
)
from urllib.parse import SplitResult, urljoin, urlsplit

__version__ = "0.1.0"

__all__ = [
    "Request",
    "Response",
    "Headers",
    "ConstantBackoff",
    "ExponentialBackoff",
    "Retrier",
    "RetrierFunc",
    "NoRetrier",
    "Plugin",
    "RequestLogger",
    "Transport",
    "HeimdallError",
    "ServerError",
    "RequestTimeoutError",
    "ProtocolError",
    "TooManyRedirects",
    "CircuitOpenError",
    "MaxConcurrencyError",
    "HystrixTimeoutError",
    "HTTPClient",
    "HystrixClient",
    "HystrixConfig",
]

HTTP_STATUS_CODES_REDIRECT = (301, 302, 303, 307, 308)
HTTP_CLIENT_BODY = Union[bytes, str, dict, list, None]

log = logging.getLogger("aioheimdall")


# some utility functions to decode the body and read a chunked of body
# either from HTTP response or it could be from response headers itself
async def read_headers(reader: asyncio.StreamReader) -> Headers:
    headers = Headers()
    for index in range(200):
        line = await reader.readline()
        if line in (b"\r\n", b"\n", b""):
            return headers

        name, separator, value = line.decode("latin-1").partition(":")
        if not separator:
            raise ProtocolError(f"Malformed header in line: {line!r}")
        headers._items.append((name.strip(), value.strip()))
    raise ProtocolError("too many headers")


async def read_chunked_body(reader: asyncio.StreamReader) -> bytes:
    chunks = []
    while True:
        line = await reader.readline()
        if not line:
            raise asyncio.IncompleteReadError(b"", None)

        try:
            size = int(line.split(b";", 1)[0].strip(), 16)
        except ValueError:
            raise ProtocolError(f"bad chunk size in: {line!r}") from None

        if size == 0:
            await read_headers(reader=reader)  # trailers will be discarded
            return b"".join(chunks)
        chunks.append(await reader.readexactly(size))
        await reader.readexactly(2)


def decode_body(body: bytes, encoding: Optional[str]) -> bytes:
    if not encoding or not body:
        return body

    result_encode = reversed([encode.strip().lower() for encode in encoding.split(",") if encode.strip()])
    for _encode in result_encode:
        if _encode in ("gzip", "x-gzip"):
            body = gzip.decompress(body)
        elif _encode == "deflate":
            try:
                body = zlib.decompress(body)
            except zlib.error:
                body = zlib.decompress(body, -zlib.MAX_WBITS)  # raw deflate
        elif _encode != "identity":
            raise ProtocolError(f"Unsupported content-encoding: {_encode}")
    return body


class Plugin:
    """
    Overrides any request hook, which may be plain functions or coroutines.
    Errors will be raised inside hooks are logged and never terminated the request
    """

    def on_request_start(self, request: Request) -> Union[None, Awaitable[None]]: ...

    def on_request_end(self, request: Request, response: Response) -> Union[None, Awaitable[None]]: ...

    def on_error(self, request: Request, error: Exception) -> Union[None, Awaitable[None]]: ...


class RequestLogger(Plugin):
    """Porting from plugins.NewRequestLogger based on Go's heimdall"""

    def __init__(self, logger: logging.Logger = log) -> None:
        self.log = logger

    def on_request_end(self, request, response) -> None:
        # return super().on_request_end(request, response)
        self.log.info(
            "%s %s [%d] %.1fms",
            request.method,
            request.url,
            response.status_code,
            response.elapsed * 1000,
        )

    def on_error(self, request, error) -> None:
        # return super().on_error(request, error)
        ms = (time.monotonic() - request.start_time) * 1000
        self.log.error("%s %s %.1fms error: %s", request.method, request.url, ms, error)


USER_AGENT = f"aioheimdall/{__version__}"
HTTP_IDEMPOTENT = {"GET", "HEAD", "OPTIONS", "PUT", "DELETE"}
HTTP_NON_IDEMPOTENT = ("POST", "PUT", "PATCH")


class Headers:
    """Ordered, case-insensitive and multi-value HTTP headers"""

    def __init__(self, items: Union[Mapping[str, str], Iterable[tuple[str, str]], None] = None) -> None:
        self._items: list[tuple[str, str]] = []
        if isinstance(items, Mapping):
            items = items.items()

        for key, value in items or ():
            self.add(key, value)

    def add(self, key: str, value: Any) -> None:
        key, value = str(key), str(value)
        if any(char in key + value for char in "\r\n\0"):
            raise ValueError(f"Invalid characters in header {key!r}")
        self._items.append((key, value))

    def set(self, key: str, value: Any) -> None:
        self.remove(key)
        self.add(key, value=value)

    def setdefault(self, key: str, value: Any) -> None:
        if key not in self:
            self.add(key, value)

    def remove(self, key: str) -> None:
        _key = key.lower()
        self._items = [(a, b) for a, b in self._items if a.lower() != _key]

    def get(self, key: str, default: Optional[str] = None) -> Optional[str]:
        values = self.get_all(key)
        return ", ".join(values) if values else default

    def get_all(self, key: str) -> list[str]:
        _key = key.lower()
        return [value for a, value in self._items if a.lower() == _key]

    def items(self) -> list[tuple[str, str]]:
        return list(self._items)

    def copy(self) -> "Headers":
        return Headers(self._items)

    def __contains__(self, key: object) -> bool:
        return isinstance(key, str) and bool(self.get_all(key=key))

    def __getitem__(self, key: str) -> str:
        value = self.get(key=key)
        if value is None:
            raise KeyError(key)
        return value

    def __repr__(self) -> str:
        return f"Headers({self._items!r})"


# base models for HTTP request and response
@dataclass
class Request:
    method: str
    url: str
    headers: Headers = field(default_factory=Headers)
    body: Optional[bytes] = None
    start_time: float = 0.0  # set by the client before requested each attempts


@dataclass
class Response:
    status_code: int
    reason: str
    headers: Headers
    content: bytes
    url: str
    elapsed: float = 0.0  # in seconds and set by the client

    @property
    def text(self) -> str:
        set_charset = "utf-8"
        for part in (self.headers.get("content-type") or "").split(";")[1:]:
            key, _, value = part.strip().partition("=")
            if key.lower() == "charset" and value:
                set_charset = value.strip('"')
        return self.content.decode(set_charset, errors="replace")

    def json(self) -> Any:
        return json.loads(self.content)

    @property
    def is_ok(self) -> bool:
        return self.status_code < 400


# Base exception for aioheimdall errors
class HeimdallError(Exception):
    """
    All attempts failed will holds one error per attempt (like Go's multi-error)
    """

    def __init__(self, errors: list[Exception], response: Optional["Response"] = None) -> None:
        self.errors = errors
        self.response = response
        super().__init__("; ".join(f"{type(e).__name__}: {e}" for e in errors))


class ServerError(Exception):
    def __init__(self, response: "Response") -> None:
        self.response = response
        super().__init__(f"server error: {response.status_code} {response.reason}")


class RequestTimeoutError(Exception): ...


class ProtocolError(Exception): ...


class TooManyRedirects(Exception): ...


class CircuitOpenError(Exception): ...


class MaxConcurrencyError(Exception): ...


class HystrixTimeoutError(Exception): ...


class _NoResponse(ConnectionError):
    """Peer closed before sending a status line"""


# backoff and retries implementation just like on the Go's heimdall
class Backoff(Protocol):
    def next(self, retry: int) -> float: ...


class ConstantBackoff:
    """Implementation of constant backoff based on interval with
    random jitter within maximum jitter
    """

    def __init__(self, interval: float, max_jitter: float = 0.0) -> None:
        self.interval = interval
        self.max_jitter = max_jitter

    def next(self, retry: int) -> float:
        return self.interval + random.uniform(0, self.max_jitter)


class ExponentialBackoff:
    """Implementation of exponential backoff based on result initial
    factors, how many attempts of retried and maximum timeout alongside
    multiplying with jitter. In seconds
    """

    def __init__(
        self,
        initial: float,
        max_timeout: float,
        factor: float = 2.0,
        max_jitter: float = 0.0,
    ) -> None:
        self.initial = initial
        self.max_timeout = max_timeout
        self.factor = factor
        self.max_jitter = max_jitter

    def next(self, retry: int) -> float:
        wait = min(self.initial * (self.factor**retry), self.max_timeout)
        result = wait + random.uniform(0, self.max_jitter)
        return result


class Retriable(Protocol):
    def next_interval(self, retry: int) -> float: ...


class Retrier:
    def __init__(self, backoff: Backoff) -> None:
        self.backoff = backoff

    def next_interval(self, retry: int) -> float:
        return self.backoff.next(retry=retry)


class RetrierFunc:
    def __init__(self, fn: Callable[[int], float]) -> None:
        self.fn = fn

    def next_interval(self, retry: int) -> float:
        return self.fn(retry)


class NoRetrier:
    def next_interval(self, retry: int) -> float:
        return 0.0


# HTTP transport using 1.1, not compatible with HTTP/2.0 and it will run over
# asyncio streams with a keep-alive connection pool
class Connection:
    __slots__ = ("reader", "writer")

    def __init__(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        self.reader = reader
        self.writer = writer

    def is_usable(self) -> bool:
        return not self.writer.is_closing() and not self.reader.at_eof()

    def close(self) -> None:
        self.writer.close()


class ConnectionPool:
    def __init__(self, ssl_context: Optional[ssl.SSLContext], max_idle_per_host: int) -> None:
        self._ssl = ssl_context
        self._max_idle = max_idle_per_host
        self._idle: dict[tuple[str, str, int], deque[Connection]] = {}

    async def acquire(self, scheme: str, host: str, port: int) -> tuple[Connection, bool]:
        key = (scheme, host, port)
        idle = self._idle.get(key)
        while idle:
            connection = idle.pop()
            if connection.is_usable():
                return connection, True
            # otherwsie, connection will be closed
            connection.close()
        context = None
        if scheme == "https":
            context = self._ssl or ssl.create_default_context()
        reader, writer = await asyncio.open_connection(
            host=host,
            port=port,
            ssl=context,
            server_hostname=host if context else None,
            limit=2**20,
        )
        return Connection(reader, writer), False

    async def aclose(self) -> None:
        connections = [connection for query in self._idle.values() for connection in query]
        self._idle.clear()
        for connection in connections:
            connection.close()

        for connection in connections:
            try:
                await connection.writer.wait_closed()
            except Exception:
                pass

    def release(self, key: tuple[str, str, int], connection: Connection) -> None:
        idle = self._idle.setdefault(key, deque())
        if connection.is_usable() and len(idle) < self._max_idle:
            idle.append(connection)
        else:
            connection.close()


class Transport:
    """Single HTTP transport implementation which will be used by the HTTP client
    using single request HTTP/1.1 over asyncio streams and redirects.
    """

    def __init__(
        self,
        ssl_context: Optional[ssl.SSLContext] = None,
        max_idle_per_host: int = 10,
        follow_redirects: bool = True,
        max_redirects: int = 10,
    ) -> None:
        self._pool = ConnectionPool(ssl_context=ssl_context, max_idle_per_host=max_idle_per_host)
        self.follow_redirects = follow_redirects
        self.max_redirects = max_redirects

    @staticmethod
    def _serialize(
        method: str,
        parts: SplitResult,
        host: str,
        port: int,
        headers: Headers,
        body: Optional[bytes],
    ) -> bytes:
        target = (parts.path or "/") + (f"?{parts.query}" if parts.query else "")
        default_port = 443 if parts.scheme.lower() == "https" else 80
        host_address = f"[{host}]" if ":" in host else host
        if port != default_port:
            host_address += f":{port}"

        header = headers.copy()
        header.setdefault("Host", host_address)
        header.setdefault("User-Agent", USER_AGENT)
        header.setdefault("Accept", "*/*")
        header.setdefault("Accept-Encoding", "gzip, deflate")
        header.setdefault("Connection", "keep-alive")

        if body is not None or method in HTTP_NON_IDEMPOTENT:
            header.set("Content-Length", len(body or b""))

        lines = [f"{method} {target} HTTP/1.1"] + [f"{key}: {value}" for key, value in header.items()]
        result = ("\r\n".join(lines) + "\r\n\r\n").encode("latin-1") + (body or b"")
        return result

    async def _send(self, method: str, url: str, headers: Headers, body: Optional[bytes]) -> Response:
        parts = urlsplit(url)
        scheme = parts.scheme.lower()
        if scheme not in ("http", "https") or not parts.hostname:
            raise ValueError(f"Unsupported URL: {url!r}")

        host = parts.hostname
        port = parts.port or (443 if scheme == "https" else 80)
        key = (scheme, host, port)
        payload = self._serialize(method, parts, host, port, headers, body)

        for attempt in range(2):
            connection, reused = await self._pool.acquire(scheme, host, port)
            try:
                connection.writer.write(payload)
                # flush the write buffer of data
                await connection.writer.drain()
                (
                    status,
                    reason,
                    req_headers,
                    content,
                    keep_alive,
                ) = await self._read_response(connection.reader, method)
            except (ConnectionError, asyncio.IncompleteReadError) as err:
                connection.close()
                # pooled connection for keep-alive may have been closed by the server
                # thus retry once with a fresh one just like Go's transport
                if reused and attempt == 0:
                    if isinstance(err, _NoResponse) or method in HTTP_IDEMPOTENT:
                        continue
                raise
            except BaseException:
                connection.close()
                raise
            if keep_alive:
                self._pool.release(key, connection=connection)
            else:
                connection.close()
            return Response(status, reason, req_headers, content, url)
        raise ConnectionError("Unreachable")

    async def round_per_trip(self, request: Request) -> Response:
        method, url, body, headers = (
            request.method,
            request.url,
            request.body,
            request.headers.copy(),
        )
        for index in range(self.max_redirects + 1):
            response = await self._send(method, url, headers, body)
            location = response.headers.get("location")
            if not self.follow_redirects or not location or response.status_code not in HTTP_STATUS_CODES_REDIRECT:
                return response

            new_url = urljoin(url, location)
            if (response.status_code == 303 and method != "HEAD") or (
                response.status_code in (301, 302) and method == "POST"
            ):
                method, body = "GET", None
                headers.remove("content-length")
                headers.remove("content-type")

            if urlsplit(new_url).netloc != urlsplit(url).netloc:
                for header in (
                    "authorization",
                    "cookie",
                    "proxy-authorization",
                    "host",
                ):
                    headers.remove(header)  # never leak the credentials to another host

            url = new_url
        raise TooManyRedirects(f"Stopped after {self.max_redirects} redirects")

    @staticmethod
    async def _read_response(reader: asyncio.StreamReader, method: str) -> tuple[int, str, Headers, bytes, bool]:
        while True:
            line = await reader.readline()
            if not line:
                raise _NoResponse("Server is closed the connection without any responsee")
            version, _, rest = line.decode("latin-1").rstrip("\r\n").partition(" ")
            code, _, reason = rest.partition(" ")

            if not version.startswith("HTTP/") or not code.isdigit():
                raise ProtocolError(f"malformed status line within: {line!r}")

            status = int(code)
            headers = await read_headers(reader=reader)
            if 100 <= status < 200 and status != 101:
                # skip if got 100 since it's continue and 103 since it was early hints
                continue
            break

        connection_header = (headers.get("connection") or "").lower()
        keep_alive = (
            ("close" not in connection_header) if version == "HTTP/1.1" else ("keep-alive" in connection_header)
        )
        transfer_encode = (headers.get("transfer-encoding") or "").lower()
        length = headers.get("content-length")

        if method == "HEAD" or status in (204, 304) or 100 <= status < 200:
            raw = b""
        elif "chunked" in transfer_encode:
            raw = await read_chunked_body(reader=reader)
        elif length is not None:
            try:
                number = int(length.split(",")[0].strip())
            except ValueError:
                raise ProtocolError(f"bad content-legnth: {length!r}") from None
            raw = await reader.readexactly(number)
        else:
            # body will ends when the server is closed,
            # and keep alive connection pool will be ended as well
            raw = await reader.read()
            keep_alive = False

        content = decode_body(raw, headers.get("content-encoding"))
        return status, reason, headers, content, keep_alive

    async def aclose(self) -> None:
        await self._pool.aclose()


HTTP_CLIENT_HEADERS = Union[Mapping[str, str], Headers, None]


async def maybe_await(value: Any) -> Any:
    return await value if inspect.isawaitable(value) else value


# HTTP Client implementation
class HTTPClient:
    def __init__(
        self,
        timeout: float = 30.0,
        retry_count: int = 0,
        retrier: Optional[Retriable] = None,
        plugins: Optional[list[Plugin]] = None,
        transport: Optional[Transport] = None,
    ) -> None:
        self.timeout = timeout  # per attempt just like Go's http.Client timeout
        self.retry_count = max(0, retry_count)
        self.retrier = retrier or NoRetrier()
        self.plugins: list[Plugin] = list(plugins or [])
        self.transport = transport or Transport()

    def add_plugin(self, plugin: Plugin) -> None:
        self.plugins.append(plugin)

    @staticmethod
    def build(method: str, url: str, body: HTTP_CLIENT_BODY, headers: HTTP_CLIENT_HEADERS) -> Request:
        header = headers.copy() if isinstance(headers, Headers) else Headers(headers)
        if isinstance(body, (dict, list)):
            body = json.dumps(body).encode()
            header.setdefault("Content-Type", "application/json")
        elif isinstance(body, str):
            body = body.encode()
        return Request(method=method.upper(), url=url, headers=header, body=body)

    # HTTP lifecycle such as close the connection and transport itself
    async def aclose(self) -> None:
        await self.transport.aclose()

    async def __aenter__(self) -> "HTTPClient":
        return self

    async def __aexit__(self, exc_type, exc, tb) -> None:
        await self.aclose()

    async def hook(self, name: str, *args: Any) -> None:
        for plugin in self.plugins:
            try:
                await maybe_await(getattr(plugin, name)(*args))
            except Exception:
                log.exception("Heimdall plugin %s.%s failed", type(plugin).__name__, name)

    async def do_request(self, request: Request) -> Response:
        errors: list[Exception] = []
        last_response: Optional[Response] = None

        for attempt in range(self.retry_count + 1):
            _request = Request(
                method=request.method,
                url=request.url,
                headers=request.headers.copy(),
                body=request.body,
            )
            _request.start_time = time.monotonic()
            await self.hook("on_request_start", _request)
            try:
                response = await asyncio.wait_for(self.transport.round_per_trip(request=_request), self.timeout)
            except ValueError:
                # raise when there's bad URL or headers
                # since retrying won't be helped
                raise
            except asyncio.TimeoutError:
                err: Exception = RequestTimeoutError(
                    f"Timeout after {self.timeout} seconds: {request.method} {request.url}"
                )
                await self.hook("on_error", _request, err)
                errors.append(err)
                last_response = None
            except Exception as e:
                # error which raised when CancelledError passes through
                await self.hook("on_error", _request, e)
                errors.append(e)
                last_response = None
            else:
                response.elapsed = time.monotonic() - _request.start_time
                await self.hook("on_request_end", _request, response)
                if response.status_code < 500:
                    return response
                errors.append(ServerError(response=response))
                last_response = response

            if attempt < self.retry_count:
                await asyncio.sleep(self.retrier.next_interval(attempt))

        raise HeimdallError(errors=errors, response=last_response)

    # HTTP verbs method implementation which invoked from `do_request` function
    async def get(self, url: str, headers: HTTP_CLIENT_HEADERS = None) -> Response:
        return await self.do_request(self.build(method="GET", url=url, body=None, headers=headers))

    async def head(self, url: str, headers: HTTP_CLIENT_HEADERS = None) -> Response:
        return await self.do_request(self.build(method="HEAD", url=url, body=None, headers=headers))

    async def delete(self, url: str, headers: HTTP_CLIENT_HEADERS = None) -> Response:
        return await self.do_request(self.build(method="DELETE", url=url, body=None, headers=headers))

    async def post(self, url: str, body: HTTP_CLIENT_BODY = None, headers: HTTP_CLIENT_HEADERS = None) -> Response:
        return await self.do_request(self.build(method="POST", url=url, body=body, headers=headers))

    async def put(self, url: str, body: HTTP_CLIENT_BODY = None, headers: HTTP_CLIENT_HEADERS = None) -> Response:
        return await self.do_request(self.build(method="PUT", url=url, body=body, headers=headers))

    async def patch(self, url: str, body: HTTP_CLIENT_BODY = None, headers: HTTP_CLIENT_HEADERS = None) -> Response:
        return await self.do_request(self.build(method="PATCH", url=url, body=body, headers=headers))


# Circuit breaker implementation just like hystrix-go semantcis but with
# simplified event local and without locking
@dataclass
class HystrixConfig:
    """Initialization will follow heimdall's hystrix client, times in seconds"""

    timeout: float = 30.0
    max_concurrent_requests: int = 100
    request_volume_threshold: int = 10  # minimum request in window before request can trip
    sleep_window: float = 0.010
    error_percent_threshold: int = 25
    rolling_window: float = 10.0


class CircuitBreaker:
    CLOSED, OPEN, HALF_OPEN = "closed", "open", "half_open"

    def __init__(self, name: str, config: HystrixConfig):
        self.name = name
        self.config = config
        self.open_at = 0.0
        self.active = 0
        self._events: deque[tuple[float, bool]] = deque()
        self.state = self.CLOSED

    def acquire_locks(self) -> None:
        now = time.monotonic()
        if self.state == self.OPEN:
            if now - self.open_at < self.config.sleep_window:
                raise CircuitOpenError(f"hystrix: circuit '{self.name}' is open")
            # let exactly one request probe run through
            self.state = self.HALF_OPEN
        elif self.state == self.HALF_OPEN:
            raise CircuitOpenError(f"hystrix: circuit '{self.name}' is open (probe in flight)")
        if self.active >= self.config.max_concurrent_requests:
            raise MaxConcurrencyError(f"hystrix: max concurrency reached on {self.name}")
        self.active += 1

    def release(self, is_success: Optional[bool]) -> None:
        now = time.monotonic()
        self.active -= 1
        if self.state == self.HALF_OPEN:
            if is_success is None:
                # it will be probing again afterwards
                self.state, self.open_at = self.OPEN, now - self.config.sleep_window
            else:
                self.state = self.CLOSED if is_success else self.OPEN
                self.open_at = now
                self._events.clear()
            return

        if is_success is None:
            return

        self._events.append((now, is_success))
        while self._events and now - self._events[0][0] > self.config.rolling_window:
            self._events.popleft()
        total = len(self._events)
        if total >= self.config.request_volume_threshold:
            failed = sum(1 for _, ok in self._events if not ok)
            if failed * 100 >= self.config.error_percent_threshold * total:
                self.state, self.open_at = self.OPEN, now
                self._events.clear()
                log.warning("hystrix: circuit is open at {0}".format(self.name))


Fallback = Callable[[Exception], Union[Optional[Response], Awaitable[Optional[Response]]]]


class HystrixClient(HTTPClient):
    def __init__(
        self,
        command_name: str,
        config: Optional[HystrixConfig] = None,
        fallback: Optional[Fallback] = None,
        **kwargs: Any,
    ) -> None:
        self.config = config or HystrixConfig()
        self.breaker = CircuitBreaker(name=command_name, config=self.config)
        self.fallback = fallback
        super().__init__(**kwargs)

    @property
    def circuit_state(self) -> str:
        return self.breaker.state

    async def _fallback_or_raise(self, error: Exception) -> Response:
        if self.fallback is not None:
            response = await maybe_await(self.fallback(error))
            if response is not None:
                return response
        raise error

    async def do_request(self, request: Request) -> Response:
        try:
            self.breaker.acquire_locks()
        except (CircuitOpenError, MaxConcurrencyError) as err:
            return await self._fallback_or_raise(err)

        is_success: Optional[bool] = False

        try:
            response = await asyncio.wait_for(super().do_request(request), self.config.timeout)
            is_success = True
            return response
        except asyncio.CancelledError:
            is_success = None
            raise
        except asyncio.TimeoutError:
            err: Exception = HystrixTimeoutError(
                f"hystrix: timeout after {self.config.timeout} seconds on '{self.breaker.name}'"
            )
        except Exception as e:
            err = e
        finally:
            self.breaker.release(is_success=is_success)
        return await self._fallback_or_raise(error=err)
