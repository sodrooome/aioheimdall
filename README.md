# aioheimdall

An asynchronous Python port of [gojek/heimdall](https://github.com/gojek/heimdall), the HTTP client library written in Go. It is built on `asyncio` and uses only the standard library: no dependencies

> [!NOTE]
> **Alpha release (0.1.0).** Every component below works and is tested, but the public API may still change before 1.0

## Status of Development

| Component                                                                      | State     |
| ------------------------------------------------------------------------------ | --------- |
| `Transport`: HTTP/1.1, keep-alive pooling, redirects, gzip/deflate             | Available |
| `ConstantBackoff`, `ExponentialBackoff`, `Retrier`, `RetrierFunc`, `NoRetrier` | Available |
| `Plugin`, `RequestLogger`                                                      | Available |
| `HTTPClient`: retries, timeouts and plugins combined                           | Available |
| `HystrixClient`, `HystrixConfig`: circuit breaker with fallback                | Available |

At the moment, HTTP/2 is not supported (yet)

## Installation

Requires Python 3.10 or newer version

```sh
pip install aioheimdall
```

To work on `aioheimdall` itself, install it from a clone of this repository in editable mode, so your changes are picked up without reinstalling:

```sh
pip install -e .
```

## Usage

### Sending a request

```python
import asyncio
from aioheimdall import HTTPClient, RequestLogger


async def main():
    async with HTTPClient(timeout=10.0, retry_count=3, plugins=[RequestLogger()]) as client:
        response = await client.get("https://httpbin.org/get")
        print(response.status_code, response.json())


asyncio.run(main())
```

More runnable examples are in [`examples/`](examples/):

| File                                                | Shows                                                 |
| --------------------------------------------------- | ----------------------------------------------------- |
| [`basic_example.py`](examples/basic_example.py)     | `GET`, `POST` with a JSON body, and 4xx handling      |
| [`retry_example.py`](examples/retry_example.py)     | Exponential backoff, per-attempt timeouts and plugins |
| [`hystrix_example.py`](examples/hystrix_example.py) | The circuit opening, short-circuiting and a fallback  |

The client provides `get`, `head`, `delete`, `post`, `put` and `patch`, plus `do_request` for sending a `Request` you built yourself. Without `async with`, call `await client.aclose()` when you are done.

`HTTPClient` accepts these options:

| Option        | Default       | Description                                                |
| ------------- | ------------- | ---------------------------------------------------------- |
| `timeout`     | `30.0`        | Timeout in seconds for each attempt, not the whole request |
| `retry_count` | `0`           | Number of retries after the first attempt                  |
| `retrier`     | `NoRetrier()` | How long to wait between attempts                          |
| `plugins`     | `None`        | List of plugins; `add_plugin` adds more later              |
| `transport`   | `Transport()` | Custom `Transport`                                         |

### Retries and errors

Timeouts, connection errors and `5xx` responses are retried up to `retry_count` times, for every method including `POST`. Responses below 500 are returned as they are, so check `response.is_ok` for 4xx. An invalid URL raises `ValueError` without a retry.

When every attempt fails, the client raises `HeimdallError`. Its `errors` will holds one error per attempt and the `response` holds the last 5xx response, or `None` if no attempt got one:

```python
from aioheimdall import HeimdallError

try:
    await client.get("https://httpbin.org/status/503")
except HeimdallError as err:
    print(len(err.errors), err.response.status_code)  # 4 503, with retry_count=3
```

### Circuit breaker

`HystrixClient` is an `HTTPClient` wrapped in a circuit breaker, following the semantics of heimdall's hystrix client. When too many calls fail, the circuit opens and further calls fail at once with `CircuitOpenError`, without sending a request. After `sleep_window`, one probe call is let through. If it succeeds, then the circuit will closes, otherwise it will opens again.

```python
from aioheimdall import CircuitOpenError, HeimdallError, HystrixClient, HystrixConfig


config = HystrixConfig(timeout=10.0, request_volume_threshold=3, error_percent_threshold=50, sleep_window=5.0)

async with HystrixClient(command_name="payments", config=config, retry_count=2) as hystrix:
    try:
        response = await hystrix.get("https://example.com/pay")
    except CircuitOpenError:
        ...  # the service is known to be down, no request was sent
    except HeimdallError:
        ...  # the request was sent and failed
    print(hystrix.circuit_state)  # "closed", "open" or "half_open"
```

It takes `command_name`, `config` and `fallback`, plus every `HTTPClient` option. `HystrixConfig` accepts these options, all times in seconds:

| Option                     | Default | Description                                                            |
| -------------------------- | ------- | ---------------------------------------------------------------------- |
| `timeout`                  | `30.0`  | Timeout for the whole call, retries included                           |
| `max_concurrent_requests`  | `100`   | Calls in flight at once, or more call will raise `MaxConcurrencyError` |
| `request_volume_threshold` | `10`    | Calls needed in the rolling window before the circuit can open         |
| `error_percent_threshold`  | `25`    | Percentage of failed calls in the window that opens the circuit        |
| `sleep_window`             | `0.010` | How long the circuit stays open before a probe call is let through     |
| `rolling_window`           | `10.0`  | How far back calls are counted                                         |

A call that fails on its whole `timeout` raises `HystrixTimeoutError`. Each `HystrixClient` has its own circuit, so share one client per downstream service.

#### Fallback

A `fallback` is called with the error whenever a call fails or is short-circuited. It can be a plain function or a coroutine. Return a `Response` to give the caller instead, or `None` to raise the original error:

```python
from aioheimdall import Headers, Response


async def from_cache(error: Exception) -> Response | None:
    cached = await cache.get("payments")
    return Response(200, "OK", Headers(), cached, "cache") if cached else None


hystrix = HystrixClient(command_name="payments", fallback=from_cache)
```

### Using the transport directly

`Transport` sends a request without retries, plugins or a timeout of its own:

```python
import asyncio
from aioheimdall import Request, Transport


async def main():
    transport = Transport()
    try:
        request = Request("GET", "https://example.com")
        response = await asyncio.wait_for(transport.round_per_trip(request), timeout=5)
        print(response.status_code, response.text)
    finally:
        await transport.aclose()


asyncio.run(main())
```

`Transport` accepts these options:

| Option              | Default | Description                                                   |
| ------------------- | ------- | ------------------------------------------------------------- |
| `ssl_context`       | `None`  | Custom `ssl.SSLContext`; the system default is used otherwise |
| `max_idle_per_host` | `10`    | Idle connections kept open per host                           |
| `follow_redirects`  | `True`  | Follow 301, 302, 303, 307 and 308 responses                   |
| `max_redirects`     | `10`    | Raise `TooManyRedirects` beyond this number                   |

### Headers and body

Headers are ordered, case-insensitive and can hold several values per name. `HTTPClient` accepts them as a plain mapping or as `Headers`. Its body can be `bytes`, `str`, or a `dict` or `list`, which is sent as JSON:

```python
response = await client.post(
    "https://example.com/items",
    body={"name": "book"},
    headers={"Authorization": "Bearer token"},
)
```

When you build a `Request` yourself, the body must be `bytes`:

```python
import json
from aioheimdall import Headers, Request


request = Request(
    "POST",
    "https://example.com/items",
    headers=Headers({"Content-Type": "application/json"}),
    body=json.dumps({"name": "book"}).encode(),
)
```

On a `Response`, use `content` for bytes, `text` for a decoded string and `json()` for parsed JSON.

### Backoff and retriers

A retrier returns how many seconds to wait before a given retry, counting from 0. All durations are in seconds.

```python
from aioheimdall import ConstantBackoff, ExponentialBackoff, Retrier, RetrierFunc

constant = Retrier(ConstantBackoff(interval=0.5, max_jitter=0.1))
exponential = Retrier(ExponentialBackoff(initial=0.1, max_timeout=5, factor=2))
linear = RetrierFunc(lambda retry: 0.2 * (retry + 1))

exponential.next_interval(3)  # will returns 0.8
```

Pass one to the client to apply it between attempts:

```python
client = HTTPClient(retry_count=3, retrier=exponential)
```

### Plugins

Subclass `Plugin` and override `on_request_start`, `on_request_end` or `on_error`. Hooks can be plain functions or coroutines. `HTTPClient` calls them on every attempt, including retries. An exception raised inside a hook is logged and does not stop the request. A 5xx response triggers `on_request_end`, not `on_error`.

```python
from aioheimdall import Plugin


class PrintStatus(Plugin):
    def on_request_end(self, request, response):
        print(request.method, request.url, response.status_code)
```

`RequestLogger` is a ready-made plugin that logs each attempt to the `aioheimdall` logger. Successful requests are logged at `INFO` level, so enable it with `logging.basicConfig(level=logging.INFO)`.

## Development

The tests use only `unittest` and a local server, so they need no network access:

```sh
make test     # run the tests
make format   # format with ruff
make build    # build the sdist and wheel
```

## License

Licensed under [Apache-2.0](https://www.apache.org/licenses/LICENSE-2.0), the same license as the original heimdall.

## Acknowledgments

This project is a port of [heimdall](https://github.com/gojek/heimdall), created by [Gojek](https://github.com/gojek) and its contributors. The design of the client, retriers, backoff strategies and plugins comes from their work. Thank you to everyone who built and maintained it!

_aioheimdall is an independent project and is not affiliated with or endorsed by Gojek. I started it to learn more deeply about HTTP transport and asyncio_
