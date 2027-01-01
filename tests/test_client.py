import asyncio
import gzip
import unittest
import zlib
from aioheimdall import (
    CircuitOpenError,
    ConstantBackoff,
    ExponentialBackoff,
    HeimdallError,
    Headers,
    HTTPClient,
    HystrixClient,
    HystrixConfig,
    HystrixTimeoutError,
    Plugin,
    Request,
    RequestTimeoutError,
    Response,
    Retrier,
    ServerError,
    TooManyRedirects,
    Transport,
)
from aioheimdall.client import CircuitBreaker, read_headers


class ServerTestCase(unittest.IsolatedAsyncioTestCase):
    """Runs a tiny local HTTP/1.1 server so no test touches the network"""

    async def asyncSetUp(self):
        self.connections = 0
        self.requests = []
        self.server = await asyncio.start_server(self.handle, "127.0.0.1", 0)
        self.base = "http://127.0.0.1:{0}".format(self.server.sockets[0].getsockname()[1])
        self.transport = Transport()

    async def asyncTearDown(self):
        await self.transport.aclose()
        self.server.close()

    async def handle(self, reader, writer):
        self.connections += 1
        served = 0

        def reply(status, body=b"", *headers):
            lines = [
                f"HTTP/1.1 {status}",
                f"Content-Length: {len(body)}",
                *headers,
                "",
                "",
            ]
            writer.write("\r\n".join(lines).encode() + body)

        try:
            while line := await reader.readline():
                method, path, _ = line.decode().split()
                headers = await read_headers(reader)
                body = await reader.readexactly(int(headers.get("content-length") or 0))
                self.requests.append((method, path, body))
                served += 1
                if path == "/gzip":
                    reply("200 OK", gzip.compress(b"hi"), "Content-Encoding: gzip")
                elif path == "/multi":
                    reply(
                        "200 OK",
                        gzip.compress(zlib.compress(b"hi")),
                        "Content-Encoding: deflate, gzip",
                    )
                elif path == "/chunked":
                    writer.write(b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n2\r\nhi\r\n0\r\n\r\n")
                elif path == "/redirect":
                    reply("302 Found", b"", "Location: /gzip")
                elif path == "/loop":
                    reply("302 Found", b"", "Location: /loop")
                elif path == "/stale" and served > 1:
                    # close a reused connection without responding
                    return
                elif path == "/500":
                    reply("500 Internal Server Error")
                elif path == "/404":
                    reply("404 Not Found")
                elif path == "/slow":
                    await asyncio.sleep(1)
                    reply("200 OK")
                else:
                    reply("200 OK", b'{"a": 1}')
                await writer.drain()
        finally:
            writer.close()


class TransportTest(ServerTestCase):
    async def send(self, path, method="GET", body=None):
        request = Request(method, self.base + path, body=body)
        return await asyncio.wait_for(self.transport.round_per_trip(request), timeout=5)

    async def test_decodes_bodies(self):
        for path in ("/gzip", "/multi", "/chunked"):
            with self.subTest(path=path):
                self.assertEqual((await self.send(path)).text, "hi")

    async def test_reuses_connection(self):
        await self.send("/")
        await self.send("/")
        self.assertEqual(self.connections, 1)

    async def test_post_body_and_json(self):
        response = await self.send("/", "POST", b"x")
        self.assertEqual(response.json(), {"a": 1})
        self.assertEqual(self.requests, [("POST", "/", b"x")])

    async def test_follows_redirect(self):
        response = await self.send("/redirect")
        self.assertEqual(response.text, "hi")
        self.assertEqual(response.url, self.base + "/gzip")

    async def test_too_many_redirects(self):
        with self.assertRaises(TooManyRedirects):
            await self.send("/loop")

    async def test_get_is_retried_when_pooled_connection_is_stale(self):
        await self.send("/")
        self.assertTrue((await self.send("/stale")).is_ok)
        self.assertEqual(self.connections, 2)


class RetryTest(unittest.TestCase):
    def test_constant(self):
        self.assertEqual(Retrier(ConstantBackoff(0.5)).next_interval(3), 0.5)

    def test_exponential_is_capped(self):
        retrier = Retrier(ExponentialBackoff(initial=0.1, max_timeout=5))
        self.assertAlmostEqual(retrier.next_interval(3), 0.8)
        self.assertEqual(retrier.next_interval(20), 5)


class Recorder(Plugin):
    def __init__(self):
        self.events = []

    def on_request_start(self, request):
        self.events.append("start")

    async def on_request_end(self, request, response):
        self.events.append(response.status_code)

    def on_error(self, request, error):
        self.events.append(type(error).__name__)


class HTTPClientTest(ServerTestCase):
    async def test_get_and_post_json(self):
        async with HTTPClient() as client:
            self.assertEqual((await client.get(self.base + "/")).json(), {"a": 1})
            await client.post(self.base + "/", body={"k": "v"})
        self.assertEqual(self.requests[-1], ("POST", "/", b'{"k": "v"}'))

    async def test_4xx_is_returned_without_retry(self):
        async with HTTPClient(retry_count=3) as client:
            response = await client.get(self.base + "/404")
        self.assertFalse(response.is_ok)
        self.assertEqual(len(self.requests), 1)

    async def test_5xx_is_retried_then_raises(self):
        recorder = Recorder()
        async with HTTPClient(retry_count=2, plugins=[recorder]) as client:
            with self.assertRaises(HeimdallError) as ctx:
                await client.get(self.base + "/500")
        self.assertEqual(len(ctx.exception.errors), 3)
        self.assertTrue(all(isinstance(e, ServerError) for e in ctx.exception.errors))
        self.assertEqual(ctx.exception.response.status_code, 500)
        self.assertEqual(recorder.events, ["start", 500] * 3)

    async def test_timeout_is_per_attempt(self):
        recorder = Recorder()
        async with HTTPClient(timeout=0.05, retry_count=1, plugins=[recorder]) as client:
            with self.assertRaises(HeimdallError) as ctx:
                await client.get(self.base + "/slow")
        self.assertEqual([type(e) for e in ctx.exception.errors], [RequestTimeoutError] * 2)
        self.assertIsNone(ctx.exception.response)
        self.assertEqual(recorder.events, ["start", "RequestTimeoutError"] * 2)

    async def test_bad_url_raises_value_error(self):
        async with HTTPClient(retry_count=3) as client:
            with self.assertRaises(ValueError):
                await client.get("ftp://example.com")


class HystrixClientTest(ServerTestCase):
    def config(self, **kwargs):
        return HystrixConfig(**{"request_volume_threshold": 2, "sleep_window": 60, **kwargs})

    async def test_success_keeps_circuit_closed(self):
        async with HystrixClient("ok", config=self.config()) as client:
            self.assertTrue((await client.get(self.base + "/")).is_ok)
            self.assertEqual(client.circuit_state, "closed")

    async def test_circuit_opens_and_short_circuits(self):
        async with HystrixClient("down", config=self.config()) as client:
            for _ in range(2):
                with self.assertRaises(HeimdallError):
                    await client.get(self.base + "/500")
            self.assertEqual(client.circuit_state, "open")
            with self.assertRaises(CircuitOpenError):
                await client.get(self.base + "/500")
        self.assertEqual(len(self.requests), 2)  # the third call never left the client

    async def test_fallback_response_is_returned(self):
        fallback = Response(200, "OK", Headers(), b"cached", "fallback")
        seen = []

        async def use_cache(err):
            seen.append(type(err))
            return fallback

        async with HystrixClient("cache", config=self.config(), fallback=use_cache) as client:
            self.assertIs(await client.get(self.base + "/500"), fallback)
        self.assertEqual(seen, [HeimdallError])

    async def test_hystrix_timeout(self):
        async with HystrixClient("slow", config=self.config(timeout=0.05)) as client:
            with self.assertRaises(HystrixTimeoutError):
                await client.get(self.base + "/slow")


class CircuitBreakerTest(unittest.TestCase):
    def test_open_half_open_closed(self):
        breaker = CircuitBreaker("t", HystrixConfig(request_volume_threshold=2, sleep_window=0))
        for _ in range(2):
            breaker.acquire_locks()
            breaker.release(is_success=False)
        self.assertEqual(breaker.state, "open")
        breaker.acquire_locks()  # sleep window passed, one probe goes through
        self.assertEqual(breaker.state, "half_open")
        with self.assertRaises(CircuitOpenError):
            breaker.acquire_locks()  # only one probe at a time
        breaker.release(is_success=True)
        self.assertEqual(breaker.state, "closed")

    def test_failed_probe_reopens(self):
        breaker = CircuitBreaker("t", HystrixConfig(request_volume_threshold=1, sleep_window=0))
        breaker.acquire_locks()
        breaker.release(is_success=False)
        breaker.acquire_locks()
        breaker.release(is_success=False)
        self.assertEqual(breaker.state, "open")

    def test_below_volume_threshold_stays_closed(self):
        breaker = CircuitBreaker("t", HystrixConfig(request_volume_threshold=10))
        for _ in range(9):
            breaker.acquire_locks()
            breaker.release(is_success=False)
        self.assertEqual(breaker.state, "closed")


if __name__ == "__main__":
    unittest.main()
