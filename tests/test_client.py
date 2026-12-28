import asyncio
import gzip
import unittest
import zlib
from aioheimdall import (
    ConstantBackoff,
    ExponentialBackoff,
    Request,
    Retrier,
    TooManyRedirects,
    Transport,
)
from aioheimdall.client import read_headers


class TransportTest(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.connections = 0
        self.requests = []
        self.server = await asyncio.start_server(self.handle, "127.0.0.1", 0)
        self.base = "http://127.0.0.1:{0}".format(
            self.server.sockets[0].getsockname()[1]
        )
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
                    writer.write(
                        b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n2\r\nhi\r\n0\r\n\r\n"
                    )
                elif path == "/redirect":
                    reply("302 Found", b"", "Location: /gzip")
                elif path == "/loop":
                    reply("302 Found", b"", "Location: /loop")
                elif path == "/stale" and served > 1:
                    # close a reused connection without responding
                    return
                else:
                    reply("200 OK", b'{"a": 1}')
                await writer.drain()
        finally:
            writer.close()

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


if __name__ == "__main__":
    unittest.main()
