"""Retry 5xx responses with exponential backoff, and watch each attempt with a plugin"""

import asyncio

from aioheimdall import ExponentialBackoff, HeimdallError, HTTPClient, Plugin, Retrier


class PrintAttempts(Plugin):
    def on_request_end(self, request, response):
        print(f"  {request.method} {request.url} -> {response.status_code} in {response.elapsed:.2f}s")

    def on_error(self, request, error):
        print(f"  {request.method} {request.url} failed: {error!r}")


async def main() -> None:
    retrier = Retrier(ExponentialBackoff(initial=0.2, max_timeout=2.0, factor=2, max_jitter=0.1))
    async with HTTPClient(timeout=10.0, retry_count=3, retrier=retrier, plugins=[PrintAttempts()]) as client:
        try:
            await client.get("https://httpbin.org/status/503")
        except HeimdallError as err:
            print(f"gave up after {len(err.errors)} attempts, last status {err.response.status_code}")

    # the timeout applies to each attempt, and a timed-out attempt is retried too
    async with HTTPClient(timeout=1.0, retry_count=1, plugins=[PrintAttempts()]) as client:
        try:
            await client.get("https://httpbin.org/delay/3")
        except HeimdallError as err:
            print("timed out on every attempt:", [type(e).__name__ for e in err.errors])


if __name__ == "__main__":
    asyncio.run(main())
