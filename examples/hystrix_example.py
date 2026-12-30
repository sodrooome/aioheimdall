"""Stop calling a failing service with HystrixClient, and serve a fallback while the circuit is open"""

import asyncio
import logging

from aioheimdall import CircuitOpenError, HeimdallError, Headers, HystrixClient, HystrixConfig, Response


async def main() -> None:
    config = HystrixConfig(
        timeout=10.0,  # for the whole call, retries included
        request_volume_threshold=3,  # calls needed in the rolling window before the circuit can open
        error_percent_threshold=50,  # open once half of those calls failed
        sleep_window=5.0,  # wait this long before letting one probe call through
    )

    async with HystrixClient(command_name="flaky-api", config=config) as hystrix:
        for i in range(5):
            try:
                await hystrix.get("https://httpbin.org/status/500")
            except HeimdallError as err:
                print(f"call {i}: failed with {err.response.status_code}, circuit {hystrix.circuit_state}")
            except CircuitOpenError as err:
                print(f"call {i}: {err}, no request sent")

    # with a fallback, callers get a stand-in response instead of an exception
    def cached(error: Exception) -> Response:
        return Response(200, "OK", Headers(), b'{"source": "cache"}', "fallback")

    async with HystrixClient(command_name="flaky-api-cached", config=config, fallback=cached) as hystrix:
        for i in range(5):
            response = await hystrix.get("https://httpbin.org/status/500")
            print(f"call {i}: {response.json()}, circuit {hystrix.circuit_state}")


if __name__ == "__main__":
    logging.basicConfig(level=logging.WARNING)
    asyncio.run(main())
