import asyncio
from aioheimdall.client import HTTPClient, RequestLogger


async def main() -> None:
    async with HTTPClient(timeout=10.0, retry_count=3, plugins=[RequestLogger()]) as client:
        response = await client.get(url="https://httpbin.org/get")
        print(response.status_code, response.json())


asyncio.run(main=main())