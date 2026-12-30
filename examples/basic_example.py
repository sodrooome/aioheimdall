"""Send GET and POST requests with HTTPClient"""

import asyncio

from aioheimdall import HTTPClient, RequestLogger


async def main() -> None:
    async with HTTPClient(timeout=10.0, retry_count=3, plugins=[RequestLogger()]) as client:
        response = await client.get("https://httpbin.org/get")
        print(response.status_code, response.json())

        response = await client.post("https://httpbin.org/post", body={"key": "qa-test"})
        print(response.status_code, response.json()["json"])

        response = await client.get("https://httpbin.org/status/404")
        print("4xx is returned, not raised:", response.status_code, response.is_ok)


if __name__ == "__main__":
    asyncio.run(main())
