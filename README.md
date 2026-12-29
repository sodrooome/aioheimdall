# aioheimdall

An asynchronous Python port of [gojek/heimdall](https://github.com/gojek/heimdall), the HTTP client library written in Go. It is built on `asyncio` and uses only the standard library

> [!WARNING]
> **Alpha library: not finished yet** `HTTPClient` is usable but still has a [known issue](#retries-and-errors), and the circuit-breaking `HystrixClient` is not implemented. The public-facing API may still change

## Status of Development

| Component                                                                      | State                                    |
| ------------------------------------------------------------------------------ | ---------------------------------------- |
| `Transport`: HTTP/1.1, keep-alive pooling, redirects, gzip/deflate             | Available                                |
| `ConstantBackoff`, `ExponentialBackoff`, `Retrier`, `RetrierFunc`, `NoRetrier` | Available                                |
| `Plugin`, `RequestLogger`                                                      | Available                                |
| `HTTPClient`: retries, timeouts and plugins combined                           | Available, with a known issue            |
| `HystrixClient`, `HystrixConfig`: circuit breaker                              | Planned                                  |

At the moment, HTTP/2 is not supported (yet)

## Installation

Requires Python 3.10 or newer version

Currently, aioheimdall is alpha software and hasn't been published to the official PyPI. For now, you can install it from a copy of this repository in either of these ways:

1. Install it directly from the project folder:

   ```sh
   pip install .
   ```

2. Build a wheel with [uv](https://docs.astral.sh/uv/), then install it in any environment:

   ```sh
   uv build
   pip install dist/aioheimdall-*.whl
   ```

## Usage

### Sending a request

```python
import asyncio
from aioheimdall.client import HTTPClient, RequestLogger


async def main():
    async with HTTPClient(timeout=10.0, retry_count=3, plugins=[RequestLogger()]) as client:
        response = await client.get("https://httpbin.org/get")
        print(response.status_code, response.json())


asyncio.run(main())
```

This example is also available in [`examples/`](examples/). For now, `HTTPClient` must be imported from `aioheimdall.client`, as it is not exported from the top-level package yet.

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

Timeouts, connection errors and 5xx responses are retried up to `retry_count` times, for every method including `POST`. Responses below 500 are returned as they are, so check `response.is_ok` for 4xx. An invalid URL raises `ValueError` without a retry.

> [!WARNING]
> **Known issue:** when every attempt fails, the client is meant to raise `HeimdallError`, with one error per attempt in `errors` and the last 5xx response, if any, in `response`. It currently raises `UnboundLocalError` or `TypeError` instead.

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

## Building

```sh
uv build
```

## License

Licensed under [Apache-2.0](https://www.apache.org/licenses/LICENSE-2.0), the same license as the original heimdall.

## Acknowledgments

This project is a port of [heimdall](https://github.com/gojek/heimdall), created by [Gojek](https://github.com/gojek) and its contributors. The design of the client, retriers, backoff strategies and plugins comes from their work. Thank you to everyone who built and maintained it!

_aioheimdall is an independent project and is not affiliated with or endorsed by Gojek. I started it to learn more deeply about HTTP transport and asyncio_
