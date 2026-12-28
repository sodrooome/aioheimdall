# aioheimdall

An asynchronous Python port of [gojek/heimdall](https://github.com/gojek/heimdall), the HTTP client library written in Go. It is built on `asyncio` and uses only the standard library

> [!WARNING]
> **Alpha library: not finished yet** The high-level `HTTPClient` and the circuit-breaking `HystrixClient` are not implemented. What works today is the layer beneath them, and the public-facing API may still change

## Status of Development

| Component                                                                      | State                                    |
| ------------------------------------------------------------------------------ | ---------------------------------------- |
| `Transport`: HTTP/1.1, keep-alive pooling, redirects, gzip/deflate             | Available                                |
| `ConstantBackoff`, `ExponentialBackoff`, `Retrier`, `RetrierFunc`, `NoRetrier` | Available, but not applied automatically |
| `Plugin`, `RequestLogger`                                                      | Available, but not called automatically  |
| `HTTPClient`: retries, timeouts and plugins combined                           | Planned                                  |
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

from aioheimdall import Request, Transport


async def main():
    transport = Transport()
    try:
        response = await transport.round_per_trip(Request("GET", "https://example.com"))
        print(response.status_code, response.is_ok)
        print(response.text)
    finally:
        await transport.aclose()


asyncio.run(main())
```

`Transport` has no timeout of its own. Until `HTTPClient` exists, wrap calls in `asyncio.wait_for`:

```python
response = await asyncio.wait_for(transport.round_per_trip(request), timeout=5)
```

`Transport` accepts these options:

| Option              | Default | Description                                                   |
| ------------------- | ------- | ------------------------------------------------------------- |
| `ssl_context`       | `None`  | Custom `ssl.SSLContext`; the system default is used otherwise |
| `max_idle_per_host` | `10`    | Idle connections kept open per host                           |
| `follow_redirects`  | `True`  | Follow 301, 302, 303, 307 and 308 responses                   |
| `max_redirects`     | `10`    | Raise `TooManyRedirects` beyond this number                   |

### Headers and body

Headers are ordered, case-insensitive and can hold several values per name. The body must be wrapped in `bytes`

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

### Plugins

Subclass `Plugin` and override `on_request_start`, `on_request_end` or `on_error`. Hooks can be plain functions or coroutines. They will be called by `HTTPClient` once it's implemented.

```python
from aioheimdall import Plugin


class PrintStatus(Plugin):
    def on_request_end(self, request, response):
        print(request.method, request.url, response.status_code)
```

`RequestLogger` is a ready-made plugin that logs each request to the `aioheimdall` logger.

## Building

```sh
uv build
```

## License

Licensed under [Apache-2.0](https://www.apache.org/licenses/LICENSE-2.0), the same license as the original heimdall.

## Acknowledgments

This project is a port of [heimdall](https://github.com/gojek/heimdall), created by [Gojek](https://github.com/gojek) and its contributors. The design of the client, retriers, backoff strategies and plugins comes from their work. Thank you to everyone who built and maintained it!

_aioheimdall is an independent project and is not affiliated with or endorsed by Gojek. I started it to learn more deeply about HTTP transport and asyncio_
