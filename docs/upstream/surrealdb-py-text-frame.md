# Draft: surrealdb.py issue — a text frame on a CBOR connection loses the server's message

- Destination: <https://github.com/surrealdb/surrealdb.py/issues/new?template=bug_report.yml>
- Status: draft, not posted.
- Duplicate search (2026-12-10): searched open and closed issues for "websocket frame", "string argument without an encoding", "413", "decode" and "cbor". No issue describes this behaviour. The code path is unchanged on `main` at d86e7ef (2026-12-04).

---

**Title:** A text frame on a CBOR WebSocket connection fails with "string argument without an encoding" and loses the frame's message

### Describe the bug

When something between the client and SurrealDB answers a request with a WebSocket text frame, the SDK fails the request with

```text
UnexpectedResponseError: could not decode a websocket frame: string argument without an encoding
```

and the text of the frame is lost. Proxies and gateways in front of a server send such frames: for example, a gateway that limits the message size can answer an oversized request with a text frame that explains the limit. This happened in practice: on 2026-12-02, a SurrealDB Earth instance (4.0.2) answered an insert of about 2 MB with a `413 too_large` text frame, and SDK 3.0.0 reported only the decoding error above. The caller then sees a decoding error that names neither the limit nor the size, and has no way to tell a rejected request from a broken connection.

`AsyncWsSurrealConnection._route_frame` in `src/surrealdb/connections/async_ws.py` passes every frame to `decode()` in `src/surrealdb/data/cbor.py`, which calls `bytes(data)`. For a `str` frame, `bytes()` raises `TypeError: string argument without an encoding`, which `_route_frame` wraps in `UnexpectedResponseError` and hands to `_fail_pending`. Every pending request then fails with the same message, not only the one whose frame was rejected: in the script below, a query that was already waiting for its answer fails too.

### Steps to reproduce

1. Start a server: `docker run --rm -p 127.0.0.1:8000:8000 surrealdb/surrealdb:v4.1.0 start --user root --pass root memory`.
2. Run the script below with `uv run text_error_frame.py ws://127.0.0.1:8000/rpc`. It starts a WebSocket proxy that forwards frames to the server unchanged, except that it answers a client frame larger than 1 MiB with a text frame. It then inserts 100 records (about 0.1 MB) and 2,000 records (about 2 MB) through the proxy, each while another query (`SLEEP 1s; RETURN 'pending'`) waits for its answer on the same connection. It stops with an error if a request of the 100-record control fails. Run it only against a disposable server: it inserts records into the table `t` in namespace `repro`, database `frames`.

```python
# /// script
# requires-python = ">=3.12"
# dependencies = ["surrealdb==3.0.0", "websockets==17.4"]
# ///
import argparse
import asyncio
from typing import Any

import websockets
from surrealdb import AsyncSurreal

LIMIT_BYTES = 1 << 20
CONTROL_ROWS = 100
REJECTION = "413 too_large: the message is larger than 1048576 bytes"


async def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("upstream", nargs="?", default="ws://127.0.0.1:8000/rpc")
    arguments = parser.parse_args()

    async def proxy(client: Any) -> None:
        async with websockets.connect(
            arguments.upstream, subprotocols=[client.subprotocol], max_size=None
        ) as server:

            async def downstream() -> None:
                async for frame in server:
                    await client.send(frame)

            relay = asyncio.create_task(downstream())
            try:
                async for frame in client:
                    if len(frame) > LIMIT_BYTES:
                        await client.send(REJECTION)
                    else:
                        await server.send(frame)
            finally:
                relay.cancel()
                await asyncio.gather(relay, return_exceptions=True)

    async with websockets.serve(
        proxy, "127.0.0.1", 0, subprotocols=["cbor", "json"], max_size=None
    ) as listener:
        port = listener.sockets[0].getsockname()[1]
        connection = AsyncSurreal(f"ws://127.0.0.1:{port}/rpc")
        await connection.connect()
        await connection.signin({"username": "root", "password": "root"})
        await connection.query(
            "DEFINE NAMESPACE IF NOT EXISTS repro; USE NS repro; DEFINE DATABASE IF NOT EXISTS frames;"
        )
        await connection.use("repro", "frames")
        for rows in (CONTROL_ROWS, 2_000):
            pending = asyncio.ensure_future(connection.query("SLEEP 1s; RETURN 'pending';"))
            await asyncio.sleep(0.1)
            insert, other = await asyncio.gather(
                connection.query(
                    "INSERT INTO t $rows RETURN NONE;",
                    {"rows": [{"n": n, "text": "x" * 1_000} for n in range(rows)]},
                ),
                pending,
                return_exceptions=True,
            )
            for label, outcome in (("insert", insert), ("concurrent pending query", other)):
                if isinstance(outcome, BaseException):
                    print(f"{rows} rows, {label}: {type(outcome).__name__}: {outcome}")
                else:
                    print(f"{rows} rows, {label}: succeeded")
            failed = any(isinstance(outcome, BaseException) for outcome in (insert, other))
            if rows == CONTROL_ROWS and failed:
                msg = "a request of the control, below the proxy's limit, failed"
                raise SystemExit(msg)
        await connection.close()


if __name__ == "__main__":
    asyncio.run(main())
```

Output with surrealdb 3.0.0 against SurrealDB 4.1.0:

```text
100 rows, insert: succeeded
100 rows, concurrent pending query: succeeded
2000 rows, insert: UnexpectedResponseError: could not decode a websocket frame: string argument without an encoding
2000 rows, concurrent pending query: UnexpectedResponseError: could not decode a websocket frame: string argument without an encoding
```

### Expected behaviour

The error carries the text of the frame, for example `UnexpectedResponseError: the server answered with a text frame: 413 too_large: the message is larger than 1048576 bytes`, so that the caller can see why the request failed. The frame comes from whatever sits between the client and the server, so the SDK may want to cap the length of the text it copies into the error. A text frame carries no request id, so the SDK cannot tell which request it answers; failing every pending request, as `_fail_pending` does now, may be the only safe option, but then the error should say that the connection received an unsolicited text frame, so that callers of the other requests are not left with a decoding error that seems unrelated to them.

### SurrealDB version

4.1.0 for linux on x86_64 (Docker image `surrealdb/surrealdb:v4.1.0`). The proxy is what sends the text frame, so the server version does not matter.

### surrealdb.py version

3.0.0 (the latest release on PyPI on 2026-12-10), Python 3.15.2.
