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
