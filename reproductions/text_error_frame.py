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
    parser.add_argument("--require-rejection-text", action="store_true")
    arguments = parser.parse_args()
    intercepted: list[int] = []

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
                        intercepted.append(len(frame))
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
            if rows == CONTROL_ROWS:
                if intercepted or any(
                    isinstance(outcome, BaseException) for outcome in (insert, other)
                ):
                    msg = "the below-limit control did not pass through the proxy"
                    raise SystemExit(msg)
            elif len(intercepted) != 1 or not isinstance(insert, BaseException):
                msg = "expected exactly one oversized frame and a failed insert"
                raise SystemExit(msg)
        print(f"proxy rejected one {intercepted[0]} byte frame")
        if isinstance(insert, BaseException) and REJECTION in str(insert):
            print("SDK preserved the proxy rejection")
        elif arguments.require_rejection_text:
            msg = "SDK did not preserve the proxy rejection"
            raise SystemExit(msg)
        else:
            print("SDK lost the proxy rejection text")
        await connection.close()


if __name__ == "__main__":
    asyncio.run(main())
