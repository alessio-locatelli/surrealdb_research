# /// script
# requires-python = ">=3.12"
# dependencies = ["websockets==17.4"]
# ///
import argparse
import asyncio
import itertools
import json
from collections import Counter
from typing import Any

import websockets

TIMEOUT_S = 60


class Rpc:
    def __init__(self, socket: Any) -> None:
        self._socket = socket
        self._ids = itertools.count(1)
        self._pending: dict[int, asyncio.Future[Any]] = {}
        self._reader = asyncio.create_task(self._read())

    async def _read(self) -> None:
        failure: BaseException = ConnectionError("the server closed the connection")
        try:
            async for message in self._socket:
                unexpected = self._deliver(message)
                if unexpected is not None:
                    failure = unexpected
                    break
        except (websockets.ConnectionClosedError, json.JSONDecodeError) as error:
            failure = error
        for pending in self._pending.values():
            if not pending.done():
                pending.set_exception(failure)
        self._pending.clear()

    def _deliver(self, message: str) -> BaseException | None:
        answer = json.loads(message)
        try:
            pending = self._pending.pop(answer["id"])
        except KeyError:
            return RuntimeError(f"unexpected answer: {message[:200]}")
        pending.set_result(answer)
        return None

    async def call(self, method: str, *params: object) -> Any:
        if self._reader.done():
            msg = "the connection is no longer read"
            raise ConnectionError(msg)
        request = next(self._ids)
        future = self._pending[request] = asyncio.get_running_loop().create_future()
        try:
            await self._socket.send(json.dumps({"id": request, "method": method, "params": params}))
            answer = await asyncio.wait_for(future, TIMEOUT_S)
        finally:
            self._pending.pop(request, None)
        if "error" in answer:
            raise RuntimeError(answer["error"])
        return answer["result"]

    async def close(self) -> None:
        await self._socket.close()
        await asyncio.gather(self._reader, return_exceptions=True)

    async def query(self, sql: str) -> list[Any]:
        statements = await self.call("query", sql)
        for statement in statements:
            if statement["status"] != "OK":
                raise RuntimeError(statement["result"])
        return [statement["result"] for statement in statements]


async def open_rpc(url: str) -> Rpc:
    socket = await websockets.connect(url, subprotocols=["json"], max_size=None)
    rpc = Rpc(socket)
    await rpc.call("signin", {"user": "root", "pass": "root"})
    await rpc.query(
        "DEFINE NAMESPACE IF NOT EXISTS repro; USE NS repro; DEFINE DATABASE IF NOT EXISTS scan;"
    )
    await rpc.call("use", "repro", "scan")
    return rpc


async def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("url", nargs="+", help="for example ws://127.0.0.1:8000/rpc")
    parser.add_argument("--rows", type=int, default=2000)
    parser.add_argument("--concurrency", type=int, default=3)
    parser.add_argument("--rounds", type=int, default=50)
    arguments = parser.parse_args()
    expected = Counter(range(arguments.rows))
    for url in arguments.url:
        rpc = await open_rpc(url)
        others = [await open_rpc(url) for _ in range(arguments.concurrency)]
        try:
            version = await rpc.call("version")
            await rpc.query(
                "REMOVE TABLE IF EXISTS t; DEFINE TABLE t SCHEMALESS;"
                f" FOR $i IN 0..{arguments.rows} {{ CREATE t SET n = $i RETURN NONE; }};"
            )
            (stored,) = await rpc.query("SELECT VALUE n FROM t;")
            if Counter(stored) != expected:
                raise SystemExit(f"{url}: the table does not hold n = 0 to {arguments.rows - 1}")
            print(
                f"{url} {version}: {len(stored)} rows; EXPLAIN:",
                *await rpc.query("EXPLAIN SELECT n FROM t;"),
            )
            for mode in ("sequential", "one connection", "separate connections"):
                lengths: Counter[tuple[int, ...]] = Counter()
                wrong = 0
                for _ in range(arguments.rounds):
                    targets = (
                        others if mode == "separate connections" else [rpc] * arguments.concurrency
                    )
                    calls = [target.query("SELECT VALUE n FROM t;") for target in targets]
                    if mode == "sequential":
                        answers = [await call for call in calls]
                    else:
                        answers = await asyncio.gather(*calls)
                    lengths[tuple(len(answer[0]) for answer in answers)] += 1
                    wrong += any(Counter(answer[0]) != expected for answer in answers)
                print(
                    f"  {mode}: {wrong} of {arguments.rounds} rounds returned other than every n once;"
                    f" rows per query: {dict(lengths)}"
                )
        finally:
            for connection in (rpc, *others):
                await connection.close()


if __name__ == "__main__":
    asyncio.run(main())
