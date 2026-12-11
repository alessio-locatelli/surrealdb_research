# Draft: SurrealDB issue — concurrent table scans on SurrealKV silently return too few rows

- Destination: <https://github.com/surrealdb/surrealdb/issues/new?template=1-bug.yml>
- Status: draft, not posted.
- Duplicate search (2026-12-10): searched open and closed issues for "morsel", "256 rows", "returns fewer rows", "missing records", "concurrent missing", "truncated results", "surrealkv scan" and "websocket concurrent queries". No issue describes this behaviour.

---

**Title:** Concurrent table scans on SurrealKV silently return too few rows (4.1.0 and 4.2.0 nightly; 4.0.2 with wider records; not 3.3.5)

### What component does this affect?

SurrealDB Server

### Describe the bug

On SurrealDB 4.x with the SurrealKV storage engine, a `SELECT` that the planner executes as a `TableScan` sometimes returns only part of the table when other table scans run at the same time. The response has status `OK` and contains no error, so the client cannot tell that rows are missing. Sent one after another, the same queries always return every row. Queries planned as an `IndexScan` were not affected in any run.

In the minimal reproduction below, three identical `SELECT VALUE n FROM t` queries over an unchanged 2,000-row table are sent at once on one WebSocket connection. On 4.1.0 the first of the three returned exactly 256 rows in 91 of 100 rounds; the other two always returned all 2,000 rows, each exactly once. 256 is the default of `morsel_split_rows` in `surrealdb/core/src/exec/config.rs` at v4.0.2 ("the entries a pipeline's coordinator reads before it may split its remaining input into morsels"). With `SURREAL_MORSEL_SPLIT_ROWS=18446744073709551615`, the truncated query returned 500 rows instead of 256 (84 of 100 rounds), so the setting changes where the scan stops but does not prevent it. With `SURREAL_SCAN_BATCH_SIZE=100`, it still returned 256 rows, in 31 of 100 rounds on one connection. I have not identified the cause in the source.

Rounds in which a query did not return every row exactly once, out of 100, with the minimal reproduction (2,000 rows, three concurrent queries, `uv run truncated_scan.py ws://127.0.0.1:8000/rpc --rounds 100`):

| Server                         | Storage   | Sequential | Concurrent, one connection | Concurrent, separate connections |
| ------------------------------ | --------- | ---------: | -------------------------: | -------------------------------: |
| 4.1.0                          | SurrealKV |          0 | **91** (256 rows returned) |                                0 |
| 4.2.0-nightly+20261209.b957e6d | SurrealKV |          0 | **91** (256 rows returned) |                                0 |
| 4.0.2                          | SurrealKV |          0 |                          0 |                                0 |
| 4.1.0                          | memory    |          0 |                          0 |                                0 |
| 4.0.2                          | memory    |          0 |                          0 |                                0 |
| 3.3.5                          | SurrealKV |          0 |                          0 |                                0 |
| 3.3.5                          | RocksDB   |          0 |                          0 |                                0 |

Every server started with empty storage. In an earlier run of 100 rounds, the nightly and 4.1.0 with `SURREAL_SCAN_BATCH_SIZE=100` also returned 256 rows once each on separate connections.

This minimal reproduction does not fail on 4.0.2. A second reproduction, with wider records, fails on 4.0.2 as well as on 4.1.0, and also over separate connections and HTTP. It loads 20,000 schemaless records of nine fields (strings of up to 1,200 characters, datetimes, numbers) with a unique index on six of them, and sends six filtered `SELECT`s at once: three use the unique index (`IndexScan`) and three filter on a field without an index (`TableScan`, `pre_decode_filter: yes`). The returned records are compared, as multisets, with those computed independently in the client. Rounds with a wrong result, out of 100:

| Server | Storage   | Sequential | One WebSocket connection | Six WebSocket connections | Six HTTP connections |
| ------ | --------- | ---------: | -----------------------: | ------------------------: | -------------------: |
| 4.0.2  | SurrealKV |          0 |                       23 |                        11 |                   12 |
| 4.1.0  | SurrealKV |          0 |                       29 |                        14 |                   10 |
| 4.0.2  | memory    |          0 |                        0 |                         0 |                    0 |
| 4.1.0  | memory    |          0 |                        0 |                         0 |                    0 |
| 3.3.5  | SurrealKV |          0 |                        0 |                         0 |                    0 |
| 3.3.5  | RocksDB   |          0 |                        0 |                         0 |                    0 |

Every wrong result lacked rows and never contained extra or repeated ones, and every missing row came from a `TableScan` query. With an index on the filtered field, so that all six queries used an `IndexScan`, 4.0.2 and 4.1.0 returned correct results in 100 of 100 rounds on one connection and on six connections. Restarting the server between loading and querying did not prevent it: on 4.1.0, after a restart, the second reproduction returned rows missing in 33 of 100 rounds on one WebSocket connection, 17 on six connections and 15 over HTTP, and none sequentially (see "Steps to reproduce").

The defect first showed up in a local replay of an application workload on 4.0.2 with SurrealKV, before these scripts existed. With only a composite natural-key index, the replay's concurrent reads returned too few rows in 7 of 28 runs, without an error: up to 12 of about 1,100 itinerary rows were missing, and in 2 runs the coverage counts computed from the stored rows were lower too. Six of its reads sent at once on one connection lost 1 or 2 of about 2,500 rows in 4 of 5 rounds, always from the three that the planner ran as table scans; sent one after another they returned every row in 5 of 5 rounds, as did 3.3.5 either way. With secondary indexes on the filtered fields, every run returned complete results, so it was a change of indexes, not of queries, that exposed the defect. The replay's data and code are not public; the scripts below are the reproducible evidence.

Both reproductions use raw clients or the Python SDK only to send requests; the first one uses neither the SDK nor CBOR, and the second one also fails over HTTP, so I believe the rows are lost on the server.

### Steps to reproduce

1. Start a server with SurrealKV:

   ```sh
   docker run --rm --user root -p 127.0.0.1:8000:8000 surrealdb/surrealdb:v4.1.0 \
     start --user root --pass root 'surrealkv:/data/database?sync=every'
   ```

2. Run the script below with `uv run truncated_scan.py ws://127.0.0.1:8000/rpc` (or `pip install websockets==17.4` and `python truncated_scan.py ws://127.0.0.1:8000/rpc`). It creates the namespace `repro`, the database `scan` and the table `t` with 2,000 records `{ n: 0..1999 }`, checks that the table holds each n once, then runs 50 rounds of three `SELECT VALUE n FROM t;` sequentially, at once on one connection, and at once on three connections, and counts the rounds in which an answer did not contain every n exactly once. Run it only against a disposable server: it removes and recreates the table `t` in namespace `repro`, database `scan`.

```python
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
```

Output on 4.1.0 with `--rounds 100`:

```text
ws://127.0.0.1:18410/rpc surrealdb-4.1.0: 2000 rows; EXPLAIN: SelectProject [ctx: Db] [projections: n]
    TableScan [ctx: Db] [table: t, direction: Forward]

  sequential: 0 of 100 rounds returned other than every n once; rows per query: {(2000, 2000, 2000): 100}
  one connection: 91 of 100 rounds returned other than every n once; rows per query: {(256, 2000, 2000): 91, (2000, 2000, 2000): 9}
  separate connections: 0 of 100 rounds returned other than every n once; rows per query: {(2000, 2000, 2000): 100}
```

Three parallel `curl` requests to `/sql` against the same table did not reproduce it in 20 rounds, nor did `curl --parallel --parallel-immediate` against `/rpc` with JSON; I suspect their requests overlap less than requests sent on one WebSocket connection.

The other rows of the two tables and the settings mentioned above come from the same `docker run` with one change each, and from the same script invocations with `--rounds 100`:

| Configuration                              | Change to the `docker run` command of step 1                                                                                  |
| ------------------------------------------ | ----------------------------------------------------------------------------------------------------------------------------- |
| 4.0.2 or 3.3.5 on SurrealKV                | image `surrealdb/surrealdb:v4.0.2` or `surrealdb/surrealdb:v3.3.5`                                                            |
| 4.2.0-nightly+20261209.b957e6d             | image `surrealdb/surrealdb@sha256:c45bb6680f46a1d2b62bf08c1bee4d0726551fceffe23df4acb5a4cb86ac7c95`                           |
| memory                                     | the last argument `memory` instead of `'surrealkv:/data/database?sync=every'`                                                 |
| 3.3.5 on RocksDB                           | image `surrealdb/surrealdb:v3.3.5`, last argument `'rocksdb:/data/database?sync=every'`                                       |
| 4.1.0, `SURREAL_MORSEL_SPLIT_ROWS` at most | `-e SURREAL_MORSEL_SPLIT_ROWS=18446744073709551615` before the image; `truncated_scan.py` then returned 500 rows in 84 rounds |
| 4.1.0, `SURREAL_SCAN_BATCH_SIZE=100`       | `-e SURREAL_SCAN_BATCH_SIZE=100` before the image; `truncated_scan.py` returned 256 rows in 31 rounds                         |

The restart check loads the table with `concurrent_scan.py ws://127.0.0.1:8000/rpc --rounds 1`, restarts the container with `docker restart`, then runs `concurrent_scan.py ws://127.0.0.1:8000/rpc --reuse --rounds 100 --mode sequential concurrent connections http`, which queries the existing table without loading it again.

The second reproduction, with wider records and filters, uses the Python SDK 3.0.0 and needs the same server. Its table above comes from `uv run concurrent_scan.py ws://127.0.0.1:8000/rpc --rounds 100 --mode sequential concurrent connections http` (one WebSocket connection is `concurrent`, six are `connections`); `--indexes secondary` adds the index under which every query is an `IndexScan`. Unless given `--reuse`, it removes and recreates the table `route_plan` in namespace `repro`, database `concurrent_scan`.

<details>
<summary>concurrent_scan.py</summary>

```python
# /// script
# requires-python = ">=3.12"
# dependencies = ["surrealdb==3.0.0"]
# ///
import argparse
import asyncio
import random
import string
from collections import Counter
from collections.abc import Sequence
from datetime import UTC, datetime, timedelta
from typing import Any
from urllib.parse import urlsplit, urlunsplit

from surrealdb import AsyncSurreal

REFERENCE = datetime(2026, 12, 1, tzinfo=UTC)
KEY = ("origin", "destination", "depart", "arrive", "operator", "number")
FIELDS = (*KEY, "price", "capacity", "link")


def stops(rng: random.Random, count: int) -> list[str]:
    codes: set[str] = set()
    while len(codes) < count:
        codes.add("".join(rng.choices(string.ascii_uppercase, k=3)))
    return sorted(codes)


def generate(seed: int, rows: int, stop_count: int) -> list[dict[str, Any]]:
    rng = random.Random(seed)
    codes = stops(rng, stop_count)
    weights = [1 / (rank + 1) for rank in range(len(codes))]
    found: dict[tuple[object, ...], dict[str, Any]] = {}
    while len(found) < rows:
        origin, destination = rng.choices(codes, weights, k=2)
        if origin == destination:
            continue
        depart = REFERENCE + timedelta(minutes=5 * rng.randrange(60 * 24 * 12))
        row = {
            "origin": origin,
            "destination": destination,
            "depart": depart,
            "arrive": depart + timedelta(minutes=rng.randrange(45, 600)),
            "operator": "".join(rng.choices(string.ascii_uppercase, k=2)),
            "number": rng.randrange(1, 9999),
            "price": round(rng.uniform(15, 900), 2),
            "capacity": rng.randrange(1, 9),
            "link": "https://example.invalid/"
            + "".join(rng.choices(string.ascii_letters, k=rng.randrange(200, 1200))),
        }
        found.setdefault(tuple(row[field] for field in KEY), row)
    return list(found.values())


def statement(field: str) -> str:
    return (
        f"SELECT {', '.join(KEY)} FROM route_plan WHERE {field} = $stop"
        " AND depart >= $start AND depart <= $end"
    )


def expected(
    rows: Sequence[dict[str, Any]],
    field: str,
    stop: str,
    start: datetime,
    end: datetime,
) -> Counter[tuple[object, ...]]:
    return Counter(
        tuple(row[name] for name in KEY)
        for row in rows
        if row[field] == stop and start <= row["depart"] <= end
    )


def returned(answer: list[dict[str, Any]]) -> Counter[tuple[object, ...]]:
    return Counter(
        tuple(
            row[name].replace(tzinfo=UTC)
            if isinstance(row[name], datetime) and row[name].tzinfo is None
            else row[name]
            for name in KEY
        )
        for row in answer
    )


async def connect(url: str, namespace: str, database: str) -> Any:
    connection = AsyncSurreal(url)
    await connection.connect()
    await connection.signin({"username": "root", "password": "root"})
    await connection.use(namespace, database)
    return connection


async def run(connection: Any, sql: str, variables: dict[str, Any]) -> list[Any]:
    response = await connection.query_raw(sql, variables)
    if "error" in response:
        raise RuntimeError(response["error"])
    statements = response["result"]
    failed = [found for found in statements if found["status"] != "OK"]
    if failed:
        raise RuntimeError(failed[0]["result"])
    return [found["result"] for found in statements]


async def seed(connection: Any, rows: list[dict[str, Any]], indexes: str) -> None:
    await run(
        connection, "REMOVE TABLE IF EXISTS route_plan; DEFINE TABLE route_plan SCHEMALESS;", {}
    )
    for start in range(0, len(rows), 1000):
        await run(
            connection,
            "INSERT INTO route_plan $rows RETURN NONE;",
            {"rows": rows[start : start + 1000]},
        )
    await run(
        connection,
        f"DEFINE INDEX route_plan_key ON route_plan FIELDS {', '.join(KEY)} UNIQUE;",
        {},
    )
    if indexes == "secondary":
        await run(
            connection,
            "DEFINE INDEX route_plan_destination ON route_plan FIELDS destination, depart;",
            {},
        )
    (count,) = await run(connection, "RETURN count(SELECT id FROM route_plan);", {})
    assert count == len(rows), (count, len(rows))


async def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("url", nargs="+")
    parser.add_argument("--rows", type=int, default=20_000)
    parser.add_argument("--stops", type=int, default=60)
    parser.add_argument("--hubs", type=int, default=3)
    parser.add_argument("--rounds", type=int, default=10)
    parser.add_argument("--seed", type=int, default=20261201)
    parser.add_argument("--indexes", choices=("key", "secondary"), default="key")
    parser.add_argument(
        "--mode",
        choices=("concurrent", "sequential", "connections", "http"),
        nargs="+",
        default=["concurrent", "sequential"],
    )
    parser.add_argument(
        "--fields",
        nargs="+",
        choices=("origin", "destination"),
        default=["origin", "destination"],
    )
    parser.add_argument("--reuse", action="store_true")
    parser.add_argument("--show", action="store_true")
    arguments = parser.parse_args()
    rows = generate(arguments.seed, arguments.rows, arguments.stops)
    origins = Counter(row["origin"] for row in rows)
    hubs = sorted(origins, key=lambda code: (-origins[code], code))[: arguments.hubs]
    start, end = REFERENCE + timedelta(days=1), REFERENCE + timedelta(days=11)
    variables = [
        {"stop": hub, "start": start, "end": end} for hub in hubs for _ in ("origin", "destination")
    ]
    queries = [(field, hub) for hub in hubs for field in arguments.fields]
    wanted = [expected(rows, field, hub, start, end) for field, hub in queries]
    print(
        f"rows={len(rows)} hubs={hubs} expected={[found.total() for found in wanted]}"
        f" total={sum(found.total() for found in wanted)}"
    )
    for url in arguments.url:
        connection = await connect(url, "repro", "concurrent_scan")
        version = await connection.version()
        if not arguments.reuse:
            await seed(connection, rows, arguments.indexes)
        plans = await run(
            connection,
            ";".join(f"EXPLAIN {statement(field)}" for field in arguments.fields),
            variables[0],
        )
        print(f"\n{url} {version} indexes={arguments.indexes}")
        for field, plan in zip(arguments.fields, plans, strict=True):
            print(f"  plan {field}: {plan}")
        parts = urlsplit(url)
        http_url = urlunsplit(
            parts._replace(
                scheme={"ws": "http", "wss": "https"}[parts.scheme],
                path=parts.path.removesuffix("/rpc"),
            )
        )
        extra = [
            await connect(url, "repro", "concurrent_scan")
            for _ in queries
            if "connections" in arguments.mode
        ]
        http = [
            await connect(http_url, "repro", "concurrent_scan")
            for _ in queries
            if "http" in arguments.mode
        ]
        for mode in arguments.mode:
            failures = 0
            for round_number in range(arguments.rounds):
                calls = [
                    run(
                        target,
                        statement(field),
                        {"stop": hub, "start": start, "end": end},
                    )
                    for (field, hub), target in zip(
                        queries,
                        {"connections": extra, "http": http}.get(mode, [connection] * len(queries)),
                        strict=True,
                    )
                ]
                if mode == "sequential":
                    answers = [await call for call in calls]
                else:
                    answers = await asyncio.gather(*calls)
                missing = []
                for (field, hub), want, (answer,) in zip(queries, wanted, answers, strict=True):
                    got = returned(answer)
                    if got != want:
                        missing.append(
                            f"{field}={hub}: -{(want - got).total()} +{(got - want).total()}"
                        )
                        if arguments.show:
                            print(
                                "   missing",
                                sorted((want - got).elements()),
                                "extra or repeated",
                                sorted((got - want).elements()),
                            )
                if missing:
                    failures += 1
                    print(f"  {mode} round {round_number}: {'; '.join(missing)}")
            print(f"  {mode}: {failures} of {arguments.rounds} rounds returned wrong rows")
        for target in [connection, *extra, *http]:
            await target.close()


if __name__ == "__main__":
    asyncio.run(main())
```

</details>

### Expected behaviour

Every query returns all 2,000 rows, as it does when the queries run one after another, on the memory engine, and on 3.3.5. If a scan cannot complete, the server reports an error instead of a successful partial result.

### SurrealDB version

4.1.0 for linux on x86_64 (Docker image `surrealdb/surrealdb:v4.1.0@sha256:815b6c5014bba3d4056cceae3f2cd5bfe0264fb55033ee2298978a190b91d56e`). Also observed on `nightly` (`4.2.0-nightly+20261209.b957e6d`, `sha256:c45bb6680f46a1d2b62bf08c1bee4d0726551fceffe23df4acb5a4cb86ac7c95`). Observed on `v4.0.2@sha256:78f3d9b702c9c5b4d8b3906d53b9936c641d20c6427a1414978deda5523f47a6` only with the second reproduction. Not observed on `v3.3.5@sha256:3db515b88e79737aa828c05fbf1515748004ba57495ff89a013851cc3f1ad4b9` with RocksDB or SurrealKV.

Each server ran in Podman 6.2.1 with 2 CPUs and 8 GiB, `sync=every`, on an 8-thread AMD Ryzen 3 210 under Linux 7.3.
