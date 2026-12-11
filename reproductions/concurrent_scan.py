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
