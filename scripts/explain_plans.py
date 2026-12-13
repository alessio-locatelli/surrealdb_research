import argparse
import asyncio
import json
import re
from collections import Counter
from pathlib import Path

from surrealdb.types import Value

from surrealdb_research.cli import POSITIVE, endpoint, is_local
from surrealdb_research.dataset import REFERENCE_TIME, SCALE_ROWS, Scale, make_universe, snapshot
from surrealdb_research.engines.base import IndexSet
from surrealdb_research.engines.surreal import _COVERAGE, _ITINERARIES, SurrealEngine, _aware
from surrealdb_research.queries import DIRECTIONS, coverage_request, itineraries_request

OPERATORS = re.compile(r"\b(\w*Scan\w*|Bitmap\w+|IndexLookup)\b")


async def explain(
    url: str, scale: Scale, count: int, indexes: IndexSet, output: Path | None
) -> None:
    universe = make_universe(20261201)
    hubs = universe.hubs(count)
    coverage = coverage_request(hubs, universe.remote, REFERENCE_TIME)
    itineraries = itineraries_request(hubs, REFERENCE_TIME)
    common: dict[str, Value] = {
        "fresh_since": coverage.fresh_since,
        "start": _aware(coverage.start),
        "end": _aware(coverage.end),
        "max_base_price": coverage.max_base_price,
        "refreshed_since": itineraries.refreshed_since,
        "now": itineraries.now,
        "horizon": itineraries.horizon,
    }
    engine = SurrealEngine(url, url)
    records = []
    await engine.open(1)
    try:
        await engine.reset()
        await engine.load(list(snapshot(universe, SCALE_ROWS[scale]).values()))
        await engine.create_indexes(indexes)
        version = (await engine.describe())["version"]
        for label, templates in (("coverage", _COVERAGE), ("itineraries", _ITINERARIES)):
            for direction in DIRECTIONS:
                statement = templates[direction].format(index=0).strip().removesuffix(";")
                plans: Counter[str] = Counter()
                for hub in hubs:
                    variables = {**common, "hub_0": hub, "remote_0": list(coverage.remote[hub])}
                    answer = await engine._query(0, f"EXPLAIN {statement};", variables)
                    plans[", ".join(sorted(set(OPERATORS.findall(str(answer.value)))))] += 1
                    if output is not None:
                        records.append(
                            {
                                "endpoint": endpoint(url),
                                "version": version,
                                "scale": scale,
                                "indexes": indexes,
                                "kind": label,
                                "direction": direction,
                                "statement": statement,
                                "variables": variables,
                                "plan": answer.value,
                            }
                        )
                found = "; ".join(
                    f"{operators} ({stops} stops)" for operators, stops in plans.items()
                )
                print(f"{endpoint(url)} {version} {label} {direction.value}: {found}")
    finally:
        await engine.close()
    if output is not None:
        with output.open("a", encoding="utf-8") as stream:
            for record in records:
                stream.write(json.dumps(record, default=str) + "\n")


async def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("url", nargs="+", help="for example ws://127.0.0.1:18410/rpc")
    parser.add_argument("--scale", type=Scale, choices=list(Scale), default=Scale.SMALL)
    parser.add_argument("--hubs", type=POSITIVE, default=12, help="explain the N busiest stops")
    parser.add_argument("--indexes", type=IndexSet, choices=list(IndexSet), default=IndexSet.FULL)
    parser.add_argument("--output", type=Path, help="append full plans and parameters as JSONL")
    parser.add_argument(
        "--allow-remote",
        action="store_true",
        help="allow servers that are not on this machine; their table is dropped and recreated",
    )
    arguments = parser.parse_args()
    remote = [url for url in arguments.url if not is_local(url)]
    if remote and not arguments.allow_remote:
        hosts = ", ".join(endpoint(url) for url in remote)
        parser.error(f"{hosts} not on this machine; pass --allow-remote to use them")
    for url in arguments.url:
        await explain(url, arguments.scale, arguments.hubs, arguments.indexes, arguments.output)


if __name__ == "__main__":
    asyncio.run(main())
