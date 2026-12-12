import argparse
import asyncio
import statistics

from surrealdb.types import Value

from surrealdb_research.cli import POSITIVE, endpoint, is_local
from surrealdb_research.dataset import REFERENCE_TIME, SCALE_ROWS, Scale, make_universe, snapshot
from surrealdb_research.engines.base import IndexSet
from surrealdb_research.engines.surreal import (
    _COVERAGE,
    SurrealEngine,
    _aware,
    _coverage_result,
)
from surrealdb_research.queries import (
    DIRECTIONS,
    CoverageRequest,
    Direction,
    Model,
    coverage_request,
)

SELECTIVE = {
    Direction.DEPARTING: "route_plan_secondary_0",
    Direction.ARRIVING: "route_plan_secondary_1",
}
PLANS = ("planner's choice", "WITH INDEX on the hub's index")


def statements(request: CoverageRequest) -> tuple[dict[str, str], dict[str, Value]]:
    variables: dict[str, Value] = {
        "fresh_since": request.fresh_since,
        "start": _aware(request.start),
        "end": _aware(request.end),
        "max_base_price": request.max_base_price,
    }
    plain, hinted = [], []
    for index, hub in enumerate(request.hubs):
        variables[f"hub_{index}"] = hub
        variables[f"remote_{index}"] = list(request.remote[hub])
        for direction in DIRECTIONS:
            statement = _COVERAGE[direction].format(index=index)
            plain.append(statement)
            hinted.append(
                statement.replace(
                    "FROM route_plan WHERE",
                    f"FROM route_plan WITH INDEX {SELECTIVE[direction]} WHERE",
                )
            )
    return dict(zip(PLANS, (" ".join(plain), " ".join(hinted)), strict=True)), variables


async def measure(url: str, scale: Scale, repeats: int) -> None:
    universe = make_universe(20261201)
    route_plans = snapshot(universe, SCALE_ROWS[scale])
    request = coverage_request(universe.hubs(3), universe.remote, REFERENCE_TIME)
    engine = SurrealEngine(url, url)
    await engine.open(1)
    try:
        await engine.reset()
        await engine.load(list(route_plans.values()))
        await engine.create_indexes(IndexSet.FULL)
        expected = Model(dict(route_plans)).coverage(request)
        if (await engine.coverage(0, request)).value != expected:
            raise SystemExit(f"{endpoint(url)}: the planner's aggregate differs from the model")
        queries, variables = statements(request)
        times: dict[str, list[float]] = {plan: [] for plan in PLANS}
        for repeat in range(repeats):
            for plan in PLANS[repeat % 2 :] + PLANS[: repeat % 2]:
                answer = await engine._query(0, queries[plan], variables)
                if _coverage_result(request, answer.value) != expected:
                    raise SystemExit(f"{endpoint(url)}: {plan} returned a different aggregate")
                times[plan].append(answer.server_ms or 0.0)
        version = (await engine.describe())["version"]
        medians = ", ".join(f"{plan} {statistics.median(times[plan]):.0f} ms" for plan in PLANS)
        print(
            f"{endpoint(url)} {version}: six coverage statements,"
            f" median server time of {repeats} runs: {medians};"
            " both plans returned the model's aggregate"
        )
    finally:
        await engine.close()


async def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("url", nargs="+", help="for example ws://127.0.0.1:18410/rpc")
    parser.add_argument("--scale", type=Scale, choices=list(Scale), default=Scale.MEDIUM)
    parser.add_argument("--repeats", type=POSITIVE, default=7)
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
        await measure(url, arguments.scale, arguments.repeats)


if __name__ == "__main__":
    asyncio.run(main())
