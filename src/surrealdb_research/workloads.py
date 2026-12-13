import asyncio
import enum
import random
import time
from collections.abc import Awaitable, Callable, Collection, Iterable, Mapping, Sequence
from datetime import timedelta
from functools import partial
from typing import Final, NamedTuple

from surrealdb_research._types import (
    AwareDatetime,
    NonNegativeInt,
    PositiveInt,
    Probability,
    StopCode,
)
from surrealdb_research.dataset import (
    HORIZON,
    REFERENCE_TIME,
    SCALE_ROWS,
    Key,
    RoutePlan,
    RoutePlanFactory,
    Scale,
    Scenario,
    Universe,
    distinct_needed,
    fingerprint,
    key_of,
    make_universe,
    new_route_plans,
    overlapping_responses,
    require_candidates,
    search_response,
    snapshot,
    touching,
    updates_needed,
)
from surrealdb_research.engines.base import (
    Engine,
    EngineError,
    IndexSet,
    OutcomeUnknownError,
    Timed,
    TransactionConflictError,
)
from surrealdb_research.queries import (
    Coverage,
    CoverageRequest,
    ItinerariesRequest,
    Model,
    StoredItineraries,
    coverage_request,
    itineraries_request,
)
from surrealdb_research.results import Check, Outcome, Recorder

SEARCH_INTERVAL: Final = timedelta(minutes=10)


class KeyOrder(enum.StrEnum):
    SORTED = "sorted"
    GIVEN = "given"
    SHUFFLED = "shuffled"


class Settings(NamedTuple):
    seed: int
    scale: Scale
    indexes: IndexSet
    keying: str
    hubs: PositiveInt
    response_rows: PositiveInt
    batch_rows: PositiveInt
    repeats: PositiveInt
    warmup: NonNegativeInt
    key_order: KeyOrder


class StateError(RuntimeError):
    pass


class Context(NamedTuple):
    settings: Settings
    universe: Universe
    model: Model
    factory: RoutePlanFactory
    hubs: tuple[StopCode, ...]
    recorder: Recorder
    order: random.Random


class Dataset(NamedTuple):
    universe: Universe
    route_plans: dict[Key, RoutePlan]


def make_dataset(seed: int, scale: Scale) -> Dataset:
    universe = make_universe(seed)
    return Dataset(universe, snapshot(universe, SCALE_ROWS[scale]))


def require_roundtrip_capacity(
    dataset: Dataset, settings: Settings, scenarios: Sequence[Scenario]
) -> None:
    hubs = frozenset(dataset.universe.hubs(settings.hubs))
    searches = settings.warmup + settings.repeats
    needed = max(
        (updates_needed(scenario, settings.response_rows) for scenario in scenarios), default=0
    )
    if needed == 0:
        return
    last = _now(len(scenarios) * searches - 1)
    guaranteed = sum(
        last <= row.depart_utc <= REFERENCE_TIME + HORIZON
        and (row.origin in hubs or row.destination in hubs)
        for row in dataset.route_plans.values()
    )
    if guaranteed >= needed:
        return
    factory = RoutePlanFactory(dataset.universe, "searches")
    stored = dict(dataset.route_plans)
    for position, scenario in enumerate(scenarios):
        for repeat in range(searches):
            response = roundtrip_response(
                factory, stored, hubs, scenario, settings, _now(position * searches + repeat)
            )
            stored.update((key_of(row), row) for row in response)


def roundtrip_response(
    factory: RoutePlanFactory,
    stored: dict[Key, RoutePlan],
    hubs: frozenset[StopCode],
    scenario: Scenario,
    settings: Settings,
    now: AwareDatetime,
) -> list[RoutePlan]:
    candidates = [] if scenario is Scenario.INSERT else touching(stored.values(), hubs, now)
    return search_response(factory, stored, candidates, hubs, scenario, settings.response_rows, now)


def require_upsert_capacity(
    dataset: Dataset, settings: Settings, searches: PositiveInt, overlaps: Sequence[Probability]
) -> None:
    hubs = frozenset(dataset.universe.hubs(settings.hubs))
    rounds = settings.warmup + settings.repeats
    for position, overlap in enumerate(overlaps):
        stored = touching(dataset.route_plans.values(), hubs, _now((position + 1) * rounds))
        require_candidates(
            distinct_needed(searches, settings.response_rows, overlap), len(stored), "distinct"
        )


async def prepare(
    engines: Sequence[Engine],
    settings: Settings,
    recorder: Recorder,
    connections: PositiveInt,
    dataset: Dataset,
) -> Context:
    universe, route_plans = dataset
    recorder.write(
        "dataset",
        seed=settings.seed,
        scale=settings.scale,
        rows=len(route_plans),
        stops=len(universe.stops),
        fingerprint=fingerprint(route_plans.values()),
    )
    for engine in engines:
        await engine.open(connections)
        await engine.reset()
        started = time.perf_counter()
        await engine.load(list(route_plans.values()))
        loaded = time.perf_counter()
        await engine.create_indexes(settings.indexes)
        indexed = time.perf_counter()
        recorder.write(
            "setup",
            engine=engine.name,
            description=await engine.describe(),
            load_ms=(loaded - started) * 1e3,
            index_ms=(indexed - loaded) * 1e3,
        )
        wrong = abs(await engine.count() - len(route_plans))
        recorder.write(
            "check",
            workload="load",
            engine=engine.name,
            key_order=settings.key_order,
            overlap=None,
            repeat=0,
            keys=len(route_plans),
            wrong=wrong,
        )
        if wrong:
            msg = (
                f"{engine.name} holds {wrong} rows more or fewer than the {len(route_plans)} loaded"
            )
            raise StateError(msg)
    return Context(
        settings=settings,
        universe=universe,
        model=Model(dict(route_plans)),
        factory=RoutePlanFactory(universe, "searches"),
        hubs=universe.hubs(settings.hubs),
        recorder=recorder,
        order=random.Random(f"order:{settings.seed}"),
    )


class Phase(NamedTuple):
    name: str
    wall_ms: float
    server_ms: float | None
    attempts: PositiveInt
    outcome: Outcome
    check: Check
    detail: str


async def timed_phase[T](
    engine: Engine,
    slot: NonNegativeInt,
    name: str,
    operation: Callable[[], Awaitable[Timed[T]]],
    *,
    sequential: bool = True,
) -> tuple[Phase, T | EngineError]:
    before = await engine.server_clock_ms(slot) if sequential else None
    started = time.perf_counter()
    try:
        answer = await operation()
    except OutcomeUnknownError as error:
        msg = f"{engine.name} {name}: {error}"
        raise OutcomeUnknownError(msg, error.committed) from error
    except EngineError as error:
        return Phase(
            name,
            (time.perf_counter() - started) * 1e3,
            None,
            error.attempts,
            "conflict" if isinstance(error, TransactionConflictError) else "error",
            "skipped",
            str(error)[:300],
        ), error
    wall_ms = (time.perf_counter() - started) * 1e3
    server_ms = answer.server_ms
    if server_ms is None and before is not None:
        after = await engine.server_clock_ms(slot)
        if after is not None and after >= before:
            server_ms = after - before
    return Phase(name, wall_ms, server_ms, answer.attempts, "ok", "skipped", ""), answer.value


def checked[T](phase: Phase, value: T | EngineError, expected: T | None) -> Phase:
    if expected is None or phase.outcome != "ok":
        return phase
    if value == expected:
        return phase._replace(check="pass")
    return phase._replace(check="fail", detail=describe_difference(expected, value))


def describe_difference(expected: object, actual: object) -> str:
    if isinstance(expected, dict) and isinstance(actual, dict):
        parts = []
        for group in sorted(expected, key=str):
            want = expected[group]
            try:
                got = actual[group]
            except KeyError:
                got = ()
            if want != got:
                parts.append(
                    f"{group}: expected {len(want)} entries, got {len(got)}"
                    if len(want) != len(got)
                    else f"{group}: {len(want)} entries with different values"
                )
        parts.extend(
            f"{group}: unexpected" for group in sorted(actual.keys() - expected.keys(), key=str)
        )
        return "; ".join(parts)[:500]
    return "values differ"


def wrong_groups[K, V](expected: Mapping[K, V], actual: Mapping[K, V]) -> NonNegativeInt:
    return sum(
        group not in expected or group not in actual or expected[group] != actual[group]
        for group in expected.keys() | actual.keys()
    )


def aggregate(phases: Sequence[Phase]) -> Phase:
    failed = next((phase for phase in phases if phase.outcome != "ok"), None)
    checks = {phase.check for phase in phases}
    check: Check = "fail" if "fail" in checks else "skipped" if "skipped" in checks else "pass"
    return Phase(
        name="total",
        wall_ms=sum(phase.wall_ms for phase in phases),
        server_ms=None,
        attempts=max(phase.attempts for phase in phases),
        outcome=failed.outcome if failed else "ok",
        check=check,
        detail="",
    )


def settled(
    phases: Sequence[Phase], wrong: NonNegativeInt, verified: Collection[str]
) -> list[Phase]:
    return [
        phase
        if phase.outcome != "ok"
        else phase._replace(check="fail")
        if wrong
        else phase._replace(check="pass")
        if phase.name in verified
        else phase
        for phase in phases
    ]


def ordered(route_plans: Iterable[RoutePlan], order: KeyOrder) -> list[RoutePlan]:
    return sorted(route_plans, key=key_of) if order is KeyOrder.SORTED else list(route_plans)


def write_phases(
    context: Context, engine: Engine, phases: Sequence[Phase], **labels: object
) -> None:
    settings = context.settings
    labels.setdefault("response_rows", settings.response_rows)
    labels.setdefault("searches", None)
    labels.setdefault("refresh", None)
    for phase in (*phases, aggregate(phases)):
        context.recorder.write(
            "measurement",
            engine=engine.name,
            scale=settings.scale,
            seed=settings.seed,
            hubs=settings.hubs,
            batch_rows=settings.batch_rows,
            indexes=settings.indexes,
            keying=settings.keying,
            key_order=settings.key_order,
            phase=phase.name,
            wall_ms=phase.wall_ms,
            server_ms=phase.server_ms,
            attempts=phase.attempts,
            outcome=phase.outcome,
            check=phase.check,
            detail=phase.detail,
            **labels,
        )


def write_round(context: Context, engine: Engine, phase: Phase, **labels: object) -> None:
    settings = context.settings
    labels.setdefault("response_rows", settings.response_rows)
    context.recorder.write(
        "measurement",
        engine=engine.name,
        scale=settings.scale,
        seed=settings.seed,
        hubs=settings.hubs,
        batch_rows=settings.batch_rows,
        indexes=settings.indexes,
        keying=settings.keying,
        key_order=settings.key_order,
        refresh=None,
        search=None,
        phase=phase.name,
        wall_ms=phase.wall_ms,
        server_ms=phase.server_ms,
        attempts=phase.attempts,
        outcome=phase.outcome,
        check=phase.check,
        detail=phase.detail,
        **labels,
    )


def round_phase(started: float, phases: Sequence[Phase], finished: float | None = None) -> Phase:
    return aggregate(phases)._replace(
        name="round",
        wall_ms=((finished or time.perf_counter()) - started) * 1e3,
    )


def write_check(
    context: Context,
    engine: Engine,
    workload: str,
    repeat: NonNegativeInt,
    keys: NonNegativeInt,
    wrong: NonNegativeInt,
    overlap: Probability | None = None,
) -> None:
    context.recorder.write(
        "check",
        workload=workload,
        engine=engine.name,
        key_order=context.settings.key_order,
        overlap=overlap,
        repeat=repeat,
        keys=keys,
        wrong=wrong,
    )


class Roundtrip(NamedTuple):
    phases: list[Phase]
    committed: tuple[RoutePlan, ...]  # empty when the upsert committed no batch or did not start


async def roundtrip(
    context: Context,
    engine: Engine,
    slot: NonNegativeInt,
    hubs: tuple[StopCode, ...],
    response: Sequence[RoutePlan],
    now: AwareDatetime,
    expected: tuple[object, object, object] | None,
    *,
    sequential: bool = True,
) -> Roundtrip:
    coverage = coverage_request(hubs, context.universe.remote, now)
    before, after, route_plans = expected if expected is not None else (None, None, None)
    phases = []
    committed: tuple[RoutePlan, ...] = ()
    for name, operation, want in (
        ("coverage", partial(engine.coverage, slot, coverage), before),
        (
            "upsert",
            partial(
                engine.upsert,
                slot,
                ordered(response, context.settings.key_order),
                context.settings.batch_rows,
            ),
            None,
        ),
        ("coverage_after", partial(engine.coverage, slot, coverage), after),
        (
            "itineraries",
            partial(engine.stored_itineraries, slot, itineraries_request(hubs, now)),
            route_plans,
        ),
    ):
        phase, answer = await timed_phase(  # type: ignore[misc]
            engine,
            slot,
            name,
            operation,  # type: ignore[arg-type]
            sequential=sequential,
        )
        phase = checked(phase, answer, want)
        phases.append(phase)
        if name == "upsert":
            committed = answer.committed if isinstance(answer, EngineError) else tuple(response)
        if phase.outcome != "ok":
            break
    return Roundtrip(phases, committed)


def _now(repeat: NonNegativeInt) -> AwareDatetime:
    return REFERENCE_TIME + SEARCH_INTERVAL * repeat


async def run_roundtrips(
    context: Context, engines: Sequence[Engine], scenarios: Sequence[Scenario]
) -> None:
    searches = context.settings.warmup + context.settings.repeats
    for position, scenario in enumerate(scenarios):
        await run_scenario(context, engines, scenario, position * searches)


def require_consistent(engine: Engine, phases: Sequence[Phase], step: str) -> None:
    if any(phase.outcome != "ok" or phase.check == "fail" for phase in phases):
        msg = (
            f"{engine.name} failed or answered wrongly in {step}; its state no longer matches"
            " the model, so later searches would not be comparable"
        )
        raise StateError(msg)


async def run_scenario(
    context: Context,
    engines: Sequence[Engine],
    scenario: Scenario,
    first: NonNegativeInt,
) -> None:
    settings = context.settings
    model = context.model
    hubs = frozenset(context.hubs)
    for repeat in range(settings.warmup + settings.repeats):
        now = _now(first + repeat)
        response = roundtrip_response(
            context.factory,
            model.route_plans,
            hubs,
            scenario,
            settings,
            now,
        )
        coverage = coverage_request(context.hubs, context.universe.remote, now)
        before = model.coverage(coverage)
        model.apply(response)
        expected = (
            before,
            model.coverage(coverage),
            model.stored_itineraries(itineraries_request(context.hubs, now)),
        )
        written = {key_of(route_plan): route_plan for route_plan in response}
        for engine in context.order.sample(list(engines), len(engines)):
            outcome = await roundtrip(context, engine, 0, context.hubs, response, now, expected)
            wrong = await wrong_rows(engine, written)
            wrong_count = abs(await engine.count() - len(model.route_plans))
            write_check(context, engine, "roundtrip_rows", repeat, len(written), wrong)
            write_check(
                context, engine, "roundtrip_count", repeat, len(model.route_plans), wrong_count
            )
            phases = settled(outcome.phases, wrong + wrong_count, {"upsert"})
            write_phases(
                context,
                engine,
                phases,
                workload="roundtrip",
                scenario=scenario,
                overlap=None,
                repeat=repeat,
                warmup=repeat < settings.warmup,
                rows=len(response),
            )
            require_consistent(engine, phases, f"{scenario} search {repeat}")


async def concurrent_read(
    engine: Engine, slot: NonNegativeInt, requests: tuple[CoverageRequest, ItinerariesRequest]
) -> list[tuple[Phase, object]]:
    coverage, route_plans = requests
    first = await timed_phase(
        engine, slot, "coverage", partial(engine.coverage, slot, coverage), sequential=False
    )
    second = await timed_phase(
        engine,
        slot,
        "itineraries",
        partial(engine.stored_itineraries, slot, route_plans),
        sequential=False,
    )
    return [first, second]


async def run_concurrent_reads(
    context: Context, engines: Sequence[Engine], searches: PositiveInt
) -> None:
    settings = context.settings
    hub_sets = [
        context.universe.hubs(settings.hubs * searches)[index::searches]
        for index in range(searches)
    ]
    for repeat in range(settings.warmup + settings.repeats):
        now = _now(repeat)
        requests = [
            (coverage_request(hubs, context.universe.remote, now), itineraries_request(hubs, now))
            for hubs in hub_sets
        ]
        expected = [
            (context.model.coverage(coverage), context.model.stored_itineraries(route_plans))
            for coverage, route_plans in requests
        ]
        for engine in context.order.sample(list(engines), len(engines)):
            started = time.perf_counter()
            answers = await asyncio.gather(
                *(concurrent_read(engine, slot, requests[slot]) for slot in range(searches))
            )
            finished = time.perf_counter()
            outcomes = [
                [
                    checked(phase, value, want)
                    for (phase, value), want in zip(answer, expected[slot], strict=True)
                ]
                for slot, answer in enumerate(answers)
            ]
            write_round(
                context,
                engine,
                round_phase(started, [phase for phases in outcomes for phase in phases], finished),
                workload="concurrent_reads",
                response_rows=None,
                scenario=None,
                overlap=None,
                repeat=repeat,
                warmup=repeat < settings.warmup,
                searches=searches,
            )
            for search, phases in enumerate(outcomes):
                write_phases(
                    context,
                    engine,
                    phases,
                    workload="concurrent_reads",
                    response_rows=None,
                    scenario=None,
                    overlap=None,
                    repeat=repeat,
                    warmup=repeat < settings.warmup,
                    search=search,
                    searches=searches,
                )


class UpsertRound(NamedTuple):
    responses: list[list[RoutePlan]]
    original: dict[Key, RoutePlan]
    canonical: list[RoutePlan]
    requests: tuple[CoverageRequest, ItinerariesRequest]
    overlap: Probability
    repeat: PositiveInt
    warmup: bool


async def run_concurrent_upserts(
    context: Context,
    engines: Sequence[Engine],
    searches: PositiveInt,
    overlaps: Sequence[Probability],
) -> None:
    settings = context.settings
    model = context.model
    hubs = frozenset(context.hubs)
    repeat = 0
    for overlap in overlaps:
        for iteration in range(settings.warmup + settings.repeats):
            repeat += 1
            now = _now(repeat)
            responses = overlapping_responses(
                context.factory,
                touching(model.route_plans.values(), hubs, now),
                searches,
                settings.response_rows,
                overlap,
                now,
                ordering=random.Random(f"response-order:{settings.seed}:{repeat}")
                if settings.key_order is KeyOrder.SHUFFLED
                else None,
            )
            written: dict[Key, list[RoutePlan]] = {}
            for response in responses:
                for route_plan in response:
                    written.setdefault(key_of(route_plan), []).append(route_plan)
            upsert_round = UpsertRound(
                responses=responses,
                original={key: model.route_plans[key] for key in written},
                canonical=ordered(
                    (route_plans[-1] for route_plans in written.values()), settings.key_order
                ),
                requests=(
                    coverage_request(context.hubs, context.universe.remote, now),
                    itineraries_request(context.hubs, now),
                ),
                overlap=overlap,
                repeat=repeat,
                warmup=iteration < settings.warmup,
            )
            for engine in context.order.sample(list(engines), len(engines)):
                await run_upsert_round(context, engine, upsert_round, now)
            model.apply(upsert_round.canonical)


async def run_upsert_round(
    context: Context, engine: Engine, upsert_round: UpsertRound, now: AwareDatetime
) -> None:
    started = time.perf_counter()
    outcomes = await asyncio.gather(
        *(
            roundtrip(context, engine, slot, context.hubs, response, now, None, sequential=False)
            for slot, response in enumerate(upsert_round.responses)
        )
    )
    finished = time.perf_counter()
    check = await verify_round(
        engine, context.model, upsert_round.original, outcomes, upsert_round.requests
    )
    wrong = check.wrong_values + check.wrong_groups
    labels: dict[str, object] = {
        "workload": "concurrent_upserts",
        "scenario": Scenario.UPDATE,
        "overlap": upsert_round.overlap,
        "repeat": upsert_round.repeat,
        "warmup": upsert_round.warmup,
        "searches": len(upsert_round.responses),
    }
    phases = [phase for outcome in outcomes for phase in outcome.phases]
    (round_,) = settled([round_phase(started, phases, finished)], wrong, {"round"})
    write_round(context, engine, round_, **labels)
    for search, outcome in enumerate(outcomes):
        write_phases(
            context,
            engine,
            settled(outcome.phases, wrong, {"upsert"}),
            search=search,
            rows=len(upsert_round.responses[search]),
            **labels,
        )
    for workload, keys, wrong_keys in (
        ("concurrent_upserts", len(upsert_round.original), check.wrong_values),
        ("concurrent_upserts_reads", check.groups, check.wrong_groups),
    ):
        write_check(
            context,
            engine,
            workload,
            upsert_round.repeat,
            keys,
            wrong_keys,
            overlap=upsert_round.overlap,
        )
    await restore(context, engine, upsert_round)


async def restore(context: Context, engine: Engine, upsert_round: UpsertRound) -> None:
    await engine.upsert(0, upsert_round.canonical, context.settings.batch_rows)
    canonical = {key_of(route_plan): route_plan for route_plan in upsert_round.canonical}
    wrong_restored = await wrong_rows(engine, canonical)
    write_check(
        context,
        engine,
        "concurrent_upserts_restore",
        upsert_round.repeat,
        len(canonical),
        wrong_restored,
        overlap=upsert_round.overlap,
    )
    if wrong_restored:
        msg = f"{engine.name} holds {wrong_restored} wrong rows after restoring the route plans"
        raise StateError(msg)


class RoundCheck(NamedTuple):
    wrong_values: NonNegativeInt
    groups: NonNegativeInt
    wrong_groups: NonNegativeInt


async def verify_round(
    engine: Engine,
    model: Model,
    original: Mapping[Key, RoutePlan],
    outcomes: Sequence[Roundtrip],
    requests: tuple[CoverageRequest, ItinerariesRequest],
) -> RoundCheck:
    allowed = {key: [route_plan] for key, route_plan in original.items()} | committed_route_plans(
        outcomes
    )
    final = final_route_plans(allowed, await engine.stored_rows(original))
    observed = Model(model.route_plans | final)
    expected = (observed.coverage(requests[0]), observed.stored_itineraries(requests[1]))
    return RoundCheck(
        wrong_values=len(original) - len(final),
        groups=len(expected[0]) + len(expected[1]),
        wrong_groups=await wrong_reads(engine, *requests, expected),
    )


def final_route_plans(
    allowed: Mapping[Key, Collection[RoutePlan]], stored: Iterable[RoutePlan]
) -> dict[Key, RoutePlan]:  # empty when no key holds exactly one allowed row
    found: dict[Key, list[RoutePlan]] = {}
    for route_plan in stored:
        found.setdefault(key_of(route_plan), []).append(route_plan)
    return {
        key: rows[0]
        for key, rows in found.items()
        if key in allowed and len(rows) == 1 and rows[0] in allowed[key]
    }


async def wrong_rows(engine: Engine, expected: Mapping[Key, RoutePlan]) -> NonNegativeInt:
    allowed = {key: (route_plan,) for key, route_plan in expected.items()}
    return len(expected) - len(final_route_plans(allowed, await engine.stored_rows(expected)))


async def wrong_reads(
    engine: Engine,
    coverage: CoverageRequest,
    route_plans: ItinerariesRequest,
    expected: tuple[Coverage, StoredItineraries],
) -> NonNegativeInt:
    found_coverage = await engine.coverage(0, coverage)
    found_itineraries = await engine.stored_itineraries(0, route_plans)
    return wrong_groups(expected[0], found_coverage.value) + wrong_groups(
        expected[1], found_itineraries.value
    )


def committed_route_plans(
    outcomes: Sequence[Roundtrip],
) -> dict[Key, list[RoutePlan]]:  # empty when no upsert committed a batch
    route_plans: dict[Key, list[RoutePlan]] = {}
    for outcome in outcomes:
        for route_plan in outcome.committed:
            route_plans.setdefault(key_of(route_plan), []).append(route_plan)
    return route_plans


class SteadyDay(NamedTuple):
    cycle: PositiveInt
    now: AwareDatetime
    changes: list[RoutePlan]
    requests: tuple[CoverageRequest, ItinerariesRequest]
    expected: tuple[Coverage, StoredItineraries]
    rows: NonNegativeInt


async def run_steady_state(
    context: Context,
    engines: Sequence[Engine],
    cycles: PositiveInt,
    refresh: Probability,
) -> None:
    model = context.model
    daily = round(SCALE_ROWS[context.settings.scale] / (HORIZON.days + 1))
    every_stop = frozenset(stop.code for stop in context.universe.stops)
    for cycle in range(1, cycles + 1):
        now = REFERENCE_TIME + timedelta(days=cycle)
        model.prune(now)
        current = touching(model.route_plans.values(), every_stop, now)
        changes = [
            context.factory.repriced(route_plan, now)
            for route_plan in context.factory.sample(current, round(len(current) * refresh))
        ]
        changes += new_route_plans(
            context.factory,
            model.route_plans,
            frozenset(),
            daily,
            now,
            start=now + HORIZON - timedelta(days=1),
            span=timedelta(days=1),
        )
        model.apply(changes)
        requests = (
            coverage_request(context.hubs, context.universe.remote, now),
            itineraries_request(context.hubs, now),
        )
        day = SteadyDay(
            cycle=cycle,
            now=now,
            changes=changes,
            requests=requests,
            expected=(model.coverage(requests[0]), model.stored_itineraries(requests[1])),
            rows=len(model.route_plans),
        )
        for engine in context.order.sample(list(engines), len(engines)):
            await run_steady_day(context, engine, day, refresh)


async def run_steady_day(
    context: Context, engine: Engine, day: SteadyDay, refresh: Probability
) -> None:
    batch_rows = context.settings.batch_rows
    phases = []
    for name, operation, want in (
        ("prune", partial(engine.prune, 0, day.now), None),
        (
            "refresh",
            partial(engine.upsert, 0, ordered(day.changes, context.settings.key_order), batch_rows),
            None,
        ),
        ("coverage", partial(engine.coverage, 0, day.requests[0]), day.expected[0]),
        ("itineraries", partial(engine.stored_itineraries, 0, day.requests[1]), day.expected[1]),
    ):
        phase, answer = await timed_phase(engine, 0, name, operation)  # type: ignore[arg-type, misc]
        phases.append(checked(phase, answer, want))
    wrong_count = abs(await engine.count() - day.rows)
    arrived = int(await engine.any_arrived(day.now))
    written = {key_of(route_plan): route_plan for route_plan in day.changes}
    wrong = await wrong_rows(engine, written)
    phases = settled(phases, wrong_count + arrived + wrong, {"prune", "refresh"})
    write_phases(
        context,
        engine,
        phases,
        workload="steady_state",
        scenario=None,
        overlap=None,
        response_rows=None,
        refresh=refresh,
        repeat=day.cycle,
        warmup=False,
        rows=len(day.changes),
    )
    write_check(context, engine, "steady_state", day.cycle, day.rows, wrong_count)
    write_check(context, engine, "steady_state_pruned", day.cycle, 1, arrived)
    write_check(context, engine, "steady_state_rows", day.cycle, len(written), wrong)
    require_consistent(engine, phases, f"day {day.cycle}")
