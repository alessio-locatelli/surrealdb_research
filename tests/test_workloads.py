import io
import json

import pytest

from surrealdb_research.dataset import REFERENCE_TIME, Scale, key_of, snapshot
from surrealdb_research.engines.base import (
    EngineError,
    IndexSet,
    OutcomeUnknownError,
    Timed,
    TransactionConflictError,
)
from surrealdb_research.queries import Direction
from surrealdb_research.results import Recorder
from surrealdb_research.workloads import (
    Context,
    KeyOrder,
    Phase,
    Settings,
    StateError,
    SteadyDay,
    UpsertRound,
    aggregate,
    checked,
    describe_difference,
    final_route_plans,
    make_dataset,
    ordered,
    prepare,
    require_consistent,
    restore,
    roundtrip,
    run_steady_day,
    settled,
    timed_phase,
    wrong_groups,
)


class RejectingEngine:
    name = "rejecting"

    def __init__(self, error):
        self.error = error

    async def server_clock_ms(self, slot):
        return 1.0

    async def coverage(self, slot, request):
        return Timed({}, 2.0, 1)

    async def upsert(self, slot, route_plans, batch_rows):
        raise self.error

    async def stored_itineraries(self, slot, request):
        raise AssertionError


@pytest.mark.parametrize(
    ("error", "outcome", "attempts"),
    [
        (TransactionConflictError("can be retried", attempts=4), "conflict", 4),
        (EngineError("syntax error"), "error", 1),
    ],
)
async def test_failed_upserts_end_the_roundtrip(universe, error, outcome, attempts):
    settings = Settings(1, Scale.TINY, IndexSet.KEY, "index", 1, 1, 1, 1, 0, KeyOrder.SORTED)
    context = Context(settings, universe, None, None, (), Recorder(io.StringIO(), "test"), None)
    response = list(snapshot(universe, 3).values())
    error.committed = tuple(response[:1])

    phases, committed = await roundtrip(
        context, RejectingEngine(error), 0, universe.hubs(1), response, REFERENCE_TIME, None
    )

    assert [phase.name for phase in phases] == ["coverage", "upsert"]
    assert (phases[1].outcome, phases[1].attempts, phases[1].check) == (
        outcome,
        attempts,
        "skipped",
    )
    total = aggregate(phases)
    assert (total.outcome, total.attempts, total.check) == (outcome, attempts, "skipped")
    assert committed == tuple(response[:1])


async def test_an_unknown_upsert_outcome_ends_the_run(universe):
    settings = Settings(1, Scale.TINY, IndexSet.KEY, "index", 1, 1, 1, 1, 0, KeyOrder.SORTED)
    context = Context(settings, universe, None, None, (), Recorder(io.StringIO(), "test"), None)
    response = list(snapshot(universe, 3).values())
    lost = OutcomeUnknownError("connection lost after 1 acknowledged route plans", response[:1])

    with pytest.raises(OutcomeUnknownError, match="rejecting upsert: connection lost") as raised:
        await roundtrip(
            context, RejectingEngine(lost), 1, universe.hubs(1), response, REFERENCE_TIME, None
        )

    assert raised.value.committed == tuple(response[:1])


def test_final_state_accepts_one_committed_write_or_untouched_original_per_key(universe):
    first, second, third, fourth, fifth = snapshot(universe, 5).values()
    repriced = second._replace(base_price=second.base_price + 1)
    lost = third._replace(base_price=third.base_price + 1)
    original = {
        key_of(route_plan): [route_plan] for route_plan in (first, second, third, fourth, fifth)
    }
    allowed = original | {key_of(repriced): [repriced], key_of(lost): [lost]}

    final = final_route_plans(
        allowed,
        [first, repriced, third, fourth._replace(capacity=fourth.capacity + 1), fifth, fifth],
    )

    assert final == {key_of(first): first, key_of(second): repriced}


@pytest.mark.parametrize(
    ("wrong", "checks"), [(0, ["pass", "pass", "skipped"]), (1, ["fail", "fail", "skipped"])]
)
def test_row_checks_settle_the_completed_phases(wrong, checks):
    phases = [
        Phase("coverage", 1.0, None, 1, "ok", "pass", ""),
        Phase("upsert", 1.0, None, 1, "ok", "skipped", ""),
        Phase("prune", 1.0, None, 4, "conflict", "skipped", ""),
    ]

    assert [phase.check for phase in settled(phases, wrong, {"upsert", "prune"})] == checks


@pytest.mark.parametrize("order", list(KeyOrder))
def test_key_order(universe, order):
    route_plans = list(snapshot(universe, 20).values())
    shuffled = route_plans[::-1]

    expected = sorted(route_plans, key=key_of) if order is KeyOrder.SORTED else shuffled

    assert ordered(shuffled, order) == expected


class MiscountingEngine(RejectingEngine):
    async def open(self, connections):
        pass

    async def reset(self):
        pass

    async def load(self, route_plans):
        pass

    async def create_indexes(self, indexes):
        pass

    async def describe(self):
        return {"version": "test"}

    async def count(self):
        return 0


async def test_a_wrong_load_aborts_the_run():
    settings = Settings(1, Scale.TINY, IndexSet.KEY, "index", 1, 1, 1, 1, 0, KeyOrder.SORTED)
    stream = io.StringIO()

    with pytest.raises(StateError, match="rows more or fewer"):
        await prepare(
            [MiscountingEngine(None)],
            settings,
            Recorder(stream, "test"),
            1,
            make_dataset(settings.seed, settings.scale),
        )

    assert '"wrong": 2000' in stream.getvalue()


@pytest.mark.parametrize(
    ("expected", "actual", "wrong"),
    [
        ({"a": 1, "b": 2}, {"a": 1, "b": 2}, 0),
        ({"a": 1, "b": 2}, {"a": 1, "b": 3}, 1),
        ({"a": 1}, {"a": 1, "c": 3}, 1),
        ({"a": 1, "b": 2}, {}, 2),
    ],
)
def test_wrong_groups_counts_missing_extra_and_different_groups(expected, actual, wrong):
    assert wrong_groups(expected, actual) == wrong


async def test_wrong_answers_fail_the_check():
    engine = RejectingEngine(EngineError(""))
    expected = {("AAA", Direction.DEPARTING): (1,)}

    timed, value = await timed_phase(engine, 0, "coverage", lambda: engine.coverage(0, None))
    phase = checked(timed, value, expected)

    assert value == {}
    assert timed.check == "skipped"
    assert phase.check == "fail"
    assert phase.server_ms == pytest.approx(2.0)
    assert phase.detail == "('AAA', <Direction.DEPARTING: 'departing'>): expected 1 entries, got 0"
    assert aggregate([phase]).check == "fail"


@pytest.mark.parametrize(
    ("expected", "actual", "detail"),
    [
        ({"a": (1, 2)}, {"a": (1,)}, "a: expected 2 entries, got 1"),
        ({"a": (1,)}, {}, "a: expected 1 entries, got 0"),
        ({"a": (1,), "b": ()}, {"a": (1,), "b": ()}, ""),
        ((1,), (2,), "values differ"),
        ({"a": (1,)}, {"a": (2,)}, "a: 1 entries with different values"),
        ({"a": (1,)}, {"a": (1,), "b": (2,)}, "b: unexpected"),
    ],
)
def test_describe_difference(expected, actual, detail):
    assert describe_difference(expected, actual) == detail


class ForgetfulEngine(MiscountingEngine):
    async def upsert(self, slot, route_plans, batch_rows):
        pass

    async def stored_rows(self, keys):
        return []


async def test_a_wrong_restore_aborts_the_run(universe):
    settings = Settings(1, Scale.TINY, IndexSet.KEY, "index", 1, 1, 1, 1, 0, KeyOrder.SORTED)
    stream = io.StringIO()
    context = Context(settings, universe, None, None, (), Recorder(stream, "test"), None)
    canonical = list(snapshot(universe, 3).values())
    upsert_round = UpsertRound([], {}, canonical, (None, None), 0.5, 1, warmup=False)

    with pytest.raises(StateError, match="3 wrong rows after restoring"):
        await restore(context, ForgetfulEngine(None), upsert_round)

    assert '"workload": "concurrent_upserts_restore"' in stream.getvalue()
    assert '"wrong": 3' in stream.getvalue()


@pytest.mark.parametrize(
    ("outcome", "check"), [("conflict", "skipped"), ("error", "skipped"), ("ok", "fail")]
)
def test_a_failed_or_wrong_phase_ends_the_run(outcome, check):
    phases = [
        Phase("coverage", 1.0, None, 1, "ok", "pass", ""),
        Phase("upsert", 1.0, None, 1, outcome, check, ""),
    ]

    with pytest.raises(StateError, match="no longer matches the model"):
        require_consistent(RejectingEngine(None), phases, "update search 3")


class UnprunedEngine:
    name = "unpruned"

    def __init__(self, day):
        self.day = day

    async def server_clock_ms(self, slot):
        return 1.0

    async def prune(self, slot, before):
        return Timed(None, None, 1)

    async def upsert(self, slot, route_plans, batch_rows):
        return Timed(None, None, 1)

    async def coverage(self, slot, request):
        return Timed(self.day.expected[0], None, 1)

    async def stored_itineraries(self, slot, request):
        return Timed(self.day.expected[1], None, 1)

    async def count(self):
        return self.day.rows

    async def any_arrived(self, before):
        return True

    async def stored_rows(self, keys):
        return self.day.changes


async def test_arrived_route_plans_left_after_pruning_end_the_run(universe):
    settings = Settings(1, Scale.TINY, IndexSet.KEY, "index", 1, 1, 1, 1, 0, KeyOrder.SORTED)
    stream = io.StringIO()
    context = Context(settings, universe, None, None, (), Recorder(stream, "test"), None)
    changes = list(snapshot(universe, 3).values())
    day = SteadyDay(1, REFERENCE_TIME, changes, (None, None), ({}, {}), 2000)

    with pytest.raises(StateError, match="day 1"):
        await run_steady_day(context, UnprunedEngine(day), day, 0.3)

    pruned = [json.loads(line) for line in stream.getvalue().splitlines()]
    assert {"workload": "steady_state_pruned", "keys": 1, "wrong": 1}.items() <= next(
        record for record in pruned if record.get("workload") == "steady_state_pruned"
    ).items()
