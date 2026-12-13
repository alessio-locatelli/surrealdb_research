import io
import json
import random
from datetime import timedelta
from unittest.mock import AsyncMock

import pytest

from surrealdb_research.dataset import (
    REFERENCE_TIME,
    RoutePlanFactory,
    Scale,
    Scenario,
    key_of,
    overlapping_responses,
    snapshot,
)
from surrealdb_research.engines.base import (
    EngineError,
    IndexSet,
    OutcomeUnknownError,
    Timed,
    TransactionConflictError,
)
from surrealdb_research.queries import (
    DayCoverage,
    Direction,
    Model,
    coverage_request,
    itineraries_request,
)
from surrealdb_research.results import Recorder
from surrealdb_research.workloads import (
    Context,
    Dataset,
    KeyOrder,
    Phase,
    Roundtrip,
    Settings,
    StateError,
    SteadyDay,
    UpsertRound,
    admits_batch_order,
    aggregate,
    check_overlapping_reads,
    checked,
    describe_difference,
    final_route_plans,
    make_dataset,
    ordered,
    plausible_coverage,
    prepare,
    require_consistent,
    require_roundtrip_capacity,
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

    completed_search = await roundtrip(
        context, RejectingEngine(error), 0, universe.hubs(1), response, REFERENCE_TIME, None
    )
    phases, committed = completed_search.phases, completed_search.committed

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


def test_final_batch_order_rejects_mixed_winners_of_atomic_batches(universe):
    first, second = snapshot(universe, 2).values()
    other_first = first._replace(capacity=first.capacity + 1)
    other_second = second._replace(capacity=second.capacity + 1)
    outcomes = [
        Roundtrip([], (first, second), [], []),
        Roundtrip([], (other_first, other_second), [], []),
    ]
    mixed = {key_of(first): first, key_of(second): other_second}

    assert not admits_batch_order(mixed, outcomes, 2)
    assert admits_batch_order(mixed, outcomes, 1)
    assert admits_batch_order({key_of(first): first, key_of(second): second}, outcomes, 2)


def test_shuffled_writers_keep_the_payload_but_visit_shared_keys_in_different_orders(universe):
    rows = list(snapshot(universe, 20).values())
    given = overlapping_responses(
        RoutePlanFactory(universe, "test"), rows, 2, 10, 1.0, REFERENCE_TIME
    )
    shuffled = overlapping_responses(
        RoutePlanFactory(universe, "test"),
        rows,
        2,
        10,
        1.0,
        REFERENCE_TIME,
        ordering=random.Random(1),
    )

    assert [set(response) for response in shuffled] == [set(response) for response in given]
    assert [key_of(row) for row in shuffled[0]] != [key_of(row) for row in shuffled[1]]


def test_overlapping_reads_require_unmodified_rows_and_reject_duplicate_keys(universe):
    model = Model(snapshot(universe, 600))
    hubs = universe.hubs(3)
    requests = (
        coverage_request(hubs, universe.remote, REFERENCE_TIME),
        itineraries_request(hubs, REFERENCE_TIME),
    )
    coverage = model.coverage(requests[0])
    itineraries = model.stored_itineraries(requests[1])
    group = next(group for group, members in itineraries.items() if members)
    members = itineraries[group]
    answers = Roundtrip(
        [],
        (),
        [coverage],
        [
            itineraries,
            itineraries | {group: members[1:]},
            itineraries | {group: (*members, members[0])},
        ],
    )

    assert check_overlapping_reads(model, {}, [answers], requests) == (4, 2)


def test_coverage_rejects_missing_extra_duplicate_and_impossible_groups():
    group = ("AAA", Direction.DEPARTING)
    day = REFERENCE_TIME.replace(tzinfo=None)
    known = DayCoverage(day, 20.0, 4)
    possible = {group: {day: DayCoverage(day, 10.0, 6)}}

    for wrong in (
        {},
        {group: ()},
        {group: (known, known)},
        {group: (known._replace(route_plans=7),)},
    ):
        assert not plausible_coverage(wrong, {group: (known,)}, possible, 400.0)

    assert not plausible_coverage(
        {group: (known._replace(min_base_price=401.0),)}, {group: ()}, possible, 400.0
    )


@pytest.fixture
def eligible_overlap(universe):
    hubs = universe.hubs(1)
    (hub,) = hubs
    requests = (
        coverage_request(hubs, universe.remote, REFERENCE_TIME),
        itineraries_request(hubs, REFERENCE_TIME),
    )
    before = next(iter(snapshot(universe, 1).values()))._replace(
        origin=hub,
        destination=universe.remote[hub][0],
        departing=True,
        arriving=False,
        day=requests[0].start,
        depart_local=requests[0].start,
        depart_utc=REFERENCE_TIME + timedelta(days=1),
        written_at=REFERENCE_TIME,
        base_price=100.0,
    )
    return before, requests


def test_coverage_counts_each_key_at_most_once_across_possible_versions(eligible_overlap):
    before, requests = eligible_overlap
    original = {key_of(before): before}
    changed = before._replace(base_price=80.0)
    model = Model(original)
    coverage = model.coverage(requests[0])
    group = (before.origin, Direction.DEPARTING)
    (single,) = coverage[group]
    double_counted = coverage | {group: (single._replace(route_plans=2),)}

    assert check_overlapping_reads(
        model, original, [Roundtrip([], (changed,), [coverage, double_counted], [])], requests
    ) == (2, 1)


def test_overlapping_reads_require_rows_when_every_write_fails(eligible_overlap):
    before, requests = eligible_overlap
    original = {key_of(before): before}
    empty = Model({})
    failed = Roundtrip(
        [], (), [empty.coverage(requests[0])], [empty.stored_itineraries(requests[1])]
    )

    assert check_overlapping_reads(Model(original), original, [failed], requests) == (2, 2)


def test_overlapping_reads_require_keys_that_remain_eligible_after_repricing(eligible_overlap):
    before, requests = eligible_overlap
    original = {key_of(before): before}
    group = (before.origin, Direction.DEPARTING)
    model = Model(original)
    changed = before._replace(base_price=80.0, capacity=before.capacity + 1)
    after = Model({key_of(changed): changed})
    coverage = model.coverage(requests[0])
    itineraries = model.stored_itineraries(requests[1])
    outcome = Roundtrip(
        [],
        (changed,),
        [coverage, after.coverage(requests[0]), coverage | {group: ()}],
        [itineraries, after.stored_itineraries(requests[1]), itineraries | {group: ()}, {}],
    )

    assert check_overlapping_reads(model, original, [outcome], requests) == (7, 3)


def test_overlapping_reads_allow_a_newly_eligible_row_to_be_absent(eligible_overlap):
    after, requests = eligible_overlap
    before = after._replace(written_at=REFERENCE_TIME - timedelta(days=3))
    original = {key_of(before): before}
    model = Model(original)
    earlier = Roundtrip(
        [], (after,), [model.coverage(requests[0])], [model.stored_itineraries(requests[1])]
    )

    assert check_overlapping_reads(model, original, [earlier], requests) == (2, 0)


def test_preflight_excludes_inserted_rows_that_expire_before_updates(universe, monkeypatch):
    settings = Settings(1, Scale.TINY, IndexSet.KEY, "index", 1, 2, 2, 2, 0, KeyOrder.SORTED)
    monkeypatch.setattr("surrealdb_research.workloads.SEARCH_INTERVAL", timedelta(days=31))
    dataset = Dataset(universe, snapshot(universe, 20))

    with pytest.raises(ValueError, match="2 existing route plans are needed, but only 0"):
        require_roundtrip_capacity(dataset, settings, [Scenario.INSERT, Scenario.UPDATE])


def test_preflight_accepts_eligible_inserts_for_a_later_update(universe):
    settings = Settings(1, Scale.TINY, IndexSet.KEY, "index", 1, 2, 2, 1, 0, KeyOrder.SORTED)
    dataset = Dataset(universe, {})

    require_roundtrip_capacity(dataset, settings, [Scenario.INSERT])
    require_roundtrip_capacity(dataset, settings, [Scenario.INSERT, Scenario.UPDATE])


async def test_server_time_is_unavailable_when_counters_go_backwards():
    class ResettingEngine:
        samples = iter((10.0, 5.0))

        async def server_clock_ms(self, slot):
            return next(self.samples)

    phase, _ = await timed_phase(
        ResettingEngine(), 0, "read", AsyncMock(return_value=Timed(1, None, 1))
    )

    assert phase.server_ms is None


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
    original = snapshot(universe, 3)
    context = Context(settings, universe, Model(original), None, (), Recorder(stream, "test"), None)
    upsert_round = UpsertRound([], {}, list(original.values()), (None, None), 0.5, 1, warmup=False)

    with pytest.raises(StateError, match=r"3 wrong reconciled rows.*row-count difference of 3"):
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
