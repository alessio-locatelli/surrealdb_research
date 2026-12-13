from datetime import timedelta
from types import SimpleNamespace

import psycopg
import pytest

from surrealdb_research.dataset import (
    REFERENCE_TIME,
    RoutePlanFactory,
    Scenario,
    key_of,
    search_response,
    touching,
)
from surrealdb_research.engines.base import (
    SECONDARY_INDEXES,
    EngineError,
    IndexSet,
    OutcomeUnknownError,
    TransactionConflictError,
)
from surrealdb_research.engines.postgres import PostgresEngine, PostgresError, engine_error
from surrealdb_research.engines.surreal import Keying, SurrealEngine, SurrealError, duration_ms
from surrealdb_research.queries import Model, coverage_request, itineraries_request
from tests.conftest import ENGINE_URLS

pytestmark = pytest.mark.database


@pytest.fixture
async def loaded(engine, seed_route_plans):
    await engine.reset()
    await engine.load(list(seed_route_plans.values()))
    await engine.create_indexes(IndexSet.FULL)
    return engine


async def test_engine_matches_the_model_through_a_roundtrip(loaded, universe, seed_route_plans):
    model = Model(dict(seed_route_plans))
    hubs = universe.hubs(2)
    now = REFERENCE_TIME + timedelta(minutes=10)
    coverage = coverage_request(hubs, universe.remote, now)
    stored = itineraries_request(hubs, now)
    response = search_response(
        RoutePlanFactory(universe, "engine-test"),
        model.route_plans,
        touching(model.route_plans.values(), frozenset(hubs), now),
        frozenset(hubs),
        Scenario.MIXED,
        60,
        now,
    )

    before = await loaded.coverage(0, coverage)
    upserted = await loaded.upsert(1, response, 25)
    model.apply(response)
    after = await loaded.coverage(0, coverage)
    route_plans = await loaded.stored_itineraries(1, stored)

    assert before.value != after.value
    assert after.value == model.coverage(coverage)
    assert route_plans.value == model.stored_itineraries(stored)
    assert upserted.attempts == 1
    assert await loaded.count() == len(model.route_plans)
    stored_rows = await loaded.stored_rows([key_of(route_plan) for route_plan in response])
    assert sorted(stored_rows, key=key_of) == sorted(response, key=key_of)


async def test_prune_removes_arrived_route_plans(loaded, seed_route_plans):
    model = Model(dict(seed_route_plans))
    cutoff = REFERENCE_TIME + timedelta(days=3)

    assert await loaded.any_arrived(cutoff)

    await loaded.prune(0, cutoff)

    assert await loaded.count() == len(seed_route_plans) - model.prune(cutoff)
    assert not await loaded.any_arrived(cutoff)


async def test_describe_names_the_indexes(loaded):
    description = await loaded.describe()

    assert len(description["indexes"]) >= len(("key", "secondary")) + 3


@pytest.mark.parametrize("indexes", list(IndexSet))
async def test_every_index_set_is_created(engine, indexes):
    await engine.reset()

    await engine.create_indexes(indexes)

    unique = 0 if engine.name == "surrealdb-record-id" else 1
    assert len((await engine.describe())["indexes"]) == unique + len(SECONDARY_INDEXES[indexes])


async def test_server_time_is_reported(loaded, universe):
    request = coverage_request(universe.hubs(1), universe.remote, REFERENCE_TIME)
    before = await loaded.server_clock_ms(0)

    answer = await loaded.coverage(0, request)

    after = await loaded.server_clock_ms(0)
    if answer.server_ms is None:
        assert after > before
    else:
        assert before is None
        assert answer.server_ms > 0


async def test_postgres_discards_a_clock_sample_after_a_statistics_reset():
    postgres = PostgresEngine("postgres", ENGINE_URLS["postgres"])
    await postgres.open(1)
    try:
        await postgres.reset()
        assert await postgres.server_clock_ms(0) is not None
        await postgres._connections[0].execute("SELECT public.pg_stat_statements_reset()")
        assert await postgres.server_clock_ms(0) is None
        assert await postgres.server_clock_ms(0) is not None
    finally:
        await postgres.close()


async def test_count_of_an_empty_table_is_zero(engine):
    await engine.reset()

    assert await engine.count() == 0


@pytest.fixture
async def surreal(request):
    built = SurrealEngine(
        "surrealdb", ENGINE_URLS["surrealdb"], getattr(request, "param", Keying.INDEX)
    )
    await built.open(1)
    yield built
    await built.close()


async def test_query_errors_are_raised(surreal):
    with pytest.raises(SurrealError):
        await surreal._query(0, "SELECT * FROM type::table($t);", {"t": 1})


class ConflictingConnection:
    def __init__(self, conflicts):
        self.conflicts = conflicts
        self.calls = 0

    async def query_raw(self, statement, variables):
        self.calls += 1
        if self.calls <= self.conflicts:
            return {"error": {"message": "Transaction conflict: Resource busy, can be retried"}}
        return {"result": [{"status": "OK", "result": [], "time": "1.5ms"}]}


@pytest.mark.parametrize(("conflicts", "attempts"), [(1, 2), (3, 4)])
async def test_conflicts_are_retried(conflicts, attempts):
    built = SurrealEngine("surrealdb", "ws://unused")
    built._connections = [ConflictingConnection(conflicts)]

    answer = await built._query(0, "RETURN 1;", {})

    assert answer.attempts == attempts
    assert answer.server_ms == pytest.approx(1.5)


class ConflictAfterFirstBatch:
    def __init__(self):
        self.calls = 0

    async def query_raw(self, statement, variables):
        self.calls += 1
        if self.calls == 1:
            return {"result": [{"status": "OK", "result": [], "time": "1ms"}]}
        return {
            "result": [
                {"status": "ERR", "result": "Transaction conflict: can be retried", "time": "2ms"}
            ]
        }


async def test_failed_upserts_report_the_committed_batches(seed_route_plans):
    built = SurrealEngine("surrealdb", "ws://unused")
    built._connections = [ConflictAfterFirstBatch()]
    route_plans = list(seed_route_plans.values())[:5]

    with pytest.raises(TransactionConflictError) as raised:
        await built.upsert(0, route_plans, 2)

    assert raised.value.committed == tuple(route_plans[:2])


class ConflictThenSuccess:
    def __init__(self):
        self.calls = 0

    async def query_raw(self, statement, variables):
        self.calls += 1
        status, time = ("ERR", "2ms") if self.calls == 1 else ("OK", "1.5ms")
        return {"result": [{"status": status, "result": "can be retried", "time": time}]}


async def test_server_time_includes_failed_attempts():
    built = SurrealEngine("surrealdb", "ws://unused")
    built._connections = [ConflictThenSuccess()]

    answer = await built._query(0, "RETURN 1;", {})

    assert (answer.attempts, answer.server_ms) == (2, pytest.approx(3.5))


@pytest.fixture
async def postgres(seed_route_plans):
    built = PostgresEngine("postgres", ENGINE_URLS["postgres"])
    await built.open(2)
    await built.reset()
    await built.load(list(seed_route_plans.values())[:10])
    await built.create_indexes(IndexSet.KEY)
    yield built
    await built.close()


async def test_postgres_upsert_failures_report_the_committed_batches(postgres, seed_route_plans):
    good = list(seed_route_plans.values())[10:14]
    broken = good[3]._replace(provider=None)

    with pytest.raises(PostgresError) as raised:
        await postgres.upsert(0, [*good[:3], broken], 2)

    assert raised.value.committed == tuple(good[:2])
    assert await postgres.count() == 10 + 2


async def test_a_lost_postgres_connection_leaves_the_outcome_unknown(postgres, seed_route_plans):
    good = list(seed_route_plans.values())[10:14]
    await postgres._connections[0].execute(
        "SELECT pg_terminate_backend(%s)", (postgres._connections[1].info.backend_pid,)
    )

    with pytest.raises(OutcomeUnknownError, match="connection lost after 0") as raised:
        await postgres.upsert(1, good, 2)

    assert raised.value.committed == ()
    assert await postgres.count() == 10


async def test_postgres_errors_become_engine_errors(postgres):
    await postgres._connections[0].execute("DROP TABLE route_plan")

    with pytest.raises(PostgresError):
        await postgres.prune(0, REFERENCE_TIME)


@pytest.mark.parametrize(
    ("error", "kind"),
    [
        (psycopg.errors.DeadlockDetected("deadlock detected"), TransactionConflictError),
        (psycopg.errors.SerializationFailure("could not serialize"), TransactionConflictError),
        (psycopg.errors.NotNullViolation("null value"), PostgresError),
    ],
)
def test_postgres_conflicts_are_told_apart(error, kind):
    translated = engine_error(error, SimpleNamespace(broken=False))

    assert type(translated) is kind
    assert isinstance(translated, EngineError)


async def test_persistent_conflicts_fail():
    built = SurrealEngine("surrealdb", "ws://unused")
    built._connections = [ConflictingConnection(4)]

    with pytest.raises(TransactionConflictError, match="can be retried"):
        await built._query(0, "RETURN 1;", {})


@pytest.mark.parametrize(
    ("text", "milliseconds"),
    [("1.5ms", 1.5), ("2s", 2000.0), ("1m3s", 63000.0), ("250\u00b5s", 0.25), ("10ns", 1e-5)],
)
def test_duration_ms_parses_surrealdb_durations(text, milliseconds):
    assert duration_ms(text) == pytest.approx(milliseconds)


@pytest.mark.parametrize("text", ["", "12", "1.5 ms", "3x", "-1ms", "1ms2"])
def test_duration_ms_rejects_other_text(text):
    with pytest.raises(ValueError, match="not a SurrealDB duration"):
        duration_ms(text)


@pytest.mark.parametrize("surreal", [Keying.RECORD_ID], indirect=True)
async def test_record_id_keying_needs_no_unique_index(surreal, seed_route_plans):
    await surreal.reset()
    await surreal.load(list(seed_route_plans.values())[:10])
    await surreal.create_indexes(IndexSet.KEY)

    assert (await surreal.describe())["indexes"] == []
