import os

import pytest

from surrealdb_research.cli import DEFAULT_ENGINES
from surrealdb_research.dataset import make_universe, snapshot
from surrealdb_research.engines.postgres import PostgresEngine
from surrealdb_research.engines.surreal import Keying, SurrealEngine

ENGINE_URLS = {
    "postgres": os.environ.get("TEST_POSTGRES_URL", DEFAULT_ENGINES["postgres-18"]),
    "surrealdb": os.environ.get("TEST_SURREALDB_URL", DEFAULT_ENGINES["surrealdb-4.1"]),
}
ENGINE_KINDS = ("postgres", "surrealdb-index", "surrealdb-record-id")


@pytest.fixture(scope="session")
def universe():
    return make_universe(3)


@pytest.fixture(scope="session")
def seed_route_plans(universe):
    return snapshot(universe, 600)


def build_engine(kind):
    if kind == "postgres":
        return PostgresEngine("postgres", ENGINE_URLS["postgres"])
    keying = Keying.RECORD_ID if kind == "surrealdb-record-id" else Keying.INDEX
    return SurrealEngine(kind, ENGINE_URLS["surrealdb"], keying)


@pytest.fixture(params=ENGINE_KINDS)
async def engine(request):
    built = build_engine(request.param)
    await built.open(2)
    yield built
    await built.close()
