from collections.abc import AsyncGenerator, Collection, Sequence
from contextlib import asynccontextmanager
from itertools import batched, starmap
from typing import Final

import psycopg
from psycopg import sql

from surrealdb_research._types import (
    AwareDatetime,
    NonNegativeFloat,
    NonNegativeInt,
    PositiveInt,
)
from surrealdb_research.dataset import (
    FIELDS,
    KEY_FIELDS,
    MUTABLE_FIELDS,
    Key,
    RoutePlan,
)
from surrealdb_research.engines.base import (
    SECONDARY_INDEXES,
    EngineError,
    IndexSet,
    OutcomeUnknownError,
    Timed,
    TransactionConflictError,
)
from surrealdb_research.queries import (
    DIRECTIONS,
    ROUTE_PLAN_COLUMNS,
    Coverage,
    CoverageRequest,
    DayCoverage,
    Direction,
    ItinerariesRequest,
    RoutePlanRow,
    StoredItineraries,
    normalized_coverage,
    normalized_route_plans,
)

SCHEMA: Final = "surrealdb_research"
COLUMN_TYPES: Final = {
    "origin": "text",
    "destination": "text",
    "depart_local": "timestamp",
    "arrive_local": "timestamp",
    "operator": "text",
    "number": "integer",
    "depart_utc": "timestamptz",
    "arrive_utc": "timestamptz",
    "written_at": "timestamptz",
    "day": "timestamp",
    "price": "double precision",
    "base_price": "double precision",
    "currency": "text",
    "duration_m": "integer",
    "distance_km": "double precision",
    "departing": "boolean",
    "arriving": "boolean",
    "capacity": "integer",
    "via": "text",
    "provider": "text",
    "link": "text",
}
_NULLABLE: Final = frozenset({"via"})
_COLUMNS: Final = sql.SQL(", ").join(map(sql.Identifier, FIELDS))
_KEY: Final = sql.SQL(", ").join(map(sql.Identifier, KEY_FIELDS))
_UPSERT: Final = sql.SQL(
    "INSERT INTO route_plan ({columns}) SELECT * FROM unnest({arrays})"
    " ON CONFLICT ({key}) DO UPDATE SET {assignments}"
).format(
    columns=_COLUMNS,
    arrays=sql.SQL(", ").join(sql.SQL(f"%b::{COLUMN_TYPES[field]}[]") for field in FIELDS),
    key=_KEY,
    assignments=sql.SQL(", ").join(
        sql.SQL("{field} = EXCLUDED.{field}").format(field=sql.Identifier(field))
        for field in MUTABLE_FIELDS
    ),
)
_COVERAGE: Final = {
    direction: sql.SQL(
        "SELECT day, min(base_price), count(*) FROM route_plan"
        " WHERE {hub} = %s AND {flag} AND {other} = ANY(%s) AND written_at >= %s"
        " AND depart_local >= %s AND depart_local < %s AND base_price <= %s GROUP BY day"
    ).format(
        hub=sql.Identifier(hub),
        flag=sql.Identifier(direction.value),
        other=sql.Identifier(other),
    )
    for direction, hub, other in (
        (Direction.DEPARTING, "origin", "destination"),
        (Direction.ARRIVING, "destination", "origin"),
    )
}
_ITINERARIES: Final = {
    direction: sql.SQL(
        "SELECT {columns} FROM route_plan WHERE {hub} = %s AND {flag} AND written_at >= %s"
        " AND depart_utc >= %s AND depart_utc <= %s"
    ).format(
        columns=sql.SQL(", ").join(map(sql.Identifier, ROUTE_PLAN_COLUMNS)),
        hub=sql.Identifier(hub),
        flag=sql.Identifier(direction.value),
    )
    for direction, hub in (
        (Direction.DEPARTING, "origin"),
        (Direction.ARRIVING, "destination"),
    )
}
_SERVER_CLOCK: Final = (
    "SELECT (SELECT coalesce(sum(total_plan_time + total_exec_time), 0)"
    " FROM public.pg_stat_statements"
    " WHERE dbid = (SELECT oid FROM pg_database WHERE datname = current_database())"
    " AND query NOT LIKE '%%pg_stat_statements%%'), stats_reset, dealloc"
    " FROM public.pg_stat_statements_info"
)


_CONFLICTS: Final = (
    psycopg.errors.DeadlockDetected,
    psycopg.errors.SerializationFailure,
    psycopg.errors.LockNotAvailable,
)


def _columns(route_plans: Sequence[RoutePlan]) -> list[list[object]]:
    return [list(column) for column in zip(*route_plans, strict=True)]


class PostgresError(EngineError):
    pass


def engine_error(
    error: psycopg.Error, connection: psycopg.AsyncConnection, committed: Sequence[RoutePlan] = ()
) -> EngineError | OutcomeUnknownError:
    if connection.broken:
        msg = f"connection lost after {len(committed)} acknowledged route plans: {error}"
        return OutcomeUnknownError(msg, committed)
    kind = TransactionConflictError if isinstance(error, _CONFLICTS) else PostgresError
    return kind(str(error), committed)


@asynccontextmanager
async def _translated(connection: psycopg.AsyncConnection) -> AsyncGenerator[None]:
    try:
        yield
    except psycopg.Error as error:
        raise engine_error(error, connection) from error


class PostgresEngine:
    __slots__ = ("_clock_stats", "_connections", "name", "url")

    def __init__(self, name: str, url: str) -> None:
        self.name = name
        self.url = url
        self._connections: list[psycopg.AsyncConnection] = []
        self._clock_stats: dict[int, tuple[object, ...]] = {}

    async def open(self, connections: PositiveInt) -> None:
        self._connections = [
            await psycopg.AsyncConnection.connect(
                self.url, autocommit=True, options=f"-c search_path={SCHEMA},public"
            )
            for _ in range(connections)
        ]

    async def close(self) -> None:
        for connection in self._connections:
            await connection.close()
        self._connections = []
        self._clock_stats.clear()

    async def _fetch(
        self, statement: str | sql.SQL | sql.Composed, *parameters: object
    ) -> list[tuple[object, ...]]:  # empty when no row matches
        async with self._connections[0].cursor() as cursor:
            await cursor.execute(statement, parameters)
            return await cursor.fetchall()

    async def describe(self) -> dict[str, object]:
        settings = await self._fetch(
            "SELECT name, setting FROM pg_settings WHERE name = ANY(%s) ORDER BY name",
            [
                "server_version",
                "fsync",
                "synchronous_commit",
                "shared_buffers",
                "full_page_writes",
                "wal_level",
            ],
        )
        indexes = await self._fetch(
            "SELECT indexdef FROM pg_indexes WHERE schemaname = %s AND tablename = 'route_plan'"
            " ORDER BY indexname",
            SCHEMA,
        )
        described = {str(name): str(setting) for name, setting in settings}
        return {
            "engine": "postgresql",
            "version": f"PostgreSQL {described['server_version']}",
            "settings": described,
            "indexes": list(starmap(str, indexes)),
        }

    async def reset(self) -> None:
        connection = self._connections[0]
        await connection.execute("CREATE EXTENSION IF NOT EXISTS pg_stat_statements SCHEMA public")
        await connection.execute(
            sql.SQL("CREATE SCHEMA IF NOT EXISTS {}").format(sql.Identifier(SCHEMA))
        )
        await connection.execute(
            sql.SQL("DROP TABLE IF EXISTS {}.route_plan").format(sql.Identifier(SCHEMA))
        )
        await connection.execute(
            sql.SQL("CREATE TABLE {schema}.route_plan ({columns})").format(
                schema=sql.Identifier(SCHEMA),
                columns=sql.SQL(", ").join(
                    sql.SQL("{name} {kind}{null}").format(
                        name=sql.Identifier(field),
                        kind=sql.SQL(COLUMN_TYPES[field]),
                        null=sql.SQL("" if field in _NULLABLE else " NOT NULL"),
                    )
                    for field in FIELDS
                ),
            )
        )

    async def load(self, route_plans: Sequence[RoutePlan]) -> None:
        async with (
            self._connections[0].cursor() as cursor,
            cursor.copy(
                sql.SQL("COPY route_plan ({columns}) FROM STDIN (FORMAT BINARY)").format(
                    columns=_COLUMNS
                )
            ) as copy,
        ):
            copy.set_types([COLUMN_TYPES[field] for field in FIELDS])
            for route_plan in route_plans:
                await copy.write_row(route_plan)

    async def create_indexes(self, indexes: IndexSet) -> None:
        connection = self._connections[0]
        await connection.execute(
            sql.SQL("ALTER TABLE route_plan ADD PRIMARY KEY ({key})").format(key=_KEY)
        )
        for position, fields in enumerate(SECONDARY_INDEXES[indexes]):
            await connection.execute(
                sql.SQL("CREATE INDEX {name} ON route_plan ({fields})").format(
                    name=sql.Identifier(f"route_plan_secondary_{position}"),
                    fields=sql.SQL(", ").join(map(sql.Identifier, fields)),
                )
            )
        await connection.execute("VACUUM ANALYZE route_plan")

    async def server_clock_ms(self, slot: NonNegativeInt) -> NonNegativeFloat | None:
        async with self._connections[slot].cursor() as cursor:
            await cursor.execute(_SERVER_CLOCK)
            row = await cursor.fetchone()
        assert row is not None
        stats = row[1:]
        previous = self._clock_stats.get(slot, stats)
        self._clock_stats[slot] = stats
        if stats != previous:
            return None
        return float(row[0])

    async def coverage(self, slot: NonNegativeInt, request: CoverageRequest) -> Timed[Coverage]:
        connection = self._connections[slot]
        groups = [(hub, direction) for hub in request.hubs for direction in DIRECTIONS]
        cursors = []
        async with _translated(connection), connection.pipeline():
            for hub, direction in groups:
                cursor = connection.cursor()
                await cursor.execute(
                    _COVERAGE[direction],
                    (
                        hub,
                        list(request.remote[hub]),
                        request.fresh_since,
                        request.start,
                        request.end,
                        request.max_base_price,
                    ),
                )
                cursors.append(cursor)
        found: Coverage = {}
        async with _translated(connection):
            for group, cursor in zip(groups, cursors, strict=True):
                found[group] = normalized_coverage(starmap(DayCoverage, await cursor.fetchall()))
        return Timed(found, None, 1)

    async def upsert(
        self, slot: NonNegativeInt, route_plans: Sequence[RoutePlan], batch_rows: PositiveInt
    ) -> Timed[None]:
        async with self._connections[slot].cursor() as cursor:
            for position, batch in enumerate(batched(route_plans, batch_rows, strict=False)):
                try:
                    await cursor.execute(_UPSERT, _columns(batch))
                except psycopg.Error as error:
                    raise engine_error(
                        error, cursor.connection, route_plans[: position * batch_rows]
                    ) from error
        return Timed(None, None, 1)

    async def stored_itineraries(
        self, slot: NonNegativeInt, request: ItinerariesRequest
    ) -> Timed[StoredItineraries]:
        connection = self._connections[slot]
        groups = [(hub, direction) for hub in request.hubs for direction in DIRECTIONS]
        cursors = []
        async with _translated(connection), connection.pipeline():
            for hub, direction in groups:
                cursor = connection.cursor()
                await cursor.execute(
                    _ITINERARIES[direction],
                    (hub, request.refreshed_since, request.now, request.horizon),
                )
                cursors.append(cursor)
        found: StoredItineraries = {}
        async with _translated(connection):
            for group, cursor in zip(groups, cursors, strict=True):
                rows: list[RoutePlanRow] = await cursor.fetchall()
                found[group] = normalized_route_plans(rows)
        return Timed(found, None, 1)

    async def prune(self, slot: NonNegativeInt, before: AwareDatetime) -> Timed[None]:
        connection = self._connections[slot]
        async with _translated(connection):
            await connection.execute("DELETE FROM route_plan WHERE arrive_utc < %s", (before,))
        return Timed(None, None, 1)

    async def any_arrived(self, before: AwareDatetime) -> bool:
        (row,) = await self._fetch(
            "SELECT EXISTS (SELECT FROM route_plan WHERE arrive_utc < %s)", before
        )
        found = row[0]
        assert isinstance(found, bool)
        return found

    async def count(self) -> NonNegativeInt:
        (row,) = await self._fetch("SELECT count(*) FROM route_plan")
        found = row[0]
        assert isinstance(found, int)
        return found

    async def stored_rows(
        self, keys: Collection[Key]
    ) -> list[RoutePlan]:  # empty when no key is stored
        columns = [list(column) for column in zip(*keys, strict=True)]
        rows = await self._fetch(
            sql.SQL(
                "SELECT {columns} FROM route_plan WHERE ({key}) IN (SELECT * FROM unnest({arrays}))"
            ).format(
                columns=_COLUMNS,
                key=_KEY,
                arrays=sql.SQL(", ").join(
                    sql.SQL(f"%b::{COLUMN_TYPES[field]}[]") for field in KEY_FIELDS
                ),
            ),
            *columns,
        )
        return list(starmap(RoutePlan, rows))
