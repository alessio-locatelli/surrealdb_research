import asyncio
import enum
import random
import re
from collections import Counter
from collections.abc import Collection, Mapping, Sequence
from datetime import UTC, datetime
from itertools import batched
from typing import Any, Final

from surrealdb import AsyncSurreal, AsyncWsSurrealConnection, RecordID
from surrealdb.types import Value

from surrealdb_research._types import (
    AwareDatetime,
    NonNegativeFloat,
    NonNegativeInt,
    PositiveInt,
    StopCode,
)
from surrealdb_research.dataset import FIELDS, KEY_FIELDS, MUTABLE_FIELDS, Key, RoutePlan, key_of
from surrealdb_research.engines.base import (
    SECONDARY_INDEXES,
    EngineError,
    IndexSet,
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

NAMESPACE: Final = "research"
DATABASE: Final = "workload"
LOAD_BATCH_ROWS: Final = 1_000
MAX_ATTEMPTS: Final = 4
CONFLICT_MARKERS: Final = (
    "Transaction conflict",
    "Resource busy",
    "can be retried",
    "write conflict",
)
_NAIVE_FIELDS: Final = frozenset({"depart_local", "arrive_local", "day"})
_DURATION_PART: Final = re.compile(r"(\d+(?:\.\d+)?)(ns|\u00b5s|us|ms|s|m|h)")
_DURATION: Final = re.compile(f"(?:{_DURATION_PART.pattern})+")
_DURATION_MS: Final = {
    "ns": 1e-6,
    "\u00b5s": 1e-3,
    "us": 1e-3,
    "ms": 1.0,
    "s": 1e3,
    "m": 6e4,
    "h": 3.6e6,
}
_UPSERT: Final = (
    "INSERT INTO route_plan $rows ON DUPLICATE KEY UPDATE "
    + ", ".join(f"{field} = $input.{field}" for field in MUTABLE_FIELDS)
    + " RETURN NONE;"
)
_COVERAGE: Final = {
    direction: (
        "SELECT day, math::min(base_price) AS min_base_price, count() AS route_plans"
        " FROM route_plan"
        f" WHERE {hub} = $hub_{{index}} AND {direction.value} = true"
        f" AND {other} IN $remote_{{index}}"
        " AND written_at >= $fresh_since AND depart_local >= $start AND depart_local < $end"
        " AND base_price <= $max_base_price GROUP BY day;"
    )
    for direction, hub, other in (
        (Direction.DEPARTING, "origin", "destination"),
        (Direction.ARRIVING, "destination", "origin"),
    )
}
_HUB_INDEX: Final = {
    Direction.DEPARTING: "route_plan_secondary_0",
    Direction.ARRIVING: "route_plan_secondary_1",
}
_ITINERARIES: Final = {
    direction: (
        f"SELECT {', '.join(ROUTE_PLAN_COLUMNS)} FROM route_plan"
        f" WHERE {hub} = $hub_{{index}} AND {direction.value} = true"
        " AND written_at >= $refreshed_since AND depart_utc >= $now AND depart_utc <= $horizon;"
    )
    for direction, hub in (
        (Direction.DEPARTING, "origin"),
        (Direction.ARRIVING, "destination"),
    )
}


class Keying(enum.StrEnum):
    INDEX = "index"
    RECORD_ID = "record-id"


def duration_ms(text: str) -> NonNegativeFloat:
    if not _DURATION.fullmatch(text):
        msg = f"not a SurrealDB duration: {text!r}"
        raise ValueError(msg)
    return sum(float(amount) * _DURATION_MS[unit] for amount, unit in _DURATION_PART.findall(text))


def _aware(value: datetime) -> AwareDatetime:
    return value if value.tzinfo is not None else value.replace(tzinfo=UTC)


def _moment(value: datetime, *, naive: bool) -> datetime:
    return datetime(
        value.year,
        value.month,
        value.day,
        value.hour,
        value.minute,
        value.second,
        value.microsecond,
        tzinfo=None if naive else UTC,
    )


def _plain(value: object, *, naive: bool) -> object:
    if isinstance(value, datetime):
        return _moment(value, naive=naive)
    return value


def _coverage_result(request: CoverageRequest, statement_rows: list[Any]) -> Coverage:
    groups = [(hub, direction) for hub in request.hubs for direction in DIRECTIONS]
    return {
        group: normalized_coverage(
            DayCoverage(
                _moment(row["day"], naive=True),
                float(row["min_base_price"]),
                int(row["route_plans"]),
            )
            for row in rows
        )
        for group, rows in zip(groups, statement_rows, strict=True)
    }


def covering_stops(keys: Collection[Key]) -> list[StopCode]:  # empty without keys
    remaining = list(keys)
    chosen: list[StopCode] = []
    while remaining:
        ((stop, _),) = Counter(part for key in remaining for part in key[:2]).most_common(1)
        chosen.append(stop)
        remaining = [key for key in remaining if stop not in key[:2]]
    return chosen


def _record_id(key: Key) -> RecordID:
    return RecordID(
        "route_plan", [_aware(part) if isinstance(part, datetime) else part for part in key]
    )


def document(route_plan: RoutePlan, keying: Keying) -> dict[str, Value]:
    row: dict[str, Value] = {
        field: _aware(value) if isinstance(value, datetime) else value
        for field, value in zip(FIELDS, route_plan, strict=True)
    }
    if keying is Keying.RECORD_ID:
        row["id"] = _record_id(route_plan[:6])
    return row


class SurrealError(EngineError):
    pass


def coverage_statement(direction: Direction, index: int, *, hub_index: bool = False) -> str:
    statement = _COVERAGE[direction].format(index=index)
    if hub_index:
        return statement.replace(
            "FROM route_plan WHERE", f"FROM route_plan WITH INDEX {_HUB_INDEX[direction]} WHERE"
        )
    return statement


class SurrealEngine:
    __slots__ = ("_connections", "_rng", "hub_index", "keying", "name", "url")

    def __init__(
        self, name: str, url: str, keying: Keying = Keying.INDEX, *, hub_index: bool = False
    ) -> None:
        self.name = name
        self.url = url
        self.keying = keying
        self.hub_index = hub_index
        self._connections: list[AsyncWsSurrealConnection] = []
        self._rng = random.Random(name)

    async def _connect(self) -> AsyncWsSurrealConnection:
        connection = AsyncSurreal(self.url)
        assert isinstance(connection, AsyncWsSurrealConnection)
        await connection.connect()
        await connection.signin({"username": "root", "password": "root"})
        await connection.query(
            f"DEFINE NAMESPACE IF NOT EXISTS {NAMESPACE}; USE NS {NAMESPACE};"
            f" DEFINE DATABASE IF NOT EXISTS {DATABASE};"
        )
        await connection.use(NAMESPACE, DATABASE)
        return connection

    async def open(self, connections: PositiveInt) -> None:
        self._connections = [await self._connect() for _ in range(connections)]

    async def close(self) -> None:
        for connection in self._connections:
            await connection.close()
        self._connections = []

    async def _query(
        self, slot: NonNegativeInt, statement: str, variables: Mapping[str, Value]
    ) -> Timed[list[Any]]:
        server_ms = 0.0
        for attempt in range(1, MAX_ATTEMPTS + 1):
            response = await self._connections[slot].query_raw(statement, dict(variables))
            try:
                statements = response["result"]
            except KeyError:
                message = str(response["error"])
            else:
                server_ms += sum(duration_ms(found["time"]) for found in statements)
                failed = [found for found in statements if found["status"] != "OK"]
                if not failed:
                    return Timed([found["result"] for found in statements], server_ms, attempt)
                message = str(failed[0]["result"])
            if not any(marker in message for marker in CONFLICT_MARKERS):
                raise SurrealError(message, attempts=attempt)
            if attempt < MAX_ATTEMPTS:
                await asyncio.sleep(self._rng.uniform(0.01, 0.05) * attempt)
        raise TransactionConflictError(message, attempts=MAX_ATTEMPTS)

    async def describe(self) -> dict[str, object]:
        info = await self._query(0, "INFO FOR TABLE route_plan;", {})
        return {
            "engine": "surrealdb",
            "version": await self._connections[0].version(),
            "keying": self.keying.value,
            "coverage_plan": "hub-index" if self.hub_index else "default",
            "indexes": sorted(str(definition) for definition in info.value[0]["indexes"].values()),
        }

    async def reset(self) -> None:
        await self._query(
            0,
            "REMOVE TABLE IF EXISTS route_plan; DEFINE TABLE route_plan TYPE NORMAL SCHEMALESS;",
            {},
        )

    async def load(self, route_plans: Sequence[RoutePlan]) -> None:
        for batch in batched(route_plans, LOAD_BATCH_ROWS, strict=False):
            await self._query(
                0,
                "INSERT INTO route_plan $rows RETURN NONE;",
                {"rows": [document(route_plan, self.keying) for route_plan in batch]},
            )

    async def create_indexes(self, indexes: IndexSet) -> None:
        statements = [
            f"DEFINE INDEX route_plan_secondary_{position} ON route_plan"
            f" FIELDS {', '.join(fields)};"
            for position, fields in enumerate(SECONDARY_INDEXES[indexes])
        ]
        if self.keying is Keying.INDEX:
            statements.insert(
                0,
                f"DEFINE INDEX route_plan_key ON route_plan FIELDS {', '.join(KEY_FIELDS)} UNIQUE;",
            )
        for statement in statements:
            await self._query(0, statement, {})

    async def server_clock_ms(self, slot: NonNegativeInt) -> NonNegativeFloat | None:  # ruff: ignore[no-self-use, unused-method-argument]
        return None

    async def coverage(self, slot: NonNegativeInt, request: CoverageRequest) -> Timed[Coverage]:
        variables: dict[str, Value] = {
            "fresh_since": request.fresh_since,
            "start": _aware(request.start),
            "end": _aware(request.end),
            "max_base_price": request.max_base_price,
        }
        statements: list[str] = []
        for index, hub in enumerate(request.hubs):
            variables[f"hub_{index}"] = hub
            variables[f"remote_{index}"] = list(request.remote[hub])
            statements.extend(
                coverage_statement(direction, index, hub_index=self.hub_index)
                for direction in DIRECTIONS
            )
        answer = await self._query(slot, " ".join(statements), variables)
        return Timed(_coverage_result(request, answer.value), answer.server_ms, answer.attempts)

    async def upsert(
        self, slot: NonNegativeInt, route_plans: Sequence[RoutePlan], batch_rows: PositiveInt
    ) -> Timed[None]:
        server_ms = 0.0
        attempts = 1
        for position, batch in enumerate(batched(route_plans, batch_rows, strict=False)):
            try:
                answer = await self._query(
                    slot,
                    _UPSERT,
                    {"rows": [document(route_plan, self.keying) for route_plan in batch]},
                )
            except EngineError as error:
                error.committed = tuple(route_plans[: position * batch_rows])
                raise
            server_ms += answer.server_ms or 0.0
            attempts = max(attempts, answer.attempts)
        return Timed(None, server_ms, attempts)

    async def stored_itineraries(
        self, slot: NonNegativeInt, request: ItinerariesRequest
    ) -> Timed[StoredItineraries]:
        groups = [(hub, direction) for hub in request.hubs for direction in DIRECTIONS]
        variables: dict[str, Value] = {
            "refreshed_since": request.refreshed_since,
            "now": request.now,
            "horizon": request.horizon,
        }
        statements: list[str] = []
        for index, hub in enumerate(request.hubs):
            variables[f"hub_{index}"] = hub
            statements.extend(
                _ITINERARIES[direction].format(index=index) for direction in DIRECTIONS
            )
        answer = await self._query(slot, " ".join(statements), variables)
        found: StoredItineraries = {}
        for group, rows in zip(groups, answer.value, strict=True):
            converted: list[RoutePlanRow] = [
                tuple(
                    _plain(row[column], naive=column in _NAIVE_FIELDS)
                    for column in ROUTE_PLAN_COLUMNS
                )
                for row in rows
            ]
            found[group] = normalized_route_plans(converted)
        return Timed(found, answer.server_ms, answer.attempts)

    async def prune(self, slot: NonNegativeInt, before: AwareDatetime) -> Timed[None]:
        answer = await self._query(
            slot,
            "DELETE route_plan WHERE arrive_utc < $before RETURN NONE;",
            {"before": before},
        )
        return Timed(None, answer.server_ms, answer.attempts)

    async def count(self) -> NonNegativeInt:
        answer = await self._query(0, "SELECT count() AS rows FROM route_plan GROUP ALL;", {})
        (rows,) = answer.value
        return int(rows[0]["rows"]) if rows else 0

    async def any_arrived(self, before: AwareDatetime) -> bool:
        answer = await self._query(
            0,
            "SELECT VALUE id FROM route_plan WHERE arrive_utc < $before LIMIT 1;",
            {"before": before},
        )
        (found,) = answer.value
        return bool(found)

    async def stored_rows(
        self, keys: Collection[Key]
    ) -> list[RoutePlan]:  # empty when no key is stored
        wanted = frozenset(keys)
        answer = await self._query(
            0,
            f"SELECT {', '.join(FIELDS)} FROM route_plan"
            " WHERE origin IN $stops OR destination IN $stops;",
            {"stops": list(covering_stops(wanted))},
        )
        route_plans = (
            RoutePlan._make(_plain(row[field], naive=field in _NAIVE_FIELDS) for field in FIELDS)
            for row in answer.value[0]
        )
        return [route_plan for route_plan in route_plans if key_of(route_plan) in wanted]
