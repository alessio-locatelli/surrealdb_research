import enum
from collections.abc import Collection, Sequence
from typing import Final, NamedTuple, Protocol

from surrealdb_research._types import (
    AwareDatetime,
    NonNegativeFloat,
    NonNegativeInt,
    PositiveInt,
)
from surrealdb_research.dataset import Key, RoutePlan
from surrealdb_research.queries import (
    Coverage,
    CoverageRequest,
    ItinerariesRequest,
    StoredItineraries,
)


class IndexSet(enum.StrEnum):
    KEY = "key"
    STABLE = "stable"
    STABLE_WRITTEN = "stable-written"
    FULL = "full"


SECONDARY_INDEXES: Final[dict[IndexSet, tuple[tuple[str, ...], ...]]] = {
    IndexSet.KEY: (),
    IndexSet.STABLE: (("origin", "departing"), ("destination", "arriving")),
    IndexSet.STABLE_WRITTEN: (
        ("origin", "departing", "written_at"),
        ("destination", "arriving", "written_at"),
    ),
    IndexSet.FULL: (
        ("origin", "departing", "written_at"),
        ("destination", "arriving", "written_at"),
        ("base_price",),
        ("arrive_utc",),
        ("depart_utc",),
    ),
}


class Timed[T](NamedTuple):
    value: T
    server_ms: NonNegativeFloat | None
    attempts: PositiveInt


class EngineError(RuntimeError):
    def __init__(
        self, message: str, committed: Sequence[RoutePlan] = (), attempts: PositiveInt = 1
    ) -> None:
        super().__init__(message)
        self.committed = tuple(committed)
        self.attempts = attempts


class TransactionConflictError(EngineError):
    pass


class OutcomeUnknownError(RuntimeError):
    def __init__(self, message: str, committed: Sequence[RoutePlan] = ()) -> None:
        super().__init__(message)
        self.committed = tuple(committed)


class Engine(Protocol):
    name: str
    url: str

    async def open(self, connections: PositiveInt) -> None: ...

    async def close(self) -> None: ...

    async def describe(self) -> dict[str, object]: ...

    async def reset(self) -> None: ...

    async def load(self, route_plans: Sequence[RoutePlan]) -> None: ...

    async def create_indexes(self, indexes: IndexSet) -> None: ...

    async def server_clock_ms(self, slot: NonNegativeInt) -> NonNegativeFloat | None: ...

    async def coverage(self, slot: NonNegativeInt, request: CoverageRequest) -> Timed[Coverage]: ...

    async def upsert(
        self, slot: NonNegativeInt, route_plans: Sequence[RoutePlan], batch_rows: PositiveInt
    ) -> Timed[None]: ...

    async def stored_itineraries(
        self, slot: NonNegativeInt, request: ItinerariesRequest
    ) -> Timed[StoredItineraries]: ...

    async def prune(self, slot: NonNegativeInt, before: AwareDatetime) -> Timed[None]: ...

    async def count(self) -> NonNegativeInt: ...

    async def any_arrived(self, before: AwareDatetime) -> bool: ...

    async def stored_rows(
        self, keys: Collection[Key]
    ) -> list[RoutePlan]: ...  # empty when no key is stored
