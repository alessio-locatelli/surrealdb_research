import enum
from collections.abc import Iterable, Mapping
from datetime import timedelta
from typing import Final, NamedTuple

from surrealdb_research._types import (
    AwareDatetime,
    NaiveDatetime,
    NonNegativeInt,
    PositiveFloat,
    PositiveInt,
    StopCode,
)
from surrealdb_research.dataset import HORIZON, Key, RoutePlan, key_of

COVERAGE_FRESHNESS: Final = timedelta(days=2)
COVERAGE_DAYS: Final = 30
MAX_BASE_PRICE: Final = 400.0
ITINERARY_FRESHNESS: Final = timedelta(hours=12)
ROUTE_PLAN_COLUMNS: Final = (
    "origin",
    "destination",
    "depart_local",
    "arrive_local",
    "operator",
    "number",
    "depart_utc",
    "arrive_utc",
    "base_price",
    "capacity",
    "link",
)


class Direction(enum.StrEnum):
    DEPARTING = "departing"
    ARRIVING = "arriving"


DIRECTIONS: Final = (Direction.DEPARTING, Direction.ARRIVING)


class CoverageRequest(NamedTuple):
    hubs: tuple[StopCode, ...]
    remote: Mapping[StopCode, tuple[StopCode, ...]]
    fresh_since: AwareDatetime
    start: NaiveDatetime
    end: NaiveDatetime
    max_base_price: PositiveFloat


class ItinerariesRequest(NamedTuple):
    hubs: tuple[StopCode, ...]
    refreshed_since: AwareDatetime
    now: AwareDatetime
    horizon: AwareDatetime


class DayCoverage(NamedTuple):
    day: NaiveDatetime
    min_base_price: PositiveFloat
    route_plans: PositiveInt


type Coverage = dict[tuple[StopCode, Direction], tuple[DayCoverage, ...]]
type RoutePlanRow = tuple[object, ...]
type StoredItineraries = dict[tuple[StopCode, Direction], tuple[RoutePlanRow, ...]]


def coverage_request(
    hubs: tuple[StopCode, ...],
    remote: Mapping[StopCode, tuple[StopCode, ...]],
    now: AwareDatetime,
) -> CoverageRequest:
    start = (now + timedelta(days=1)).replace(
        tzinfo=None, hour=0, minute=0, second=0, microsecond=0
    )
    return CoverageRequest(
        hubs=hubs,
        remote={hub: remote[hub] for hub in hubs},
        fresh_since=now - COVERAGE_FRESHNESS,
        start=start,
        end=start + timedelta(days=COVERAGE_DAYS),
        max_base_price=MAX_BASE_PRICE,
    )


def itineraries_request(hubs: tuple[StopCode, ...], now: AwareDatetime) -> ItinerariesRequest:
    return ItinerariesRequest(
        hubs=hubs, refreshed_since=now - ITINERARY_FRESHNESS, now=now, horizon=now + HORIZON
    )


def route_plan_row(route_plan: RoutePlan) -> RoutePlanRow:
    return tuple(getattr(route_plan, column) for column in ROUTE_PLAN_COLUMNS)


def normalized_coverage(
    rows: Iterable[DayCoverage],
) -> tuple[DayCoverage, ...]:  # empty when nothing matches
    return tuple(sorted(rows))


def normalized_route_plans(
    rows: Iterable[RoutePlanRow],
) -> tuple[RoutePlanRow, ...]:  # empty when nothing matches
    return tuple(sorted(rows))


class Model:
    __slots__ = ("route_plans",)

    def __init__(self, route_plans: dict[Key, RoutePlan]) -> None:
        self.route_plans = route_plans

    def apply(self, upserts: Iterable[RoutePlan]) -> None:
        for route_plan in upserts:
            self.route_plans[key_of(route_plan)] = route_plan

    def prune(self, before: AwareDatetime) -> NonNegativeInt:
        gone = [
            key for key, route_plan in self.route_plans.items() if route_plan.arrive_utc < before
        ]
        for key in gone:
            del self.route_plans[key]
        return len(gone)

    def coverage(self, request: CoverageRequest) -> Coverage:
        found: dict[tuple[StopCode, Direction], dict[NaiveDatetime, list[float]]] = {
            (hub, direction): {} for hub in request.hubs for direction in DIRECTIONS
        }
        remote = {hub: frozenset(codes) for hub, codes in request.remote.items()}
        for route_plan in self.route_plans.values():
            if not (
                route_plan.written_at >= request.fresh_since
                and request.start <= route_plan.depart_local < request.end
                and route_plan.base_price <= request.max_base_price
            ):
                continue
            for hub, other, flag, direction in (
                (
                    route_plan.origin,
                    route_plan.destination,
                    route_plan.departing,
                    Direction.DEPARTING,
                ),
                (
                    route_plan.destination,
                    route_plan.origin,
                    route_plan.arriving,
                    Direction.ARRIVING,
                ),
            ):
                if flag and hub in remote and other in remote[hub]:
                    found[hub, direction].setdefault(route_plan.day, []).append(
                        route_plan.base_price
                    )
        return {
            group: normalized_coverage(
                DayCoverage(day, min(prices), len(prices)) for day, prices in days.items()
            )
            for group, days in found.items()
        }

    def stored_itineraries(self, request: ItinerariesRequest) -> StoredItineraries:
        found: dict[tuple[StopCode, Direction], list[RoutePlanRow]] = {
            (hub, direction): [] for hub in request.hubs for direction in DIRECTIONS
        }
        hubs = frozenset(request.hubs)
        for route_plan in self.route_plans.values():
            if not (
                route_plan.written_at >= request.refreshed_since
                and request.now <= route_plan.depart_utc <= request.horizon
            ):
                continue
            if route_plan.departing and route_plan.origin in hubs:
                found[route_plan.origin, Direction.DEPARTING].append(route_plan_row(route_plan))
            if route_plan.arriving and route_plan.destination in hubs:
                found[route_plan.destination, Direction.ARRIVING].append(route_plan_row(route_plan))
        return {group: normalized_route_plans(rows) for group, rows in found.items()}
