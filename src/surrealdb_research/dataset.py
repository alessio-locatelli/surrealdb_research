import enum
import hashlib
import itertools
import random
import string
from collections.abc import Iterable, Sequence
from datetime import UTC, datetime, timedelta
from typing import Final, NamedTuple

from surrealdb_research._types import (
    AwareDatetime,
    CurrencyCode,
    NaiveDatetime,
    NonEmptyStr,
    NonNegativeInt,
    OperatorCode,
    PositiveFloat,
    PositiveInt,
    Probability,
    StopCode,
)

REFERENCE_TIME: Final = datetime(2026, 12, 1, 6, tzinfo=UTC)
HORIZON: Final = timedelta(days=30)
KEY_FIELDS: Final = (
    "origin",
    "destination",
    "depart_local",
    "arrive_local",
    "operator",
    "number",
)
CURRENCY_RATES: Final[dict[CurrencyCode, PositiveFloat]] = {
    "EUR": 1.0,
    "GBP": 1.17,
    "PLN": 0.23,
    "USD": 0.92,
}
_CURRENCIES: Final = tuple(CURRENCY_RATES)
_LINK_PREFIX: Final = "https://provider.example/book/"
_TOKEN_ALPHABET: Final = string.ascii_letters + string.digits
_SLOT: Final = timedelta(minutes=5)


class RoutePlan(NamedTuple):
    origin: StopCode
    destination: StopCode
    depart_local: NaiveDatetime
    arrive_local: NaiveDatetime
    operator: OperatorCode
    number: PositiveInt
    depart_utc: AwareDatetime
    arrive_utc: AwareDatetime
    written_at: AwareDatetime
    day: NaiveDatetime
    price: PositiveFloat
    base_price: PositiveFloat
    currency: CurrencyCode
    duration_m: PositiveInt
    distance_km: PositiveFloat
    departing: bool
    arriving: bool
    capacity: PositiveInt
    via: StopCode | None
    provider: NonEmptyStr
    link: NonEmptyStr


type Key = tuple[StopCode, StopCode, NaiveDatetime, NaiveDatetime, OperatorCode, PositiveInt]

FIELDS: Final = RoutePlan._fields
MUTABLE_FIELDS: Final = tuple(field for field in FIELDS if field not in KEY_FIELDS)


def key_of(route_plan: RoutePlan) -> Key:
    return (
        route_plan.origin,
        route_plan.destination,
        route_plan.depart_local,
        route_plan.arrive_local,
        route_plan.operator,
        route_plan.number,
    )


class Stop(NamedTuple):
    code: StopCode
    region: NonNegativeInt
    utc_offset_h: int
    weight: PositiveFloat
    x_km: float
    y_km: float


class Universe(NamedTuple):
    seed: int
    stops: tuple[Stop, ...]
    operators: tuple[OperatorCode, ...]
    remote: dict[StopCode, tuple[StopCode, ...]]

    def hubs(self, count: PositiveInt) -> tuple[StopCode, ...]:
        if count > len(self.stops):
            msg = f"{count} hubs requested, but the universe has {len(self.stops)} stops"
            raise ValueError(msg)
        ranked = sorted(self.stops, key=lambda stop: (-stop.weight, stop.code))
        return tuple(stop.code for stop in ranked[:count])


class Scale(enum.StrEnum):
    TINY = "tiny"
    SMALL = "small"
    MEDIUM = "medium"
    LARGE = "large"


SCALE_ROWS: Final[dict[Scale, PositiveInt]] = {
    Scale.TINY: 2_000,
    Scale.SMALL: 50_000,
    Scale.MEDIUM: 150_000,
    Scale.LARGE: 400_000,
}


def make_universe(seed: int, stops: PositiveInt = 120, regions: PositiveInt = 30) -> Universe:
    rng = random.Random(f"universe:{seed}")
    codes: set[StopCode] = set()
    while len(codes) < stops:
        codes.add("".join(rng.choices(string.ascii_uppercase, k=3)))
    ordered = sorted(codes)
    rng.shuffle(ordered)
    region_offsets = [rng.randint(-5, 3) for _ in range(regions)]
    region_centres = [
        (rng.uniform(-2_500, 2_500), rng.uniform(-1_500, 1_500)) for _ in range(regions)
    ]
    built = []
    for rank, code in enumerate(ordered):
        region = rank % regions if rank < regions else rng.randrange(regions)
        centre_x, centre_y = region_centres[region]
        built.append(
            Stop(
                code=code,
                region=region,
                utc_offset_h=region_offsets[region],
                weight=1.0 / (rank + 1) ** 0.9,
                x_km=centre_x + rng.uniform(-300, 300),
                y_km=centre_y + rng.uniform(-300, 300),
            )
        )
    operators = tuple(
        sorted({"".join(rng.choices(string.ascii_uppercase, k=2)) for _ in range(60)})
    )
    remote = {
        stop.code: tuple(sorted(other.code for other in built if other.region != stop.region))
        for stop in built
    }
    return Universe(seed=seed, stops=tuple(built), operators=operators, remote=remote)


def _token(rng: random.Random, length: PositiveInt) -> str:
    return "".join(rng.choices(_TOKEN_ALPHABET, k=length))


class RoutePlanFactory:
    __slots__ = ("_cumulative", "_rng", "_routes", "universe")

    def __init__(self, universe: Universe, stream: str) -> None:
        self.universe = universe
        self._rng = random.Random(f"{stream}:{universe.seed}")
        self._routes = tuple(
            (origin, destination)
            for origin in universe.stops
            for destination in universe.stops
            if origin.code != destination.code
        )
        self._cumulative = tuple(
            itertools.accumulate(
                origin.weight * destination.weight for origin, destination in self._routes
            )
        )

    def route(self, touching: frozenset[StopCode] | None = None) -> tuple[Stop, Stop]:
        while True:
            origin, destination = self._rng.choices(self._routes, cum_weights=self._cumulative)[0]
            if touching is None or origin.code in touching or destination.code in touching:
                return origin, destination

    def route_plan(
        self,
        origin: Stop,
        destination: Stop,
        depart_utc: AwareDatetime,
        written_at: AwareDatetime,
    ) -> RoutePlan:
        rng = self._rng
        distance_km = max(
            ((origin.x_km - destination.x_km) ** 2 + (origin.y_km - destination.y_km) ** 2) ** 0.5,
            150.0,
        )
        duration_m = int(distance_km / 12) + 30 + 5 * rng.randrange(0, 13)
        via = None
        if rng.random() < 0.2:
            via = rng.choice(self.universe.stops).code
            duration_m += 60 + 5 * rng.randrange(0, 60)
        arrive_utc = depart_utc + timedelta(minutes=duration_m)
        depart_local = (depart_utc + timedelta(hours=origin.utc_offset_h)).replace(tzinfo=None)
        arrive_local = (arrive_utc + timedelta(hours=destination.utc_offset_h)).replace(tzinfo=None)
        currency = rng.choice(_CURRENCIES)
        price = round(
            rng.uniform(0.04, 0.16) * distance_km / CURRENCY_RATES[currency] + rng.uniform(9, 60),
            2,
        )
        return RoutePlan(
            origin=origin.code,
            destination=destination.code,
            depart_local=depart_local,
            arrive_local=arrive_local,
            operator=rng.choice(self.universe.operators),
            number=rng.randrange(1, 10_000),
            depart_utc=depart_utc,
            arrive_utc=arrive_utc,
            written_at=written_at,
            day=depart_local.replace(hour=0, minute=0),
            price=price,
            base_price=round(price * CURRENCY_RATES[currency], 2),
            currency=currency,
            duration_m=duration_m,
            distance_km=round(distance_km, 1),
            departing=depart_local.hour < 15,
            arriving=arrive_local.hour >= 11,
            capacity=rng.randrange(1, 10),
            via=via,
            provider=rng.choice(("alpha", "beta", "gamma")),
            link=_LINK_PREFIX + _token(rng, rng.randrange(80, 600)),
        )

    def departure(self, start: AwareDatetime, span: timedelta) -> AwareDatetime:
        return start + _SLOT * self._rng.randrange(span // _SLOT)

    def written_before(self, moment: AwareDatetime, span: timedelta) -> AwareDatetime:
        return moment - timedelta(seconds=self._rng.randrange(int(span.total_seconds())))

    def repriced(self, route_plan: RoutePlan, written_at: AwareDatetime) -> RoutePlan:
        factor = self._rng.uniform(0.85, 1.15)
        price = round(route_plan.price * factor, 2)
        return route_plan._replace(
            price=price,
            base_price=round(price * CURRENCY_RATES[route_plan.currency], 2),
            capacity=self._rng.randrange(1, 10),
            written_at=written_at,
        )

    def sample(
        self, population: Sequence[RoutePlan], count: NonNegativeInt
    ) -> list[RoutePlan]:  # empty when count is 0
        return self._rng.sample(population, count)


def snapshot(
    universe: Universe, rows: PositiveInt, now: AwareDatetime = REFERENCE_TIME
) -> dict[Key, RoutePlan]:
    factory = RoutePlanFactory(universe, "snapshot")
    route_plans: dict[Key, RoutePlan] = {}
    start = now - timedelta(days=1)
    while len(route_plans) < rows:
        origin, destination = factory.route()
        route_plan = factory.route_plan(
            origin,
            destination,
            factory.departure(start, HORIZON + timedelta(days=1)),
            factory.written_before(now, timedelta(days=3)),
        )
        route_plans.setdefault(key_of(route_plan), route_plan)
    return route_plans


def new_route_plans(
    factory: RoutePlanFactory,
    existing: dict[Key, RoutePlan],
    hubs: frozenset[StopCode],
    count: NonNegativeInt,
    now: AwareDatetime,
    *,
    start: AwareDatetime | None = None,
    span: timedelta = HORIZON,
) -> list[RoutePlan]:  # empty when count is 0
    fresh: dict[Key, RoutePlan] = {}
    while len(fresh) < count:
        origin, destination = factory.route(hubs or None)
        route_plan = factory.route_plan(
            origin, destination, factory.departure(start or now, span), now
        )
        key = key_of(route_plan)
        if key not in existing:
            fresh.setdefault(key, route_plan)
    return list(fresh.values())


def touching(
    route_plans: Iterable[RoutePlan], hubs: frozenset[StopCode], now: AwareDatetime
) -> list[RoutePlan]:  # empty when no route_plan matches
    horizon = now + HORIZON
    return sorted(
        (
            route_plan
            for route_plan in route_plans
            if (route_plan.origin in hubs or route_plan.destination in hubs)
            and now <= route_plan.depart_utc <= horizon
        ),
        key=key_of,
    )


class Scenario(enum.StrEnum):
    INSERT = "insert"
    UPDATE = "update"
    MIXED = "mixed"


def updates_needed(scenario: Scenario, size: PositiveInt) -> NonNegativeInt:
    return {Scenario.INSERT: 0, Scenario.UPDATE: size, Scenario.MIXED: size // 2}[scenario]


def distinct_needed(searches: PositiveInt, size: PositiveInt, overlap: Probability) -> PositiveInt:
    shared = round(size * overlap)
    return shared + (size - shared) * searches


def require_candidates(needed: NonNegativeInt, available: NonNegativeInt, kind: str) -> None:
    if needed > available:
        msg = f"{needed} {kind} route plans are needed, but only {available} match the hubs"
        raise ValueError(msg)


def search_response(
    factory: RoutePlanFactory,
    existing: dict[Key, RoutePlan],
    candidates: Sequence[RoutePlan],
    hubs: frozenset[StopCode],
    scenario: Scenario,
    size: PositiveInt,
    now: AwareDatetime,
) -> list[RoutePlan]:
    updates = updates_needed(scenario, size)
    require_candidates(updates, len(candidates), "existing")
    repriced = [
        factory.repriced(route_plan, now) for route_plan in factory.sample(candidates, updates)
    ]
    return repriced + new_route_plans(factory, existing, hubs, size - updates, now)


def overlapping_responses(
    factory: RoutePlanFactory,
    candidates: Sequence[RoutePlan],
    searches: PositiveInt,
    size: PositiveInt,
    overlap: Probability,
    now: AwareDatetime,
    *,
    ordering: random.Random | None = None,
) -> list[list[RoutePlan]]:
    shared = round(size * overlap)
    own = size - shared
    needed = distinct_needed(searches, size, overlap)
    require_candidates(needed, len(candidates), "distinct")
    chosen = factory.sample(candidates, needed)
    common = chosen[:shared]
    responses = [
        [
            factory.repriced(route_plan, now + timedelta(microseconds=index))
            for route_plan in common + chosen[shared + own * index : shared + own * (index + 1)]
        ]
        for index in range(searches)
    ]
    if ordering is not None:
        for response in responses:
            ordering.shuffle(response)
    return responses


def fingerprint(route_plans: Iterable[RoutePlan]) -> str:
    digest = hashlib.sha256()
    for route_plan in sorted(route_plans, key=key_of):
        digest.update(repr(tuple(route_plan)).encode())
    return digest.hexdigest()[:16]
