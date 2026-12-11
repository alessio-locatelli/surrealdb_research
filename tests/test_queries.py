from datetime import timedelta

import pytest

from surrealdb_research.dataset import REFERENCE_TIME, key_of, make_universe, snapshot
from surrealdb_research.queries import (
    MAX_BASE_PRICE,
    DayCoverage,
    Direction,
    Model,
    coverage_request,
    itineraries_request,
    route_plan_row,
)


@pytest.fixture
def universe():
    return make_universe(11)


@pytest.fixture
def model(universe):
    return Model(dict(snapshot(universe, 800)))


def test_coverage_matches_a_direct_count(universe, model):
    hub = universe.hubs(1)[0]
    request = coverage_request((hub,), universe.remote, REFERENCE_TIME)

    coverage = model.coverage(request)

    matching = [
        route_plan
        for route_plan in model.route_plans.values()
        if route_plan.origin == hub
        and route_plan.departing
        and route_plan.destination in universe.remote[hub]
        and route_plan.written_at >= request.fresh_since
        and request.start <= route_plan.depart_local < request.end
        and route_plan.base_price <= MAX_BASE_PRICE
    ]
    assert sum(day.route_plans for day in coverage[hub, Direction.DEPARTING]) == len(matching)
    assert matching
    cheapest = min(matching, key=lambda route_plan: route_plan.base_price)
    assert (
        DayCoverage(
            cheapest.day,
            cheapest.base_price,
            sum(route_plan.day == cheapest.day for route_plan in matching),
        )
        in coverage[hub, Direction.DEPARTING]
    )


def test_stored_itineraries_follow_freshness_and_flags(universe, model):
    hubs = universe.hubs(2)
    request = itineraries_request(hubs, REFERENCE_TIME)

    stored = model.stored_itineraries(request)

    assert set(stored) == {(hub, direction) for hub in hubs for direction in Direction}
    for (hub, direction), rows in stored.items():
        assert rows == tuple(sorted(rows))
        for row in rows:
            route_plan = model.route_plans[row[:6]]  # type: ignore[index]
            assert (
                route_plan.origin if direction is Direction.DEPARTING else route_plan.destination
            ) == hub
            assert route_plan.departing if direction is Direction.DEPARTING else route_plan.arriving
            assert route_plan.written_at >= request.refreshed_since


def test_apply_replaces_and_prune_removes(model):
    cutoff = REFERENCE_TIME + timedelta(days=2)
    route_plan = next(found for found in model.route_plans.values() if found.arrive_utc >= cutoff)
    changed = route_plan._replace(base_price=route_plan.base_price + 1, written_at=REFERENCE_TIME)
    before = len(model.route_plans)  # pytriage: TR5

    model.apply([changed])
    gone = model.prune(cutoff)

    assert model.route_plans[key_of(route_plan)] == changed
    assert gone > 0
    assert len(model.route_plans) == before - gone
    assert all(found.arrive_utc >= cutoff for found in model.route_plans.values())


def test_route_plan_row_starts_with_the_key(model):
    route_plan = next(iter(model.route_plans.values()))

    assert route_plan_row(route_plan)[:6] == key_of(route_plan)
