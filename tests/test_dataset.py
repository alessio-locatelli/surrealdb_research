from datetime import timedelta

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st

from surrealdb_research.dataset import (
    HORIZON,
    REFERENCE_TIME,
    RoutePlanFactory,
    Scenario,
    fingerprint,
    key_of,
    make_universe,
    new_route_plans,
    overlapping_responses,
    search_response,
    snapshot,
    touching,
)

ROWS = 500


@pytest.fixture(scope="module")
def universe():
    return make_universe(7)


@pytest.fixture(scope="module")
def route_plans(universe):
    return snapshot(universe, ROWS)


@settings(max_examples=10, deadline=None)
@given(seed=st.integers(min_value=-(2**31), max_value=2**31))
def test_snapshot_is_deterministic_and_keyed(seed):
    first = snapshot(make_universe(seed), 50)
    second = snapshot(make_universe(seed), 50)

    assert fingerprint(first.values()) == fingerprint(second.values())
    assert all(key == key_of(route_plan) for key, route_plan in first.items())


def test_snapshot_route_plans_are_consistent(universe, route_plans):
    codes = {stop.code for stop in universe.stops}

    assert len(route_plans) == ROWS
    for route_plan in route_plans.values():
        assert route_plan.origin in codes
        assert route_plan.destination in codes
        assert route_plan.origin != route_plan.destination
        assert route_plan.arrive_utc - route_plan.depart_utc == timedelta(
            minutes=route_plan.duration_m
        )
        assert route_plan.day == route_plan.depart_local.replace(hour=0, minute=0)
        assert (
            REFERENCE_TIME - timedelta(days=1) <= route_plan.depart_utc < REFERENCE_TIME + HORIZON
        )
        assert route_plan.written_at <= REFERENCE_TIME


def test_remote_stops_exclude_the_home_region(universe):
    for stop in universe.stops:
        remote = universe.remote[stop.code]
        assert stop.code not in remote
        assert remote


def test_more_hubs_than_stops_are_refused(universe):
    with pytest.raises(ValueError, match="hubs requested"):
        universe.hubs(len(universe.stops) + 1)


def test_hubs_are_the_heaviest_stops(universe):
    hubs = universe.hubs(3)
    weights = sorted((stop.weight for stop in universe.stops), reverse=True)

    assert [
        next(stop.weight for stop in universe.stops if stop.code == hub) for hub in hubs
    ] == weights[:3]


def test_new_route_plans_are_new_and_touch_the_hubs(universe, route_plans):
    hubs = frozenset(universe.hubs(2))
    fresh = new_route_plans(
        RoutePlanFactory(universe, "test"), route_plans, hubs, 40, REFERENCE_TIME
    )

    assert len({key_of(route_plan) for route_plan in fresh}) == 40
    assert not {key_of(route_plan) for route_plan in fresh} & route_plans.keys()
    assert all(route_plan.origin in hubs or route_plan.destination in hubs for route_plan in fresh)
    assert all(route_plan.written_at == REFERENCE_TIME for route_plan in fresh)


@pytest.mark.parametrize(
    ("scenario", "existing"),
    [(Scenario.INSERT, 0), (Scenario.UPDATE, 30), (Scenario.MIXED, 15)],
)
def test_search_response_mixes_updates_and_inserts(universe, route_plans, scenario, existing):
    hubs = frozenset(universe.hubs(3))
    candidates = touching(route_plans.values(), hubs, REFERENCE_TIME)
    later = REFERENCE_TIME + timedelta(minutes=10)

    response = search_response(
        RoutePlanFactory(universe, "test"), route_plans, candidates, hubs, scenario, 30, later
    )

    assert len(response) == 30
    assert sum(key_of(route_plan) in route_plans for route_plan in response) == existing
    assert all(route_plan.written_at == later for route_plan in response)
    for route_plan in response:
        if key_of(route_plan) in route_plans:
            assert route_plan.currency == route_plans[key_of(route_plan)].currency


@pytest.mark.parametrize(("overlap", "shared"), [(0.0, 0), (0.5, 5), (1.0, 10)])
def test_overlapping_responses_share_keys(universe, route_plans, overlap, shared):
    candidates = touching(route_plans.values(), frozenset(universe.hubs(3)), REFERENCE_TIME)

    responses = overlapping_responses(
        RoutePlanFactory(universe, "test"), candidates, 3, 10, overlap, REFERENCE_TIME
    )

    keys = [{key_of(route_plan) for route_plan in response} for response in responses]
    assert all(len(found) == 10 for found in keys)
    assert len(keys[0] & keys[1] & keys[2]) == shared
    writes = [
        (key_of(route_plan), route_plan.written_at)
        for response in responses
        for route_plan in response
    ]
    assert len(set(writes)) == len(writes)


def test_search_response_needs_enough_existing_route_plans(universe, route_plans):
    hubs = frozenset(universe.hubs(1))
    candidates = touching(route_plans.values(), hubs, REFERENCE_TIME)[:5]

    with pytest.raises(ValueError, match="existing route plans are needed"):
        search_response(
            RoutePlanFactory(universe, "test"),
            route_plans,
            candidates,
            hubs,
            Scenario.UPDATE,
            6,
            REFERENCE_TIME,
        )


def test_overlapping_responses_need_enough_candidates(universe, route_plans):
    candidates = touching(route_plans.values(), frozenset(universe.hubs(1)), REFERENCE_TIME)[:5]

    with pytest.raises(ValueError, match="distinct route plans are needed"):
        overlapping_responses(
            RoutePlanFactory(universe, "test"), candidates, 2, 4, 0.0, REFERENCE_TIME
        )


def test_touching_filters_by_hub_and_window(universe, route_plans):
    hubs = frozenset(universe.hubs(2))
    found = touching(route_plans.values(), hubs, REFERENCE_TIME)

    assert found
    assert found == sorted(found, key=key_of)
    assert all(route_plan.origin in hubs or route_plan.destination in hubs for route_plan in found)
    assert all(route_plan.depart_utc >= REFERENCE_TIME for route_plan in found)


def test_new_route_plans_skip_keys_that_already_exist(universe):
    hubs = frozenset(universe.hubs(1))
    (taken,) = new_route_plans(RoutePlanFactory(universe, "collide"), {}, hubs, 1, REFERENCE_TIME)

    (fresh,) = new_route_plans(
        RoutePlanFactory(universe, "collide"), {key_of(taken): taken}, hubs, 1, REFERENCE_TIME
    )

    assert key_of(fresh) != key_of(taken)
