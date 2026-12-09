"""Tests of tide behaviour that must hold for every input the routes can be handed: replay without an NTR, offsets beyond
the representable range, route names, and the sum rule each route family states."""

from __future__ import annotations

import numpy
import pandas
import pytest

from multidriver_swg.timeseries_synthesis.decisions import RouteSelectionError
from multidriver_swg.timeseries_synthesis.outcomes import OutcomeError, TideFailure, TideOffset
from multidriver_swg.timeseries_synthesis.scenario import ScenarioError
from multidriver_swg.timeseries_synthesis.tide import (
    TideError,
    TideRecord,
    TideRoute,
    TideUnit,
    compose_tide,
    reached_inputs,
    resolve_window,
    tide_generator,
)

HOUR = pandas.Timedelta(1, unit="h")
DONOR_START = pandas.Timestamp("2020-06-15 03:00")


def _record(*, ntr: bool) -> TideRecord:
    index = pandas.date_range("2018-01-01", "2020-12-31 23:00", freq="1h", name="date_time")
    tide = pandas.Series(numpy.sin(numpy.arange(len(index)) / 3.0), index=index, name="tide_ft")
    residual = pandas.Series(0.1, index=index, name="ntr_ft") if ntr else None
    return TideRecord(tide, residual)


def _unit() -> TideUnit:
    return TideUnit(length=6 * HOUR, step=HOUR, start=DONOR_START)


def _ntr() -> pandas.Series:
    return pandas.Series(0.0, index=pandas.to_timedelta(numpy.arange(7), unit="h"))


@pytest.mark.parametrize("outcome", [TideOffset(100.0), TideFailure((100.0,))], ids=["offset", "failure"])
def test_replaying_an_outcome_of_the_window_route_against_a_record_with_no_ntr_is_refused_naming_the_ntr(outcome):
    route = TideRoute("decomposed_window", _record(ntr=False), {"window_hours": 24.0})
    with pytest.raises((TideError, OutcomeError)) as caught:
        resolve_window(_unit(), route, outcome)
    assert caught.value.field == "ntr"


@pytest.mark.parametrize(
    ("outcome", "field"),
    [(TideOffset(1e30), "start_offset"), (TideFailure((1e30,)), "rejected_offsets")],
    ids=["offset", "failure"],
)
def test_an_offset_beyond_the_representable_range_is_refused_as_an_outcome_naming_its_field(outcome, field):
    route = TideRoute("month_matched_any_year", _record(ntr=False), {})
    with pytest.raises(OutcomeError) as caught:
        resolve_window(_unit(), route, outcome)
    assert caught.value.field == field


def test_a_scenario_route_that_is_not_registered_is_refused_by_the_reached_inputs_as_a_tide_route_is():
    routes = {"tide": "month_matched_any_year", "sea_level_scenario": "no_such_scenario"}
    with pytest.raises((TideError, ScenarioError, RouteSelectionError)):
        reached_inputs("sampled_components", "stochastic", routes)


def test_a_window_of_a_current_route_is_composed_only_with_a_term():
    window = resolve_window(
        _unit(), TideRoute("month_matched_any_year", _record(ntr=False), {}, tide_generator(2, {})[0])
    ).window
    with pytest.raises(TideError) as caught:
        compose_tide(window, _ntr(), None)
    assert caught.value.field == "msl_term"


def test_a_window_of_the_legacy_route_is_composed_with_no_term():
    route = TideRoute(
        "legacy_recent_years",
        _record(ntr=False),
        {"recent_years": 2, "shift_window_hours": 4.0},
        tide_generator(2, {})[0],
    )
    window = resolve_window(_unit(), route).window
    with pytest.raises(TideError) as caught:
        compose_tide(window, _ntr(), 0.35)
    assert caught.value.field == "msl_term"
