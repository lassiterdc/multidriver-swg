"""Further tests of the rainfall decision: the inputs a rescaling must refuse or report, role names the code must not hold, and the pair records of its routes."""

from __future__ import annotations

import re

import pandas as pd
import pytest

from multidriver_swg import divergence_ledger
from multidriver_swg.pairs import registered_pairs
from multidriver_swg.timeseries_synthesis import rain
from multidriver_swg.timeseries_synthesis.decisions import DecisionRegistry
from multidriver_swg.timeseries_synthesis.rain import (
    MULTIPLIER_TIME_STRETCH,
    SINGLE_MULTIPLIER,
    RainRescalingError,
    RainRoles,
    Rescaled,
    RescalingNotConverged,
    max_mean_rain_intensity,
    rainfall_decision,
    rescale_to_target_depth,
    rescale_unit,
    single_multiplier,
)

DEPTH = "depth_mm"
INTENSITY = "max_4hr_mean_mm_per_hr"
ROLES = RainRoles(DEPTH, INTENSITY, 4)
PARAMETERS = {"n_cutoff": 100, "rtol": 0.01, "atol": 0.1}
LONGEST_STORM = pd.Timedelta(48, "hours")
BASIN_MM = (0.0, 2.0, 8.0, 20.0, 8.0, 2.0, 0.0, 0.0)
CELL_MM = (0.93, 1.86, 2.79, 3.72, 2.79, 1.86, 0.93, 0.93)
ONE_HOUR = pd.Timedelta(hours=1)
REACHABLE = {DEPTH: 26.04, INTENSITY: 5.58}


def _observed() -> pd.DataFrame:
    index = pd.date_range("2021-03-01", periods=len(BASIN_MM), freq="1h", name="date_time")
    return pd.DataFrame({"mm_per_hr": BASIN_MM, "cell_1": CELL_MM}, index=index)


def _unit(route, targets, *, roles=ROLES, observed=None, single_role=None):
    """Rescale one donor under `route` of a decision built for `roles`."""
    registry = DecisionRegistry()
    rain.register_rainfall_decision(roles, single_role or roles.depth, registry)
    declared = registry.decision(rain.DECISION).route(route).parameters
    selection = registry.select(rain.DECISION, route, {name: PARAMETERS[name] for name in declared})
    return rescale_unit(
        selection,
        targets=targets,
        observed=_observed() if observed is None else observed,
        max_observed_duration=LONGEST_STORM,
        roles=roles,
    )


def _targets_for(route):
    return REACHABLE if route == MULTIPLIER_TIME_STRETCH else {DEPTH: 5.0}


def test_a_target_intensity_of_zero_is_reported_not_converged_and_raises_nothing():
    result = _unit(MULTIPLIER_TIME_STRETCH, {DEPTH: 20.0, INTENSITY: 0.0})
    assert isinstance(result, RescalingNotConverged)
    assert not hasattr(result, "series")


def test_an_intensity_role_is_rescaled_whatever_it_is_named():
    free = _unit(
        MULTIPLIER_TIME_STRETCH,
        {DEPTH: 26.04, "peak_rate": 5.58},
        roles=RainRoles(DEPTH, "peak_rate", 4),
    )
    assert isinstance(free, Rescaled)
    assert free.intensity == pytest.approx(5.58, rel=0.01)
    assert free.depth == pytest.approx(26.04, rel=0.01)


def test_the_moving_mean_duration_comes_from_the_roles_hours_and_not_from_the_role_name():
    plain = _unit(MULTIPLIER_TIME_STRETCH, REACHABLE)
    named_for_other_hours = _unit(
        MULTIPLIER_TIME_STRETCH,
        {DEPTH: 26.04, "max_2hr_mean_mm_per_hr": 5.58},
        roles=RainRoles(DEPTH, "max_2hr_mean_mm_per_hr", 4),
    )
    assert isinstance(plain, Rescaled)
    assert isinstance(named_for_other_hours, Rescaled)
    pd.testing.assert_frame_equal(plain.series, named_for_other_hours.series)


@pytest.mark.parametrize("target", [float("nan"), float("inf"), float("-inf"), -5.0])
def test_the_one_multiplier_route_refuses_a_target_that_is_not_a_finite_positive_number(target):
    with pytest.raises(RainRescalingError):
        single_multiplier(_observed(), target, role=DEPTH, roles=ROLES)


@pytest.mark.parametrize("target", [float("nan"), float("inf"), float("-inf"), -5.0])
@pytest.mark.parametrize("role", [DEPTH, INTENSITY])
def test_a_unit_with_an_unattainable_one_multiplier_target_is_reported_not_converged(target, role):
    result = _unit(SINGLE_MULTIPLIER, {role: target}, single_role=role)
    assert isinstance(result, RescalingNotConverged)
    assert not hasattr(result, "series")


@pytest.mark.parametrize(
    ("route", "targets", "missing"),
    [
        (MULTIPLIER_TIME_STRETCH, {DEPTH: 20.0}, INTENSITY),
        (MULTIPLIER_TIME_STRETCH, {INTENSITY: 5.0}, DEPTH),
        (SINGLE_MULTIPLIER, {}, DEPTH),
    ],
)
def test_a_unit_without_a_target_for_a_role_its_route_attains_is_refused_naming_the_role(route, targets, missing):
    with pytest.raises(ValueError, match=missing):
        _unit(route, targets)


@pytest.mark.parametrize("route", [MULTIPLIER_TIME_STRETCH, SINGLE_MULTIPLIER])
def test_a_donor_without_the_rain_column_is_refused_naming_the_column(route):
    donor = _observed().drop(columns="mm_per_hr")
    with pytest.raises(ValueError, match="mm_per_hr"):
        _unit(route, _targets_for(route), observed=donor)


@pytest.mark.parametrize("route", [MULTIPLIER_TIME_STRETCH, SINGLE_MULTIPLIER])
def test_a_donor_of_one_step_has_no_time_step_and_is_not_rescaled(route):
    try:
        result = _unit(route, _targets_for(route), observed=_observed().iloc[:1])
    except ValueError:
        return
    assert isinstance(result, RescalingNotConverged)


@pytest.mark.parametrize("depth", [0.0, -3.0])
def test_the_current_depth_rescaling_refuses_a_depth_that_is_not_positive(depth):
    with pytest.raises(RainRescalingError):
        rescale_to_target_depth(_observed(), depth, ONE_HOUR)


@pytest.mark.parametrize("hours", [0, -2, float("nan"), float("inf")])
def test_the_current_moving_mean_refuses_a_duration_that_is_not_a_positive_number_of_hours(hours):
    with pytest.raises(ValueError):
        max_mean_rain_intensity(_observed()["mm_per_hr"], hours, step_hours=1.0)


@pytest.mark.parametrize("hours", [float("inf"), float("-inf")])
def test_roles_refuse_an_infinite_moving_mean_duration(hours):
    with pytest.raises(ValueError):
        RainRoles(DEPTH, INTENSITY, hours)


def test_each_route_function_is_the_pair_side_its_pair_records_for_it():
    decision = rainfall_decision(ROLES, DEPTH)
    sides = registered_pairs()["timeseries-synthesis.multiplier_time_stretch"]
    assert sides["pre_refactor"] is decision.route(MULTIPLIER_TIME_STRETCH).entry.function
    assert sides["current"] is decision.route(SINGLE_MULTIPLIER).entry.function


def test_every_synthesis_pair_has_both_sides_and_one_ledger_entry_and_no_other():
    registered = {pair: sides for pair, sides in registered_pairs().items() if pair.startswith("timeseries-synthesis.")}
    ledgered = {
        entry["id"] for entry in divergence_ledger.load().pairs if entry["id"].startswith("timeseries-synthesis.")
    }
    assert registered
    assert set(registered) == ledgered
    for pair, sides in registered.items():
        assert set(sides) == {"pre_refactor", "current"}, pair


_CALLS_LEGACY_WRONG = re.compile(
    r"\b(wrong|incorrect|bug|bugs|buggy|mistake|mistaken|flaw|flawed|faulty|defect|defective|erroneous|broken)\b",
    re.IGNORECASE,
)


def test_no_synthesis_ledger_entry_calls_the_legacy_method_wrong():
    entries = [e for e in divergence_ledger.load().pairs if e["id"].startswith("timeseries-synthesis.")]
    assert entries
    offending = {
        (entry["id"], key): match.group(0)
        for entry in entries
        for key in ("changed", "why", "judged_correct_when")
        if key in entry and (match := _CALLS_LEGACY_WRONG.search(entry[key]))
    }
    assert not offending


def test_a_simulated_event_with_no_rain_depth_is_written_with_zero_rainfall():
    result = _unit(MULTIPLIER_TIME_STRETCH, {DEPTH: 0.0, INTENSITY: 5.0})
    assert isinstance(result, Rescaled)
    assert result.zero_rainfall
    assert (result.series["mm_per_hr"] == 0).all()
