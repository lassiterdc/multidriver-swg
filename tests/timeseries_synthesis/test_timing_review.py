"""Pins for the timing decisions and the lag-support reader: inputs that must be refused and are not.

Each test states an input the lag seam receives and the refusal a caller needs instead of a silent result or a stray
exception. Where the refusal may reasonably come at construction or at use, the test accepts either.
"""

from __future__ import annotations

import math

import pytest

import multidriver_swg.timeseries_synthesis as synthesis
from multidriver_swg.run_configuration.main_configuration import (
    TimeseriesSynthesisConfiguration as Configuration,
)
from multidriver_swg.run_configuration.main_configuration import (
    TimeseriesSynthesisDecisionConfiguration as DecisionConfiguration,
)
from multidriver_swg.timeseries_synthesis.admission import (
    PreflightError,
    PreflightInputs,
    PreflightMode,
    preflight,
    system_contributions,
)
from multidriver_swg.timeseries_synthesis.decisions import RouteSelectionError
from multidriver_swg.timeseries_synthesis.lag_supports import (
    FitEntry,
    LagDeclarations,
    LagSupportError,
    LagSupports,
    SampleEntry,
    read_lag_supports,
)
from multidriver_swg.timeseries_synthesis.outcomes import OutcomeError
from multidriver_swg.timeseries_synthesis.timing import (
    DonorEvent,
    EventPeaks,
    LagCase,
    LagSequence,
    LagUnit,
    LagVector,
    PatternPair,
    lag_contributions,
    lag_known_issue_report,
    peak_definition_label,
    peak_time,
    supply_lag,
)

INSTANT = "instantaneous_peak"
DECLARED = LagDeclarations(INSTANT, "ntr_peak_minus_rain_peak", "separated", "hours")
REFUSALS = (RouteSelectionError, OutcomeError, ValueError)


def _event(rain, ntr):
    return DonorEvent("e1", {INSTANT: EventPeaks(rain, ntr)})


def _sequence(*methods, **extra):
    return LagSequence(methods, INSTANT, "no_truncation", **extra)


# --- a lag a method places is a finite number of hours ---------------------------------------------------------


@pytest.mark.parametrize("bad", [math.nan, math.inf, -math.inf, True, "3"], ids=["nan", "inf", "-inf", "bool", "text"])
def test_a_configured_lag_that_is_not_a_finite_number_of_hours_is_refused_not_supplied(bad):
    with pytest.raises(REFUSALS):
        supply_lag(LagUnit("u", configured_lag=bad), LagVector(), _sequence("configured_lag"))
    with pytest.raises(REFUSALS):
        supply_lag(LagUnit("u"), LagVector(), _sequence("configured_lag", configured_lag=bad))


@pytest.mark.parametrize(
    ("rain", "ntr"), [(math.nan, 2.0), (1.0, math.inf), (-math.inf, 2.0)], ids=["nan_rain", "inf_ntr", "inf_rain"]
)
def test_an_event_whose_peak_time_is_not_finite_supplies_no_lag(rain, ntr):
    event = _event(rain, ntr)
    unit = LagUnit("u", rain_event=event, ntr_event=event)
    with pytest.raises(REFUSALS):
        supply_lag(unit, LagVector(), _sequence("donor_event_peak_lag"))


def test_a_pattern_pair_offset_that_is_not_finite_supplies_no_lag():
    unit = LagUnit("u", pattern_pair=PatternPair("p", math.nan))
    with pytest.raises(REFUSALS):
        supply_lag(unit, LagVector(), _sequence("paired_pattern_offset"))


@pytest.mark.parametrize("route", [INSTANT, "moving_window_peak"])
def test_a_series_on_a_time_axis_with_a_non_finite_time_has_no_peak_time(route):
    window = None if route == INSTANT else 2.0
    with pytest.raises(RouteSelectionError):
        peak_time([0.0, math.nan, 2.0], [1.0, 2.0, 3.0], route, window)


# --- the lag-measurement route and its window are refused when they cannot be read ------------------------------


@pytest.mark.parametrize(
    "window", [0, -4.0, math.nan, math.inf, "x", True], ids=["zero", "neg", "nan", "inf", "text", "bool"]
)
def test_a_window_that_is_not_a_positive_finite_number_of_hours_has_no_peak_definition(window):
    with pytest.raises(RouteSelectionError):
        peak_definition_label("moving_window_peak", window)


def _preflight(methods, *, truncation="no_truncation", peak=(INSTANT, {}), supports=None, cases=None, configured=1.0):
    registry = system_contributions()
    lag_contributions(registry, supports=supports, cases=cases or [], configured_lag=configured)
    configuration = Configuration(
        decisions=(
            DecisionConfiguration("lag_measurement", peak[0], peak[1]),
            DecisionConfiguration("lag_truncation", truncation, {}),
        ),
        lag_supply_methods=methods,
    )
    try:
        preflight(
            configuration,
            PreflightInputs(form="sampled_components", arm="stochastic"),
            PreflightMode.STOCHASTIC,
            decisions=synthesis.DECISIONS,
            contributions=registry,
        )
    except PreflightError as error:
        return [(r.decision, r.field) for r in error.refusals]
    return []


@pytest.mark.parametrize("window", [0.0, -4.0, "x"], ids=["zero", "neg", "text"])
def test_the_preflight_refuses_a_window_that_is_not_a_positive_number_naming_the_field(window):
    refused = _preflight(("configured_lag",), peak=("moving_window_peak", {"window_hours": window}))
    assert ("lag_measurement", "window_hours") in refused


def test_the_preflight_lists_an_unregistered_truncation_route_as_a_refusal_rather_than_raising_it():
    refused = _preflight(("configured_lag",), truncation="clip")
    assert ("lag_truncation", "route") in refused


@pytest.mark.parametrize(
    ("peak", "truncation"),
    [("median_peak", "no_truncation"), (INSTANT, "clip")],
    ids=["peak_route", "truncation_route"],
)
def test_the_known_issue_report_refuses_an_unregistered_route_with_a_route_refusal(peak, truncation):
    with pytest.raises(RouteSelectionError):
        lag_known_issue_report(("configured_lag",), peak, truncation)


# --- a reached entry must be the entry of the candidate's key ---------------------------------------------------


@pytest.mark.parametrize("kind", ["sample", "fit"])
def test_an_entry_supplied_under_a_key_it_does_not_carry_is_refused_naming_the_key(kind):
    cases = [LagCase(LagUnit("u", lag_key="k"), LagVector())]
    try:
        if kind == "sample":
            supports = LagSupports(samples={"k": SampleEntry("other", "s1", (1.0, 2.0), DECLARED)}, samples_read=True)
            methods = ("empirical_lag_draw",)
        else:
            supports = LagSupports(
                fits={"k": FitEntry("other", "f1", "s1", "uniform", (0.0, 10.0), DECLARED)}, fits_read=True
            )
            methods = ("fitted_lag_draw",)
    except LagSupportError:
        return
    assert ("lag_supply", "key") in _preflight(methods, supports=supports, cases=cases)


# --- the file reader refuses what it cannot read, with its own error ---------------------------------------------


def test_a_lag_support_file_that_is_not_utf8_text_is_refused_naming_the_file(tmp_path):
    path = tmp_path / "lag_supports.json"
    path.write_bytes(b"\xff\xfe\x00{")
    with pytest.raises(LagSupportError, match="lag_supports.json"):
        read_lag_supports(path, sample=True, fit=True)
