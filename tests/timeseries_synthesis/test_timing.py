"""Tests of the timing decisions: carried delays, the ordered lag methods, replay at the lag seam, the draw methods and the checks that run before any draw.

Events, samples and fits are invented; each test states the lags it uses. A generator that fails on any call stands in
for "no draw happened" wherever a path must not draw.
"""

from __future__ import annotations

import dataclasses
import warnings

import numpy
import pytest

import multidriver_swg.timeseries_synthesis as package
from multidriver_swg.run_configuration.main_configuration import (
    TimeseriesSynthesisConfiguration as Configuration,
)
from multidriver_swg.run_configuration.main_configuration import (
    TimeseriesSynthesisDecisionConfiguration as DecisionConfiguration,
)
from multidriver_swg.run_configuration.routes import RouteKnownIssueWarning
from multidriver_swg.timeseries_synthesis.admission import (
    ContributionRegistry,
    PreflightError,
    PreflightInputs,
    PreflightMode,
    preflight,
)
from multidriver_swg.timeseries_synthesis.decisions import DecisionRegistry, RouteSelectionError
from multidriver_swg.timeseries_synthesis.lag_supports import (
    FitEntry,
    LagDeclarations,
    LagSupports,
    SampleEntry,
)
from multidriver_swg.timeseries_synthesis.outcomes import LagDraw, OutcomeError
from multidriver_swg.timeseries_synthesis.timing import (
    LAG_METHODS,
    CarriedDelay,
    DonorEvent,
    EventPeaks,
    LagCase,
    LagSequence,
    LagToken,
    LagUnit,
    LagVector,
    PatternPair,
    lag_contributions,
    lag_known_issue_report,
    lag_of_carried_delay,
    lag_outcome,
    measured_lag,
    peak_definition_label,
    peak_time,
    reached_support_kinds,
    shift_for_carried_delay,
    supply_lag,
)

INSTANT = "instantaneous_peak"
DECLARED = LagDeclarations(INSTANT, "ntr_peak_minus_rain_peak", "separated", "hours")


class Forbidden:
    """A generator whose every use fails: a path that must not draw is given this."""

    def __getattr__(self, name):
        raise AssertionError(f"the generator was used through {name!r}")


def _event(identity, rain=10.0, ntr=15.0, definition=INSTANT):
    return DonorEvent(identity, {definition: EventPeaks(rain, ntr)})


def _shared(identity="u", event=None, **extra):
    event = event or _event("e1")
    return LagUnit(identity, rain_event=event, ntr_event=event, **extra)


def _sequence(*methods, truncation="no_truncation", **extra):
    return LagSequence(methods, INSTANT, truncation, **extra)


def _supports(sample=True, fit=True, key="k", values=(1.0, 2.0, 4.0)):
    return LagSupports(
        samples={key: SampleEntry(key, "s1", values, DECLARED)} if sample else {},
        fits={key: FitEntry(key, "f1", "s1", "uniform", (0.0, 10.0), DECLARED)} if fit else {},
        samples_read=sample,
        fits_read=fit,
    )


# --- carried delay --------------------------------------------------------------------------------------------


def test_a_carried_delay_consults_no_method_and_is_not_refused_on_its_sign():
    unit = LagUnit("u")
    sequence = _sequence("fitted_lag_draw")
    for convention, lag in (("ntr_peak_minus_rain_peak", 2.0), ("rain_peak_minus_ntr_peak", -2.0)):
        result = supply_lag(unit, LagVector(delay=CarriedDelay(2.0, convention)), sequence)
        assert (result.lag, result.method, result.passed_over) == (lag, "carried_delay", ())


def test_a_delay_declared_rain_peak_minus_ntr_peak_places_the_ntr_peak_before_the_rain_peak():
    delay = CarriedDelay(2.0, "rain_peak_minus_ntr_peak")
    rain_peak, ntr_peak = 10.0, 20.0
    shifted = ntr_peak + shift_for_carried_delay(ntr_peak, rain_peak, delay)
    assert shifted == pytest.approx(rain_peak - 2.0)
    assert lag_of_carried_delay(delay) == -2.0


def test_a_delay_that_declares_no_known_convention_is_refused():
    with pytest.raises(OutcomeError, match="sign_convention"):
        CarriedDelay(2.0, "ntr_minus_rain")


def test_a_vector_that_places_no_lag_receives_none_and_consults_no_method():
    result = supply_lag(LagUnit("u"), LagVector(places_lag=False), _sequence("configured_lag"))
    assert (result.lag, result.method) == (None, "not_applicable")


# --- the ordered methods --------------------------------------------------------------------------------------


def test_the_first_applicable_method_in_the_configured_order_supplies_the_lag_and_the_passed_over_are_listed():
    event = _event("e1", rain=10.0, ntr=None)
    unit = LagUnit("u", rain_event=event, ntr_event=event)
    result = supply_lag(unit, LagVector(), _sequence("rain_donor_event_peak_lag", "configured_lag", configured_lag=3.0))
    assert (result.lag, result.method, result.tag) == (3.0, "configured_lag", "configured value")
    assert [p.method for p in result.passed_over] == ["rain_donor_event_peak_lag"]
    assert "NTR peak" in result.passed_over[0].reason


def test_the_order_decides_which_method_applies_when_two_do():
    unit = _shared(configured_lag=None)
    donor_first = supply_lag(unit, LagVector(), _sequence("donor_event_peak_lag", "configured_lag", configured_lag=3.0))
    configured_first = supply_lag(
        unit, LagVector(), _sequence("configured_lag", "donor_event_peak_lag", configured_lag=3.0)
    )
    assert (donor_first.lag, donor_first.method, donor_first.tag) == (
        5.0,
        "donor_event_peak_lag",
        "observed donor lag: event e1",
    )
    assert (configured_first.lag, configured_first.method) == (3.0, "configured_lag")


def test_the_donor_event_methods_apply_to_the_cases_they_name():
    shared = _shared()
    split = LagUnit("u", rain_event=_event("r"), ntr_event=_event("n", rain=1.0, ntr=9.0))
    assert supply_lag(split, LagVector(), _sequence("rain_donor_event_peak_lag")).lag == 5.0
    assert supply_lag(split, LagVector(), _sequence("ntr_donor_event_peak_lag")).lag == 8.0
    with pytest.raises(RouteSelectionError, match="covered by none"):
        supply_lag(split, LagVector(), _sequence("donor_event_peak_lag"))
    with pytest.raises(RouteSelectionError, match="covered by none"):
        supply_lag(shared, LagVector(), _sequence("ntr_donor_event_peak_lag"))


def test_a_paired_pattern_offset_applies_only_under_a_pairing():
    paired = LagUnit("u", pattern_pair=PatternPair("p1", -1.5))
    result = supply_lag(paired, LagVector(), _sequence("paired_pattern_offset"))
    assert (result.lag, result.tag) == (-1.5, "paired pattern offset: pair p1")
    with pytest.raises(RouteSelectionError, match="not paired"):
        supply_lag(LagUnit("u"), LagVector(), _sequence("paired_pattern_offset"))


def test_a_peak_found_absent_advances_the_sequence_but_a_peak_never_evaluated_is_refused_where_the_prefix_reaches_it():
    never = DonorEvent("e2", {"moving_window_peak_4h": EventPeaks(1.0, 2.0)})
    unit = _shared(event=never)
    covered = supply_lag(unit, LagVector(), _sequence("configured_lag", "donor_event_peak_lag", configured_lag=3.0))
    assert covered.method == "configured_lag"
    with pytest.raises(RouteSelectionError, match="peak_definition") as caught:
        supply_lag(unit, LagVector(), _sequence("donor_event_peak_lag", "configured_lag", configured_lag=3.0))
    assert caught.value.field == "peak_definition"
    absent = _shared(event=_event("e3", ntr=None))
    assert (
        supply_lag(absent, LagVector(), _sequence("donor_event_peak_lag", "configured_lag", configured_lag=3.0)).method
        == "configured_lag"
    )


def test_a_unit_no_method_covers_is_refused_naming_the_unit_and_the_sequence():
    with pytest.raises(RouteSelectionError) as caught:
        supply_lag(LagUnit("unit-7"), LagVector(), _sequence("configured_lag", "paired_pattern_offset"))
    assert "unit-7" in str(caught.value) and "configured_lag" in str(caught.value)


def test_a_sequence_names_registered_methods_once_each():
    with pytest.raises(RouteSelectionError, match="not a registered lag method"):
        _sequence("configured_lag", "median_lag")
    with pytest.raises(RouteSelectionError, match="twice"):
        _sequence("configured_lag", "configured_lag")
    with pytest.raises(RouteSelectionError, match="at least one"):
        _sequence()
    with pytest.raises(RouteSelectionError, match="lag_truncation|registered route"):
        _sequence("configured_lag", truncation="clip")


# --- replay at the lag seam -----------------------------------------------------------------------------------


def test_a_token_is_re_derived_from_its_evidence_with_no_draw():
    unit = _shared()
    sequence = _sequence("donor_event_peak_lag", "configured_lag", configured_lag=3.0, generator=Forbidden())
    live = supply_lag(unit, LagVector(), sequence)
    token = lag_outcome(unit, live, sequence)
    assert isinstance(token, LagToken)
    assert supply_lag(unit, LagVector(), sequence, outcome=token) == live


def test_a_token_naming_a_method_that_is_not_first_applicable_is_refused():
    unit = _shared()
    sequence = _sequence("donor_event_peak_lag", "configured_lag", configured_lag=3.0)
    with pytest.raises(OutcomeError, match="first applicable"):
        supply_lag(unit, LagVector(), sequence, outcome=LagToken("configured_lag", 3.0, "configured value"))


@pytest.mark.parametrize(
    "token",
    [
        LagToken("donor_event_peak_lag", 6.0, "observed donor lag: event e1"),
        LagToken("donor_event_peak_lag", 5.0, "observed donor lag: event other"),
    ],
    ids=["value_differs", "named_event_differs"],
)
def test_a_token_that_disagrees_with_the_re_derived_lag_or_event_is_refused(token):
    with pytest.raises(OutcomeError):
        supply_lag(_shared(), LagVector(), _sequence("donor_event_peak_lag"), outcome=token)


def test_a_vector_carrying_a_delay_replays_without_consulting_the_sequence():
    vector = LagVector(delay=CarriedDelay(2.0, "ntr_peak_minus_rain_peak"))
    sequence = _sequence("fitted_lag_draw", generator=Forbidden())
    live = supply_lag(LagUnit("u"), vector, sequence)
    assert supply_lag(LagUnit("u"), vector, sequence, outcome=lag_outcome(LagUnit("u"), live, sequence)) == live
    with pytest.raises(OutcomeError, match="consults no method"):
        supply_lag(LagUnit("u"), vector, sequence, outcome=LagDraw(1.0, "empirical_lag_draw", "k", "s1", None))


# --- the draw methods -----------------------------------------------------------------------------------------


def test_an_empirical_draw_is_a_member_of_the_sample_and_replays_with_no_draw():
    unit = _shared(lag_key="k")
    live_sequence = _sequence("empirical_lag_draw", supports=_supports(), generator=numpy.random.default_rng(5))
    live = supply_lag(unit, LagVector(), live_sequence)
    assert live.lag in (1.0, 2.0, 4.0)
    token = lag_outcome(unit, live, live_sequence)
    replay_sequence = dataclasses.replace(live_sequence, generator=Forbidden())
    assert supply_lag(unit, LagVector(), replay_sequence, outcome=token).lag == live.lag


def test_an_empirical_value_outside_the_sample_is_refused():
    unit = _shared(lag_key="k")
    sequence = _sequence("empirical_lag_draw", supports=_supports(values=(1.0, 2.0)), generator=Forbidden())
    with pytest.raises(OutcomeError, match="member"):
        supply_lag(unit, LagVector(), sequence, outcome=LagDraw(1.5, "empirical_lag_draw", "k", "s1", None))


def test_a_fitted_draw_under_truncation_lies_inside_the_observed_support_and_names_both_identities():
    unit = _shared(lag_key="k")
    sequence = _sequence(
        "fitted_lag_draw",
        truncation="truncate_to_observed_support",
        supports=_supports(),
        generator=numpy.random.default_rng(2),
    )
    values = []
    for _ in range(50):
        result = supply_lag(unit, LagVector(), sequence)
        values.append(result.lag)
    assert all(1.0 <= value <= 4.0 for value in values)
    token = lag_outcome(unit, result, sequence)
    assert (token.fit_identifier, token.sample_identity, token.lag_key) == ("f1", "s1", "k")


def test_a_fitted_replay_naming_another_fit_for_the_key_is_refused():
    unit = _shared(lag_key="k")
    sequence = _sequence("fitted_lag_draw", supports=_supports(sample=False), generator=Forbidden())
    with pytest.raises(OutcomeError, match="fit_identifier"):
        supply_lag(unit, LagVector(), sequence, outcome=LagDraw(3.0, "fitted_lag_draw", "k", "s1", "other-fit"))


@pytest.mark.parametrize(
    ("truncation", "value"),
    [("no_truncation", 11.0), ("no_truncation", -0.5), ("truncate_to_observed_support", 5.0)],
    ids=["above_fit_support", "below_fit_support", "inside_fit_outside_observed"],
)
def test_a_fitted_value_outside_the_fit_or_under_truncation_the_observed_support_is_refused(truncation, value):
    unit = _shared(lag_key="k")
    sequence = _sequence("fitted_lag_draw", truncation=truncation, supports=_supports(), generator=Forbidden())
    with pytest.raises(OutcomeError, match="support"):
        supply_lag(unit, LagVector(), sequence, outcome=LagDraw(value, "fitted_lag_draw", "k", "s1", "f1"))


def test_a_draw_for_another_key_or_another_sample_is_refused():
    unit = _shared(lag_key="k")
    sequence = _sequence("empirical_lag_draw", supports=_supports(), generator=Forbidden())
    for draw, field in (
        (LagDraw(2.0, "empirical_lag_draw", "other", "s1", None), "lag_key"),
        (LagDraw(2.0, "empirical_lag_draw", "k", "s2", None), "sample_identity"),
    ):
        with pytest.raises(OutcomeError) as caught:
            supply_lag(unit, LagVector(), sequence, outcome=draw)
        assert caught.value.field == field


def test_a_draw_method_with_no_generator_or_no_key_is_refused_rather_than_guessed():
    with pytest.raises(RouteSelectionError, match="generator"):
        supply_lag(_shared(lag_key="k"), LagVector(), _sequence("empirical_lag_draw", supports=_supports()))
    with pytest.raises(RouteSelectionError, match="lag_key"):
        supply_lag(_shared(), LagVector(), _sequence("empirical_lag_draw", supports=_supports(), generator=Forbidden()))


def test_a_draw_does_not_apply_to_a_key_with_no_supplied_entry_and_the_sequence_goes_on():
    unit = _shared(lag_key="absent")
    sequence = _sequence(
        "fitted_lag_draw", "configured_lag", supports=_supports(), configured_lag=3.0, generator=Forbidden()
    )
    result = supply_lag(unit, LagVector(), sequence)
    assert result.method == "configured_lag" and "no fit" in result.passed_over[0].reason


# --- known issues ---------------------------------------------------------------------------------------------


def test_every_selected_method_warns_and_is_reported_even_when_no_unit_reaches_it():
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        report = lag_known_issue_report(("configured_lag", "fitted_lag_draw"), INSTANT, "no_truncation")
    messages = [str(w.message) for w in caught if issubclass(w.category, RouteKnownIssueWarning)]
    for issue in LAG_METHODS["fitted_lag_draw"].known_issues:
        assert any("fitted_lag_draw" in m and issue in m for m in messages)
    assert sum("configured_lag" in m for m in messages) == len(LAG_METHODS["configured_lag"].known_issues)
    assert [(r.decision, r.name) for r in report.routes][:3] == [
        ("lag_supply", "ordered_lag_methods"),
        ("lag_supply", "configured_lag"),
        ("lag_supply", "fitted_lag_draw"),
    ]


def test_the_known_issue_report_refuses_an_unregistered_method():
    with pytest.raises(RouteSelectionError):
        lag_known_issue_report(("median_lag",), INSTANT, "no_truncation")


# --- registered decisions and measurement ---------------------------------------------------------------------


def test_the_three_timing_decisions_are_registered_with_the_run_registry_and_select_by_route():
    registry = package.DECISIONS
    assert {"lag_supply", "lag_measurement", "lag_truncation"} <= {d.name for d in registry.decisions()}
    assert registry.select("lag_supply", "ordered_lag_methods", {"methods": ("configured_lag",)}).entry.name == (
        "ordered_lag_methods"
    )
    assert registry.select("lag_measurement", "moving_window_peak", {"window_hours": 4.0}).parameters == {
        "window_hours": 4.0
    }
    assert [r.name for r in registry.routes("lag_truncation")] == ["no_truncation", "truncate_to_observed_support"]
    with pytest.raises(RouteSelectionError) as omitted:
        registry.select("lag_measurement", "moving_window_peak", {})
    assert omitted.value.field == "window_hours"
    with pytest.raises(RouteSelectionError, match="not a registered route"):
        registry.select("lag_truncation", "clip", {})


def test_a_moving_window_peak_differs_from_the_instantaneous_peak_on_a_spiky_series():
    times = [0, 1, 2, 3, 4, 5, 6]
    values = [0, 9, 0, 0, 4, 4, 4]
    assert peak_time(times, values, "instantaneous_peak") == 1
    assert peak_time(times, values, "moving_window_peak", 3.0) == 5.0
    assert peak_definition_label("moving_window_peak", 3.0) == "moving_window_peak_3h"


def test_the_lag_is_ntr_peak_time_minus_rain_peak_time():
    times = [0.0, 1.0, 2.0, 3.0, 4.0]
    rain = (times, [0, 5, 1, 0, 0])
    ntr = (times, [0, 0, 0, 2, 1])
    assert measured_lag(rain, ntr, "instantaneous_peak") == 2.0
    assert measured_lag(ntr, rain, "instantaneous_peak") == -2.0


@pytest.mark.parametrize(
    ("times", "window"),
    [([0, 1, 3, 4], 2.0), ([0, 1, 2, 3], 1.5), ([0, 1, 2, 3], 5.0)],
    ids=["uneven_grid", "fractional_step_count", "longer_than_series"],
)
def test_a_moving_window_is_refused_where_it_cannot_be_read(times, window):
    with pytest.raises(RouteSelectionError):
        peak_time(times, [1, 2, 3, 4], "moving_window_peak", window)


# --- reached supports and the preflight -----------------------------------------------------------------------


@pytest.mark.parametrize(
    ("methods", "truncation", "expected"),
    [
        (("empirical_lag_draw",), "no_truncation", (True, False)),
        (("fitted_lag_draw",), "truncate_to_observed_support", (True, True)),
        (("fitted_lag_draw",), "no_truncation", (False, True)),
        (("configured_lag", "paired_pattern_offset"), "truncate_to_observed_support", (False, False)),
        (("empirical_lag_draw", "fitted_lag_draw"), "no_truncation", (True, True)),
    ],
    ids=["a_empirical", "b_fitted_truncated", "c_fitted_untruncated", "d_neither", "both"],
)
def test_a_sequence_reaches_exactly_the_entries_its_methods_read(methods, truncation, expected):
    assert reached_support_kinds(methods, truncation) == expected


def _check(
    supports,
    methods,
    *,
    cases=None,
    truncation="no_truncation",
    peak=(INSTANT, None),
    form="sampled_components",
    arm="stochastic",
    configured_lag=None,
):
    cases = [LagCase(_shared(lag_key="k"), LagVector())] if cases is None else cases
    registry = ContributionRegistry()
    lag_contributions(registry, supports=supports, cases=cases, configured_lag=configured_lag)
    route, window = peak
    parameters = {} if window is None else {"window_hours": window}
    configuration = Configuration(
        decisions=(
            DecisionConfiguration("lag_measurement", route, parameters),
            DecisionConfiguration("lag_truncation", truncation, {}),
        ),
        lag_supply_methods=methods,
    )
    try:
        preflight(
            configuration,
            PreflightInputs(form=form, arm=arm),
            PreflightMode.STOCHASTIC,
            decisions=DecisionRegistry(),
            contributions=registry,
        )
    except PreflightError as error:
        return error.refusals
    return ()


def _fields(refusals, plan=None):
    return [(r.decision, r.field) for r in refusals if plan is None or r.plan == plan]


@pytest.mark.parametrize(
    ("methods", "truncation", "supports"),
    [
        (("empirical_lag_draw",), "no_truncation", _supports(fit=False)),
        (("fitted_lag_draw",), "no_truncation", _supports(sample=False)),
        (("fitted_lag_draw",), "truncate_to_observed_support", _supports()),
        (("configured_lag",), "truncate_to_observed_support", None),
    ],
    ids=["a", "c", "b", "d"],
)
def test_a_run_supplying_exactly_the_reached_entries_passes(methods, truncation, supports):
    assert _check(supports, methods, truncation=truncation, configured_lag=3.0) == ()


def test_a_run_reaching_a_drawing_method_with_no_supply_is_refused_naming_the_artifact():
    refusals = _check(None, ("empirical_lag_draw",))
    assert _fields(refusals, "lag_supports") == [("lag_supply", "lag_supports")]
    assert "lag-support file" in refusals[0].reason


def test_a_reached_entry_the_file_does_not_hold_is_refused_naming_the_kind():
    refusals = _check(_supports(sample=False), ("fitted_lag_draw",), truncation="truncate_to_observed_support")
    assert _fields(refusals, "lag_supports") == [("lag_supply", "lag_supports")]
    assert "sample entry" in refusals[0].reason


def test_a_run_reaching_a_drawing_method_with_no_lag_key_is_refused():
    cases = [LagCase(_shared(), LagVector())]
    assert _fields(_check(_supports(), ("empirical_lag_draw",), cases=cases)) == [("lag_supply", "lag_key")]


@pytest.mark.parametrize(
    ("declarations", "field"),
    [
        (dataclasses.replace(DECLARED, sign_convention="rain_peak_minus_ntr_peak"), "sign_convention"),
        (dataclasses.replace(DECLARED, sign_convention=None), "sign_convention"),
        (dataclasses.replace(DECLARED, units="minutes"), "units"),
        (dataclasses.replace(DECLARED, peak_definition="moving_window_peak_4h"), "peak_definition"),
        (dataclasses.replace(DECLARED, ntr_basis=None), "ntr_basis"),
    ],
    ids=["opposite_sign", "no_sign", "other_units", "other_peak_definition", "no_basis"],
)
def test_a_reached_entry_that_declares_otherwise_than_the_run_selects_is_refused_before_any_draw(declarations, field):
    for kind in ("sample", "fit"):
        sample = SampleEntry("k", "s1", (1.0, 2.0), declarations if kind == "sample" else DECLARED)
        fit = FitEntry("k", "f1", "s1", "uniform", (0.0, 10.0), declarations if kind == "fit" else DECLARED)
        supports = LagSupports(samples={"k": sample}, fits={"k": fit}, samples_read=True, fits_read=True)
        refusals = _check(supports, ("fitted_lag_draw",), truncation="truncate_to_observed_support")
        assert _fields(refusals, "lag_supports") == [("lag_supply", field)]
        assert f"the {kind} entry" in refusals[0].reason


def test_a_fit_made_from_another_sample_than_the_supplied_one_is_refused():
    fit = FitEntry("k", "f1", "other", "uniform", (0.0, 10.0), DECLARED)
    supports = LagSupports(samples={"k": SampleEntry("k", "s1", (1.0, 2.0), DECLARED)}, fits={"k": fit})
    refusals = _check(supports, ("fitted_lag_draw",), truncation="truncate_to_observed_support")
    assert _fields(refusals, "lag_supports") == [("lag_supply", "sample_identity")]


def test_a_raw_basis_entry_is_admitted_by_the_raw_form_and_refused_by_the_separated_form():
    raw = dataclasses.replace(DECLARED, ntr_basis="raw")
    supports = LagSupports(fits={"k": FitEntry("k", "f1", "s1", "uniform", (0.0, 10.0), raw)}, fits_read=True)
    assert _check(supports, ("fitted_lag_draw",), form="legacy_components", arm="legacy") == ()
    refusals = _check(supports, ("fitted_lag_draw",), form="sampled_components", arm="stochastic")
    assert _fields(refusals, "lag_supports") == [("lag_supply", "ntr_basis")]


def test_an_unregistered_method_name_is_refused_by_the_preflight():
    refusals = _check(None, ("configured_lag", "median_lag"), configured_lag=1.0)
    assert [(r.field, r.value) for r in refusals] == [("methods", "median_lag")]


@pytest.mark.parametrize(
    ("methods", "passes"),
    [
        (("rain_donor_event_peak_lag", "ntr_donor_event_peak_lag"), True),
        (("ntr_donor_event_peak_lag", "rain_donor_event_peak_lag"), True),
        (("configured_lag", "rain_donor_event_peak_lag"), True),
        (("rain_donor_event_peak_lag",), False),
    ],
    ids=["rain_then_ntr", "ntr_then_rain", "configured_covers", "rain_alone_leaves_a_unit_uncovered"],
)
def test_every_unit_that_can_reach_a_lag_call_must_be_covered_by_the_sequence(methods, passes):
    rain_only = LagUnit("u-rain", rain_event=_event("r1"), ntr_event=_event("n1", rain=None, ntr=3.0))
    ntr_only = LagUnit("u-ntr", rain_event=_event("r2", ntr=None), ntr_event=_event("n2"))
    cases = [LagCase(rain_only, LagVector()), LagCase(ntr_only, LagVector())]
    refusals = _check(None, methods, cases=cases, configured_lag=2.0)
    if passes:
        assert refusals == ()
    else:
        assert _fields(refusals) == [("lag_supply", "methods")]
        assert refusals[0].value == "u-ntr" and "rain_donor_event_peak_lag" in refusals[0].reason


def test_a_unit_that_needs_no_method_needs_no_coverage():
    cases = [
        LagCase(LagUnit("carried"), LagVector(delay=CarriedDelay(1.0, "ntr_peak_minus_rain_peak"))),
        LagCase(LagUnit("rain-target"), LagVector(places_lag=False)),
    ]
    assert _check(None, ("paired_pattern_offset",), cases=cases) == ()


def test_a_coverage_check_that_meets_unavailable_evidence_refuses_naming_the_peak_definition():
    never = DonorEvent("e9", {})
    cases = [LagCase(_shared(event=never), LagVector())]
    assert _fields(_check(None, ("donor_event_peak_lag",), cases=cases)) == [("lag_measurement", "peak_definition")]
