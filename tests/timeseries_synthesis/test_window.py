"""The window rule: its decision and routes, the rain-anchored extent, the NTR-peak anchor, the legacy route and the buffer-grid preflight.

Each rain series is a short invented one whose pulses, extent and significance are decidable by hand; the legacy cases are
the three frames the legacy-buffer unit registers, so the legacy route is checked against the legacy text itself.
"""

from __future__ import annotations

import json
from types import SimpleNamespace

import numpy
import pandas
import pytest

from multidriver_swg.run_configuration.main_configuration import (
    TimeseriesSynthesisConfiguration as Configuration,
)
from multidriver_swg.run_configuration.main_configuration import (
    TimeseriesSynthesisDecisionConfiguration as DecisionConfiguration,
)
from multidriver_swg.timeseries_synthesis import forms
from multidriver_swg.timeseries_synthesis.acceptance import ACCEPTANCE_POLICY_DECISION, LEGACY_ATTAINMENT_ONLY
from multidriver_swg.timeseries_synthesis.admission import (
    CONTRIBUTIONS,
    ContributionRegistry,
    PreflightError,
    PreflightInputs,
    PreflightMode,
    preflight,
)
from multidriver_swg.timeseries_synthesis.decisions import DECISIONS, RouteSelectionError, SelectionPolicy
from multidriver_swg.timeseries_synthesis.design_storms import read_design_storm_catalog
from multidriver_swg.timeseries_synthesis.event_buffer import legacy_event_buffer
from multidriver_swg.timeseries_synthesis.window import (
    CONFIGURED_SINGLE_RULE,
    LEGACY_PER_TYPE,
    WINDOW_DECISION,
    WINDOW_PLAN,
    WindowError,
    configured_event_window,
    required_extent,
    window,
)

SINGLE = {
    "pre_rain_buffer_hours": 2.0,
    "post_rain_buffer_hours": 3.0,
    "peak_buffer_hours": 2.0,
    "significant_pulse_fraction": 0.5,
}
LEGACY = {
    "timeseries_buffer_around_peaks_h": 3.0,
    "timeseries_buffer_before_first_rain_h": 2.0,
    "buffer_window_raindepth_fraction_to_trigger_tserties_extension": 0.1,
    "max_length_hours_by_type": {"combined": 96.0},
}
ZERO_NTR_ARM = "conventional_rainfall_target"


def _select(route: str, parameters: dict[str, object]):
    return DECISIONS.select(WINDOW_DECISION, route, parameters)


def _single(**changes):
    return _select(CONFIGURED_SINGLE_RULE, {**SINGLE, **changes})


def _legacy_selection():
    return _select(LEGACY_PER_TYPE, LEGACY)


def _extent(rain, *, step=1.0, **changes):
    return required_extent(rain, forms.RAINFALL_CONSTANT_BOUNDARY, "absolute", _single(**changes), step_hours=step)


# --- the decision and its two routes -------------------------------------------------------------------------------


def test_the_window_decision_is_explicit_and_has_exactly_the_two_declared_routes():
    declared = DECISIONS.decision(WINDOW_DECISION)

    assert declared.policy is SelectionPolicy.EXPLICIT
    assert declared.default is None
    assert declared.route(CONFIGURED_SINGLE_RULE).parameters == {
        "pre_rain_buffer_hours": float,
        "post_rain_buffer_hours": float,
        "peak_buffer_hours": float,
        "significant_pulse_fraction": float,
    }
    assert declared.route(LEGACY_PER_TYPE).parameters == {
        "timeseries_buffer_around_peaks_h": float,
        "timeseries_buffer_before_first_rain_h": float,
        "buffer_window_raindepth_fraction_to_trigger_tserties_extension": float,
        "max_length_hours_by_type": dict,
    }


def test_omitting_the_route_is_refused():
    with pytest.raises(RouteSelectionError) as refusal:
        DECISIONS.select(WINDOW_DECISION, None, SINGLE)

    assert (refusal.value.decision, refusal.value.field) == (WINDOW_DECISION, "route")


@pytest.mark.parametrize("omitted", sorted(SINGLE))
def test_a_selection_omitting_a_configured_single_rule_parameter_is_refused_naming_the_field(omitted):
    parameters = {name: value for name, value in SINGLE.items() if name != omitted}

    with pytest.raises(RouteSelectionError) as refusal:
        DECISIONS.select(WINDOW_DECISION, CONFIGURED_SINGLE_RULE, parameters)

    assert (refusal.value.decision, refusal.value.field) == (WINDOW_DECISION, omitted)


@pytest.mark.parametrize("omitted", sorted(LEGACY))
def test_a_selection_omitting_a_legacy_per_type_parameter_is_refused_naming_the_field(omitted):
    parameters = {name: value for name, value in LEGACY.items() if name != omitted}

    with pytest.raises(RouteSelectionError) as refusal:
        DECISIONS.select(WINDOW_DECISION, LEGACY_PER_TYPE, parameters)

    assert refusal.value.field == omitted


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("pre_rain_buffer_hours", -1.0),
        ("post_rain_buffer_hours", float("nan")),
        ("peak_buffer_hours", 0.0),
        ("peak_buffer_hours", float("inf")),
        ("significant_pulse_fraction", 0.0),
        ("significant_pulse_fraction", 1.5),
    ],
)
def test_a_value_outside_the_support_of_a_configured_parameter_is_refused_naming_the_field(field, value):
    selection = _single(**{field: value})

    with pytest.raises(WindowError) as refusal:
        selection.entry.function(selection.parameters)

    assert (refusal.value.decision, refusal.value.field) == (WINDOW_DECISION, field)


@pytest.mark.parametrize("value", [{}, {"": 5.0}, {"combined": 0.0}, {"combined": True}, {"combined": float("inf")}])
def test_a_maximum_length_table_that_is_empty_or_holds_a_bad_entry_is_refused(value):
    selection = _select(LEGACY_PER_TYPE, {**LEGACY, "max_length_hours_by_type": value})

    with pytest.raises(WindowError) as refusal:
        selection.entry.function(selection.parameters)

    assert refusal.value.field == "max_length_hours_by_type"


def test_the_legacy_route_resolves_its_buffers_and_its_per_type_maximum_lengths():
    selection = _legacy_selection()
    rule = selection.entry.function(selection.parameters)

    assert rule.route == LEGACY_PER_TYPE
    assert rule.timeseries_buffer_around_peaks_h == 3.0
    assert dict(rule.max_length_hours_by_type) == {"combined": 96.0}


# --- the rain-anchored extent ---------------------------------------------------------------------------------------


def test_the_required_extent_is_p0_minus_pre_to_the_later_of_p1_and_the_last_significant_pulse_plus_post():
    # positive steps 2..5 (p0=2, p1=5); the pulses count back from p1 in blocks of 2 steps: {5}=4, {3,4}=1, {1,2}=2 (of 7).
    # Only the pulse at 5 holds at least half of the depth, so s=5 and the end is max(5, 5 + 3) = 8; the start is 2 - 2.
    rain = [0, 0, 2, 1, 0, 4, 0, 0, 0, 0]

    extent = _extent(rain)

    assert (extent.start_step, extent.end_step, extent.post_buffer_applied) == (0, 8, True)
    assert (extent.start_hours, extent.end_hours, extent.length_hours) == (0.0, 8.0, 8.0)


def test_the_extent_reaches_before_the_first_sample_when_the_pre_buffer_does():
    extent = _extent([1.0, 0, 0, 0], pre_rain_buffer_hours=3.0, significant_pulse_fraction=1.0)

    assert extent.start_step == -3


def test_the_post_buffer_is_measured_from_the_start_of_the_last_significant_pulse_not_from_the_last_rain():
    # one pulse at steps 1..2 carries nearly all the depth; a trace at step 5 is the last rain. The pulses from p1=5 are
    # {5}=0.1, {3,4}=0, {1,2}=5 (of 5.1), so the significant one starts at step 1: the end is max(5, 1 + 3) = 5.
    extent = _extent([0, 3.0, 2.0, 0, 0, 0.1, 0, 0, 0], peak_buffer_hours=2.0, post_rain_buffer_hours=3.0)

    assert (extent.start_step, extent.end_step) == (-1, 5)


def test_the_extent_is_never_shortened_below_the_last_positive_rain_step():
    # the post buffer is zero, so s + post falls before p1; the extent still ends on the last rain step.
    extent = _extent([0, 0, 5.0, 0, 0.5, 0.5, 0], post_rain_buffer_hours=0.0, peak_buffer_hours=1.0)

    assert extent.end_step == 5


def test_no_post_buffer_is_applied_when_no_pulse_is_significant():
    # the depth splits over two pulses at 0.5 each, and a fraction of 0.9 admits neither
    extent = _extent([1.0, 0, 0, 0, 1.0, 0, 0], peak_buffer_hours=2.0, significant_pulse_fraction=0.9)

    assert (extent.start_step, extent.end_step, extent.post_buffer_applied) == (-2, 4, False)


def test_the_required_extent_is_unchanged_by_zero_steps_around_the_rain():
    padded = _extent([0.0, 0.0, 0.0, 1.0, 2.0, 0.0, 0.0, 0.0])
    bare = _extent([1.0, 2.0])

    assert (padded.start_step - 3, padded.end_step - 3) == (bare.start_step, bare.end_step)


def test_the_required_extent_counts_its_buffers_in_steps_of_the_pattern():
    extent = _extent(
        [0, 0, 0, 2.0, 2.0, 0.0],
        step=0.5,
        pre_rain_buffer_hours=1.0,
        post_rain_buffer_hours=1.0,
        peak_buffer_hours=0.5,
    )

    # steps are half-hours: pre = 2 steps, post = 2 steps, pulse = 1 step; the pulses {4}, {3} each hold half
    assert (extent.start_step, extent.end_step, extent.step_hours) == (1, 6, 0.5)
    assert extent.requested_extent == pandas.Timedelta(hours=2.5)


@pytest.mark.parametrize("field", ["pre_rain_buffer_hours", "post_rain_buffer_hours", "peak_buffer_hours"])
def test_a_buffer_that_is_not_a_whole_number_of_steps_is_refused_naming_the_buffer(field):
    with pytest.raises(WindowError) as refusal:
        _extent([0, 1.0, 0], **{field: 0.5})

    assert refusal.value.field == field


def test_a_buffer_is_judged_on_the_exact_decimal_ratio_not_a_floating_point_remainder():
    # 0.3 / 0.1 is 2.9999999999999996 in floating point, and 0.3 h is exactly three 0.1 h steps
    extent = _extent(
        [0, 0, 0, 0, 1.0, 0],
        step=0.1,
        pre_rain_buffer_hours=0.3,
        post_rain_buffer_hours=0.3,
        peak_buffer_hours=0.1,
    )

    assert extent.start_step == 4 - 3


def test_a_series_with_no_positive_rain_has_no_extent():
    with pytest.raises(WindowError) as refusal:
        _extent([0.0, 0.0, 0.0])

    assert refusal.value.field == "scaled_rain"


@pytest.mark.parametrize("rain", [[], [[1.0, 2.0]], [1.0, float("nan")]])
def test_a_rain_input_that_is_not_a_finite_vector_is_refused(rain):
    with pytest.raises(WindowError):
        _extent(rain)


def test_required_extent_refuses_an_arm_anchored_on_an_ntr_peak():
    with pytest.raises(WindowError) as refusal:
        required_extent([1.0, 0, 0], forms.SAMPLED_COMPONENTS, "stochastic", _single(), step_hours=1.0)

    assert refusal.value.field == "arm"


def test_required_extent_accepts_the_zero_ntr_arm_of_the_peak_anchored_form():
    extent = required_extent(
        [0, 0, 1.0, 0, 0], forms.SAMPLED_COMPONENTS, ZERO_NTR_ARM, _single(significant_pulse_fraction=1.0), step_hours=1
    )

    # one pulse holds all the depth: s = p1 = 2, so the end is 2 + 3
    assert (extent.start_step, extent.end_step) == (0, 5)


def test_required_extent_refuses_a_missing_selection_the_legacy_route_and_a_foreign_decision():
    form, arm = forms.RAINFALL_CONSTANT_BOUNDARY, "absolute"
    foreign = DECISIONS.select(
        ACCEPTANCE_POLICY_DECISION,
        LEGACY_ATTAINMENT_ONLY,
        {"attempt_limit": 3, "rtol": 0.01, "atol": 0.01, "max_length_hours": 10.0},
    )

    for selection in (None, _legacy_selection(), foreign):
        with pytest.raises(WindowError) as refusal:
            required_extent([1.0], form, arm, selection, step_hours=1.0)
        assert refusal.value.field == "route"


def test_required_extent_refuses_an_arm_the_form_does_not_have():
    with pytest.raises(WindowError) as refusal:
        required_extent([1.0], forms.RAINFALL_CONSTANT_BOUNDARY, "stochastic", _single(), step_hours=1.0)

    assert refusal.value.field == "arm"


# --- `window` over a composed series ---------------------------------------------------------------------------------


def _hourly(rain, ntr=None, *, start="2020-01-01 00:00"):
    index = pandas.date_range(start, periods=len(rain), freq="1h", name="date_time")
    columns = {"rainfall": numpy.asarray(rain, dtype=float)}
    if ntr is not None:
        columns["separated_ntr"] = numpy.asarray(ntr, dtype=float)
    return pandas.DataFrame(columns, index=index)


def test_a_rain_only_arm_is_reindexed_onto_the_rain_extent_and_never_reads_the_ntr_peak():
    rain = [0, 0, 0, 0, 2.0, 2.0, 0, 0, 0, 0, 0, 0, 0, 0]
    ntr = [0.0] * 13 + [9.0]  # the NTR peak lies far beyond the rain; the zero-NTR arm must not anchor on it
    series = _hourly(rain, ntr)

    out = window(series, forms.SAMPLED_COMPONENTS, ZERO_NTR_ARM, _single(significant_pulse_fraction=0.5))

    # p0=4, p1=5; the pulses from 5 are {5}=2, {3,4}=2: both hold half, so the last start is 5: end = max(5, 5+3) = 8
    assert (out.extent.start_step, out.extent.end_step) == (2, 8)
    pandas.testing.assert_frame_equal(out.series, series.iloc[2:9], check_freq=False)


def test_a_peak_anchored_arm_holds_the_peak_buffer_either_side_of_the_ntr_peak_as_well():
    rain = [0, 0, 0, 0, 2.0, 2.0, 0, 0, 0, 0, 0, 0, 0, 0]
    ntr = [0.0] * 11 + [3.0, 0.0, 0.0]  # peak at step 11
    series = _hourly(rain, ntr)

    out = window(series, forms.SAMPLED_COMPONENTS, "stochastic", _single(peak_buffer_hours=2.0))

    # the rain extent is [2, 8]; the peak at 11 asks for [9, 13]: the union is [2, 13]
    assert (out.extent.start_step, out.extent.end_step) == (2, 13)
    assert len(out.series) == 12


def test_a_peak_anchored_arm_extends_before_the_series_when_the_peak_is_at_the_start():
    series = _hourly([0, 0, 1.0, 0, 0, 0, 0], [4.0, 0, 0, 0, 0, 0, 0])

    out = window(
        series,
        forms.SAMPLED_COMPONENTS,
        "stochastic",
        _single(pre_rain_buffer_hours=0.0, significant_pulse_fraction=1.0),
    )

    assert out.extent.start_step == -2  # the peak at step 0 less the 2 h peak buffer, ahead of the rain's own start (2)
    assert out.series.index[0] == series.index[0] - pandas.Timedelta(hours=2)


def test_the_steps_a_window_adds_carry_zero_rain_and_nothing_else():
    series = _hourly([0, 0, 1.0, 0, 0, 0], [0.0, 0.5, 2.0, 0.5, 0.0, 0.0])

    out = window(series, forms.SAMPLED_COMPONENTS, "stochastic", _single(pre_rain_buffer_hours=4.0))

    added = out.series.iloc[:2]  # the extent starts at step -2
    assert out.extent.start_step == -2
    assert (added["rainfall"] == 0.0).all()
    assert added["separated_ntr"].isna().all()
    assert out.series.loc[series.index, "rainfall"].tolist() == series["rainfall"].tolist()


def test_the_peak_is_the_largest_finite_ntr_value_even_when_the_column_carries_a_missing_value():
    series = _hourly([0, 0, 0, 1.0, 0, 0, 0, 0, 0, 0, 0, 0], [numpy.nan, 0.0, 0.0, 1.0, 5.0, 1.0, 0, 0, 0, 0, 0, 0])

    out = window(
        series, forms.SAMPLED_COMPONENTS, "stochastic", _single(peak_buffer_hours=2.0, pre_rain_buffer_hours=0.0)
    )

    # the peak is at step 4, so the extent holds [2, 6]; a missing value at step 0 is not the peak
    assert out.extent.start_step == 2


def test_a_series_off_a_uniform_step_is_refused():
    series = _hourly([0, 1.0, 0, 0], [0.0, 1.0, 0.0, 0.0])
    series = series.drop(series.index[2])

    with pytest.raises(WindowError) as refusal:
        window(series, forms.SAMPLED_COMPONENTS, ZERO_NTR_ARM, _single())

    assert refusal.value.field == "series"


def test_window_refuses_a_missing_selection_and_an_unknown_arm():
    series = _hourly([0, 1.0, 0, 0], [0.0, 1.0, 0.0, 0.0])
    with pytest.raises(WindowError) as missing:
        window(series, forms.SAMPLED_COMPONENTS, ZERO_NTR_ARM, None)
    with pytest.raises(WindowError) as arm:
        window(series, forms.SAMPLED_COMPONENTS, "nonsense", _single())

    assert (missing.value.field, arm.value.field) == ("route", "arm")


# --- the coastal-only form's configured window -----------------------------------------------------------------------


def test_the_coastal_only_form_takes_its_configured_length_and_needs_no_route():
    index = pandas.to_timedelta(numpy.arange(0, 13), unit="h").rename("time")
    series = pandas.DataFrame({"boundary": numpy.full(13, 3.2)}, index=index)

    out = window(series, forms.COASTAL_ONLY_CONSTANT, "absolute", None, event_length_hours=12.0, step_hours=1.0)

    assert (out.extent.start_step, out.extent.end_step) == (0, 12)
    assert out.extent.length_hours == 12.0
    pandas.testing.assert_frame_equal(out.series, series)


def test_the_configured_event_window_is_inclusive_of_both_ends_and_refuses_an_off_grid_length():
    assert configured_event_window(6.0, 0.5).end_step == 12
    with pytest.raises(WindowError) as off_grid:
        configured_event_window(6.25, 0.5)
    with pytest.raises(WindowError) as empty:
        configured_event_window(0.0, 1.0)

    assert (off_grid.value.field, empty.value.field) == ("event_length_hours", "event_length_hours")


def test_a_length_of_whole_hours_lies_on_the_grid_of_a_five_minute_step():
    assert configured_event_window(6.0, 5 / 60).end_step == 72


def test_the_coastal_only_form_without_its_entrys_length_and_step_is_refused():
    series = pandas.DataFrame({"boundary": [1.0, 1.0]}, index=pandas.to_timedelta([0, 1], unit="h"))

    with pytest.raises(WindowError):
        window(series, forms.COASTAL_ONLY_CONSTANT, "absolute", None)


# --- the legacy route --------------------------------------------------------------------------------------------------


def _legacy_frame(steps, surge, mm):
    index = pandas.date_range("2020-01-01 00:00", periods=steps, freq="1h", name="date_time")
    return pandas.DataFrame({"separated_ntr": surge, "rainfall": mm}, index=index)


LEGACY_CASES = {
    "surge_short": _legacy_frame(5, [0.0, 1.0, 3.0, 1.0, 0.0], [0.0] * 5),
    "rain_short": _legacy_frame(5, [0.0] * 5, [0.0, 1.0, 5.0, 1.0, 0.0]),
    "buffered": _legacy_frame(9, [0.0, 0.0, 0.0, 1.0, 3.0, 1.0, 0.0, 0.0, 0.0], [0.0] * 4 + [2.0, 6.0, 2.0, 0.0, 0.0]),
}


@pytest.mark.parametrize("case", sorted(LEGACY_CASES))
def test_the_legacy_route_reproduces_the_legacy_buffer_on_each_registered_case(case):
    frame = LEGACY_CASES[case]
    expected = legacy_event_buffer(
        frame.rename(columns={"rainfall": "mm_per_hr", "separated_ntr": "surge_ft"}),
        None,
        "surge_ft",
        timeseries_buffer_around_peaks_h=3,
        timeseries_buffer_before_first_rain_h=2,
        buffer_window_raindepth_fraction_to_trigger_tserties_extension=0.1,
    ).rename(columns={"mm_per_hr": "rainfall", "surge_ft": "separated_ntr"})

    out = window(frame, forms.LEGACY_COMPONENTS, "legacy", _legacy_selection())

    pandas.testing.assert_frame_equal(out.series, expected, check_like=True)
    assert out.extent.start_step == round((expected.index[0] - frame.index[0]) / pandas.Timedelta(hours=1))
    assert out.extent.end_step == round((expected.index[-1] - frame.index[0]) / pandas.Timedelta(hours=1))


def test_the_legacy_route_is_refused_for_a_conventional_arm_of_a_peak_anchored_form():
    frame = LEGACY_CASES["buffered"]

    for arm in ("conventional_rainfall_target", "conventional_combined_target"):
        with pytest.raises(WindowError) as refusal:
            window(frame, forms.SAMPLED_COMPONENTS, arm, _legacy_selection())
        assert refusal.value.field == "route"


def test_the_legacy_route_refuses_a_series_without_a_datetime_index():
    frame = LEGACY_CASES["buffered"].reset_index(drop=True)
    frame.index = pandas.to_timedelta(frame.index, unit="h")

    with pytest.raises(WindowError) as refusal:
        window(frame, forms.LEGACY_COMPONENTS, "legacy", _legacy_selection())

    assert refusal.value.field == "series"


# --- the buffer-grid preflight contribution -----------------------------------------------------------------------------


def _window_only_contributions() -> ContributionRegistry:
    registry = ContributionRegistry()
    for plan, check in CONTRIBUTIONS.contributions():
        if plan == WINDOW_PLAN:
            registry.register(plan, check)
    return registry


def _entry(identifier, *, family="rainfall_target", step=1):
    if family == "coastal_only":
        return {
            "design_event_id": identifier,
            "target_family": "coastal_only",
            "coastal_method": "constant_boundary",
            "arm": "absolute",
            "elevation_meaning": "absolute",
            "value": 3.2,
            "value_units": "ft",
            "static_datum": "NAVD88",
            "value_source": "fixture",
            "step_hours": step,
            "event_length_hours": 12,
        }
    return {
        "design_event_id": identifier,
        "target_family": family,
        "coastal_method": "component_sum",
        "arm": "conventional_rainfall_target",
        "month": 9,
        "duration_hours": 6,
        "step_hours": step,
        "placements": [{"pattern": "burst", "weight": 1, "offset_hours": 0}],
    }


def _catalog(tmp_path, entries):
    (tmp_path / "burst.csv").write_text("hours,value\n0,0\n2,0\n3,1\n6,1\n")
    document = {
        "entries": entries,
        "patterns": [
            {
                "name": "burst",
                "source_kind": "supplied",
                "path": "burst.csv",
                "form": "cumulative",
                "axis": "hours",
                "source": "fixture",
                "licence": "public domain",
            }
        ],
    }
    path = tmp_path / "catalog.json"
    path.write_text(json.dumps(document))
    return read_design_storm_catalog(path)


def _run_preflight(catalog, configuration):
    inputs = PreflightInputs(form=forms.SAMPLED_COMPONENTS, arm=ZERO_NTR_ARM, design_storm_catalog=catalog)
    preflight(configuration, inputs, PreflightMode.STOCHASTIC, contributions=_window_only_contributions())


def _configuration(route, parameters):
    return Configuration(decisions=(DecisionConfiguration(WINDOW_DECISION, route, parameters),))


def _legacy_configuration():
    entry = SimpleNamespace(decision=WINDOW_DECISION, route=LEGACY_PER_TYPE, parameters=LEGACY)
    return SimpleNamespace(decisions=(entry,))


def test_the_window_plan_registers_one_preflight_contribution():
    assert [plan for plan, _ in CONTRIBUTIONS.contributions()].count(WINDOW_PLAN) == 1


def test_a_buffer_that_is_off_the_grid_of_a_catalog_entry_with_rainfall_is_refused_naming_buffer_and_step(tmp_path):
    catalog = _catalog(tmp_path, [_entry("storm", step=1)])

    with pytest.raises(PreflightError) as refusal:
        _run_preflight(catalog, _configuration(CONFIGURED_SINGLE_RULE, {**SINGLE, "pre_rain_buffer_hours": 1.5}))

    [only] = refusal.value.refusals
    assert (only.plan, only.decision, only.field, only.value) == (WINDOW_PLAN, "window", "pre_rain_buffer_hours", 1.5)
    assert "storm" in only.reason and "1.5" in only.reason


def test_every_off_grid_buffer_of_every_rainfall_entry_is_listed_and_a_coastal_only_entry_is_not_judged(tmp_path):
    catalog = _catalog(
        tmp_path,
        [_entry("coarse", step=1), _entry("fine", step=0.5), _entry("coast", family="coastal_only", step=5)],
    )
    parameters = {**SINGLE, "pre_rain_buffer_hours": 0.5, "post_rain_buffer_hours": 0.25, "peak_buffer_hours": 1.0}

    with pytest.raises(PreflightError) as refusal:
        _run_preflight(catalog, _configuration(CONFIGURED_SINGLE_RULE, parameters))

    listed = sorted((r.field, r.reason.split("'")[1]) for r in refusal.value.refusals)
    assert listed == [
        ("post_rain_buffer_hours", "coarse"),
        ("post_rain_buffer_hours", "fine"),
        ("pre_rain_buffer_hours", "coarse"),
    ]


def test_a_buffer_on_the_grid_of_every_entry_with_rainfall_passes(tmp_path):
    catalog = _catalog(tmp_path, [_entry("a", step=1), _entry("b", step=0.5)])

    _run_preflight(catalog, _configuration(CONFIGURED_SINGLE_RULE, SINGLE))


def test_a_coastal_only_catalog_needs_no_buffer_on_its_grid(tmp_path):
    catalog = _catalog(tmp_path, [_entry("coast", family="coastal_only", step=5)])

    _run_preflight(catalog, _configuration(CONFIGURED_SINGLE_RULE, {**SINGLE, "pre_rain_buffer_hours": 1.0}))


def test_a_parameter_outside_its_support_is_refused_by_the_contribution_naming_the_field(tmp_path):
    catalog = _catalog(tmp_path, [_entry("storm")])

    with pytest.raises(PreflightError) as refusal:
        _run_preflight(catalog, _configuration(CONFIGURED_SINGLE_RULE, {**SINGLE, "significant_pulse_fraction": 2.0}))

    [only] = refusal.value.refusals
    assert only.field == "significant_pulse_fraction"


def test_the_legacy_route_is_refused_when_the_catalog_holds_a_conventional_entry(tmp_path):
    catalog = _catalog(tmp_path, [_entry("storm"), _entry("coast", family="coastal_only")])

    with pytest.raises(PreflightError) as refusal:
        _run_preflight(catalog, _legacy_configuration())

    [only] = refusal.value.refusals
    assert (only.field, only.value) == ("route", LEGACY_PER_TYPE)
    assert "storm" in only.reason and "coast" not in only.reason


def test_the_legacy_route_passes_a_catalog_of_coastal_only_entries_alone(tmp_path):
    catalog = _catalog(tmp_path, [_entry("coast", family="coastal_only")])

    _run_preflight(catalog, _legacy_configuration())


def test_the_contribution_judges_nothing_without_a_catalog_a_configuration_or_a_window_selection(tmp_path):
    catalog = _catalog(tmp_path, [_entry("storm")])
    off_grid = _configuration(CONFIGURED_SINGLE_RULE, {**SINGLE, "pre_rain_buffer_hours": 1.5})

    _run_preflight(None, off_grid)
    _run_preflight(catalog, None)
    _run_preflight(catalog, Configuration(decisions=()))


def test_the_contribution_leaves_an_unresolvable_selection_to_the_selection_check(tmp_path):
    catalog = _catalog(tmp_path, [_entry("storm")])
    missing = {name: value for name, value in SINGLE.items() if name != "post_rain_buffer_hours"}

    _run_preflight(catalog, _configuration(CONFIGURED_SINGLE_RULE, missing))
