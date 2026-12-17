"""The acceptance gate: integrity first, the reason order, the two policies, the NTR peak waiver and the private attribution."""

from __future__ import annotations

import numpy
import pandas
import pytest

from multidriver_swg.timeseries_synthesis import forms, gate
from multidriver_swg.timeseries_synthesis.acceptance import (
    CURRENT_THREE_CHECKS,
    LEGACY_ATTAINMENT_ONLY,
    AcceptancePolicy,
    current_three_checks,
    legacy_attainment_only,
)
from multidriver_swg.timeseries_synthesis.ntr import NTR_TARGET_NOT_ATTAINED_UNSCALED

CORE = {"attempt_limit": 5, "rtol": 0.01, "atol": 0.0, "max_length_hours": 48.0}
STOCHASTIC = "stochastic"
STEPS = 25


def _current(**overrides):
    parameters = {**CORE, "outside_event_type": False, "lag_out_of_bound": False, "lag_bound_hours": 6.0, **overrides}
    return current_three_checks(parameters)


def _legacy():
    return legacy_attainment_only(CORE)


def _series(steps: int = STEPS, rain: float = 1.0, surge_peak: float = 0.5) -> pandas.DataFrame:
    """A well-formed series of the `sampled_components` form: hourly, rain of `rain`, a surge peaking at `surge_peak`."""
    index = pandas.date_range("2020-01-01", periods=steps, freq="h")
    surge = numpy.zeros(steps)
    surge[steps // 2] = surge_peak
    tide = numpy.linspace(0.0, 1.0, steps)
    msl = numpy.full(steps, 0.25)
    return pandas.DataFrame(
        {
            "rainfall": numpy.full(steps, rain),
            "predicted_tide": tide,
            "separated_ntr": surge,
            "mean_sea_level_term": msl,
            "storm_tide": tide + surge + msl,
        },
        index=index,
    )


def _negative_rain() -> pandas.DataFrame:
    series = _series()
    series.loc[series.index[3], "rainfall"] = -0.1
    return series


def _depth(target: float) -> gate.StatisticTarget:
    return gate.StatisticTarget("rain_depth", gate.RAIN, target, lambda frame: float(frame["rainfall"].sum()))


def _rain_peak(target: float) -> gate.StatisticTarget:
    return gate.StatisticTarget("rain_peak", gate.RAIN, target, lambda frame: float(frame["rainfall"].max()))


def _ntr_peak(target: float) -> gate.StatisticTarget:
    return gate.StatisticTarget("ntr_peak", gate.NTR, target, lambda frame: float(frame["separated_ntr"].max()))


def _joint(target: float) -> gate.StatisticTarget:
    return gate.StatisticTarget("joint", None, target, lambda frame: float(frame["storm_tide"].max()))


def _input(*statistics, **kwargs) -> gate.GateInput:
    return gate.GateInput("input-1", statistics=statistics, **kwargs)


def _check(series, gate_input, policy=None, *, form=forms.SAMPLED_COMPONENTS, arm=STOCHASTIC, evidence=None):
    evidence = {} if evidence is None else evidence
    return gate.check(series, gate_input, forms.form(form), arm, _current() if policy is None else policy, evidence)


UNTOUCHED = {"rain_depth": False, "rain_peak": False, "ntr_peak": False, "joint": False, "rainfall": False}


def test_a_series_that_attains_every_statistic_passes_with_no_waiver():
    assert _check(_series(), _input(_depth(25.0), _ntr_peak(0.5))) == gate.Pass()


def test_a_statistic_beyond_tolerance_gives_attainment_missed_and_one_within_it_passes():
    inside = _check(_series(), _input(_depth(25.0 * 1.009)))
    outside = _check(_series(), _input(_depth(25.0 * 1.02)))

    assert inside == gate.Pass()
    assert isinstance(outside, gate.GateFailure) and outside.reason == gate.ATTAINMENT_MISSED


def test_a_statistic_whose_recomputation_is_not_finite_is_a_miss_not_a_pass():
    statistic = gate.StatisticTarget("rain_depth", gate.RAIN, 25.0, lambda frame: float("nan"))

    result = _check(_series(), _input(statistic))

    assert isinstance(result, gate.GateFailure) and result.reason == gate.ATTAINMENT_MISSED


def test_two_failing_checks_report_the_higher_ranked_reason_of_the_table_order():
    long_series = _series(steps=60)

    feasible_and_missed = _check(_negative_rain(), _input(_ntr_peak(9.0)))
    missed_and_long = _check(long_series, _input(_ntr_peak(9.0)))
    long_and_outside = _check(
        long_series,
        _input(_ntr_peak(0.5), outside_event_type=lambda values: True),
        _current(outside_event_type=True),
    )

    assert feasible_and_missed.reason == gate.PHYSICALLY_INFEASIBLE
    assert missed_and_long.reason == gate.ATTAINMENT_MISSED
    assert long_and_outside.reason == gate.DURATION_LIMIT_EXCEEDED


def test_a_series_exactly_at_the_maximum_length_passes_and_one_step_beyond_it_fails():
    ntr = _input(_ntr_peak(0.5))

    assert _check(_series(steps=49), ntr) == gate.Pass()
    assert _check(_series(steps=50), ntr).reason == gate.DURATION_LIMIT_EXCEEDED


def test_a_negative_rainfall_rate_is_physically_infeasible_and_a_depth_far_above_any_observed_one_is_admissible():
    deep = _series(rain=1.5)

    assert _check(_negative_rain(), _input(_ntr_peak(0.5))).reason == gate.PHYSICALLY_INFEASIBLE
    assert _check(deep, _input(_depth(25.0 * 1.5), _ntr_peak(0.5))) == gate.Pass()


def test_a_storm_tide_that_departs_from_its_sum_rule_is_physically_infeasible_and_unattributed():
    series = _series()
    series.loc[series.index[4], "storm_tide"] += 0.01

    result = _check(series, _input(_ntr_peak(0.5)), evidence=UNTOUCHED)

    assert result.reason == gate.PHYSICALLY_INFEASIBLE and result.attribution == gate.UNATTRIBUTED


def test_both_optional_checks_failing_gives_outside_event_type_and_each_alone_gives_its_own_reason():
    both = _input(_ntr_peak(0.5), outside_event_type=lambda values: True, carried_delay_hours=9.0)
    lag_only = _input(_ntr_peak(0.5), outside_event_type=lambda values: False, carried_delay_hours=-9.0)
    at_bound = _input(_ntr_peak(0.5), outside_event_type=lambda values: False, carried_delay_hours=6.0)
    policy = _current(outside_event_type=True, lag_out_of_bound=True)

    assert _check(_series(), both, policy).reason == gate.OUTSIDE_EVENT_TYPE
    assert _check(_series(), lag_only, policy).reason == gate.LAG_OUT_OF_BOUND
    assert _check(_series(), at_bound, policy) == gate.Pass()


def test_an_optional_check_the_policy_leaves_off_is_never_run_and_the_event_type_criterion_sees_recomputed_values():
    seen = {}

    def criterion(values):
        seen.update(values)
        return False

    off = _check(_series(), _input(_ntr_peak(0.5), outside_event_type=lambda v: True, carried_delay_hours=99.0))
    on = _check(
        _series(), _input(_depth(25.0), _ntr_peak(0.5), outside_event_type=criterion), _current(outside_event_type=True)
    )

    assert off == gate.Pass() and on == gate.Pass()
    assert seen == {"rain_depth": 25.0, "ntr_peak": 0.5}


def test_the_optional_checks_do_not_apply_to_an_arm_the_form_declares_without_ntr_target_or_lag():
    policy = _current(outside_event_type=True, lag_out_of_bound=True)
    gate_input = _input(_depth(25.0), outside_event_type=lambda v: True, carried_delay_hours=99.0)

    assert _check(_series(), gate_input, policy, arm="conventional_rainfall_target") == gate.Pass()


def test_an_enabled_optional_check_with_nothing_to_read_is_refused_rather_than_passed():
    with pytest.raises(gate.GateError):
        _check(_series(), _input(_ntr_peak(0.5)), _current(outside_event_type=True))
    with pytest.raises(gate.GateError):
        _check(_series(), _input(_ntr_peak(0.5)), _current(lag_out_of_bound=True))


def test_a_negative_rate_series_passes_legacy_attainment_only_and_fails_current_three_checks():
    ntr = _input(_ntr_peak(0.5))

    assert _check(_negative_rain(), ntr, _legacy()) == gate.Pass()
    assert _check(_negative_rain(), ntr, _current()).reason == gate.PHYSICALLY_INFEASIBLE


def test_legacy_attainment_only_still_fails_attainment_and_runs_no_length_check():
    long_series = _series(steps=100)

    assert _check(long_series, _input(_ntr_peak(0.5)), _legacy()) == gate.Pass()
    assert _check(long_series, _input(_ntr_peak(9.0)), _legacy()).reason == gate.ATTAINMENT_MISSED


@pytest.mark.parametrize("policy", [_current(), _legacy()], ids=[CURRENT_THREE_CHECKS, LEGACY_ATTAINMENT_ONLY])
def test_a_non_finite_value_fails_integrity_under_both_policies_ahead_of_every_other_check(policy):
    series = _series(steps=60)
    series.loc[series.index[2], "separated_ntr"] = numpy.nan

    result = _check(series, _input(_ntr_peak(9.0)), policy)

    assert result.reason == gate.SERIES_INTEGRITY_FAILED and result.attribution == gate.UNATTRIBUTED


def test_a_missing_step_a_wrong_step_a_wrong_window_and_a_missing_variable_each_fail_integrity():
    ntr = _input(_ntr_peak(0.5), step_hours=1.0, window_hours=24.0)
    missing_step = _series().drop(index=_series().index[10])
    two_hour = _series()
    two_hour.index = pandas.date_range("2020-01-01", periods=STEPS, freq="2h")
    short = _series(steps=20)
    no_tide = _series().drop(columns="predicted_tide")

    assert _check(_series(), ntr) == gate.Pass()
    for broken in (missing_step, two_hour, short, no_tide):
        assert _check(broken, ntr).reason == gate.SERIES_INTEGRITY_FAILED


def test_a_single_step_series_fails_integrity_instead_of_raising():
    assert _check(_series(steps=1), _input()).reason == gate.SERIES_INTEGRITY_FAILED


def test_the_waived_ntr_peak_is_recorded_and_neither_fails_nor_counts_as_attained():
    waiver = gate.NtrPeakWaiver("ntr_peak", 0.4)
    record = gate.WaiverRecord(NTR_TARGET_NOT_ATTAINED_UNSCALED, "ntr_peak", 2.0, 0.4, 0.5)

    passed = _check(_series(), _input(_depth(25.0), _ntr_peak(2.0), ntr_waiver=waiver))
    missed = _check(_series(), _input(_depth(30.0), _ntr_peak(2.0), ntr_waiver=waiver))
    only_waived = _check(_series(), _input(_ntr_peak(2.0), ntr_waiver=waiver))

    assert passed == gate.Pass((record,))
    assert missed.reason == gate.ATTAINMENT_MISSED and missed.waivers == (record,)
    assert only_waived == gate.Pass((record,))


def test_a_waiver_naming_a_statistic_the_input_does_not_carry_is_refused():
    with pytest.raises(gate.GateError):
        _check(_series(), _input(_depth(25.0), ntr_waiver=gate.NtrPeakWaiver("ntr_peak", 0.4)))


def test_a_dual_miss_of_rain_depth_and_ntr_peak_is_unattributed_though_the_rain_predicate_runs_first():
    result = _check(_series(), _input(_depth(40.0), _ntr_peak(2.0)), evidence=UNTOUCHED)

    assert result.reason == gate.ATTAINMENT_MISSED and result.attribution == gate.UNATTRIBUTED


def test_two_rain_only_attainment_misses_are_attributed_to_rain_and_an_ntr_only_miss_to_ntr():
    rain = _check(_series(), _input(_depth(40.0), _rain_peak(5.0), _ntr_peak(0.5)), evidence=UNTOUCHED)
    ntr = _check(_series(), _input(_depth(25.0), _ntr_peak(2.0)), evidence=UNTOUCHED)

    assert rain.reason == gate.ATTAINMENT_MISSED and rain.attribution == gate.RAIN
    assert ntr.reason == gate.ATTAINMENT_MISSED and ntr.attribution == gate.NTR


def test_a_rank_three_rain_miss_with_a_rank_four_length_failure_is_rain_because_the_lower_rank_is_not_read():
    result = _check(_series(steps=60), _input(_depth(40.0)), evidence=UNTOUCHED)

    assert result.reason == gate.ATTAINMENT_MISSED and result.attribution == gate.RAIN


def test_a_one_driver_miss_whose_read_value_a_lag_shift_changed_is_unattributed():
    shifted = {**UNTOUCHED, "rain_depth": True}

    assert _check(_series(), _input(_depth(40.0)), evidence=shifted).attribution == gate.UNATTRIBUTED


def test_a_value_the_evidence_does_not_name_counts_as_changed():
    assert _check(_series(), _input(_depth(40.0)), evidence={}).attribution == gate.UNATTRIBUTED


def test_a_miss_in_a_joint_statistic_is_never_attributed():
    result = _check(_series(), _input(_joint(9.0)), evidence=UNTOUCHED)

    assert result.reason == gate.ATTAINMENT_MISSED and result.attribution == gate.UNATTRIBUTED


def test_a_negative_rate_alone_is_rain_and_with_a_broken_sum_rule_is_unattributed():
    both = _negative_rain()
    both.loc[both.index[5], "storm_tide"] += 1.0
    ntr = _input(_ntr_peak(0.5))

    assert _check(_negative_rain(), ntr, evidence=UNTOUCHED).attribution == gate.RAIN
    assert _check(both, ntr, evidence=UNTOUCHED).attribution == gate.UNATTRIBUTED
    assert _check(_negative_rain(), ntr, evidence={"rainfall": True}).attribution == gate.UNATTRIBUTED


@pytest.mark.parametrize("reason", ["length", "outside_event_type", "lag_out_of_bound"])
def test_the_length_and_optional_reasons_are_always_unattributed(reason):
    series = _series(steps=60) if reason == "length" else _series()
    gate_input = _input(
        _ntr_peak(0.5),
        outside_event_type=lambda values: reason == "outside_event_type",
        carried_delay_hours=9.0 if reason == "lag_out_of_bound" else 0.0,
    )
    policy = _current(outside_event_type=True, lag_out_of_bound=True)

    result = _check(series, gate_input, policy, evidence=UNTOUCHED)

    assert isinstance(result, gate.GateFailure) and result.attribution == gate.UNATTRIBUTED


def test_the_private_attribution_stays_out_of_the_failure_representation():
    result = _check(_series(), _input(_depth(40.0)), evidence=UNTOUCHED)

    assert result.attribution == gate.RAIN
    assert "attribution" not in repr(result) and "'rain'" not in repr(result)


def _variant(name: str, gate_checks: tuple[str, ...]) -> forms.FormRow:
    base = forms.form(forms.SAMPLED_COMPONENTS)
    return forms.FormRow(
        name=name,
        window_kind=base.window_kind,
        gate_checks=gate_checks,
        published_variables=base.published_variables,
        not_applicable=base.not_applicable,
        reached_inputs=base.reached_inputs,
        observed_parent=base.observed_parent,
        ntr_basis=base.ntr_basis,
    )


def test_the_checks_run_are_the_ones_the_forms_acceptance_gate_slice_lists_not_a_list_held_by_the_gate(monkeypatch):
    monkeypatch.setattr(forms, "FORMS", forms.FORMS.with_row(_variant("lean_form", ("integrity", "attainment"))))

    lean_result = _check(_negative_rain(), _input(_ntr_peak(0.5)), form="lean_form")
    full_result = _check(_negative_rain(), _input(_ntr_peak(0.5)))

    assert lean_result == gate.Pass()
    assert full_result.reason == gate.PHYSICALLY_INFEASIBLE


def test_a_form_listing_a_check_the_gate_does_not_know_is_refused_by_name(monkeypatch):
    monkeypatch.setattr(forms, "FORMS", forms.FORMS.with_row(_variant("odd_form", ("integrity", "telepathy"))))

    with pytest.raises(gate.GateError, match="telepathy"):
        _check(_series(), _input(), form="odd_form")


def test_an_arm_the_form_does_not_have_and_a_policy_route_the_gate_does_not_read_are_refused():
    with pytest.raises(gate.GateError):
        _check(_series(), _input(), arm="nonsense")
    with pytest.raises(gate.GateError):
        _check(_series(), _input(), policy=AcceptancePolicy("made_up", 1, 0.0, 0.0, 1.0))


def _boundary_series(boundary=(3.0, 3.0, 3.0, 3.0), rain=(1.0, 2.0, 0.0, 1.0)) -> pandas.DataFrame:
    index = pandas.date_range("2020-01-01", periods=4, freq="h")
    return pandas.DataFrame({"rainfall": rain, "boundary": boundary}, index=index)


def test_a_constant_boundary_form_fails_when_the_boundary_moves_and_passes_when_it_is_constant():
    gate_input = _input(_depth(4.0))

    constant = _check(_boundary_series(), gate_input, form=forms.RAINFALL_CONSTANT_BOUNDARY, arm="absolute")
    moving = _check(
        _boundary_series(boundary=(3.0, 3.0, 3.0, 3.0000001)),
        gate_input,
        form=forms.RAINFALL_CONSTANT_BOUNDARY,
        arm="absolute",
    )

    assert constant == gate.Pass()
    assert moving.reason == gate.PHYSICALLY_INFEASIBLE


def test_a_scenario_relative_boundary_must_equal_its_base_plus_the_mean_sea_level_term():
    frame = _boundary_series(boundary=(3.0,) * 4)
    frame["base"] = 2.0
    frame["mean_sea_level_term"] = 1.0
    wrong = frame.assign(mean_sea_level_term=1.5)

    ok = _check(frame, _input(_depth(4.0)), form=forms.RAINFALL_CONSTANT_BOUNDARY, arm="scenario_relative")
    bad = _check(wrong, _input(_depth(4.0)), form=forms.RAINFALL_CONSTANT_BOUNDARY, arm="scenario_relative")

    assert ok == gate.Pass()
    assert bad.reason == gate.PHYSICALLY_INFEASIBLE


def test_the_coastal_only_form_checks_constancy_and_length_with_no_rainfall_variable():
    index = pandas.date_range("2020-01-01", periods=4, freq="h")
    constant = pandas.DataFrame({"boundary": [2.0] * 4}, index=index)
    moving = pandas.DataFrame({"boundary": [2.0, 2.0, 2.5, 2.0]}, index=index)
    long_series = pandas.DataFrame(
        {"boundary": [2.0] * 60}, index=pandas.date_range("2020-01-01", periods=60, freq="h")
    )

    def check(series):
        return _check(series, _input(), form=forms.COASTAL_ONLY_CONSTANT, arm="absolute")

    assert check(constant) == gate.Pass()
    assert check(moving).reason == gate.PHYSICALLY_INFEASIBLE
    assert check(long_series).reason == gate.DURATION_LIMIT_EXCEEDED


def test_the_legacy_form_runs_attainment_only_even_under_the_current_policy():
    index = pandas.date_range("2020-01-01", periods=60, freq="h")
    series = pandas.DataFrame({"rainfall": -1.0, "raw_ntr": 0.5, "tide": 0.0, "storm_tide": 99.0}, index=index)
    met = gate.StatisticTarget("ntr_peak", gate.NTR, 0.5, lambda f: float(f["raw_ntr"].max()))
    missed = gate.StatisticTarget("ntr_peak", gate.NTR, 5.0, lambda f: float(f["raw_ntr"].max()))

    assert _check(series, _input(met), form=forms.LEGACY_COMPONENTS, arm="legacy") == gate.Pass()
    assert _check(series, _input(missed), form=forms.LEGACY_COMPONENTS, arm="legacy").reason == gate.ATTAINMENT_MISSED


def test_a_statistic_target_refuses_a_blank_name_and_an_unknown_driver():
    with pytest.raises(gate.GateError):
        gate.StatisticTarget("", gate.RAIN, 1.0, lambda f: 1.0)
    with pytest.raises(gate.GateError):
        gate.StatisticTarget("x", "wind", 1.0, lambda f: 1.0)
