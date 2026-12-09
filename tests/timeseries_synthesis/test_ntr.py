"""Tests of the NTR decision: its two routes, the handling of a nonpositive target, the skip of a nonpositive donor, and the basis check.

Each rescaling test states the series it starts from and the series it expects, so a route that scaled by the wrong
amount, moved the wrong step or aliased the donor fails on the values.
"""

from __future__ import annotations

import warnings

import numpy as np
import pandas as pd
import pytest

from multidriver_swg import pairs
from multidriver_swg.run_configuration.main_configuration import (
    TimeseriesSynthesisConfiguration as Configuration,
)
from multidriver_swg.run_configuration.main_configuration import (
    TimeseriesSynthesisDecisionConfiguration as DecisionConfiguration,
)
from multidriver_swg.run_configuration.routes import RouteKnownIssueWarning
from multidriver_swg.timeseries_synthesis import ntr
from multidriver_swg.timeseries_synthesis.admission import (
    UNSUPPORTED_ROLES,
    Admitted,
    NtrArtifact,
    PreflightError,
    PreflightInputs,
    PreflightMode,
    Refusal,
    SynthesisInput,
    admit,
    preflight,
)
from multidriver_swg.timeseries_synthesis.decisions import (
    DECISIONS,
    DecisionRegistry,
    RouteSelectionError,
)
from multidriver_swg.timeseries_synthesis.ntr import (
    NTR_TARGET_NOT_ATTAINED_UNSCALED,
    NtrDonorInapplicable,
    NtrError,
    NtrRescaling,
    additive_offset,
    donor_applicable,
    peak_ratio,
    rescale,
)

PAIR = "timeseries-synthesis.additive_offset"
UNSCALED = {"nonpositive_target_handling": "apply_unscaled"}
REFUSE = {"nonpositive_target_handling": "refuse"}


def test_peak_ratio_multiplies_every_step_by_target_over_donor_peak():
    donor = np.array([0.1, 0.5, 0.2])

    result = peak_ratio(donor, 1.2, "apply_unscaled")

    assert isinstance(result, NtrRescaling)
    np.testing.assert_allclose(result.series, donor * 2.4)
    assert result.donor_peak == 0.5
    assert result.target_peak == 1.2
    assert result.final_peak == pytest.approx(1.2)
    assert result.marker is None


def test_peak_ratio_keeps_a_donor_with_values_below_zero_in_proportion():
    result = peak_ratio(np.array([-0.2, 0.4, 0.1]), 0.8, "refuse")

    np.testing.assert_allclose(result.series, [-0.4, 0.8, 0.2])


@pytest.mark.parametrize("setting", ["refuse", "apply_unscaled"])
@pytest.mark.parametrize("donor", [[-0.04], [-0.5, -0.04, -0.3], [0.0, -1.0]])
def test_a_donor_peaking_at_or_below_zero_is_inapplicable_under_either_setting(donor, setting):
    result = peak_ratio(np.array(donor), 1.2, setting)

    assert result == NtrDonorInapplicable(max(donor))
    assert donor_applicable("peak_ratio", np.array(donor)) is False


def test_a_donor_peaking_at_or_below_zero_is_skipped_before_the_target_is_read():
    assert peak_ratio(np.array([-0.04, -0.1]), -0.4, "refuse") == NtrDonorInapplicable(-0.04)
    assert peak_ratio(np.array([-0.04, -0.1]), -0.4, "apply_unscaled") == NtrDonorInapplicable(-0.04)


@pytest.mark.parametrize("donor", [[-0.5, 0.5], [-1.0, 2.0], [0.2, 0.9, 0.1]])
@pytest.mark.parametrize("target", [-0.4, 0.0])
def test_apply_unscaled_returns_the_donor_sample_for_sample(donor, target):
    donor = np.array(donor)

    result = peak_ratio(donor, target, "apply_unscaled")

    assert isinstance(result, NtrRescaling)
    np.testing.assert_array_equal(result.series, donor)
    assert result.marker == NTR_TARGET_NOT_ATTAINED_UNSCALED
    assert (result.target_peak, result.donor_peak, result.final_peak) == (target, donor.max(), donor.max())


@pytest.mark.parametrize("donor", [[-0.5, 0.5], [-1.0, 2.0], [0.2, 0.9, 0.1]])
def test_a_series_scaled_by_one_point_one_is_not_the_unscaled_output(donor):
    donor = np.array(donor)
    result = peak_ratio(donor, -0.4, "apply_unscaled")

    assert not np.array_equal(donor * 1.1, result.series)


def test_apply_unscaled_hands_back_a_copy_the_caller_can_change():
    donor = np.array([-0.5, 0.5])

    result = peak_ratio(donor, -0.4, "apply_unscaled")
    result.series[0] = 9.0

    np.testing.assert_array_equal(donor, [-0.5, 0.5])


def test_refuse_raises_for_a_target_at_or_below_zero_naming_the_target_field():
    for target in (-0.4, 0.0):
        with pytest.raises(NtrError) as raised:
            peak_ratio(np.array([-0.5, 0.5]), target, "refuse")
        assert raised.value.field == "ntr_peak_target"
        assert raised.value.decision == "ntr"


def test_refuse_is_refused_at_admission_before_any_donor_is_ranked():
    selections = {"ntr": DECISIONS.select("ntr", "peak_ratio", REFUSE)}

    result = admit(SynthesisInput("vector-1", ntr_peak_target=-0.4), "sampled_components", selections)

    assert isinstance(result, Refusal)
    assert (result.reason, result.decision, result.field) == (UNSUPPORTED_ROLES, "ntr", "ntr_peak_target")


def test_apply_unscaled_and_a_positive_target_are_admitted():
    unscaled = {"ntr": DECISIONS.select("ntr", "peak_ratio", UNSCALED)}
    refuse = {"ntr": DECISIONS.select("ntr", "peak_ratio", REFUSE)}

    assert admit(SynthesisInput("v", ntr_peak_target=-0.4), "sampled_components", unscaled) == Admitted(
        "sampled_components"
    )
    assert admit(SynthesisInput("v", ntr_peak_target=1.2), "sampled_components", refuse) == Admitted(
        "sampled_components"
    )


@pytest.mark.parametrize("target", [-0.4, 0.0, 1.2, 2.5])
def test_additive_offset_attains_the_target_by_one_shift_of_every_step(target):
    donor = np.array([0.1, 0.5, 0.2, -0.3])

    result = additive_offset(donor, target)

    np.testing.assert_allclose(result.series, donor + (target - 0.5))
    assert result.final_peak == pytest.approx(target)
    assert result.marker is None


def test_additive_offset_applies_to_a_donor_peaking_at_or_below_zero():
    result = additive_offset(np.array([-0.5, -0.04]), 1.2)

    assert isinstance(result, NtrRescaling)
    np.testing.assert_allclose(result.series, [0.74, 1.2])
    assert donor_applicable("additive_offset", np.array([-0.5, -0.04])) is True


def test_separated_donor_peak_of_one_meets_a_separated_target_of_one_point_seven_by_an_offset_of_point_seven():
    result = additive_offset(np.array([0.2, 1.0, 0.4]), 1.7)

    np.testing.assert_allclose(result.series, [0.9, 1.7, 1.1])


def test_raw_donor_peak_of_one_point_three_meets_a_raw_target_of_two_by_the_same_offset():
    result = additive_offset(np.array([0.3, 1.3]), 2.0)

    np.testing.assert_allclose(result.series, [1.0, 2.0])


def test_a_pandas_donor_keeps_its_index_through_both_routes():
    index = pd.date_range("2000-01-01", periods=3, freq="h")
    donor = pd.Series([0.1, 0.5, 0.2], index=index)

    shifted = additive_offset(donor, 1.2).series
    scaled = peak_ratio(donor, 1.2, "refuse").series
    unscaled = peak_ratio(donor, -0.4, "apply_unscaled").series

    for series in (shifted, scaled, unscaled):
        assert isinstance(series, pd.Series)
        assert series.index.equals(index)
    pd.testing.assert_series_equal(unscaled, donor)


def test_a_plain_list_donor_is_rescaled_as_an_array():
    result = rescale("peak_ratio", [0.1, 0.5], 1.0, UNSCALED)

    np.testing.assert_allclose(result.series, [0.2, 1.0])


@pytest.mark.parametrize(
    ("route", "parameters", "field"),
    [
        ("peak_ratio", {}, "nonpositive_target_handling"),
        ("peak_ratio", {"nonpositive_target_handling": "apply_unscaled", "extra": 1}, "extra"),
        ("additive_offset", {"nonpositive_target_handling": "refuse"}, "nonpositive_target_handling"),
        ("legacy", {}, "route"),
    ],
)
def test_rescale_refuses_an_unregistered_route_and_a_missing_or_extra_parameter(route, parameters, field):
    with pytest.raises(NtrError) as raised:
        rescale(route, np.array([0.5]), 1.0, parameters)

    assert raised.value.field == field


def test_rescale_dispatches_to_the_named_route():
    donor = np.array([0.1, 0.5])

    assert rescale("additive_offset", donor, 1.0).final_peak == additive_offset(donor, 1.0).final_peak
    np.testing.assert_array_equal(rescale("additive_offset", donor, 1.0).series, additive_offset(donor, 1.0).series)
    assert rescale("peak_ratio", np.array([-0.04]), 1.0, REFUSE) == NtrDonorInapplicable(-0.04)


@pytest.mark.parametrize("setting", ["refuse_all", "", None, 3])
def test_a_setting_outside_the_two_values_is_refused_naming_the_field(setting):
    with pytest.raises(NtrError) as raised:
        peak_ratio(np.array([0.5]), 1.0, setting)

    assert raised.value.field == "nonpositive_target_handling"


@pytest.mark.parametrize("target", [float("nan"), float("inf"), True, "1.2", None])
def test_a_target_that_is_not_a_finite_number_is_refused(target):
    donor = np.array([0.5])
    for call in (lambda: additive_offset(donor, target), lambda: peak_ratio(donor, target, "refuse")):
        with pytest.raises(NtrError) as raised:
            call()
        assert raised.value.field == "target_peak"


@pytest.mark.parametrize("donor", [[], [float("nan")], [0.5, float("inf")], [[0.1, 0.2]]])
def test_a_donor_with_no_usable_peak_is_refused_naming_the_donor_field(donor):
    with pytest.raises(NtrError) as raised:
        additive_offset(np.array(donor), 1.0)

    assert raised.value.field == "donor"


def test_a_missing_step_in_the_donor_stays_missing_and_does_not_move_the_peak():
    donor = np.array([0.1, np.nan, 0.5])

    result = peak_ratio(donor, 1.0, "refuse")

    np.testing.assert_allclose(result.series, [0.2, np.nan, 1.0])
    assert result.donor_peak == 0.5


def test_the_decision_registers_both_routes_and_selects_none_by_default():
    decision = DECISIONS.decision("ntr")

    assert [route.name for route in DECISIONS.routes("ntr")] == ["additive_offset", "peak_ratio"]
    assert decision.policy.value == "explicit"
    with pytest.raises(RouteSelectionError) as omitted:
        DECISIONS.select("ntr", None)
    assert omitted.value.field == "route"
    with pytest.raises(RouteSelectionError) as unregistered:
        DECISIONS.select("ntr", "ratio")
    assert "'ratio'" in str(unregistered.value)


def test_peak_ratio_must_be_given_its_setting_and_additive_offset_takes_none():
    with pytest.raises(RouteSelectionError) as omitted:
        DECISIONS.select("ntr", "peak_ratio", {})
    assert omitted.value.field == "nonpositive_target_handling"
    with pytest.raises(RouteSelectionError) as extra:
        DECISIONS.select("ntr", "additive_offset", UNSCALED)
    assert extra.value.field == "nonpositive_target_handling"
    assert DECISIONS.select("ntr", "additive_offset", {}).parameters == {}


def test_each_selected_route_warns_once_per_known_issue():
    selections = [DECISIONS.select("ntr", "additive_offset", {}), DECISIONS.select("ntr", "peak_ratio", UNSCALED)]

    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        report = DECISIONS.report(selections)

    issues = [issue for selection in selections for issue in selection.entry.known_issues]
    assert issues
    messages = [str(w.message) for w in caught if w.category is RouteKnownIssueWarning]
    assert len(messages) == len(issues)
    for issue in issues:
        assert sum(issue in message for message in messages) == 1
    assert {route.name for route in report.routes} == {"additive_offset", "peak_ratio"}


def test_the_offset_is_the_pre_refactor_side_and_the_ratio_the_current_side_of_one_pair():
    registered = pairs.registered_pairs()[PAIR]

    assert registered == {"pre_refactor": additive_offset, "current": peak_ratio}
    assert [route.entry.function for route in DECISIONS.routes("ntr")] == [additive_offset, peak_ratio]


def _registry() -> DecisionRegistry:
    registry = DecisionRegistry()
    registry.register(ntr.NTR_DECISION_RECORD)
    return registry


def _preflight(form: str, arm: str, route: str, parameters: dict, basis: str | None) -> None:
    configuration = Configuration(decisions=(DecisionConfiguration("ntr", route, parameters),))
    inputs = PreflightInputs(form, arm, ntr_artifacts=(NtrArtifact("statistics-file", "modelled_statistic", basis),))
    preflight(configuration, inputs, PreflightMode.STOCHASTIC, decisions=_registry())


def test_a_raw_basis_artifact_is_refused_for_a_separated_candidate_naming_the_basis_field():
    with pytest.raises(PreflightError) as raised:
        _preflight("sampled_components", "stochastic", "peak_ratio", UNSCALED, "raw")

    assert [(r.decision, r.field, r.value) for r in raised.value.refusals] == [("ntr", "ntr_basis", "raw")]
    assert "statistics-file" in raised.value.refusals[0].reason


def test_the_same_raw_basis_artifact_is_admitted_for_a_legacy_components_candidate():
    _preflight("legacy_components", "legacy", "additive_offset", {}, "raw")


def test_a_separated_artifact_is_admitted_for_a_separated_candidate_and_refused_for_a_legacy_one():
    _preflight("sampled_components", "stochastic", "peak_ratio", UNSCALED, "separated")
    with pytest.raises(PreflightError) as raised:
        _preflight("legacy_components", "legacy", "additive_offset", {}, "separated")

    assert [(r.decision, r.field) for r in raised.value.refusals] == [("ntr", "ntr_basis")]


def test_an_artifact_declaring_no_basis_is_refused_for_a_separated_candidate():
    with pytest.raises(PreflightError) as raised:
        _preflight("sampled_components", "stochastic", "peak_ratio", UNSCALED, None)

    assert [(r.decision, r.field, r.value) for r in raised.value.refusals] == [("ntr", "ntr_basis", None)]
