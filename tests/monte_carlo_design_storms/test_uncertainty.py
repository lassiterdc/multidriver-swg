"""Tests of the resample plan and the level intervals.

Expectations are computed without the code under test: the univariate levels from the closed form of the fitted
generalised Pareto law, the joint crossings from the independence copula's closed-form exceedance `1 - F_a F_b` solved by
`scipy.optimize.brentq` along the frozen ray, and the bounds from `numpy.quantile` at the fits' plotting convention.
"""

from __future__ import annotations

import json
import math

import numpy as np
import pytest
from scipy import optimize, stats

from multidriver_swg.combined_event_identification.statistics import StatisticKey
from multidriver_swg.event_frequency_assessment.fit import FitReplicate, FittedStatistic, PeaksOverThresholdFit
from multidriver_swg.event_frequency_assessment.sample import PeaksOverThresholdSample
from multidriver_swg.event_occurrence_modelling import observed_occurrence
from multidriver_swg.event_occurrence_modelling.observed_occurrence import EventYears, ResamplingScheme
from multidriver_swg.monte_carlo_design_storms import placement, routes, uncertainty
from multidriver_swg.monte_carlo_design_storms.design_inputs import admit_target
from multidriver_swg.monte_carlo_design_storms.uncertainty import (
    CONDITIONAL_ON_RATE,
    EVALUATOR_REFUSED,
    FIXED_RATE,
    INTERVAL_SCOPE,
    MISSING_REFIT,
    NO_CROSSING,
    NO_FIT,
    PUBLISHED,
    RATE_RESAMPLED,
    REFIT_FAILED,
    RESAMPLED_RATE,
    UNSUPPORTED_PERIOD,
    WITHHELD_NO_REPLICATES,
    WITHHELD_VALID_SHARE,
    WITHHELD_ZERO_WIDTH,
    FailedRefit,
    JointReplicate,
    LoadingDirection,
    UncertaintyError,
    build_resample_plan,
    joint_interval,
    physical_values,
    refit_all,
    univariate_interval,
)
from tests.monte_carlo_design_storms import (
    NTR,
    RAIN,
    RATE,
    SEED,
    admitted,
    config,
    design_inputs,
    gumbel_pair,
    independent_pair,
    margin,
    target,
)

KEY = StatisticKey("trailing_mean", "6h")
THRESHOLD = 5.0
PARAMETERS = (0.1, 0.0, 2.0)
RECORD_YEARS = tuple(range(1980, 2020))
RECORD_YEAR_LIST = list(RECORD_YEARS)
LEVEL = 0.90
WEIBULL = "weibull"
PAIR = "design-storm-pair"


# ---------------------------------------------------------------------------------------------------------------
# The univariate interval
# ---------------------------------------------------------------------------------------------------------------


def _pot_replicate(years, exceedances):
    sample = PeaksOverThresholdSample(
        years=years, threshold=THRESHOLD, by_year=((1.0,) * exceedances,) + ((),) * (years - 1)
    )
    fit = PeaksOverThresholdFit(
        family="genpareto", parameters=PARAMETERS, threshold=THRESHOLD, years=years, exceedances=exceedances
    )
    return FitReplicate(sample=sample, fit=fit)


def _invalid_replicate():
    sample = PeaksOverThresholdSample(years=2, threshold=THRESHOLD, by_year=((), ()))
    return FitReplicate(sample=sample, fit=None, reason="no exceedance to fit")


def _fitted(replicates, min_valid_share=0.5):
    point = PeaksOverThresholdFit(
        family="genpareto", parameters=PARAMETERS, threshold=THRESHOLD, years=40, exceedances=200
    )
    return FittedStatistic(
        key=KEY,
        method="peaks_over_threshold",
        fit=point,
        replicates=tuple(replicates),
        observations=(),
        measures={},
        identifier="fit-pot",
        estimator="mle",
        family="genpareto",
        min_valid_share=min_valid_share,
    )


def _annual_level(exceedances, years, period):
    """The annual inverse of a generalised Pareto exceedance law at rate `exceedances / years`, from scipy alone."""
    rate = exceedances / years
    probability = 1.0 + math.log1p(-1.0 / period) / rate
    return THRESHOLD + float(stats.genpareto.ppf(probability, PARAMETERS[0], PARAMETERS[1], PARAMETERS[2]))


def test_the_univariate_interval_equals_the_stored_replicates_inverses_at_the_period():
    """the bounds are the plotting-position percentiles of each stored replicate's own annual inverse at T."""
    counts = [(40, 160 + 10 * index) for index in range(12)]
    fitted = _fitted([_pot_replicate(years, exceedances) for years, exceedances in counts])
    result = univariate_interval(fitted, 50.0)
    expected = [_annual_level(exceedances, years, 50.0) for years, exceedances in counts]
    tail = (1.0 - LEVEL) / 2.0
    low, high = np.quantile(expected, [tail, 1.0 - tail], method=WEIBULL)
    assert result.published and result.state == PUBLISHED
    assert result.scope == INTERVAL_SCOPE == "return_level_at_configured_period"
    assert result.low == pytest.approx((low,)) and result.high == pytest.approx((high,))
    assert [item.levels[0] for item in result.outcomes] == pytest.approx(expected)
    assert (result.valid, result.invalid, result.valid_share) == (12, 0, 1.0)
    assert result.high[0] > result.low[0]


def test_a_replicate_with_no_fit_or_an_unsupported_period_is_counted_with_its_reason_and_not_replaced():
    """A rate of 0.05 a year states no probability inside the unit interval at 10 years: that replicate is unsupported."""
    replicates = [_pot_replicate(40, 160 + 10 * index) for index in range(8)]
    replicates += [_invalid_replicate(), _pot_replicate(40, 2)]
    result = univariate_interval(_fitted(replicates), 10.0)
    assert result.published
    assert (result.valid, result.invalid) == (8, 2)
    assert dict(result.reasons) == {NO_FIT: 1, UNSUPPORTED_PERIOD: 1}
    assert [item.valid for item in result.outcomes] == [True] * 8 + [False, False]
    assert result.valid_share == 0.8


def test_a_valid_share_below_the_minimum_withholds_the_interval_with_a_typed_state_and_no_bound():
    replicates = [_pot_replicate(40, 160 + 10 * index) for index in range(4)] + [_invalid_replicate()] * 6
    result = univariate_interval(_fitted(replicates, min_valid_share=0.5), 50.0)
    assert result.state == WITHHELD_VALID_SHARE
    assert not result.published and result.low is None and result.high is None
    assert (result.valid, result.invalid, result.valid_share) == (4, 6, 0.4)
    assert univariate_interval(_fitted(replicates, min_valid_share=0.5), 50.0, min_valid_share=0.4).published


def test_identical_replicates_and_an_empty_bootstrap_publish_no_zero_width_interval():
    same = univariate_interval(_fitted([_pot_replicate(40, 200)] * 10), 50.0)
    assert same.state == WITHHELD_ZERO_WIDTH and same.low is None and same.high is None
    none = univariate_interval(_fitted([]), 50.0)
    assert none.state == WITHHELD_NO_REPLICATES and none.low is None


def test_a_minimum_valid_share_outside_the_unit_interval_is_refused():
    for bad in (0.0, 1.5, True, "half"):
        with pytest.raises(UncertaintyError, match="min_valid_share"):
            univariate_interval(_fitted([_pot_replicate(40, 200)]), 50.0, min_valid_share=bad)


# ---------------------------------------------------------------------------------------------------------------
# The resample plan
# ---------------------------------------------------------------------------------------------------------------


def _joint():
    return admitted(target(routes.MCDS_OR))


def test_the_plan_is_versioned_seeded_and_reproduces_byte_for_byte():
    joint = _joint()
    first = build_resample_plan(joint.target, RECORD_YEAR_LIST, 25, seed=SEED)
    again = build_resample_plan(joint.target, RECORD_YEAR_LIST, 25, seed=SEED)
    other_seed = build_resample_plan(joint.target, RECORD_YEAR_LIST, 25, seed=SEED + 1)
    assert json.dumps(first.to_record(), sort_keys=True) == json.dumps(again.to_record(), sort_keys=True)
    assert first.to_record() != other_seed.to_record()
    assert first.version == uncertainty.PLAN_VERSION and first.scheme == "record_year_bootstrap"
    assert first.scope == FIXED_RATE and first.target_id == joint.target.target_id
    ids = [item.replicate_id for item in first.replicates]
    assert len(set(ids)) == 25 and all(item.startswith(joint.target.target_id) for item in ids)
    assert first.seed_origin["run_seed"] == SEED
    assert all(len(item.years) == len(RECORD_YEAR_LIST) for item in first.replicates)


def test_the_plan_draws_from_every_record_year_and_each_year_list_builds_the_owners_refit_input_once_per_occurrence():
    """Events sit in 10 of 40 record years; the list names the zero-event years too, and a year drawn twice counts twice."""
    event_years = tuple(year for year in RECORD_YEARS[:10] for _ in range(2))
    owners_input = EventYears(event_years=event_years, record_years=RECORD_YEARS)
    plan = build_resample_plan(_joint().target, RECORD_YEAR_LIST, 40, seed=SEED)
    zero_event_years = set(RECORD_YEARS[10:])
    assert any(zero_event_years & set(item.years) for item in plan.replicates)
    assert any(len(set(item.years)) < len(item.years) for item in plan.replicates)
    for item in plan.replicates:
        assert owners_input.rows(item.years).size == 2 * sum(year in RECORD_YEARS[:10] for year in item.years)
    assert set().union(*(set(item.years) for item in plan.replicates)) <= set(RECORD_YEARS)


def test_the_plan_of_a_target_does_not_depend_on_another_targets_plan():
    first = _joint().target
    second = admitted(target(routes.MCDS_AND)).target
    assert first.target_id != second.target_id
    alone = build_resample_plan(first, RECORD_YEAR_LIST, 5, seed=SEED)
    build_resample_plan(second, RECORD_YEAR_LIST, 7, seed=SEED)
    assert alone.to_record() == build_resample_plan(first, RECORD_YEAR_LIST, 5, seed=SEED).to_record()


def test_a_further_scheme_registers_by_name_and_the_plan_draws_with_it():
    def reverse_years(record_years, generator):
        generator.random()
        return tuple(reversed(list(record_years)))

    observed_occurrence.register_scheme(
        ResamplingScheme(
            name="test_reversed",
            inputs=("record_years",),
            draw_law="the record years in reverse order",
            seed_use="one generator.random() per replicate",
            draw=reverse_years,
            check=observed_occurrence.resampling_scheme(observed_occurrence.RECORD_YEAR_BOOTSTRAP).check,
        )
    )
    try:
        plan = build_resample_plan(_joint().target, RECORD_YEAR_LIST, 2, seed=SEED, scheme="test_reversed")
    finally:
        observed_occurrence.unregister_scheme("test_reversed")
    assert plan.scheme == "test_reversed" and plan.draw_law == "the record years in reverse order"
    assert plan.replicates[0].years == tuple(reversed(RECORD_YEARS))
    with pytest.raises(observed_occurrence.ResamplingError, match="no resampling scheme"):
        build_resample_plan(_joint().target, RECORD_YEAR_LIST, 2, seed=SEED, scheme="test_reversed")


def test_a_plan_refuses_an_unknown_scope_a_bad_count_and_a_duplicated_record_year():
    joint = _joint().target
    with pytest.raises(UncertaintyError, match="scope"):
        build_resample_plan(joint, RECORD_YEAR_LIST, 3, seed=SEED, scope="some_rate")
    with pytest.raises(UncertaintyError, match="replicate count"):
        build_resample_plan(joint, RECORD_YEAR_LIST, 0, seed=SEED)
    with pytest.raises(observed_occurrence.ResamplingError, match="more than once"):
        build_resample_plan(joint, [1990, 1990, 1991], 3, seed=SEED)


# ---------------------------------------------------------------------------------------------------------------
# The joint interval
# ---------------------------------------------------------------------------------------------------------------

ORIGIN = (0.0, 0.0)
SCALES = (12.0, 0.4)
SPAN = (0.05, 20.0)
SHAPES = [(12.0 + 0.8 * index, 0.4 + 0.02 * ((index * 3) % 7)) for index in range(10)]


def _margins(rain_scale=12.0, ntr_scale=0.4):
    return {
        RAIN: margin(RAIN, stats.gamma(a=2.0, scale=rain_scale)),
        NTR: margin(NTR, stats.lognorm(s=0.5, scale=ntr_scale)),
    }


def _independent_target():
    """A joint OR target at 50 years whose return-period copula is the independence copula."""
    parsed = config([target(routes.MCDS_OR)])
    return admit_target(parsed.targets[0], design_inputs(copulas={PAIR: independent_pair()}))


def _point_fit_direction(joint):
    """The ray through the point fit's placed vector at the middle of its level set, and the point fit's p*."""
    p_star = -math.log1p(-1.0 / 50.0) / RATE
    level = placement.solve_level_set(joint.copula, joint.target.statistics, routes.OR, p_star, nodes=65)
    placed = physical_values(joint, level.point(0.0).u)
    return LoadingDirection.through(joint.target.statistics, placed, ORIGIN, SCALES), p_star


def _expected_t(direction, rain_scale, ntr_scale, p_star):
    """The crossing of the ray with the independence OR level set `1 - F_a F_b = p*`, solved without the module."""
    rain = stats.gamma(a=2.0, scale=rain_scale)
    ntr = stats.lognorm(s=0.5, scale=ntr_scale)

    def excess(t):
        x = direction.point(t)
        return 1.0 - rain.cdf(x[0]) * ntr.cdf(x[1]) - p_star

    return float(optimize.brentq(excess, *SPAN, xtol=1e-13))


def _replicate(plan, index, artifact, margins, scale=None):
    item = plan.replicates[index]
    return JointReplicate(item.replicate_id, item.years, artifact, margins, scale)


def _refits(plan, shapes, scale=None):
    return [
        _replicate(plan, index, independent_pair(), _margins(rain, ntr), scale)
        for index, (rain, ntr) in enumerate(shapes)
    ]


def test_a_replicate_equal_to_the_point_fit_crosses_the_frozen_ray_at_the_placed_vector():
    joint = _independent_target()
    direction, _ = _point_fit_direction(joint)
    plan = build_resample_plan(joint.target, RECORD_YEAR_LIST, 6, seed=SEED)
    result = joint_interval(joint, plan, _refits(plan, [(12.0, 0.4)] * 6), direction, min_valid_share=0.5, span=SPAN)
    assert result.ray_parameters == pytest.approx((1.0,) * 6, abs=1e-6)
    assert result.interval.state == WITHHELD_ZERO_WIDTH
    assert result.interval.low is None and result.interval.high is None and not result.published


def test_the_joint_interval_reads_each_replicates_crossing_along_the_frozen_ray():
    """the bounds are the plotting-position percentiles of the replicates' own levels along the one frozen ray."""
    joint = _independent_target()
    direction, p_star = _point_fit_direction(joint)
    plan = build_resample_plan(joint.target, RECORD_YEAR_LIST, len(SHAPES), seed=SEED)
    result = joint_interval(joint, plan, _refits(plan, SHAPES), direction, min_valid_share=0.5, span=SPAN)
    expected_t = [_expected_t(direction, rain, ntr, p_star) for rain, ntr in SHAPES]
    expected_levels = np.asarray([direction.point(t) for t in expected_t])
    tail = (1.0 - LEVEL) / 2.0
    bounds = np.quantile(expected_levels, [tail, 1.0 - tail], axis=0, method=WEIBULL)
    assert result.published
    assert result.ray_parameters == pytest.approx(expected_t, rel=1e-7)
    assert result.interval.low == pytest.approx(tuple(bounds[0]))
    assert result.interval.high == pytest.approx(tuple(bounds[1]))
    assert result.interval.scope == INTERVAL_SCOPE and result.pointwise
    assert result.rate_label == CONDITIONAL_ON_RATE and result.plan_scope == FIXED_RATE
    assert result.plan_version == plan.version and result.kind == routes.OR
    assert result.direction.to_record()["origin"] == list(ORIGIN)
    assert all(low < high for low, high in zip(result.interval.low, result.interval.high, strict=True))


def test_refits_pair_with_the_plan_by_replicate_identifier_and_not_by_position():
    joint = _independent_target()
    direction, p_star = _point_fit_direction(joint)
    plan = build_resample_plan(joint.target, RECORD_YEAR_LIST, len(SHAPES), seed=SEED)
    refits = _refits(plan, SHAPES)
    forward = joint_interval(joint, plan, refits, direction, min_valid_share=0.5, span=SPAN)
    backward = joint_interval(joint, plan, list(reversed(refits)), direction, min_valid_share=0.5, span=SPAN)
    assert backward.interval == forward.interval
    for item, (rain, ntr) in zip(backward.interval.outcomes, SHAPES, strict=True):
        assert item.levels == pytest.approx(direction.point(_expected_t(direction, rain, ntr, p_star)), rel=1e-7)
    assert [item.replicate_id for item in backward.interval.outcomes] == [item.replicate_id for item in plan.replicates]


def test_a_refit_made_on_another_replicates_years_or_naming_no_replicate_is_refused():
    joint = _independent_target()
    direction, _ = _point_fit_direction(joint)
    plan = build_resample_plan(joint.target, RECORD_YEAR_LIST, 3, seed=SEED)
    good = _refits(plan, [(12.0, 0.4)] * 3)
    swapped = [JointReplicate(good[0].replicate_id, good[1].years, good[0].artifact, good[0].margins), *good[1:]]
    with pytest.raises(UncertaintyError, match="years other than the plan's"):
        joint_interval(joint, plan, swapped, direction, min_valid_share=0.5, span=SPAN)
    stranger = JointReplicate("elsewhere:r00000", good[0].years, good[0].artifact, good[0].margins)
    with pytest.raises(UncertaintyError, match="holds none"):
        joint_interval(joint, plan, [*good, stranger], direction, min_valid_share=0.5, span=SPAN)
    with pytest.raises(UncertaintyError, match="more than one refit"):
        joint_interval(joint, plan, [*good, good[0]], direction, min_valid_share=0.5, span=SPAN)


def test_a_missing_or_failed_refit_is_counted_invalid_with_its_reason():
    joint = _independent_target()
    direction, _ = _point_fit_direction(joint)
    plan = build_resample_plan(joint.target, RECORD_YEAR_LIST, 10, seed=SEED)
    held = [*_refits(plan, SHAPES)[:8], FailedRefit(plan.replicates[8].replicate_id, "singular fit")]
    result = joint_interval(joint, plan, held, direction, min_valid_share=0.5, span=SPAN)
    assert dict(result.interval.reasons) == {REFIT_FAILED: 1, MISSING_REFIT: 1}
    assert (result.interval.valid, result.interval.invalid, result.interval.valid_share) == (8, 2, 0.8)
    failed = result.interval.outcomes[8]
    assert failed.reason == REFIT_FAILED and failed.detail == "singular fit" and failed.levels is None


def test_refit_all_hands_each_owner_refit_the_plans_year_list_and_records_a_refused_refit():
    joint = _independent_target()
    plan = build_resample_plan(joint.target, RECORD_YEAR_LIST, 4, seed=SEED)
    seen = {}

    def refit(replicate_id, years):
        seen[replicate_id] = years
        if replicate_id == plan.replicates[2].replicate_id:
            raise ValueError("the refit holds no events")
        return JointReplicate(replicate_id, years, independent_pair(), _margins())

    results = refit_all(plan, refit)
    assert seen == {item.replicate_id: item.years for item in plan.replicates}
    assert [type(item) for item in results] == [JointReplicate, JointReplicate, FailedRefit, JointReplicate]
    assert results[2].detail == "the refit holds no events"


def test_a_valid_share_below_the_minimum_withholds_the_joint_interval_and_counts_the_ray_with_its_reason():
    """A replicate whose margins put every point of the ray far below its level set has no crossing in common support."""
    joint = _independent_target()
    direction, _ = _point_fit_direction(joint)
    plan = build_resample_plan(joint.target, RECORD_YEAR_LIST, 10, seed=SEED)
    shapes = [*SHAPES[:5], *[(1.0e6, 1.0e6)] * 5]
    result = joint_interval(joint, plan, _refits(plan, shapes), direction, min_valid_share=0.7, span=SPAN)
    assert result.interval.state == WITHHELD_VALID_SHARE
    assert result.interval.low is None and result.interval.high is None
    assert dict(result.interval.reasons) == {NO_CROSSING: 5}
    assert result.interval.valid_share == 0.5
    assert joint_interval(joint, plan, _refits(plan, shapes), direction, min_valid_share=0.5, span=SPAN).published


def test_resampled_rate_reads_each_replicates_own_per_event_probability_and_fixed_rate_holds_the_point_fits():
    joint = _independent_target()
    direction, p_star = _point_fit_direction(joint)
    rates = [3.0 + 0.2 * index for index in range(10)]
    fixed = build_resample_plan(joint.target, RECORD_YEAR_LIST, 10, seed=SEED, scope=FIXED_RATE)
    resampled = build_resample_plan(joint.target, RECORD_YEAR_LIST, 10, seed=SEED, scope=RESAMPLED_RATE)
    assert [item.years for item in fixed.replicates] == [item.years for item in resampled.replicates]

    def refits(plan):
        return [_replicate(plan, index, independent_pair(), _margins(), scale=rate) for index, rate in enumerate(rates)]

    held = joint_interval(joint, fixed, refits(fixed), direction, min_valid_share=0.5, span=SPAN)
    assert held.rate_label == CONDITIONAL_ON_RATE
    assert held.ray_parameters == pytest.approx((1.0,) * 10, abs=1e-6)
    assert held.interval.state == WITHHELD_ZERO_WIDTH

    moved = joint_interval(joint, resampled, refits(resampled), direction, min_valid_share=0.5, span=SPAN)
    own = [-math.log1p(-1.0 / 50.0) / rate for rate in rates]
    assert moved.rate_label == RATE_RESAMPLED and moved.plan_scope == RESAMPLED_RATE
    assert moved.ray_parameters == pytest.approx([_expected_t(direction, 12.0, 0.4, p) for p in own], rel=1e-7)
    assert moved.published and moved.point_p_star == pytest.approx(p_star)


def test_a_resampled_rate_refit_with_no_scale_is_counted_invalid_as_an_invalid_rate():
    joint = _independent_target()
    direction, _ = _point_fit_direction(joint)
    plan = build_resample_plan(joint.target, RECORD_YEAR_LIST, 2, seed=SEED, scope=RESAMPLED_RATE)
    result = joint_interval(joint, plan, _refits(plan, [(12.0, 0.4)] * 2), direction, min_valid_share=0.5, span=SPAN)
    assert dict(result.interval.reasons) == {uncertainty.INVALID_RATE: 2}
    assert result.interval.state == WITHHELD_VALID_SHARE


def test_a_forward_refusal_on_a_replicate_is_counted_as_evaluator_refused():
    joint = _independent_target()
    direction, _ = _point_fit_direction(joint)
    plan = build_resample_plan(joint.target, RECORD_YEAR_LIST, 2, seed=SEED)
    # A replicate copula over other statistics than the target's: the forward function refuses its subset.
    other = gumbel_pair(statistics=("other_a", "other_b"))
    refits = [_replicate(plan, 0, other, _margins()), _replicate(plan, 1, independent_pair(), _margins(14.0, 0.45))]
    result = joint_interval(joint, plan, refits, direction, min_valid_share=0.5, span=SPAN)
    assert result.interval.reasons.get(EVALUATOR_REFUSED) == 1
    assert result.interval.outcomes[1].valid


def test_a_loading_direction_is_refused_unless_both_components_and_scales_are_positive():
    names = (RAIN, NTR)
    with pytest.raises(UncertaintyError, match="positive"):
        LoadingDirection.through(names, (20.0, 0.3), (25.0, 0.1), SCALES)
    with pytest.raises(UncertaintyError, match="scales"):
        LoadingDirection.through(names, (20.0, 0.3), ORIGIN, (12.0, 0.0))
    with pytest.raises(UncertaintyError, match="pair"):
        LoadingDirection.through((RAIN,), (20.0,), (0.0,), (1.0,))
    frozen = LoadingDirection.through(names, (24.0, 0.8), ORIGIN, SCALES)
    assert frozen.direction == pytest.approx((2.0, 4.0 / 2.0)) and frozen.point(1.0) == pytest.approx((24.0, 0.8))


def test_a_joint_interval_refuses_a_univariate_target_a_plan_of_another_target_and_another_statistics_ray():
    univariate = admitted(target(routes.MCDS_U))
    joint = _independent_target()
    direction, _ = _point_fit_direction(joint)
    plan = build_resample_plan(joint.target, RECORD_YEAR_LIST, 2, seed=SEED)
    with pytest.raises(UncertaintyError, match="not a joint target"):
        joint_interval(univariate, plan, [], direction, min_valid_share=0.5)
    foreign = build_resample_plan(admitted(target(routes.MCDS_AND)).target, RECORD_YEAR_LIST, 2, seed=SEED)
    with pytest.raises(UncertaintyError, match="the plan is of"):
        joint_interval(joint, foreign, [], direction, min_valid_share=0.5)
    wrong = LoadingDirection.through((NTR, RAIN), (0.8, 24.0), ORIGIN, (0.4, 12.0))
    with pytest.raises(UncertaintyError, match="loading direction is over"):
        joint_interval(joint, plan, [], wrong, min_valid_share=0.5)
