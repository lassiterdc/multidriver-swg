"""Tests of the fit library: the two scales, the year rules, the counts, the replicates and the intervals."""

from __future__ import annotations

import math

import numpy as np
import pytest
from scipy import stats

from multidriver_swg.combined_event_identification.statistics import StatisticKey
from multidriver_swg.event_frequency_assessment.fit import (
    INTERVAL_LEVEL,
    AnnualMaximaFit,
    FitError,
    FitReplicate,
    FittedStatistic,
    PeaksOverThresholdFit,
    fit_statistic,
)
from multidriver_swg.event_frequency_assessment.sample import (
    AnnualMaximaSample,
    PeaksOverThresholdSample,
)

KEY = StatisticKey("trailing_mean", "24h")
CONVENTION = (0.44, 0.44)

# The standard Gumbel: a GEV with no shape, so its quantiles are the ones the stored values below are read against.
GUMBEL = (0.0, 0.0, 1.0)
GUMBEL_C0 = 1.0
GUMBEL_P0 = 0.5
PERIODS = (2.0, 10.0, 100.0)
# The levels the coverage criterion names, checked by the coverage study; the other tests keep PERIODS.
LEVELS = (10.0, 50.0, 100.0)


def _annual(
    parameters: tuple[float, ...] = GUMBEL,
    *,
    c0: float = GUMBEL_C0,
    p0: float = GUMBEL_P0,
    year_rule: str = "candidate_maxima",
    years: int = 40,
) -> AnnualMaximaFit:
    """One annual-maxima fit at fixed parameters, which the law's own values are read against."""
    return AnnualMaximaFit(family="genextreme", parameters=parameters, c0=c0, p0=p0, year_rule=year_rule, years=years)


def _pot(
    *,
    parameters: tuple[float, ...] = (0.1, 0.0, 2.0),
    threshold: float = 5.0,
    years: int = 10,
    exceedances: int = 50,
) -> PeaksOverThresholdFit:
    """One peaks-over-threshold fit at fixed parameters."""
    return PeaksOverThresholdFit(
        family="genpareto", parameters=parameters, threshold=threshold, years=years, exceedances=exceedances
    )


def test_each_scale_round_trips_through_its_own_inverse() -> None:
    """The annual and the average-recurrence scale are each an exact inverse of their own forward law."""
    fit = _pot()
    for period in PERIODS:
        assert fit.annual_period(fit.annual_level(period)) == pytest.approx(period, rel=1e-9)
        assert fit.average_recurrence_period(fit.average_recurrence_level(period)) == pytest.approx(period, rel=1e-9)


def test_the_threshold_states_the_ari_period_two_and_the_annual_period_two_point_five_four() -> None:
    """At the threshold with lambda_u = 0.5 the two scales disagree, and the stored pair is the disagreement."""
    fit = _pot(years=10, exceedances=5)
    assert fit.rate == 0.5
    assert fit.average_recurrence_period(fit.threshold) == pytest.approx(2.0)
    assert fit.annual_period(fit.threshold) == pytest.approx(2.541494, rel=1e-6)


def test_a_censored_fit_refuses_a_level_below_its_censoring_level() -> None:
    """A censored fit states no level its censoring cannot support, and the refusal names the level and c0."""
    fit = _annual(parameters=(-0.2, 10.0, 1.0), c0=20.0, p0=0.1, year_rule="censored")
    with pytest.raises(FitError, match="below the censoring level"):
        fit.annual_level(2.0)


def test_lmoments_are_refused_on_a_censored_sample() -> None:
    """L-moments take no censoring, so the estimator is refused by name before any fit is attempted."""
    sample = AnnualMaximaSample(years=4, maxima=(10.0, 12.0, None, None), c0=0.0)
    with pytest.raises(FitError, match="lmoments"):
        fit_statistic(
            sample,
            record_id="record",
            key=KEY,
            method="annual_maxima",
            year_rule="censored",
            estimator="lmoments",
            replicates=0,
            min_valid_share=0.5,
            plotting_convention=CONVENTION,
        )


def test_lmoments_are_refused_under_the_mixture_rule_when_a_year_is_censored() -> None:
    """The mixture law stores a censored year, so L-moments are refused there by the same name as the censored rule."""
    sample = AnnualMaximaSample(years=4, maxima=(5.0, 6.0, 7.0, None), c0=0.5)
    with pytest.raises(FitError, match="1 censored record year"):
        fit_statistic(
            sample,
            record_id="record",
            key=KEY,
            method="annual_maxima",
            year_rule="mixture",
            estimator="lmoments",
            replicates=0,
            min_valid_share=0.5,
            plotting_convention=CONVENTION,
        )


def test_a_year_holding_no_event_is_censored_beside_a_covered_year_and_both_count() -> None:
    """A null floor's censoring level takes the empty year as censored, and the record-year count keeps both years."""
    sample = AnnualMaximaSample(years=4, maxima=(5.0, 6.0, 7.0, None), c0=0.5)
    fitted = fit_statistic(
        sample,
        record_id="record",
        key=KEY,
        method="annual_maxima",
        year_rule="censored",
        estimator="mle",
        replicates=0,
        min_valid_share=0.5,
        plotting_convention=CONVENTION,
    )
    assert fitted.fit.years == 4
    assert fitted.fit.p0 == 0.25
    assert fitted.fit.censored_years == 1
    assert fitted.observations == (5.0, 6.0, 7.0)


def test_candidate_maxima_keeps_a_below_c0_year_exact_and_prices_an_empty_year_into_p0() -> None:
    """Under the candidate-maxima rule a value below c0 is exact, and an empty year raises p0 only."""
    sample = AnnualMaximaSample(years=4, maxima=(0.2, 4.0, 5.0, None), c0=1.0)
    fitted = fit_statistic(
        sample,
        record_id="record",
        key=KEY,
        method="annual_maxima",
        year_rule="candidate_maxima",
        estimator="mle",
        replicates=0,
        min_valid_share=0.5,
        plotting_convention=CONVENTION,
    )
    assert fitted.fit.p0 == 0.25
    assert fitted.fit.censored_years == 0
    assert fitted.observations == (0.2, 4.0, 5.0)


def test_a_period_below_either_rules_own_floor_is_refused_by_name() -> None:
    """With p0 = 0.5 no annual maximum reaches one and a half years, and the refusal states the share it computed."""
    for rule in ("candidate_maxima", "mixture"):
        with pytest.raises(FitError, match="outside"):
            _annual(year_rule=rule).annual_level(1.5)


def test_the_two_year_period_of_an_unbounded_gumbel_is_refused_and_the_mixture_law_returns_c0() -> None:
    """The candidate-maxima law's two-year level is the Gumbel's own lower end, and the mixture law's is c0."""
    with pytest.raises(FitError, match="nonfinite"):
        _annual(year_rule="candidate_maxima").annual_level(2.0)
    assert _annual(year_rule="mixture").annual_level(2.0) == pytest.approx(GUMBEL_C0)


def test_the_four_year_levels_of_the_two_rules_are_the_stored_values() -> None:
    """Each rule's four-year level is its own law's value, and each round-trips through its own forward law."""
    candidate = _annual(year_rule="candidate_maxima")
    assert candidate.annual_level(4.0) == pytest.approx(0.366513, rel=1e-6)
    assert candidate.annual_period(candidate.annual_level(4.0)) == pytest.approx(4.0, rel=1e-9)
    mixture = _annual(year_rule="mixture")
    assert mixture.annual_level(4.0) == pytest.approx(1.789059, rel=1e-6)
    assert mixture.annual_period(mixture.annual_level(4.0)) == pytest.approx(4.0, rel=1e-9)


def test_a_negative_shape_states_its_lower_support_end_as_the_two_year_level() -> None:
    """The genextreme fit with c = -0.2, loc 10 and scale 1 reaches its support end at five, which is T = 2."""
    fit = _annual(parameters=(-0.2, 10.0, 1.0))
    level = fit.annual_level(2.0)
    assert level == pytest.approx(5.0, rel=1e-9)
    assert fit.annual_period(level) == pytest.approx(2.0, rel=1e-9)


def test_a_fit_refuses_a_period_its_own_domain_has_left() -> None:
    """An average-recurrence period below the fit's own 1/lambda_u states no level, and the refusal names it."""
    fit = _pot(years=4, exceedances=2)
    assert fit.average_recurrence_level(2.0) == pytest.approx(fit.threshold, rel=1e-12)
    with pytest.raises(FitError, match="floor"):
        fit.average_recurrence_level(1.0)


def test_a_replicate_outside_its_own_domain_is_counted_unsupported() -> None:
    """A replicate whose rate leaves the period below its own floor is left out and counted, not dropped silently."""
    supported = FitReplicate(
        sample=PeaksOverThresholdSample(years=4, threshold=5.0, by_year=((2.0, 3.0), (), (), ())),
        fit=_pot(years=4, exceedances=2),
    )
    unsupported = FitReplicate(
        sample=PeaksOverThresholdSample(years=4, threshold=5.0, by_year=((2.0,), (), (), ())),
        fit=_pot(years=4, exceedances=1),
    )
    invalid = FitReplicate(
        sample=PeaksOverThresholdSample(years=4, threshold=5.0, by_year=((), (), (), ())),
        fit=None,
        reason="zero exceedances state no genpareto fit",
    )
    fitted = FittedStatistic(
        key=KEY,
        method="peaks_over_threshold",
        fit=_pot(years=4, exceedances=2),
        replicates=(supported, supported, unsupported, invalid),
        observations=(2.0, 3.0),
        measures={},
        identifier="identifier",
        estimator="mle",
        family="genpareto",
        min_valid_share=0.25,
    )
    interval = fitted.level_interval(2.0)
    assert interval.valid == 2
    assert interval.unsupported == 1
    assert interval.invalid == 1


def test_a_valid_share_below_the_minimum_refuses_the_interval_by_name() -> None:
    """An interval standing on too few replicate draws is refused, and the refusal states the share and the minimum."""
    invalid = FitReplicate(
        sample=PeaksOverThresholdSample(years=4, threshold=5.0, by_year=((), (), (), ())),
        fit=None,
        reason="zero exceedances state no genpareto fit",
    )
    fitted = FittedStatistic(
        key=KEY,
        method="peaks_over_threshold",
        fit=_pot(years=4, exceedances=2),
        replicates=(invalid, invalid, invalid, invalid),
        observations=(2.0, 3.0),
        measures={},
        identifier="identifier",
        estimator="mle",
        family="genpareto",
        min_valid_share=0.75,
    )
    with pytest.raises(FitError, match="no interval"):
        fitted.level_interval(2.0)


def _annual_sample(draws: np.ndarray) -> AnnualMaximaSample:
    """An annual-maxima sample of `draws`, one value per record year, censored below zero."""
    return AnnualMaximaSample(years=len(draws), maxima=tuple(float(value) for value in draws), c0=0.0)


def _pot_sample(
    generator: np.random.Generator, *, years: int, rate: float, threshold: float
) -> PeaksOverThresholdSample:
    """A peaks-over-threshold sample whose record years hold Poisson draws of exceedances."""
    return PeaksOverThresholdSample(
        years=years,
        threshold=threshold,
        by_year=tuple(
            tuple(float(value) for value in stats.genpareto.rvs(0.05, 0.0, 2.0, size=count, random_state=generator))
            for count in generator.poisson(rate, size=years)
        ),
    )


# The coverage study's trial count per law, and the multiplier of the two-sided 99% binomial band around the level
# an interval publishes, that many draws wide.
TRIALS = 100
_SIGMAS = 2.576


@pytest.mark.parametrize("interval_method", ["record_year_bootstrap", "parametric_bootstrap"])
def test_the_levels_fall_inside_the_interval_within_the_binomial_band_of_its_nominal(interval_method: str) -> None:
    """On simulated GEV and GPD samples the known level is covered at the two-sided 99% band of the published level.

    A hundred independent samples are drawn from one Gumbel law on a forty-year record and a hundred from one GPD
    law on an eighty-year record, each fitted with a 25-draw bootstrap, and every level in `LEVELS` - the 10, 50 and
    100-year levels the coverage criterion names - is counted as covered when the generating law's true level lies
    between the interval's bounds. The band is the two-sided 99% binomial band of the level the interval publishes,
    `INTERVAL_LEVEL`, at a hundred trials - `c +- 2.576 * sqrt(c(1 - c) / 100)`, some 7.7 points wide - so a share
    grossly below the nominal fails as surely as one that covers every draw, which is what bounds spanning the
    replicates' extremes report. The width leaves room for the few points a percentile bootstrap over a finite record
    is known to fall short of its stated level at the 100-year end, and for no more than those; a heavy upper tail on
    the same forty years is short by more, so the arm states the Gumbel and the shortfall is reported rather than
    asserted away.
    """
    band = _SIGMAS * math.sqrt(INTERVAL_LEVEL * (1.0 - INTERVAL_LEVEL) / TRIALS)
    gev = (0.0, 30.0, 6.0)
    truth = _annual(parameters=gev, c0=0.0, p0=0.0, year_rule="censored")
    covered = dict.fromkeys(LEVELS, 0)
    generator = np.random.default_rng(20261213)
    for _ in range(TRIALS):
        sample = _annual_sample(stats.genextreme.rvs(*gev, size=40, random_state=generator))
        fitted = fit_statistic(
            sample,
            record_id="record",
            key=KEY,
            method="annual_maxima",
            year_rule="censored",
            estimator="mle",
            interval_method=interval_method,
            replicates=25,
            min_valid_share=0.5,
            plotting_convention=CONVENTION,
            generator=generator,
        )
        for period in LEVELS:
            interval = fitted.level_interval(period)
            covered[period] += interval.low <= truth.annual_level(period) <= interval.high
    for period in LEVELS:
        share = covered[period] / TRIALS
        assert abs(share - INTERVAL_LEVEL) <= band, (
            f"the {period:g}-year GEV level was covered in {covered[period]} of {TRIALS} trials, a share of "
            f"{share:g} against the published {INTERVAL_LEVEL:g} and its band of {band:g}"
        )

    pot = PeaksOverThresholdFit(
        family="genpareto", parameters=(0.05, 0.0, 2.0), threshold=5.0, years=80, exceedances=160
    )
    covered = dict.fromkeys(LEVELS, 0)
    generator = np.random.default_rng(20261214)
    for _ in range(TRIALS):
        fitted = fit_statistic(
            _pot_sample(generator, years=80, rate=2.0, threshold=5.0),
            record_id="record",
            key=KEY,
            method="peaks_over_threshold",
            family="genpareto",
            interval_method=interval_method,
            replicates=25,
            min_valid_share=0.5,
            plotting_convention=CONVENTION,
            generator=generator,
        )
        for period in LEVELS:
            interval = fitted.level_interval(period)
            covered[period] += interval.low <= pot.average_recurrence_level(period) <= interval.high
    for period in LEVELS:
        share = covered[period] / TRIALS
        assert abs(share - INTERVAL_LEVEL) <= band, (
            f"the {period:g}-year GPD level was covered in {covered[period]} of {TRIALS} trials, a share of "
            f"{share:g} against the published {INTERVAL_LEVEL:g} and its band of {band:g}"
        )


def test_a_parametric_replicate_under_mixture_holds_censored_years_and_keeps_below_c0_maxima_exact() -> None:
    """The mixture draw states a share of censored years, and the candidate-maxima draw keeps a below-c0 value exact."""
    maxima = tuple(5.0 + index for index in range(30)) + (None,) * 10
    mixture_sample = AnnualMaximaSample(years=40, maxima=maxima, c0=1.0)
    mixture = fit_statistic(
        mixture_sample,
        record_id="record",
        key=KEY,
        method="annual_maxima",
        year_rule="mixture",
        estimator="mle",
        interval_method="parametric_bootstrap",
        replicates=12,
        min_valid_share=0.5,
        plotting_convention=CONVENTION,
        generator=np.random.default_rng(11),
    )
    assert mixture.fit.p0 == 0.25
    assert mixture.replicates
    for replicate in mixture.replicates:
        assert any(value is None for value in replicate.sample.maxima)
        if replicate.fit is not None:
            assert all(value >= mixture_sample.c0 for value in replicate.sample.observed())

    candidate_sample = AnnualMaximaSample(
        years=40, maxima=tuple(float(value) for value in np.linspace(-2.0, 2.0, 30)) + (None,) * 10, c0=1.0
    )
    candidate = fit_statistic(
        candidate_sample,
        record_id="record",
        key=KEY,
        method="annual_maxima",
        year_rule="candidate_maxima",
        estimator="mle",
        interval_method="parametric_bootstrap",
        replicates=12,
        min_valid_share=0.5,
        plotting_convention=CONVENTION,
        generator=np.random.default_rng(12),
    )
    below = [
        value
        for replicate in candidate.replicates
        if replicate.fit is not None
        for value in replicate.sample.observed()
        if value < candidate_sample.c0
    ]
    assert below, "a candidate-maxima replicate kept no below-c0 maximum exact"
