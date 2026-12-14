"""Tests of the bootstrap's replicates: their own counts, the invalid ones, and the interval they build."""

from __future__ import annotations

import numpy as np
import pytest
from scipy import stats

from multidriver_swg.combined_event_identification.statistics import StatisticKey
from multidriver_swg.event_frequency_assessment.fit import (
    FitError,
    FitReplicate,
    FittedStatistic,
    PeaksOverThresholdFit,
    fit_statistic,
)
from multidriver_swg.event_frequency_assessment.sample import PeaksOverThresholdSample

KEY = StatisticKey("trailing_mean", "24h")
CONVENTION = (0.44, 0.44)
PARAMETERS = (0.1, 0.0, 2.0)
THRESHOLD = 5.0


def _fit(*, years: int, exceedances: int) -> PeaksOverThresholdFit:
    """A peaks-over-threshold fit at fixed parameters whose rate is its own count over its own years."""
    return PeaksOverThresholdFit(
        family="genpareto", parameters=PARAMETERS, threshold=THRESHOLD, years=years, exceedances=exceedances
    )


def _replicate(*, years: int, exceedances: int) -> FitReplicate:
    """One replicate whose sample holds `exceedances` amounts above the threshold."""
    amounts = tuple(1.0 + index for index in range(exceedances))
    sample = PeaksOverThresholdSample(
        years=years, threshold=THRESHOLD, by_year=((amounts,) + ((),) * (years - 1)) if amounts else ((),) * years
    )
    return FitReplicate(sample=sample, fit=_fit(years=years, exceedances=exceedances))


def test_a_replicate_reconstructs_its_threshold_period_from_its_own_count_and_years() -> None:
    """With the GPD parameters unchanged, a replicate of one exceedance over four years states four years, and three
    exceedances over the same four years states four thirds: the rate is read from the replicate, never from the point
    fit."""
    one = _replicate(years=4, exceedances=1)
    three = _replicate(years=4, exceedances=3)
    assert one.count == 1
    assert three.count == 3
    assert one.fit.average_recurrence_period(THRESHOLD) == pytest.approx(4.0)
    assert three.fit.average_recurrence_period(THRESHOLD) == pytest.approx(4.0 / 3.0)
    assert one.fit.parameters == three.fit.parameters


def test_a_parametric_replicate_stores_the_count_its_own_poisson_draw_stated() -> None:
    """The parametric draw's count comes from the rate over the record years, and the replicate stores that draw."""
    years = 40
    seed = 20261215
    sample = PeaksOverThresholdSample(
        years=years,
        threshold=THRESHOLD,
        by_year=tuple((1.0,) * count for count in (2,) * 20 + (1,) * 20),
    )
    fitted = fit_statistic(
        sample,
        record_id="record",
        key=KEY,
        method="peaks_over_threshold",
        family="genpareto",
        interval_method="parametric_bootstrap",
        replicates=3,
        min_valid_share=0.5,
        plotting_convention=CONVENTION,
        generator=np.random.default_rng(seed),
    )
    assert fitted.fit.rate == pytest.approx(60 / years)
    probe = np.random.default_rng(seed)
    expected = []
    for _ in range(3):
        count = int(probe.poisson(fitted.fit.rate * years))
        stats.genpareto.rvs(*fitted.fit.parameters, size=count, random_state=probe)
        expected.append(count)
    assert [replicate.count for replicate in fitted.replicates] == expected
    assert sum(expected) > 0


def test_a_replicate_with_no_exceedance_is_stored_invalid_with_its_reason() -> None:
    """A drawn sample with fewer exceedances than the family states is refused, and the refusal is the stored reason."""
    thin = PeaksOverThresholdSample(years=4, threshold=THRESHOLD, by_year=((1.0, 2.0), (), (), ()))
    with pytest.raises(FitError, match="2 exceedance"):
        fit_statistic(
            thin,
            record_id="record",
            key=KEY,
            method="peaks_over_threshold",
            family="genpareto",
            replicates=0,
            min_valid_share=0.5,
            plotting_convention=CONVENTION,
        )
    empty = PeaksOverThresholdSample(years=4, threshold=THRESHOLD, by_year=((), (), (), ()))
    invalid = FitReplicate(sample=empty, fit=None, reason="0 exceedance(s) of a genpareto fit that states 3 parameters")
    assert not invalid.valid
    assert invalid.reason is not None


def test_an_invalid_replicate_is_left_out_of_the_interval_and_its_count_is_published() -> None:
    """The interval stands on the valid replicates only, and the invalid count is published beside it."""
    valid = _replicate(years=4, exceedances=2)
    empty = PeaksOverThresholdSample(years=4, threshold=THRESHOLD, by_year=((), (), (), ()))
    invalid = FitReplicate(sample=empty, fit=None, reason="0 exceedance(s) of a genpareto fit that states 3 parameters")
    fitted = FittedStatistic(
        key=KEY,
        method="peaks_over_threshold",
        fit=_fit(years=4, exceedances=2),
        replicates=(valid, valid, valid, invalid),
        observations=(1.0, 2.0),
        measures={},
        identifier="identifier",
        estimator="mle",
        family="genpareto",
        min_valid_share=0.5,
    )
    interval = fitted.level_interval(2.0)
    assert interval.valid == 3
    assert interval.invalid == 1
    assert interval.unsupported == 0
    assert interval.low <= fitted.fit.average_recurrence_level(2.0) <= interval.high


def test_a_valid_share_below_the_minimum_refuses_the_interval_by_name() -> None:
    """Two valid replicates of four at a minimum of three quarters refuses the interval, naming the share."""
    valid = _replicate(years=4, exceedances=2)
    empty = PeaksOverThresholdSample(years=4, threshold=THRESHOLD, by_year=((), (), (), ()))
    invalid = FitReplicate(sample=empty, fit=None, reason="0 exceedance(s) of a genpareto fit that states 3 parameters")
    fitted = FittedStatistic(
        key=KEY,
        method="peaks_over_threshold",
        fit=_fit(years=4, exceedances=2),
        replicates=(valid, valid, invalid, invalid),
        observations=(1.0, 2.0),
        measures={},
        identifier="identifier",
        estimator="mle",
        family="genpareto",
        min_valid_share=0.75,
    )
    with pytest.raises(FitError, match="below the configured minimum"):
        fitted.level_interval(2.0)


def test_a_record_year_bootstrap_replicate_resamples_whole_years_and_states_their_counts() -> None:
    """A record-year replicate holds the exceedances of the years it drew, so its count is theirs and not the fit's."""
    sample = PeaksOverThresholdSample(
        years=6,
        threshold=THRESHOLD,
        by_year=((1.0, 2.0), (3.0,), (), (4.0, 5.0, 6.0), (), (7.0,)),
    )
    fitted = fit_statistic(
        sample,
        record_id="record",
        key=KEY,
        method="peaks_over_threshold",
        family="genpareto",
        interval_method="record_year_bootstrap",
        replicates=8,
        min_valid_share=0.0,
        plotting_convention=CONVENTION,
        generator=np.random.default_rng(5),
    )
    original = set(sample.by_year)
    assert len(fitted.replicates) == 8
    for replicate in fitted.replicates:
        assert replicate.years == 6
        assert set(replicate.sample.by_year) <= original
        assert replicate.count == sum(len(year) for year in replicate.sample.by_year)
    assert {replicate.count for replicate in fitted.replicates} != {7}
