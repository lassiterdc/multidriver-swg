"""Tests of the level-map reader: the totality check, the point map, and the joint replicate index set."""

from __future__ import annotations

import pytest

from multidriver_swg.combined_event_identification.statistics import StatisticKey
from multidriver_swg.event_frequency_assessment.fit import (
    AnnualMaximaFit,
    FitError,
    FitReplicate,
    FittedStatistic,
    PeaksOverThresholdFit,
)
from multidriver_swg.event_frequency_assessment.levels import (
    BAND_AVAILABLE,
    BAND_UNAVAILABLE,
    LevelMapError,
    level_maps,
)
from multidriver_swg.event_frequency_assessment.sample import PeaksOverThresholdSample

DAILY = StatisticKey("trailing_mean", "24h")
SIX_HOURLY = StatisticKey("trailing_mean", "6h")
PERIOD = 2.0
YEARS = 4
THRESHOLD = 5.0
PARAMETERS = (0.1, 0.0, 2.0)


def _fit(*, exceedances: int) -> PeaksOverThresholdFit:
    """A peaks-over-threshold fit over four record years whose rate is `exceedances` over four."""
    return PeaksOverThresholdFit(
        family="genpareto", parameters=PARAMETERS, threshold=THRESHOLD, years=YEARS, exceedances=exceedances
    )


def _sample(exceedances: int) -> PeaksOverThresholdSample:
    """Four record years holding `exceedances` amounts above the threshold in their first year."""
    amounts = tuple(1.0 + index for index in range(exceedances))
    return PeaksOverThresholdSample(
        years=YEARS, threshold=THRESHOLD, by_year=((amounts,) + ((),) * (YEARS - 1)) if amounts else ((),) * YEARS
    )


def _statistic(
    key: StatisticKey,
    counts: tuple[int, ...],
    *,
    min_valid_share: float = 0.5,
    point_exceedances: int = 2,
) -> FittedStatistic:
    """A fitted statistic whose point fit states `point_exceedances` and whose replicates state `counts`."""
    replicates = tuple(FitReplicate(sample=_sample(count), fit=_fit(exceedances=count)) for count in counts)
    return FittedStatistic(
        key=key,
        method="peaks_over_threshold",
        fit=_fit(exceedances=point_exceedances),
        replicates=replicates,
        observations=(1.0, 2.0),
        measures={},
        identifier=f"fit-{key}",
        estimator="mle",
        family="genpareto",
        min_valid_share=min_valid_share,
    )


def test_both_methods_with_no_selection_is_refused_before_any_level_is_evaluated() -> None:
    """A statistic fitted by both methods and selected by neither is refused by the totality check, naming it."""
    annual = FittedStatistic(
        key=DAILY,
        method="annual_maxima",
        fit=AnnualMaximaFit(
            family="genextreme", parameters=(0.0, 20.0, 5.0), c0=0.0, p0=0.0, year_rule="censored", years=40
        ),
        replicates=(),
        observations=(),
        measures={},
        identifier="fit-annual",
        estimator="mle",
        family="genextreme",
        min_valid_share=0.5,
    )
    fits = {DAILY: {"annual_maxima": annual, "peaks_over_threshold": _statistic(DAILY, (2, 2))}}
    with pytest.raises(FitError, match="selection names neither"):
        level_maps(fits, {}, [DAILY], {DAILY: PERIOD})


def test_two_keys_and_two_replicates_return_three_maps_each_holding_both_keys() -> None:
    """Map 0 holds the point levels, and each replicate index after it holds every requested statistic."""
    daily = _statistic(DAILY, (2, 2))
    six_hourly = _statistic(SIX_HOURLY, (2, 2))
    maps = level_maps(
        {DAILY: {"peaks_over_threshold": daily}, SIX_HOURLY: {"peaks_over_threshold": six_hourly}},
        {},
        [DAILY, SIX_HOURLY],
        {DAILY: PERIOD, SIX_HOURLY: PERIOD},
    )
    assert maps.band == BAND_AVAILABLE
    assert maps.rejected == 0
    assert len(maps.maps) == 3
    for entry in maps.maps:
        assert set(entry.levels) == {DAILY, SIX_HOURLY}
    assert maps.maps[0].levels[DAILY] == pytest.approx(daily.fit.average_recurrence_level(PERIOD))
    assert maps.maps[0].levels[SIX_HOURLY] == pytest.approx(six_hourly.fit.average_recurrence_level(PERIOD))


def test_a_replicate_below_its_own_floor_is_left_out_whole_and_counted() -> None:
    """A replicate whose rate puts the period below its own floor is left out of that index and counted once."""
    daily = _statistic(DAILY, (2, 2, 1))
    six_hourly = _statistic(SIX_HOURLY, (2, 2, 2))
    maps = level_maps(
        {DAILY: {"peaks_over_threshold": daily}, SIX_HOURLY: {"peaks_over_threshold": six_hourly}},
        {},
        [DAILY, SIX_HOURLY],
        {DAILY: PERIOD, SIX_HOURLY: PERIOD},
    )
    assert maps.rejected == 1
    assert len(maps.maps) == 3
    assert maps.band == BAND_AVAILABLE


def test_a_point_fit_that_cannot_evaluate_a_key_is_refused_by_name() -> None:
    """A point fit whose own floor leaves the period unsupported refuses the whole request, naming the statistic."""
    thin = _statistic(DAILY, (2, 2), point_exceedances=1)
    with pytest.raises(LevelMapError, match="trailing_mean@24h"):
        level_maps({DAILY: {"peaks_over_threshold": thin}}, {}, [DAILY], {DAILY: PERIOD})


def test_the_joint_index_set_qualifies_the_band_even_where_each_key_alone_meets_its_share() -> None:
    """Two statistics each valid at three of four replicates whose common indices are two leave the band unavailable."""
    daily = _statistic(DAILY, (2, 2, 2, 1), min_valid_share=0.75)
    six_hourly = _statistic(SIX_HOURLY, (1, 2, 2, 2), min_valid_share=0.75)
    maps = level_maps(
        {DAILY: {"peaks_over_threshold": daily}, SIX_HOURLY: {"peaks_over_threshold": six_hourly}},
        {},
        [DAILY, SIX_HOURLY],
        {DAILY: PERIOD, SIX_HOURLY: PERIOD},
    )
    assert maps.band == BAND_UNAVAILABLE
    assert maps.rejected == 2
    assert len(maps.maps) == 1
    assert set(maps.maps[0].levels) == {DAILY, SIX_HOURLY}
