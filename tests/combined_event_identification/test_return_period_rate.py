"""Tests of the multi-duration machinery the criterion module states once for both selection variables.

The functions here are what the rain and the surge selection call around their criterion, so they are read directly from
`criterion` rather than through a selection: the level maps are synthetic, because this system fits no distribution, and
the covered-day calendar is a short record's own, so the years a rate is counted over are its calendar's days.
"""

from __future__ import annotations

import ast
from pathlib import Path

import pandas as pd
import pytest

from multidriver_swg.combined_event_identification import (
    LevelMap,
    RateRecord,
    ReturnPeriodParameters,
    StatisticKey,
)
from multidriver_swg.combined_event_identification.criterion import (
    CALENDAR,
    LEVEL_MAPS,
    candidate_labels,
    configured_refit,
    durations_of,
    level_at,
    rate_record,
    reaches,
    reaches_any,
    refits,
    with_peak,
)

SOURCE = Path(__file__).resolve().parents[2] / "src" / "multidriver_swg" / "combined_event_identification"

HOUR = pd.Timedelta(hours=1)
DAY = pd.Timedelta(hours=24)

# The two durations of interest these parameters model, and the one-step statistic every method is given beside them.
DURATIONS = (HOUR, DAY)
PEAK = StatisticKey("peak")

# The shared functions: one statement in `criterion` and none in either selection module.
SHARED = (
    "candidate_labels",
    "configured_refit",
    "durations_of",
    "level_at",
    "rate_record",
    "reaches",
    "reaches_any",
    "refits",
    "with_peak",
)


def _trailing(duration: pd.Timedelta) -> StatisticKey:
    """The trailing-mean statistic of `duration`, which the multi-duration method reads."""
    return StatisticKey("trailing_mean", duration)


def _parameters(*, candidate_floor: float = 1.0) -> ReturnPeriodParameters:
    """The multi-duration parameters of one variable: two durations of interest, each with its source fitted."""
    return ReturnPeriodParameters(
        durations=DURATIONS,
        return_period=2.0,
        threshold_sources={_trailing(duration): "fitted" for duration in DURATIONS},
        candidate_floor=candidate_floor,
        return_periods={},
    )


def _refit(short: float, long: float, fits: str) -> LevelMap:
    """One refit's levels for the two durations of interest, beside the identity of its fits."""
    return LevelMap({_trailing(HOUR): short, _trailing(DAY): long}, fits)


def _calendar(days: int) -> pd.Series:
    """A covered-day calendar of `days` covered days, which is the shape the observed-record system delivers."""
    return pd.Series([True] * days, index=pd.date_range("2020-01-01", periods=days, freq="D"), dtype=bool)


# Four events' statistic vectors: one reaching both durations, one reaching neither, one reaching the short duration
# alone and one with no short-duration statistic at all, so a gate and a criterion each read a different subset.
VECTORS: dict[object, dict[StatisticKey, float | None]] = {
    "both": {_trailing(HOUR): 15.0, _trailing(DAY): 25.0, PEAK: 1.0},
    "neither": {_trailing(HOUR): 5.0, _trailing(DAY): 5.0, PEAK: 2.0},
    "short": {_trailing(HOUR): 25.0, _trailing(DAY): 5.0, PEAK: 3.0},
    "unstated": {_trailing(HOUR): None, _trailing(DAY): 30.0, PEAK: 4.0},
}

LABELS = ("both", "neither", "short", "unstated")


def test_with_peak_places_the_one_step_statistic_last_and_only_once():
    """A declared set gains `peak` at its end, and a set that already declares it is returned unchanged."""
    declared = (_trailing(HOUR), _trailing(DAY))

    assert with_peak(declared) == (*declared, PEAK)
    assert with_peak((*declared, PEAK)) == (*declared, PEAK)


def test_durations_of_states_one_width_per_distinct_duration_in_its_order():
    """The durations of a declared set are distinct and in the order declared, and a statistic of no duration adds none."""
    keys = (_trailing(DAY), PEAK, _trailing(HOUR), _trailing(DAY))

    assert durations_of(keys) == (DAY, HOUR)
    assert durations_of((PEAK,)) == ()


def test_refits_takes_one_level_map_or_a_sequence_of_at_least_one():
    """One refit is taken as a sequence of one, a sequence is taken in its order, and nothing else is a set of refits."""
    one = _refit(10.0, 20.0, "fit-a")
    two = _refit(12.0, 22.0, "fit-b")

    assert refits(one) == (one,)
    assert refits([one, two]) == (one, two)
    for refused in ("fit-a", 4, ()):
        with pytest.raises(ValueError, match="level_maps"):
            refits(refused)
    with pytest.raises(ValueError, match="a refit is a LevelMap"):
        refits([one, {"short": 1.0}])


def test_level_at_reads_a_refits_level_and_refuses_a_statistic_it_states_none():
    """A level is read for the statistic asked, and a refit silent on one is refused by the identity of its fits."""
    refit = _refit(10.0, 20.0, "fit-a")

    assert level_at(refit, _trailing(DAY)) == 20.0
    with pytest.raises(ValueError, match="fit-a"):
        level_at(refit, PEAK)


def test_reaches_compares_a_stated_value_with_the_level_and_an_unstated_statistic_reaches_none():
    """A value at the level reaches it, a value above it reaches it, a value below it reaches none, and `None` reaches none."""
    key = _trailing(HOUR)

    assert reaches({key: 10.0}, key, 10.0)
    assert reaches({key: 10.1}, key, 10.0)
    assert not reaches({key: 9.9}, key, 10.0)
    assert not reaches({key: None}, key, 10.0)
    assert not reaches({}, key, 10.0)


def test_reaches_any_reads_the_level_map_for_each_statistic_it_is_given():
    """The hit is against each statistic's own level, so one duration above its level is enough and no duration is not."""
    refit = _refit(10.0, 20.0, "fit-a")
    keys = (_trailing(HOUR), _trailing(DAY))

    assert reaches_any({_trailing(HOUR): 5.0, _trailing(DAY): 20.0}, keys, refit)
    assert not reaches_any({_trailing(HOUR): 5.0, _trailing(DAY): 19.9}, keys, refit)
    with pytest.raises(ValueError, match="fit-a"):
        reaches_any({PEAK: 30.0}, (PEAK,), refit)


def test_configured_refit_keeps_the_modelled_statistics_and_the_peak_where_the_refit_states_it():
    """A refit is cut to the durations the method models, and the one-step statistic is kept when the refit fitted one."""
    foreign = _trailing(pd.Timedelta(hours=12))
    refit = LevelMap({_trailing(HOUR): 10.0, _trailing(DAY): 20.0, foreign: 5.0, PEAK: 9.0}, "fit-a")

    cut = configured_refit(refit, (_trailing(HOUR), _trailing(DAY)), PEAK)

    assert dict(cut.levels) == {_trailing(HOUR): 10.0, _trailing(DAY): 20.0, PEAK: 9.0}
    assert cut.fits_identity == "fit-a"
    assert dict(configured_refit(_refit(10.0, 20.0, "fit-b"), (_trailing(HOUR), _trailing(DAY)), PEAK).levels) == {
        _trailing(HOUR): 10.0,
        _trailing(DAY): 20.0,
    }


def test_configured_refit_still_refuses_a_refit_silent_on_a_modelled_duration():
    """Dropping a foreign level is not a loosening: a configured duration the refit states no level for is refused."""
    with pytest.raises(ValueError, match="trailing_mean@24h"):
        configured_refit(LevelMap({_trailing(HOUR): 10.0}, "fit-a"), (_trailing(HOUR), _trailing(DAY)), PEAK)


def test_candidate_labels_keeps_each_label_whose_measure_reaches_the_floor():
    """The floor is inclusive, a measure below it drops the label, and a label whose measure is unstated reaches no floor."""
    parameters = _parameters(candidate_floor=2.0)
    measures = [2.0, 1.9, None, 4.0]

    assert candidate_labels(parameters, LABELS, measures) == ("both", "unstated")


def test_candidate_labels_refuses_a_measure_for_every_label_and_no_other_count():
    """One measure is stated per label, so a list of another length is refused rather than silently truncated."""
    with pytest.raises(ValueError):
        candidate_labels(_parameters(), LABELS, [1.0])


def test_rate_record_publishes_the_rate_of_the_first_refit_and_the_band_of_them_all():
    """A loose and a strict refit keep three and no candidate, over the calendar's own years, and the band states both."""
    years = 730 / 365.25
    record, counted = rate_record(
        _parameters(),
        vectors=VECTORS,
        candidates=LABELS,
        inputs={
            LEVEL_MAPS: [_refit(10.0, 20.0, "fit-loose"), _refit(30.0, 35.0, "fit-strict")],
            CALENDAR: _calendar(730),
        },
    )

    assert isinstance(record, RateRecord)
    assert counted == pytest.approx(years)
    assert record.realized_rate == pytest.approx(3 / years)
    assert record.band == pytest.approx((0.0, 3 / years))
    assert record.candidate_events_per_year == pytest.approx(4 / years)
    assert record.fits_identity == "fit-loose"
    assert record.statistics == (_trailing(HOUR), _trailing(DAY))


def test_rate_record_counts_each_statistics_selection_beyond_the_one_step_statistic():
    """The additions count each statistic's own hits under the first refit, which is the refit the run selected with."""
    record, _ = rate_record(
        _parameters(),
        vectors=VECTORS,
        candidates=LABELS,
        inputs={LEVEL_MAPS: [_refit(10.0, 20.0, "fit-a")], CALENDAR: _calendar(365)},
    )

    assert dict(record.additions) == {_trailing(HOUR): 2, _trailing(DAY): 2}


def test_rate_record_refuses_a_run_that_states_no_calendar_and_one_that_states_no_level_maps():
    """Both inputs are named by the method, so a run that states neither is refused by the name it did not state."""
    parameters = _parameters()

    with pytest.raises(ValueError, match="no calendar"):
        rate_record(parameters, vectors=VECTORS, candidates=LABELS, inputs={LEVEL_MAPS: [_refit(10.0, 20.0, "fit-a")]})
    with pytest.raises(ValueError, match="no level_maps"):
        rate_record(parameters, vectors=VECTORS, candidates=LABELS, inputs={CALENDAR: _calendar(365)})


def test_neither_selection_module_states_its_own_copy_of_the_shared_machinery():
    """Each shared name is written once, in `criterion`: a second statement of one in a selection module is a copy."""
    for module in ("rain_selection.py", "surge_selection.py"):
        defined = {
            node.name
            for node in ast.walk(ast.parse((SOURCE / module).read_text(encoding="utf-8")))
            if isinstance(node, ast.FunctionDef)
        }
        assert not defined & set(SHARED), module
