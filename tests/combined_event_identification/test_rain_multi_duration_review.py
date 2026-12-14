"""Findings against the rain multi-duration method, each stated as a test that fails on the code as it stands.

Every record is a month of rain with one event in it, built in the form an adaptor delivers one: an index of naive
stamps and values in millimetres per hour. The covered-day calendar is stated directly as a truth value per day, so
the tests read the method and nothing that builds a calendar. The shared fixture computes each selection once.
"""

from __future__ import annotations

from typing import Any

import pandas as pd
import pytest

from multidriver_swg import dispatch
from multidriver_swg.combined_event_identification import (
    RAIN_METHODS,
    LevelMap,
    StatisticKey,
    read_configuration,
    select_rain_events,
)
from multidriver_swg.combined_event_identification.pairing import COMBINATION_RULES
from multidriver_swg.combined_event_identification.rain_selection import CALENDAR, LEVEL_MAPS
from tests.combined_event_identification.test_configuration import COMMENSURABILITY_ROUTES, COMMENSURABILITY_TABLE

METHOD = "multi_duration_return_period"
START = pd.Timestamp("2020-01-01 00:00")
DAYS = 30
SUSTAINED = 10.0


def _trailing(duration: str) -> StatisticKey:
    """The trailing-mean statistic of `duration`."""
    return StatisticKey("trailing_mean", duration)


def _record(freq: str) -> pd.Series:
    """A month of rain at the step `freq`, dry but for two hours of a sustained 10 mm/h, however the step divides them."""
    index = pd.date_range(START, periods=DAYS * 24 * 3600 // pd.Timedelta(freq).seconds, freq=freq, name="date_time")
    values = pd.Series(0.0, index=index, name="mm_per_hr")
    values.loc["2020-01-10 04:00":"2020-01-10 05:59"] = SUSTAINED
    return values


def _calendar() -> pd.Series:
    """The covered-day calendar of a month of record with no gap, one truth value per day."""
    return pd.Series(True, index=pd.date_range(START.normalize(), periods=DAYS, freq="D"))


def _configuration(durations: tuple[str, ...]) -> Any:
    """A complete configuration naming the multi-duration method over `durations`, with a half-millimetre floor."""
    table = {
        "durations": list(durations),
        "return_period": 2.0,
        "threshold_sources": {f"trailing_mean@{duration}": "fitted" for duration in durations},
        "candidate_floor": 0.5,
    }
    document = {
        "rain": {
            "separation": "1h",
            "inactive_level": 0.0,
            "long_event": {"treatment": "none"},
            "missing_step": "legacy",
            "method": METHOD,
            "methods": {METHOD: table},
        },
        "surge": {
            "separation": "12h",
            "inactive_level": 0.0,
            "long_event": {"treatment": "none"},
            "missing_step": "inactive",
        },
    }
    return read_configuration(
        {"combination": {"rule": "time_step_overlap"}, "commensurability": COMMENSURABILITY_TABLE, **document},
        rain_methods=RAIN_METHODS,
        surge_methods={},
        combination_rules=COMBINATION_RULES,
        **COMMENSURABILITY_ROUTES,
    )


def _select(freq: str, levels: dict[StatisticKey, float], durations: tuple[str, ...] = ("1h",)) -> Any:
    """The rain selection of the month at step `freq` under one refit stating `levels`."""
    return select_rain_events(
        _record(freq),
        _configuration(durations),
        "radar",
        dispatch.SideSelection(),
        **{LEVEL_MAPS: [LevelMap(levels, "fit")], CALENDAR: _calendar()},
    )


@pytest.fixture(scope="module")
def sustained_rain() -> dict[str, Any]:
    """The same two hours of 10 mm/h read at an hourly step and at a half-hourly one, under a level of 8 mm/h and of 4 mm/h.

    The lower level is the one both steps keep the event under, so the statistic the selection states can be read.
    """
    levels = {_trailing("1h"): 8.0}
    low = {_trailing("1h"): 4.0}
    return {
        "hourly": _select("1h", levels),
        "half_hourly": _select("30min", levels),
        "hourly_low": _select("1h", low),
        "half_hourly_low": _select("30min", low),
    }


def _trailing_value(selection: Any) -> float:
    """The one-hour trailing mean the selection states for its only event."""
    (label,) = selection.result.statistics.events
    return selection.result.statistics.value(label, _trailing("1h"))


def test_a_trailing_mean_is_in_millimetres_per_hour_whatever_the_step_the_record_is_written_at(sustained_rain):
    """Rain falling at 10 mm/h for two hours has a one-hour trailing mean of 10 mm/h at a half-hourly step as at an hourly one.

    A level is a rate in millimetres per hour: the candidate floor check turns it into a depth by multiplying it by the
    hours of its duration. The statistic a level is compared with has to be in the same unit, so it cannot halve when
    the same weather is written at twice the resolution.
    """
    assert _trailing_value(sustained_rain["hourly_low"]) == pytest.approx(SUSTAINED)
    assert _trailing_value(sustained_rain["half_hourly_low"]) == pytest.approx(SUSTAINED)


def test_an_event_reaching_a_level_at_an_hourly_step_reaches_it_at_a_half_hourly_step(sustained_rain):
    """A fitted level of 8 mm/h keeps two hours of 10 mm/h at either step; the half-hourly record does not lose it."""
    assert len(sustained_rain["hourly"].kept) == 1
    assert len(sustained_rain["half_hourly"].kept) == 1


def test_a_level_for_a_duration_the_method_does_not_model_is_not_published_as_a_configured_statistic():
    """A refit that states a twelve-hour level beside a method modelling one hour either is refused or leaves it out.

    The published record names the configured statistics and their levels, and a duration the configuration never
    stated is not configured: publishing it with a count of zero additions reports a statistic nothing selected with
    as though the run had asked for it.
    """
    levels = {_trailing("1h"): 3.0, _trailing("12h"): 9.0}
    try:
        selection = _select("1h", levels)
    except ValueError:
        return
    published = set(selection.result.rate_record.statistics)
    assert _trailing("12h") not in published
