"""A second set of tests of the per-event statistics, written from the statements of the design and not from the code.

Each test builds its own record from literal values and states the behaviour it checks in plain words, so a reader can
check the expected figure by counting steps. Every record is small, so each test runs in a few milliseconds.
"""

from __future__ import annotations

import pandas as pd
import pytest

from multidriver_swg.combined_event_identification import (
    ConfigurationError,
    Event,
    StatisticKey,
    event_statistics,
    legacy_event_statistics,
)

T0 = pd.Timestamp("2020-01-01 00:00")
HOUR = pd.Timedelta(hours=1)
DAY = pd.Timedelta(hours=24)
THREE_HOURS = pd.Timedelta(hours=3)


def _record(values: list[float]) -> pd.Series:
    """An hourly record of `values` from `T0`."""
    return pd.Series(values, index=pd.date_range(T0, periods=len(values), freq=HOUR), dtype=float)


def _event_at(record: pd.Series, first: int, last: int) -> Event:
    """The event spanning positions `first` to `last` of `record`, ending one step after its last stamp."""
    return Event(record.index[first], record.index[last] + HOUR)


def test_two_windows_holding_the_same_readings_in_another_order_tie_and_the_earliest_is_read():
    """Windows of 0.3, 0.2, 0.1 and of 0.1, 0.2, 0.3 mm hold the same depth, so the earlier one's right edge is the step.

    The two sums differ only in the last binary digit, which the readings' own rounding decides and no reading states,
    so the later window must not win a tie the record does not hold.
    """
    record = _record([0.0] * 5 + [0.3, 0.2, 0.1, 0.05, 0.1, 0.2, 0.3] + [0.0] * 5)
    event = _event_at(record, 5, 11)
    result = event_statistics(record, (event,), [THREE_HOURS], variable="rain", aggregation="mean")
    earliest_right_edge = record.index[7] + HOUR

    assert result.step(event.start, StatisticKey("window_depth", THREE_HOURS)) == earliest_right_edge
    assert result.step(event.start, StatisticKey("window_mean", THREE_HOURS)) == earliest_right_edge
    assert result.step(event.start, StatisticKey("trailing_mean", THREE_HOURS)) == earliest_right_edge


def test_a_short_rain_event_with_dry_steps_beside_it_omits_exactly_no_depth():
    """No rain lies outside the event, so the omitted depth is zero and never a rounding residue below or above it."""
    readings = [0.1, 0.7, 1.1, 2.3, 0.1, 0.2, 2.3, 2.3, 0.3, 0.1, 2.3, 0.3, 2.3]
    record = _record([0.0] * 30 + readings + [0.0] * 30)
    event = _event_at(record, 30, 30 + len(readings) - 1)
    result = event_statistics(record, (event,), [DAY], variable="rain", aggregation="mean")

    assert result.omitted_depth(event.start, StatisticKey("window_depth", DAY)) == 0.0


def test_the_trailing_statistic_of_an_event_shorter_than_the_duration_reads_the_record_before_it():
    """A window that ends inside a 6-hour event and starts before it is a full 24-hour window on the record.

    The record before the event holds readings, so the largest trailing mean ends with the event's last hour and is the
    event's 16 mm and the 3 mm that fell before it, over 24 hours; it is not undefined.
    """
    record = _record([0.0] * 29 + [3.0] + [5.0, 4.0, 3.0, 2.0, 1.0, 1.0] + [0.0] * 30)
    event = _event_at(record, 30, 35)
    result = event_statistics(record, (event,), [DAY], variable="rain", aggregation="mean")
    key = StatisticKey("trailing_mean", DAY)

    assert result.defined(event.start, key)
    assert result.value(event.start, key) == pytest.approx(19 / 24)
    assert result.step(event.start, key) == event.end


@pytest.mark.parametrize("text", ["trailing_mean@abc", "window_mean@0h", "window_depth@-1h", "window_mean@"])
def test_a_text_whose_duration_is_not_a_duration_is_refused_as_a_configuration_error_naming_the_text(text):
    """Every refusal of the key's text form is a `ConfigurationError` that names the whole text a reader must repair."""
    with pytest.raises(ConfigurationError) as raised:
        StatisticKey.parse(text)

    assert repr(text) in str(raised.value)


def test_the_legacy_side_drops_an_index_level_that_is_neither_the_event_nor_the_time_as_the_legacy_text_does():
    """The legacy function dropped every index level but the event's and the time's, so a third level changes nothing."""
    stamps = pd.date_range(T0, periods=6, freq=HOUR)
    values = [1.0, 3.0, 2.0, 5.0, 4.0, 1.0]
    two_levels = pd.Series(
        values,
        index=pd.MultiIndex.from_arrays([[1, 1, 1, 2, 2, 2], stamps], names=["event_id", "date_time"]),
        name="mm_per_hour",
    )
    three_levels = pd.Series(
        values,
        index=pd.MultiIndex.from_arrays(
            [[1, 1, 1, 2, 2, 2], stamps, ["a"] * 6], names=["event_id", "date_time", "rain_data_source"]
        ),
        name="mm_per_hour",
    )
    expected = legacy_event_statistics(two_levels, None, [2 * HOUR], variable="rain", aggregation="mean")
    got = legacy_event_statistics(three_levels, None, [2 * HOUR], variable="rain", aggregation="mean")
    key = StatisticKey("trailing_mean", 2 * HOUR)

    assert got.events == expected.events
    assert [got.value(event, key) for event in got.events] == [expected.value(event, key) for event in expected.events]
