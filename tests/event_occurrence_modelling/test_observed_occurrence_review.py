"""Reviewer probes of the observed occurrence record and the data of the figures that describe the observed events.

Each test states a property of the record or of a figure-data function; a failing test is a finding.
"""

from __future__ import annotations

import pandas as pd
import pytest

from multidriver_swg.event_occurrence_modelling import (
    OccurrenceRecordError,
    monthly_occurrence,
    observed_record,
    rolling_occurrence_counts,
    type_shares,
    write_occurrence_record,
)


def _calendar(first: str, last: str) -> pd.DataFrame:
    days = pd.date_range(first, last)
    return pd.DataFrame({"covered": True, "rainfall": True, "water_level": True}, index=days)


def _events(*rows: tuple[str, str]) -> pd.DataFrame:
    return pd.DataFrame(rows, columns=["event_type", "event_start"]).astype({"event_start": "datetime64[ns]"})


def test_events_outside_the_calendar_span_are_not_counted():
    """Events before the calendar's first day and after its last day are in no record year and are not counted.

    A start before the span, whose year is the record's first year when the year start is 07-01, must not be
    counted either: the calendar does not cover that day.
    """
    calendar = _calendar("2001-01-01", "2001-12-31")
    events = _events(
        ("rain", "2000-12-31 12:00"),
        ("rain", "2001-06-01 12:00"),
        ("rain", "2002-01-01 12:00"),
        ("surge", "1990-01-01 00:00"),
    )
    record = observed_record(calendar, events, "01-01", 400)
    assert record.counts[["rain", "surge", "compound", "any"]].values.tolist() == [[1, 0, 0, 1]]

    midyear = observed_record(
        _calendar("2001-03-01", "2002-06-30"), _events(("rain", "2001-02-28 12:00")), "07-01", 400
    )
    assert midyear.counts["any"].sum() == 0


def test_an_event_in_a_year_dropped_for_its_missing_days_is_not_counted_while_neighbours_are():
    """A middle year over the limit disappears, and the events of the years either side keep their own counts.

    Killed by: positional alignment of counts to years after a year is dropped.
    """
    calendar = _calendar("2001-01-01", "2003-12-31")
    calendar.loc["2002-03-01":"2002-03-20", ["covered", "rainfall"]] = False
    events = _events(
        ("rain", "2001-05-05"), ("surge", "2002-08-08"), ("compound", "2003-09-09"), ("compound", "2003-10-10")
    )
    record = observed_record(calendar, events, "01-01", 10)
    assert record.counts["first_day"].dt.year.tolist() == [2001, 2003]
    assert record.counts[["rain", "surge", "compound"]].values.tolist() == [[1, 0, 0], [0, 0, 2]]


def test_a_year_start_after_a_leap_day_assigns_the_leap_day_to_the_earlier_year():
    """With a year start of 03-01, an event on 2000-02-29 is in the year starting 1999-03-01, one on 2000-03-01 the next."""
    calendar = _calendar("1999-03-01", "2001-02-28")
    events = _events(("rain", "2000-02-29 23:59"), ("rain", "2000-03-01 00:00"))
    record = observed_record(calendar, events, "03-01", 10)
    assert record.counts["first_day"].dt.strftime("%Y-%m-%d").tolist() == ["1999-03-01", "2000-03-01"]
    assert record.counts["rain"].tolist() == [1, 1]


def test_the_inputs_are_not_changed():
    """Building the record leaves the calendar and the event set as they were."""
    calendar = _calendar("2001-01-01", "2001-12-31")
    events = _events(("rain", "2001-05-05 05:05"), ("surge", "2001-06-06 06:06"))
    calendar_before, events_before = calendar.copy(), events.copy()
    observed_record(calendar, events, "01-01", 10)
    pd.testing.assert_frame_equal(calendar, calendar_before)
    pd.testing.assert_frame_equal(events, events_before)


def test_the_event_set_row_order_and_index_do_not_matter():
    """A shuffled event set with a duplicated, non-default index gives the same record as the ordered one."""
    calendar = _calendar("2001-01-01", "2002-12-31")
    ordered = _events(
        ("rain", "2001-02-02"), ("surge", "2001-03-03"), ("rain", "2002-04-04"), ("compound", "2002-05-05")
    )
    shuffled = ordered.iloc[[3, 0, 2, 1]].copy()
    shuffled.index = [7, 7, 0, 0]
    expected = observed_record(calendar, ordered, "01-01", 10).counts
    pd.testing.assert_frame_equal(observed_record(calendar, shuffled, "01-01", 10).counts, expected)


def test_a_categorical_event_type_is_counted_like_a_text_one():
    """An `event_type` column held as a category, with an unused category, counts the same as plain text."""
    calendar = _calendar("2001-01-01", "2001-12-31")
    events = _events(("rain", "2001-02-02"), ("compound", "2001-03-03"))
    plain = observed_record(calendar, events, "01-01", 10).counts
    categorical = events.assign(
        event_type=pd.Categorical(events["event_type"], categories=["rain", "compound", "flood"])
    )
    pd.testing.assert_frame_equal(observed_record(calendar, categorical, "01-01", 10).counts, plain)


def test_a_missing_event_type_a_missing_start_and_a_missing_column_are_refused_naming_the_fault():
    """A missing type, a missing start time and a missing column are each refused rather than dropped from the counts."""
    calendar = _calendar("2001-01-01", "2001-12-31")
    missing_type = pd.DataFrame({"event_type": [None], "event_start": pd.to_datetime(["2001-02-02"])})
    with pytest.raises(OccurrenceRecordError, match="missing"):
        observed_record(calendar, missing_type, "01-01", 10)
    missing_start = pd.DataFrame({"event_type": ["rain"], "event_start": pd.to_datetime([None])})
    with pytest.raises(OccurrenceRecordError, match="start"):
        observed_record(calendar, missing_start, "01-01", 10)
    with pytest.raises(OccurrenceRecordError, match="event_start"):
        observed_record(calendar, pd.DataFrame({"event_type": ["rain"]}), "01-01", 10)


def test_an_event_set_with_no_event_gives_zero_rows_for_every_record_year(tmp_path):
    """An empty event set with plain object columns still gives one all-zero row per record year, and the record writes."""
    calendar = _calendar("2001-01-01", "2002-12-31")
    record = observed_record(calendar, pd.DataFrame({"event_type": [], "event_start": []}), "01-01", 10)
    assert record.counts[["rain", "surge", "compound", "any"]].values.tolist() == [[0, 0, 0, 0]] * 2
    write_occurrence_record(record, tmp_path / "record.json")


def test_the_covered_day_total_counts_days_outside_the_record_years_too():
    """`covered_days` is the calendar's covered total, including the days of a year dropped for its missing days."""
    calendar = _calendar("2001-01-01", "2002-12-31")
    calendar.loc["2001-02-01":"2001-03-01", ["covered", "rainfall"]] = False
    record = observed_record(calendar, _events(), "01-01", 5)
    assert record.year_count == 1
    assert record.covered_days == 730 - 29


def test_rolling_counts_drop_a_window_with_a_day_lacking_data_and_count_two_events_on_one_day():
    """A day without data keeps every window containing it out of the table, and its events still count in later windows."""
    days = pd.date_range("2001-01-01", "2001-01-08")
    valid = pd.DataFrame({"valid": [True, True, False, True, True, True, True, True]}, index=days)
    events = pd.DataFrame({"start": pd.to_datetime(["2001-01-03 01:00", "2001-01-03 02:00", "2001-01-06 00:00"])})
    table = rolling_occurrence_counts(valid, events, "start", window_days=3)
    assert table.index.strftime("%Y-%m-%d").tolist() == ["2001-01-06", "2001-01-07", "2001-01-08"]
    assert table["n_events_prev3d"].tolist() == [1.0, 1.0, 1.0]
    assert table["event_occurred"].tolist() == [1.0, 0.0, 0.0]


def test_rolling_counts_default_to_a_365_day_window_named_for_it():
    """With no window given, the columns are `n_events_prev365d` and `n_valid_prev365d` and a 365-day window is full."""
    valid = pd.DataFrame({"valid": True}, index=pd.date_range("2001-01-01", "2002-01-05"))
    events = pd.DataFrame({"start": pd.to_datetime(["2001-06-01 00:00"])})
    table = rolling_occurrence_counts(valid, events, "start")
    assert {"n_events_prev365d", "n_valid_prev365d"} <= set(table.columns)
    assert table.index.min() == pd.Timestamp("2001-12-31")
    assert table["n_events_prev365d"].iloc[0] == 1.0


def test_rolling_counts_with_no_event_report_zero_events_in_every_full_window():
    """An empty event set gives the full windows with zero events, not an error."""
    valid = pd.DataFrame({"valid": True}, index=pd.date_range("2001-01-01", "2001-01-05"))
    events = pd.DataFrame({"start": pd.to_datetime([])})
    table = rolling_occurrence_counts(valid, events, "start", window_days=3)
    assert table["n_events_prev3d"].tolist() == [0.0, 0.0, 0.0]


def test_rolling_counts_stay_over_the_span_of_the_valid_dates_when_an_event_lies_outside_it():
    """The frame is indexed over the span of `valid_dates`; an event outside the span adds no row."""
    valid = pd.DataFrame({"valid": True}, index=pd.date_range("2001-01-05", "2001-01-09"))
    events = pd.DataFrame({"start": pd.to_datetime(["2001-01-01 00:00", "2001-01-20 00:00"])})
    table = rolling_occurrence_counts(valid, events, "start", window_days=3)
    assert table.index.min() >= pd.Timestamp("2001-01-05")
    assert table.index.max() <= pd.Timestamp("2001-01-09")


def test_type_shares_does_not_change_its_input_and_shares_sum_to_one():
    """The summary is left as given, and the shares of a three-type summary sum to one."""
    summary = pd.DataFrame({"event_type": ["rain", "surge", "compound", "rain"], "depth": [1.0, None, 3.0, 4.0]})
    before = summary.copy()
    shares = type_shares(summary)
    pd.testing.assert_frame_equal(summary, before)
    assert shares["share"].sum() == pytest.approx(1.0)
    assert shares["count"].sum() == 3


def test_monthly_occurrence_of_an_empty_event_set_is_an_empty_frame_with_the_three_columns():
    """No event gives no month and the three type columns, rather than an error."""
    table = monthly_occurrence(_events())
    assert table.columns.tolist() == ["compound", "surge", "rain"]
    assert len(table) == 0


def test_monthly_occurrence_orders_months_ascending_whatever_the_event_order():
    """Events listed from December down give months in ascending order."""
    events = _events(("rain", "2001-12-01"), ("rain", "2001-03-01"), ("surge", "2001-07-01"))
    table = monthly_occurrence(events)
    assert table.index.tolist() == [3, 7, 12]
    assert table["rain"].tolist() == [1, 0, 1]
