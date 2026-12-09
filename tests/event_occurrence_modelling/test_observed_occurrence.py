"""Tests of the observed occurrence record and of the data of the figures that describe the observed events.

Every calendar and event set below is invented. Each expectation is stated from the definition: an event is counted in
the record year holding its start day when the calendar covers that day, every record year is a row, and the figure
functions return the frame their chart draws.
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


def _calendar(first: str, last: str, uncovered: tuple[str, str] | None = None) -> pd.DataFrame:
    """A daily calendar from `first` to `last` that is covered throughout, except on the days of `uncovered` (inclusive)."""
    days = pd.date_range(first, last)
    frame = pd.DataFrame({"covered": True, "rainfall": True, "water_level": True}, index=days)
    if uncovered is not None:
        gap = (days >= uncovered[0]) & (days <= uncovered[1])
        frame.loc[gap, ["covered", "rainfall"]] = False
    return frame


def _events(*rows: tuple[str, str]) -> pd.DataFrame:
    """An event set of (event_type, event_start) rows."""
    return pd.DataFrame(rows, columns=["event_type", "event_start"]).astype({"event_start": "datetime64[ns]"})


def test_an_event_is_counted_in_the_record_year_holding_its_start_day():
    """With a year start of 07-01, an event at 23:30 on 06-30 is in the earlier year and one at 00:30 on 07-01 in the later.

    Class: the year of an event's start day against a year start that is not 01-01. Killed by: assigning events to
    the calendar year of their start, or to the year of their end or their start hour.
    """
    calendar = _calendar("2000-07-01", "2002-06-30")
    events = _events(
        ("rain", "2001-06-30 23:30"),
        ("rain", "2001-07-01 00:30"),
        ("surge", "2001-07-02 12:00"),
        ("compound", "2000-07-01 00:00"),
    )
    record = observed_record(calendar, events, "07-01", 5)
    assert record.counts[["rain", "surge", "compound", "any"]].values.tolist() == [[1, 0, 1, 2], [1, 1, 0, 2]]
    assert record.counts["first_day"].dt.strftime("%Y-%m-%d").tolist() == ["2000-07-01", "2001-07-01"]


def test_an_event_starting_on_an_uncovered_day_is_not_counted():
    """A rain event starting on a day the calendar does not cover leaves that year's rain count at one, not two.

    Class: the covered-day condition. Killed by: counting every event inside a record year whether or not its start
    day is covered.
    """
    calendar = _calendar("2001-01-01", "2001-12-31", uncovered=("2001-03-10", "2001-03-12"))
    events = _events(("rain", "2001-03-11 08:00"), ("rain", "2001-04-01 08:00"))
    record = observed_record(calendar, events, "01-01", 10)
    assert record.counts["rain"].tolist() == [1]


def test_a_record_year_without_events_is_a_row_of_zeros():
    """Three record years with events only in the middle one give three rows, the outer two holding zeros in every count.

    Class: event-free years. Killed by: building the rows from the events, so that a year with none disappears.
    """
    calendar = _calendar("2001-01-01", "2003-12-31")
    events = _events(("surge", "2002-05-05 05:00"), ("surge", "2002-06-06 06:00"))
    record = observed_record(calendar, events, "01-01", 5)
    assert record.year_count == 3
    expected = [[0, 0, 0, 0], [0, 2, 0, 2], [0, 0, 0, 0]]
    assert record.counts[["rain", "surge", "compound", "any"]].values.tolist() == expected


def test_a_year_at_the_missing_day_limit_is_not_a_record_year_and_its_events_are_not_counted():
    """A year with exactly the limit's uncovered days is dropped; the year with one fewer is kept.

    Class: the strict inequality of the limit. Killed by: keeping a year whose uncovered days equal the limit, or
    counting an event of a dropped year.
    """
    calendar = _calendar("2001-01-01", "2002-12-31")
    calendar.loc["2001-02-01":"2001-02-04", ["covered", "rainfall"]] = False  # 4 uncovered days in 2001
    calendar.loc["2002-02-01":"2002-02-03", ["covered", "rainfall"]] = False  # 3 uncovered days in 2002
    events = _events(("rain", "2001-07-07 07:00"), ("rain", "2002-07-07 07:00"))
    record = observed_record(calendar, events, "01-01", 4)
    assert record.counts["first_day"].dt.year.tolist() == [2002]
    assert record.counts["rain"].tolist() == [1]


def test_the_writer_refuses_a_one_year_calendar_at_the_limit_naming_the_year_start_and_the_limit(tmp_path):
    """A one-year calendar with exactly 7 uncovered days and a limit of 7 gives a record with no row, which the writer refuses.

    Class: the empty observed record. Killed by: returning a record that hides the dropped year, or a refusal that
    names neither the year start nor the limit `observed_record` was given.
    """
    calendar = _calendar("2001-01-01", "2001-12-31", uncovered=("2001-05-01", "2001-05-07"))
    record = observed_record(calendar, _events(), "01-01", 7)
    assert record.year_count == 0
    with pytest.raises(OccurrenceRecordError, match=r"(?s)(?=.*01-01)(?=.*\b7\b)"):
        write_occurrence_record(record, tmp_path / "record.json")
    assert not (tmp_path / "record.json").exists()


def test_the_record_carries_the_values_it_was_built_with_and_the_covered_days():
    """The record holds `year_start` and `missing_day_limit` as given, the covered-day total, and whole-number counts.

    Class: the fields the pre-refactor rate and the writer read. Killed by: dropping a field, or counting covered days
    over the record years only.
    """
    calendar = _calendar("2001-01-01", "2001-12-31", uncovered=("2001-05-01", "2001-05-03"))
    record = observed_record(calendar, _events(("rain", "2001-02-02 02:00")), "01-01", 10)
    assert (record.kind, record.year_start, record.missing_day_limit) == ("observed", "01-01", 10)
    assert record.covered_days == 365 - 3
    assert {str(record.counts[name].dtype) for name in ("rain", "surge", "compound", "any")} == {"int64"}
    assert record.counts["uncovered_days"].tolist() == [3]


def test_an_event_type_outside_the_three_is_refused_naming_it():
    """An event of type `flood` is refused, naming `flood`, rather than dropped from the counts.

    Class: an event that would silently vanish. Killed by: counting only the three known types and ignoring the rest.
    """
    calendar = _calendar("2001-01-01", "2001-12-31")
    with pytest.raises(OccurrenceRecordError, match="flood"):
        observed_record(calendar, _events(("flood", "2001-02-02 02:00")), "01-01", 10)


def test_rolling_counts_keep_the_full_windows_and_sum_the_events_in_each():
    """Over a 5-day table with a window of 3, the first two days are dropped and the windows hold 2, 3 and 1 events.

    Class: the rolling sums and the full-window filter. Killed by: keeping partial windows, or a window that is not
    the three days ending on the day.
    """
    valid = pd.DataFrame({"valid": True}, index=pd.date_range("2001-01-01", "2001-01-05"))
    events = pd.DataFrame({"start": pd.to_datetime(["2001-01-02 10:00", "2001-01-02 15:00", "2001-01-04 01:00"])})
    table = rolling_occurrence_counts(valid, events, "start", window_days=3)
    assert table.index.strftime("%Y-%m-%d").tolist() == ["2001-01-03", "2001-01-04", "2001-01-05"]
    assert table["n_events_prev3d"].tolist() == [2.0, 3.0, 1.0]
    assert table["n_valid_prev3d"].tolist() == [3.0, 3.0, 3.0]


def test_type_shares_counts_each_type_most_frequent_first_and_leaves_out_an_incomplete_event():
    """Four complete events (2 rain, 1 surge, 1 compound) and one with a missing value give shares 0.5, 0.25 and 0.25.

    Class: the counts, their order and the dropped incomplete row. Killed by: counting the incomplete event, or
    ordering the types other than by count.
    """
    summary = pd.DataFrame(
        {
            "event_type": ["surge", "rain", "compound", "rain", "rain"],
            "depth": [1.0, 2.0, 3.0, 4.0, None],
        }
    )
    shares = type_shares(summary)
    assert shares["event_type"].tolist()[0] == "rain"
    assert dict(zip(shares["event_type"], shares["count"], strict=True)) == {"rain": 2, "surge": 1, "compound": 1}
    assert shares["share"].tolist() == [0.5, 0.25, 0.25]


def test_type_shares_refuses_a_summary_with_no_complete_event():
    """A summary whose every event has a missing value is refused rather than dividing by zero.

    Class: the empty count. Killed by: returning a frame of NaN shares.
    """
    with pytest.raises(ValueError, match="no event"):
        type_shares(pd.DataFrame({"event_type": ["rain"], "depth": [None]}))


def test_monthly_occurrence_counts_each_type_in_each_month_with_events_and_holds_zeros_elsewhere():
    """Events in months 2, 2, 7 and 7 give two rows, with the types in the order compound, surge, rain and zeros where none.

    Class: the month axis and the zero fill. Killed by: listing all twelve months, or dropping a month that one
    type has no event in.
    """
    events = _events(
        ("rain", "2001-02-03 00:00"),
        ("surge", "2002-02-04 00:00"),
        ("rain", "2001-07-05 00:00"),
        ("compound", "2003-07-06 00:00"),
    )
    table = monthly_occurrence(events)
    assert table.index.tolist() == [2, 7]
    assert table.columns.tolist() == ["compound", "surge", "rain"]
    assert table.values.tolist() == [[0, 1, 1], [1, 0, 1]]
