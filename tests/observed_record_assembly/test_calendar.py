"""Tests of the covered-day calendars, the two legacy forms registered beside them, and the rejected-period coverage.

Every table below is invented; none reads real data. The tests state what a covered day is and what each legacy form
does differently, so they hold under any implementation of the same definitions.
"""

from __future__ import annotations

import numpy as np
import pandas as pd
import pytest
from matplotlib.figure import Figure

from multidriver_swg import dispatch, pairs
from multidriver_swg.observed_record_assembly import (
    RejectedPeriod,
    joint_calendar,
    joint_calendar_by_rainfall_union,
    product_calendar,
    product_calendar_by_index_presence,
    rejected_period_coverage,
    rejected_period_figure,
    rejected_periods_all_figure,
)

PRODUCT_PAIR = "observed-record-assembly.product-calendar"
JOINT_PAIR = "observed-record-assembly.joint-calendar"


def _table(rows: dict[str, list]) -> pd.DataFrame:
    """A table of readings whose index is the keys of `rows`, one list of column values per time stamp."""
    stamps = pd.DatetimeIndex(list(rows))
    columns = list(zip(*rows.values(), strict=True))
    return pd.DataFrame({f"c{i}": list(column) for i, column in enumerate(columns)}, index=stamps)


def _calendar(first: str, flags: list[bool]) -> pd.Series:
    """A dense daily calendar starting on `first` holding `flags`."""
    return pd.Series(flags, index=pd.date_range(first, periods=len(flags), freq="D"), name="covered")


def test_a_day_is_covered_when_a_row_of_it_holds_every_value_column_and_the_span_is_dense():
    """Days with a full reading are covered, a day inside the span with no row is not, and the span is dense by day.

    Class: NEW CAPABILITY -- the per-product calendar. Second correct implementation: grouping rows by calendar date
    instead of normalising the index.
    """
    values = _table({"2020-01-01 03:00": [1.0, 2.0], "2020-01-01 09:00": [3.0, 4.0], "2020-01-04 12:00": [5.0, 6.0]})
    calendar = product_calendar(values, ("c0", "c1"))
    assert list(calendar.index) == list(pd.date_range("2020-01-01", "2020-01-04", freq="D"))
    assert calendar.tolist() == [True, False, False, True]
    assert calendar.dtype == bool and calendar.name == "covered"


def test_one_full_row_covers_a_day_whatever_its_other_rows_hold():
    """A day holding one full reading and one row of missing values is covered.

    Class: a day with several rows of which some are empty. Killed by: requiring every row of a day to hold a reading.
    """
    values = _table({"2020-01-01 00:00": [np.nan, np.nan], "2020-01-01 06:00": [1.0, 2.0]})
    assert product_calendar(values, ("c0", "c1")).tolist() == [True]


def test_a_day_whose_only_rows_hold_missing_values_is_not_covered():
    """A row of missing values is not a reading, so a day made of them is not covered.

    Class: NEW CAPABILITY -- the definition on readings, where the legacy form reads the index. Killed by: reading the
    index only.
    """
    values = _table({"2020-01-01 00:00": [1.0], "2020-01-02 00:00": [np.nan], "2020-01-03 00:00": [3.0]})
    assert product_calendar(values, ("c0",)).tolist() == [True, False, True]


def test_a_row_missing_one_of_the_value_columns_is_not_a_reading():
    """A water-level-like row with a level and no surge does not cover its day, though another column is present.

    Class: a product with several value columns, one of them missing on a row. Killed by: any-column instead of
    every-column.
    """
    values = _table({"2020-01-01 00:00": [1.0, 2.0], "2020-01-02 00:00": [1.0, np.nan]})
    assert product_calendar(values, ("c0", "c1")).tolist() == [True, False]


def test_a_column_the_caller_leaves_out_is_not_read():
    """A status column, left out of `value_columns`, can hold anything without changing the calendar.

    Class: a column outside `value_columns` holding missing values. Killed by: reading every column of the table.
    """
    values = _table({"2020-01-01 00:00": [1.0, np.nan], "2020-01-02 00:00": [2.0, np.nan]})
    assert product_calendar(values, ("c0",)).tolist() == [True, True]


def test_a_leading_day_of_missing_values_starts_the_span_uncovered():
    """The span begins at the first row's day even when that day holds no reading, and that day is not covered.

    Class: the probe the legacy forms disagree on, a delivered first day holding only a missing value. Killed by:
    starting the span at the first reading.
    """
    values = _table({"2020-01-01 00:00": [np.nan], "2020-01-02 00:00": [2.0], "2020-01-03 00:00": [3.0]})
    calendar = product_calendar(values, ("c0",))
    assert calendar.index[0] == pd.Timestamp("2020-01-01")
    assert calendar.tolist() == [False, True, True]


@pytest.mark.parametrize(
    ("values", "columns"),
    [
        (pd.DataFrame({"c0": []}, index=pd.DatetimeIndex([])), ("c0",)),
        (_table({"2020-01-01 00:00": [1.0]}), ()),
        (_table({"2020-01-01 00:00": [1.0]}), ("missing",)),
    ],
    ids=["no rows", "no value column named", "unknown column"],
)
@pytest.mark.parametrize("function", [product_calendar, product_calendar_by_index_presence])
def test_a_calendar_that_cannot_be_decided_is_refused_on_both_sides(function, values, columns):
    """A table with no rows, a call naming no value column, and a call naming a column the table lacks are refused.

    Class: the three inputs for which no calendar exists. Killed by: returning an empty or all-covered calendar.
    """
    with pytest.raises(ValueError):
        function(values, columns)


def test_the_legacy_form_counts_a_row_of_missing_values_as_a_covered_day():
    """Index presence marks a day covered when it has any row, a row of missing values included.

    Class: the legacy predicate on a day of only missing values and on a leading missing day. Where it differs from the
    current side: exactly there.
    """
    values = _table({"2020-01-01 00:00": [np.nan], "2020-01-02 00:00": [np.nan], "2020-01-04 00:00": [4.0]})
    legacy = product_calendar_by_index_presence(values, ("c0",))
    assert legacy.tolist() == [True, True, False, True]
    assert product_calendar(values, ("c0",)).tolist() == [False, False, False, True]


def test_the_legacy_form_marks_a_day_with_no_row_not_covered_and_reads_only_the_index():
    """The legacy form leaves out the columns the caller names and still gives the current side's index and type.

    Class: a table every row of which holds readings, so both sides agree on the values. Second correct implementation:
    counting the days of the index without a groupby.
    """
    values = _table({"2020-01-01 00:00": [1.0, 1.0], "2020-01-03 12:00": [2.0, 2.0], "2020-01-03 18:00": [3.0, 3.0]})
    legacy = product_calendar_by_index_presence(values, ("c0", "c1"))
    current = product_calendar(values, ("c0", "c1"))
    pd.testing.assert_series_equal(legacy, current)
    assert legacy.tolist() == [True, False, True]


def test_the_legacy_form_counts_every_day_of_a_series_a_change_of_time_step_filled():
    """Index presence on a series resampled to a finer step marks every day of the span covered.

    Class: the legacy call after an upsampling that adds an empty row at every step. The calendar reads the series it is
    given, so what the caller did to it first is counted.
    """
    hourly = _table({"2020-01-01 00:00": [1.0], "2020-01-03 00:00": [3.0]})
    on_a_finer_step = hourly.resample("30min").asfreq()
    assert product_calendar_by_index_presence(on_a_finer_step, ("c0",)).tolist() == [True, True, True]
    assert product_calendar_by_index_presence(hourly, ("c0",)).tolist() == [True, False, True]


def test_a_joint_day_needs_a_rainfall_calendar_and_the_water_level_calendar():
    """A day is jointly covered when any rainfall calendar and the water-level calendar both cover it.

    Class: every combination of one of two rainfall calendars and the water level covering a day.
    """
    radar = _calendar("2020-01-01", [True, True, False, False])
    gridded = _calendar("2020-01-01", [False, True, True, False])
    water_level = _calendar("2020-01-01", [True, False, True, True])
    joint = joint_calendar({"radar": radar, "gridded": gridded}, water_level)
    assert joint.tolist() == [True, False, True, False]
    assert joint.dtype == bool and joint.name == "covered"


def test_a_joint_calendar_is_dense_over_the_union_of_the_spans_and_a_day_outside_a_span_is_not_covered():
    """Calendars with different spans give a joint calendar from the earliest first day to the latest last day.

    Class: a rainfall span that starts later than the water level's, a rainfall span that ends earlier, and a gap
    between two spans that no calendar reaches.
    """
    radar = _calendar("2020-01-02", [True, True])
    water_level = _calendar("2020-01-01", [True, True])
    wider = _calendar("2020-01-06", [True])
    joint = joint_calendar({"radar": radar}, water_level)
    assert list(joint.index) == list(pd.date_range("2020-01-01", "2020-01-03", freq="D"))
    assert joint.tolist() == [False, True, False]
    spread = joint_calendar({"radar": radar}, wider)
    assert list(spread.index) == list(pd.date_range("2020-01-02", "2020-01-06", freq="D"))
    assert not spread.any()


def test_a_single_rainfall_product_is_enough_and_none_is_refused():
    """One rainfall calendar decides the rainfall side alone; an empty mapping is refused on both sides.

    Class: a mapping of one calendar, and an empty mapping. Killed by: requiring two rainfall products.
    """
    radar = _calendar("2020-01-01", [True, False])
    water_level = _calendar("2020-01-01", [True, True])
    assert joint_calendar({"radar": radar}, water_level).tolist() == [True, False]
    for function in (joint_calendar, joint_calendar_by_rainfall_union):
        with pytest.raises(ValueError):
            function({}, water_level)


def test_the_legacy_joint_calendar_is_the_union_of_rainfall_days_joined_with_the_water_level_days():
    """The legacy form gives the current side's index and values on calendars it is handed.

    Class: calendars with different spans and a day only one rainfall calendar covers. Both forms take calendars, so they
    agree here; the legacy form differs from the current only in how its calendars were made.
    """
    radar = _calendar("2020-01-01", [True, False, True, False, False])
    gridded = _calendar("2020-01-02", [True, False, False])
    water_level = _calendar("2020-01-02", [True, True, True, True])
    rainfall = {"radar": radar, "gridded": gridded}
    legacy = joint_calendar_by_rainfall_union(rainfall, water_level)
    pd.testing.assert_series_equal(legacy, joint_calendar(rainfall, water_level))
    assert legacy.tolist() == [False, True, True, False, False]


def test_both_pairs_are_registered_and_a_selection_chooses_each_side():
    """Each calendar pair holds a current and a pre-refactor function, and `function_for` returns the one selected.

    Class: a run-wide pre-refactor selection and the default selection, for both pairs.
    """
    registry = pairs.registered_pairs()
    assert set(registry[PRODUCT_PAIR]) == set(registry[JOINT_PAIR]) == {"pre_refactor", "current"}
    legacy = dispatch.SideSelection(default_side="pre_refactor")
    assert dispatch.function_for(PRODUCT_PAIR, legacy) is product_calendar_by_index_presence
    assert dispatch.function_for(JOINT_PAIR, legacy) is joint_calendar_by_rainfall_union
    assert dispatch.function_for(PRODUCT_PAIR, dispatch.SideSelection()) is product_calendar
    assert dispatch.function_for(JOINT_PAIR, dispatch.SideSelection()) is joint_calendar


def _annual_counts() -> pd.DataFrame:
    """Four periods with 12, 9, 10 and 0 missing days."""
    return pd.DataFrame(
        {
            "n_missing": [12, 9, 10, 0],
            "begin_date": pd.to_datetime(["2012-01-01", "2013-01-01", "2014-01-01", "2015-01-01"]),
            "end_date": pd.to_datetime(["2012-01-10", "2013-01-10", "2014-01-10", "2015-01-10"]),
        }
    )


def test_rejected_periods_are_those_missing_at_least_the_threshold_and_their_valid_days_are_dense():
    """Periods missing at least 10 days are returned in row order, each with a dense valid-day series named `valid_date`.

    Class: a count below, at and above the threshold, and a zero count. Killed by: a strict comparison, or a sparse
    series.
    """
    valid = pd.DatetimeIndex(pd.to_datetime(["2012-01-02", "2012-01-03", "2012-01-09", "2014-01-05", "2013-01-04"]))
    periods = rejected_period_coverage(_annual_counts(), valid)
    assert [p.n_missing for p in periods] == [12, 10]
    first = periods[0]
    assert isinstance(first, RejectedPeriod)
    assert list(first.valid_days.index) == list(pd.date_range("2012-01-01", "2012-01-10", freq="D"))
    assert first.valid_days.tolist() == [False, True, True, False, False, False, False, False, True, False]
    assert first.valid_days.name == "valid_date" and first.valid_days.dtype == bool
    assert periods[1].valid_days.tolist() == [False] * 4 + [True] + [False] * 5


def test_the_threshold_is_a_parameter_and_a_valid_day_on_an_end_date_with_a_time_of_day_counts():
    """A lower threshold admits more periods, and a period ending at noon still includes the valid day of that date.

    Class: the threshold as an argument, and an end date carrying a time of day. Killed by: a fixed threshold, or
    comparing valid days with the end timestamp unnormalised.
    """
    counts = _annual_counts().iloc[[1]].assign(end_date=pd.Timestamp("2013-01-10 12:00"))
    valid = pd.DatetimeIndex(pd.to_datetime(["2013-01-10"]))
    assert rejected_period_coverage(counts, valid) == []
    (period,) = rejected_period_coverage(counts, valid, min_missing_days=9)
    assert period.valid_days.iloc[-1]


def test_a_rejected_period_figure_counts_valid_days_by_month_and_names_its_file():
    """The figure's bars are the valid days per month, its title names the period and its count, and no file is written.

    Class: a period crossing two months. The figure is returned unsaved with the legacy file name.
    """
    days = pd.date_range("2012-01-30", "2012-02-02", freq="D")
    period = RejectedPeriod(
        pd.Timestamp("2012-01-30"), pd.Timestamp("2012-02-02"), 12, pd.Series([True, False, True, True], index=days)
    )
    figure, name = rejected_period_figure(period)
    axes = figure.axes[0]
    assert isinstance(figure, Figure)
    assert [bar.get_height() for bar in axes.patches] == [1.0, 2.0]
    assert axes.get_title() == "Valid Date Observation Count by Month\n2012-01-30 to 2012-02-02 (n_missing = 12)"
    assert name == "rejected_time_periods_2012-01-30_to_2012-02-02.png"


def test_the_all_periods_figure_sums_every_period_by_month_and_refuses_none():
    """The all-periods figure adds the periods' valid days month by month; an empty list of periods is refused.

    Class: two periods sharing a month, and no period.
    """
    one = RejectedPeriod(
        pd.Timestamp("2012-01-01"),
        pd.Timestamp("2012-01-02"),
        10,
        pd.Series([True, True], index=pd.date_range("2012-01-01", periods=2)),
    )
    two = RejectedPeriod(
        pd.Timestamp("2013-01-01"),
        pd.Timestamp("2013-01-02"),
        10,
        pd.Series([True, False], index=pd.date_range("2013-01-01", periods=2)),
    )
    figure, name = rejected_periods_all_figure([one, two])
    axes = figure.axes[0]
    assert [bar.get_height() for bar in axes.patches] == [3.0]
    assert axes.get_title() == "Valid Date Observation Count by Month\nfor all rejected time periods"
    assert name == "rejected_time_periods_all.png"
    with pytest.raises(ValueError):
        rejected_periods_all_figure([])
