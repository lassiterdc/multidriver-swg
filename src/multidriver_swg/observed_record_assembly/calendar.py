"""The covered-day calendars of the observed record: which days each product, and the record as a whole, holds data on.

A calendar is a `pandas.Series` of booleans indexed by day, dense over a span: every day from the first to the last day
of the span is present, marked covered or not. This module holds the one definition of a covered day, so that every
computation of the assembly and every reader outside it reads a calendar from one function.

`product_calendar` is the calendar of one product as its adaptor delivers it, before any change of time step. A day is
covered when at least one row of that day holds a reading for every value column the caller names, so a water-level row
with a level and no surge is not a reading, and a day whose only rows hold missing values is not covered. A status
column states a property of a row and measures nothing, so the caller leaves it out of `value_columns`. The span runs
from the first to the last day on which the product holds a row.

`joint_calendar` combines the calendars of one or more rainfall products with the water-level calendar by one rule: a
day is jointly covered when at least one rainfall calendar and the water-level calendar cover it. A day outside a
calendar's span is not covered for it, and the result is dense over the union of every span given. Which rainfall
products a run passes is the caller's choice.

The legacy code computed a covered day twice, in two forms that this module keeps as the `pre_refactor` side of two
pairs. `product_calendar_by_index_presence` marks a day covered when the series has any row on it, a missing value
included, as `find_dates_with_data` of `_b2_event_selection.py` does; it reads only the index of the series it is
given, so it counts whatever its caller has done to the series first, including a change of time step that adds a row
to every day. `joint_calendar_by_rainfall_union` takes the days the rainfall calendars cover as a union and inner-joins
them with the water-level calendar's covered days, as `_b6_simulate_from_vincop.py` does with its day lists. Both sides
of a pair take the same arguments and return the same kind of calendar, so a run that selects either side receives the
same type.

`rejected_period_coverage` returns, for each period of an annual-count table whose missing-day count reaches a
threshold, the period's dense valid-day series; the two figures that chart those series are in `figures`.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass

import pandas as pd

from multidriver_swg.pairs import pair_side

__all__ = [
    "MIN_MISSING_DAYS",
    "RejectedPeriod",
    "joint_calendar",
    "joint_calendar_by_rainfall_union",
    "product_calendar",
    "product_calendar_by_index_presence",
    "rejected_period_coverage",
]

MIN_MISSING_DAYS = 10  # the legacy cell skips a period that misses fewer days than this, and charts every other


@pair_side(pair="observed-record-assembly.product-calendar", side="current")
def product_calendar(values: pd.DataFrame, value_columns: tuple[str, ...]) -> pd.Series:
    """The calendar of one delivered product: a day is covered when a row of it holds every value column not missing.

    `values` is the product's table as delivered, indexed by time stamp, and `value_columns` names the measured columns
    a reading must hold; a status column is left out. The result is dense by day from the first to the last day on which
    `values` holds a row, boolean, named `covered`. A table with no rows has no span and is refused, as is a table that
    lacks a named column or a call that names no column.
    """
    columns = _readable_columns(values, value_columns)
    if values.empty:
        raise ValueError("a product with no rows has no span, so it has no calendar")
    days = values.index.normalize()
    holds_reading = pd.Series(values.loc[:, columns].notna().all(axis=1).to_numpy(), index=days)
    covered_on_row_days = holds_reading.groupby(level=0).any()
    span = pd.date_range(days.min(), days.max(), freq="D")
    return covered_on_row_days.reindex(span, fill_value=False).rename("covered")


@pair_side(pair="observed-record-assembly.product-calendar", side="pre_refactor")
def product_calendar_by_index_presence(values: pd.DataFrame, value_columns: tuple[str, ...]) -> pd.Series:
    """The legacy calendar: a day is covered when `values` has a row on it, whether or not the row holds a reading.

    The span and the result are as `product_calendar` gives them. Only the index of `values` is read, so `value_columns`
    plays no part; it is accepted so both sides of the pair take the same arguments.
    """
    _readable_columns(values, value_columns)
    days_with_rows = pd.Series(pd.Series(values.index.date).unique())
    table = pd.DataFrame({"valid": True}, index=days_with_rows)
    every_day = pd.date_range(start=days_with_rows.min(), end=days_with_rows.max())
    return table.reindex(every_day, fill_value=False)["valid"].rename("covered")


@pair_side(pair="observed-record-assembly.joint-calendar", side="current")
def joint_calendar(rainfall: Mapping[str, pd.Series], water_level: pd.Series) -> pd.Series:
    """The days on which at least one rainfall calendar and the water-level calendar are both covered.

    `rainfall` maps each rainfall product's name to its calendar and holds at least one; `water_level` is the water-level
    calendar. The result is dense by day over the union of every span given, boolean, named `covered`; a day outside a
    calendar's span is not covered for that calendar.
    """
    _require_rainfall(rainfall)
    span = _union_span([*rainfall.values(), water_level])
    rain_covered = pd.concat([_over(calendar, span) for calendar in rainfall.values()], axis=1).any(axis=1)
    return (rain_covered & _over(water_level, span)).rename("covered")


@pair_side(pair="observed-record-assembly.joint-calendar", side="pre_refactor")
def joint_calendar_by_rainfall_union(rainfall: Mapping[str, pd.Series], water_level: pd.Series) -> pd.Series:
    """The legacy joint calendar: the union of the rainfall calendars' covered days, inner-joined with the water level's.

    A day belongs to the result when it is among the covered days of at least one rainfall calendar and among those of
    the water-level calendar; the result is spread over the span `joint_calendar` gives it.
    """
    _require_rainfall(rainfall)
    span = _union_span([*rainfall.values(), water_level])
    rain_days = pd.concat([pd.Series(data="rain", index=_covered_days(calendar)) for calendar in rainfall.values()])
    all_rain_days = pd.Series(data="rain", index=pd.Series(rain_days.index.unique().sort_values()))
    water_level_days = pd.Series(data="wlevel", index=_covered_days(water_level))
    valid_days = pd.concat([all_rain_days, water_level_days], join="inner", axis=1).index
    return pd.Series(span.isin(valid_days), index=span, name="covered")


@dataclass(frozen=True, eq=False)
class RejectedPeriod:
    """One period of the annual-count table that misses many days, with the valid days over it.

    `valid_days` is dense by day from `begin_date` to `end_date`, boolean, named `valid_date`: a day is `True` when the
    record holds data on it.
    """

    begin_date: pd.Timestamp
    end_date: pd.Timestamp
    n_missing: int
    valid_days: pd.Series


def rejected_period_coverage(
    annual_counts: pd.DataFrame, valid_days: pd.DatetimeIndex, min_missing_days: int = MIN_MISSING_DAYS
) -> list[RejectedPeriod]:
    """The valid days over each period of `annual_counts` whose `n_missing` is at least `min_missing_days`, in row order.

    `annual_counts` holds one row per period with the columns `begin_date`, `end_date` and `n_missing`, and `valid_days`
    is the index of the days the record holds data on. A day of a period is valid when it is in `valid_days`; the days of
    `valid_days` are compared as whole days, so a time of day on a period's end date does not exclude that day. A period
    with fewer missing days than the threshold is left out.
    """
    periods = []
    for _, row in annual_counts.iterrows():
        if row["n_missing"] < min_missing_days:
            continue
        every_day = pd.date_range(row["begin_date"], row["end_date"])
        in_period = valid_days[
            (valid_days >= row["begin_date"].normalize()) & (valid_days <= row["end_date"].normalize())
        ]
        valid_over_period = pd.Series(data=True, index=in_period, name="valid_date").reindex(
            every_day, fill_value=False
        )
        periods.append(RejectedPeriod(row["begin_date"], row["end_date"], row["n_missing"], valid_over_period))
    return periods


def _readable_columns(values: pd.DataFrame, value_columns: tuple[str, ...]) -> list[str]:
    """The named columns as a list, refusing a call that names none or names one `values` does not hold."""
    columns = list(value_columns)
    if not columns:
        raise ValueError("a calendar needs at least one value column to decide what a reading is")
    absent = [column for column in columns if column not in values.columns]
    if absent:
        raise ValueError(f"value columns {absent} are not columns of the table")
    return columns


def _require_rainfall(rainfall: Mapping[str, pd.Series]) -> None:
    """Refuse a joint calendar asked for with no rainfall calendar, since a covered day needs at least one."""
    if not rainfall:
        raise ValueError("a joint calendar needs at least one rainfall calendar")


def _union_span(calendars: list[pd.Series]) -> pd.DatetimeIndex:
    """Every day from the earliest first day to the latest last day of the calendars."""
    return pd.date_range(min(c.index.min() for c in calendars), max(c.index.max() for c in calendars), freq="D")


def _over(calendar: pd.Series, span: pd.DatetimeIndex) -> pd.Series:
    """`calendar` on every day of `span`, a day outside its own span being not covered."""
    return calendar.reindex(span, fill_value=False).astype(bool)


def _covered_days(calendar: pd.Series) -> pd.Series:
    """The days `calendar` marks covered, as a series of days."""
    return pd.Series(calendar.index[calendar.to_numpy(dtype=bool)])
