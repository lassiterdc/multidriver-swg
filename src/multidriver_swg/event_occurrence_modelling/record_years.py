"""The record years of an observed calendar: which years the record covers well enough to count events in.

A record year runs from a year start, written `MM-DD`, to the day before the next one, and it is a record year when
its uncovered days number fewer than a limit. This module is the only place that counts a year's uncovered days; every
other reader of those counts takes them from the frame `record_years` returns.

The calendar is a daily boolean frame with the columns `covered` (the joint calendar of observed-record-assembly),
`rainfall` and `water_level`, each `True` on a day the record holds data. A day outside the calendar's span is
uncovered, so a partial first or last year counts its days beyond the span as uncovered.

Not established: that a calendar with a gap inside its span is dense by day; a day the index does not list is read as
uncovered, which is the same reading as a day listed with `False`.
"""

from __future__ import annotations

import datetime
import re

import pandas as pd

FIRST_DAY = "first_day"
LAST_DAY = "last_day"
UNCOVERED_DAYS = "uncovered_days"
UNCOVERED_RAINFALL_DAYS = "uncovered_rainfall_days"
UNCOVERED_WATER_LEVEL_DAYS = "uncovered_water_level_days"
CALENDAR_COLUMNS = ("covered", "rainfall", "water_level")
YEAR_COLUMNS = (FIRST_DAY, LAST_DAY, UNCOVERED_DAYS, UNCOVERED_RAINFALL_DAYS, UNCOVERED_WATER_LEVEL_DAYS)

_MONTH_DAY = re.compile(r"(\d{2})-(\d{2})")
_COUNTED = {
    UNCOVERED_DAYS: "covered",
    UNCOVERED_RAINFALL_DAYS: "rainfall",
    UNCOVERED_WATER_LEVEL_DAYS: "water_level",
}


def parse_year_start(year_start: str) -> tuple[int, int]:
    """The month and day of a year start written `MM-DD`, refusing a month-day that does not exist and `02-29`.

    `02-29` is refused because a year that starts on it has no start in a common year; the value is named in the
    refusal, whatever its fault.
    """
    match = _MONTH_DAY.fullmatch(year_start) if isinstance(year_start, str) else None
    if match is None:
        raise ValueError(f"year start {year_start!r} is not a month-day written MM-DD")
    month, day = int(match.group(1)), int(match.group(2))
    try:
        datetime.date(2001, month, day)  # 2001 is a common year, so 02-29 is refused with every other missing day
    except ValueError:
        raise ValueError(f"year start {year_start!r} is not a month-day that every year has") from None
    return month, day


def record_years(calendar: pd.DataFrame, year_start: str, missing_day_limit: int) -> pd.DataFrame:
    """One row per record year: its first and last day and its uncovered days in total, for rainfall and for water level.

    `calendar` is a daily boolean frame with the columns `covered`, `rainfall` and `water_level`; `year_start` is
    `MM-DD`; `missing_day_limit` is a positive whole number. Years run from the year start holding the calendar's first
    day to the year holding its last, and a year is kept when its total uncovered days (`covered` false, or the day
    outside the calendar's span) are fewer than the limit. The frame has a fresh integer index and the columns
    `first_day`, `last_day`, `uncovered_days`, `uncovered_rainfall_days` and `uncovered_water_level_days`.
    """
    month, day = parse_year_start(year_start)
    if isinstance(missing_day_limit, bool) or not isinstance(missing_day_limit, int) or missing_day_limit <= 0:
        raise ValueError(f"missing day limit {missing_day_limit!r} is not a positive whole number")
    absent = [column for column in CALENDAR_COLUMNS if column not in calendar.columns]
    if absent:
        raise ValueError(f"the calendar holds no column {', '.join(absent)}")
    if calendar.empty:
        raise ValueError("the calendar holds no day")

    first, last = calendar.index.min().normalize(), calendar.index.max().normalize()
    first_year = first.year - ((first.month, first.day) < (month, day))
    last_year = last.year - ((last.month, last.day) < (month, day))
    span = pd.date_range(
        pd.Timestamp(first_year, month, day), pd.Timestamp(last_year + 1, month, day) - pd.Timedelta(days=1)
    )
    covered = (
        calendar.loc[:, list(CALENDAR_COLUMNS)]
        .astype(bool)
        .set_axis(calendar.index.normalize())
        .reindex(span, fill_value=False)
    )
    year_of = span.year - ((span.month * 100 + span.day) < (month * 100 + day))
    uncovered = (~covered).groupby(year_of).sum()

    years = pd.DataFrame(index=uncovered.index)
    years[FIRST_DAY] = [pd.Timestamp(year, month, day) for year in years.index]
    years[LAST_DAY] = [pd.Timestamp(year + 1, month, day) - pd.Timedelta(days=1) for year in years.index]
    for name, column in _COUNTED.items():
        years[name] = uncovered[column].astype(int)
    return years[years[UNCOVERED_DAYS] < missing_day_limit].reset_index(drop=True)
