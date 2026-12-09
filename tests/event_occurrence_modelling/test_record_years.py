"""Tests of `record_years`: which years of a calendar are record years, and the census that no other module counts them.

Every calendar below is invented. The expected counts come from a day-by-day reading of the definition (a year runs
from a year start to the day before the next, a day outside the calendar's span is uncovered, a year is a record year
when its uncovered days are fewer than the limit), not from the function under test.
"""

from __future__ import annotations

import ast
import datetime
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

import multidriver_swg
from multidriver_swg.event_occurrence_modelling import record_years
from multidriver_swg.event_occurrence_modelling.record_years import (
    FIRST_DAY,
    LAST_DAY,
    UNCOVERED_DAYS,
    UNCOVERED_RAINFALL_DAYS,
    UNCOVERED_WATER_LEVEL_DAYS,
)

SOURCE_ROOT = Path(multidriver_swg.__file__).parent
RECORD_YEARS_MODULE = SOURCE_ROOT / "event_occurrence_modelling" / "record_years.py"


def _calendar(first: str, last: str, rainfall_gaps: tuple[str, ...] = (), water_level_gaps: tuple[str, ...] = ()):
    """A daily calendar over `first` to `last`, each day covered but the listed days; `covered` is both sources at once."""
    days = pd.date_range(first, last, freq="D")
    rainfall = pd.Series(True, index=days)
    water_level = pd.Series(True, index=days)
    rainfall[pd.DatetimeIndex(rainfall_gaps)] = False
    water_level[pd.DatetimeIndex(water_level_gaps)] = False
    return pd.DataFrame({"covered": rainfall & water_level, "rainfall": rainfall, "water_level": water_level})


def _by_day(calendar: pd.DataFrame, year_start: str, limit: int) -> list[tuple]:
    """The record years of `calendar` read one day at a time: (first day, last day, three uncovered counts) per year."""
    month, day = (int(part) for part in year_start.split("-"))
    first, last = calendar.index.min().date(), calendar.index.max().date()
    year = first.year - ((first.month, first.day) < (month, day))
    rows = []
    while datetime.date(year, month, day) <= last:
        begin = datetime.date(year, month, day)
        end = datetime.date(year + 1, month, day) - datetime.timedelta(days=1)
        counts = [0, 0, 0]
        cursor = begin
        while cursor <= end:
            stamp = pd.Timestamp(cursor)
            inside = stamp in calendar.index
            for position, column in enumerate(("covered", "rainfall", "water_level")):
                counts[position] += 0 if inside and bool(calendar.loc[stamp, column]) else 1
            cursor += datetime.timedelta(days=1)
        if counts[0] < limit:
            rows.append((pd.Timestamp(begin), pd.Timestamp(end), *counts))
        year += 1
    return rows


def _as_rows(years: pd.DataFrame) -> list[tuple]:
    return [
        (r[FIRST_DAY], r[LAST_DAY], r[UNCOVERED_DAYS], r[UNCOVERED_RAINFALL_DAYS], r[UNCOVERED_WATER_LEVEL_DAYS])
        for _, r in years.iterrows()
    ]


def test_record_years_are_the_years_with_fewer_uncovered_days_than_the_limit():
    """A partial first year, a partial last year and a year at the limit: only the years under the limit remain.

    2019 starts four days after its year start (4 uncovered), 2020 has five rainfall-only gaps and two water-level-only
    gaps on other days (7 uncovered in total), 2021 has exactly ten uncovered days (the limit, so not a record year) and
    2022 ends three days before its last day (3 uncovered).

    Class: the filter is strictly fewer than the limit. Killed by: keeping years at the limit, or dropping partial years.
    """
    rainfall_gaps = tuple(f"2020-03-{d:02d}" for d in range(1, 6))
    water_level_gaps = ("2020-09-10", "2020-09-11")
    at_limit = tuple(f"2021-05-{d:02d}" for d in range(1, 11))
    calendar = _calendar("2019-01-05", "2022-12-28", rainfall_gaps + at_limit, water_level_gaps)
    years = record_years(calendar, "01-01", 10)
    assert list(years.columns) == [
        FIRST_DAY,
        LAST_DAY,
        UNCOVERED_DAYS,
        UNCOVERED_RAINFALL_DAYS,
        UNCOVERED_WATER_LEVEL_DAYS,
    ]
    assert _as_rows(years) == [
        (pd.Timestamp("2019-01-01"), pd.Timestamp("2019-12-31"), 4, 4, 4),
        (pd.Timestamp("2020-01-01"), pd.Timestamp("2020-12-31"), 7, 5, 2),
        (pd.Timestamp("2022-01-01"), pd.Timestamp("2022-12-31"), 3, 3, 3),
    ]


def test_a_year_at_the_limit_is_not_a_record_year_and_one_day_less_is():
    """Lowering the uncovered days of the same year by one day moves it across the limit.

    Class: the limit boundary. Killed by: an inclusive comparison.
    """
    gaps = tuple(f"2021-05-{d:02d}" for d in range(1, 8))
    calendar = _calendar("2021-01-01", "2021-12-31", gaps)
    assert len(record_years(calendar, "01-01", 7)) == 0
    assert len(record_years(calendar, "01-01", 8)) == 1


@pytest.mark.parametrize("year_start", ["01-01", "07-01", "03-01", "12-31", "02-28"])
def test_record_years_match_a_day_by_day_reading_on_a_random_calendar(year_start):
    """Years across leap days and mid-year starts, with random gaps in each source, equal the day-by-day expectation.

    Class: every year start of the form, a calendar spanning leap and common years. Killed by: counting a year as 365
    days, or starting the first year at the calendar's first day instead of the year start before it.
    """
    rng = np.random.default_rng(20241208)
    calendar = _calendar("2018-05-17", "2023-03-09")
    for column in ("rainfall", "water_level"):
        calendar[column] = rng.random(len(calendar)) > 0.01
    calendar["covered"] = calendar["rainfall"] & calendar["water_level"]
    limit = 20
    years = record_years(calendar, year_start, limit)
    assert len(years) > 0
    assert _as_rows(years) == _by_day(calendar, year_start, limit)


def test_a_leap_year_runs_to_the_day_before_the_next_year_start():
    """A year holding a 29 February ends on the day before the next year start, 366 days after its own start.

    Class: leap years. Killed by: ending each year 364 days after its start.
    """
    years = record_years(_calendar("2020-01-01", "2021-12-31"), "01-01", 1)
    assert years[LAST_DAY].tolist() == [pd.Timestamp("2020-12-31"), pd.Timestamp("2021-12-31")]
    assert years[UNCOVERED_DAYS].tolist() == [0, 0]


@pytest.mark.parametrize("value", ["02-29", "13-01", "04-31", "1-1", "2020-01-01", "00-10"])
def test_a_year_start_that_is_not_a_month_day_every_year_has_is_refused_naming_it(value):
    """`02-29`, a month that does not exist, a day that does not exist and text outside the form are refused by value.

    Class: the year-start form. Killed by: accepting `02-29` as a valid month-day.
    """
    with pytest.raises(ValueError, match=value):
        record_years(_calendar("2020-01-01", "2020-12-31"), value, 5)


@pytest.mark.parametrize("limit", [0, -3, 2.5, True])
def test_a_limit_that_is_not_a_positive_whole_number_is_refused_naming_it(limit):
    """A zero, negative, fractional or boolean limit is refused, naming the value."""
    with pytest.raises(ValueError, match=repr(limit)):
        record_years(_calendar("2020-01-01", "2020-12-31"), "01-01", limit)


def test_a_calendar_missing_a_column_is_refused_naming_it():
    """The calendar must hold `covered`, `rainfall` and `water_level`."""
    with pytest.raises(ValueError, match="water_level"):
        record_years(_calendar("2020-01-01", "2020-12-31").drop(columns="water_level"), "01-01", 5)


# ---- the census: no module other than record_years.py counts a year's uncovered days ----

_COLUMN_NAMES = {UNCOVERED_DAYS, UNCOVERED_RAINFALL_DAYS, UNCOVERED_WATER_LEVEL_DAYS}


def _computes_uncovered_days(source: str) -> bool:
    """Whether a module's source binds an uncovered-day count: a name or parameter containing `uncovered`, or a column name.

    A module binds a count by assigning to, defining or naming a keyword of a name that contains `uncovered`, or by
    writing one of the three column names `record_years` returns as a string. Importing or reading the names is not
    binding, so a module that carries the counts by their constants passes.
    """
    for node in ast.walk(ast.parse(source)):
        if isinstance(node, ast.Name) and isinstance(node.ctx, ast.Store) and "uncovered" in node.id.lower():
            return True
        if isinstance(node, ast.FunctionDef | ast.AsyncFunctionDef) and "uncovered" in node.name.lower():
            return True
        if isinstance(node, ast.arg | ast.keyword) and "uncovered" in (getattr(node, "arg", None) or "").lower():
            return True
        if isinstance(node, ast.Constant) and node.value in _COLUMN_NAMES:
            return True
    return False


def test_the_census_flags_a_module_that_binds_uncovered_day_counts():
    """The census reads a violating source as a violation, so a clean tree is not clean for want of looking.

    Class: the census's own sensitivity. Killed by: a census that flags nothing.
    """
    assert _computes_uncovered_days("uncovered = (~calendar['covered']).sum()")
    assert _computes_uncovered_days("def n_uncovered_days(calendar): ...")
    assert _computes_uncovered_days("frame['uncovered_rainfall_days'] = 0")
    assert not _computes_uncovered_days("from m import UNCOVERED_DAYS\ncolumns = (UNCOVERED_DAYS,)")
    assert _computes_uncovered_days(RECORD_YEARS_MODULE.read_text(encoding="utf-8"))


def test_no_module_of_the_package_but_record_years_counts_a_years_uncovered_days():
    """A census of the toolkit's source finds no other module that binds a year's uncovered days.

    Class: every module under `src/multidriver_swg`. Not established: a count written under a name that avoids
    `uncovered` and the three column names, which a syntactic census cannot see.
    """
    offenders = sorted(
        path.relative_to(SOURCE_ROOT).as_posix()
        for path in SOURCE_ROOT.rglob("*.py")
        if path != RECORD_YEARS_MODULE and _computes_uncovered_days(path.read_text(encoding="utf-8"))
    )
    assert offenders == []
