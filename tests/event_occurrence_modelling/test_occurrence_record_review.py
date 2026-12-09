"""Reviewer probes of the occurrence record's reader and the record years' calendar handling.

Each test states a property DR-2 or DR-3 or the acceptance criteria name; a failing test is a finding.
"""

from __future__ import annotations

import json

import pandas as pd
import pytest

from multidriver_swg.event_occurrence_modelling import (
    OccurrenceRecord,
    OccurrenceRecordError,
    read_occurrence_record,
    record_years,
    write_occurrence_record,
)


def _observed(n: int = 2) -> OccurrenceRecord:
    frame = pd.DataFrame({"rain": [1] * n, "surge": [0] * n, "compound": [0] * n})
    frame["any"] = 1
    frame["first_day"] = pd.to_datetime([f"{2001 + i}-07-01" for i in range(n)])
    frame["uncovered_days"] = 0
    frame["uncovered_rainfall_days"] = 0
    frame["uncovered_water_level_days"] = 0
    return OccurrenceRecord("observed", frame, n, year_start="07-01", missing_day_limit=7, covered_days=365 * n)


def _edited(tmp_path, mutate):
    path = tmp_path / "record.json"
    write_occurrence_record(_observed(), path)
    document = json.loads(path.read_text(encoding="utf-8"))
    mutate(document)
    path.write_text(json.dumps(document), encoding="utf-8")
    return path


def test_the_reader_refuses_a_file_whose_year_count_differs_from_its_rows(tmp_path):
    """DR-3: the writer refuses year count != rows, so a file with that disagreement is outside the form."""
    path = _edited(tmp_path, lambda d: d.update(year_count=5))
    with pytest.raises(OccurrenceRecordError, match="year_count"):
        read_occurrence_record(path)


def test_the_reader_refuses_a_year_start_that_is_not_a_month_day(tmp_path):
    """DR-2/DR-3: year_start is a month-day written MM-DD, and the record carries what it was built with."""
    path = _edited(tmp_path, lambda d: d.update(year_start="02-29"))
    with pytest.raises(OccurrenceRecordError, match="year_start"):
        read_occurrence_record(path)


def test_record_years_accepts_a_calendar_with_a_sub_daily_index():
    """The calendar is a daily frame, but a timestamped index with a time of day must not crash the reindex."""
    index = pd.DatetimeIndex(["2001-01-01 06:00", "2001-01-02 06:00", "2001-01-03 06:00"])
    calendar = pd.DataFrame(True, index=index, columns=["covered", "rainfall", "water_level"])
    years = record_years(calendar, "01-01", 400)
    assert years["uncovered_days"].tolist() == [362]
