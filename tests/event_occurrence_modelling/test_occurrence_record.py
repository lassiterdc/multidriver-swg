"""Tests of the occurrence record: its writer, its reader, its rate and the rate pair.

Every record below is invented. Each expectation is stated from the definition: the writer refuses a record that
disagrees with itself or with the configured years, the reader returns what the writer wrote, and a type's rate is its
total over the year count.
"""

from __future__ import annotations

import json

import pandas as pd
import pytest

from multidriver_swg.dispatch import SideSelection, function_for
from multidriver_swg.event_occurrence_modelling import (
    OccurrenceRecord,
    OccurrenceRecordError,
    rate,
    read_occurrence_record,
    write_occurrence_record,
)

RATE_PAIR = "event-occurrence-modelling.event-rate"
TYPES = ("rain", "surge", "compound")


def _observed(counts: list[tuple[int, int, int]], year_start="07-01", limit=7, covered_days=None) -> OccurrenceRecord:
    """An observed record of one row per count triple (rain, surge, compound), one year each from 2001 on."""
    frame = pd.DataFrame(counts, columns=list(TYPES))
    frame["any"] = frame[list(TYPES)].sum(axis=1)
    frame["first_day"] = pd.to_datetime([f"{2001 + i}-07-01" for i in range(len(frame))])
    frame["uncovered_days"] = list(range(len(frame)))
    frame["uncovered_rainfall_days"] = [i + 1 for i in range(len(frame))]
    frame["uncovered_water_level_days"] = [0] * len(frame)
    days = 365 * len(frame) if covered_days is None else covered_days
    return OccurrenceRecord(
        "observed", frame, len(frame), year_start=year_start, missing_day_limit=limit, covered_days=days
    )


def _simulated(counts: list[tuple[int, int, int]], source_years: list, **fields) -> OccurrenceRecord:
    """A simulated record of one row per count triple, each tagged with its source year (None for none)."""
    frame = pd.DataFrame(counts, columns=list(TYPES))
    frame["any"] = frame[list(TYPES)].sum(axis=1)
    frame["source_year"] = pd.array(source_years, dtype="Int64")
    return OccurrenceRecord("simulated", frame, len(frame), observed_year_count=3, distinct_count_vectors=2, **fields)


def test_the_writer_refuses_a_year_count_that_differs_from_the_rows_naming_both(tmp_path):
    """A record claiming 4 years over a frame of 3 rows is refused, naming 4 and 3.

    Class: the year count against the frame. Killed by: writing the record without comparing the two.
    """
    record = _observed([(1, 0, 0), (0, 1, 0), (0, 0, 1)])
    bad = OccurrenceRecord(record.kind, record.counts, 4, year_start="07-01", missing_day_limit=7, covered_days=1)
    with pytest.raises(OccurrenceRecordError, match=r"(?s)(?=.*\b4\b)(?=.*\b3\b)"):
        write_occurrence_record(bad, tmp_path / "record.json")
    assert not (tmp_path / "record.json").exists()


def test_the_writer_refuses_an_observed_record_with_no_row_naming_its_own_year_start_and_limit(tmp_path):
    """An observed record built with year start `07-01` and limit 7 that holds no year is refused, naming both values.

    Class: a record whose every year exceeds the limit. Killed by: writing an empty observed record, or naming a
    year start and limit other than the record's own.
    """
    empty = _observed([])
    with pytest.raises(OccurrenceRecordError) as caught:
        write_occurrence_record(empty, tmp_path / "record.json")
    assert "07-01" in str(caught.value) and "7" in str(caught.value)


def test_the_writer_refuses_a_simulated_record_that_differs_from_the_configured_years_naming_both(tmp_path):
    """999 simulated years against 1,000 configured are refused, naming both counts.

    Class: the synthetic-year count. Killed by: ignoring `synthetic_years`.
    """
    record = _simulated([(0, 0, 0)] * 999, [None] * 999)
    with pytest.raises(OccurrenceRecordError, match=r"(?s)(?=.*\b999\b)(?=.*1000)"):
        write_occurrence_record(record, tmp_path / "record.json", synthetic_years=1000)


def test_a_simulated_record_of_1000_years_with_event_free_years_is_written_with_1000_rows(tmp_path):
    """Event-free years are rows: 1,000 years of which most hold no event are written as 1,000 rows.

    Class: zero-count rows. Killed by: dropping rows whose counts are zero.
    """
    counts = [(1, 0, 1) if i % 100 == 0 else (0, 0, 0) for i in range(1000)]
    record = _simulated(counts, [None] * 1000)
    write_occurrence_record(record, tmp_path / "record.json", synthetic_years=1000)
    document = json.loads((tmp_path / "record.json").read_text(encoding="utf-8"))
    assert len(document["rows"]) == 1000 and document["year_count"] == 1000
    assert sum(1 for row in document["rows"] if row["any"] == 0) == 990
    assert read_occurrence_record(tmp_path / "record.json").year_count == 1000


def test_every_rate_of_a_record_with_record_years_and_no_event_is_zero():
    """Record years without a single event give a rate of zero for each type, not a missing rate.

    Class: the empty-event record. Killed by: dividing by the number of events, or returning None.
    """
    record = _observed([(0, 0, 0)] * 3)
    assert [rate(record, kind) for kind in TYPES] == [0.0, 0.0, 0.0]


def test_the_reader_returns_an_observed_record_equal_to_the_one_written(tmp_path):
    """An observed record round-trips, its year start, missing-day limit and covered days included.

    Class: the observed form. Killed by: dropping `covered_days`, `year_start` or `missing_day_limit` on write or read.
    """
    record = _observed([(2, 0, 1), (0, 1, 0), (1, 1, 1)], year_start="07-01", limit=7, covered_days=1050)
    path = tmp_path / "observed.json"
    write_occurrence_record(record, path)
    read = read_occurrence_record(path)
    assert read == record
    assert (read.year_start, read.missing_day_limit, read.covered_days) == ("07-01", 7, 1050)
    assert read.counts["first_day"].tolist() == record.counts["first_day"].tolist()


def test_the_reader_returns_a_simulated_record_equal_to_the_one_written_with_null_source_years(tmp_path):
    """A simulated record round-trips with a source year for a drawn row and a null for a row that has none.

    Class: the simulated form. Killed by: writing a missing source year as 0.
    """
    record = _simulated([(1, 0, 0), (0, 2, 1)], [2, None])
    path = tmp_path / "simulated.json"
    write_occurrence_record(record, path, synthetic_years=2)
    read = read_occurrence_record(path)
    assert read == record
    assert read.counts["source_year"].isna().tolist() == [False, True]
    assert (read.observed_year_count, read.distinct_count_vectors) == (3, 2)


def test_records_differing_in_a_count_or_a_field_are_not_equal():
    """Records differing in one count or one field are not equal.

    Class: the equality the round trip relies on. Killed by: an equality that compares only the year count.
    """
    base = _observed([(1, 0, 0), (0, 1, 0)])
    changed_count = _observed([(1, 0, 0), (0, 2, 0)])
    changed_limit = _observed([(1, 0, 0), (0, 1, 0)], limit=8)
    assert base != changed_count and base != changed_limit and base == _observed([(1, 0, 0), (0, 1, 0)])


def _document(tmp_path, mutate) -> OccurrenceRecordError:
    """The refusal the reader raises for a written observed record after `mutate` has changed its document."""
    path = tmp_path / "record.json"
    write_occurrence_record(_observed([(1, 0, 0), (0, 1, 0)]), path)
    document = json.loads(path.read_text(encoding="utf-8"))
    mutate(document)
    path.write_text(json.dumps(document), encoding="utf-8")
    with pytest.raises(OccurrenceRecordError) as caught:
        read_occurrence_record(path)
    return caught.value


@pytest.mark.parametrize(
    ("field", "mutate"),
    [
        ("kind", lambda d: d.update(kind="forecast")),
        ("year_count", lambda d: d.update(year_count="2")),
        ("rows", lambda d: d.update(rows={})),
        ("rows[1].rain", lambda d: d["rows"][1].update(rain=1.5)),
        ("rows[0].any", lambda d: d["rows"][0].update(any=7)),
        ("rows[0].first_day", lambda d: d["rows"][0].update(first_day="July 1st")),
        ("rows[0].uncovered_days", lambda d: d["rows"][0].pop("uncovered_days")),
        ("missing_day_limit", lambda d: d.update(missing_day_limit="seven")),
    ],
)
def test_the_reader_refuses_a_file_outside_the_form_naming_the_field(tmp_path, field, mutate):
    """A file with a wrong kind, a text year count, a fractional count, a wrong sum or a missing column names that field.

    Class: each field of the form. Killed by: a reader that builds a record from whatever the file holds.
    """
    assert field in str(_document(tmp_path, mutate))


def test_the_reader_refuses_a_file_that_is_not_json(tmp_path):
    """A text file is refused with the record's own error, not a decoder's."""
    path = tmp_path / "record.json"
    path.write_text("not json", encoding="utf-8")
    with pytest.raises(OccurrenceRecordError):
        read_occurrence_record(path)


def test_a_rate_is_the_types_total_over_the_year_count_and_no_one_rate_covers_all_types():
    """The rate of each type is its total over the year count; a name that is not one of the three types is refused.

    Class: the three types, `any` and an unknown name. Killed by: dividing by covered days, or accepting `any`.
    """
    record = _observed([(3, 0, 1), (1, 2, 0), (2, 1, 0), (0, 1, 2)])
    assert rate(record, "rain") == 6 / 4 and rate(record, "surge") == 4 / 4 and rate(record, "compound") == 3 / 4
    for name in ("any", "flood"):
        with pytest.raises(OccurrenceRecordError, match=name):
            rate(record, name)


def test_the_rate_of_a_record_with_no_year_is_refused():
    """A record of zero years has no rate."""
    with pytest.raises(OccurrenceRecordError):
        rate(_observed([]), "rain")


def test_the_pre_refactor_rate_divides_by_the_covered_days_over_365_where_the_current_rate_divides_by_the_years():
    """On a record whose years are not all fully covered the two sides differ, and on a fully covered one they agree.

    The pre-refactor side is fetched through the dispatcher. Class: the pair `event-occurrence-modelling.event-rate`.
    Killed by: registering the current function as both sides.
    """
    legacy = function_for(RATE_PAIR, SideSelection(default_side="pre_refactor"))
    current = function_for(RATE_PAIR, SideSelection(default_side="current"))
    assert current is rate and legacy is not rate
    short = _observed([(2, 0, 0)] * 4, covered_days=4 * 365 - 73)  # a fifth of one year uncovered, in total
    assert current(short, "rain") == 8 / 4
    assert legacy(short, "rain") == 8 / ((4 * 365 - 73) / 365)
    assert legacy(short, "rain") != current(short, "rain")
    full = _observed([(2, 0, 0)] * 4, covered_days=4 * 365)
    assert legacy(full, "rain") == current(full, "rain")


def test_the_pre_refactor_rate_refuses_a_record_without_covered_days():
    """A record that carries no covered days has no covered-day rate."""
    legacy = function_for(RATE_PAIR, SideSelection(default_side="pre_refactor"))
    record = OccurrenceRecord("observed", _observed([(1, 0, 0)]).counts, 1)
    with pytest.raises(OccurrenceRecordError):
        legacy(record, "rain")
