"""Tests of the source documents `combined_event_identification/source_documents.py` reads and writes.

`pre_selection.json`, `per_source_event_sets.json` and the merged fields of `observed_record.json` are the three forms this
system states. Each reader returns the stated form on a fixture, a candidates-phase and a selected-phase variable entry
included; the selected phase's criterion is written and read through the criterion document codec and evaluates equal on a
fixed vector; and a zero-byte file, an unknown schema, a missing field, an unknown phase and an irregular series grid are
refused naming the field.
"""

from __future__ import annotations

import copy
import datetime
import json
from pathlib import Path
from typing import Any

import pandas as pd
import pytest

from multidriver_swg.combined_event_identification import AllOf, AnyOf, Pair, StatisticKey, evaluate
from multidriver_swg.combined_event_identification.source_documents import (
    CandidateEntry,
    CombinedEventEntry,
    EventEntry,
    ObservedRecordMerged,
    PerSourceEventSets,
    SelectedEntry,
    SelectedPayload,
    SeriesDocument,
    SourceDocumentError,
    read_observed_record_merged,
    read_per_source_event_sets,
    read_pre_selection,
    write_per_source_event_sets,
)

TRAILING_24 = StatisticKey("trailing_mean", "24h")
PEAK = StatisticKey("peak")


def _write_json(path: Path, document: object) -> Path:
    """Write `document` as JSON at `path` and return the path."""
    path.write_text(json.dumps(document), encoding="utf-8")
    return path


def _series(unit: str = "mm/hr") -> dict[str, Any]:
    """One series document on a 1h grid with a missing step."""
    return {"start": "2020-01-01T00:00:00", "step": "1h", "unit": unit, "values": [0.0, 1.5, None, 2.0]}


def _pre_selection() -> dict[str, Any]:
    """A pre-selection document with two rain products and one water-level product."""
    return {
        "schema": 1,
        "rain": {"mrms": _series(), "gauge": _series()},
        "surge": {"noaa": _series("ft")},
        "covered_day_calendar": ["2020-01-02", "2020-01-01"],
        "rainfall_day_calendar": ["2020-01-02", "2020-01-01"],
        "water_level_day_calendar": ["2020-01-01"],
    }


def _event(identifier: str = "e1") -> dict[str, Any]:
    """One event document with a statistic vector holding a null."""
    return {
        "event": identifier,
        "start": "2020-01-01T00:00:00",
        "end": "2020-01-01T03:00:00",
        "statistics": {"trailing_mean@24h": 2.5, "peak": None},
    }


def _combined(product: bool = False) -> dict[str, Any]:
    """One combined event document, with a product where `product` is true."""
    document: dict[str, Any] = {
        "event": "c1",
        "type": "combined",
        "start": "2020-01-01T00:00:00",
        "end": "2020-01-02T00:00:00",
        "rain_events": ["e1"],
        "surge_events": ["s1"],
        "rain_statistics": {"peak": 4.0},
        "surge_statistics": {"peak": 3.0},
    }
    if product:
        document["product"] = "mrms"
    return document


_CRITERION = {
    "node": "any_of",
    "members": [
        {"node": "pair", "statistic": "trailing_mean", "duration": "24h", "threshold": 2.0, "source": "configured"},
        {
            "node": "all_of",
            "members": [
                {"node": "pair", "statistic": "peak", "duration": None, "threshold": 5.0, "source": "fitted"},
            ],
        },
    ],
}


def _per_source() -> dict[str, Any]:
    """A per-source document with one candidates entry and one selected entry carrying combined events."""
    return {
        "schema": 1,
        "rain": {
            "mrms": {"phase": "candidates", "floor": 0.5, "events": [_event()]},
            "gauge": {
                "phase": "selected",
                "criterion": copy.deepcopy(_CRITERION),
                "events": [_event("e2")],
                "combined_events": [_combined()],
            },
        },
        "surge": {"noaa": {"phase": "selected", "criterion": copy.deepcopy(_CRITERION), "events": []}},
    }


def _record() -> dict[str, Any]:
    """An observed record carrying both variables, so the merged events are present."""
    payload = {"criterion": copy.deepcopy(_CRITERION), "events": [_event()]}
    return {
        "schema": {"name": "observed-record", "version": 1},
        "assembled_candidates": {},
        "covered_day_calendar": ["2020-01-01"],
        "rain_series": _series(),
        "surge_series": _series("ft"),
        "selected_events": {"rain": copy.deepcopy(payload), "surge": copy.deepcopy(payload)},
        "merged_events": [_combined(product=True)],
    }


# --- pre_selection.json -----------------------------------------------------------------------------------------------


def test_pre_selection_reads_the_stated_form(tmp_path: Path) -> None:
    """Series read onto a regular grid with NaN at the null, and the calendar read sorted as dates."""
    document = read_pre_selection(_write_json(tmp_path / "pre_selection.json", _pre_selection()))

    assert set(document.rain) == {"mrms", "gauge"}
    assert set(document.surge) == {"noaa"}
    assert document.covered_day_calendar == (datetime.date(2020, 1, 1), datetime.date(2020, 1, 2))
    assert document.rainfall_day_calendar == (datetime.date(2020, 1, 1), datetime.date(2020, 1, 2))
    assert document.water_level_day_calendar == (datetime.date(2020, 1, 1),)
    series = document.rain["mrms"].to_series()
    assert list(series.index) == list(pd.date_range("2020-01-01", periods=4, freq="1h"))
    assert series.iloc[1] == 1.5
    assert pd.isna(series.iloc[2])
    assert document.surge["noaa"].unit == "ft"
    assert document.rain["mrms"].step == pd.Timedelta(hours=1)


def test_pre_selection_step_24h_is_a_regular_grid(tmp_path: Path) -> None:
    """A daily step stated as `24h` reads as one day."""
    body = _pre_selection()
    body["rain"]["mrms"]["step"] = "24h"

    document = read_pre_selection(_write_json(tmp_path / "p.json", body))

    assert document.rain["mrms"].step == pd.Timedelta(days=1)


@pytest.mark.parametrize("step", ["MS", "ME", "W", "YS", "0h", "-1h", "bogus", 3600, ""])
def test_pre_selection_irregular_or_invalid_step_is_refused_by_field(tmp_path: Path, step: object) -> None:
    """A variable-width offset, a non-positive or unparseable step and a non-text step are refused naming the step."""
    body = _pre_selection()
    body["rain"]["mrms"]["step"] = step

    with pytest.raises(SourceDocumentError, match=r"pre_selection\.rain\.mrms\.step"):
        read_pre_selection(_write_json(tmp_path / "p.json", body))


@pytest.mark.parametrize("values", ["1,2,3", {"a": 1}, 5])
def test_pre_selection_values_that_are_no_list_are_refused(tmp_path: Path, values: object) -> None:
    """A values field that is no list is refused naming `values`."""
    body = _pre_selection()
    body["surge"]["noaa"]["values"] = values

    with pytest.raises(SourceDocumentError, match=r"pre_selection\.surge\.noaa\.values"):
        read_pre_selection(_write_json(tmp_path / "p.json", body))


@pytest.mark.parametrize("entry", ["wet", True, [1.0], {"v": 1}])
def test_pre_selection_value_entry_that_is_no_number_is_refused_by_position(tmp_path: Path, entry: object) -> None:
    """A value that is text, boolean, list or object is refused naming its position."""
    body = _pre_selection()
    body["rain"]["gauge"]["values"] = [1.0, entry]

    with pytest.raises(SourceDocumentError, match=r"pre_selection\.rain\.gauge\.values\[1\]"):
        read_pre_selection(_write_json(tmp_path / "p.json", body))


def test_pre_selection_infinite_value_is_refused(tmp_path: Path) -> None:
    """An infinity is no value the record states."""
    path = tmp_path / "p.json"
    path.write_text(json.dumps(_pre_selection()).replace("1.5", "Infinity"), encoding="utf-8")

    with pytest.raises(SourceDocumentError, match=r"values\[1\]"):
        read_pre_selection(path)


@pytest.mark.parametrize("start", ["2020-01-01T00:00:00+00:00", "2020-01-01T00:00:00Z", "not a time", "", None, 5])
def test_pre_selection_start_must_be_a_naive_instant(tmp_path: Path, start: object) -> None:
    """An offset-aware, unparseable, empty or non-text start is refused naming `start`."""
    body = _pre_selection()
    body["rain"]["mrms"]["start"] = start

    with pytest.raises(SourceDocumentError, match=r"pre_selection\.rain\.mrms\.start"):
        read_pre_selection(_write_json(tmp_path / "p.json", body))


@pytest.mark.parametrize("field", ["start", "step", "unit", "values"])
def test_pre_selection_missing_series_field_is_refused_by_path(tmp_path: Path, field: str) -> None:
    """Each of the four series fields is required, and its absence names its dotted path."""
    body = _pre_selection()
    del body["rain"]["mrms"][field]

    with pytest.raises(SourceDocumentError, match=rf"pre_selection\.rain\.mrms\.{field} is absent"):
        read_pre_selection(_write_json(tmp_path / "p.json", body))


@pytest.mark.parametrize(
    "field",
    ["schema", "rain", "surge", "covered_day_calendar", "rainfall_day_calendar", "water_level_day_calendar"],
)
def test_pre_selection_missing_top_level_field_is_refused(tmp_path: Path, field: str) -> None:
    """A missing top-level field is refused naming it."""
    body = _pre_selection()
    del body[field]

    with pytest.raises(SourceDocumentError, match=rf"pre_selection\.{field} is absent"):
        read_pre_selection(_write_json(tmp_path / "p.json", body))


@pytest.mark.parametrize("schema", [2, 0, "1", True, None])
def test_pre_selection_unknown_schema_is_refused(tmp_path: Path, schema: object) -> None:
    """A schema other than the integer 1, a boolean included, is refused naming the field."""
    body = _pre_selection()
    body["schema"] = schema

    with pytest.raises(SourceDocumentError, match=r"pre_selection\.schema"):
        read_pre_selection(_write_json(tmp_path / "p.json", body))


@pytest.mark.parametrize(
    "calendar",
    [[], "2020-01-01", ["2020-01-01", "2020-01-01"], ["2020-1-1"], ["20200101"], [20200101], ["2020-01-01T00:00:00"]],
)
@pytest.mark.parametrize("field", ["covered_day_calendar", "rainfall_day_calendar", "water_level_day_calendar"])
def test_pre_selection_calendar_is_refused_unless_canonical_unique_dates(
    tmp_path: Path, calendar: object, field: str
) -> None:
    """An empty, non-list, duplicated, non-canonical or non-date calendar is refused naming the calendar."""
    body = _pre_selection()
    body[field] = calendar

    with pytest.raises(SourceDocumentError, match=rf"pre_selection\.{field}"):
        read_pre_selection(_write_json(tmp_path / "p.json", body))


def test_pre_selection_products_must_be_mappings_of_series(tmp_path: Path) -> None:
    """A product table that is no mapping, and a product that is no series object, are refused naming the product."""
    body = _pre_selection()
    body["rain"] = [1]
    with pytest.raises(SourceDocumentError, match=r"pre_selection\.rain"):
        read_pre_selection(_write_json(tmp_path / "a.json", body))
    body = _pre_selection()
    body["rain"]["mrms"] = 3
    with pytest.raises(SourceDocumentError, match=r"pre_selection\.rain\.mrms"):
        read_pre_selection(_write_json(tmp_path / "b.json", body))


def test_series_document_to_series_matches_a_hand_built_series() -> None:
    """The constructed series carries its start, step and NaN at None."""
    document = SeriesDocument(
        start=pd.Timestamp("2020-01-01"), step=pd.Timedelta(minutes=30), unit="ft", values=(1.0, None, 3)
    )

    pd.testing.assert_series_equal(
        document.to_series(),
        pd.Series([1.0, float("nan"), 3.0], index=pd.date_range("2020-01-01", periods=3, freq="30min"), dtype=float),
    )
    assert document.values == (1.0, None, 3.0)


# --- every reader: unreadable files -----------------------------------------------------------------------------------


@pytest.mark.parametrize("reader", [read_pre_selection, read_per_source_event_sets, read_observed_record_merged])
def test_zero_byte_file_is_refused_not_read_as_empty(tmp_path: Path, reader: Any) -> None:
    """A stub's zero-byte file is refused naming the file, never read as a document with no events."""
    path = tmp_path / "stub.json"
    path.write_bytes(b"")

    with pytest.raises(SourceDocumentError, match="stub.json"):
        reader(path)


@pytest.mark.parametrize("reader", [read_pre_selection, read_per_source_event_sets, read_observed_record_merged])
@pytest.mark.parametrize("text", ["{not json", "[]", "3", "null", '"text"'])
def test_non_object_or_non_json_file_is_refused(tmp_path: Path, reader: Any, text: str) -> None:
    """Text that is not JSON, and JSON that is no object, are refused."""
    path = tmp_path / "doc.json"
    path.write_text(text, encoding="utf-8")

    with pytest.raises(SourceDocumentError, match="doc.json"):
        reader(path)


@pytest.mark.parametrize("reader", [read_pre_selection, read_per_source_event_sets, read_observed_record_merged])
def test_absent_file_is_refused_as_this_modules_error(tmp_path: Path, reader: Any) -> None:
    """A path that does not exist raises the module's error, not a bare OSError."""
    with pytest.raises(SourceDocumentError, match="cannot be read"):
        reader(tmp_path / "absent.json")


# --- per_source_event_sets.json ---------------------------------------------------------------------------------------


def test_per_source_reads_both_phases(tmp_path: Path) -> None:
    """A candidates entry and a selected entry read to their frozen forms, the selected one with combined events."""
    document = read_per_source_event_sets(_write_json(tmp_path / "ps.json", _per_source()))

    candidates = document.rain["mrms"]
    assert isinstance(candidates, CandidateEntry)
    assert candidates.phase == "candidates"
    assert candidates.floor == 0.5
    assert candidates.events == (
        EventEntry(
            "e1",
            pd.Timestamp("2020-01-01T00:00:00"),
            pd.Timestamp("2020-01-01T03:00:00"),
            {"trailing_mean@24h": 2.5, "peak": None},
        ),
    )
    selected = document.rain["gauge"]
    assert isinstance(selected, SelectedEntry)
    assert selected.phase == "selected"
    assert selected.combined_events[0].event_type == "combined"
    assert selected.combined_events[0].product is None
    assert selected.combined_events[0].rain_events == ("e1",)
    surge = document.surge["noaa"]
    assert isinstance(surge, SelectedEntry)
    assert surge.events == ()
    assert surge.combined_events == ()


def test_per_source_selected_criterion_evaluates_equal_on_a_fixed_vector(tmp_path: Path) -> None:
    """The criterion written through the codec and read back selects the same events on the same vector."""
    original = AnyOf(
        (
            Pair(TRAILING_24, 2.0, "configured"),
            AllOf((Pair(PEAK, 5.0, "fitted"),)),
        )
    )
    path = tmp_path / "ps.json"
    write_per_source_event_sets(
        path, PerSourceEventSets(rain={"mrms": SelectedEntry(criterion=original, events=())}, surge={})
    )

    read_back = read_per_source_event_sets(path).rain["mrms"]

    assert isinstance(read_back, SelectedEntry)
    assert read_back.criterion == original
    for vector in (
        {TRAILING_24: 2.5, PEAK: 1.0},
        {TRAILING_24: 1.0, PEAK: 6.0},
        {TRAILING_24: 1.0, PEAK: 1.0},
        {TRAILING_24: None, PEAK: None},
    ):
        assert evaluate(read_back.criterion, vector) == evaluate(original, vector)


def test_per_source_write_then_read_is_equal_for_both_phases_and_all_event_kinds(tmp_path: Path) -> None:
    """A written document reads back equal, candidates, selected, combined events and null statistics included."""
    document = read_per_source_event_sets(_write_json(tmp_path / "ps.json", _per_source()))
    again = tmp_path / "again.json"

    write_per_source_event_sets(again, document)

    assert read_per_source_event_sets(again) == document
    text = again.read_text(encoding="utf-8")
    assert text.endswith("}\n")
    assert not text.endswith("\n\n")
    assert "NaN" not in text
    assert "Infinity" not in text
    written = json.loads(text)
    assert written["schema"] == 1
    assert list(written["rain"]["mrms"])[0] == "phase"
    assert written["rain"]["mrms"]["phase"] == "candidates"


def test_per_source_write_omits_combined_events_key_when_none(tmp_path: Path) -> None:
    """A selected entry with no combined events writes no `combined_events` key and a product-bearing one keeps it."""
    path = tmp_path / "ps.json"
    event = CombinedEventEntry(
        "c1",
        "rain",
        pd.Timestamp("2020-01-01"),
        pd.Timestamp("2020-01-02"),
        ("e1",),
        (),
        {"peak": 1.0},
        {},
        product="mrms",
    )
    criterion = Pair(PEAK, 1.0, "configured")
    write_per_source_event_sets(
        path,
        PerSourceEventSets(
            rain={
                "a": SelectedEntry(criterion=criterion, events=()),
                "b": SelectedEntry(criterion=criterion, events=(), combined_events=(event,)),
            },
            surge={},
        ),
    )

    written = json.loads(path.read_text(encoding="utf-8"))

    assert "combined_events" not in written["rain"]["a"]
    assert written["rain"]["b"]["combined_events"][0]["product"] == "mrms"
    assert read_per_source_event_sets(path).rain["b"].combined_events[0].product == "mrms"


@pytest.mark.parametrize("phase", ["candidate", "Selected", "", None, 1, "merged"])
def test_per_source_unknown_phase_is_refused_by_field(tmp_path: Path, phase: object) -> None:
    """A phase word outside `candidates` and `selected` is refused naming the phase field."""
    body = _per_source()
    body["rain"]["mrms"]["phase"] = phase

    with pytest.raises(SourceDocumentError, match=r"per_source_event_sets\.rain\.mrms\.phase"):
        read_per_source_event_sets(_write_json(tmp_path / "ps.json", body))


def test_per_source_missing_phase_is_refused(tmp_path: Path) -> None:
    """An entry with no phase is refused naming it."""
    body = _per_source()
    del body["rain"]["mrms"]["phase"]

    with pytest.raises(SourceDocumentError, match=r"per_source_event_sets\.rain\.mrms\.phase is absent"):
        read_per_source_event_sets(_write_json(tmp_path / "ps.json", body))


@pytest.mark.parametrize(
    ("variable", "product", "field"),
    [
        ("rain", "mrms", "floor"),
        ("rain", "mrms", "events"),
        ("rain", "gauge", "criterion"),
        ("rain", "gauge", "events"),
        ("surge", "noaa", "criterion"),
    ],
)
def test_per_source_missing_entry_field_is_refused_by_path(
    tmp_path: Path, variable: str, product: str, field: str
) -> None:
    """Each required field of each phase is refused when absent, naming the dotted path."""
    body = _per_source()
    del body[variable][product][field]

    with pytest.raises(SourceDocumentError, match=rf"per_source_event_sets\.{variable}\.{product}\.{field} is absent"):
        read_per_source_event_sets(_write_json(tmp_path / "ps.json", body))


@pytest.mark.parametrize("floor", [0, -1.0, None, "0.5", True])
def test_per_source_floor_must_be_positive_finite(tmp_path: Path, floor: object) -> None:
    """A floor that is zero, negative, null, text or boolean is refused naming the floor."""
    body = _per_source()
    body["rain"]["mrms"]["floor"] = floor

    with pytest.raises(SourceDocumentError, match=r"per_source_event_sets\.rain\.mrms\.floor"):
        read_per_source_event_sets(_write_json(tmp_path / "ps.json", body))


@pytest.mark.parametrize("schema", [2, None, True, "1"])
def test_per_source_unknown_schema_is_refused(tmp_path: Path, schema: object) -> None:
    """A schema other than 1 is refused naming the field."""
    body = _per_source()
    body["schema"] = schema

    with pytest.raises(SourceDocumentError, match=r"per_source_event_sets\.schema"):
        read_per_source_event_sets(_write_json(tmp_path / "ps.json", body))


@pytest.mark.parametrize("field", ["schema", "rain", "surge"])
def test_per_source_missing_top_level_field_is_refused(tmp_path: Path, field: str) -> None:
    """A missing top-level field is refused naming it."""
    body = _per_source()
    del body[field]

    with pytest.raises(SourceDocumentError, match=rf"per_source_event_sets\.{field} is absent"):
        read_per_source_event_sets(_write_json(tmp_path / "ps.json", body))


def test_per_source_candidates_entry_refuses_combined_events(tmp_path: Path) -> None:
    """Paired combined events on a candidates-phase entry are refused, while an empty list is tolerated."""
    body = _per_source()
    body["rain"]["mrms"]["combined_events"] = [_combined()]
    with pytest.raises(SourceDocumentError, match=r"rain\.mrms\.combined_events"):
        read_per_source_event_sets(_write_json(tmp_path / "a.json", body))
    body["rain"]["mrms"]["combined_events"] = []
    assert read_per_source_event_sets(_write_json(tmp_path / "b.json", body)).rain["mrms"].events


@pytest.mark.parametrize(
    ("mutate", "message"),
    [
        (lambda e: e.pop("event"), r"events\[0\]\.event is absent"),
        (lambda e: e.pop("start"), r"events\[0\]\.start is absent"),
        (lambda e: e.pop("end"), r"events\[0\]\.end is absent"),
        (lambda e: e.pop("statistics"), r"events\[0\]\.statistics is absent"),
        (lambda e: e.update(event=""), r"events\[0\]\.event"),
        (lambda e: e.update(start="garbage"), r"events\[0\]\.start"),
        (lambda e: e.update(end="2019-12-31T00:00:00"), r"ends at"),
        (lambda e: e.update(statistics=[1]), r"events\[0\]\.statistics"),
        (lambda e: e.update(statistics={"peak": "high"}), r"statistics\.peak"),
        (lambda e: e.update(statistics={"peak": True}), r"statistics\.peak"),
        (lambda e: e.update(statistics={"": 1.0}), r"statistic ''"),
    ],
)
def test_per_source_malformed_event_is_refused_by_position_and_field(tmp_path: Path, mutate: Any, message: str) -> None:
    """An event missing a field, or holding a value of another type, a backwards span or a bad statistic is refused."""
    body = _per_source()
    mutate(body["rain"]["mrms"]["events"][0])

    with pytest.raises(SourceDocumentError, match=message):
        read_per_source_event_sets(_write_json(tmp_path / "ps.json", body))


@pytest.mark.parametrize("events", ["e1", {"event": "e1"}, 3, None])
def test_per_source_events_that_are_no_list_are_refused(tmp_path: Path, events: object) -> None:
    """An events field that is no list is refused naming it."""
    body = _per_source()
    body["rain"]["mrms"]["events"] = events

    with pytest.raises(SourceDocumentError, match=r"rain\.mrms\.events"):
        read_per_source_event_sets(_write_json(tmp_path / "ps.json", body))


@pytest.mark.parametrize(
    ("mutate", "message"),
    [
        (lambda c: c.update(type="storm"), r"combined_events\[0\]\.type"),
        (lambda c: c.update(type=None), r"combined_events\[0\]\.type"),
        (lambda c: c.pop("type"), r"combined_events\[0\]\.type is absent"),
        (lambda c: c.pop("rain_events"), r"rain_events is absent"),
        (lambda c: c.pop("surge_statistics"), r"surge_statistics is absent"),
        (lambda c: c.update(rain_events=[], surge_events=[]), r"names no member"),
        (lambda c: c.update(rain_events="e1"), r"rain_events"),
        (lambda c: c.update(surge_events=[""]), r"surge_events\[0\]"),
        (lambda c: c.update(surge_events=[1]), r"surge_events\[0\]"),
        (lambda c: c.update(end="2019-01-01T00:00:00"), r"ends at"),
        (lambda c: c.update(rain_statistics={"peak": "x"}), r"rain_statistics\.peak"),
        (lambda c: c.update(product=""), r"combined_events\[0\]\.product"),
    ],
)
def test_per_source_malformed_combined_event_is_refused(tmp_path: Path, mutate: Any, message: str) -> None:
    """A combined event with an unknown type, a missing field, no member or a bad vector is refused by path."""
    body = _per_source()
    mutate(body["rain"]["gauge"]["combined_events"][0])

    with pytest.raises(SourceDocumentError, match=message):
        read_per_source_event_sets(_write_json(tmp_path / "ps.json", body))


@pytest.mark.parametrize("event_type", ["rain", "surge", "combined"])
def test_per_source_each_event_type_reads(tmp_path: Path, event_type: str) -> None:
    """The three closed event types each read."""
    body = _per_source()
    body["rain"]["gauge"]["combined_events"][0]["type"] = event_type

    document = read_per_source_event_sets(_write_json(tmp_path / "ps.json", body))

    assert document.rain["gauge"].combined_events[0].event_type == event_type


@pytest.mark.parametrize(
    "criterion",
    [
        {"node": "none_of", "members": []},
        {"node": "pair", "statistic": "trailing_mean", "duration": "24h", "threshold": 1.0},
        {"node": "any_of", "members": []},
        "any_of",
        None,
    ],
)
def test_per_source_bad_criterion_is_refused_as_this_modules_error(tmp_path: Path, criterion: object) -> None:
    """A criterion the codec refuses is re-raised as this module's error, naming the criterion's path."""
    body = _per_source()
    body["surge"]["noaa"]["criterion"] = criterion

    with pytest.raises(SourceDocumentError, match=r"per_source_event_sets\.surge\.noaa\.criterion"):
        read_per_source_event_sets(_write_json(tmp_path / "ps.json", body))


def test_per_source_empirical_threshold_source_is_refused_as_this_modules_error(tmp_path: Path) -> None:
    """The codec's refusal of an `empirical` source surfaces as this module's error, naming the source."""
    body = _per_source()
    body["surge"]["noaa"]["criterion"] = {
        "node": "pair",
        "statistic": "peak",
        "duration": None,
        "threshold": 1.0,
        "source": "empirical",
    }

    with pytest.raises(SourceDocumentError, match="empirical"):
        read_per_source_event_sets(_write_json(tmp_path / "ps.json", body))


def test_per_source_product_tables_must_be_mappings(tmp_path: Path) -> None:
    """A product table that is no mapping, and an entry that is no object, are refused naming the path."""
    body = _per_source()
    body["rain"] = []
    with pytest.raises(SourceDocumentError, match=r"per_source_event_sets\.rain"):
        read_per_source_event_sets(_write_json(tmp_path / "a.json", body))
    body = _per_source()
    body["rain"]["mrms"] = "candidates"
    with pytest.raises(SourceDocumentError, match=r"per_source_event_sets\.rain\.mrms"):
        read_per_source_event_sets(_write_json(tmp_path / "b.json", body))


def test_per_source_writer_refuses_a_value_that_is_no_document(tmp_path: Path) -> None:
    """The writer takes a `PerSourceEventSets` and nothing else, and writes no file on refusal."""
    path = tmp_path / "ps.json"

    with pytest.raises(SourceDocumentError, match="PerSourceEventSets"):
        write_per_source_event_sets(path, {"rain": {}, "surge": {}})  # type: ignore[arg-type]
    assert not path.exists()


def test_per_source_value_objects_refuse_bad_construction() -> None:
    """The frozen values refuse what the reader refuses when they are built directly."""
    stamp = pd.Timestamp("2020-01-01")
    with pytest.raises(SourceDocumentError):
        CandidateEntry(floor=float("nan"), events=())
    with pytest.raises(SourceDocumentError):
        CandidateEntry(floor=1.0, events=("e1",))  # type: ignore[arg-type]
    with pytest.raises(SourceDocumentError):
        SelectedEntry(criterion="peak>1", events=())  # type: ignore[arg-type]
    with pytest.raises(SourceDocumentError):
        EventEntry("e1", stamp, stamp - pd.Timedelta(hours=1), {})
    with pytest.raises(SourceDocumentError):
        EventEntry("e1", stamp.tz_localize("UTC"), stamp, {})
    with pytest.raises(SourceDocumentError):
        EventEntry("e1", stamp, stamp, {"peak": float("inf")})
    with pytest.raises(SourceDocumentError):
        PerSourceEventSets(rain={"": CandidateEntry(1.0, ())}, surge={})
    with pytest.raises(SourceDocumentError):
        PerSourceEventSets(rain={}, surge={}, schema=2)


def test_per_source_document_is_frozen_and_read_only(tmp_path: Path) -> None:
    """The product tables and statistic vectors are read-only, and the dataclasses reject attribute assignment."""
    document = read_per_source_event_sets(_write_json(tmp_path / "ps.json", _per_source()))

    with pytest.raises(TypeError):
        document.rain["new"] = document.rain["mrms"]  # type: ignore[index]
    with pytest.raises(TypeError):
        document.rain["mrms"].events[0].statistics["peak"] = 1.0  # type: ignore[index]
    with pytest.raises(AttributeError):
        document.rain = {}  # type: ignore[misc]


# --- observed_record.json ---------------------------------------------------------------------------------------------


def test_observed_record_reads_the_four_merged_fields(tmp_path: Path) -> None:
    """The merged series, the selected payloads and the product-bearing merged events read to their forms."""
    record = read_observed_record_merged(_write_json(tmp_path / "observed_record.json", _record()))

    assert isinstance(record, ObservedRecordMerged)
    assert record.rain_series.unit == "mm/hr"
    assert record.surge_series.unit == "ft"
    assert set(record.selected_events) == {"rain", "surge"}
    assert isinstance(record.selected_events["rain"], SelectedPayload)
    assert record.selected_events["rain"].events[0].event_id == "e1"
    assert record.selected_events["rain"].criterion == AnyOf(
        (Pair(TRAILING_24, 2.0, "configured"), AllOf((Pair(PEAK, 5.0, "fitted"),)))
    )
    assert record.merged_events is not None
    assert record.merged_events[0].product == "mrms"


def test_observed_record_one_variable_selected_needs_no_merged_events(tmp_path: Path) -> None:
    """A record whose rain method has a candidate phase carries one selected variable and may omit merged events."""
    body = _record()
    del body["selected_events"]["rain"]
    del body["merged_events"]

    record = read_observed_record_merged(_write_json(tmp_path / "r.json", body))

    assert set(record.selected_events) == {"surge"}
    assert record.merged_events is None


def test_observed_record_both_selected_without_merged_events_is_refused(tmp_path: Path) -> None:
    """Both variables in selected_events with no merged_events field is refused naming the field."""
    body = _record()
    del body["merged_events"]

    with pytest.raises(SourceDocumentError, match=r"observed_record\.merged_events is absent"):
        read_observed_record_merged(_write_json(tmp_path / "r.json", body))


def test_observed_record_merged_event_without_product_is_refused(tmp_path: Path) -> None:
    """A merged combined event carries its product, and its absence is refused naming the field."""
    body = _record()
    del body["merged_events"][0]["product"]

    with pytest.raises(SourceDocumentError, match=r"observed_record\.merged_events\[0\]\.product is absent"):
        read_observed_record_merged(_write_json(tmp_path / "r.json", body))


def test_observed_record_empty_merged_events_list_is_a_stated_field(tmp_path: Path) -> None:
    """An empty merged list satisfies the both-selected rule: the record states it and it holds no event."""
    body = _record()
    body["merged_events"] = []

    record = read_observed_record_merged(_write_json(tmp_path / "r.json", body))

    assert record.merged_events == ()


@pytest.mark.parametrize("field", ["schema", "rain_series", "surge_series", "selected_events"])
def test_observed_record_missing_field_is_refused_by_path(tmp_path: Path, field: str) -> None:
    """Each required merged field is refused naming its path when absent, so a stub is never a record with no events."""
    body = _record()
    del body[field]

    with pytest.raises(SourceDocumentError, match=rf"observed_record\.{field} is absent"):
        read_observed_record_merged(_write_json(tmp_path / "r.json", body))


@pytest.mark.parametrize(
    "schema",
    [
        1,
        "observed-record",
        None,
        {"name": "observed-record"},
        {"version": 1},
        {"name": "observed-record", "version": 2},
        {"name": "observed-record", "version": True},
        {"name": "observed-record", "version": "1"},
        {"name": "observed-record", "version": 1.0},
        {"name": "other-record", "version": 1},
        {"name": "observed-record", "version": 1, "extra": 1},
    ],
)
def test_observed_record_unknown_or_widened_schema_is_refused(tmp_path: Path, schema: object) -> None:
    """A schema that is not the closed `{name, version}` pair of the observed record is refused naming the field."""
    body = _record()
    body["schema"] = schema

    with pytest.raises(SourceDocumentError, match=r"observed_record\.schema"):
        read_observed_record_merged(_write_json(tmp_path / "r.json", body))


def test_observed_record_irregular_series_grid_is_refused_naming_the_field(tmp_path: Path) -> None:
    """An irregular grid in either merged series is refused naming that series' field."""
    body = _record()
    body["surge_series"]["step"] = "MS"
    with pytest.raises(SourceDocumentError, match=r"observed_record\.surge_series\.step"):
        read_observed_record_merged(_write_json(tmp_path / "a.json", body))
    body = _record()
    body["rain_series"]["values"] = "irregular"
    with pytest.raises(SourceDocumentError, match=r"observed_record\.rain_series\.values"):
        read_observed_record_merged(_write_json(tmp_path / "b.json", body))


@pytest.mark.parametrize("variable", ["wind", "", "Rain"])
def test_observed_record_unknown_selected_variable_is_refused(tmp_path: Path, variable: str) -> None:
    """A selected_events key outside `rain` and `surge` is refused naming it."""
    body = _record()
    body["selected_events"][variable] = body["selected_events"]["rain"]

    with pytest.raises(SourceDocumentError, match=r"selected_events names"):
        read_observed_record_merged(_write_json(tmp_path / "r.json", body))


@pytest.mark.parametrize("field", ["criterion", "events"])
def test_observed_record_selected_payload_missing_field_is_refused(tmp_path: Path, field: str) -> None:
    """A selected payload without its criterion or its events is refused naming the dotted path."""
    body = _record()
    del body["selected_events"]["surge"][field]

    with pytest.raises(SourceDocumentError, match=rf"observed_record\.selected_events\.surge\.{field} is absent"):
        read_observed_record_merged(_write_json(tmp_path / "r.json", body))


def test_observed_record_selected_events_that_is_no_mapping_is_refused(tmp_path: Path) -> None:
    """A selected_events field that is a list is refused naming it."""
    body = _record()
    body["selected_events"] = []

    with pytest.raises(SourceDocumentError, match=r"selected_events"):
        read_observed_record_merged(_write_json(tmp_path / "r.json", body))


@pytest.mark.parametrize("merged", [{"event": "c1"}, "c1", 3, None, [1], [{"event": "c1"}]])
def test_observed_record_merged_events_of_another_shape_are_refused(tmp_path: Path, merged: object) -> None:
    """A merged_events field that is no list of combined-event objects is refused naming it."""
    body = _record()
    body["merged_events"] = merged

    with pytest.raises(SourceDocumentError, match=r"observed_record\.merged_events"):
        read_observed_record_merged(_write_json(tmp_path / "r.json", body))


def test_observed_record_does_not_judge_the_fields_artifact_reads(tmp_path: Path) -> None:
    """The two fields `artifact.py` reads are not this reader's, so their content is not judged here."""
    body = _record()
    body["assembled_candidates"] = "anything"
    body["covered_day_calendar"] = "anything"
    body["unrelated"] = {"x": 1}

    assert read_observed_record_merged(_write_json(tmp_path / "r.json", body)).rain_series.unit == "mm/hr"


def test_observed_record_value_object_refuses_bad_construction() -> None:
    """`ObservedRecordMerged` refuses what the reader refuses when it is built directly."""
    series = SeriesDocument(pd.Timestamp("2020-01-01"), pd.Timedelta(hours=1), "mm/hr", (1.0,))
    payload = SelectedPayload(Pair(PEAK, 1.0, "configured"), ())
    both = {"rain": payload, "surge": payload}
    with pytest.raises(SourceDocumentError, match="merged_events is absent"):
        ObservedRecordMerged(series, series, both)
    with pytest.raises(SourceDocumentError, match="selected_events names"):
        ObservedRecordMerged(series, series, {"wind": payload})
    with pytest.raises(SourceDocumentError, match="rain_series"):
        ObservedRecordMerged("series", series, {})  # type: ignore[arg-type]
    unproduct = CombinedEventEntry(
        "c1", "rain", pd.Timestamp("2020-01-01"), pd.Timestamp("2020-01-02"), ("e",), (), {}, {}
    )
    with pytest.raises(SourceDocumentError, match="states no product"):
        ObservedRecordMerged(series, series, both, merged_events=(unproduct,))
