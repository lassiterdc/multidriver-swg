"""Tests of the event set document: the one writer and the one reader of `event_set.json`.

Every document below is invented in the form the run writes one: events with an id, a class and statistics, the two
tables candidate fitting reads beside them, and the record sections of DR-3.
"""

from __future__ import annotations

import json
import math
from pathlib import Path
from typing import Any

import pytest

from multidriver_swg.combined_event_identification.event_set import (
    EventSetDocument,
    EventSetError,
    EventSetEvent,
    read_event_set,
    write_event_set,
)


def _document() -> EventSetDocument:
    return EventSetDocument(
        events=(
            EventSetEvent(
                identifier="rain-1",
                event_class="rain",
                statistics={"depth_1h": 12.5, "depth_6h": None},
                start="2000-01-01T00:00",
                end="2000-01-01T06:00",
                product="mrms",
            ),
            EventSetEvent(identifier="surge-1", event_class="surge", statistics={"peak": 1.25}),
        ),
        guaranteed_lower_bounds={"rain": {"depth_1h": 0.0}},
        quantizers={"rain": {"depth_1h": {"step": 0.1, "origin": 0.0}}},
        record="record-7",
        fits=("rain.depth_1h.gamma.none",),
        method={"rain": {"name": "pot", "side": "upper"}},
        criterion={"rain": {"pairs": [{"statistic": "depth_1h", "duration": 1, "threshold": 5.0}]}},
        separations={"rain": {"separation": 6, "inactive_level": 0.0}},
        missing_data={"rain-1": {"measure": 0.0}},
        omitted_depth={"rain-1": {"6": 0.0}},
        rate={"rain": {"rate": 2.0, "band": [1.0, 3.0]}},
        predicates={"observed": {"rain": 5.0}},
        commensurability={"result": "commensurable"},
    )


def _raw(**changes: Any) -> dict[str, Any]:
    document: dict[str, Any] = {
        "schema": 1,
        "events": [{"id": "a", "class": "rain", "statistics": {"x": 1.0}}],
    }
    document.update(changes)
    return document


def _file(tmp_path: Path, content: Any) -> Path:
    path = tmp_path / "event_set.json"
    path.write_text(content if isinstance(content, str) else json.dumps(content), encoding="utf-8")
    return path


def test_a_written_document_reads_back_equal_with_bounds_and_quantizers_kept(tmp_path: Path) -> None:
    path = tmp_path / "event_set.json"
    document = _document()
    write_event_set(path, document)
    read = read_event_set(path)
    assert read == document
    assert read.guaranteed_lower_bounds == {"rain": {"depth_1h": 0.0}}
    assert read.quantizers == {"rain": {"depth_1h": {"step": 0.1, "origin": 0.0}}}
    assert read.events[0].statistics["depth_6h"] is None


def test_the_written_file_states_schema_1_and_every_record_section_even_when_empty(tmp_path: Path) -> None:
    path = tmp_path / "event_set.json"
    write_event_set(path, EventSetDocument(events=()))
    written = json.loads(path.read_text(encoding="utf-8"))
    assert written["schema"] == 1
    assert written["events"] == []
    assert written["fits"] == []
    for name in (
        "guaranteed_lower_bounds",
        "quantizers",
        "method",
        "criterion",
        "separations",
        "missing_data",
        "omitted_depth",
        "rate",
        "predicates",
        "commensurability",
    ):
        assert written[name] == {}
    assert "record" in written
    assert read_event_set(path) == EventSetDocument(events=())


def test_a_document_without_schema_or_sections_reads_with_empty_sections(tmp_path: Path) -> None:
    read = read_event_set(_file(tmp_path, {"events": [{"id": "a", "class": "rain", "statistics": {}}]}))
    assert [event.identifier for event in read.events] == ["a"]
    assert read.guaranteed_lower_bounds == {} and read.quantizers == {} and read.fits == ()
    assert read.record is None


def test_a_duplicate_id_is_refused_naming_the_id_on_read_and_on_construction(tmp_path: Path) -> None:
    event = {"id": "a", "class": "rain", "statistics": {}}
    with pytest.raises(EventSetError, match="'a'.*more than once"):
        read_event_set(_file(tmp_path, _raw(events=[event, dict(event, **{"class": "surge"})])))
    with pytest.raises(EventSetError, match="more than once"):
        EventSetDocument(events=[event, event])  # type: ignore[arg-type]


def test_a_missing_events_list_is_refused_naming_events(tmp_path: Path) -> None:
    for content in ({"schema": 1}, {"events": {}}, {"events": "a"}, [1, 2]):
        with pytest.raises(EventSetError, match="'events' list"):
            read_event_set(_file(tmp_path, content))


def test_an_event_with_no_class_or_no_id_is_refused_naming_the_field(tmp_path: Path) -> None:
    with pytest.raises(EventSetError, match="class"):
        read_event_set(_file(tmp_path, _raw(events=[{"id": "a", "statistics": {}}])))
    with pytest.raises(EventSetError, match="id"):
        read_event_set(_file(tmp_path, _raw(events=[{"class": "rain", "statistics": {}}])))
    with pytest.raises(EventSetError, match="class"):
        read_event_set(_file(tmp_path, _raw(events=[{"id": "a", "class": "", "statistics": {}}])))
    with pytest.raises(EventSetError, match="statistics"):
        read_event_set(_file(tmp_path, _raw(events=[{"id": "a", "class": "rain"}])))
    with pytest.raises(EventSetError, match="statistics"):
        read_event_set(_file(tmp_path, _raw(events=[{"id": "a", "class": "rain", "statistics": []}])))
    with pytest.raises(EventSetError, match="event_set event 0"):
        read_event_set(_file(tmp_path, _raw(events=["a"])))


def test_a_zero_byte_or_unreadable_file_is_refused_not_read_as_an_empty_event_set(tmp_path: Path) -> None:
    with pytest.raises(EventSetError, match="JSON"):
        read_event_set(_file(tmp_path, ""))
    with pytest.raises(EventSetError, match="JSON"):
        read_event_set(_file(tmp_path, "{not json"))
    with pytest.raises(EventSetError, match="cannot be read"):
        read_event_set(tmp_path / "absent.json")


def test_a_schema_other_than_1_is_refused(tmp_path: Path) -> None:
    for schema in (2, "1", True, None):
        with pytest.raises(EventSetError, match="schema"):
            read_event_set(_file(tmp_path, _raw(schema=schema)))
    with pytest.raises(EventSetError, match="schema"):
        EventSetDocument(events=(), schema=2)


def test_a_non_object_table_or_record_section_is_refused_naming_it(tmp_path: Path) -> None:
    for name in ("guaranteed_lower_bounds", "quantizers", "method", "commensurability", "rate"):
        with pytest.raises(EventSetError, match=name):
            read_event_set(_file(tmp_path, _raw(**{name: [1]})))
    with pytest.raises(EventSetError, match="fits"):
        read_event_set(_file(tmp_path, _raw(fits="rain.x.gamma.none")))
    with pytest.raises(EventSetError, match="record"):
        read_event_set(_file(tmp_path, _raw(record=3)))


def test_a_statistic_that_is_not_a_finite_number_or_null_is_refused(tmp_path: Path) -> None:
    for value in ("1.0", True, [1.0]):
        with pytest.raises(EventSetError, match="'x'"):
            read_event_set(_file(tmp_path, _raw(events=[{"id": "a", "class": "rain", "statistics": {"x": value}}])))
    with pytest.raises(EventSetError, match="finite"):
        read_event_set(_file(tmp_path, '{"events": [{"id": "a", "class": "rain", "statistics": {"x": Infinity}}]}'))


def test_a_nan_statistic_is_read_as_absent_and_an_integer_as_a_float(tmp_path: Path) -> None:
    read = read_event_set(
        _file(tmp_path, '{"events": [{"id": "a", "class": "rain", "statistics": {"x": NaN, "y": 2}}]}')
    )
    statistics = read.events[0].statistics
    assert statistics["x"] is None
    assert statistics["y"] == 2.0 and isinstance(statistics["y"], float)


def test_the_writer_refuses_a_value_json_cannot_hold_and_leaves_the_file_untouched(tmp_path: Path) -> None:
    path = tmp_path / "event_set.json"
    write_event_set(path, _document())
    before = path.read_text(encoding="utf-8")
    with pytest.raises(EventSetError, match="JSON"):
        write_event_set(path, EventSetDocument(events=(), method={"rain": {"threshold": math.inf}}))
    with pytest.raises(EventSetError, match="JSON"):
        write_event_set(path, EventSetDocument(events=(), rate={"rain": object()}))
    with pytest.raises(EventSetError, match="EventSetDocument"):
        write_event_set(path, {"events": []})  # type: ignore[arg-type]
    assert path.read_text(encoding="utf-8") == before


def test_an_event_statistic_is_never_infinite_and_nan_is_absent() -> None:
    with pytest.raises(EventSetError, match="finite"):
        EventSetEvent(identifier="a", event_class="rain", statistics={"x": math.inf})
    assert EventSetEvent(identifier="a", event_class="rain", statistics={"x": math.nan}).statistics["x"] is None


def test_the_document_is_frozen_and_its_collections_are_read_only() -> None:
    document = _document()
    with pytest.raises(AttributeError):
        document.record = "other"  # type: ignore[misc]
    with pytest.raises(TypeError):
        document.guaranteed_lower_bounds["rain"] = {}  # type: ignore[index]
    with pytest.raises(TypeError):
        document.events[0].statistics["depth_1h"] = 1.0  # type: ignore[index]
    assert isinstance(document.events, tuple)


def test_a_document_built_from_event_objects_in_json_form_equals_one_built_from_event_values() -> None:
    from_objects = EventSetDocument(
        events=[{"id": "a", "class": "rain", "statistics": {"x": 1}, "start": "s", "end": "e", "product": "p"}]  # type: ignore[arg-type]
    )
    from_values = EventSetDocument(events=(EventSetEvent("a", "rain", {"x": 1.0}, start="s", end="e", product="p"),))
    assert from_objects == from_values
