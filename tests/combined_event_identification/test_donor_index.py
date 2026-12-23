"""Tests of the observed donor index of DR-8: `observed_donor_index.json` published beside `event_set.json`."""

from __future__ import annotations

import hashlib
import json
from pathlib import Path

import pytest

from multidriver_swg.combined_event_identification.event_set import (
    DONOR_INDEX_FILE,
    DonorEvent,
    DonorIndex,
    EventSetDocument,
    EventSetError,
    EventSetEvent,
    publish_donor_index,
    read_donor_index,
    write_event_set,
)


def _event_set(tmp_path: Path, record: str | None = "record-7") -> Path:
    document = EventSetDocument(
        events=(
            EventSetEvent("rain-1", "rain", {"depth_1h": 12.5}),
            EventSetEvent("surge-1", "surge", {"peak": 1.25}),
            EventSetEvent("both-1", "combined", {"rain_depth_1h": 3.0, "surge_peak": 0.5}),
            EventSetEvent("both-2", "combined", {"surge_peak": 0.5, "rain_depth_1h": None}),
        ),
        record=record,
    )
    path = tmp_path / "event_set.json"
    write_event_set(path, document)
    return path


def test_published_index_carries_dataset_digest_events_and_roles(tmp_path: Path) -> None:
    event_set = _event_set(tmp_path)
    written = publish_donor_index(event_set)

    assert written == tmp_path / DONOR_INDEX_FILE
    assert DONOR_INDEX_FILE == "observed_donor_index.json"
    raw = json.loads(written.read_text(encoding="utf-8"))
    assert raw["observed_event_dataset_id"] == "record-7"
    assert raw["event_set_digest"] == hashlib.sha256(event_set.read_bytes()).hexdigest()
    assert {row["id"]: row["roles"] for row in raw["events"]} == {
        "rain-1": ["rain"],
        "surge-1": ["surge"],
        "both-1": ["rain", "surge"],
        "both-2": ["rain", "surge"],
    }


def test_index_round_trips_and_digest_tracks_the_event_set(tmp_path: Path) -> None:
    event_set = _event_set(tmp_path)
    first = read_donor_index(publish_donor_index(event_set))
    assert first.events[2] == DonorEvent("both-1", ("rain", "surge"))

    write_event_set(event_set, EventSetDocument(events=(EventSetEvent("rain-9", "rain", {}),), record="record-7"))
    second = read_donor_index(publish_donor_index(event_set))
    assert second.event_set_digest != first.event_set_digest
    assert [event.identifier for event in second.events] == ["rain-9"]


def test_event_set_without_a_record_is_refused(tmp_path: Path) -> None:
    with pytest.raises(EventSetError, match="record"):
        publish_donor_index(_event_set(tmp_path, record=None))
    assert not (tmp_path / DONOR_INDEX_FILE).exists()


def test_donor_values_refuse_bad_roles_and_duplicates() -> None:
    with pytest.raises(EventSetError):
        DonorEvent("a", ())
    with pytest.raises(EventSetError):
        DonorEvent("a", ("rain", "rain"))
    with pytest.raises(EventSetError):
        DonorEvent("a", ("wind",))
    row = DonorEvent("a", ("rain",))
    with pytest.raises(EventSetError, match="repeats"):
        DonorIndex("record-7", "abc", (row, row))


def test_reader_refuses_wrong_schema_and_missing_fields(tmp_path: Path) -> None:
    path = tmp_path / DONOR_INDEX_FILE
    for text in ("", "[]", json.dumps({"schema": 2, "events": []}), json.dumps({"schema": 1})):
        path.write_text(text, encoding="utf-8")
        with pytest.raises(EventSetError):
            read_donor_index(path)
    path.write_text(json.dumps({"schema": 1, "events": []}), encoding="utf-8")
    with pytest.raises(EventSetError, match="observed_event_dataset_id"):
        read_donor_index(path)
    with pytest.raises(EventSetError):
        read_donor_index(tmp_path / "absent.json")
