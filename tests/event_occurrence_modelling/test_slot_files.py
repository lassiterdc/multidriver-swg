"""Tests of the slot table, candidate pool and rejected-draw files: their one writer and one reader.

Every table, pool and draw record below is invented. Each expectation is stated from the definition: a file read
back equals what was written, for a type with no slot too, and a repeated slot key, a missing column or field, and an
unknown event type are refused by name.
"""

from __future__ import annotations

import json

import pandas as pd
import pytest

from multidriver_swg.event_occurrence_modelling import (
    CandidatePool,
    OccurrenceRecord,
    RejectedDraws,
    SlotFileError,
    read_candidate_pools,
    read_rejected_draws,
    read_slot_table,
    slot_table,
    write_candidate_pools,
    write_rejected_draws,
    write_slot_table,
)

TYPES = ("rain", "surge", "combined")
STATISTICS = ("peak", "lag")


def _simulated(counts: list[tuple[int, int, int]]) -> OccurrenceRecord:
    """A simulated record of one row per count triple (rain, surge, combined), one year each."""
    frame = pd.DataFrame(counts, columns=list(TYPES))
    frame["any"] = frame[list(TYPES)].sum(axis=1)
    frame["source_year"] = pd.array([None] * len(frame), dtype="Int64")
    return OccurrenceRecord("simulated", frame, len(frame))


def _vectors(values: list[dict[str, float]]) -> pd.DataFrame:
    frame = pd.DataFrame(values, columns=list(STATISTICS))
    return frame.astype(dict.fromkeys(STATISTICS, float))


def _empty_vectors() -> pd.DataFrame:
    return pd.DataFrame(columns=list(STATISTICS), dtype=float)


def _write_document(path, document: object) -> None:
    path.write_text(json.dumps(document), encoding="utf-8")


def test_the_slot_table_reads_back_equal_for_a_type_with_no_slot(tmp_path):
    """Rain 2, surge 0 and combined 1 in year 0: the table round trips, and surge holds no row.

    Class: round trip. Killed by: dropping or inventing a type's rows when writing.
    """
    slots = slot_table(_simulated([(2, 0, 1)]))
    path = tmp_path / "event_slots.json"
    write_slot_table(slots, path)
    read_back = read_slot_table(path)
    assert read_back.equals(slots)
    assert "surge" not in set(read_back["event_type"])
    assert read_back.columns.tolist() == ["event_type", "year", "event_number"]


def test_an_empty_slot_table_reads_back_equal(tmp_path):
    """A record with no event yields an empty table that round trips with its three key columns.

    Class: empty input. Killed by: returning a frame without its columns when no row is written.
    """
    slots = slot_table(_simulated([(0, 0, 0)]))
    assert slots.empty
    path = tmp_path / "event_slots.json"
    write_slot_table(slots, path)
    read_back = read_slot_table(path)
    assert read_back.equals(slots)
    assert read_back.columns.tolist() == ["event_type", "year", "event_number"]


def test_candidate_pools_read_back_equal_including_a_type_with_no_slot(tmp_path):
    """Two pools, one holding vectors and one empty with its statistics: both read back equal to what was written.

    Class: round trip with an empty pool. Killed by: losing an empty pool's statistic columns when writing.
    """
    pools = {
        "rain": CandidatePool("rain", _vectors([{"peak": 1.5, "lag": 0.1}, {"peak": 2.5, "lag": 0.2}]), 5, 1, 2),
        "surge": CandidatePool("surge", _empty_vectors(), 0, 0, 0),
    }
    path = tmp_path / "candidate_pools.json"
    write_candidate_pools(pools, path)
    read_back = read_candidate_pools(path)
    assert list(read_back) == ["rain", "surge"]
    for event_type, written in pools.items():
        read = read_back[event_type]
        assert (read.event_type, read.drawn, read.invalid, read.other_type) == (
            written.event_type,
            written.drawn,
            written.invalid,
            written.other_type,
        )
        assert read.vectors.equals(written.vectors)


def test_a_pool_file_without_statistic_names_reads_its_columns_from_the_vectors(tmp_path):
    """A pool file that names no statistics takes them from its vector objects, as the published fixture does.

    Class: the file form without statistic names. Killed by: requiring the statistics list to be present.
    """
    path = tmp_path / "candidate_pools.json"
    _write_document(
        path,
        {
            "pools": {
                "rain": {
                    "drawn": 2,
                    "invalid": 0,
                    "other_type": 0,
                    "vectors": [{"peak": 1.5, "lag": 0.1}, {"peak": 2.5, "lag": 0.2}],
                }
            }
        },
    )
    pool = read_candidate_pools(path)["rain"]
    assert pool.vectors.equals(_vectors([{"peak": 1.5, "lag": 0.1}, {"peak": 2.5, "lag": 0.2}]))


def test_rejected_draws_read_back_equal_including_a_type_with_no_rejected_vector(tmp_path):
    """Per type the counts and the rejected vectors round trip, and a type with no rejected vector keeps its columns.

    Class: round trip with an empty rejected vector table. Killed by: losing the columns of an empty record.
    """
    rejected = {
        "rain": RejectedDraws(
            "rain",
            10,
            2,
            1,
            _vectors([{"peak": 3.0, "lag": 0.4}, {"peak": 4.0, "lag": 0.5}, {"peak": 5.0, "lag": 0.6}]),
        ),
        "combined": RejectedDraws("combined", 4, 0, 0, _empty_vectors()),
    }
    path = tmp_path / "rejected_draws.json"
    write_rejected_draws(rejected, path)
    read_back = read_rejected_draws(path)
    assert list(read_back) == ["rain", "combined"]
    for event_type, written in rejected.items():
        read = read_back[event_type]
        assert (read.event_type, read.drawn, read.invalid, read.other_type) == (
            written.event_type,
            written.drawn,
            written.invalid,
            written.other_type,
        )
        assert read.vectors.equals(written.vectors)


def test_an_empty_rejected_draws_mapping_reads_back_empty(tmp_path):
    """No type with rejected draws writes the empty list and reads back as an empty mapping.

    Class: empty input. Killed by: refusing the empty list the published fixture holds.
    """
    path = tmp_path / "rejected_draws.json"
    write_rejected_draws({}, path)
    assert read_rejected_draws(path) == {}


def test_a_repeated_slot_key_is_refused_by_name(tmp_path):
    """A duplicated slot row is refused by the reader, and a duplicated frame row by the writer, naming the key.

    Class: a repeated key. Killed by: deduplicating slots when reading or writing.
    """
    slot = {"event_type": "rain", "year": 0, "event_number": 1}
    path = tmp_path / "event_slots.json"
    _write_document(path, {"slots": [slot, dict(slot)]})
    with pytest.raises(SlotFileError, match=r"repeats the slot key.*rain"):
        read_slot_table(path)
    frame = pd.DataFrame([slot, dict(slot)], columns=["event_type", "year", "event_number"])
    with pytest.raises(SlotFileError, match=r"repeats the slot key.*rain"):
        write_slot_table(frame, path)


def test_a_missing_column_or_field_is_refused_by_name(tmp_path):
    """A frame without `year` and a slot without `event_number` are both refused naming the missing column.

    Class: a missing column or field. Killed by: filling a missing key with a default.
    """
    slots = slot_table(_simulated([(1, 0, 0)]))
    path = tmp_path / "event_slots.json"
    with pytest.raises(SlotFileError, match="year"):
        write_slot_table(slots.drop(columns="year"), path)
    _write_document(path, {"slots": [{"event_type": "rain", "year": 0}]})
    with pytest.raises(SlotFileError, match="event_number"):
        read_slot_table(path)


def test_an_unknown_event_type_is_refused_by_name_in_every_file(tmp_path):
    """An event type outside rain, surge and combined is refused by name in slots, pools and rejected draws.

    Class: an unknown type. Killed by: accepting any type text.
    """
    path = tmp_path / "event_slots.json"
    _write_document(path, {"slots": [{"event_type": "hail", "year": 0, "event_number": 1}]})
    with pytest.raises(SlotFileError, match=r"event_type.*hail"):
        read_slot_table(path)
    frame = pd.DataFrame([("hail", 0, 1)], columns=["event_type", "year", "event_number"])
    with pytest.raises(SlotFileError, match=r"event_type.*hail"):
        write_slot_table(frame, path)

    pools_path = tmp_path / "candidate_pools.json"
    _write_document(pools_path, {"pools": {"hail": {"drawn": 0, "invalid": 0, "other_type": 0, "vectors": []}}})
    with pytest.raises(SlotFileError, match=r"pools key.*hail"):
        read_candidate_pools(pools_path)

    rejected_path = tmp_path / "rejected_draws.json"
    _write_document(
        rejected_path,
        {"rejected": [{"event_type": "hail", "drawn": 0, "invalid": 0, "other_type": 0, "vectors": []}]},
    )
    with pytest.raises(SlotFileError, match=r"event_type.*hail"):
        read_rejected_draws(rejected_path)


def test_a_slot_number_below_one_is_refused_by_name(tmp_path):
    """A slot numbered 0 is refused naming `event_number` as a whole number of at least 1.

    Class: a key out of range. Killed by: accepting zero or a negative event number.
    """
    path = tmp_path / "event_slots.json"
    _write_document(path, {"slots": [{"event_type": "rain", "year": 0, "event_number": 0}]})
    with pytest.raises(SlotFileError, match=r"event_number.*whole number of at least 1"):
        read_slot_table(path)


def test_a_malformed_candidate_pool_is_refused_naming_the_field(tmp_path):
    """A missing count, a vector lacking a statistic and a non-numeric vector value are refused naming the field.

    Class: malformed pool fields. Killed by: reading a vector with missing or invented statistics.
    """
    path = tmp_path / "candidate_pools.json"
    base = {"drawn": 2, "invalid": 0, "other_type": 0, "statistics": ["peak", "lag"], "vectors": [{"peak": 1.0}]}
    _write_document(path, {"pools": {"rain": base}})
    with pytest.raises(SlotFileError, match=r"vectors\[0\].*lag"):
        read_candidate_pools(path)
    _write_document(path, {"pools": {"rain": {**base, "vectors": [{"peak": 1.0, "lag": "low"}]}}})
    with pytest.raises(SlotFileError, match=r"vectors\[0\]\.lag"):
        read_candidate_pools(path)
    _write_document(
        path, {"pools": {"rain": {key: value for key, value in {**base, "vectors": []}.items() if key != "drawn"}}}
    )
    with pytest.raises(SlotFileError, match=r"\.drawn"):
        read_candidate_pools(path)
    _write_document(path, {"pools": "rain"})
    with pytest.raises(SlotFileError, match=r"field pools is not an object"):
        read_candidate_pools(path)


def test_a_malformed_rejected_draws_file_is_refused_naming_the_field(tmp_path):
    """A repeated type and a missing count are refused naming the type and the field.

    Class: malformed rejected-draw records. Killed by: keeping the last of two records of one type.
    """
    path = tmp_path / "rejected_draws.json"
    record = {"event_type": "rain", "drawn": 3, "invalid": 1, "other_type": 0, "vectors": []}
    _write_document(path, {"rejected": [record, dict(record)]})
    with pytest.raises(SlotFileError, match=r"repeats the event type.*rain"):
        read_rejected_draws(path)
    _write_document(path, {"rejected": [{key: value for key, value in record.items() if key != "invalid"}]})
    with pytest.raises(SlotFileError, match=r"\.invalid"):
        read_rejected_draws(path)
    _write_document(path, {"rejected": {}})
    with pytest.raises(SlotFileError, match=r"field rejected is not a list"):
        read_rejected_draws(path)


def test_a_file_that_is_not_json_or_repeats_an_object_key_is_refused(tmp_path):
    """A malformed JSON text and a repeated object key are refused by the loader.

    Class: the file form. Killed by: letting `json.loads` keep the last of two equal keys.
    """
    path = tmp_path / "event_slots.json"
    path.write_text("{ not json", encoding="utf-8")
    with pytest.raises(SlotFileError, match="not JSON"):
        read_slot_table(path)
    path.write_text('{"slots": [], "slots": []}', encoding="utf-8")
    with pytest.raises(SlotFileError, match=r"repeats the JSON object key 'slots'"):
        read_slot_table(path)
