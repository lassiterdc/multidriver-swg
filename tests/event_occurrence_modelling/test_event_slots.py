"""Tests of the slot table, the cardinality check and the event-numbering pair.

Every record below is invented. Each expectation is stated from the definition: a type's slots in a year number from one
to that year's count, the check refuses each of four faults naming the type and year, and the legacy side numbers every
event with one counter across the types.
"""

from __future__ import annotations

import pandas as pd
import pytest

from multidriver_swg.dispatch import SideSelection, function_for
from multidriver_swg.event_occurrence_modelling import (
    CardinalityError,
    OccurrenceRecord,
    OccurrenceRecordError,
    check_cardinality,
    legacy_event_ids,
    slot_table,
)

NUMBERING_PAIR = "event-occurrence-modelling.event-numbering"
TYPES = ("rain", "surge", "compound")


def _simulated(counts: list[tuple[int, int, int]]) -> OccurrenceRecord:
    """A simulated record of one row per count triple (rain, surge, compound)."""
    frame = pd.DataFrame(counts, columns=list(TYPES))
    frame["any"] = frame[list(TYPES)].sum(axis=1)
    frame["source_year"] = pd.array([None] * len(frame), dtype="Int64")
    return OccurrenceRecord("simulated", frame, len(frame), observed_year_count=3, distinct_count_vectors=2)


def _keys(rows: list[tuple[str, int, int]]) -> pd.DataFrame:
    return pd.DataFrame(rows, columns=["event_type", "year", "event_number"])


def test_the_slot_table_numbers_each_types_events_from_one_within_each_year():
    """Year 0 holds 2 rain, 0 surge, 1 compound; year 1 holds 0, 3, 0: the slots number from 1 within type and year.

    Class: numbering restarts per type and year. Killed by: one counter across years or across types.
    """
    table = slot_table(_simulated([(2, 0, 1), (0, 3, 0)]))
    assert table.columns.tolist() == ["event_type", "year", "event_number"]
    assert [tuple(row) for row in table.itertuples(index=False)] == [
        ("rain", 0, 1),
        ("rain", 0, 2),
        ("surge", 1, 1),
        ("surge", 1, 2),
        ("surge", 1, 3),
        ("compound", 0, 1),
    ]


def test_the_slot_table_holds_as_many_slots_as_the_simulated_counts():
    """Each type's slot count equals the column total of the record, and a record with no events has an empty table.

    Class: slot cardinality. Killed by: dropping a year or double counting the `any` column.
    """
    record = _simulated([(2, 1, 0), (0, 0, 4), (3, 1, 1)])
    table = slot_table(record)
    for event_type in TYPES:
        assert (table["event_type"] == event_type).sum() == record.counts[event_type].sum()
    assert len(table) == record.counts[list(TYPES)].to_numpy().sum()
    empty = slot_table(_simulated([(0, 0, 0), (0, 0, 0)]))
    assert len(empty) == 0
    assert empty.columns.tolist() == ["event_type", "year", "event_number"]


def test_the_slot_table_refuses_an_observed_record_and_a_year_count_that_differs_from_the_rows():
    """Slots are numbered for simulated counts only, and a record whose year count disagrees with its rows is refused.

    Class: input form. Killed by: numbering the rows of any record without comparing the year count.
    """
    simulated = _simulated([(1, 0, 0), (0, 1, 0)])
    observed = OccurrenceRecord("observed", simulated.counts, 2)
    with pytest.raises(OccurrenceRecordError, match="observed"):
        slot_table(observed)
    wrong = OccurrenceRecord("simulated", simulated.counts, 3)
    with pytest.raises(OccurrenceRecordError, match=r"(?s)(?=.*\b3\b)(?=.*\b2\b)"):
        slot_table(wrong)


def test_the_check_passes_when_the_events_fill_exactly_the_slots():
    """Events keyed as the slots are, in another row order and with extra columns, agree and return None.

    Class: the agreeing case. Killed by: a check that depends on row order or refuses an extra column.
    """
    slots = slot_table(_simulated([(2, 1, 0), (1, 0, 1)]))
    events = slots.sample(frac=1.0, random_state=1).assign(magnitude=1.0)
    assert check_cardinality(slots, events) is None


def test_the_check_refuses_a_missing_slot_naming_its_type_and_year():
    """Slots rain year 2 numbers 1 and 2 with one event number 1: the second slot has no event.

    Class: a slot with no event. Killed by: comparing only the event counts per type.
    """
    slots = _keys([("rain", 2, 1), ("rain", 2, 2), ("surge", 0, 1)])
    events = _keys([("rain", 2, 1), ("surge", 0, 1)])
    with pytest.raises(CardinalityError) as error:
        check_cardinality(slots, events)
    assert error.value.findings == ("slot with no event: rain year 2 number 2",)


def test_the_check_refuses_an_extra_event_naming_its_type_and_year():
    """A compound event in year 1 where no compound slot stands is refused, naming compound and year 1.

    Class: an event with no slot. Killed by: checking only that every slot has an event.
    """
    slots = _keys([("rain", 0, 1)])
    events = _keys([("rain", 0, 1), ("compound", 1, 1)])
    with pytest.raises(CardinalityError) as error:
        check_cardinality(slots, events)
    assert error.value.findings == ("event with no slot: compound year 1 number 1",)


def test_the_check_refuses_a_repeated_key_naming_its_type_and_year():
    """Two surge events keyed year 3 number 1 are one slot filled twice: refused as a repeat, with no other fault.

    Class: a repeated key. Killed by: deduplicating the events before comparing, which hides the repeat.
    """
    slots = _keys([("surge", 3, 1)])
    events = _keys([("surge", 3, 1), ("surge", 3, 1)])
    with pytest.raises(CardinalityError) as error:
        check_cardinality(slots, events)
    assert error.value.findings == ("repeated key: surge year 3 number 1",)


def test_the_check_refuses_a_numbering_gap_naming_its_type_and_year():
    """Events numbered 1 and 3 where slots 1 and 2 stand lack 2: the gap, the slot and the stray event are all named.

    Class: a numbering gap. Killed by: a check that compares counts per type and year, which sees two against two.
    """
    slots = _keys([("rain", 4, 1), ("rain", 4, 2)])
    events = _keys([("rain", 4, 1), ("rain", 4, 3)])
    with pytest.raises(CardinalityError) as error:
        check_cardinality(slots, events)
    assert error.value.findings == (
        "slot with no event: rain year 4 number 2",
        "event with no slot: rain year 4 number 3",
        "numbering gap: rain year 4 lacks number 2",
    )


def test_the_check_lists_every_fault_in_one_refusal_and_refuses_a_frame_without_a_key_column():
    """Three faults in different types arrive in one error, and a frame lacking `year` is refused naming the column.

    Class: reporting every fault, and the input form. Killed by: raising at the first fault.
    """
    slots = _keys([("rain", 0, 1), ("surge", 1, 1)])
    events = _keys([("compound", 0, 1)])
    with pytest.raises(CardinalityError) as error:
        check_cardinality(slots, events)
    assert len(error.value.findings) == 3
    with pytest.raises(CardinalityError, match="year"):
        check_cardinality(slots, events.drop(columns="year"))


def test_the_legacy_side_numbers_every_event_with_one_counter_across_the_types():
    """Year 0 holds 1 rain, 2 surge, 1 compound; year 1 holds 1 rain: ids run 0..4 across types, surge first.

    Class: the single counter and its order. Killed by: numbering per type, or rain before surge within a year.
    """
    legacy = legacy_event_ids(_simulated([(1, 2, 1), (1, 0, 0)]))
    assert legacy.columns.tolist() == ["event_type", "year", "event_number", "event_id"]
    assert [tuple(row) for row in legacy.itertuples(index=False)] == [
        ("surge", 0, 1, 0),
        ("surge", 0, 2, 1),
        ("rain", 0, 1, 2),
        ("compound", 0, 1, 3),
        ("rain", 1, 1, 4),
    ]


def test_the_two_sides_of_the_pair_agree_on_the_slots_and_differ_on_the_identifier():
    """Both sides are the registered functions of the pair, hold the same slot keys, and only the legacy side has ids.

    Class: the pair's two sides. Killed by: a swapped registration, or a legacy side that drops events.
    """
    record = _simulated([(1, 2, 1), (3, 0, 2)])
    legacy = function_for(NUMBERING_PAIR, SideSelection(default_side="pre_refactor"))
    current = function_for(NUMBERING_PAIR, SideSelection(default_side="current"))
    assert legacy is legacy_event_ids
    assert current is slot_table
    keys = ["event_type", "year", "event_number"]
    old, new = legacy(record), current(record)
    assert "event_id" not in new.columns
    assert check_cardinality(new, old[keys]) is None
    assert old["event_id"].tolist() == list(range(len(old)))


def test_the_check_returns_none_for_no_slots_and_no_events_whatever_their_empty_dtypes():
    """Empty frames of float columns, as `pd.DataFrame({...: []})` builds them, agree with an empty slot table.

    Class: empty input. Killed by: merging the key columns with their empty dtypes, which raises on object against float.
    """
    empty = pd.DataFrame({"event_type": [], "year": [], "event_number": []})
    assert check_cardinality(empty, empty) is None
    assert check_cardinality(slot_table(_simulated([(0, 0, 0)])), empty) is None
    assert check_cardinality(empty, slot_table(_simulated([(0, 0, 0)]))) is None
    with pytest.raises(CardinalityError, match="slot with no event: rain year 0 number 1"):
        check_cardinality(slot_table(_simulated([(1, 0, 0)])), empty)
