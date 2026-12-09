"""Reviewer tests of the slot table, the cardinality check and the event-numbering pair.

These grade the candidate against the definition rather than against its own fixtures: the properties hold over several
invented records, the motivating property of the pair (a key that does not move when another type's count changes) is
shown directly, and the check is probed on the frames a zero-event run and a hand-built table produce.
"""

from __future__ import annotations

import numpy as np
import pandas as pd
import pytest

from multidriver_swg.event_occurrence_modelling import (
    CardinalityError,
    OccurrenceRecord,
    check_cardinality,
    legacy_event_ids,
    slot_table,
)
from multidriver_swg.event_occurrence_modelling.occurrence_record import EVENT_TYPES

KEY = ["event_type", "year", "event_number"]


def _simulated(counts: list[tuple[int, int, int]]) -> OccurrenceRecord:
    """A simulated record whose rows hold the (rain, surge, compound) count triples given."""
    frame = pd.DataFrame(counts, columns=list(EVENT_TYPES))
    frame["any"] = frame[list(EVENT_TYPES)].sum(axis=1)
    frame["source_year"] = pd.array([None] * len(frame), dtype="Int64")
    return OccurrenceRecord("simulated", frame, len(frame), observed_year_count=3, distinct_count_vectors=2)


def _random_counts(seed: int, years: int) -> list[tuple[int, int, int]]:
    rng = np.random.default_rng(seed)
    return [tuple(int(n) for n in row) for row in rng.integers(0, 4, size=(years, 3))]


def _keys(rows: list[tuple[str, int, int]]) -> pd.DataFrame:
    return pd.DataFrame(rows, columns=KEY)


@pytest.mark.parametrize("seed", range(6))
def test_the_slot_table_is_ordered_and_numbered_for_any_counts(seed):
    """For random counts every (type, year) block is numbered 1 to its count and the rows are sorted type, year, number.

    Class: numbering and ordering over many shapes. Killed by: an ordering or numbering that holds only on the
    hand-picked fixtures.
    """
    counts = _random_counts(seed, years=7)
    table = slot_table(_simulated(counts))
    type_rank = {event_type: rank for rank, event_type in enumerate(EVENT_TYPES)}
    ranked = [(type_rank[row.event_type], row.year, row.event_number) for row in table.itertuples(index=False)]
    assert ranked == sorted(ranked)
    for column, event_type in enumerate(EVENT_TYPES):
        for year, row in enumerate(counts):
            block = table[(table["event_type"] == event_type) & (table["year"] == year)]
            assert block["event_number"].tolist() == list(range(1, row[column] + 1))
    assert len(table) == sum(sum(row) for row in counts)


def test_the_slot_table_keeps_year_positions_whatever_the_counts_index_holds():
    """A record whose count rows carry a shifted index is still numbered by row position, years 0 and 1.

    Class: year numbering. Killed by: reading the index label as the year.
    """
    record = _simulated([(1, 0, 0), (0, 2, 0)])
    shifted = OccurrenceRecord(
        "simulated",
        record.counts.set_index(pd.Index([5, 9])),
        2,
        observed_year_count=3,
        distinct_count_vectors=2,
    )
    assert slot_table(shifted).equals(slot_table(record))
    assert legacy_event_ids(shifted).equals(legacy_event_ids(record))


def test_the_slot_table_leaves_the_record_untouched_and_has_int_keys_when_empty():
    """The counts frame is unchanged by numbering, and a table with no slots still types year and number as integers.

    Class: side effects and empty form. Killed by: numbering in place, or an empty table of object columns.
    """
    record = _simulated([(2, 0, 1), (0, 0, 0)])
    before = record.counts.copy()
    slot_table(record)
    legacy_event_ids(record)
    pd.testing.assert_frame_equal(record.counts, before)
    empty = slot_table(_simulated([(0, 0, 0)]))
    assert len(empty) == 0
    assert empty["year"].dtype == np.int64
    assert empty["event_number"].dtype == np.int64


def test_a_slot_key_does_not_move_when_another_types_count_changes_but_the_legacy_identifier_does():
    """One more surge in year 0 leaves every rain and compound slot as it was and renumbers their legacy identifiers.

    Class: the motivating property of the pair. Killed by: a slot table numbered across types.
    """
    base = _simulated([(2, 1, 1), (1, 0, 2)])
    more = _simulated([(2, 2, 1), (1, 0, 2)])
    old = slot_table(base)
    new = slot_table(more)
    for event_type in ("rain", "compound"):
        assert (
            old[old["event_type"] == event_type]
            .reset_index(drop=True)
            .equals(new[new["event_type"] == event_type].reset_index(drop=True))
        )
    legacy_old = legacy_event_ids(base).set_index(KEY)["event_id"]
    legacy_new = legacy_event_ids(more).set_index(KEY)["event_id"]
    moved = [key for key in legacy_old.index if legacy_old[key] != legacy_new[key]]
    assert ("rain", 0, 1) in moved
    assert ("compound", 1, 2) in moved
    assert ("surge", 0, 1) not in moved


@pytest.mark.parametrize("seed", range(6))
def test_the_legacy_side_numbers_one_counter_year_by_year_and_fills_the_same_slots(seed):
    """For random counts the legacy ids are 0..N-1 in order, surge, rain, compound within a year, over the same slots.

    Class: the single counter across years and types. Killed by: restarting the counter per year, or per type.
    """
    counts = _random_counts(seed, years=6)
    record = _simulated(counts)
    legacy = legacy_event_ids(record)
    assert legacy["event_id"].tolist() == list(range(len(legacy)))
    year_then_legacy_rank = [
        (row.year, ("surge", "rain", "compound").index(row.event_type), row.event_number)
        for row in legacy.itertuples(index=False)
    ]
    assert year_then_legacy_rank == sorted(year_then_legacy_rank)
    assert check_cardinality(slot_table(record), legacy[KEY]) is None
    assert check_cardinality(legacy[KEY], slot_table(record)) is None


def test_the_check_returns_none_for_two_tables_with_no_rows_whatever_their_empty_dtypes():
    """A run with no events has no slots; an events frame built from empty lists agrees with it and returns None.

    Class: the zero-event run. Killed by: merging frames whose empty columns differ in dtype, which raises a bare
    ValueError instead of agreeing.
    """
    slots = slot_table(_simulated([(0, 0, 0), (0, 0, 0)]))
    from_lists = pd.DataFrame({"event_type": [], "year": [], "event_number": []})
    from_columns = pd.DataFrame(columns=KEY)
    assert check_cardinality(slots, from_lists) is None
    assert check_cardinality(slots, from_columns) is None
    assert check_cardinality(from_lists, from_columns) is None


def test_the_check_names_a_missing_event_when_the_events_frame_has_no_rows():
    """Slots stand and no event does: every slot is listed, naming its type and year, never a bare merge error.

    Class: refusal against an empty events frame. Killed by: an exception that is not the cardinality error.
    """
    slots = _keys([("surge", 2, 1), ("surge", 2, 2)])
    with pytest.raises(CardinalityError) as error:
        check_cardinality(slots, pd.DataFrame({"event_type": [], "year": [], "event_number": []}))
    assert error.value.findings == (
        "slot with no event: surge year 2 number 1",
        "slot with no event: surge year 2 number 2",
    )


def test_the_check_refuses_a_numbering_that_starts_above_one_even_when_the_slots_share_it():
    """Slots and events both numbered 2 and 3 agree key by key but leave number 1 missing: that gap is refused.

    Class: a gap that the two-frame comparison cannot see. Killed by: a check that only compares the two frames.
    """
    both = _keys([("rain", 0, 2), ("rain", 0, 3)])
    with pytest.raises(CardinalityError) as error:
        check_cardinality(both, both)
    assert error.value.findings == ("numbering gap: rain year 0 lacks number 1",)


def test_the_check_reports_a_repeated_key_once_however_often_it_repeats_and_names_each_year():
    """A key three times over is one finding, and a repeat in another year is its own finding naming that year.

    Class: repeat reporting. Killed by: one finding per extra row, or a finding without the year.
    """
    slots = _keys([("compound", 0, 1), ("compound", 1, 1)])
    events = _keys([("compound", 0, 1)] * 3 + [("compound", 1, 1)] * 2)
    with pytest.raises(CardinalityError) as error:
        check_cardinality(slots, events)
    assert error.value.findings == (
        "repeated key: compound year 0 number 1",
        "repeated key: compound year 1 number 1",
    )


def test_the_check_accepts_integer_valued_float_years_and_ignores_row_order_and_extra_columns():
    """Years that arrived as floats (as a read back from a table with a gap does) match the integer slots.

    Class: key dtype. Killed by: a comparison that treats 2.0 and 2 as different keys.
    """
    record = _simulated([(1, 1, 0), (0, 2, 1)])
    slots = slot_table(record)
    events = slots.assign(year=slots["year"].astype(float), magnitude=0.5).iloc[::-1]
    assert check_cardinality(slots, events) is None


def test_the_check_refuses_a_frame_lacking_a_key_column_in_either_argument():
    """A slots frame without `event_number` and an events frame without `event_type` are each refused by name.

    Class: input form on both arguments. Killed by: validating only the events frame.
    """
    keyed = _keys([("rain", 0, 1)])
    with pytest.raises(CardinalityError, match="event_number"):
        check_cardinality(keyed.drop(columns="event_number"), keyed)
    with pytest.raises(CardinalityError, match="event_type"):
        check_cardinality(keyed, keyed.drop(columns="event_type"))
