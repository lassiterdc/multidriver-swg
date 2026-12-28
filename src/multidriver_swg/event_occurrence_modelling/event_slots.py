"""The slot table of a simulated record and the check that a table of events fills exactly its slots.

A slot is one simulated event's identity: its type, its year (counted from 0 in the record's row order) and a number
counted from 1 within that type and year. `slot_table` lists every slot a simulated record's counts call for, ordered by
type (in the order of `EVENT_TYPES`), year and number. `check_cardinality` compares the slots with any frame of events
keyed by the same three columns and refuses a disagreement, naming the type and year of each fault.

The legacy numbering identified an event by one running counter across the three types, in the order surge, rain and
combined within each year, so an event's identifier depended on the counts of the other types. `legacy_event_ids` is
that numbering, the pre-refactor side of the pair `event-occurrence-modelling.event-numbering`; `slot_table` is the
current side.
"""

from __future__ import annotations

import pandas as pd

from multidriver_swg.combined_event_identification.pairing import EventType
from multidriver_swg.event_occurrence_modelling.occurrence_record import (
    EVENT_TYPES,
    SIMULATED,
    OccurrenceRecord,
    OccurrenceRecordError,
)
from multidriver_swg.pairs import pair_side

EVENT_TYPE = "event_type"
YEAR = "year"
EVENT_NUMBER = "event_number"
EVENT_ID = "event_id"
SLOT_COLUMNS = (EVENT_TYPE, YEAR, EVENT_NUMBER)
# The order the legacy loop numbers a year's events in.
LEGACY_ORDER = (EventType.SURGE.value, EventType.RAIN.value, EventType.COMBINED.value)


class CardinalityError(ValueError):
    """A table of events that does not fill exactly the slots: `findings` names the type and year of every fault."""

    def __init__(self, findings: list[str]):
        self.findings = tuple(findings)
        super().__init__("the events do not fill the slots: " + "; ".join(findings))


def _simulated_counts(simulated: OccurrenceRecord) -> pd.DataFrame:
    """The counts frame of a simulated record whose rows agree with its year count, refusing any other record."""
    if simulated.kind != SIMULATED:
        raise OccurrenceRecordError(f"slots are numbered for a simulated record, not a {simulated.kind} record")
    counts = simulated.counts
    if len(counts) != simulated.year_count:
        raise OccurrenceRecordError(
            f"the record's year count {simulated.year_count} differs from its {len(counts)} row(s)"
        )
    return counts.reset_index(drop=True)


@pair_side(pair="event-occurrence-modelling.event-numbering", side="current")
def slot_table(simulated: OccurrenceRecord) -> pd.DataFrame:
    """One row per slot of the simulated record: `event_type`, `year` (0 to `year_count` - 1) and `event_number`.

    A type's slots in a year are numbered from 1 to that year's count of the type. The rows are ordered by type (rain,
    surge, combined), year and number, so a type holds exactly as many slots as the record's simulated counts sum to.
    """
    counts = _simulated_counts(simulated)
    rows = [
        (event_type, year, number)
        for event_type in EVENT_TYPES
        for year, count in enumerate(counts[event_type].astype(int))
        for number in range(1, count + 1)
    ]
    return pd.DataFrame(rows, columns=list(SLOT_COLUMNS)).astype(
        {EVENT_TYPE: object, YEAR: "int64", EVENT_NUMBER: "int64"}
    )


@pair_side(pair="event-occurrence-modelling.event-numbering", side="pre_refactor")
def legacy_event_ids(simulated: OccurrenceRecord) -> pd.DataFrame:
    """The legacy numbering: every event gets one running `event_id` from 0, across the three types.

    Within a year the surge events are numbered first, then the rain events, then the combined events, and the counter
    carries on into the next year. Each row also holds the event's `event_type`, `year` and `event_number` (counted from
    1 within the type and year), so the legacy rows can be set beside the slots. The rows are ordered by `event_id`.
    """
    counts = _simulated_counts(simulated)
    rows = []
    event_id = 0
    for year in range(len(counts)):
        for event_type in LEGACY_ORDER:
            for number in range(1, int(counts.loc[year, event_type]) + 1):
                rows.append((event_type, year, number, event_id))
                event_id += 1
    columns = [*SLOT_COLUMNS, EVENT_ID]
    return pd.DataFrame(rows, columns=columns).astype(
        {EVENT_TYPE: object, YEAR: "int64", EVENT_NUMBER: "int64", EVENT_ID: "int64"}
    )


def _keyed(frame: pd.DataFrame, name: str) -> pd.DataFrame:
    """The three key columns of `frame`, refusing a frame that lacks one.

    A frame with no rows takes the key dtypes of a slot table, whatever dtypes its empty columns carry, so that two
    tables with no rows compare as equal instead of failing to merge.
    """
    absent = [column for column in SLOT_COLUMNS if column not in frame.columns]
    if absent:
        raise CardinalityError([f"the {name} frame holds no column {', '.join(absent)}"])
    keys = frame.loc[:, list(SLOT_COLUMNS)]
    if keys.empty:
        keys = keys.astype({EVENT_TYPE: object, YEAR: "int64", EVENT_NUMBER: "int64"})
    return keys


def _describe(keys: pd.DataFrame, verb: str) -> list[str]:
    """One finding per key of `keys`: the type and year named, then the number."""
    return [
        f"{verb} {row.event_type} year {row.year} number {row.event_number}"
        for row in keys.sort_values(list(SLOT_COLUMNS), kind="stable").itertuples(index=False)
    ]


def check_cardinality(slots: pd.DataFrame, events: pd.DataFrame) -> None:
    """Return None when `events` fill exactly `slots`; otherwise raise `CardinalityError` listing every fault.

    Both frames are keyed by `event_type`, `year` and `event_number`. The faults, each naming the type and year, are a
    slot with no event, an event with no slot, a repeated key among the events, and a numbering with a gap (a type and
    year whose event numbers are not 1 to their largest). A fault of one kind can accompany a fault of another: an
    event numbered 3 where slots 1 and 2 stand is both an event with no slot and a gap, and both are listed.
    """
    slot_keys = _keyed(slots, "slots")
    event_keys = _keyed(events, "events")
    findings: list[str] = []
    repeated = event_keys[event_keys.duplicated(keep=False)].drop_duplicates()
    unique_events = event_keys.drop_duplicates()
    unique_slots = slot_keys.drop_duplicates()
    joined = unique_slots.merge(unique_events, how="outer", on=list(SLOT_COLUMNS), indicator=True)
    findings += _describe(joined[joined["_merge"] == "left_only"][list(SLOT_COLUMNS)], "slot with no event:")
    findings += _describe(joined[joined["_merge"] == "right_only"][list(SLOT_COLUMNS)], "event with no slot:")
    findings += _describe(repeated, "repeated key:")
    for (event_type, year), numbers in unique_events.groupby([EVENT_TYPE, YEAR], sort=True)[EVENT_NUMBER]:
        expected = set(range(1, int(numbers.max()) + 1))
        gaps = sorted(expected - {int(n) for n in numbers})
        if gaps:
            findings.append(f"numbering gap: {event_type} year {year} lacks number {', '.join(map(str, gaps))}")
    if findings:
        raise CardinalityError(findings)
