"""The priority merge of the observed record: how event sets selected from several products become one set of events.

`merge_by_priority` takes the products' event sets in priority order, any number of them, and returns the kept events
with their time series and their summary rows, joined by event id. A product's event set is a `PrioritySource`: the
product's key, its summary table (one row per event) and its time series (one block of rows per event).

The rule is event-level and total. The first source's events are kept. Each later source's events are tried in turn
against the events kept before that source began. A later event that overlaps no kept event is admitted. A later event
that overlaps kept events replaces them when it holds a valid reading and none of them holds a valid reading anywhere in
its own span; otherwise it is dropped. Two events overlap when their spans, from first to last time stamp, share a stamp.
A kept event is kept or removed whole and never truncated, so every summary row describes the span of its time series.
An input the rule cannot merge raises `MergeInputError`; no input ends the process.

The merged tables take the product key as the value of the source column, number the events from zero in the order of
their source event id and then their source key (the order the legacy rule numbered them in), and keep each event's
rows in the order the source delivered them. The summary rows keep every column their source delivered.

The legacy rule of `_utils.py:2075-2153` is the `pre_refactor` side of the pair `observed-record-assembly.priority-merge`,
`merge_with_time_step_replacement`. It takes the same arguments and returns the same kind of result. It keeps the legacy
rule's reading of a valid reading as a non-missing value, replaces the time steps of a higher-priority event that a
lower-priority event spans (so a kept event can lose steps while its summary row keeps describing its original span),
and raises `MergeInputError` where the legacy code called `sys.exit`, which was a summary lookup that finds no row or
several. It reads the source of each row from the source column, as the legacy rule did, and does not read the product
keys. Its accumulation across more than two sources is the legacy rule's own: events kept for one lower source are
carried into the set built for the next.
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from typing import NamedTuple

import pandas as pd

from multidriver_swg.pairs import pair_side
from multidriver_swg.run_configuration.path_resolver import PathKey

__all__ = [
    "EVENT_ID_COLUMN",
    "EVENT_START_COLUMN",
    "SOURCE_COLUMN",
    "TIME_COLUMN",
    "VALUE_COLUMN",
    "MergeInputError",
    "MergedEvents",
    "PrioritySource",
    "merge_by_priority",
    "merge_with_time_step_replacement",
]

EVENT_ID_COLUMN = "event_id"
TIME_COLUMN = "date_time"
EVENT_START_COLUMN = "event_start"
SOURCE_COLUMN = "rain_data_source"  # the column that names the source of each row, as the legacy tables name it
VALUE_COLUMN = "mm_per_hr"  # the column whose non-missing values are the readings, as the legacy tables name it


class MergeInputError(ValueError):
    """The sources cannot be merged: none were given, a table lacks a column, a key repeats, or a summary is not found once."""


class PrioritySource(NamedTuple):
    """One product's event set: its key, its summary table (`events`, one row per event) and its time `series`."""

    product: PathKey | str
    events: pd.DataFrame
    series: pd.DataFrame


class MergedEvents(NamedTuple):
    """The merged `series` (one block of rows per kept event) and `events` (one summary row per kept event), by event id."""

    series: pd.DataFrame
    events: pd.DataFrame


@dataclass(frozen=True, eq=False)
class _Event:
    """One event of one source: where it came from, its rows, its span and the stamps at which it holds a reading."""

    source: str
    event_id: object
    series: pd.DataFrame
    first: pd.Timestamp
    last: pd.Timestamp
    reading_stamps: pd.Series

    def overlaps(self, other: _Event) -> bool:
        """Whether the two spans share a time stamp."""
        return self.first <= other.last and self.last >= other.first

    def holds_reading(self) -> bool:
        """Whether the event holds a valid reading anywhere in its span."""
        return not self.reading_stamps.empty


def _checked(
    sources: Sequence[PrioritySource], series_columns: tuple[str, ...], event_columns: tuple[str, ...]
) -> list[PrioritySource]:
    """`sources` as a list of `PrioritySource`, or `MergeInputError` naming what makes them unmergeable."""
    if len(sources) == 0:
        raise MergeInputError("no source was given, so there is nothing to merge")
    checked = []
    for position, source in enumerate(sources):
        try:
            product, events, series = source
        except (TypeError, ValueError) as error:
            raise MergeInputError(f"source {position} is not a (product, events, series) triple") from error
        for table, name, required in ((series, "series", series_columns), (events, "events", event_columns)):
            if not isinstance(table, pd.DataFrame):
                raise MergeInputError(f"source {product!s}: its {name} is not a table")
            missing = [column for column in required if column not in table.columns]
            if missing:
                raise MergeInputError(f"source {product!s}: its {name} table lacks the columns {missing}")
        checked.append(PrioritySource(product, events, series))
    return checked


def _refuse_repeated_keys(checked: Sequence[PrioritySource]) -> None:
    """`MergeInputError` when two sources carry the same product key; the current side reads keys, the legacy side does not."""
    keys = [str(source.product) for source in checked]
    repeated = sorted({key for key in keys if keys.count(key) > 1})
    if repeated:
        raise MergeInputError(f"a product key is given for more than one source: {repeated}")


def _events_of(source: str, series: pd.DataFrame, value_column: str) -> list[_Event]:
    """The events of one source's series, in the order of their event id."""
    if series[EVENT_ID_COLUMN].isna().any():
        raise MergeInputError(f"source {source}: a row of its series carries no event id")
    if series[TIME_COLUMN].isna().any():
        raise MergeInputError(f"source {source}: a row of its series carries no time stamp")
    events = []
    for event_id, rows in series.groupby(EVENT_ID_COLUMN, sort=True):
        stamps = rows[TIME_COLUMN]
        try:
            first, last = stamps.min(), stamps.max()
        except TypeError as error:
            raise MergeInputError(
                f"source {source}: event {event_id} has time stamps that cannot be compared"
            ) from error
        events.append(
            _Event(
                source=source,
                event_id=event_id,
                series=rows,
                first=first,
                last=last,
                reading_stamps=stamps[rows[value_column].notna()],
            )
        )
    return events


@pair_side(pair="observed-record-assembly.priority-merge", side="current")
def merge_by_priority(
    sources: Sequence[PrioritySource], *, source_column: str = SOURCE_COLUMN, value_column: str = VALUE_COLUMN
) -> MergedEvents:
    """The events of `sources`, in priority order, kept or removed whole and joined to their summary rows by event id.

    `sources` is one `PrioritySource` per product, the highest priority first. Each series holds `event_id`, `date_time`
    and `value_column`, and each summary table holds `event_id`; the result carries each product's key, as text, in
    `source_column` of both tables. The first source's events are kept. A later event overlapping no kept event is
    admitted. A later event overlapping kept events replaces them when it holds a valid reading and none of them holds
    one anywhere in its span, and is dropped otherwise. Kept events are those kept before the later source began, so the
    events of one source never decide one another's fate. A summary table that does not hold exactly one row for a kept
    event's id, a missing column, a repeated product key or no source at all raises `MergeInputError`, as does a result
    with no event.
    """
    checked = _checked(sources, (EVENT_ID_COLUMN, TIME_COLUMN, value_column), (EVENT_ID_COLUMN,))
    _refuse_repeated_keys(checked)
    kept = _events_of(str(checked[0].product), checked[0].series, value_column)
    for later in checked[1:]:
        candidates = _events_of(str(later.product), later.series, value_column)
        replaced: set[int] = set()
        admitted = []
        for event in candidates:
            try:
                overlapped = [position for position, held in enumerate(kept) if held.overlaps(event)]
            except TypeError as error:
                raise MergeInputError(
                    f"source {event.source}: event {event.event_id} has a time axis that cannot be compared with another source's"
                ) from error
            if not overlapped:
                admitted.append(event)
            elif event.holds_reading() and not any(kept[position].holds_reading() for position in overlapped):
                admitted.append(event)
                replaced.update(overlapped)
        kept = [held for position, held in enumerate(kept) if position not in replaced] + admitted
    if not kept:
        raise MergeInputError("the sources hold no event to merge")
    summaries = {str(source.product): source.events for source in checked}
    try:
        ordered = sorted(kept, key=lambda held: (held.event_id, held.source))
    except TypeError as error:
        raise MergeInputError("the kept events carry event ids that cannot be ordered against one another") from error
    series_blocks = []
    summary_rows = []
    for number, held in enumerate(ordered):
        table = summaries[held.source]
        rows = table[table[EVENT_ID_COLUMN] == held.event_id]
        if len(rows) != 1:
            raise MergeInputError(
                f"source {held.source}: event {held.event_id} has {len(rows)} summary rows, where one is needed"
            )
        series_blocks.append(held.series.assign(**{EVENT_ID_COLUMN: number, source_column: held.source}))
        summary_rows.append(rows.assign(**{EVENT_ID_COLUMN: number, source_column: held.source}))
    return MergedEvents(pd.concat(series_blocks, ignore_index=True), pd.concat(summary_rows, ignore_index=True))


@pair_side(pair="observed-record-assembly.priority-merge", side="pre_refactor")
def merge_with_time_step_replacement(
    sources: Sequence[PrioritySource], *, source_column: str = SOURCE_COLUMN, value_column: str = VALUE_COLUMN
) -> MergedEvents:
    """The legacy merge: the time steps of a higher-priority event that a lower-priority event spans are replaced by it.

    `_utils.py:2075-2153` as a function of `sources`: each series and summary table holds `source_column` as the legacy
    tables do, and the summary table also holds `event_start`. A lower-priority event is dropped when the higher-priority
    set holds a valid reading inside its span, and otherwise kept when it holds a valid reading itself, taking the time
    steps it spans from the higher-priority set. Events are numbered from zero in the order of their event id and then
    their source column, and each summary row is found by event id, source and `event_start` equal to the event's first
    stamp; a summary not found, or found more than once, raises `MergeInputError`, where the legacy code called `sys.exit`.
    The product keys are not read.
    """
    checked = _checked(
        sources,
        (EVENT_ID_COLUMN, TIME_COLUMN, value_column, source_column),
        (EVENT_ID_COLUMN, EVENT_START_COLUMN, source_column),
    )
    higher = checked[0].series
    lower_kept: list[pd.DataFrame] = []
    for lower in checked[1:]:
        higher_valid = higher.loc[higher[value_column].dropna().index, :]
        for _event_id, event in lower.series.groupby(EVENT_ID_COLUMN):
            first, last = event[TIME_COLUMN].min(), event[TIME_COLUMN].max()
            if ((higher_valid[TIME_COLUMN] >= first) & (higher_valid[TIME_COLUMN] <= last)).sum() > 0:
                continue
            if len(event.loc[event[value_column].dropna().index, :]) > 0:
                lower_kept.append(event)
                in_span = (higher[TIME_COLUMN] >= first) & (higher[TIME_COLUMN] <= last)
                if in_span.sum() > 0:
                    higher = higher.drop(higher[in_span].index)
        lower_kept.append(higher)
        higher = pd.concat(lower_kept, ignore_index=True)
    all_summaries = pd.concat([source.events for source in checked], ignore_index=True)
    series_blocks = []
    summary_rows = []
    for number, ((event_id, source), event) in enumerate(higher.groupby([EVENT_ID_COLUMN, source_column])):
        event = event.copy()
        event[EVENT_ID_COLUMN] = number
        found = (
            (all_summaries[EVENT_ID_COLUMN] == event_id)
            & (all_summaries[source_column] == source)
            & (all_summaries[EVENT_START_COLUMN] == event[TIME_COLUMN].min())
        )
        if found.sum() != 1:
            raise MergeInputError(
                f"source {source}: event {event_id} has {int(found.sum())} corresponding summary rows, where one is needed"
            )
        row = all_summaries[found].iloc[0].copy()
        row[EVENT_ID_COLUMN] = number
        row.name = number
        series_blocks.append(event)
        summary_rows.append(row)
    if not series_blocks:
        raise MergeInputError("the sources hold no event to merge")
    return MergedEvents(
        pd.concat(series_blocks, ignore_index=True), pd.concat(summary_rows, ignore_index=True, axis=1).T
    )
