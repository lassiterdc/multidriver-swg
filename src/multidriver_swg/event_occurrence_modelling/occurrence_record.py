"""The occurrence record: the observed or the simulated count of events of each type in each year, and its rate.

One value, `OccurrenceRecord`, holds either record: a frame of one row per year with the whole-number columns `rain`,
`surge`, `combined` and their sum `any`, and the year count. An observed record also holds, for each row, the year's
first day and its three uncovered-day counts (computed by `record_years` and carried here by name); a simulated record
holds, for each row, the observed year it was drawn from (`source_year`, missing under a route that draws no record
year). `write_occurrence_record` and `read_occurrence_record` are the one writer and the one reader of the JSON file
that carries it between runs, and `rate` is the one function that reads a type's rate from it.

The covered-day total of the observed record is read by the pre-refactor rate only (`rate_over_covered_days`), which
divides by the covered days over 365 where the current rate divides by the number of record years.
"""

from __future__ import annotations

import json
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import pandas as pd

from multidriver_swg.combined_event_identification.pairing import EventType
from multidriver_swg.event_frequency_assessment.conversions import registered
from multidriver_swg.event_occurrence_modelling.record_years import (
    FIRST_DAY,
    UNCOVERED_DAYS,
    UNCOVERED_RAINFALL_DAYS,
    UNCOVERED_WATER_LEVEL_DAYS,
    parse_year_start,
)
from multidriver_swg.pairs import pair_side

OBSERVED = "observed"
SIMULATED = "simulated"
KINDS = (OBSERVED, SIMULATED)
EVENT_TYPES = tuple(member.value for member in EventType)
COUNT_COLUMNS = (*EVENT_TYPES, "any")
OBSERVED_COLUMNS = (FIRST_DAY, UNCOVERED_DAYS, UNCOVERED_RAINFALL_DAYS, UNCOVERED_WATER_LEVEL_DAYS)
SOURCE_YEAR = "source_year"
DAYS_PER_YEAR = 365


class OccurrenceRecordError(ValueError):
    """A record the writer refuses, a file the reader refuses, or a rate asked of a record that cannot give one."""


@dataclass(frozen=True, eq=False)
class OccurrenceRecord:
    """The counts of events of each type in each year, observed or simulated.

    `counts` is a frame of one row per year with the whole-number columns `rain`, `surge`, `combined` and `any`
    (their sum); an observed record's frame also holds `first_day` and the three uncovered-day counts, a simulated
    record's holds `source_year`. `year_start` and `missing_day_limit` are the two values an observed record was built
    with and `covered_days` is the joint calendar's covered-day total; a simulated record leaves all three at None
    unless its route carries them over. `observed_year_count` and `distinct_count_vectors` describe a simulated
    record (None for an observed one). Two records are equal when their fields are and their frames hold the same
    values. An observed record built by `observed_record` also declares `occurrence_model` (the name of a conversion
    registered in `event_frequency_assessment.conversions`) and `population` (the identifier of the eligible-event
    population its events are drawn from); `record_year_count` and the event rate `event_rate` (lambda) are read off it.
    """

    kind: str
    counts: pd.DataFrame
    year_count: int
    year_start: str | None = None
    missing_day_limit: int | None = None
    covered_days: int | None = None
    observed_year_count: int | None = None
    distinct_count_vectors: int | None = None
    occurrence_model: str | None = None
    population: str | None = None

    def __eq__(self, other: object) -> bool:
        """Equal fields and frames of equal values and columns; a frame's index labels are not compared."""
        if not isinstance(other, OccurrenceRecord):
            return NotImplemented
        same_fields = all(
            getattr(self, name) == getattr(other, name) for name in self.__dataclass_fields__ if name != "counts"
        )
        return same_fields and self.counts.reset_index(drop=True).equals(other.counts.reset_index(drop=True))

    __hash__ = None  # type: ignore[assignment]  (a frame is not hashable)

    @property
    def record_year_count(self) -> int:
        """The number of record years the record holds: the year count."""
        return self.year_count

    @property
    def event_rate(self) -> float | None:
        """The event rate lambda: the record's events of every type per record year; None for a record with no year."""
        if self.year_count <= 0 or "any" not in self.counts.columns:
            return None
        return int(self.counts["any"].sum()) / self.year_count

    def to_document(self) -> dict[str, Any]:
        """The record as plain data: its fields and one dict per row, in the form `from_document` reads."""
        required = [*COUNT_COLUMNS, *(OBSERVED_COLUMNS if self.kind == OBSERVED else (SOURCE_YEAR,))]
        absent = [column for column in required if column not in self.counts.columns]
        if absent:
            raise OccurrenceRecordError(f"the {self.kind} record's frame holds no column {', '.join(absent)}")
        rows = []
        for _, row in self.counts.iterrows():
            values: dict[str, Any] = {column: int(row[column]) for column in COUNT_COLUMNS}
            if self.kind == OBSERVED:
                values[FIRST_DAY] = pd.Timestamp(row[FIRST_DAY]).date().isoformat()
                for column in OBSERVED_COLUMNS[1:]:
                    values[column] = int(row[column])
            else:
                values[SOURCE_YEAR] = None if pd.isna(row[SOURCE_YEAR]) else int(row[SOURCE_YEAR])
            rows.append(values)
        return {
            "kind": self.kind,
            "year_count": self.year_count,
            "year_start": self.year_start,
            "missing_day_limit": self.missing_day_limit,
            "covered_days": self.covered_days,
            "observed_year_count": self.observed_year_count,
            "distinct_count_vectors": self.distinct_count_vectors,
            "occurrence_model": self.occurrence_model,
            "population": self.population,
            "record_year_count": self.record_year_count,
            "lambda": self.event_rate,
            "rows": rows,
        }

    @classmethod
    def from_document(cls, document: Mapping[str, Any]) -> OccurrenceRecord:
        """The record a document describes, refusing a document outside the form and naming the field."""
        if not isinstance(document, Mapping):
            raise OccurrenceRecordError("the document is not a mapping")
        kind = document.get("kind")
        if kind not in KINDS:
            raise OccurrenceRecordError(f"field kind is {kind!r}, not one of {', '.join(KINDS)}")
        year_count = _whole(document, "year_count")
        optional = {
            name: _whole(document, name, allow_none=True)
            for name in ("missing_day_limit", "covered_days", "observed_year_count", "distinct_count_vectors")
        }
        year_start = document.get("year_start")
        if year_start is not None:
            try:
                parse_year_start(year_start)
            except ValueError as error:
                raise OccurrenceRecordError(f"field year_start is {year_start!r}: {error}") from None
        rows = document.get("rows")
        if not isinstance(rows, list):
            raise OccurrenceRecordError("field rows is not a list")
        extra = OBSERVED_COLUMNS if kind == OBSERVED else (SOURCE_YEAR,)
        records = []
        for position, row in enumerate(rows):
            if not isinstance(row, Mapping):
                raise OccurrenceRecordError(f"field rows[{position}] is not a mapping")
            values: dict[str, Any] = {}
            for column in COUNT_COLUMNS:
                values[column] = _whole(row, column, where=f"rows[{position}].")
            if values["any"] != sum(values[column] for column in EVENT_TYPES):
                raise OccurrenceRecordError(
                    f"field rows[{position}].any is not the sum of {', '.join(EVENT_TYPES[:-1])} and {EVENT_TYPES[-1]}"
                )
            if kind == OBSERVED:
                values[FIRST_DAY] = _day(row, f"rows[{position}].")
                for column in OBSERVED_COLUMNS[1:]:
                    values[column] = _whole(row, column, where=f"rows[{position}].")
            else:
                values[SOURCE_YEAR] = _whole(row, SOURCE_YEAR, where=f"rows[{position}].", allow_none=True)
            records.append(values)
        if year_count != len(records):
            raise OccurrenceRecordError(f"field year_count is {year_count} but field rows holds {len(records)} row(s)")
        columns = [*COUNT_COLUMNS, *extra]
        counts = pd.DataFrame(records, columns=columns)
        if kind == OBSERVED:
            counts[FIRST_DAY] = pd.to_datetime(counts[FIRST_DAY])
        else:
            counts[SOURCE_YEAR] = counts[SOURCE_YEAR].astype("Int64")
        occurrence_model = _text(document, "occurrence_model")
        if occurrence_model is not None:
            require_registered_model(occurrence_model)
        return cls(
            kind,
            counts,
            year_count,
            year_start=year_start,
            occurrence_model=occurrence_model,
            population=_text(document, "population"),
            **optional,
        )


def require_registered_model(occurrence_model: str) -> str:
    """The occurrence model name `occurrence_model`, refused by name when no conversion of that name is registered."""
    if not isinstance(occurrence_model, str) or occurrence_model not in registered():
        raise OccurrenceRecordError(
            f"the occurrence model {occurrence_model!r} is not a registered conversion; the registered names are "
            f"{', '.join(registered())}"
        )
    return occurrence_model


def _text(mapping: Mapping[str, Any], name: str) -> str | None:
    """The text the mapping holds under `name`, or None when absent; a value that is not text is refused by name."""
    value = mapping.get(name)
    if value is not None and not isinstance(value, str):
        raise OccurrenceRecordError(f"field {name} is {value!r}, not text")
    return value


def _whole(mapping: Mapping[str, Any], name: str, *, where: str = "", allow_none: bool = False) -> int | None:
    """The whole number the mapping holds under `name`, or None where allowed, naming `where + name` when it is neither."""
    value = mapping.get(name)
    if value is None and allow_none:
        return None
    if isinstance(value, bool) or not isinstance(value, int):
        raise OccurrenceRecordError(f"field {where}{name} is {value!r}, not a whole number")
    return value


def _day(mapping: Mapping[str, Any], where: str) -> str:
    """The calendar day the mapping holds under `first_day`, written `YYYY-MM-DD`, or a refusal naming the field."""
    value = mapping.get(FIRST_DAY)
    try:
        if not isinstance(value, str) or len(value) != 10:
            raise ValueError(value)
        pd.Timestamp(value)
    except ValueError:
        raise OccurrenceRecordError(f"field {where}{FIRST_DAY} is {value!r}, not a day written YYYY-MM-DD") from None
    return value


def write_occurrence_record(record: OccurrenceRecord, path: Path | str, *, synthetic_years: int | None = None) -> None:
    """Write `record` to `path` as JSON, refusing a record that does not agree with itself or with the configured years.

    Refused, each naming what disagrees: a year count that differs from the frame's rows; an observed record with no
    row, naming its own `year_start` and `missing_day_limit`; and a simulated record whose year count differs from
    `synthetic_years` when that is given. A simulated record with event-free years is written with every row.
    """
    if record.year_count != len(record.counts):
        raise OccurrenceRecordError(
            f"the record's year count is {record.year_count} but its frame holds {len(record.counts)} row(s)"
        )
    if record.kind == OBSERVED and len(record.counts) == 0:
        raise OccurrenceRecordError(
            f"the observed record holds no record year: year_start {record.year_start!r} with "
            f"missing_day_limit {record.missing_day_limit!r} leaves every year over the limit"
        )
    if record.kind == SIMULATED and synthetic_years is not None and record.year_count != synthetic_years:
        raise OccurrenceRecordError(
            f"the simulated record holds {record.year_count} year(s) but {synthetic_years} are configured"
        )
    Path(path).write_text(json.dumps(record.to_document(), indent=2), encoding="utf-8")


def _reject_duplicate_keys(pairs: list[tuple[str, object]]) -> dict[str, object]:
    """The `json` object-pairs hook that refuses a repeated JSON object key naming the key."""
    result: dict[str, object] = {}
    for key, value in pairs:
        if key in result:
            raise OccurrenceRecordError(f"the file repeats the JSON object key {key!r}")
        result[key] = value
    return result


def read_occurrence_record(path: Path | str) -> OccurrenceRecord:
    """The record a file written by `write_occurrence_record` holds, refusing a file outside the form, naming the field."""
    try:
        document = json.loads(Path(path).read_text(encoding="utf-8"), object_pairs_hook=_reject_duplicate_keys)
    except json.JSONDecodeError as error:
        raise OccurrenceRecordError(f"{path} is not JSON: {error}") from None
    return OccurrenceRecord.from_document(document)


def _total(record: OccurrenceRecord, event_type: str) -> int:
    """The record's total count of one type, refusing a name that is not one of the three types."""
    if event_type not in EVENT_TYPES:
        raise OccurrenceRecordError(f"event type {event_type!r} is not one of {', '.join(EVENT_TYPES)}")
    return int(record.counts[event_type].sum())


@pair_side(pair="event-occurrence-modelling.event-rate", side="current")
def rate(record: OccurrenceRecord, event_type: str) -> float:
    """The events of `event_type` per year: that type's total in the record over the record's year count.

    The type must be one of `rain`, `surge` and `combined`; no function returns one rate for all types. A record
    holding no year has no rate and is refused.
    """
    total = _total(record, event_type)
    if record.year_count <= 0:
        raise OccurrenceRecordError(f"a record of {record.year_count} year(s) has no rate")
    return total / record.year_count


@pair_side(pair="event-occurrence-modelling.event-rate", side="pre_refactor")
def rate_over_covered_days(record: OccurrenceRecord, event_type: str) -> float:
    """The legacy rate: the type's total over the record's covered days divided by 365.

    The legacy function took the number of days the joint calendar covers as the length of the record, so a year
    with days missing shortens the record and raises the rate. An observed record without `covered_days` is refused.
    """
    total = _total(record, event_type)
    if record.covered_days is None or record.covered_days <= 0:
        raise OccurrenceRecordError(
            f"the record's covered days are {record.covered_days!r}, so it has no covered-day rate"
        )
    return total / (record.covered_days / DAYS_PER_YEAR)
