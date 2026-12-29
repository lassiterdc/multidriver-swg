"""The slot table, the candidate pools and the rejected draws: the one writer and the one reader of each file.

`write_slot_table` and `read_slot_table` carry the slot table `event_slots.json` between rows: a JSON object holding a
`slots` list of `event_type`, `year` and `event_number` objects. `write_candidate_pools` and `read_candidate_pools`
carry each type's kept pool `candidate_pools.json`: a JSON object under `pools` keyed by event type, each value holding
the counts of vectors `drawn`, `invalid` and given another type (`other_type`), the statistic names (`statistics`, when
the pool holds columns) and the kept `vectors` in draw order. `write_rejected_draws` and `read_rejected_draws` carry
`rejected_draws.json`: a JSON object under `rejected` holding, per type, the numbers drawn, invalid and of another type
and the vectors rejected. A rejected vector's coordinate may be null, an invalid draw the joint model's sampler
leaves NaN; a candidate pool's vectors hold finite numbers only.

Each writer refuses a value outside the form and each reader refuses a malformed file, naming the field or key at fault
with `SlotFileError`. A reader returns the table or mapping the writer took, so a file read back equals what was
written, for a type with no slot too: a pool or a rejected-draw record with no vector keeps its statistic columns.
"""

from __future__ import annotations

import json
import math
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd

from multidriver_swg.event_occurrence_modelling.candidate_supply import CandidatePool
from multidriver_swg.event_occurrence_modelling.event_slots import EVENT_NUMBER, EVENT_TYPE, SLOT_COLUMNS, YEAR
from multidriver_swg.event_occurrence_modelling.occurrence_record import EVENT_TYPES

POOLS = "pools"
REJECTED = "rejected"
SLOTS = "slots"
STATISTICS = "statistics"
VECTORS = "vectors"
DRAWN = "drawn"
INVALID = "invalid"
OTHER_TYPE = "other_type"


class SlotFileError(ValueError):
    """A slot table, candidate pool or rejected-draw value the writer refuses, or a file the reader refuses."""


@dataclass(frozen=True, eq=False)
class RejectedDraws:
    """One type's rejected draws: the counts of vectors drawn, invalid and of another type, and the vectors rejected.

    `vectors` has one row per rejected vector and one column per statistic of the type's joint model; a coordinate the
    draw left invalid is NaN.
    """

    event_type: str
    drawn: int
    invalid: int
    other_type: int
    vectors: pd.DataFrame


def _event_type(value: object, where: str) -> str:
    """The event type `value`, refused by name when it is not one of `EVENT_TYPES`."""
    if not isinstance(value, str) or value not in EVENT_TYPES:
        raise SlotFileError(f"field {where} is {value!r}: an event type is one of {', '.join(EVENT_TYPES)}")
    return value


def _whole(value: object, where: str, *, minimum: int = 0) -> int:
    """The whole number `value` of at least `minimum`, refused by name otherwise."""
    if isinstance(value, bool) or not isinstance(value, int | np.integer) or int(value) < minimum:
        raise SlotFileError(f"field {where} is {value!r}: a whole number of at least {minimum}")
    return int(value)


def _finite(value: object, where: str) -> float:
    """The finite number `value` as a float, refused by name otherwise."""
    if isinstance(value, bool) or not isinstance(value, int | float | np.integer | np.floating):
        raise SlotFileError(f"field {where} is {value!r}: a finite number")
    number = float(value)
    if not math.isfinite(number):
        raise SlotFileError(f"field {where} is {value!r}: a finite number")
    return number


def _rejected_writer_coordinate(value: object, where: str) -> float | None:
    """One rejected coordinate for JSON: None for a missing (NaN) value, else the finite number `value`."""
    if value is None:
        return None
    if isinstance(value, bool) or not isinstance(value, int | float | np.integer | np.floating):
        raise SlotFileError(f"field {where} is {value!r}: a finite number or null")
    number = float(value)
    if math.isnan(number):
        return None
    if not math.isfinite(number):
        raise SlotFileError(f"field {where} is {value!r}: a finite number or null")
    return number


def _rejected_reader_coordinate(value: object, where: str) -> float:
    """One rejected coordinate read from JSON: NaN for null, else the finite number `value`."""
    if value is None:
        return math.nan
    if isinstance(value, bool) or not isinstance(value, int | float):
        raise SlotFileError(f"field {where} is {value!r}: a finite number or null")
    number = float(value)
    if math.isinf(number):
        raise SlotFileError(f"field {where} is {value!r}: a finite number or null")
    return number


def _statistic_names(raw: object, where: str) -> tuple[str, ...]:
    """The non-empty list of unique statistic names `raw`, refused by name otherwise."""
    if not isinstance(raw, list) or not raw or not all(isinstance(name, str) and name.strip() for name in raw):
        raise SlotFileError(f"field {where} is {raw!r}: a non-empty list of statistic names")
    if len(set(raw)) != len(raw):
        raise SlotFileError(f"field {where} repeats a statistic name: {raw!r}")
    return tuple(raw)


def _vector_columns(vectors: object, where: str) -> tuple[str, ...]:
    """The statistic columns of the vector table `vectors`, refusing a column name that is not non-empty text."""
    if not isinstance(vectors, pd.DataFrame):
        raise SlotFileError(f"field {where} is {type(vectors).__name__}: a vector table")
    columns = list(vectors.columns)
    for name in columns:
        if not isinstance(name, str) or not name.strip():
            raise SlotFileError(f"field {where} has the statistic name {name!r}: non-empty text")
    if len(set(columns)) != len(columns):
        raise SlotFileError(f"field {where} repeats a statistic name: {columns!r}")
    return tuple(columns)


def _vector_rows(
    vectors: pd.DataFrame, columns: tuple[str, ...], where: str, *, rejected: bool = False
) -> list[dict[str, float | None]]:
    """One JSON object per row of `vectors`, holding each statistic's value (null for a missing rejected coordinate)."""
    convert = _rejected_writer_coordinate if rejected else _finite
    rows: list[dict[str, float | None]] = []
    for position, (_, row) in enumerate(vectors.iterrows()):
        rows.append({name: convert(row[name], f"{where}[{position}].{name}") for name in columns})
    return rows


def _vectors(raw: object, columns: tuple[str, ...] | None, where: str, *, rejected: bool = False) -> pd.DataFrame:
    """The vector table a JSON list of vector objects describes, named `columns` or the first object's keys."""
    if not isinstance(raw, list):
        raise SlotFileError(f"field {where} is {type(raw).__name__}: a list of vector objects")
    convert = _rejected_reader_coordinate if rejected else _finite
    rows: list[dict[str, float]] = []
    expected = columns
    for position, item in enumerate(raw):
        if not isinstance(item, Mapping):
            raise SlotFileError(f"field {where}[{position}] is {item!r}: a vector object")
        if expected is None:
            expected = tuple(item)
        missing = [name for name in expected if name not in item]
        extra = [name for name in item if name not in expected]
        if missing or extra:
            faults = []
            if missing:
                faults.append("lacks " + ", ".join(repr(name) for name in missing))
            if extra:
                faults.append("holds unexpected " + ", ".join(repr(name) for name in extra))
            raise SlotFileError(f"field {where}[{position}] " + " and ".join(faults))
        rows.append({name: convert(item[name], f"{where}[{position}].{name}") for name in expected})
    return pd.DataFrame(rows, columns=list(expected or ()), dtype=float)


def _reject_duplicate_keys(pairs: list[tuple[str, object]]) -> dict[str, object]:
    """The `json` object-pairs hook that refuses a repeated JSON object key naming the key."""
    result: dict[str, object] = {}
    for key, value in pairs:
        if key in result:
            raise SlotFileError(f"the file repeats the JSON object key {key!r}")
        result[key] = value
    return result


def _write(path: Path | str, document: object) -> None:
    """Write `document` to `path` as indented JSON that holds no NaN or infinity."""
    Path(path).write_text(json.dumps(document, indent=2, allow_nan=False), encoding="utf-8")


def _load(path: Path | str) -> object:
    """The JSON document a file holds, refusing an unreadable or non-UTF-8 file, non-JSON text or a repeated object key."""
    try:
        text = Path(path).read_text(encoding="utf-8")
    except UnicodeDecodeError as error:
        raise SlotFileError(f"{path} cannot be read as UTF-8 text: {error}") from None
    except OSError as error:
        raise SlotFileError(f"{path} cannot be read: {error}") from None
    try:
        return json.loads(text, object_pairs_hook=_reject_duplicate_keys)
    except json.JSONDecodeError as error:
        raise SlotFileError(f"{path} is not JSON: {error}") from None


def _mapping(document: object, role: str) -> Mapping[str, Any]:
    """`document` as a mapping, refused naming `role` when it is not a JSON object."""
    if not isinstance(document, Mapping):
        raise SlotFileError(f"the document holds {type(document).__name__}: {role} is a JSON object")
    return document


def _slot_rows(raw: object, where: str) -> list[dict[str, object]]:
    """One slot object per item of the list `raw`, refusing a repeated key, an unknown type or a missing field."""
    if not isinstance(raw, list):
        raise SlotFileError(f"field {where} is not a list")
    rows: list[dict[str, object]] = []
    seen: set[tuple[str, int, int]] = set()
    for position, item in enumerate(raw):
        if not isinstance(item, Mapping):
            raise SlotFileError(f"field {where}[{position}] is {item!r}: a slot object")
        event_type = _event_type(item.get(EVENT_TYPE), f"{where}[{position}].{EVENT_TYPE}")
        year = _whole(item.get(YEAR), f"{where}[{position}].{YEAR}")
        number = _whole(item.get(EVENT_NUMBER), f"{where}[{position}].{EVENT_NUMBER}", minimum=1)
        key = (event_type, year, number)
        if key in seen:
            raise SlotFileError(f"field {where}[{position}] repeats the slot key {key!r}")
        seen.add(key)
        rows.append({EVENT_TYPE: event_type, YEAR: year, EVENT_NUMBER: number})
    return rows


def write_slot_table(slots: pd.DataFrame, path: Path | str) -> None:
    """Write the slot table `slots` to `path` as JSON, refusing a missing column, an unknown type or a repeated key."""
    if not isinstance(slots, pd.DataFrame):
        raise SlotFileError(f"the slot table is {type(slots).__name__}: a frame keyed by {', '.join(SLOT_COLUMNS)}")
    absent = [column for column in SLOT_COLUMNS if column not in slots.columns]
    if absent:
        raise SlotFileError(f"the slot table holds no column {', '.join(absent)}")
    raw = [
        {EVENT_TYPE: row[EVENT_TYPE], YEAR: row[YEAR], EVENT_NUMBER: row[EVENT_NUMBER]} for _, row in slots.iterrows()
    ]
    _write(path, {SLOTS: _slot_rows(raw, SLOTS)})


def read_slot_table(path: Path | str) -> pd.DataFrame:
    """The slot table the file holds, refusing a malformed file and naming the field."""
    document = _mapping(_load(path), "the slot table")
    if SLOTS not in document:
        raise SlotFileError(f"field {SLOTS} is absent: the slot table is a JSON object holding {SLOTS}")
    rows = _slot_rows(document[SLOTS], SLOTS)
    frame = pd.DataFrame(rows, columns=list(SLOT_COLUMNS))
    return frame.astype({EVENT_TYPE: object, YEAR: "int64", EVENT_NUMBER: "int64"})


def write_candidate_pools(pools: Mapping[str, CandidatePool], path: Path | str) -> None:
    """Write each type's candidate pool `pools` to `path` as JSON, refusing an unknown type or a malformed pool."""
    if not isinstance(pools, Mapping):
        raise SlotFileError(f"the pools are {type(pools).__name__}: a mapping from event type to its pool")
    document: dict[str, object] = {}
    for key, pool in pools.items():
        event_type = _event_type(key, "pools key")
        if not isinstance(pool, CandidatePool):
            raise SlotFileError(f"field pools[{event_type!r}] is {type(pool).__name__}: a candidate pool")
        if pool.event_type != event_type:
            raise SlotFileError(f"field pools[{event_type!r}] holds the pool of {pool.event_type!r}")
        where = f"pools[{event_type!r}]"
        columns = _vector_columns(pool.vectors, f"{where}.{VECTORS}")
        entry: dict[str, object] = {
            DRAWN: _whole(pool.drawn, f"{where}.{DRAWN}"),
            INVALID: _whole(pool.invalid, f"{where}.{INVALID}"),
            OTHER_TYPE: _whole(pool.other_type, f"{where}.{OTHER_TYPE}"),
            VECTORS: _vector_rows(pool.vectors, columns, f"{where}.{VECTORS}"),
        }
        if columns:
            entry[STATISTICS] = list(columns)
        document[event_type] = entry
    _write(path, {POOLS: document})


def read_candidate_pools(path: Path | str) -> dict[str, CandidatePool]:
    """The candidate pool of each type the file holds, refusing a malformed file and naming the field."""
    document = _mapping(_load(path), "the candidate pools")
    raw = document.get(POOLS)
    if not isinstance(raw, Mapping):
        raise SlotFileError(f"field {POOLS} is not an object: the candidate pools are a JSON object of {POOLS}")
    pools: dict[str, CandidatePool] = {}
    for key, item in raw.items():
        event_type = _event_type(key, "pools key")
        where = f"pools[{event_type!r}]"
        if not isinstance(item, Mapping):
            raise SlotFileError(f"field {where} is {item!r}: an object")
        columns = _statistic_names(item[STATISTICS], f"{where}.{STATISTICS}") if STATISTICS in item else None
        if VECTORS not in item:
            raise SlotFileError(f"field {where}.{VECTORS} is absent")
        vectors = _vectors(item[VECTORS], columns, f"{where}.{VECTORS}")
        pools[event_type] = CandidatePool(
            event_type,
            vectors,
            _whole(item.get(DRAWN), f"{where}.{DRAWN}"),
            _whole(item.get(INVALID), f"{where}.{INVALID}"),
            _whole(item.get(OTHER_TYPE), f"{where}.{OTHER_TYPE}"),
        )
    return pools


def write_rejected_draws(rejected: Mapping[str, RejectedDraws], path: Path | str) -> None:
    """Write the per-type rejected draws `rejected` to `path` as JSON, refusing an unknown type or a malformed entry."""
    if not isinstance(rejected, Mapping):
        raise SlotFileError(f"the rejected draws are {type(rejected).__name__}: a mapping from event type to its draws")
    entries: list[dict[str, object]] = []
    for key, draws in rejected.items():
        event_type = _event_type(key, "rejected event type")
        where = f"rejected[{event_type!r}]"
        if not isinstance(draws, RejectedDraws):
            raise SlotFileError(f"field {where} is {type(draws).__name__}: the rejected draws of one type")
        if draws.event_type != event_type:
            raise SlotFileError(f"field {where} holds the draws of {draws.event_type!r}")
        columns = _vector_columns(draws.vectors, f"{where}.{VECTORS}")
        entry: dict[str, object] = {
            EVENT_TYPE: event_type,
            DRAWN: _whole(draws.drawn, f"{where}.{DRAWN}"),
            INVALID: _whole(draws.invalid, f"{where}.{INVALID}"),
            OTHER_TYPE: _whole(draws.other_type, f"{where}.{OTHER_TYPE}"),
            VECTORS: _vector_rows(draws.vectors, columns, f"{where}.{VECTORS}", rejected=True),
        }
        if columns:
            entry[STATISTICS] = list(columns)
        entries.append(entry)
    _write(path, {REJECTED: entries})


def read_rejected_draws(path: Path | str) -> dict[str, RejectedDraws]:
    """The rejected draws of each type the file holds, refusing a malformed file and naming the field."""
    document = _mapping(_load(path), "the rejected draws")
    raw = document.get(REJECTED)
    if not isinstance(raw, list):
        raise SlotFileError(f"field {REJECTED} is not a list: the rejected draws are a JSON list")
    rejected: dict[str, RejectedDraws] = {}
    for position, item in enumerate(raw):
        where = f"{REJECTED}[{position}]"
        if not isinstance(item, Mapping):
            raise SlotFileError(f"field {where} is {item!r}: an object")
        event_type = _event_type(item.get(EVENT_TYPE), f"{where}.{EVENT_TYPE}")
        if event_type in rejected:
            raise SlotFileError(f"field {where} repeats the event type {event_type!r}")
        columns = _statistic_names(item[STATISTICS], f"{where}.{STATISTICS}") if STATISTICS in item else None
        if VECTORS not in item:
            raise SlotFileError(f"field {where}.{VECTORS} is absent")
        vectors = _vectors(item[VECTORS], columns, f"{where}.{VECTORS}", rejected=True)
        rejected[event_type] = RejectedDraws(
            event_type,
            _whole(item.get(DRAWN), f"{where}.{DRAWN}"),
            _whole(item.get(INVALID), f"{where}.{INVALID}"),
            _whole(item.get(OTHER_TYPE), f"{where}.{OTHER_TYPE}"),
            vectors,
        )
    return rejected


__all__ = [
    "SlotFileError",
    "RejectedDraws",
    "read_candidate_pools",
    "read_rejected_draws",
    "read_slot_table",
    "write_candidate_pools",
    "write_rejected_draws",
    "write_slot_table",
]
