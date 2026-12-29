"""The validation rule's inputs: the published artifacts the validation design names, read and refused by name.

The rule opens only the files its caller hands it under the published input names and recomputes none of them. The
observed record, event set and modelled statistics come from their published JSON documents; the observed and
simulated occurrence records, the simulated-side labels,
the commensurability evidence and the modelled-statistic artifact are read from their published files; the slot
table, the candidate pools and the rejected draws are read through the one readers `event_occurrence_modelling.slot_files`
holds, and nothing here parses those three; and the
synthesis statistics table and the synthetic forcing series are read from the NetCDF-4 files `timeseries-synthesis`
publishes under `synthesis_statistics.json` and `synthetic_forcing.json`. The simulated events' types are read from
the published labels keyed by slot key and are never assigned here: a missing or malformed label refuses the run
naming the label input.

A missing required input, an unreadable file, a malformed document, a duplicate key or a simulated event with no
published label is refused with an `InputError` naming the input (by its published file name) and, where useful, the
field or key at fault. The reader does not compute a label, a count or a statistic: it only reads and checks.
"""

from __future__ import annotations

import json
import math
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from types import MappingProxyType
from typing import TYPE_CHECKING, Any

import pandas as pd
import xarray as xr

from multidriver_swg.combined_event_identification.pairing import EventType

if TYPE_CHECKING:
    from multidriver_swg.event_occurrence_modelling.candidate_supply import CandidatePool
    from multidriver_swg.event_occurrence_modelling.slot_files import RejectedDraws

OBSERVED_RECORD = "observed_record.json"
EVENT_SET = "event_set.json"
OBSERVED_OCCURRENCE = "observed_occurrence.json"
SIMULATED_OCCURRENCE = "simulated_occurrence.json"
EVENT_SLOTS = "event_slots.json"
CANDIDATE_POOLS = "candidate_pools.json"
REJECTED_DRAWS = "rejected_draws.json"
SYNTHESIS_STATISTICS = "synthesis_statistics.json"
SYNTHETIC_FORCING = "synthetic_forcing.json"
SIMULATED_LABELS = "simulated_labels.json"
COMMENSURABILITY = "commensurability.json"
MODELLED_STATISTICS = "modelled_statistics.json"

REQUIRED_INPUTS: tuple[str, ...] = (
    OBSERVED_RECORD,
    EVENT_SET,
    OBSERVED_OCCURRENCE,
    SIMULATED_OCCURRENCE,
    EVENT_SLOTS,
    CANDIDATE_POOLS,
    REJECTED_DRAWS,
    SYNTHESIS_STATISTICS,
    SYNTHETIC_FORCING,
    SIMULATED_LABELS,
    COMMENSURABILITY,
    MODELLED_STATISTICS,
)

EVENT_CLASSES: tuple[str, ...] = tuple(member.value for member in EventType)
OCCURRENCE_COLUMNS: tuple[str, ...] = (*EVENT_CLASSES, "any")
_ASSIGNED = "assigned"
_REALIZED_SUFFIX = "__realized"
_MASK_SUFFIX = "_is_missing"


class InputError(ValueError):
    """A validation input this reader refuses, naming the input and the field or key at fault."""


@dataclass(frozen=True)
class ObservedEvent:
    """One observed event from `event_set.json`: its id, published class and observed statistic values."""

    identifier: str
    event_class: str
    statistics: Mapping[str, float | None]

    def __post_init__(self) -> None:
        object.__setattr__(self, "statistics", MappingProxyType(dict(self.statistics)))


@dataclass(frozen=True)
class SimulatedEvent:
    """One assigned simulated event: its slot key, published label and realized statistic values."""

    slot_key: str
    event_class: str
    statistics: Mapping[str, float | None]

    def __post_init__(self) -> None:
        object.__setattr__(self, "statistics", MappingProxyType(dict(self.statistics)))


@dataclass(frozen=True)
class Slot:
    """One row of the published slot table: type, synthetic year and number within the year."""

    event_type: str
    year: int
    event_number: int


@dataclass(frozen=True)
class OccurrenceCounts:
    """One published occurrence record: its kind, year count and year rows."""

    kind: str
    year_count: int
    rows: tuple[Mapping[str, object], ...]

    def values(self, event_type: str) -> tuple[int, ...]:
        """The record's yearly counts of `event_type`, in row order; empty when the record holds no column for it."""
        if event_type not in OCCURRENCE_COLUMNS:
            return ()
        return tuple(int(row[event_type]) for row in self.rows)


@dataclass(frozen=True, eq=False)
class ValidationInputs:
    """Every input the validation rule reads, loaded and checked, and the paths they were read from."""

    paths: Mapping[str, Path]
    observed_record: Mapping[str, object]
    observed_events: tuple[ObservedEvent, ...]
    observed_occurrence: OccurrenceCounts
    simulated_occurrence: OccurrenceCounts
    slots: tuple[Slot, ...]
    candidate_pools: Mapping[str, CandidatePool]
    rejected_draws: Mapping[str, RejectedDraws]
    synthesis_statistics: pd.DataFrame
    synthetic_forcing: xr.Dataset
    simulated_labels: Mapping[str, str]
    simulated_events: tuple[SimulatedEvent, ...]
    commensurability: Mapping[str, object]
    modelled_statistics: Mapping[str, tuple[str, ...]]

    def __post_init__(self) -> None:
        object.__setattr__(self, "paths", MappingProxyType(dict(self.paths)))
        object.__setattr__(self, "simulated_labels", MappingProxyType(dict(self.simulated_labels)))
        object.__setattr__(
            self,
            "modelled_statistics",
            MappingProxyType({name: tuple(statistics) for name, statistics in self.modelled_statistics.items()}),
        )

    @property
    def classes(self) -> tuple[str, ...]:
        """The published event classes the modelled-statistic artifact determines, in its order."""
        return tuple(self.modelled_statistics)

    def path(self, name: str) -> Path:
        """The path of the required input `name`."""
        try:
            return self.paths[name]
        except KeyError as error:
            raise InputError(f"input {name!r} was not read: the reader holds {sorted(self.paths)}") from error


def _artifact_paths(inputs: object) -> dict[str, Path]:
    """Resolve an inputs mapping or an iterable of paths to one path per required input name."""
    if isinstance(inputs, Mapping):
        given: dict[str, Path] = {}
        for key, value in inputs.items():
            if not isinstance(key, str):
                raise InputError(f"an input key is {key!r}: inputs are keyed by artifact file name")
            name = key if key in REQUIRED_INPUTS else Path(key).name
            try:
                given[name] = Path(value)
            except TypeError as error:
                raise InputError(f"input {key!r} carries path {value!r}, which is not a path") from error
    elif isinstance(inputs, str | Path):
        directory = Path(inputs)
        if not directory.is_dir():
            raise InputError(f"inputs {directory!r} is not a mapping of the required inputs or a directory")
        given = {name: directory / name for name in REQUIRED_INPUTS}
    elif isinstance(inputs, Iterable):
        given = {}
        for value in inputs:
            path = Path(value)
            name = path.name
            if name in REQUIRED_INPUTS:
                given[name] = path
    else:
        raise InputError(f"inputs {inputs!r} is {type(inputs).__name__}: it is a mapping of artifact name to path")
    missing = [name for name in REQUIRED_INPUTS if name not in given]
    if missing:
        raise InputError(f"missing required input(s): {', '.join(missing)}")
    return {name: given[name] for name in REQUIRED_INPUTS}


def _reject_duplicate_keys(name: str):
    """Return a `json` object-pairs hook that refuses a repeated object key, naming the input."""

    def hook(pairs: list[tuple[str, object]]) -> dict[str, object]:
        result: dict[str, object] = {}
        for key, value in pairs:
            if key in result:
                raise InputError(f"input {name!r} repeats the JSON object key {key!r}")
            result[key] = value
        return result

    return hook


def _read_json(inputs: Mapping[str, Path], name: str) -> object:
    path = inputs[name]
    try:
        text = path.read_text(encoding="utf-8")
    except UnicodeDecodeError as error:
        raise InputError(f"input {name!r} at {str(path)!r} cannot be read as UTF-8 text: {error}") from error
    except OSError as error:
        raise InputError(f"input {name!r} at {str(path)!r} cannot be read: {error}") from error
    try:
        return json.loads(text, object_pairs_hook=_reject_duplicate_keys(name))
    except json.JSONDecodeError as error:
        raise InputError(f"input {name!r} at {str(path)!r} is not JSON: {error}") from error


def _mapping(document: object, name: str, role: str) -> Mapping[str, object]:
    if not isinstance(document, Mapping):
        raise InputError(f"input {name!r} holds {type(document).__name__} where {role} is a JSON object")
    return document


def _finite_number_or_none(value: object, name: str, field: str) -> float | None:
    if value is None:
        return None
    if isinstance(value, bool) or not isinstance(value, int | float):
        raise InputError(f"input {name!r} field {field!r} is {value!r}, which is neither a number nor null")
    number = float(value)
    if not math.isfinite(number):
        raise InputError(f"input {name!r} field {field!r} is {value!r}, which is not finite")
    return number


def _whole(value: object, name: str, field: str, *, minimum: int = 0) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value < minimum:
        raise InputError(f"input {name!r} field {field!r} is {value!r}: a whole number of at least {minimum}")
    return value


def _nonempty_text(value: object, name: str, field: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise InputError(f"input {name!r} field {field!r} is {value!r}: non-empty text")
    return value


def _read_observed_record(inputs: Mapping[str, Path]) -> Mapping[str, object]:
    document = _mapping(_read_json(inputs, OBSERVED_RECORD), OBSERVED_RECORD, "the observed record")
    if not isinstance(document.get("assembled_candidates"), Mapping):
        raise InputError(
            f"input {OBSERVED_RECORD!r} holds no 'assembled_candidates' object: the observed record's candidate "
            "events are read from that field"
        )
    return MappingProxyType(dict(document))


def _read_event_set(inputs: Mapping[str, Path]) -> tuple[ObservedEvent, ...]:
    document = _mapping(_read_json(inputs, EVENT_SET), EVENT_SET, "the event set")
    raw = document.get("events")
    if not isinstance(raw, list):
        raise InputError(f"input {EVENT_SET!r} holds no 'events' list")
    events: list[ObservedEvent] = []
    seen: set[str] = set()
    for position, item in enumerate(raw):
        if not isinstance(item, Mapping):
            raise InputError(f"input {EVENT_SET!r} event {position} is {item!r}, not an object")
        identifier = _nonempty_text(item.get("id"), EVENT_SET, f"events[{position}].id")
        if identifier in seen:
            raise InputError(f"input {EVENT_SET!r} names the event {identifier!r} more than once")
        seen.add(identifier)
        event_class = _nonempty_text(item.get("class"), EVENT_SET, f"events[{position}].class")
        statistics = item.get("statistics")
        if not isinstance(statistics, Mapping):
            raise InputError(f"input {EVENT_SET!r} event {identifier!r} holds no 'statistics' object")
        values = {
            _nonempty_text(statistic, EVENT_SET, f"events[{identifier!r}].statistics key"): _finite_number_or_none(
                value, EVENT_SET, f"events[{identifier!r}].statistics[{statistic!r}]"
            )
            for statistic, value in statistics.items()
        }
        events.append(ObservedEvent(identifier, event_class, values))
    return tuple(events)


def _read_occurrence(inputs: Mapping[str, Path], name: str, expected_kind: str) -> OccurrenceCounts:
    document = _mapping(_read_json(inputs, name), name, f"the {expected_kind} occurrence record")
    kind = document.get("kind")
    if kind != expected_kind:
        raise InputError(f"input {name!r} states kind {kind!r}: it is {expected_kind!r}")
    year_count = _whole(document.get("year_count"), name, "year_count")
    raw_rows = document.get("rows")
    if not isinstance(raw_rows, list):
        raise InputError(f"input {name!r} holds no 'rows' list")
    if len(raw_rows) != year_count:
        raise InputError(f"input {name!r} states year_count {year_count} but holds {len(raw_rows)} row(s)")
    rows: list[Mapping[str, object]] = []
    for position, row in enumerate(raw_rows):
        if not isinstance(row, Mapping):
            raise InputError(f"input {name!r} row {position} is {row!r}, not an object")
        counts = {column: _whole(row.get(column), name, f"rows[{position}].{column}") for column in OCCURRENCE_COLUMNS}
        if counts["any"] != sum(counts[column] for column in EVENT_CLASSES):
            raise InputError(f"input {name!r} row {position} has 'any' not equal to {' + '.join(EVENT_CLASSES)}")
        rows.append(MappingProxyType(dict(row)))
    return OccurrenceCounts(expected_kind, year_count, tuple(rows))


def _read_slots(inputs: Mapping[str, Path]) -> tuple[Slot, ...]:
    """The slot table through its one reader, refused by name when the reader refuses the file."""
    from multidriver_swg.event_occurrence_modelling.slot_files import SlotFileError, read_slot_table

    path = inputs[EVENT_SLOTS]
    try:
        frame = read_slot_table(path)
    except SlotFileError as error:
        raise InputError(f"input {EVENT_SLOTS!r} at {str(path)!r} is malformed: {error}") from error
    return tuple(
        Slot(str(row.event_type), int(row.year), int(row.event_number)) for row in frame.itertuples(index=False)
    )


def _read_candidate_pools(inputs: Mapping[str, Path]) -> Mapping[str, CandidatePool]:
    """The candidate pools through their one reader, refused by name when the reader refuses the file."""
    from multidriver_swg.event_occurrence_modelling.slot_files import SlotFileError, read_candidate_pools

    path = inputs[CANDIDATE_POOLS]
    try:
        pools = read_candidate_pools(path)
    except SlotFileError as error:
        raise InputError(f"input {CANDIDATE_POOLS!r} at {str(path)!r} is malformed: {error}") from error
    return MappingProxyType(dict(pools))


def _read_rejected_draws(inputs: Mapping[str, Path]) -> Mapping[str, RejectedDraws]:
    """The rejected draws through their one reader, refused by name when the reader refuses the file."""
    from multidriver_swg.event_occurrence_modelling.slot_files import SlotFileError, read_rejected_draws

    path = inputs[REJECTED_DRAWS]
    try:
        draws = read_rejected_draws(path)
    except SlotFileError as error:
        raise InputError(f"input {REJECTED_DRAWS!r} at {str(path)!r} is malformed: {error}") from error
    return MappingProxyType(dict(draws))


def _read_modelled_statistics(inputs: Mapping[str, Path]) -> Mapping[str, tuple[str, ...]]:
    document = _mapping(_read_json(inputs, MODELLED_STATISTICS), MODELLED_STATISTICS, "the modelled statistics")
    classes = document.get("classes", document) if isinstance(document.get("classes"), Mapping) else document
    if not isinstance(classes, Mapping) or not classes:
        raise InputError(f"input {MODELLED_STATISTICS!r} holds no class-to-statistics mapping")
    modelled: dict[str, tuple[str, ...]] = {}
    for event_class, raw in classes.items():
        name = _nonempty_text(event_class, MODELLED_STATISTICS, "class")
        if not isinstance(raw, Sequence) or isinstance(raw, str | bytes) or not raw:
            raise InputError(
                f"input {MODELLED_STATISTICS!r} class {name!r} holds {raw!r}: an ordered non-empty list of statistics"
            )
        statistics: list[str] = []
        for statistic in raw:
            statistic_name = _nonempty_text(statistic, MODELLED_STATISTICS, f"{name} statistic")
            if "__" in statistic_name:
                raise InputError(
                    f"input {MODELLED_STATISTICS!r} class {name!r} names {statistic_name!r}, which holds '__'"
                )
            if statistic_name in statistics:
                raise InputError(f"input {MODELLED_STATISTICS!r} class {name!r} repeats statistic {statistic_name!r}")
            statistics.append(statistic_name)
        modelled[name] = tuple(statistics)
    return MappingProxyType(modelled)


def _read_simulated_labels(inputs: Mapping[str, Path]) -> Mapping[str, str]:
    document = _read_json(inputs, SIMULATED_LABELS)
    raw: object = document
    if isinstance(document, Mapping) and "labels" in document:
        raw = document["labels"]
    labels: dict[str, str] = {}
    if isinstance(raw, Mapping):
        for key, value in raw.items():
            slot_key = _nonempty_text(key, SIMULATED_LABELS, "label key")
            label = _nonempty_text(value, SIMULATED_LABELS, f"label for {slot_key!r}")
            if label not in EVENT_CLASSES:
                raise InputError(
                    f"input {SIMULATED_LABELS!r} labels simulated event {slot_key!r} {label!r}: a label is one of "
                    f"{', '.join(EVENT_CLASSES)}"
                )
            labels[slot_key] = label
    elif isinstance(raw, list):
        for position, item in enumerate(raw):
            if not isinstance(item, Mapping):
                raise InputError(f"input {SIMULATED_LABELS!r} label {position} is {item!r}, not an object")
            slot_key = _nonempty_text(
                item.get("slot_key", item.get("emission_identity")),
                SIMULATED_LABELS,
                f"labels[{position}].slot_key",
            )
            label = _nonempty_text(
                item.get("event_class", item.get("label")),
                SIMULATED_LABELS,
                f"labels[{position}].event_class",
            )
            if label not in EVENT_CLASSES:
                raise InputError(
                    f"input {SIMULATED_LABELS!r} labels simulated event {slot_key!r} {label!r}: a label is one of "
                    f"{', '.join(EVENT_CLASSES)}"
                )
            if slot_key in labels:
                raise InputError(f"input {SIMULATED_LABELS!r} repeats label for slot key {slot_key!r}")
            labels[slot_key] = label
    else:
        raise InputError(f"input {SIMULATED_LABELS!r} holds no labels object or list")
    return MappingProxyType(labels)


def _read_commensurability(inputs: Mapping[str, Path]) -> Mapping[str, object]:
    document = _mapping(_read_json(inputs, COMMENSURABILITY), COMMENSURABILITY, "the commensurability evidence")
    if not isinstance(document.get("matrix"), Mapping) or not isinstance(document.get("intervals"), Mapping):
        raise InputError(
            f"input {COMMENSURABILITY!r} holds no 'matrix' and 'intervals' objects: the commensurability evidence "
            "publishes both"
        )
    return MappingProxyType(dict(document))


def _read_statistics_table(path: Path) -> pd.DataFrame:
    """Read the `tables/statistics` group of the synthesis statistics NetCDF-4 file into a data frame."""
    try:
        with xr.open_dataset(path, group="tables/statistics", engine="netcdf4") as opened:
            loaded = opened.load()
    except Exception as error:  # noqa: BLE001 -- xarray/netCDF4 raise several file-format errors, named below
        raise InputError(
            f"input {SYNTHESIS_STATISTICS!r} at {str(path)!r} cannot be read as the statistics table: {error}"
        ) from error
    masks = {
        str(variable)[: -len(_MASK_SUFFIX)]: loaded[variable].to_numpy().astype(bool)
        for variable in loaded.data_vars
        if str(variable).endswith(_MASK_SUFFIX) and str(variable)[: -len(_MASK_SUFFIX)] in loaded.data_vars
    }
    columns: dict[str, Any] = {}
    for variable in loaded.data_vars:
        key = str(variable)
        if key.endswith(_MASK_SUFFIX) and key[: -len(_MASK_SUFFIX)] in loaded.data_vars:
            continue
        values = loaded[variable].to_numpy()
        if key in masks:
            values = values.astype(object)
            values[masks[key]] = None
        elif values.dtype.kind == "O":
            values = [None if isinstance(item, str) and item == "" else item for item in values]
        columns[key] = values
    frame = pd.DataFrame(columns)
    if not isinstance(frame, pd.DataFrame):  # pragma: no cover -- pandas always returns a DataFrame here
        raise InputError(f"input {SYNTHESIS_STATISTICS!r} at {str(path)!r} does not hold a table")
    return frame


def _read_forcing(path: Path) -> xr.Dataset:
    try:
        with xr.open_dataset(path, engine="netcdf4") as opened:
            return opened.load()
    except Exception as error:  # noqa: BLE001 -- xarray/netCDF4 raise several file-format errors, named below
        raise InputError(
            f"input {SYNTHETIC_FORCING!r} at {str(path)!r} cannot be read as a series dataset: {error}"
        ) from error


def _synthesis_statistics(inputs: Mapping[str, Path]) -> pd.DataFrame:
    path = inputs[SYNTHESIS_STATISTICS]
    try:
        size = path.stat().st_size
    except OSError as error:
        raise InputError(f"input {SYNTHESIS_STATISTICS!r} at {str(path)!r} cannot be read: {error}") from error
    if size == 0:
        raise InputError(f"input {SYNTHESIS_STATISTICS!r} at {str(path)!r} is empty: the statistics table is required")
    frame = _read_statistics_table(path)
    required = ("emission_identity", "candidate_outcome", "event_type")
    absent = [column for column in required if column not in frame.columns]
    if absent:
        raise InputError(f"input {SYNTHESIS_STATISTICS!r} at {str(path)!r} holds no column {', '.join(absent)}")
    return frame


def _synthetic_forcing(inputs: Mapping[str, Path]) -> xr.Dataset:
    path = inputs[SYNTHETIC_FORCING]
    try:
        size = path.stat().st_size
    except OSError as error:
        raise InputError(f"input {SYNTHETIC_FORCING!r} at {str(path)!r} cannot be read: {error}") from error
    if size == 0:
        raise InputError(f"input {SYNTHETIC_FORCING!r} at {str(path)!r} is empty: the forcing output is required")
    return _read_forcing(path)


def _simulated_events(
    frame: pd.DataFrame,
    labels: Mapping[str, str],
) -> tuple[SimulatedEvent, ...]:
    realized_columns = {
        str(column)[: -len(_REALIZED_SUFFIX)]: str(column)
        for column in frame.columns
        if str(column).endswith(_REALIZED_SUFFIX)
    }
    events: list[SimulatedEvent] = []
    seen: set[str] = set()
    for position, (_, row) in enumerate(frame.iterrows()):
        if str(row.get("candidate_outcome")) != _ASSIGNED:
            continue
        raw_key = row.get("emission_identity")
        if not isinstance(raw_key, str) or not raw_key.strip():
            raise InputError(f"input {SYNTHESIS_STATISTICS!r} assigned row {position} states no emission_identity")
        slot_key = raw_key
        if slot_key in seen:
            raise InputError(f"input {SYNTHESIS_STATISTICS!r} repeats assigned emission_identity {slot_key!r}")
        seen.add(slot_key)
        if slot_key not in labels:
            raise InputError(f"input {SIMULATED_LABELS!r} holds no label for simulated event {slot_key!r}")
        statistics: dict[str, float | None] = {}
        for statistic, column in realized_columns.items():
            value = row[column]
            if value is None or (isinstance(value, float) and math.isnan(value)) or pd.isna(value):
                statistics[statistic] = None
            else:
                statistics[statistic] = _finite_number_or_none(
                    float(value), SYNTHESIS_STATISTICS, f"row {position} statistic {statistic!r}"
                )
        events.append(SimulatedEvent(slot_key, labels[slot_key], statistics))
    return tuple(events)


def read_inputs(inputs: object) -> ValidationInputs:
    """Read and check every required input `inputs` names and return the loaded `ValidationInputs`."""
    paths = _artifact_paths(inputs)
    observed_record = _read_observed_record(paths)
    observed_events = _read_event_set(paths)
    observed_occurrence = _read_occurrence(paths, OBSERVED_OCCURRENCE, "observed")
    simulated_occurrence = _read_occurrence(paths, SIMULATED_OCCURRENCE, "simulated")
    slots = _read_slots(paths)
    candidate_pools = _read_candidate_pools(paths)
    rejected_draws = _read_rejected_draws(paths)
    modelled_statistics = _read_modelled_statistics(paths)
    simulated_labels = _read_simulated_labels(paths)
    commensurability = _read_commensurability(paths)
    statistics = _synthesis_statistics(paths)
    forcing = _synthetic_forcing(paths)
    simulated_events = _simulated_events(statistics, simulated_labels)
    return ValidationInputs(
        paths=paths,
        observed_record=observed_record,
        observed_events=observed_events,
        observed_occurrence=observed_occurrence,
        simulated_occurrence=simulated_occurrence,
        slots=slots,
        candidate_pools=candidate_pools,
        rejected_draws=rejected_draws,
        synthesis_statistics=statistics,
        synthetic_forcing=forcing,
        simulated_labels=simulated_labels,
        simulated_events=simulated_events,
        commensurability=commensurability,
        modelled_statistics=modelled_statistics,
    )


__all__ = [
    "CANDIDATE_POOLS",
    "COMMENSURABILITY",
    "EVENT_CLASSES",
    "EVENT_SET",
    "EVENT_SLOTS",
    "MODELLED_STATISTICS",
    "OBSERVED_OCCURRENCE",
    "OBSERVED_RECORD",
    "OCCURRENCE_COLUMNS",
    "REJECTED_DRAWS",
    "REQUIRED_INPUTS",
    "SIMULATED_LABELS",
    "SIMULATED_OCCURRENCE",
    "SYNTHESIS_STATISTICS",
    "SYNTHETIC_FORCING",
    "InputError",
    "ObservedEvent",
    "OccurrenceCounts",
    "SimulatedEvent",
    "Slot",
    "ValidationInputs",
    "read_inputs",
]
