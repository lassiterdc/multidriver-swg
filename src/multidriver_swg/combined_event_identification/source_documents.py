"""The source documents this system reads and writes: pre-selection, per-source event sets, and the merged record fields.

The observed record reaches this package as two source documents and leaves as one per-source output document, and this
module is the one statement of their JSON forms: `read_pre_selection` reads `pre_selection.json`, `write_per_source_event_sets`
and `read_per_source_event_sets` are the one writer and the one reader of `per_source_event_sets.json`, and
`read_observed_record_merged` reads the four merged fields of `observed_record.json` that this system consumes. Every
refusal names the field, the product or the statistic it refuses, and a zero-byte file or a file that is not JSON is
refused rather than read as a document with no events.

A series is one object `{start, step, unit, values}`: `start` is an ISO naive-UTC timestamp, `step` is a positive fixed
pandas offset string such as `1h` or `24h`, `unit` is the adaptor's unit (`mm/hr` for rain, `ft` for surge), and `values`
holds one finite number or null per step of the regular grid whose first stamp is `start` and whose spacing is `step`,
null being a missing step. A variable-width pandas offset such as `MS` is refused as an irregular series grid rather
than regularised, and a value that is not one number or null per step is refused naming the entry.

`pre_selection.json` is one JSON object with `schema` 1, `rain` (a mapping from each rain product key to its series),
`surge` (a mapping from each water-level product key to its series), `covered_day_calendar` (the list of ISO dates the
joint calendar covers), `rainfall_day_calendar` (the days the rainfall calendar covers) and `water_level_day_calendar`
(the days the water-level calendar covers). Each calendar is a list of canonical `YYYY-MM-DD` dates, each day once, in
date order on read, the form `event_frequency_assessment/artifact.py` reads under those names.

`per_source_event_sets.json` is one JSON object with `schema` 1, `rain` (one entry per rain product key) and `surge` (one
entry per water-level product key). Each entry carries a `phase`:

* `{"phase": "candidates", "floor": number, "events": [...]}` for a method with a candidate phase, where `floor` is the
  positive candidate floor and each event carries its span and statistic vector;
* `{"phase": "selected", "criterion": <criterion document>, "events": [...]}` for a method with no candidate phase, where
  `criterion` is the resolved criterion in the criterion document form of `criterion.py` (`write_criterion` writes it and
  `read_criterion` reads it back), and each event carries its span and statistic vector. When both variables were selected
  per-source, the entry also carries `combined_events`: the paired, typed combined events the entry's rain product was
  paired into. The entry carries `measures` when its selection measured any event: a mapping from the identifier of
  every event the selection returned, the excluded ones included, to its `{missing_steps, span_steps}`.

An event entry is `{event, start, end, statistics}`: `event` is the event's identifier, `start` and `end` are ISO
naive-UTC timestamps bounding its span, and `statistics` maps each statistic's text form (for example
`trailing_mean@24h`, or `peak`) to a finite number or null, null being a statistic the record states none of. A combined
event entry is `{event, type, start, end, rain_events, surge_events, rain_statistics, surge_statistics}` with an optional
`product`: `type` is one of `rain`, `surge` and `combined`, `rain_events` and `surge_events` name the member event
identifiers (one of the two is non-empty), and `rain_statistics` and `surge_statistics` are the two statistic vectors read
over the combined span.

`observed_record.json` states `schema` as `{"name": "observed-record", "version": 1}` beside the fields `artifact.py`
reads (`assembled_candidates` and the three covered-day calendars `covered_day_calendar`, `rainfall_day_calendar` and
`water_level_day_calendar`), and this system reads four fields of it:

* `rain_series` and `surge_series`, the merged series in the series form above;
* `selected_events`, a mapping from each variable whose method has no candidate phase (`rain` or `surge`) to its merged
  `{criterion, events}` payload in the per-source selected form;
* `merged_events`, the merged paired combined-event entries with the `product` each came from, present when both
  variables were selected per-source (a record that carries both variables in `selected_events` and omits this field is
  refused naming it).

The writer writes plain JSON with schema 1, two-space indents, no NaN or infinity and one trailing newline, so a written
document reads back equal to the value written.
"""

from __future__ import annotations

import datetime
import json
import math
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from types import MappingProxyType
from typing import Any, cast

import pandas as pd

from multidriver_swg.combined_event_identification.configuration import RAIN, SURGE
from multidriver_swg.combined_event_identification.criterion import (
    AllOf,
    AnyOf,
    Pair,
    read_criterion,
    write_criterion,
)
from multidriver_swg.combined_event_identification.missing_data import MissingMeasure
from multidriver_swg.combined_event_identification.pairing import EventType

__all__ = [
    "CANDIDATE_PHASE",
    "EVENT_TYPES",
    "OBSERVED_RECORD_SCHEMA_NAME",
    "OBSERVED_RECORD_SCHEMA_VERSION",
    "PHASES",
    "SCHEMA",
    "SELECTED_PHASE",
    "VARIABLES",
    "CandidateEntry",
    "CombinedEventEntry",
    "EventEntry",
    "ObservedRecordMerged",
    "PerSourceEventSets",
    "PreSelectionDocument",
    "SelectedEntry",
    "SelectedPayload",
    "SeriesDocument",
    "SourceDocumentError",
    "read_observed_record_merged",
    "read_per_source_event_sets",
    "read_pre_selection",
    "write_per_source_event_sets",
]

SCHEMA = 1
"""The schema version of `pre_selection.json` and `per_source_event_sets.json`."""

OBSERVED_RECORD_SCHEMA_NAME = "observed-record"
"""The schema name `observed_record.json` states, which a record of any other name is refused by."""

OBSERVED_RECORD_SCHEMA_VERSION = 1
"""The schema version `observed_record.json` states, which a record of any other version is refused by."""

CANDIDATE_PHASE = "candidates"
SELECTED_PHASE = "selected"
PHASES = (CANDIDATE_PHASE, SELECTED_PHASE)

# The closed words an event's class takes.
EVENT_TYPES = tuple(member.value for member in EventType)

VARIABLES = (RAIN, SURGE)


class SourceDocumentError(ValueError):
    """A file or value that cannot be read or written as one of this system's source documents."""


@dataclass(frozen=True)
class SeriesDocument:
    """One variable's series in the source form: its start instant, step, unit and values on a regular grid.

    `start` is a naive-UTC `pandas.Timestamp`, `step` a positive fixed `pandas.Timedelta`, `unit` non-empty text and
    `values` one finite number or `None` per grid step, `None` being a missing step. The grid is regular by
    construction: the stamp of entry `i` is `start + i * step`, and `to_series` rebuilds the `pandas.Series` on that grid
    with NaN where a step is missing.
    """

    start: pd.Timestamp
    step: pd.Timedelta
    unit: str
    values: tuple[float | None, ...]

    def __post_init__(self) -> None:
        """Read the start, step, unit and values, refusing an irregular step, a wrong type and a non-finite value."""
        object.__setattr__(self, "start", _instant(self.start, "series.start"))
        object.__setattr__(self, "step", _step(self.step, "series.step"))
        object.__setattr__(self, "unit", _text(self.unit, "series.unit"))
        object.__setattr__(self, "values", _series_values(self.values, "series.values"))

    def to_series(self) -> pd.Series:
        """The series as a `pandas.Series` on its regular grid, with NaN at every missing step."""
        index = pd.date_range(self.start, periods=len(self.values), freq=self.step)
        data = [math.nan if value is None else value for value in self.values]
        return pd.Series(data, index=index, dtype=float)


@dataclass(frozen=True)
class EventEntry:
    """One event of a source document: its identifier, its span and its statistic vector.

    `event_id` is the event's identifier, `start` and `end` are naive-UTC `pandas.Timestamp` bounds with `end` not
    before `start`, and `statistics` maps each statistic's text form to a finite number or `None` where the record
    states none.
    """

    event_id: str
    start: pd.Timestamp
    end: pd.Timestamp
    statistics: Mapping[str, float | None]

    def __post_init__(self) -> None:
        """Refuse a blank identifier, a span that runs backwards, and a statistic that is not finite or null."""
        identifier = _text(self.event_id, "event.event")
        start = _instant(self.start, f"event {identifier!r}.start")
        end = _instant(self.end, f"event {identifier!r}.end")
        if end < start:
            raise SourceDocumentError(f"event {identifier!r} ends at {end} before it starts at {start}")
        object.__setattr__(self, "event_id", identifier)
        object.__setattr__(self, "start", start)
        object.__setattr__(self, "end", end)
        object.__setattr__(self, "statistics", _statistics_map(self.statistics, f"event {identifier!r}.statistics"))


@dataclass(frozen=True)
class CombinedEventEntry:
    """One paired, typed combined event: its identifier, type, span, member identifiers and two statistic vectors.

    `event_type` is one of `rain`, `surge` and `combined`; `rain_events` and `surge_events` name the member events
    joined into it, one of the two non-empty; `rain_statistics` and `surge_statistics` are the two variables' vectors
    read over the combined span; and `product` is the product the event came from, present on a merged entry and
    optional where the enclosing product key already names it.
    """

    event_id: str
    event_type: str
    start: pd.Timestamp
    end: pd.Timestamp
    rain_events: tuple[str, ...]
    surge_events: tuple[str, ...]
    rain_statistics: Mapping[str, float | None]
    surge_statistics: Mapping[str, float | None]
    product: str | None = None

    def __post_init__(self) -> None:
        """Refuse an unknown type, a span that runs backwards, an empty member set and a malformed vector."""
        identifier = _text(self.event_id, "combined event.event")
        if not isinstance(self.event_type, str) or self.event_type not in EVENT_TYPES:
            closed = ", ".join(repr(value) for value in EVENT_TYPES)
            raise SourceDocumentError(
                f"combined event {identifier!r} type is {self.event_type!r}: it is one of {closed}"
            )
        start = _instant(self.start, f"combined event {identifier!r}.start")
        end = _instant(self.end, f"combined event {identifier!r}.end")
        if end < start:
            raise SourceDocumentError(f"combined event {identifier!r} ends at {end} before it starts at {start}")
        rain_events = _member_tuple(self.rain_events, f"combined event {identifier!r}.rain_events")
        surge_events = _member_tuple(self.surge_events, f"combined event {identifier!r}.surge_events")
        if not rain_events and not surge_events:
            raise SourceDocumentError(
                f"combined event {identifier!r} names no member: it joins at least one rain or surge event"
            )
        rain_statistics = _statistics_map(self.rain_statistics, f"combined event {identifier!r}.rain_statistics")
        surge_statistics = _statistics_map(self.surge_statistics, f"combined event {identifier!r}.surge_statistics")
        product = None if self.product is None else _text(self.product, f"combined event {identifier!r}.product")
        object.__setattr__(self, "event_id", identifier)
        object.__setattr__(self, "start", start)
        object.__setattr__(self, "end", end)
        object.__setattr__(self, "rain_events", rain_events)
        object.__setattr__(self, "surge_events", surge_events)
        object.__setattr__(self, "rain_statistics", rain_statistics)
        object.__setattr__(self, "surge_statistics", surge_statistics)
        object.__setattr__(self, "product", product)


@dataclass(frozen=True)
class SelectedPayload:
    """The merged `{criterion, events}` payload of one variable whose method has no candidate phase."""

    criterion: Pair | AnyOf | AllOf
    events: tuple[EventEntry, ...]

    def __post_init__(self) -> None:
        """Refuse a criterion that is no resolved node and an event list holding anything but event entries."""
        object.__setattr__(self, "criterion", _require_criterion(self.criterion, "selected payload.criterion"))
        object.__setattr__(self, "events", _event_tuple(self.events, "selected payload.events"))


@dataclass(frozen=True)
class CandidateEntry:
    """One variable product's candidates-phase entry: the candidate floor and the floor-gated events."""

    floor: float
    events: tuple[EventEntry, ...]

    def __post_init__(self) -> None:
        """Refuse a floor that is no positive finite number and an event list holding anything but event entries."""
        object.__setattr__(self, "floor", _positive_number(self.floor, "candidates entry.floor"))
        object.__setattr__(self, "events", _event_tuple(self.events, "candidates entry.events"))

    @property
    def phase(self) -> str:
        """The phase word the entry carries: `candidates`."""
        return CANDIDATE_PHASE


@dataclass(frozen=True)
class SelectedEntry:
    """One variable product's selected-phase entry: the resolved criterion, the selected events and any combined ones.

    `measures` holds the missing-data measure of every event the product's selection returned, keyed by identifier: the
    kept events and the ones an exclusion removed, so a consumer reads the measure of an identifier an exclusion can
    name. It is empty where the entry was not built from a selection's report.
    """

    criterion: Pair | AnyOf | AllOf
    events: tuple[EventEntry, ...]
    combined_events: tuple[CombinedEventEntry, ...] = ()
    measures: Mapping[str, MissingMeasure] = field(default_factory=dict)

    def __post_init__(self) -> None:
        """Refuse a criterion that is no resolved node, a malformed event list, combined-event list or measure table."""
        object.__setattr__(self, "criterion", _require_criterion(self.criterion, "selected entry.criterion"))
        object.__setattr__(self, "events", _event_tuple(self.events, "selected entry.events"))
        object.__setattr__(
            self,
            "combined_events",
            _combined_tuple(self.combined_events, "selected entry.combined_events"),
        )
        object.__setattr__(self, "measures", _measure_map(self.measures, "selected entry.measures"))

    @property
    def phase(self) -> str:
        """The phase word the entry carries: `selected`."""
        return SELECTED_PHASE


@dataclass(frozen=True)
class PerSourceEventSets:
    """The frozen `per_source_event_sets.json` document: one entry per rain product key and one per water-level key."""

    rain: Mapping[str, CandidateEntry | SelectedEntry]
    surge: Mapping[str, CandidateEntry | SelectedEntry]
    schema: int = SCHEMA

    def __post_init__(self) -> None:
        """Refuse an unknown schema and a product table that is not a mapping of product keys to entries."""
        object.__setattr__(self, "schema", _schema_version(self.schema, "per_source_event_sets.schema", SCHEMA))
        object.__setattr__(self, "rain", _entry_map(self.rain, "per_source_event_sets.rain"))
        object.__setattr__(self, "surge", _entry_map(self.surge, "per_source_event_sets.surge"))


@dataclass(frozen=True)
class PreSelectionDocument:
    """The frozen `pre_selection.json` document: both variables' series by product key and the three covered-day calendars."""

    rain: Mapping[str, SeriesDocument]
    surge: Mapping[str, SeriesDocument]
    covered_day_calendar: tuple[datetime.date, ...]
    rainfall_day_calendar: tuple[datetime.date, ...]
    water_level_day_calendar: tuple[datetime.date, ...]
    schema: int = SCHEMA

    def __post_init__(self) -> None:
        """Refuse an unknown schema, a product table that is no series mapping and a malformed calendar."""
        object.__setattr__(self, "schema", _schema_version(self.schema, "pre_selection.schema", SCHEMA))
        object.__setattr__(self, "rain", _series_map(self.rain, "pre_selection.rain"))
        object.__setattr__(self, "surge", _series_map(self.surge, "pre_selection.surge"))
        for name in ("covered_day_calendar", "rainfall_day_calendar", "water_level_day_calendar"):
            object.__setattr__(self, name, _date_tuple(getattr(self, name), f"pre_selection.{name}"))


@dataclass(frozen=True)
class ObservedRecordMerged:
    """The four merged fields of `observed_record.json` this system reads."""

    rain_series: SeriesDocument
    surge_series: SeriesDocument
    selected_events: Mapping[str, SelectedPayload]
    merged_events: tuple[CombinedEventEntry, ...] | None = None

    def __post_init__(self) -> None:
        """Refuse a malformed series, payload table or combined-event list, and a required merged field left out."""
        if not isinstance(self.rain_series, SeriesDocument):
            raise SourceDocumentError(
                f"observed_record.rain_series is {self.rain_series!r}, a {type(self.rain_series).__name__}: it is a series"
            )
        if not isinstance(self.surge_series, SeriesDocument):
            raise SourceDocumentError(
                f"observed_record.surge_series is {self.surge_series!r}, a {type(self.surge_series).__name__}: it is a "
                "series"
            )
        if not isinstance(self.selected_events, Mapping):
            raise SourceDocumentError(
                f"observed_record.selected_events is {self.selected_events!r}, a {type(self.selected_events).__name__}: "
                "it maps each selected variable to its {criterion, events} payload"
            )
        selected: dict[str, SelectedPayload] = {}
        for variable, payload in self.selected_events.items():
            if variable not in VARIABLES:
                closed = ", ".join(repr(name) for name in VARIABLES)
                raise SourceDocumentError(
                    f"observed_record.selected_events names {variable!r}: it is keyed by one of {closed}"
                )
            if not isinstance(payload, SelectedPayload):
                raise SourceDocumentError(
                    f"observed_record.selected_events.{variable} is {payload!r}, a {type(payload).__name__}: it is a "
                    "selected payload"
                )
            selected[variable] = payload
        merged: tuple[CombinedEventEntry, ...] | None = None
        if self.merged_events is not None:
            if isinstance(self.merged_events, str | bytes | Mapping) or not isinstance(self.merged_events, Sequence):
                raise SourceDocumentError(
                    f"observed_record.merged_events is {self.merged_events!r}, a {type(self.merged_events).__name__}: it "
                    "is a list of combined-event entries"
                )
            merged = tuple(self.merged_events)
            for event in merged:
                if not isinstance(event, CombinedEventEntry):
                    raise SourceDocumentError(
                        f"observed_record.merged_events holds {event!r}, a {type(event).__name__}: it holds combined-event "
                        "entries"
                    )
                if event.product is None:
                    raise SourceDocumentError(
                        f"observed_record.merged_events event {event.event_id!r} states no product: a merged combined "
                        "event carries the product it came from"
                    )
        if set(selected) == set(VARIABLES) and merged is None:
            raise SourceDocumentError(
                "observed_record.merged_events is absent: the field is present when both variables were selected "
                "per-source, and selected_events names both"
            )
        object.__setattr__(self, "selected_events", MappingProxyType(selected))
        object.__setattr__(self, "merged_events", merged)


def read_pre_selection(path: str | Path) -> PreSelectionDocument:
    """Read `pre_selection.json` at `path` as one frozen `PreSelectionDocument`."""
    document = _read_json(path, "pre_selection")
    _require_schema(document, "pre_selection", SCHEMA)
    rain = _read_series_map(_require_field(document, "rain", "pre_selection"), "pre_selection.rain")
    surge = _read_series_map(_require_field(document, "surge", "pre_selection"), "pre_selection.surge")
    calendars = {
        name: _date_tuple(_require_field(document, name, "pre_selection"), f"pre_selection.{name}")
        for name in ("covered_day_calendar", "rainfall_day_calendar", "water_level_day_calendar")
    }
    return PreSelectionDocument(rain=rain, surge=surge, **calendars)


def read_per_source_event_sets(path: str | Path) -> PerSourceEventSets:
    """Read `per_source_event_sets.json` at `path`, with its candidates and selected phases."""
    document = _read_json(path, "per_source_event_sets")
    _require_schema(document, "per_source_event_sets", SCHEMA)
    rain = _read_entry_map(_require_field(document, "rain", "per_source_event_sets"), "per_source_event_sets.rain")
    surge = _read_entry_map(_require_field(document, "surge", "per_source_event_sets"), "per_source_event_sets.surge")
    return PerSourceEventSets(rain=rain, surge=surge)


def write_per_source_event_sets(path: str | Path, document: PerSourceEventSets) -> None:
    """Write `document` as `per_source_event_sets.json` with schema 1 and no NaN or infinity."""
    if not isinstance(document, PerSourceEventSets):
        raise SourceDocumentError(
            f"per_source_event_sets document is {document!r}, a {type(document).__name__}: it is a PerSourceEventSets"
        )
    payload: dict[str, Any] = {
        "schema": SCHEMA,
        "rain": {product: _entry_payload(entry) for product, entry in document.rain.items()},
        "surge": {product: _entry_payload(entry) for product, entry in document.surge.items()},
    }
    try:
        text = json.dumps(payload, indent=2, allow_nan=False)
    except (TypeError, ValueError) as error:
        raise SourceDocumentError(f"per_source_event_sets document cannot be written as JSON: {error}") from error
    Path(path).write_text(text + "\n", encoding="utf-8")


def read_observed_record_merged(path: str | Path) -> ObservedRecordMerged:
    """Read the four merged fields of `observed_record.json` at `path`."""
    document = _read_json(path, "observed_record")
    _require_observed_record_schema(document)
    rain_series = _read_series(
        _require_field(document, "rain_series", "observed_record"),
        "observed_record.rain_series",
    )
    surge_series = _read_series(
        _require_field(document, "surge_series", "observed_record"),
        "observed_record.surge_series",
    )
    selected_events = _read_selected_events(
        _require_field(document, "selected_events", "observed_record"),
        "observed_record",
    )
    merged_events: tuple[CombinedEventEntry, ...] | None = None
    if "merged_events" in document:
        merged_events = _read_combined_events(
            document["merged_events"],
            "observed_record.merged_events",
            require_product=True,
        )
    return ObservedRecordMerged(
        rain_series=rain_series,
        surge_series=surge_series,
        selected_events=selected_events,
        merged_events=merged_events,
    )


def _reject_duplicate_keys(kind: str, location: str):
    """Return a `json` object-pairs hook that refuses a repeated object key, naming the file and the key."""

    def hook(pairs: list[tuple[str, object]]) -> dict[str, object]:
        result: dict[str, object] = {}
        for key, value in pairs:
            if key in result:
                raise SourceDocumentError(f"{kind} {location!r} repeats the JSON object key {key!r}")
            result[key] = value
        return result

    return hook


def _read_json(path: str | Path, kind: str) -> Mapping[str, object]:
    """Read `path` as one JSON object, refusing an unreadable, empty or non-object file by its kind and path."""
    location = str(path)
    try:
        text = Path(path).read_text(encoding="utf-8")
    except OSError as error:
        raise SourceDocumentError(f"{kind} {location!r} cannot be read: {error}") from error
    try:
        document = json.loads(text, object_pairs_hook=_reject_duplicate_keys(kind, location))
    except json.JSONDecodeError as error:
        raise SourceDocumentError(f"{kind} {location!r} cannot be read as JSON: {error}") from error
    if not isinstance(document, Mapping):
        raise SourceDocumentError(f"{kind} {location!r} is {document!r}: it is one JSON object")
    return document


def _require_field(document: Mapping[str, object], key: str, path: str) -> object:
    """`document[key]`, refusing its absence naming the field's dotted path."""
    if key not in document:
        raise SourceDocumentError(f"{path}.{key} is absent: every field of the document is stated")
    return document[key]


def _schema_version(value: object, path: str, expected: int) -> int:
    """Return `value` as the schema version `expected`, refusing a boolean and every other version."""
    if isinstance(value, bool) or value != expected:
        raise SourceDocumentError(f"{path} is {value!r}: the document is schema {expected}")
    return int(value)


def _require_schema(document: Mapping[str, object], path: str, expected: int) -> int:
    """Read `document['schema']` as the schema version `expected`, refusing its absence and every other value."""
    return _schema_version(_require_field(document, "schema", path), f"{path}.schema", expected)


def _require_observed_record_schema(document: Mapping[str, object]) -> None:
    """Read `observed_record.json`'s schema object, refusing a missing, unknown or widened schema by its field."""
    path = "observed_record.schema"
    value = _require_field(document, "schema", "observed_record")
    if not isinstance(value, Mapping):
        raise SourceDocumentError(
            f"{path} is {value!r}: an observed record states schema "
            f"{{'name': {OBSERVED_RECORD_SCHEMA_NAME!r}, 'version': {OBSERVED_RECORD_SCHEMA_VERSION}}}"
        )
    for key in ("name", "version"):
        if key not in value:
            raise SourceDocumentError(f"{path}.{key} is absent: the schema states its name and its version")
    for key in value:
        if key not in ("name", "version"):
            raise SourceDocumentError(
                f"{path}.{key} is outside the closed schema field set ('name', 'version'): the schema states those two"
            )
    name = value["name"]
    if name != OBSERVED_RECORD_SCHEMA_NAME:
        raise SourceDocumentError(
            f"{path}.name is {name!r}: this reader reads {OBSERVED_RECORD_SCHEMA_NAME!r} and no other"
        )
    version = value["version"]
    if isinstance(version, bool) or not isinstance(version, int) or version != OBSERVED_RECORD_SCHEMA_VERSION:
        raise SourceDocumentError(
            f"{path}.version is {version!r}: this reader reads version {OBSERVED_RECORD_SCHEMA_VERSION} and no other"
        )


def _text(value: object, path: str) -> str:
    """Return `value` as non-empty text, refusing any other kind naming `path`."""
    if not isinstance(value, str) or not value:
        raise SourceDocumentError(f"{path} is {value!r}: it is non-empty text")
    return value


def _instant(value: object, path: str) -> pd.Timestamp:
    """Return `value` as a naive-UTC `pandas.Timestamp`, refusing an unparseable or offset-aware value."""
    if isinstance(value, pd.Timestamp):
        stamp = value
    elif isinstance(value, str) and value:
        try:
            stamp = pd.Timestamp(value)
        except (TypeError, ValueError) as error:
            raise SourceDocumentError(
                f"{path} is {value!r}: it is an ISO naive-UTC timestamp such as '2000-01-01T00:00:00'"
            ) from error
    else:
        raise SourceDocumentError(
            f"{path} is {value!r}, a {type(value).__name__}: it is an ISO naive-UTC timestamp such as "
            "'2000-01-01T00:00:00'"
        )
    if pd.isna(stamp):
        raise SourceDocumentError(f"{path} is {value!r}: NaT states no instant")
    if stamp.tzinfo is not None:
        raise SourceDocumentError(
            f"{path} is {value!r}: it is a naive-UTC timestamp, and the offset {stamp.tzinfo!r} is refused"
        )
    return stamp


def _step(value: object, path: str) -> pd.Timedelta:
    """Return `value` as a positive fixed `pandas.Timedelta`, refusing an irregular series grid's offset."""
    if isinstance(value, pd.Timedelta):
        delta = value
    elif isinstance(value, str) and value:
        try:
            offset = pd.tseries.frequencies.to_offset(value)
        except (TypeError, ValueError) as error:
            raise SourceDocumentError(
                f"{path} is {value!r}: an irregular series grid is refused, and it is no fixed pandas offset such as "
                f"'1h' or '24h': {error}"
            ) from error
        if not isinstance(offset, pd.tseries.offsets.Tick):
            raise SourceDocumentError(
                f"{path} is {value!r}: an irregular series grid is refused; a regular grid's step is a fixed pandas "
                "offset such as '1h' or '24h'"
            )
        delta = pd.Timedelta(int(offset.nanos), unit="ns")
    else:
        raise SourceDocumentError(
            f"{path} is {value!r}, a {type(value).__name__}: a step is a positive pandas offset string such as '1h' "
            "or a positive pandas.Timedelta"
        )
    if pd.isna(delta) or delta <= pd.Timedelta(0):
        raise SourceDocumentError(f"{path} is {value!r}: a step is positive, and zero or less names no grid")
    return delta


def _optional_number(value: object, path: str) -> float | None:
    """Return `value` as a finite float, or `None` for null and NaN, refusing every other kind."""
    if value is None:
        return None
    if isinstance(value, bool) or not isinstance(value, int | float):
        raise SourceDocumentError(f"{path} is {value!r}, a {type(value).__name__}: it is a finite number or null")
    if isinstance(value, float) and math.isnan(value):
        return None
    if not math.isfinite(value):
        raise SourceDocumentError(f"{path} is {value!r}: a value is finite, and an infinity states none")
    return float(value)


def _positive_number(value: object, path: str) -> float:
    """Return `value` as a positive finite float, refusing a boolean, text, NaN, infinity and zero or less."""
    number = _optional_number(value, path)
    if number is None:
        raise SourceDocumentError(f"{path} is {value!r}: it is a positive finite number, and null states none")
    if number <= 0:
        raise SourceDocumentError(f"{path} is {value!r}: it is positive, and zero or less names no value")
    return number


def _series_values(value: object, path: str) -> tuple[float | None, ...]:
    """Return `value` as the tuple of finite numbers and nulls of one regular grid's steps."""
    if isinstance(value, str | bytes | Mapping) or not isinstance(value, Sequence):
        raise SourceDocumentError(
            f"{path} is {value!r}, a {type(value).__name__}: an irregular series grid is refused; it lists one finite "
            "number or null per step of a regular grid"
        )
    return tuple(_optional_number(entry, f"{path}[{position}]") for position, entry in enumerate(value))


def _statistics_map(value: object, path: str) -> Mapping[str, float | None]:
    """Return `value` as a read-only mapping of statistic text to a finite number or null."""
    if not isinstance(value, Mapping):
        raise SourceDocumentError(
            f"{path} is {value!r}, a {type(value).__name__}: it maps each statistic's text form to a finite number or null"
        )
    statistics: dict[str, float | None] = {}
    for name, entry in value.items():
        if not isinstance(name, str) or not name:
            raise SourceDocumentError(
                f"{path} names statistic {name!r}: a statistic is named by its non-empty text form such as "
                "'trailing_mean@24h'"
            )
        statistics[name] = _optional_number(entry, f"{path}.{name}")
    return MappingProxyType(statistics)


def _measure_map(value: object, path: str) -> Mapping[str, MissingMeasure]:
    """Return `value` as a read-only mapping of event identifier to its `MissingMeasure`."""
    if not isinstance(value, Mapping):
        raise SourceDocumentError(
            f"{path} is {value!r}, a {type(value).__name__}: it maps each measured event's identifier to its measure"
        )
    measures: dict[str, MissingMeasure] = {}
    for identifier, measure in value.items():
        if not isinstance(identifier, str) or not identifier:
            raise SourceDocumentError(
                f"{path} names event {identifier!r}: a measure is keyed by a non-empty identifier"
            )
        if not isinstance(measure, MissingMeasure):
            raise SourceDocumentError(
                f"{path}.{identifier} is {measure!r}, a {type(measure).__name__}: it is a MissingMeasure"
            )
        measures[identifier] = measure
    return MappingProxyType(measures)


def _member_tuple(value: object, path: str) -> tuple[str, ...]:
    """Return `value` as the tuple of non-empty member identifiers it lists."""
    if isinstance(value, str | bytes) or not isinstance(value, Sequence):
        raise SourceDocumentError(
            f"{path} is {value!r}, a {type(value).__name__}: it is a list of member event identifiers"
        )
    members = tuple(value)
    for position, member in enumerate(members):
        if not isinstance(member, str) or not member:
            raise SourceDocumentError(
                f"{path}[{position}] is {member!r}: a member event is named by its non-empty text identifier"
            )
    return members


def _require_criterion(value: object, path: str) -> Pair | AnyOf | AllOf:
    """Return `value` as a resolved criterion node, refusing every other kind naming `path`."""
    if not isinstance(value, Pair | AnyOf | AllOf):
        raise SourceDocumentError(
            f"{path} is {value!r}, a {type(value).__name__}: a resolved criterion is a Pair, an AnyOf or an AllOf"
        )
    return value


def _event_tuple(value: object, path: str) -> tuple[EventEntry, ...]:
    """Return `value` as the tuple of `EventEntry` values it lists."""
    if isinstance(value, str | bytes | Mapping) or not isinstance(value, Sequence):
        raise SourceDocumentError(f"{path} is {value!r}, a {type(value).__name__}: it is a list of event entries")
    events = tuple(value)
    for event in events:
        if not isinstance(event, EventEntry):
            raise SourceDocumentError(f"{path} holds {event!r}, a {type(event).__name__}: it holds event entries")
    return events


def _combined_tuple(value: object, path: str) -> tuple[CombinedEventEntry, ...]:
    """Return `value` as the tuple of `CombinedEventEntry` values it lists."""
    if isinstance(value, str | bytes | Mapping) or not isinstance(value, Sequence):
        raise SourceDocumentError(
            f"{path} is {value!r}, a {type(value).__name__}: it is a list of combined-event entries"
        )
    events = tuple(value)
    for event in events:
        if not isinstance(event, CombinedEventEntry):
            raise SourceDocumentError(
                f"{path} holds {event!r}, a {type(event).__name__}: it holds combined-event entries"
            )
    return events


def _series_map(value: object, path: str) -> Mapping[str, SeriesDocument]:
    """Return `value` as a read-only mapping of product key to `SeriesDocument`."""
    if not isinstance(value, Mapping):
        raise SourceDocumentError(
            f"{path} is {value!r}, a {type(value).__name__}: it maps each product key to its series"
        )
    series: dict[str, SeriesDocument] = {}
    for product, entry in value.items():
        if not isinstance(product, str) or not product:
            raise SourceDocumentError(f"{path} names product {product!r}: a product key is non-empty text")
        if not isinstance(entry, SeriesDocument):
            raise SourceDocumentError(f"{path}.{product} is {entry!r}, a {type(entry).__name__}: it is a series")
        series[product] = entry
    return MappingProxyType(series)


def _entry_map(value: object, path: str) -> Mapping[str, CandidateEntry | SelectedEntry]:
    """Return `value` as a read-only mapping of product key to a candidates or selected entry."""
    if not isinstance(value, Mapping):
        raise SourceDocumentError(
            f"{path} is {value!r}, a {type(value).__name__}: it maps each product key to its entry"
        )
    entries: dict[str, CandidateEntry | SelectedEntry] = {}
    for product, entry in value.items():
        if not isinstance(product, str) or not product:
            raise SourceDocumentError(f"{path} names product {product!r}: a product key is non-empty text")
        if not isinstance(entry, CandidateEntry | SelectedEntry):
            raise SourceDocumentError(
                f"{path}.{product} is {entry!r}, a {type(entry).__name__}: an entry is a candidates or selected phase"
            )
        entries[product] = entry
    return MappingProxyType(entries)


def _date_tuple(value: object, path: str) -> tuple[datetime.date, ...]:
    """Return `value` as the sorted tuple of unique ISO dates a covered-day calendar states."""
    if isinstance(value, str | bytes) or not isinstance(value, Sequence):
        raise SourceDocumentError(f"{path} is {value!r}: it is a list of ISO dates such as '2000-01-01'")
    if not value:
        raise SourceDocumentError(f"{path} lists no day: a calendar that covers no day states no record year")
    days: list[datetime.date] = []
    for position, entry in enumerate(value):
        entry_path = f"{path}[{position}]"
        if isinstance(entry, datetime.date) and not isinstance(entry, datetime.datetime):
            day = entry
        elif isinstance(entry, str):
            try:
                day = datetime.date.fromisoformat(entry)
            except ValueError as error:
                raise SourceDocumentError(
                    f"{entry_path} is {entry!r}: it is no ISO date YYYY-MM-DD: {error}"
                ) from error
            if day.isoformat() != entry:
                raise SourceDocumentError(f"{entry_path} is {entry!r}: it is no ISO date written YYYY-MM-DD")
        else:
            raise SourceDocumentError(
                f"{entry_path} is {entry!r}, a {type(entry).__name__}: a covered day is the text of an ISO date"
            )
        days.append(day)
    if len(set(days)) != len(days):
        raise SourceDocumentError(f"{path} states a day twice: it lists each covered day once")
    return tuple(sorted(days))


def _read_series(value: object, path: str) -> SeriesDocument:
    """One series object read at `path`, with each of its four fields refused by its dotted path."""
    if not isinstance(value, Mapping):
        raise SourceDocumentError(
            f"{path} is {value!r}, a {type(value).__name__}: a series is an object with 'start', 'step', 'unit' and "
            "'values'"
        )
    start = _instant(_require_field(value, "start", path), f"{path}.start")
    step = _step(_require_field(value, "step", path), f"{path}.step")
    unit = _text(_require_field(value, "unit", path), f"{path}.unit")
    values = _series_values(_require_field(value, "values", path), f"{path}.values")
    return SeriesDocument(start=start, step=step, unit=unit, values=values)


def _read_series_map(value: object, path: str) -> Mapping[str, SeriesDocument]:
    """One variable's product-to-series mapping read at `path`, refusing a non-mapping and a bad product key."""
    if not isinstance(value, Mapping):
        raise SourceDocumentError(
            f"{path} is {value!r}, a {type(value).__name__}: it maps each product key to its series"
        )
    series: dict[str, SeriesDocument] = {}
    for product, entry in value.items():
        if not isinstance(product, str) or not product:
            raise SourceDocumentError(f"{path} names product {product!r}: a product key is non-empty text")
        series[product] = _read_series(entry, f"{path}.{product}")
    return MappingProxyType(series)


def _read_event(value: object, path: str) -> EventEntry:
    """One event entry read at `path`, refusing a missing field or a value of another type by its path."""
    if not isinstance(value, Mapping):
        raise SourceDocumentError(
            f"{path} is {value!r}, a {type(value).__name__}: an event is an object with 'event', 'start', 'end' and "
            "'statistics'"
        )
    identifier = _text(_require_field(value, "event", path), f"{path}.event")
    start = _instant(_require_field(value, "start", path), f"{path}.start")
    end = _instant(_require_field(value, "end", path), f"{path}.end")
    statistics = _statistics_map(_require_field(value, "statistics", path), f"{path}.statistics")
    return EventEntry(event_id=identifier, start=start, end=end, statistics=statistics)


def _read_event_entries(value: object, path: str) -> tuple[EventEntry, ...]:
    """One entry's event list read at `path`, refusing a non-list and every event by its position and field."""
    if isinstance(value, str | bytes | Mapping) or not isinstance(value, Sequence):
        raise SourceDocumentError(f"{path} is {value!r}, a {type(value).__name__}: it is a list of event entries")
    return tuple(_read_event(entry, f"{path}[{position}]") for position, entry in enumerate(value))


def _read_combined_event(value: object, path: str, *, require_product: bool) -> CombinedEventEntry:
    """One combined-event entry read at `path`; `require_product` requires the product field a merged event states."""
    if not isinstance(value, Mapping):
        raise SourceDocumentError(
            f"{path} is {value!r}, a {type(value).__name__}: a combined event is an object with 'event', 'type', "
            "'start', 'end', 'rain_events', 'surge_events', 'rain_statistics' and 'surge_statistics'"
        )
    identifier = _text(_require_field(value, "event", path), f"{path}.event")
    event_type = _text(_require_field(value, "type", path), f"{path}.type")
    if event_type not in EVENT_TYPES:
        closed = ", ".join(repr(word) for word in EVENT_TYPES)
        raise SourceDocumentError(f"{path}.type is {event_type!r}: it is one of {closed}")
    start = _instant(_require_field(value, "start", path), f"{path}.start")
    end = _instant(_require_field(value, "end", path), f"{path}.end")
    rain_events = _member_tuple(_require_field(value, "rain_events", path), f"{path}.rain_events")
    surge_events = _member_tuple(_require_field(value, "surge_events", path), f"{path}.surge_events")
    if not rain_events and not surge_events:
        raise SourceDocumentError(f"{path} names no member: a combined event joins at least one rain or surge event")
    rain_statistics = _statistics_map(_require_field(value, "rain_statistics", path), f"{path}.rain_statistics")
    surge_statistics = _statistics_map(_require_field(value, "surge_statistics", path), f"{path}.surge_statistics")
    product: str | None = None
    if require_product or "product" in value:
        product = _text(_require_field(value, "product", path), f"{path}.product")
    return CombinedEventEntry(
        event_id=identifier,
        event_type=event_type,
        start=start,
        end=end,
        rain_events=rain_events,
        surge_events=surge_events,
        rain_statistics=rain_statistics,
        surge_statistics=surge_statistics,
        product=product,
    )


def _read_combined_events(value: object, path: str, *, require_product: bool) -> tuple[CombinedEventEntry, ...]:
    """One combined-event list read at `path`, each entry read by its position."""
    if isinstance(value, str | bytes | Mapping) or not isinstance(value, Sequence):
        raise SourceDocumentError(
            f"{path} is {value!r}, a {type(value).__name__}: it is a list of combined-event entries"
        )
    return tuple(
        _read_combined_event(entry, f"{path}[{position}]", require_product=require_product)
        for position, entry in enumerate(value)
    )


def _read_criterion_document(value: object, path: str) -> Pair | AnyOf | AllOf:
    """A resolved criterion read through `criterion.py`'s codec, its refusal re-raised as this module's error."""
    try:
        return read_criterion(value, path=path)
    except ValueError as error:
        raise SourceDocumentError(str(error)) from error


def _read_entry(value: object, path: str) -> CandidateEntry | SelectedEntry:
    """One variable product's entry read at `path`, dispatching on its `phase` word."""
    if not isinstance(value, Mapping):
        raise SourceDocumentError(
            f"{path} is {value!r}, a {type(value).__name__}: an entry is an object carrying a 'phase'"
        )
    phase = _require_field(value, "phase", path)
    if not isinstance(phase, str) or phase not in PHASES:
        closed = ", ".join(repr(word) for word in PHASES)
        raise SourceDocumentError(f"{path}.phase is {phase!r}: a phase is one of {closed}")
    if phase == CANDIDATE_PHASE:
        floor = _positive_number(_require_field(value, "floor", path), f"{path}.floor")
        events = _read_event_entries(_require_field(value, "events", path), f"{path}.events")
        if "combined_events" in value and value["combined_events"] != []:
            raise SourceDocumentError(
                f"{path}.combined_events is stated on a candidates-phase entry: paired combined events are published "
                "only where both variables were selected per-source"
            )
        return CandidateEntry(floor=floor, events=events)
    criterion = _read_criterion_document(_require_field(value, "criterion", path), f"{path}.criterion")
    events = _read_event_entries(_require_field(value, "events", path), f"{path}.events")
    combined_events: tuple[CombinedEventEntry, ...] = ()
    if "combined_events" in value:
        combined_events = _read_combined_events(
            value["combined_events"], f"{path}.combined_events", require_product=False
        )
    measures: Mapping[str, MissingMeasure] = {}
    if "measures" in value:
        measures = _read_measures(value["measures"], f"{path}.measures")
    return SelectedEntry(criterion=criterion, events=events, combined_events=combined_events, measures=measures)


def _read_measures(value: object, path: str) -> Mapping[str, MissingMeasure]:
    """One entry's `measures` object read at `path`: each event's `{missing_steps, span_steps}` by identifier."""
    if not isinstance(value, Mapping):
        raise SourceDocumentError(
            f"{path} is {value!r}, a {type(value).__name__}: it maps each measured event's identifier to its measure"
        )
    measures: dict[str, MissingMeasure] = {}
    for identifier, entry in value.items():
        where = f"{path}.{identifier}"
        if not isinstance(entry, Mapping):
            raise SourceDocumentError(
                f"{where} is {entry!r}, a {type(entry).__name__}: a measure is an object of 'missing_steps' and "
                "'span_steps'"
            )
        # MissingMeasure refuses a count that is not a whole number of steps, which is the refusal this reader re-raises.
        missing_steps = cast("int", _require_field(entry, "missing_steps", where))
        span_steps = cast("int", _require_field(entry, "span_steps", where))
        try:
            measures[identifier] = MissingMeasure(missing_steps=missing_steps, span_steps=span_steps)
        except ValueError as error:
            raise SourceDocumentError(f"{where}: {error}") from error
    return measures


def _read_entry_map(value: object, path: str) -> Mapping[str, CandidateEntry | SelectedEntry]:
    """One variable's product-to-entry mapping read at `path`."""
    if not isinstance(value, Mapping):
        raise SourceDocumentError(
            f"{path} is {value!r}, a {type(value).__name__}: it maps each product key to its entry"
        )
    entries: dict[str, CandidateEntry | SelectedEntry] = {}
    for product, entry in value.items():
        if not isinstance(product, str) or not product:
            raise SourceDocumentError(f"{path} names product {product!r}: a product key is non-empty text")
        entries[product] = _read_entry(entry, f"{path}.{product}")
    return MappingProxyType(entries)


def _read_selected_payload(value: object, path: str) -> SelectedPayload:
    """One variable's merged `{criterion, events}` payload read at `path`."""
    if not isinstance(value, Mapping):
        raise SourceDocumentError(
            f"{path} is {value!r}, a {type(value).__name__}: it is a selected payload with 'criterion' and 'events'"
        )
    criterion = _read_criterion_document(_require_field(value, "criterion", path), f"{path}.criterion")
    events = _read_event_entries(_require_field(value, "events", path), f"{path}.events")
    return SelectedPayload(criterion=criterion, events=events)


def _read_selected_events(value: object, path: str) -> Mapping[str, SelectedPayload]:
    """The observed record's `selected_events` mapping read at `path`."""
    if not isinstance(value, Mapping):
        raise SourceDocumentError(
            f"{path}.selected_events is {value!r}, a {type(value).__name__}: it maps each selected variable to its "
            "{criterion, events} payload"
        )
    selected: dict[str, SelectedPayload] = {}
    for variable, payload in value.items():
        if variable not in VARIABLES:
            closed = ", ".join(repr(name) for name in VARIABLES)
            raise SourceDocumentError(f"{path}.selected_events names {variable!r}: it is keyed by one of {closed}")
        selected[variable] = _read_selected_payload(payload, f"{path}.selected_events.{variable}")
    return MappingProxyType(selected)


def _event_payload(event: EventEntry) -> dict[str, Any]:
    """One event entry in the document's JSON form: its identifier, span and statistic vector."""
    return {
        "event": event.event_id,
        "start": event.start.isoformat(),
        "end": event.end.isoformat(),
        "statistics": dict(event.statistics),
    }


def _combined_payload(event: CombinedEventEntry) -> dict[str, Any]:
    """One combined event entry in the document's JSON form, with its product where it states one."""
    payload: dict[str, Any] = {
        "event": event.event_id,
        "type": event.event_type,
        "start": event.start.isoformat(),
        "end": event.end.isoformat(),
        "rain_events": list(event.rain_events),
        "surge_events": list(event.surge_events),
        "rain_statistics": dict(event.rain_statistics),
        "surge_statistics": dict(event.surge_statistics),
    }
    if event.product is not None:
        payload["product"] = event.product
    return payload


def _entry_payload(entry: CandidateEntry | SelectedEntry) -> dict[str, Any]:
    """One variable product's entry in the document's JSON form, with its phase word first."""
    if isinstance(entry, CandidateEntry):
        return {
            "phase": CANDIDATE_PHASE,
            "floor": entry.floor,
            "events": [_event_payload(event) for event in entry.events],
        }
    payload: dict[str, Any] = {
        "phase": SELECTED_PHASE,
        "criterion": write_criterion(entry.criterion),
        "events": [_event_payload(event) for event in entry.events],
    }
    if entry.combined_events:
        payload["combined_events"] = [_combined_payload(event) for event in entry.combined_events]
    if entry.measures:
        payload["measures"] = {
            identifier: {"missing_steps": measure.missing_steps, "span_steps": measure.span_steps}
            for identifier, measure in entry.measures.items()
        }
    return payload
