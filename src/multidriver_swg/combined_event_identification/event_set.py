"""The event set file: the one writer and the one reader of `event_set.json`.

The event set is the one document this package publishes to the run: the events a selection keeps, the two tables the
marginal-distribution-fitting system reads beside them, and the record of how the events were selected. This module
holds `write_event_set` and `read_event_set`, the one writer and the one reader of the file, and the frozen
`EventSetDocument` value they share.

The document is one JSON object with `schema` 1:

* `events`: one object per event, each `{id, class, start, end, product, statistics}`, where `statistics` maps every
  published statistic name to a finite number or null, null being a statistic the event missed. A name is the segment
  `{name}_{duration}` or `peak`: a combined event prefixes every name `rain_` or `surge_`, and a rain or surge event
  leaves its own driver's names unprefixed and prefixes the other driver's;
* `guaranteed_lower_bounds`: the bound table candidate fitting reads, keyed by event class and then statistic in the
  published segment spelling;
* `quantizers`: the quantizer table candidate fitting reads beside the bounds, keyed by event class and then
  statistic in the same published segment spelling, each entry `{"step", "origin", "rounding"}` with the last two
  optional;
* the record sections of DR-3: `record` (the record id the events were selected from), `fits` (each fit identifier the
  final selection read, or an empty list for a run that read none), `method` (each variable's method name and side),
  `criterion` (each variable's resolved criterion, every pair with its statistic, duration, threshold and threshold
  source), `separations` (each variable's separation and inactive level), `missing_data` (each event's missing-data
  measure and the exclusion record), `omitted_depth` (per rain event and per duration longer than it), `rate` (the
  realized selected-event rate record of each multi-duration variable, with its band), `predicates` (the observed-side
  thresholds and the simulated-side criteria) and `commensurability` (the published commensurability result).

`read_event_set` returns the whole document as one frozen `EventSetDocument`: the events as frozen `EventSetEvent`
values and the tables and record sections in their JSON form. It refuses a file that cannot be read or is not JSON, a
document with no `events` list, an event that is not an object with object `statistics`, an event with no non-empty
`id` or `class`, a duplicate `id`, a non-object table or record section and a `schema` other than 1; every refusal names
the field it refuses. A zero-byte file is refused rather than read as an empty event set. This module writes no file in
place: `write_event_set` writes the document with `schema` 1 and no NaN or infinity, preserving
`guaranteed_lower_bounds` and `quantizers`, so a written document reads back equal to the value written.

`publish_donor_index` writes the observed donor index of DR-8, `observed_donor_index.json`, beside the event set: the
`record` as `observed_event_dataset_id`, the SHA-256 of the event set file as `event_set_digest`, and one row per event
with the trace `roles` it fills (`rain`, `surge`; a combined event's roles are the variable prefixes of its statistics).
`read_donor_index` is its one reader.
"""

from __future__ import annotations

import hashlib
import json
import math
from collections.abc import Mapping
from dataclasses import dataclass, field
from pathlib import Path
from types import MappingProxyType
from typing import Any

__all__ = [
    "DONOR_INDEX_FILE",
    "ROLE_RAIN",
    "ROLE_SURGE",
    "SCHEMA",
    "DonorEvent",
    "DonorIndex",
    "EventSetDocument",
    "EventSetError",
    "EventSetEvent",
    "build_donor_index",
    "publish_donor_index",
    "read_donor_index",
    "read_event_set",
    "write_donor_index",
    "write_event_set",
]

SCHEMA = 1

# The record sections DR-3 places beside the events. Every written document states all of them, empty where the run has
# none, so a reader never distinguishes an omitted section from a run that recorded nothing.
_RECORD_SECTIONS = (
    "method",
    "criterion",
    "separations",
    "missing_data",
    "omitted_depth",
    "rate",
    "predicates",
    "commensurability",
)


class EventSetError(ValueError):
    """A file or value that cannot be read or written as an event set document."""


def _reject_duplicate_keys(subject: str, location: str):
    """Return a `json` object-pairs hook that refuses a repeated object key, naming the file and the key."""

    def hook(pairs: list[tuple[str, object]]) -> dict[str, object]:
        result: dict[str, object] = {}
        for key, value in pairs:
            if key in result:
                raise EventSetError(f"{subject} {location!r} repeats the JSON object key {key!r}")
            result[key] = value
        return result

    return hook


def _mapping_bound(value: object, name: str) -> Mapping[str, Any]:
    """`value` as a read-only mapping, absent read as empty, refusing another type naming `name`."""
    if value is None:
        return MappingProxyType({})
    if not isinstance(value, Mapping):
        raise EventSetError(f"event_set {name!r} is {value!r}: it is an object mapping each key to its value")
    return MappingProxyType(dict(value))


def _statistic_value(identifier: str, name: str, value: object) -> float | None:
    """One statistic value of an event: a finite number as a float, null or NaN as absent, anything else refused."""
    if value is None:
        return None
    if isinstance(value, bool) or not isinstance(value, int | float):
        raise EventSetError(f"event {identifier!r} statistic {name!r} is {value!r}, which is neither a number nor null")
    if isinstance(value, float) and math.isnan(value):
        return None
    if not math.isfinite(value):
        raise EventSetError(f"event {identifier!r} statistic {name!r} is {value!r}, which is not finite")
    return float(value)


@dataclass(frozen=True)
class EventSetEvent:
    """One event of the event set: its identity, class, span, product and statistic values or absence."""

    identifier: str
    event_class: str
    statistics: Mapping[str, float | None]
    start: str | None = None
    end: str | None = None
    product: str | None = None

    def __post_init__(self) -> None:
        """Refuse a blank identity or class and a statistic that is neither a finite number nor null; freeze the map."""
        if not isinstance(self.identifier, str) or not self.identifier:
            raise EventSetError(f"event_set event names no 'id': it is {self.identifier!r}")
        if not isinstance(self.event_class, str) or not self.event_class:
            raise EventSetError(f"event_set event names no 'class': it is {self.event_class!r}")
        for name in ("start", "end", "product"):
            value = getattr(self, name)
            if value is not None and not isinstance(value, str):
                raise EventSetError(
                    f"event_set event {self.identifier!r} field {name!r} is {value!r}: it is text or null"
                )
        if not isinstance(self.statistics, Mapping):
            raise EventSetError(
                f"event_set event {self.identifier!r} field 'statistics' is {self.statistics!r}: "
                "it maps each statistic to a finite number or null"
            )
        values: dict[str, float | None] = {}
        for name, value in self.statistics.items():
            if not isinstance(name, str) or not name:
                raise EventSetError(
                    f"event_set event {self.identifier!r} names statistic {name!r}: it is non-empty text"
                )
            values[name] = _statistic_value(self.identifier, name, value)
        object.__setattr__(self, "statistics", MappingProxyType(values))


def _event_from_document(position: int, item: object) -> EventSetEvent:
    """One event read from its document object at `position`, refusing a missing `id`, `class` or `statistics`."""
    if not isinstance(item, Mapping) or not isinstance(item.get("statistics"), Mapping):
        raise EventSetError(
            f"event_set event {position} is {item!r}: it is an object with 'id', 'class' and 'statistics'"
        )
    identifier, event_class = item.get("id"), item.get("class")
    if not isinstance(identifier, str) or not identifier or not isinstance(event_class, str) or not event_class:
        raise EventSetError(
            f"event_set event {position} names no id and class: it is {item!r}; an event carries 'id' and 'class'"
        )
    return EventSetEvent(
        identifier=identifier,
        event_class=event_class,
        statistics=dict(item["statistics"]),
        start=item.get("start"),
        end=item.get("end"),
        product=item.get("product"),
    )


@dataclass(frozen=True)
class EventSetDocument:
    """The frozen event set document: the events, the two tables fitting reads, and the record sections of DR-3."""

    events: tuple[EventSetEvent, ...]
    guaranteed_lower_bounds: Mapping[str, Any] = field(default_factory=dict)
    quantizers: Mapping[str, Any] = field(default_factory=dict)
    record: str | None = None
    fits: tuple[Any, ...] = ()
    method: Mapping[str, Any] = field(default_factory=dict)
    criterion: Mapping[str, Any] = field(default_factory=dict)
    separations: Mapping[str, Any] = field(default_factory=dict)
    missing_data: Mapping[str, Any] = field(default_factory=dict)
    omitted_depth: Mapping[str, Any] = field(default_factory=dict)
    rate: Mapping[str, Any] = field(default_factory=dict)
    predicates: Mapping[str, Any] = field(default_factory=dict)
    commensurability: Mapping[str, Any] = field(default_factory=dict)
    schema: int = SCHEMA

    def __post_init__(self) -> None:
        """Freeze each collection, accept events as values or document objects, and refuse a duplicate event id."""
        if isinstance(self.schema, bool) or self.schema != SCHEMA:
            raise EventSetError(f"event_set 'schema' is {self.schema!r}: the document is schema {SCHEMA}")
        raw_events = self.events
        if isinstance(raw_events, str | bytes | Mapping):
            raise EventSetError(f"event_set 'events' is {raw_events!r}: it is a list of events")
        try:
            items = list(raw_events)
        except TypeError as error:
            raise EventSetError(f"event_set 'events' is {raw_events!r}: it is a list of events") from error
        events: list[EventSetEvent] = []
        seen: set[str] = set()
        for position, item in enumerate(items):
            event = item if isinstance(item, EventSetEvent) else _event_from_document(position, item)
            if event.identifier in seen:
                raise EventSetError(f"event_set names the event {event.identifier!r} more than once: duplicate 'id'")
            seen.add(event.identifier)
            events.append(event)
        object.__setattr__(self, "events", tuple(events))
        raw_fits = self.fits
        if isinstance(raw_fits, str | bytes | Mapping):
            raise EventSetError(f"event_set 'fits' is {raw_fits!r}: it is a list of fit identifiers")
        try:
            fits = () if raw_fits is None else tuple(raw_fits)
        except TypeError as error:
            raise EventSetError(f"event_set 'fits' is {raw_fits!r}: it is a list of fit identifiers") from error
        object.__setattr__(self, "fits", fits)
        if self.record is not None and not isinstance(self.record, str):
            raise EventSetError(f"event_set 'record' is {self.record!r}: it is the record id text or null")
        object.__setattr__(
            self,
            "guaranteed_lower_bounds",
            _mapping_bound(self.guaranteed_lower_bounds, "guaranteed_lower_bounds"),
        )
        object.__setattr__(self, "quantizers", _mapping_bound(self.quantizers, "quantizers"))
        for name in _RECORD_SECTIONS:
            object.__setattr__(self, name, _mapping_bound(getattr(self, name), name))


def read_event_set(path: str | Path) -> EventSetDocument:
    """Read the event set at `path` as one frozen `EventSetDocument`, refusing any file that is not that document."""
    location = str(path)
    try:
        text = Path(path).read_text(encoding="utf-8")
    except OSError as error:
        raise EventSetError(f"event_set {location!r} cannot be read: {error}") from error
    try:
        document = json.loads(text, object_pairs_hook=_reject_duplicate_keys("event_set", location))
    except json.JSONDecodeError as error:
        raise EventSetError(f"event_set {location!r} cannot be read as JSON: {error}") from error
    if not isinstance(document, Mapping):
        raise EventSetError(f"event_set {location!r} holds no 'events' list: it is {document!r}")
    if "schema" in document:
        schema = document["schema"]
        if isinstance(schema, bool) or schema != SCHEMA:
            raise EventSetError(
                f"event_set {location!r} schema {schema!r} is not supported: the document is schema {SCHEMA}"
            )
    raw_events = document.get("events")
    if not isinstance(raw_events, list):
        raise EventSetError(f"event_set {location!r} holds no 'events' list")
    events = tuple(_event_from_document(position, item) for position, item in enumerate(raw_events))
    sections = {name: document.get(name) for name in _RECORD_SECTIONS}
    raw_fits = document.get("fits", ())
    return EventSetDocument(
        events=events,
        guaranteed_lower_bounds=document.get("guaranteed_lower_bounds"),
        quantizers=document.get("quantizers"),
        record=document.get("record"),
        fits=() if raw_fits is None else raw_fits,
        **sections,
    )


def _plain(value: Any) -> Any:
    """`value` in the form `json.dumps` writes: mappings as objects, lists and tuples as arrays, containers recursed."""
    if isinstance(value, Mapping):
        return {key: _plain(item) for key, item in value.items()}
    if isinstance(value, list | tuple):
        return [_plain(item) for item in value]
    return value


def _event_payload(event: EventSetEvent) -> dict[str, Any]:
    """One event in the document's form, `{id, class, start, end, product, statistics}`."""
    return {
        "id": event.identifier,
        "class": event.event_class,
        "start": event.start,
        "end": event.end,
        "product": event.product,
        "statistics": _plain(event.statistics),
    }


def _payload(document: EventSetDocument) -> dict[str, Any]:
    """The whole document in the JSON form, schema 1 first and every record section beside the events."""
    payload: dict[str, Any] = {
        "schema": SCHEMA,
        "events": [_event_payload(event) for event in document.events],
        "guaranteed_lower_bounds": _plain(document.guaranteed_lower_bounds),
        "quantizers": _plain(document.quantizers),
        "record": document.record,
        "fits": _plain(document.fits),
    }
    for name in _RECORD_SECTIONS:
        payload[name] = _plain(getattr(document, name))
    return payload


def write_event_set(path: str | Path, document: EventSetDocument) -> None:
    """Write `document` as `event_set.json` with schema 1 and no NaN or infinity."""
    if not isinstance(document, EventSetDocument):
        raise EventSetError(f"event set document is {document!r}: it is an EventSetDocument")
    try:
        text = json.dumps(_payload(document), indent=2, allow_nan=False)
    except (TypeError, ValueError) as error:
        raise EventSetError(f"event set document cannot be written as JSON: {error}") from error
    Path(path).write_text(text + "\n", encoding="utf-8")


# The observed donor index of DR-8: `observed_donor_index.json`, written beside `event_set.json` so `timeseries-synthesis`
# (its own input) and the publisher read the donors an `observed_event_rescaling` target may draw from.
DONOR_INDEX_FILE = "observed_donor_index.json"
ROLE_RAIN = "rain"
ROLE_SURGE = "surge"
_ROLES = (ROLE_RAIN, ROLE_SURGE)


@dataclass(frozen=True)
class DonorEvent:
    """One donor row: an event identifier and the trace roles (`rain`, `surge`) the event can fill."""

    identifier: str
    roles: tuple[str, ...]

    def __post_init__(self) -> None:
        """Refuse a blank identifier and a role set that is empty, repeated or outside `rain` and `surge`."""
        if not isinstance(self.identifier, str) or not self.identifier:
            raise EventSetError(f"donor event names no 'id': it is {self.identifier!r}")
        roles = tuple(self.roles)
        if not roles or len(set(roles)) != len(roles) or any(role not in _ROLES for role in roles):
            raise EventSetError(
                f"donor event {self.identifier!r} roles are {roles!r}: they are one or both of {_ROLES!r}, each once"
            )
        object.__setattr__(self, "roles", roles)


@dataclass(frozen=True)
class DonorIndex:
    """The frozen observed donor index: dataset identifier, digest of the event set file and the donor rows."""

    observed_event_dataset_id: str
    event_set_digest: str
    events: tuple[DonorEvent, ...]

    def __post_init__(self) -> None:
        """Refuse a blank dataset identifier or digest, a non-row member and a duplicate event identifier."""
        for name in ("observed_event_dataset_id", "event_set_digest"):
            value = getattr(self, name)
            if not isinstance(value, str) or not value:
                raise EventSetError(f"donor index field {name!r} is {value!r}: it is non-empty text")
        events = tuple(self.events)
        if not all(isinstance(event, DonorEvent) for event in events):
            raise EventSetError("donor index 'events' holds a member that is not a DonorEvent")
        identifiers = [event.identifier for event in events]
        if len(set(identifiers)) != len(identifiers):
            raise EventSetError("donor index 'events' repeats an event identifier")
        object.__setattr__(self, "events", events)


def _event_roles(event: EventSetEvent) -> tuple[str, ...]:
    """The trace roles an event fills: its class for a rain or surge event, its statistic prefixes for a combined one."""
    if event.event_class in _ROLES:
        return (event.event_class,)
    return tuple(role for role in _ROLES if any(name.startswith(f"{role}_") for name in event.statistics))


def build_donor_index(event_set_path: str | Path) -> DonorIndex:
    """The donor index of the event set file at `path`: its `record` as dataset identifier, its SHA-256 and each event."""
    document = read_event_set(event_set_path)
    if not isinstance(document.record, str) or not document.record:
        raise EventSetError(
            f"event_set {str(event_set_path)!r} names no 'record': the donor index needs the observed dataset identifier"
        )
    digest = hashlib.sha256(Path(event_set_path).read_bytes()).hexdigest()
    return DonorIndex(
        observed_event_dataset_id=document.record,
        event_set_digest=digest,
        events=tuple(DonorEvent(event.identifier, _event_roles(event)) for event in document.events),
    )


def write_donor_index(path: str | Path, index: DonorIndex) -> None:
    """Write `index` as `observed_donor_index.json` with schema 1."""
    if not isinstance(index, DonorIndex):
        raise EventSetError(f"donor index is {index!r}: it is a DonorIndex")
    payload = {
        "schema": SCHEMA,
        "observed_event_dataset_id": index.observed_event_dataset_id,
        "event_set_digest": index.event_set_digest,
        "events": [{"id": event.identifier, "roles": list(event.roles)} for event in index.events],
    }
    Path(path).write_text(json.dumps(payload, indent=2, allow_nan=False) + "\n", encoding="utf-8")


def publish_donor_index(event_set_path: str | Path) -> Path:
    """Write the donor index of the event set at `event_set_path` beside it and return the path written."""
    target = Path(event_set_path).with_name(DONOR_INDEX_FILE)
    write_donor_index(target, build_donor_index(event_set_path))
    return target


def read_donor_index(path: str | Path) -> DonorIndex:
    """Read the donor index at `path`, refusing a file that is not schema 1 or lacks a field."""
    location = str(path)
    try:
        document = json.loads(
            Path(path).read_text(encoding="utf-8"),
            object_pairs_hook=_reject_duplicate_keys("donor index", location),
        )
    except OSError as error:
        raise EventSetError(f"donor index {location!r} cannot be read: {error}") from error
    except json.JSONDecodeError as error:
        raise EventSetError(f"donor index {location!r} cannot be read as JSON: {error}") from error
    schema = document.get("schema") if isinstance(document, Mapping) else None
    if isinstance(schema, bool) or schema != SCHEMA:
        raise EventSetError(f"donor index {location!r} is not a schema {SCHEMA} object")
    raw_events = document.get("events")
    if not isinstance(raw_events, list) or not all(
        isinstance(item, Mapping) and isinstance(item.get("roles"), list) for item in raw_events
    ):
        raise EventSetError(f"donor index {location!r} holds no 'events' list of objects with a 'roles' list")
    return DonorIndex(
        observed_event_dataset_id=document.get("observed_event_dataset_id"),
        event_set_digest=document.get("event_set_digest"),
        events=tuple(DonorEvent(item.get("id"), tuple(item["roles"])) for item in raw_events),
    )
