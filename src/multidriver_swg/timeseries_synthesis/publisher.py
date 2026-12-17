"""The emission boundary: the value a synthesis run returns, built once the emission identities are known.

`SynthesisOutputs` is the value this system owns and hands on: the series dataset, the statistics frame with its
per-column attributes, and a separate optional diagnostic frame. `publish(...)` builds it from the emitted events, the
candidate rows and the diagnostic entries. Nothing here imports `boundary_condition_output` or calls a NetCDF, Zarr or
CSV writer: the receiving code is `boundary_condition_output.synthesis.publication_from_synthesis(outputs)`, which places
`statistics` in group `tables/statistics` and `series` in the root group. The diagnostic frame is never a group of the
publication; the synthesis rule body writes it as its own file.

The series dataset holds, for each emitted or assigned event, keyed by its slot key or design-event identifier, the
variables of its form's `published_variables[arm]` on one uniform step over its declared window. An event has its own
elapsed-time dimension, because events differ in length: the variable `V` of the event keyed `K` is the data variable
`K__V` on the dimension `time__K`, whose coordinate is the elapsed time. The form's absent fields are not variables and
no zero series stands for them; they are the `not_applicable` attribute of each of the event's variables, and the
attributes the caller states for the event (`vertical_datum`, `tidal_epoch`, `elevation_meaning`) ride on those variables
too. The scenario identity and any other run-wide attribute is a dataset attribute. The set of keys is exactly the set of
emission identities of the rows: no other candidate has a series.

The diagnostic frame holds one row per executed attempt and per skipped unit of a candidate, keyed by the evaluation key
and a diagnostic ordinal (the entry's place, counting from one, in the candidate's ordered sequence of every skip and every
executed attempt). It is None when `diagnostic_record` is off, and replay never reads it.

Not established: that a frame's values are those of a physically valid series (the gate decided that before the series
reached here), or that a caller-stated attribute is true; the publisher refuses a series that is not one uniform finite
step over its window and a set of events that disagrees with the rows.
"""

from __future__ import annotations

import math
import numbers
from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field
from typing import Any

import numpy
import pandas
import xarray

from multidriver_swg.timeseries_synthesis import forms
from multidriver_swg.timeseries_synthesis.candidate_table import (
    CandidateRow,
    CandidateTableError,
    StatisticsTable,
    build_table,
    canonical_text,
)

__all__ = [
    "DiagnosticEntry",
    "PublishedEvent",
    "SynthesisOutputs",
    "build_diagnostic",
    "build_series",
    "publish",
]

_SEPARATOR = "__"
_TIME = "time"
_STEP_TOLERANCE = pandas.Timedelta(microseconds=1)

ENTRY_SKIP = "skip"
ENTRY_DRIVER_RESCALING = "driver_rescaling"
ENTRY_COMPOSITION = "composition"
_ENTRY_KINDS = (ENTRY_SKIP, ENTRY_DRIVER_RESCALING, ENTRY_COMPOSITION)
_DRIVERS = ("rain", "ntr")


@dataclass(frozen=True)
class SynthesisOutputs:
    """What a synthesis run returns: the series dataset, the statistics frame, its per-column attributes and the optional diagnostic frame.

    `statistics_column_attrs` maps a statistics column to its attributes (`units` for each statistic column). `diagnostic`
    is None when `diagnostic_record` is off.
    """

    series: xarray.Dataset
    statistics: pandas.DataFrame
    statistics_column_attrs: Mapping[str, Mapping[str, str]]
    diagnostic: pandas.DataFrame | None

    def __post_init__(self) -> None:
        """Refuse a value of the wrong type and a column attribute that names no column of the statistics frame."""
        if not isinstance(self.series, xarray.Dataset):
            raise CandidateTableError(f"series is an xarray.Dataset, not {type(self.series).__name__}")
        if not isinstance(self.statistics, pandas.DataFrame):
            raise CandidateTableError(f"statistics is a pandas.DataFrame, not {type(self.statistics).__name__}")
        if self.diagnostic is not None and not isinstance(self.diagnostic, pandas.DataFrame):
            raise CandidateTableError(f"diagnostic is a pandas.DataFrame or None, not {type(self.diagnostic).__name__}")
        unknown = sorted(set(self.statistics_column_attrs) - set(self.statistics.columns))
        if unknown:
            raise CandidateTableError(
                f"statistics_column_attrs names the columns {unknown}, which the statistics frame lacks"
            )


@dataclass(frozen=True)
class PublishedEvent:
    """One emitted or assigned event: its key, form, arm and final forcing.

    `key` is the slot key of an assigned candidate or the design-event identifier of an emitted one, the same identifier
    that is the row's emission identity. `forcing` is a frame indexed by elapsed time (a `TimedeltaIndex`) holding exactly
    the variables of the form's `published_variables[arm]`. `attributes` are the text or number attributes the variables
    carry (for example `vertical_datum`, `tidal_epoch` and `elevation_meaning`).
    """

    key: str
    form: str
    arm: str
    forcing: pandas.DataFrame
    attributes: Mapping[str, str | int | float] = field(default_factory=dict)


def _check_event(event: PublishedEvent) -> forms.FormRow:
    if not isinstance(event.key, str) or not event.key.strip():
        raise CandidateTableError(f"an event key is non-empty text; it is {event.key!r}")
    row = forms.form(event.form)
    if event.arm not in row.published_variables:
        raise CandidateTableError(f"event {event.key!r}: arm {event.arm!r} is not an arm of form {event.form!r}")
    expected = set(row.published_variables[event.arm])
    held = set(event.forcing.columns)
    if held != expected:
        raise CandidateTableError(
            f"event {event.key!r}: the forcing holds {sorted(held)} where form {event.form!r} arm {event.arm!r} "
            f"publishes {sorted(expected)}"
        )
    index = event.forcing.index
    if not isinstance(index, pandas.TimedeltaIndex) or len(index) < 1:
        raise CandidateTableError(
            f"event {event.key!r}: the forcing is indexed by a non-empty elapsed-time TimedeltaIndex"
        )
    if len(index) > 1:
        steps = numpy.diff(index.to_numpy())
        step = pandas.Timedelta(steps[0])
        if step <= pandas.Timedelta(0) or any(abs(pandas.Timedelta(s) - step) > _STEP_TOLERANCE for s in steps):
            raise CandidateTableError(f"event {event.key!r}: the forcing is not on one uniform increasing step")
    values = event.forcing.to_numpy(dtype=float)
    if not numpy.isfinite(values).all():
        raise CandidateTableError(f"event {event.key!r}: a published variable is not finite at every step")
    for name, value in event.attributes.items():
        if not isinstance(name, str) or isinstance(value, bool) or not isinstance(value, str | numbers.Real):
            raise CandidateTableError(f"event {event.key!r}: attribute {name!r} is text or a number, not {value!r}")
        if isinstance(value, numbers.Real) and not math.isfinite(value):
            raise CandidateTableError(f"event {event.key!r}: attribute {name!r} is not finite")
    return row


def build_series(
    events: Iterable[PublishedEvent], dataset_attributes: Mapping[str, Any] | None = None
) -> xarray.Dataset:
    """Build the series dataset of `events`: for each event the variable `K__V` on its own dimension `time__K`, with the form's absent fields as the `not_applicable` attribute and no fabricated series."""
    data_vars: dict[str, xarray.Variable] = {}
    coords: dict[str, pandas.TimedeltaIndex] = {}
    seen: set[str] = set()
    for event in events:
        row = _check_event(event)
        if event.key in seen:
            raise CandidateTableError(f"the event key {event.key!r} appears more than once")
        seen.add(event.key)
        dimension = f"{_TIME}{_SEPARATOR}{event.key}"
        coords[dimension] = event.forcing.index.rename(dimension)  # pyright: ignore[reportAttributeAccessIssue]
        absent = ",".join(row.not_applicable[event.arm])
        for variable in row.published_variables[event.arm]:
            attrs = {
                **event.attributes,
                "event_key": event.key,
                "event_form": event.form,
                "arm": event.arm,
                "variable": variable,
                "not_applicable": absent,
            }
            data_vars[f"{event.key}{_SEPARATOR}{variable}"] = xarray.Variable(
                (dimension,), event.forcing[variable].to_numpy(dtype=float), attrs
            )
    dataset = xarray.Dataset(data_vars, coords=coords, attrs=dict(dataset_attributes or {}))
    return dataset


@dataclass(frozen=True)
class DiagnosticEntry:
    """One entry of the diagnostic record: an executed attempt or a skipped unit of one candidate.

    The key is `(event_type, candidate_index)` or `design_event_id`, as on a `CandidateRow`. `ordinal` is the entry's place,
    counting from one, in the candidate's ordered sequence of every skip and every executed attempt; `executed_position` is
    its place counting from one among the executed attempts alone, and None for a skip. `entry_kind` is `skip`,
    `driver_rescaling` or `composition`, and `driver` names `rain` or `ntr` for a driver rescaling or a skip of that
    driver's donor and is None for a composition. `reason` is the primary reason of a failed attempt and None for a pass or a
    skip; `attribution` is the gate's private attribution of a failed composition, exported here only. `route_names`, `units`
    (donor identities and positions, or pattern names and sources), `draws` (seeds and the support actually used),
    `window_extent` and the optional numbers record what diagnosis reads; the mappings must be canonical JSON.
    """

    ordinal: int
    entry_kind: str
    event_type: str | None = None
    candidate_index: int | None = None
    design_event_id: str | None = None
    executed_position: int | None = None
    driver: str | None = None
    passed: bool | None = None
    reason: str | None = None
    attribution: str | None = None
    route_names: Mapping[str, str] = field(default_factory=dict)
    units: Mapping[str, Any] = field(default_factory=dict)
    draws: Mapping[str, Any] = field(default_factory=dict)
    window_extent: Mapping[str, Any] | None = None
    rescaling_iterations: int | None = None
    tolerance_reached: float | None = None
    ntr_adjustment: float | None = None
    lag_shift_hours: float | None = None
    tide_offset: float | None = None

    def __post_init__(self) -> None:
        """Refuse an entry whose key, ordinal, kind, executed position or driver disagree."""
        if self.design_event_id is None:
            if not isinstance(self.event_type, str) or not self.event_type or not _is_count(self.candidate_index):
                raise CandidateTableError("a stochastic entry's key is event_type and candidate_index")
        elif self.event_type is not None or self.candidate_index is not None or not self.design_event_id:
            raise CandidateTableError("a return-level entry's key is design_event_id alone")
        if not _is_count(self.ordinal) or self.ordinal < 1:
            raise CandidateTableError(f"ordinal {self.ordinal!r} is a positive integer")
        if self.entry_kind not in _ENTRY_KINDS:
            raise CandidateTableError(f"entry_kind {self.entry_kind!r} is one of {list(_ENTRY_KINDS)}")
        skip = self.entry_kind == ENTRY_SKIP
        if skip != (self.executed_position is None) or (
            not skip and (not _is_count(self.executed_position) or self.executed_position < 1)  # pyright: ignore[reportOperatorIssue]
        ):
            raise CandidateTableError("a skip has no executed-attempt position and every attempt has a positive one")
        if self.driver is not None and self.driver not in _DRIVERS:
            raise CandidateTableError(f"driver {self.driver!r} is one of {list(_DRIVERS)} or None")
        if self.entry_kind == ENTRY_DRIVER_RESCALING and self.driver is None:
            raise CandidateTableError("a driver rescaling names its driver")
        if self.entry_kind == ENTRY_COMPOSITION and self.driver is not None:
            raise CandidateTableError("a composition names no single driver")
        if skip and (self.passed is not None or self.reason is not None or self.attribution is not None):
            raise CandidateTableError("a skip is neither a pass nor a failure and has no reason or attribution")
        for name in ("route_names", "units", "draws"):
            canonical_text(dict(getattr(self, name)))
        if self.window_extent is not None:
            canonical_text(dict(self.window_extent))

    @property
    def key(self) -> str | tuple[str, int]:
        """The evaluation key of the candidate the entry belongs to."""
        if self.design_event_id is not None:
            return self.design_event_id
        assert self.event_type is not None and self.candidate_index is not None
        return (self.event_type, self.candidate_index)


def _is_count(value: object) -> bool:
    return not isinstance(value, bool) and isinstance(value, numbers.Integral) and value >= 0


_DIAGNOSTIC_COLUMNS = (
    "event_type",
    "candidate_index",
    "design_event_id",
    "diagnostic_ordinal",
    "executed_position",
    "entry_kind",
    "driver",
    "passed",
    "reason",
    "attribution",
    "route_names",
    "units",
    "draws",
    "window_extent",
    "rescaling_iterations",
    "tolerance_reached",
    "ntr_adjustment",
    "lag_shift_hours",
    "tide_offset",
)
_DIAGNOSTIC_INTEGERS = ("candidate_index", "diagnostic_ordinal", "executed_position", "rescaling_iterations")
_DIAGNOSTIC_FLOATS = ("tolerance_reached", "ntr_adjustment", "lag_shift_hours", "tide_offset")


def build_diagnostic(entries: Iterable[DiagnosticEntry]) -> pandas.DataFrame:
    """Build the diagnostic frame: one row per entry, ordered by candidate (in order of first appearance) and ordinal.

    The ordinals of each candidate are one to the number of its entries with none repeated or missing, and its executed
    positions, read in ordinal order, are one to the number of its attempts. A frame of no entries has the columns and no row.
    """
    grouped: dict[object, list[DiagnosticEntry]] = {}
    for entry in entries:
        grouped.setdefault(entry.key, []).append(entry)
    ordered: list[DiagnosticEntry] = []
    for key, group in grouped.items():
        group = sorted(group, key=lambda entry: entry.ordinal)
        if [entry.ordinal for entry in group] != list(range(1, len(group) + 1)):
            raise CandidateTableError(
                f"candidate {key!r}: diagnostic ordinals are 1 to {len(group)} with none missing or repeated"
            )
        positions = [entry.executed_position for entry in group if entry.executed_position is not None]
        if positions != list(range(1, len(positions) + 1)):
            raise CandidateTableError(
                f"candidate {key!r}: executed positions are 1 to {len(positions)} in ordinal order"
            )
        ordered.extend(group)
    columns: dict[str, list[Any]] = {name: [] for name in _DIAGNOSTIC_COLUMNS}
    for entry in ordered:
        values = {
            "event_type": entry.event_type,
            "candidate_index": entry.candidate_index,
            "design_event_id": entry.design_event_id,
            "diagnostic_ordinal": entry.ordinal,
            "executed_position": entry.executed_position,
            "entry_kind": entry.entry_kind,
            "driver": entry.driver,
            "passed": entry.passed,
            "reason": entry.reason,
            "attribution": entry.attribution,
            "route_names": canonical_text(dict(entry.route_names)),
            "units": canonical_text(dict(entry.units)),
            "draws": canonical_text(dict(entry.draws)),
            "window_extent": None if entry.window_extent is None else canonical_text(dict(entry.window_extent)),
            "rescaling_iterations": entry.rescaling_iterations,
            "tolerance_reached": entry.tolerance_reached,
            "ntr_adjustment": entry.ntr_adjustment,
            "lag_shift_hours": entry.lag_shift_hours,
            "tide_offset": entry.tide_offset,
        }
        for name, value in values.items():
            columns[name].append(value)
    data: dict[str, Any] = {}
    for name, values in columns.items():
        if name in _DIAGNOSTIC_INTEGERS:
            data[name] = pandas.array(values, dtype="Int64")
        elif name in _DIAGNOSTIC_FLOATS:
            data[name] = pandas.Series([math.nan if value is None else value for value in values], dtype="float64")
        elif name == "passed":
            data[name] = pandas.array(values, dtype="boolean")
        else:
            data[name] = pandas.Series(values, dtype="object")
    return pandas.DataFrame(data)


def publish(
    events: Iterable[PublishedEvent],
    rows: Iterable[CandidateRow],
    units: Mapping[str, str],
    *,
    diagnostic_record: bool = False,
    diagnostic_entries: Iterable[DiagnosticEntry] = (),
    dataset_attributes: Mapping[str, Any] | None = None,
) -> SynthesisOutputs:
    """Build the run's `SynthesisOutputs` at the emission boundary.

    The set of event keys must equal the set of the rows' emission identities, and an event's form and arm must be its
    row's. `units` declares the unit of each modelled statistic (see `build_table`). With `diagnostic_record` off the
    diagnostic value is None and `diagnostic_entries` are not read; on, it is the frame of the entries.
    """
    events = list(events)
    rows = list(rows)
    table: StatisticsTable = build_table(rows, units)
    by_identity = {row.emission_identity: row for row in rows if row.emission_identity is not None}
    keys = [event.key for event in events]
    if set(keys) != set(by_identity) or len(keys) != len(set(keys)):
        raise CandidateTableError(
            f"the event keys {sorted(keys)} are not the rows' emission identities {sorted(by_identity)}"
        )
    for event in events:
        row = by_identity[event.key]
        if (event.form, event.arm) != (row.event_form, row.arm):
            raise CandidateTableError(
                f"event {event.key!r} is form {event.form!r} arm {event.arm!r} and its row is "
                f"form {row.event_form!r} arm {row.arm!r}"
            )
    series = build_series(events, dataset_attributes)
    diagnostic = build_diagnostic(diagnostic_entries) if diagnostic_record else None
    return SynthesisOutputs(series, table.frame, table.column_attrs, diagnostic)
