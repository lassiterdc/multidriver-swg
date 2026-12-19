"""The generated events the labelling rule labels, read from the synthesis statistics table and forcing output.

`synthesis_statistics.json` carries the statistics table `timeseries-synthesis` publishes, the frame of
`candidate_table.build_table` in group `tables/statistics` of a NetCDF-4 file. `synthetic_forcing.json` carries the
series dataset `publisher.build_series` builds, the root group of a NetCDF-4 file: for each event key `K` its variable
`K__V` on dimension `time__K`, whose coordinate is elapsed time. `assigned_events(statistics_path, forcing_path)` is
the one reader of both files. It reads every row whose `candidate_outcome` is `assigned` and no other, keys each event
by its `emission_identity` (the slot key `{event_type}_{year}_{event_number}`), reads the synthetic year from the slot
key, and pairs the row with the event's series.

A key in one file and not the other is refused naming both files and the key. A zero-byte file is the stub's empty
output and reads as no event. The series of an event is adapted for `combined_event_identification.statistics`: one
`pandas.Series` per published variable, indexed by the naive stamps `ORIGIN + elapsed` (the absolute origin changes no
statistic, which is a function of the values and their step), and one `Event` span from its first to its last stamp.
The step is the elapsed coordinate's one difference; an event of one sample states no step.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from types import MappingProxyType
from typing import Any

import numpy as np
import pandas as pd

from multidriver_swg.boundary_condition_output import tables as _container_tables
from multidriver_swg.boundary_condition_output.tables import read_table
from multidriver_swg.combined_event_identification.independence import Event
from multidriver_swg.timeseries_synthesis.candidate_table import (
    ASSIGNED,
    CandidateTableError,
)
from multidriver_swg.timeseries_synthesis.candidate_table import (
    read_table as read_statistics_frame,
)

__all__ = ["ORIGIN", "GeneratedEvent", "GeneratedEventsError", "assigned_events"]

ORIGIN = pd.Timestamp("2000-01-01")
"""The naive stamp the first sample of every event's adapted series carries."""

_SEPARATOR = "__"
_TIME = "time"
_STATISTICS_TABLE = "statistics"


class GeneratedEventsError(ValueError):
    """A generated-events input the reader refuses, naming the file and the field concerned."""


@dataclass(frozen=True)
class GeneratedEvent:
    """One generated event: its slot key, its synthetic year, its series per published variable and its span.

    `identity` is the row's `emission_identity`, its slot key. `year` is the slot key's synthetic year. `series` maps
    each published variable name to a Series indexed by the naive stamps `ORIGIN + elapsed`, and `span` is the Event
    those stamps state, from its first stamp to its last. `step` is the series' uniform step, or `None` for an event
    of one sample.
    """

    identity: str
    event_type: str
    year: int
    series: Mapping[str, pd.Series]
    span: Event
    step: pd.Timedelta | None

    def __post_init__(self) -> None:
        object.__setattr__(self, "series", MappingProxyType(dict(self.series)))

    @property
    def key(self) -> str:
        """The event's identity, the slot key."""
        return self.identity

    @property
    def event_id(self) -> str:
        """The event's identity, the slot key."""
        return self.identity

    @property
    def slot_key(self) -> str:
        """The event's identity, the slot key."""
        return self.identity

    @property
    def synthetic_year(self) -> int:
        """The event's synthetic year."""
        return self.year

    @property
    def variables(self) -> tuple[str, ...]:
        """The published variable names the event carries, in input order."""
        return tuple(self.series)


def _protect(path: Path) -> str:
    """The file's name in a refusal, read safely."""
    try:
        return str(path)
    except OSError:  # pragma: no cover -- str of a Path raises nothing; kept defensive for odd path objects
        return repr(path)


def _read_assigned_rows(path: Path) -> list[Any]:
    """The assigned rows of the statistics table at `path`; a zero-byte file reads as none."""
    try:
        size = path.stat().st_size
    except OSError as error:
        raise GeneratedEventsError(f"the statistics file {_protect(path)!r} cannot be read: {error}") from error
    if size == 0:
        return []
    try:
        frame = read_table(path, _STATISTICS_TABLE)
    except Exception as error:  # noqa: BLE001 -- xarray raises several file-format errors, all naming the file below
        raise GeneratedEventsError(
            f"the statistics file {_protect(path)!r} holds no readable table {_STATISTICS_TABLE!r}: {error}"
        ) from error
    try:
        rows = read_statistics_frame(_restore_text_nulls(frame))
    except CandidateTableError as error:
        raise GeneratedEventsError(
            f"the statistics file {_protect(path)!r} holds an unreadable {_STATISTICS_TABLE!r} table: {error}"
        ) from error
    return [row for row in rows if row.candidate_outcome == ASSIGNED]


def _restore_text_nulls(frame: pd.DataFrame) -> pd.DataFrame:
    """`frame` with an empty string in a text column read as the missing value the table's producer meant.

    `boundary_condition_output` stores a missing text value as `""` beside its `_is_missing` mask, and a producer that
    writes a frame without that mask leaves the same empty string; no valid text field of the statistics table is
    empty, so the empty string is read as the missing value either way.
    """
    restored = frame.copy()
    for column in restored.columns:
        if restored[column].dtype == object:
            restored[column] = restored[column].map(
                lambda value: None if isinstance(value, str) and value == "" else value
            )
    return restored


def _slot_parts(identity: str, statistics_path: Path) -> tuple[str, int]:
    """The event type and synthetic year of the slot key `identity`, refusing a key no slot key states."""
    parts = identity.rsplit("_", 2)
    if len(parts) != 3 or not parts[0] or not parts[1].isdigit() or not parts[2].isdigit():
        raise GeneratedEventsError(
            f"the statistics file {_protect(statistics_path)!r} states emission_identity {identity!r} in field "
            "'emission_identity', which is not a slot key `{event_type}_{year}_{event_number}`"
        )
    return parts[0], int(parts[1])


def _read_series(path: Path) -> dict[str, dict[str, tuple[pd.TimedeltaIndex, np.ndarray]]]:
    """The forcing output's series per event key and variable, with each variable's elapsed coordinate."""
    try:
        size = path.stat().st_size
    except OSError as error:
        raise GeneratedEventsError(f"the forcing file {_protect(path)!r} cannot be read: {error}") from error
    if size == 0:
        return {}
    try:
        with _container_tables.xr.open_dataset(path, engine="netcdf4") as opened:
            dataset = opened.load()
    except Exception as error:  # noqa: BLE001 -- xarray raises several file-format errors, all naming the file below
        raise GeneratedEventsError(
            f"the forcing file {_protect(path)!r} cannot be read as a series dataset: {error}"
        ) from error
    grouped: dict[str, dict[str, tuple[pd.TimedeltaIndex, np.ndarray]]] = {}
    for raw_name in dataset.data_vars:
        variable = dataset[raw_name]
        declared = variable.attrs.get("event_key")
        published = variable.attrs.get("variable")
        if isinstance(declared, str) and isinstance(published, str):
            key, name = declared, published
        else:
            key, separator, name = str(raw_name).rsplit(_SEPARATOR, 1)
            if not separator:
                raise GeneratedEventsError(
                    f"the forcing file {_protect(path)!r} carries the variable {str(raw_name)!r} in field 'variable', "
                    "which names no event key and variable as `K__V`"
                )
        if len(variable.dims) != 1:
            raise GeneratedEventsError(
                f"the forcing file {_protect(path)!r} carries {str(raw_name)!r} on {len(variable.dims)} dimensions; "
                "a series is one variable of one event on its time dimension"
            )
        dimension = str(variable.dims[0])
        if dimension not in dataset.coords:
            raise GeneratedEventsError(
                f"the forcing file {_protect(path)!r} carries {str(raw_name)!r} on dimension {dimension!r} with no "
                "elapsed-time coordinate"
            )
        elapsed = pd.to_timedelta(np.asarray(dataset.coords[dimension].values))
        values = np.asarray(variable.values, dtype=float)
        if len(elapsed) != len(values) or len(elapsed) < 1:
            raise GeneratedEventsError(
                f"the forcing file {_protect(path)!r} carries event {key!r} variable {name!r} with {len(values)} "
                f"value(s) for {len(elapsed)} elapsed stamp(s); an event states at least one sample"
            )
        by_event = grouped.setdefault(key, {})
        if name in by_event:
            raise GeneratedEventsError(
                f"the forcing file {_protect(path)!r} repeats variable {name!r} for event {key!r}"
            )
        by_event[name] = (pd.TimedeltaIndex(elapsed), values)
    return grouped


def _event_series(
    key: str, entry: Mapping[str, tuple[pd.TimedeltaIndex, np.ndarray]], forcing_path: Path
) -> tuple[dict[str, pd.Series], Event, pd.Timedelta | None]:
    """One event's adapted series, span and step, from its variables' values and elapsed coordinates."""
    first_name, (first_elapsed, _) = next(iter(entry.items()))
    step: pd.Timedelta | None = None
    if len(first_elapsed) > 1:
        steps = np.diff(first_elapsed.to_numpy())
        step = pd.Timedelta(steps[0])
        if step <= pd.Timedelta(0) or any(pd.Timedelta(value) != step for value in steps[1:]):
            raise GeneratedEventsError(
                f"the forcing file {_protect(forcing_path)!r} carries event {key!r} on a non-uniform step under "
                f"coordinate 'time__{key}'"
            )
    for name, (elapsed, _) in entry.items():
        if not elapsed.equals(first_elapsed):
            raise GeneratedEventsError(
                f"the forcing file {_protect(forcing_path)!r} gives event {key!r}'s variables {first_name!r} and "
                f"{name!r} different elapsed coordinates on dimension 'time__{key}'"
            )
    stamps = pd.DatetimeIndex(ORIGIN + first_elapsed)
    series = {name: pd.Series(values, index=stamps, name=name) for name, (_, values) in entry.items()}
    last = stamps[-1] if step is None else stamps[-1] + step
    return series, Event(start=stamps[0], end=last), step


def assigned_events(statistics_path: Path | str, forcing_path: Path | str) -> tuple[GeneratedEvent, ...]:
    """The generated events of the synthesis statistics table and forcing output, in the table's row order.

    Each assigned row's `emission_identity` is the slot key of one event, its `year` part is the synthetic year, and
    its series is read from the forcing output. A rejected or admissible-unassigned row is not read as an event. A key
    held in one file and not the other is refused naming both files and the key; a zero-byte file reads as none.
    """
    statistics = Path(statistics_path)
    forcing = Path(forcing_path)
    rows = _read_assigned_rows(statistics)
    series_by_key = _read_series(forcing)
    row_keys: list[str] = []
    parts_by_key: dict[str, tuple[str, int]] = {}
    for row in rows:
        identity = row.emission_identity
        if not isinstance(identity, str):
            raise GeneratedEventsError(
                f"the statistics file {_protect(statistics)!r} states an assigned row with no emission_identity in "
                "field 'emission_identity'"
            )
        if identity in parts_by_key:
            raise GeneratedEventsError(
                f"the statistics file {_protect(statistics)!r} repeats emission_identity {identity!r} in field "
                "'emission_identity'"
            )
        row_keys.append(identity)
        parts_by_key[identity] = _slot_parts(identity, statistics)
    missing_series = [key for key in row_keys if key not in series_by_key]
    if missing_series:
        key = missing_series[0]
        raise GeneratedEventsError(
            f"the event key {key!r} is an assigned row of {_protect(statistics)!r} with no series in "
            f"{_protect(forcing)!r}"
        )
    extra_series = [key for key in series_by_key if key not in parts_by_key]
    if extra_series:
        key = extra_series[0]
        raise GeneratedEventsError(
            f"the event key {key!r} has a series in {_protect(forcing)!r} but no assigned row in "
            f"{_protect(statistics)!r}"
        )
    events: list[GeneratedEvent] = []
    for identity in row_keys:
        event_type, year = parts_by_key[identity]
        series, span, step = _event_series(identity, series_by_key[identity], forcing)
        events.append(GeneratedEvent(identity, event_type, year, series, span, step))
    return tuple(events)
