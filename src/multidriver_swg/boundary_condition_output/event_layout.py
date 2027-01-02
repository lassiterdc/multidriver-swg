"""Lay a synthesis publication out by event and time step in the publication gate's layout (DR-28).

`lay_out_events(publication, slots)` takes the publication `publication_from_synthesis` returns and the slot table
`event_occurrence_counts` writes, and returns a publication in the gate's layout, by table T-layout: one `event`
dimension in the slot table's order, joined to the synthesis events by `slot_key`, and one `timestep` axis as long as
the longest event, dated from the epoch of `time_axis`. Each published variable carries its own unit and, for the
water-level variables, the event attributes. `precip_depth_mm` and `surge_peak_ft` are computed from each event's own
source series before the layout, so the gate's reconciliation tests the layout, the names and the unit conversion
against them. The function refuses events of different steps or forms, a slot with no event, an event with no slot,
and a series that states no units.

`occurrence_table(observed, simulated)` puts the two occurrence records into the one table the publication carries as
`tables/occurrence`: the column `record` names the kind of each row and a column one kind lacks is missing there.

`lay_out_events` adds nothing it cannot derive: the synthetic-year count is the one `publication.inputs` carries, and
the identifier is computed last, after the count, the parent identifier and every attribute and table are in place.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import replace
from typing import TYPE_CHECKING, Any, cast

import numpy as np
import pandas as pd
import xarray as xr

from multidriver_swg.boundary_condition_output.assembly import CONVERSION_PAIR
from multidriver_swg.boundary_condition_output.identity import identify
from multidriver_swg.boundary_condition_output.registry import WRITTEN_TIERS, attributes_for
from multidriver_swg.boundary_condition_output.tables import Table
from multidriver_swg.boundary_condition_output.time_axis import EPOCH, TIME_DIMENSION, encode_time
from multidriver_swg.boundary_condition_output.units import to_published_units
from multidriver_swg.boundary_condition_output.writer import Publication, PublicationRefusal
from multidriver_swg.boundary_condition_output.year_count import carry_year_count
from multidriver_swg.dispatch import SideSelection, UnknownPairError, UnregisteredSideError, function_for
from multidriver_swg.event_occurrence_modelling.event_slots import (
    EVENT_NUMBER,
    EVENT_TYPE,
    SLOT_COLUMNS,
    YEAR,
)
from multidriver_swg.event_occurrence_modelling.occurrence_record import OBSERVED, SIMULATED
from multidriver_swg.event_occurrence_modelling.record_years import FIRST_DAY
from multidriver_swg.pairs import SIDES
from multidriver_swg.timeseries_synthesis.candidate_table import ASSIGNED
from multidriver_swg.timeseries_synthesis.event_statistics import event_peak_surge, event_rain_depth

if TYPE_CHECKING:
    from collections.abc import Callable

    from multidriver_swg.event_occurrence_modelling.occurrence_record import OccurrenceRecord

EVENT_DIMENSION = "event"
EVENT_KEYS = (EVENT_TYPE, YEAR, EVENT_NUMBER)
STATISTICS_TABLE = "statistics"
OCCURRENCE_TABLE = "occurrence"
SLOTS_TABLE = "slots"
RECORD_COLUMN = "record"
RAINFALL_UNITS_ATTRIBUTE = "rainfall_units"
WATER_LEVEL_UNITS_ATTRIBUTE = "water_level_units"
MEAN_SEA_LEVEL_TERM = "mean_sea_level_term"
PRECIP_DEPTH_COLUMN = "precip_depth_mm"
SURGE_PEAK_COLUMN = "surge_peak_ft"
PRECIP_DEPTH_UNITS = "mm"
SURGE_PEAK_UNITS = "ft"
EVENT_ATTRIBUTES = ("vertical_datum", "tidal_epoch", "elevation_meaning")
# Published variable -> the source variables it is made from, in the order tried.
PUBLISHED_SOURCES: Mapping[str, tuple[str, ...]] = {
    "rain_intensity": ("rainfall",),
    "water_level": ("storm_tide",),
    "surge": ("separated_ntr", "raw_ntr"),
    "tide": ("predicted_tide", "tide"),
    MEAN_SEA_LEVEL_TERM: (MEAN_SEA_LEVEL_TERM,),
}
REQUIRED_PUBLISHED = ("rain_intensity", "water_level", "surge", "tide")
SURGE_LONG_NAMES = {
    "separated_ntr": "storm surge (separated non-tidal residual)",
    "raw_ntr": "storm surge (raw non-tidal residual)",
}
TIDE_LONG_NAMES = {
    "predicted_tide": "predicted tide",
    "tide": "tide",
}
LONG_NAMES = {
    "rain_intensity": "rainfall intensity",
    "water_level": "water level",
    MEAN_SEA_LEVEL_TERM: "mean sea level term",
}


class EventLayoutRefusal(PublicationRefusal):
    """A synthesis publication or slot table the layout refuses; the message names the event, variable or field."""


def _slot_key(event_type: str, year: int, number: int) -> str:
    """The key of one slot, as the synthesis events name it."""
    return f"{event_type}_{year}_{number}"


def _whole(value: object) -> int:
    """`value` as a whole number, refusing a value that names none."""
    if isinstance(value, bool):
        raise TypeError(f"{value!r} is not a whole number")
    if isinstance(value, int | np.integer):
        return int(value)
    if isinstance(value, float | np.floating) and value == int(value):
        return int(value)
    if isinstance(value, str) and value.strip().lstrip("-").isdigit():
        return int(value)
    raise TypeError(f"{value!r} is not a whole number")


def _slot_rows(slots: pd.DataFrame) -> list[tuple[str, str, int, int]]:
    """The slot table's rows as `(key, event_type, year, event_number)`, in table order, refusing a bad or repeated row."""
    absent = [column for column in SLOT_COLUMNS if column not in slots.columns]
    if absent:
        raise EventLayoutRefusal(f"the slot table holds no column {', '.join(absent)}")
    rows: list[tuple[str, str, int, int]] = []
    seen: set[str] = set()
    for position, record in enumerate(slots.loc[:, list(SLOT_COLUMNS)].itertuples(index=False, name=None)):
        event_type, year, number = record
        if not isinstance(event_type, str) or not event_type:
            raise EventLayoutRefusal(f"slot table row {position} names event_type {event_type!r}, not non-empty text")
        try:
            whole_year, whole_number = _whole(year), _whole(number)
        except (TypeError, ValueError):
            raise EventLayoutRefusal(
                f"slot table row {position} ({event_type!r}) has year {year!r} and event_number {number!r}, not whole numbers"
            ) from None
        key = _slot_key(event_type, whole_year, whole_number)
        if key in seen:
            raise EventLayoutRefusal(f"the slot table repeats the slot {key!r}")
        seen.add(key)
        rows.append((key, event_type, whole_year, whole_number))
    return rows


def _series_attributes(dataset: xr.Dataset) -> dict[tuple[str, str], dict[str, Any]]:
    """The attributes of each source series variable, keyed by `(event key, variable name)`."""
    attributes: dict[tuple[str, str], dict[str, Any]] = {}
    for raw_name in dataset.data_vars:
        variable = dataset.variables[raw_name]
        declared_key = variable.attrs.get("event_key")
        declared_variable = variable.attrs.get("variable")
        if isinstance(declared_key, str) and isinstance(declared_variable, str):
            key, name = declared_key, declared_variable
        else:
            parts = str(raw_name).rsplit("__", 1)
            if len(parts) != 2:  # noqa: PLR2004 -- the key and variable separator
                continue
            key, name = parts
        attributes[(key, name)] = dict(variable.attrs)
    return attributes


def _units_attribute(dataset: xr.Dataset, name: str) -> str:
    """The run-wide unit string the series root states under `name`, refusing a missing or blank value."""
    value = dataset.attrs.get(name)
    if not isinstance(value, str) or not value.strip():
        raise EventLayoutRefusal(f"the series states no {name}: a series file that states no units is refused")
    return value


def _event_form(
    key: str, variables: Mapping[str, Any], attributes: Mapping[tuple[str, str], dict[str, Any]]
) -> str | None:
    """The event form the source variables of `key` declare, or None when none states one."""
    for name in variables:
        value = attributes.get((key, name), {}).get("event_form")
        if isinstance(value, str):
            return value
    return None


def _event_step(key: str, elapsed: pd.TimedeltaIndex) -> pd.Timedelta | None:
    """The step of one event's elapsed coordinate, or None for an event of fewer than two steps."""
    if len(elapsed) < 2:  # noqa: PLR2004 -- one sample states no step
        return None
    step = pd.Timedelta(elapsed[1] - elapsed[0])
    if step <= pd.Timedelta(0):
        raise EventLayoutRefusal(f"event {key!r} states the non-positive step {step} on its elapsed coordinate")
    return step


def _source_name(key: str, published: str, variables: Mapping[str, Any]) -> str:
    """The source variable `published` is made from in `variables`, refusing an event that holds none of its candidates."""
    for candidate in PUBLISHED_SOURCES[published]:
        if candidate in variables:
            return candidate
    raise EventLayoutRefusal(
        f"event {key!r} holds no source variable for {published!r}: it holds {', '.join(sorted(variables)) or 'none'}"
    )


def _conversion(route_side: str) -> Callable[[Any], Any]:
    """The registered conversion function of the serialized conversion pair for `route_side`."""
    if route_side not in SIDES:
        raise EventLayoutRefusal(
            f"pair {CONVERSION_PAIR!r}: the publication states route side {route_side!r}, not one of {', '.join(SIDES)}"
        )
    try:
        return cast("Callable[[Any], Any]", function_for(CONVERSION_PAIR, SideSelection(default_side=route_side)))
    except (UnknownPairError, UnregisteredSideError) as error:
        raise EventLayoutRefusal(
            f"pair {CONVERSION_PAIR!r}: the run selects side {route_side!r}, which cannot run: {error}"
        ) from error


def _shared_event_attributes(
    slot_rows: list[tuple[str, str, int, int]],
    source: str,
    attributes: Mapping[tuple[str, str], dict[str, Any]],
) -> dict[str, Any]:
    """The event attributes every event states the same value for, refusing an attribute the events disagree on."""
    shared: dict[str, Any] = {}
    for attribute in EVENT_ATTRIBUTES:
        stated = [(row[0], attributes.get((row[0], source), {}).get(attribute)) for row in slot_rows]
        first_key, first_value = stated[0]
        for key, value in stated[1:]:
            if value != first_value:
                raise EventLayoutRefusal(
                    f"events {first_key!r} and {key!r} disagree on {attribute} for {source!r}: "
                    f"{first_value!r} and {value!r}"
                )
        if first_value is not None:
            shared[attribute] = first_value
    return shared


def _published_attrs(
    published: str,
    source: str,
    event_attrs: Mapping[str, Any],
    rainfall_units: str,
    water_level_units: str,
) -> dict[str, Any]:
    """The attributes one published variable carries: its unit, its long name and the water-level event attributes."""
    if published == "rain_intensity":
        return {"units": rainfall_units, "long_name": LONG_NAMES[published]}
    attrs: dict[str, Any] = {"units": water_level_units}
    if published == "surge":
        attrs["long_name"] = SURGE_LONG_NAMES[source]
    elif published == "tide":
        attrs["long_name"] = TIDE_LONG_NAMES[source]
    else:
        attrs["long_name"] = LONG_NAMES[published]
    attrs.update(event_attrs)
    return attrs


def _nullable_columns(tables: Mapping[str, Table | pd.DataFrame]) -> tuple[str, ...]:
    """The text columns that may hold a missing value in `tables`, never the three event key columns."""
    names: list[str] = []
    for table in tables.values():
        frame = table.frame if isinstance(table, Table) else table
        for column in frame.columns:
            name = str(column)
            if name in EVENT_KEYS or name in names:
                continue
            series = frame[column]
            if (series.dtype == object or isinstance(series.dtype, pd.StringDtype)) and bool(series.isna().any()):
                names.append(name)
    return tuple(names)


def _parent_identifier(frame: pd.DataFrame) -> str | None:
    """The one observed dataset identifier the statistics rows name, or None when they name none."""
    if "observed_event_dataset_id" not in frame.columns:
        return None
    values: list[str] = []
    for value in frame["observed_event_dataset_id"].tolist():
        if value is None or (isinstance(value, float) and value != value) or value is pd.NA:
            continue
        if not isinstance(value, str) or not value:
            raise EventLayoutRefusal(
                f"an assigned row names observed_event_dataset_id {value!r}, not a non-empty identifier"
            )
        if value not in values:
            values.append(value)
    if len(values) > 1:
        raise EventLayoutRefusal(
            f"the assigned rows name more than one observed dataset: {', '.join(values)}; a publication has one parent"
        )
    return values[0] if values else None


def _statistics_table(
    publication: Publication,
    slot_rows: list[tuple[str, str, int, int]],
    precip_depth: Mapping[str, float],
    surge_peak: Mapping[str, float],
) -> Table:
    """The published statistics table: the assigned rows, keyed by the slot, with the two reconciled columns."""
    statistics = publication.tables.get(STATISTICS_TABLE)
    if statistics is None:
        raise EventLayoutRefusal(f"the publication carries no {STATISTICS_TABLE!r} table")
    frame = (statistics.frame if isinstance(statistics, Table) else statistics).copy()
    column_attrs: dict[str, Any] = dict(statistics.column_attrs) if isinstance(statistics, Table) else {}
    if "candidate_outcome" in frame.columns:
        frame = frame[frame["candidate_outcome"] == ASSIGNED]
    frame = frame.reset_index(drop=True)
    if "emission_identity" not in frame.columns:
        raise EventLayoutRefusal(
            f"the {STATISTICS_TABLE!r} table holds no emission_identity column to join its rows to the slots"
        )
    slots_by_key = {row[0]: row for row in slot_rows}
    event_types: list[str] = []
    years: list[int] = []
    numbers: list[int] = []
    depths: list[float] = []
    peaks: list[float] = []
    for position, identity in enumerate(frame["emission_identity"].tolist()):
        slot = slots_by_key.get(identity) if isinstance(identity, str) else None
        if slot is None:
            raise EventLayoutRefusal(
                f"statistics row {position} names the event {identity!r}, which the slot table does not hold"
            )
        key, event_type, year, number = slot
        event_types.append(event_type)
        years.append(year)
        numbers.append(number)
        depths.append(precip_depth[key])
        peaks.append(surge_peak[key])
    frame[EVENT_TYPE] = pd.Series(event_types, dtype=object)
    frame[YEAR] = pd.Series(years, dtype="int64")
    frame[EVENT_NUMBER] = pd.Series(numbers, dtype="int64")
    frame[PRECIP_DEPTH_COLUMN] = pd.Series(depths, dtype="float64")
    frame[SURGE_PEAK_COLUMN] = pd.Series(peaks, dtype="float64")
    column_attrs[PRECIP_DEPTH_COLUMN] = {"units": PRECIP_DEPTH_UNITS, "long_name": "event precipitation depth"}
    column_attrs[SURGE_PEAK_COLUMN] = {"units": SURGE_PEAK_UNITS, "long_name": "event peak surge"}
    return Table(frame, column_attrs)


def _published_names(first_variables: Mapping[str, Any]) -> list[str]:
    """The published variables one form's source variables make: the four always, and the term when the form holds it."""
    names: list[str] = list(REQUIRED_PUBLISHED)
    if MEAN_SEA_LEVEL_TERM in first_variables:
        names.append(MEAN_SEA_LEVEL_TERM)
    return names


def _laid_out_dataset(
    publication: Publication,
    slot_rows: list[tuple[str, str, int, int]],
    grouped: Mapping[str, Mapping[str, tuple[pd.TimedeltaIndex, np.ndarray]]],
    step: pd.Timedelta,
) -> xr.Dataset:
    """The series of `grouped` in the gate's layout, on one `event` and `timestep` dimension pair."""
    dataset = publication.dataset
    rainfall_units = _units_attribute(dataset, RAINFALL_UNITS_ATTRIBUTE)
    water_level_units = _units_attribute(dataset, WATER_LEVEL_UNITS_ATTRIBUTE)
    attributes = _series_attributes(dataset)
    first_key = slot_rows[0][0]
    first_variables = grouped[first_key]
    published_names = _published_names(first_variables)
    sources = {name: _source_name(first_key, name, first_variables) for name in published_names}
    max_steps = max(len(elapsed) for _, elapsed in _event_elapsed(grouped))
    arrays = {name: np.full((len(slot_rows), max_steps), np.nan, dtype="float64") for name in published_names}
    for position, (key, _, _, _) in enumerate(slot_rows):
        variables = grouped[key]
        for name in published_names:
            _, values = variables[sources[name]]
            arrays[name][position, : len(values)] = np.asarray(values, dtype="float64")
    shared_attrs = {name: _shared_event_attributes(slot_rows, sources[name], attributes) for name in published_names}
    data_vars = {
        name: xr.Variable(
            (EVENT_DIMENSION, TIME_DIMENSION),
            arrays[name],
            attrs=_published_attrs(
                name,
                sources[name],
                shared_attrs[name],
                rainfall_units,
                water_level_units,
            ),
        )
        for name in published_names
    }
    event_types = np.empty(len(slot_rows), dtype=object)
    event_types[:] = [row[1] for row in slot_rows]
    coords = {
        EVENT_TYPE: (EVENT_DIMENSION, event_types),
        YEAR: (EVENT_DIMENSION, np.array([row[2] for row in slot_rows], dtype=np.int64)),
        EVENT_NUMBER: (EVENT_DIMENSION, np.array([row[3] for row in slot_rows], dtype=np.int64)),
        TIME_DIMENSION: pd.date_range(start=pd.Timestamp(EPOCH), periods=max_steps, freq=step).to_numpy(),
    }
    declared_root = {
        row.name for row in attributes_for(publication.kind) if row.scope == "root" and row.tier in WRITTEN_TIERS
    }
    root_attrs = {name: value for name, value in dataset.attrs.items() if name in declared_root}
    return xr.Dataset(data_vars, coords=coords, attrs=root_attrs)


def _event_elapsed(
    grouped: Mapping[str, Mapping[str, tuple[pd.TimedeltaIndex, np.ndarray]]],
) -> list[tuple[str, pd.TimedeltaIndex]]:
    """Each event's elapsed coordinate, one per event, refusing an event whose variables disagree on it."""
    elapsed: list[tuple[str, pd.TimedeltaIndex]] = []
    for key, variables in grouped.items():
        first_index: pd.TimedeltaIndex | None = None
        for _, (index, _values) in variables.items():
            if first_index is None:
                first_index = index
            elif not index.equals(first_index):
                raise EventLayoutRefusal(f"event {key!r} states more than one elapsed coordinate across its variables")
        if first_index is not None:
            elapsed.append((key, first_index))
    return elapsed


def lay_out_events(publication: Publication, slots: pd.DataFrame) -> Publication:
    """`publication` with its series, statistics and slot table in the gate's layout, by table T-layout.

    Refuses events of different steps or forms, a slot with no event, an event with no slot, and a series that states
    no units. The synthetic-year count is carried from `publication.inputs.occurrence_record`; the identifier is
    computed last over the laid-out publication.
    """
    dataset = publication.dataset
    slot_rows = _slot_rows(slots)
    from multidriver_swg.timeseries_synthesis.output_files import series_by_event

    grouped = series_by_event(dataset)
    slot_keys = [row[0] for row in slot_rows]
    for key in slot_keys:
        if key not in grouped:
            raise EventLayoutRefusal(f"slot {key!r} has no event in the series")
    for key in sorted(set(grouped) - set(slot_keys)):
        raise EventLayoutRefusal(f"event {key!r} has no slot in the slot table")
    if not slot_rows:
        raise EventLayoutRefusal("the slot table and the series hold no event to lay out")

    attributes = _series_attributes(dataset)
    first_key = slot_rows[0][0]
    first_signature = (
        _event_form(first_key, grouped[first_key], attributes),
        frozenset(grouped[first_key]),
    )
    for key, variables in grouped.items():
        signature = (_event_form(key, variables, attributes), frozenset(variables))
        if signature != first_signature:
            raise EventLayoutRefusal(
                f"events {first_key!r} and {key!r} are of different forms: "
                f"{first_signature[0]!r} holding {', '.join(sorted(first_signature[1]))} and "
                f"{signature[0]!r} holding {', '.join(sorted(signature[1]))}"
            )
    steps: dict[str, pd.Timedelta] = {}
    for key, index in _event_elapsed(grouped):
        step = _event_step(key, index)
        if step is not None:
            steps[key] = step
    if not steps:
        raise EventLayoutRefusal("no event holds two steps, so the series states no common step")
    distinct_steps = sorted(set(steps.values()))
    if len(distinct_steps) > 1:
        named = ", ".join(f"{key} at {step}" for key, step in steps.items())
        raise EventLayoutRefusal(f"events of different steps: {named}")
    common_step = distinct_steps[0]

    step_hours = float(common_step / pd.Timedelta(hours=1))
    first_variables = grouped[first_key]
    published_names = _published_names(first_variables)
    sources = {name: _source_name(first_key, name, first_variables) for name in published_names}
    precip_depth: dict[str, float] = {}
    surge_peak: dict[str, float] = {}
    for key in slot_keys:
        variables = grouped[key]
        rain_index, rain_values = variables[sources["rain_intensity"]]
        surge_index, surge_values = variables[sources["surge"]]
        precip_depth[key] = event_rain_depth(
            pd.Series(np.asarray(rain_values, dtype="float64"), index=rain_index), step_hours
        )
        surge_peak[key] = event_peak_surge(pd.Series(np.asarray(surge_values, dtype="float64"), index=surge_index))

    laid = _laid_out_dataset(publication, slot_rows, grouped, common_step)
    laid = to_published_units(laid, _conversion(publication.inputs.route_side))
    laid = encode_time(laid)

    slot_frame = slots.reset_index(drop=True).copy()
    slot_frame[EVENT_TYPE] = slot_frame[EVENT_TYPE].astype(object)
    slot_frame[YEAR] = slot_frame[YEAR].astype("int64")
    slot_frame[EVENT_NUMBER] = slot_frame[EVENT_NUMBER].astype("int64")
    tables: dict[str, Table | pd.DataFrame] = dict(publication.tables)
    tables[STATISTICS_TABLE] = _statistics_table(publication, slot_rows, precip_depth, surge_peak)
    tables[SLOTS_TABLE] = Table(slot_frame, {})
    record = publication.inputs.occurrence_record
    if record is None:
        raise EventLayoutRefusal("the publication carries no occurrence record, so n_synthetic_years cannot be carried")
    laid_publication = replace(publication, dataset=laid, tables=tables, nullable=_nullable_columns(tables))
    laid_publication = carry_year_count(laid_publication, record)
    statistics_table = tables[STATISTICS_TABLE]
    statistics_frame = statistics_table.frame if isinstance(statistics_table, Table) else statistics_table
    parent = _parent_identifier(statistics_frame)
    if parent is not None:
        copied = laid_publication.dataset.copy(deep=False)
        copied.attrs = {**copied.attrs, "parent_id": parent}
        laid_publication = replace(laid_publication, dataset=copied)
    identifier = identify(laid_publication)
    copied = laid_publication.dataset.copy(deep=False)
    copied.attrs = {**copied.attrs, "id": identifier}
    return replace(laid_publication, dataset=copied)


def _occurrence_rows(record: OccurrenceRecord, label: str) -> list[dict[str, object]]:
    """The rows of one occurrence record's counts frame, with the record column and the first day written as text."""
    frame = record.counts.reset_index(drop=True)
    rows: list[dict[str, object]] = []
    for record_row in frame.to_dict("records"):
        values: dict[str, object] = {RECORD_COLUMN: label}
        for column, value in record_row.items():
            if column == FIRST_DAY:
                values[str(column)] = None if pd.isna(value) else pd.Timestamp(value).date().isoformat()
            elif value is None or pd.isna(value):
                values[str(column)] = None
            elif isinstance(value, bool | np.bool_):
                values[str(column)] = bool(value)
            elif isinstance(value, int | np.integer):
                values[str(column)] = int(value)
            elif isinstance(value, float | np.floating):
                values[str(column)] = float(value)
            else:
                values[str(column)] = value
        rows.append(values)
    return rows


def _occurrence_column(values: list[object], column: str) -> pd.Series:
    """One column of the occurrence table as its stored dtype: text with missing where text, numbers with NaN where missing."""
    present = [value for value in values if value is not None]
    if column in (RECORD_COLUMN, FIRST_DAY):
        return pd.Series(values, dtype=object)
    if not present:
        return pd.Series([np.nan] * len(values), dtype="float64")
    numeric = all(
        isinstance(value, int | float | np.integer | np.floating) and not isinstance(value, bool | np.bool_)
        for value in present
    )
    if not numeric:
        return pd.Series(values, dtype=object)
    if len(present) != len(values):
        numbers = [np.nan if value is None else float(cast("int | float", value)) for value in values]
        return pd.Series(numbers, dtype="float64")
    if all(isinstance(value, int | np.integer) and not isinstance(value, bool | np.bool_) for value in present):
        return pd.Series(values, dtype="int64")
    return pd.Series(values, dtype="float64")


def occurrence_table(observed: OccurrenceRecord, simulated: OccurrenceRecord) -> Table:
    """The one `tables/occurrence` table of both records, with `record` and a missing value where one kind lacks a column."""
    rows = _occurrence_rows(observed, OBSERVED) + _occurrence_rows(simulated, SIMULATED)
    columns = [RECORD_COLUMN]
    for record in (observed, simulated):
        for column in record.counts.columns:
            name = str(column)
            if name not in columns:
                columns.append(name)
    data = {column: _occurrence_column([row.get(column) for row in rows], column) for column in columns}
    return Table(pd.DataFrame(data, columns=columns), {})


__all__ = [
    "EVENT_DIMENSION",
    "EVENT_KEYS",
    "OCCURRENCE_TABLE",
    "SLOTS_TABLE",
    "STATISTICS_TABLE",
    "EventLayoutRefusal",
    "lay_out_events",
    "occurrence_table",
]
