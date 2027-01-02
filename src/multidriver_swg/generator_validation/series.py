"""The synthesized-series alignment, statistics and acceptance route interfaces of generator validation.

The synthesized series are compared as the donation comparison: each assigned simulated
event is aligned at its first rain or at its surge peak (`align_event_series`), the donor-reuse, envelope and
applied-rescaling statistics are published as `descriptive` `statistic` rows of the validation record, and the
series-acceptance decision `generator-validation.series-acceptance` adds fields to a statistic row and never a
decision over the run. The series-statistic registry holds one `SeriesStatistic(name, unit, function, assumptions)`
per computed statistic, keyed by the row's `statistic` name, so a further statistic is one registry entry adding
rows keyed by its own name and changing no existing statistic, route or consumer.

The statistics published here are:

- donor reuse: per event class and donor, the count of simulated events rescaled from the donor; per event class,
  the count of distinct donors used beside the count of observed events with rain or surge, and the share of
  simulated events taken by the donor that the largest number of simulated events used;
- each rescaling envelope: per event class, donor and series, the quantiles at each plotted time step;
- the donor's observed series outside the envelope's outer band: the share of compared time steps at which the
  donor's observed series lies outside the outer band. The validation rule's declared reads publish no observed
  event series, so the contributor emits this statistic `not computed` with that reason and the helper
  `outside_band_share` computes it on known input;
- the applied rescaling quantiles: per event class and donor, the quantiles of the applied rain rescaling factor,
  the applied NTR offset and the applied tide time shift over the assigned events. `timeseries-synthesis` does not
  publish the applied rain rescaling factor and NTR offset, so their quantile rows are `not computed` with the
  reason `DR6_REASON`; the tide time shift is read from each assigned event's replay token.

The route `no_bound` is the named default and adds no field to a row; `configured_bounds` requires a bound per
statistic name and adds `bound` and `outside_bound` to each computed row of a bounded statistic.
"""

from __future__ import annotations

import json
import math
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from types import MappingProxyType

import numpy as np
import pandas as pd
import xarray as xr

from multidriver_swg.generator_validation.inputs import ValidationInputs
from multidriver_swg.generator_validation.qualification import SYNTHESIZED_SERIES
from multidriver_swg.generator_validation.replication import DESCRIPTIVE

# The quantile probabilities the record publishes for each envelope time step and for each rescaling statistic.
QUANTILE_LEVELS: tuple[float, ...] = (0.05, 0.5, 0.95)
OUTER_BAND: tuple[float, float] = (QUANTILE_LEVELS[0], QUANTILE_LEVELS[-1])

# The logical series names and the published forcing variables each may appear as, in preference order.
SERIES_NAMES: tuple[str, ...] = ("rainfall", "surge", "tide", "waterlevel")
SERIES_VARIABLES: Mapping[str, tuple[str, ...]] = MappingProxyType(
    {
        "rainfall": ("rainfall",),
        "surge": ("separated_ntr", "raw_ntr", "ntr", "surge"),
        "tide": ("predicted_tide", "tide"),
        "waterlevel": ("storm_tide", "waterlevel"),
    }
)
SERIES_UNITS: Mapping[str, str] = MappingProxyType(
    {
        "rainfall": "mm/h",
        "surge": "m",
        "tide": "m",
        "waterlevel": "m",
    }
)

# The statistic names the record carries, one per entry of `SERIES_STATISTICS`.
DONOR_REUSE_COUNT = "donor_reuse_count"
DISTINCT_DONOR_COUNT = "distinct_donor_count"
LARGEST_DONOR_SHARE = "largest_donor_share"
ENVELOPE_QUANTILE = "envelope_quantile"
OUTSIDE_BAND_SHARE = "outside_band_share"
RAIN_RESCALING_FACTOR_QUANTILE = "rain_rescaling_factor_quantile"
NTR_OFFSET_QUANTILE = "ntr_offset_quantile"
TIDE_TIME_SHIFT_QUANTILE = "tide_time_shift_quantile"

# timeseries-synthesis does not publish the applied rain rescaling factor or NTR offset.
DR6_REASON = "timeseries-synthesis does not publish the applied value"
NO_DONOR_REASON = "no donor identified"
NO_EVENTS_REASON = "no assigned simulated event of this event class"
NO_OBSERVED_SERIES_REASON = "the donor's observed series is not a published input the validation rule reads"
NO_TIDE_OFFSET_REASON = "the replay token records no tide offset"

# The two spellings a configured bound may take for one statistic in `[generator_validation.series_acceptance]`.
BOUND_KEYS = ("lower", "upper")
_DRIVERS = ("rain", "ntr")


class SeriesError(ValueError):
    """A series event, aligned table, statistic value or series-acceptance selection this module refuses."""


@dataclass(frozen=True)
class SeriesValue:
    """One value a series statistic contributes: its scope, status, value, unit override and counts."""

    event_class: str
    donor: str | None
    status: str
    value: float | None
    counts: Mapping[str, int]
    reason: str | None = None
    series: str | None = None
    unit: str | None = None
    detail: Mapping[str, object] = field(default_factory=dict)

    def __post_init__(self) -> None:
        if not isinstance(self.event_class, str) or not self.event_class.strip():
            raise SeriesError(f"series value event_class {self.event_class!r}: non-empty text")
        if self.donor is not None and (not isinstance(self.donor, str) or not self.donor.strip()):
            raise SeriesError(f"series value donor {self.donor!r}: non-empty text or None")
        if self.status not in ("computed", "not computed"):
            raise SeriesError(f"series value status {self.status!r}: 'computed' or 'not computed'")
        if not isinstance(self.counts, Mapping) or not self.counts:
            raise SeriesError("series value counts: a non-empty mapping of count names to whole numbers")
        for name, count in self.counts.items():
            if not isinstance(name, str) or not name.strip():
                raise SeriesError(f"series value count name {name!r}: non-empty text")
            if isinstance(count, bool) or not isinstance(count, int) or count < 0:
                raise SeriesError(f"series value count {name!r} is {count!r}: a whole number of at least 0")
        if self.status == "computed":
            if self.value is None or isinstance(self.value, bool) or not isinstance(self.value, int | float):
                raise SeriesError(f"computed series value {self.value!r}: a finite number")
            number = float(self.value)
            if not math.isfinite(number):
                raise SeriesError(f"computed series value {self.value!r}: a finite number")
            if self.reason is not None:
                raise SeriesError(f"computed series value carries reason {self.reason!r}")
            object.__setattr__(self, "value", number)
        else:
            if self.value is not None:
                raise SeriesError(f"not computed series value carries value {self.value!r}: it is null")
            if not isinstance(self.reason, str) or not self.reason.strip():
                raise SeriesError("not computed series value carries no reason")
        if self.series is not None and self.series not in SERIES_NAMES:
            raise SeriesError(f"series value series {self.series!r}: one of {', '.join(SERIES_NAMES)}")
        if self.unit is not None and (not isinstance(self.unit, str) or not self.unit.strip()):
            raise SeriesError(f"series value unit {self.unit!r}: non-empty text or None")
        if not isinstance(self.detail, Mapping):
            raise SeriesError(f"series value detail {self.detail!r}: a mapping")
        for key, item in self.detail.items():
            if not isinstance(key, str) or not key.strip():
                raise SeriesError(f"series value detail key {key!r}: non-empty text")
            if isinstance(item, bool | int | float | str):
                continue
            raise SeriesError(f"series value detail {key!r} is {item!r}: text, number or boolean")


SeriesFunction = Callable[[ValidationInputs], Iterable[SeriesValue]]


@dataclass(frozen=True)
class SeriesStatistic:
    """One entry of the series-statistic registry: its row name, unit, computing function and assumptions."""

    name: str
    unit: str
    function: SeriesFunction
    assumptions: str

    def __post_init__(self) -> None:
        if not isinstance(self.name, str) or not self.name.strip():
            raise SeriesError(f"series statistic name {self.name!r}: non-empty text")
        if not isinstance(self.unit, str) or not self.unit.strip():
            raise SeriesError(f"series statistic {self.name!r} unit {self.unit!r}: non-empty text")
        if not callable(self.function):
            raise SeriesError(f"series statistic {self.name!r} function {self.function!r}: it is callable")
        if not isinstance(self.assumptions, str) or not self.assumptions.strip():
            raise SeriesError(f"series statistic {self.name!r} assumptions {self.assumptions!r}: non-empty text")


@dataclass(frozen=True)
class SeriesEvent:
    """One assigned simulated event read from the statistics table: its slot key, class, donors and tide offset."""

    slot_key: str
    event_class: str
    donors: tuple[str, ...]
    tide_offset: float | None


def _format_step(stamp: pd.Timestamp | pd.Timedelta | object) -> str:
    """Format one aligned elapsed-time index value in hours for a deterministic cell identifier."""
    if isinstance(stamp, pd.Timedelta):
        hours = float(stamp / pd.Timedelta(hours=1))
    else:
        try:
            hours = float(pd.Timedelta(stamp) / pd.Timedelta(hours=1))
        except (TypeError, ValueError):
            return str(stamp)
    if hours == int(hours):
        return f"{int(hours)}h"
    return f"{hours:g}h"


def _published_variable(forcing: xr.Dataset, key: str, series: str) -> str | None:
    """Return the published variable name of `series` for the event keyed `key`, or None when absent."""
    for variable in SERIES_VARIABLES[series]:
        name = f"{key}__{variable}"
        if name in forcing.data_vars:
            return name
    return None


def _series_for_key(forcing: xr.Dataset, key: str, series: str) -> pd.Series | None:
    """Return the published raw series of `series` for the event keyed `key`, indexed by its elapsed time."""
    if series not in SERIES_VARIABLES:
        raise SeriesError(f"series {series!r}: one of {', '.join(SERIES_NAMES)}")
    if not isinstance(forcing, xr.Dataset):
        raise SeriesError(f"forcing {forcing!r} is {type(forcing).__name__}: it is an xarray.Dataset")
    name = _published_variable(forcing, key, series)
    if name is None:
        return None
    # `forcing.variables`, not `forcing[name]`: a DataArray built per event walks every coordinate of the dataset.
    variable = forcing.variables[name]
    coordinate = forcing.variables[variable.dims[0]]
    index = pd.TimedeltaIndex(pd.to_timedelta(coordinate.values), name="elapsed")
    values = pd.to_numeric(pd.Series(variable.values, dtype=float), errors="coerce").to_numpy(dtype=float)
    return pd.Series(values, index=index, name=key, dtype=float)


def _surge_peak_stamp(forcing: xr.Dataset, key: str) -> pd.Timedelta | None:
    """Return the stamp of the surge series' first maximum for the event keyed `key`, or None when unavailable."""
    surge = _series_for_key(forcing, key, "surge")
    if surge is None:
        return None
    defined = surge.dropna()
    if defined.empty:
        return None
    return pd.Timedelta(defined.idxmax())


def align_event_series(forcing: xr.Dataset, key: str, series: str) -> pd.Series | None:
    """Return the aligned series of the event keyed `key` for `series`, or None when the event publishes none.

    The rainfall series is trimmed to the steps from its first to its last positive rainfall, missing steps are
    zero-filled and its index starts at zero at the first positive step. The surge, tide and waterlevel series keep
    every step and are reindexed so the event's surge peak lies at zero elapsed time, falling back to the series'
    first step when the event publishes no defined surge series. The alignment is the current translation of
    `_b7.1_qaqc_simulated_events.py:317-353`.
    """
    raw = _series_for_key(forcing, key, series)
    if raw is None:
        return None
    if series == "rainfall":
        positive = raw[raw > 0]
        if positive.empty:
            result = raw.fillna(0.0)
            result.index = result.index - result.index[0] if len(result) else result.index
            return result
        result = raw.loc[positive.index.min() : positive.index.max()].fillna(0.0)
        result.index = result.index - result.index[0]
        return result
    peak = _surge_peak_stamp(forcing, key)
    result = raw.copy()
    if peak is not None:
        result.index = result.index - peak
    elif len(result):
        result.index = result.index - result.index[0]
    return result


def align_series(forcing: xr.Dataset, keys: Iterable[str], series: str) -> pd.DataFrame:
    """Return the aligned series of `series` for every key in `keys` as one table of elapsed time by event key."""
    if series not in SERIES_VARIABLES:
        raise SeriesError(f"series {series!r}: one of {', '.join(SERIES_NAMES)}")
    columns: list[pd.Series] = []
    for key in keys:
        aligned = align_event_series(forcing, key, series)
        if aligned is not None:
            columns.append(aligned)
    if not columns:
        return pd.DataFrame(index=pd.TimedeltaIndex([], name="elapsed"))
    table = pd.concat(columns, axis=1, sort=True)
    table.index.name = "elapsed"
    return table


def _token_document(text: object, slot_key: str) -> Mapping[str, object]:
    """Parse the statistics row's `replay_token` canonical JSON; a null token is an empty document."""
    if text is None:
        return {}
    if isinstance(text, str):
        if not text.strip():
            return {}
        try:
            document = json.loads(text)
        except json.JSONDecodeError as error:
            raise SeriesError(f"simulated event {slot_key!r} replay token is not JSON: {error}") from error
        if not isinstance(document, Mapping):
            raise SeriesError(f"simulated event {slot_key!r} replay token is {type(document).__name__}, not an object")
        return document
    if isinstance(text, float) and math.isnan(text):
        return {}
    raise SeriesError(f"simulated event {slot_key!r} replay token is {text!r}: canonical JSON text or null")


def _donor_argument(value: object) -> str | None:
    """Return a donor identity as its text spelling, or None for an absent, boolean or non-finite value."""
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, int):
        return str(value)
    if isinstance(value, float):
        return str(value) if math.isfinite(value) else None
    if isinstance(value, str) and value.strip():
        return value
    return None


def _event_donors(token: Mapping[str, object]) -> tuple[str, ...]:
    """Return the distinct donor identities a replay token records for its terminal attempt, in token order."""
    body = token.get("body")
    body = body if isinstance(body, Mapping) else {}
    found: list[str] = []

    def add(value: object) -> None:
        donor = _donor_argument(value)
        if donor is not None and donor not in found:
            found.append(donor)

    unit = body.get("unit")
    if isinstance(unit, Mapping):
        for driver in _DRIVERS:
            add(unit.get(driver))
    else:
        add(unit)
    accepted = body.get("accepted")
    if isinstance(accepted, Mapping):
        for driver in _DRIVERS:
            entry = accepted.get(driver)
            if isinstance(entry, Mapping):
                add(entry.get("donor"))
            else:
                add(entry)
    add(body.get("donor"))
    if not found:
        searches = token.get("searches")
        if isinstance(searches, Mapping):
            for driver in _DRIVERS:
                entry = searches.get(driver)
                if isinstance(entry, Mapping):
                    add(entry.get("donor"))
    return tuple(found)


def _event_tide_offset(token: Mapping[str, object]) -> float | None:
    """Return the tide time shift the replay token records in hours, or None when it records none."""
    body = token.get("body")
    body = body if isinstance(body, Mapping) else {}
    candidates: list[object] = []
    outcomes = body.get("outcomes")
    if isinstance(outcomes, Mapping):
        tide = outcomes.get("tide")
        if isinstance(tide, Mapping):
            candidates.append(tide.get("start_offset"))
        else:
            candidates.append(tide)
        candidates.append(outcomes.get("tide_offset"))
    tide_body = body.get("tide")
    if isinstance(tide_body, Mapping):
        candidates.append(tide_body.get("start_offset"))
    candidates.append(body.get("tide_offset"))
    for candidate in candidates:
        if isinstance(candidate, bool) or not isinstance(candidate, int | float):
            continue
        number = float(candidate)
        if math.isfinite(number):
            return number
    return None


def series_events(inputs: ValidationInputs) -> tuple[SeriesEvent, ...]:
    """Return the assigned simulated events of `inputs`, read from its statistics table and published labels."""
    if not isinstance(inputs, ValidationInputs):
        raise SeriesError(f"inputs {inputs!r} is {type(inputs).__name__}: it is a ValidationInputs")
    frame = inputs.synthesis_statistics
    if not isinstance(frame, pd.DataFrame):
        raise SeriesError(f"synthesis_statistics is {type(frame).__name__}: a data frame")
    if "candidate_outcome" not in frame.columns or "emission_identity" not in frame.columns:
        raise SeriesError(
            "synthesis_statistics lacks the 'candidate_outcome' or 'emission_identity' column the row contract publishes"
        )
    events: list[SeriesEvent] = []
    seen: set[str] = set()
    for _, row in frame.iterrows():
        if str(row.get("candidate_outcome")) != "assigned":
            continue
        raw_key = row.get("emission_identity")
        if not isinstance(raw_key, str) or not raw_key.strip():
            raise SeriesError(f"synthesis_statistics assigned row states emission_identity {raw_key!r}: non-empty text")
        if raw_key in seen:
            raise SeriesError(f"synthesis_statistics repeats assigned emission_identity {raw_key!r}")
        seen.add(raw_key)
        event_class = inputs.simulated_labels.get(raw_key)
        if event_class is None:
            raise SeriesError(f"simulated labels hold no class for assigned event {raw_key!r}")
        text = row.get("replay_token") if "replay_token" in frame.columns else None
        token = _token_document(text, raw_key)
        events.append(SeriesEvent(raw_key, event_class, _event_donors(token), _event_tide_offset(token)))
    return tuple(events)


def _ordered_classes(inputs: ValidationInputs) -> tuple[str, ...]:
    """Return the published event classes in the modelled-statistic artifact's order."""
    classes = tuple(inputs.classes)
    if classes:
        return classes
    return tuple(dict.fromkeys(event.event_class for event in inputs.observed_events))


def _for_class(events: Sequence[SeriesEvent], event_class: str) -> list[SeriesEvent]:
    return [event for event in events if event.event_class == event_class]


def _donor_groups(events: Sequence[SeriesEvent]) -> dict[str, list[SeriesEvent]]:
    """Group events by each distinct donor identity they name, donors sorted by their text spelling."""
    groups: dict[str, list[SeriesEvent]] = {}
    for event in events:
        for donor in event.donors:
            groups.setdefault(donor, []).append(event)
    return {donor: groups[donor] for donor in sorted(groups)}


def _available_series(inputs: ValidationInputs, events: Sequence[SeriesEvent]) -> tuple[str, ...]:
    """Return the logical series the forcing artifact publishes for at least one of `events`."""
    forcing = inputs.synthetic_forcing
    if not isinstance(forcing, xr.Dataset):
        raise SeriesError(f"synthetic_forcing is {type(forcing).__name__}: an xarray.Dataset")
    available: list[str] = []
    for series in SERIES_NAMES:
        if any(_published_variable(forcing, event.slot_key, series) is not None for event in events):
            available.append(series)
    return tuple(available)


def _classes_available_series(inputs: ValidationInputs) -> dict[str, tuple[str, ...]]:
    """Return each published event class's published forced series, whether or not it has an assigned event."""
    forcing = inputs.synthetic_forcing
    if not isinstance(forcing, xr.Dataset):
        raise SeriesError(f"synthetic_forcing is {type(forcing).__name__}: an xarray.Dataset")
    class_keys: dict[str, list[str]] = {}
    for event in series_events(inputs):
        class_keys.setdefault(event.event_class, []).append(event.slot_key)
    available: dict[str, tuple[str, ...]] = {}
    for event_class in _ordered_classes(inputs):
        keys = class_keys.get(event_class, [])
        available[event_class] = tuple(
            series
            for series in SERIES_NAMES
            if any(_published_variable(forcing, key, series) is not None for key in keys)
        )
    return available


def _donor_reuse_counts(inputs: ValidationInputs) -> list[SeriesValue]:
    events = series_events(inputs)
    values: list[SeriesValue] = []
    for event_class in _ordered_classes(inputs):
        class_events = _for_class(events, event_class)
        groups = _donor_groups(class_events)
        if not groups:
            values.append(
                SeriesValue(
                    event_class,
                    None,
                    "not computed",
                    None,
                    {"assigned_events": len(class_events)},
                    reason=NO_DONOR_REASON,
                )
            )
            continue
        for donor, donor_events in groups.items():
            values.append(
                SeriesValue(
                    event_class,
                    donor,
                    "computed",
                    float(len(donor_events)),
                    {"assigned_events": len(class_events), "donor_events": len(donor_events)},
                )
            )
    return values


def _observed_with_rain_or_surge(inputs: ValidationInputs, event_class: str) -> int:
    return sum(1 for event in inputs.observed_events if event.event_class == event_class)


def _distinct_donor_counts(inputs: ValidationInputs) -> list[SeriesValue]:
    events = series_events(inputs)
    values: list[SeriesValue] = []
    for event_class in _ordered_classes(inputs):
        class_events = _for_class(events, event_class)
        distinct = sorted({donor for event in class_events for donor in event.donors})
        counts = {
            "assigned_events": len(class_events),
            "observed_events_with_rain_or_surge": _observed_with_rain_or_surge(inputs, event_class),
        }
        if not class_events:
            values.append(SeriesValue(event_class, None, "not computed", None, counts, reason=NO_EVENTS_REASON))
        elif not distinct:
            values.append(SeriesValue(event_class, None, "not computed", None, counts, reason=NO_DONOR_REASON))
        else:
            values.append(SeriesValue(event_class, None, "computed", float(len(distinct)), counts))
    return values


def _largest_donor_share(inputs: ValidationInputs) -> list[SeriesValue]:
    events = series_events(inputs)
    values: list[SeriesValue] = []
    for event_class in _ordered_classes(inputs):
        class_events = _for_class(events, event_class)
        groups = _donor_groups(class_events)
        if not class_events:
            values.append(
                SeriesValue(
                    event_class,
                    None,
                    "not computed",
                    None,
                    {"assigned_events": 0},
                    reason=NO_EVENTS_REASON,
                )
            )
            continue
        if not groups:
            values.append(
                SeriesValue(
                    event_class,
                    None,
                    "not computed",
                    None,
                    {"assigned_events": len(class_events)},
                    reason=NO_DONOR_REASON,
                )
            )
            continue
        largest = max(len(group) for group in groups.values())
        values.append(
            SeriesValue(
                event_class,
                None,
                "computed",
                float(largest / len(class_events)),
                {"assigned_events": len(class_events), "largest_donor_count": largest},
            )
        )
    return values


def _envelope_quantiles(inputs: ValidationInputs) -> list[SeriesValue]:
    events = series_events(inputs)
    forcing = inputs.synthetic_forcing
    available_by_class = _classes_available_series(inputs)
    values: list[SeriesValue] = []
    for event_class in _ordered_classes(inputs):
        class_events = _for_class(events, event_class)
        groups = _donor_groups(class_events)
        if not groups:
            series_list = available_by_class.get(event_class, ()) or (() if class_events else SERIES_NAMES)
            reason = NO_DONOR_REASON if class_events else NO_EVENTS_REASON
            for series in series_list:
                values.append(
                    SeriesValue(
                        event_class,
                        None,
                        "not computed",
                        None,
                        {"donor_events": 0, "time_steps": 0},
                        reason=reason,
                        series=series,
                        unit=SERIES_UNITS[series],
                    )
                )
            continue
        for donor, donor_events in groups.items():
            for series in available_by_class.get(event_class, ()):
                columns = [
                    aligned
                    for event in donor_events
                    if (aligned := align_event_series(forcing, event.slot_key, series)) is not None
                ]
                if not columns:
                    continue
                table = pd.concat(columns, axis=1, sort=True).fillna(0.0)
                steps = list(table.index)
                for position, stamp in enumerate(steps):
                    row_values = table.iloc[position].to_numpy(dtype=float)
                    for level in QUANTILE_LEVELS:
                        values.append(
                            SeriesValue(
                                event_class,
                                donor,
                                "computed",
                                float(np.quantile(row_values, level)),
                                {"donor_events": len(columns), "time_steps": len(steps)},
                                series=series,
                                unit=SERIES_UNITS[series],
                                detail={"quantile": f"{level:.2f}", "step": _format_step(stamp)},
                            )
                        )
    return values


def outside_band_share(
    observed: pd.Series,
    envelope: pd.DataFrame,
    *,
    lower_level: float = OUTER_BAND[0],
    upper_level: float = OUTER_BAND[1],
) -> float | None:
    """Return the share of compared envelope time steps where `observed` lies outside the outer band, else None.

    `envelope` holds one column per aligned simulated event on its elapsed-time index; missing steps are zero-filled
    as the legacy envelope chart does. At each time step the outer band is the `lower_level` to `upper_level`
    quantile across the events. A time step is compared only where `observed` holds a finite value at that stamp;
    with no compared step the share is undefined (None).
    """
    if isinstance(lower_level, bool) or not isinstance(lower_level, float | int):
        raise SeriesError(f"lower_level {lower_level!r}: a probability in [0, 1]")
    if not 0.0 <= float(lower_level) <= 1.0:
        raise SeriesError(f"lower_level {lower_level!r}: a probability in [0, 1]")
    if not 0.0 <= float(upper_level) <= 1.0 or float(lower_level) > float(upper_level):
        raise SeriesError(f"outer band [{lower_level!r}, {upper_level!r}]: probabilities in [0, 1] with lower <= upper")
    if not isinstance(observed, pd.Series) or not isinstance(envelope, pd.DataFrame):
        raise SeriesError("outside_band_share takes an observed series and an aligned envelope frame")
    filled = envelope.fillna(0.0)
    compared = 0
    outside = 0
    for stamp in filled.index:
        if stamp not in observed.index:
            continue
        value = observed.loc[stamp]
        if pd.isna(value):
            continue
        row = filled.loc[stamp].to_numpy(dtype=float)
        if row.size == 0:
            continue
        low = float(np.quantile(row, float(lower_level)))
        high = float(np.quantile(row, float(upper_level)))
        compared += 1
        if float(value) < low or float(value) > high:
            outside += 1
    if compared == 0:
        return None
    return outside / compared


def outside_band_shares(
    inputs: ValidationInputs,
    observed_series: Mapping[tuple[str, str, str], pd.Series] | None = None,
) -> list[SeriesValue]:
    """Return each donor envelope's outside-band share; a missing observed series gives a `not computed` row."""
    events = series_events(inputs)
    forcing = inputs.synthetic_forcing
    available_by_class = _classes_available_series(inputs)
    values: list[SeriesValue] = []
    for event_class in _ordered_classes(inputs):
        class_events = _for_class(events, event_class)
        groups = _donor_groups(class_events)
        if not groups:
            series_list = available_by_class.get(event_class, ()) or (() if class_events else SERIES_NAMES)
            reason = NO_DONOR_REASON if class_events else NO_EVENTS_REASON
            for series in series_list:
                values.append(
                    SeriesValue(
                        event_class,
                        None,
                        "not computed",
                        None,
                        {"donor_events": 0, "time_steps": 0},
                        reason=reason,
                        series=series,
                        unit="share",
                    )
                )
            continue
        for donor, donor_events in groups.items():
            for series in available_by_class.get(event_class, ()):
                columns = [
                    aligned
                    for event in donor_events
                    if (aligned := align_event_series(forcing, event.slot_key, series)) is not None
                ]
                if not columns:
                    continue
                table = pd.concat(columns, axis=1, sort=True)
                counts = {"donor_events": len(columns), "time_steps": len(table.index)}
                observed = None if observed_series is None else observed_series.get((event_class, donor, series))
                if observed is None:
                    values.append(
                        SeriesValue(
                            event_class,
                            donor,
                            "not computed",
                            None,
                            counts,
                            reason=NO_OBSERVED_SERIES_REASON,
                            series=series,
                            unit="share",
                        )
                    )
                    continue
                share = outside_band_share(observed, table)
                if share is None:
                    values.append(
                        SeriesValue(
                            event_class,
                            donor,
                            "not computed",
                            None,
                            counts,
                            reason=NO_OBSERVED_SERIES_REASON,
                            series=series,
                            unit="share",
                        )
                    )
                else:
                    values.append(
                        SeriesValue(
                            event_class,
                            donor,
                            "computed",
                            share,
                            counts,
                            series=series,
                            unit="share",
                        )
                    )
    return values


def _not_published_quantiles(inputs: ValidationInputs, reason: str) -> list[SeriesValue]:
    events = series_events(inputs)
    values: list[SeriesValue] = []
    for event_class in _ordered_classes(inputs):
        class_events = _for_class(events, event_class)
        groups = _donor_groups(class_events)
        if not groups:
            counts = {"assigned_events": len(class_events)}
            for level in QUANTILE_LEVELS:
                values.append(
                    SeriesValue(
                        event_class,
                        None,
                        "not computed",
                        None,
                        counts,
                        reason=reason,
                        detail={"quantile": f"{level:.2f}"},
                    )
                )
            continue
        for donor, donor_events in groups.items():
            counts = {"assigned_events": len(donor_events)}
            for level in QUANTILE_LEVELS:
                values.append(
                    SeriesValue(
                        event_class,
                        donor,
                        "not computed",
                        None,
                        counts,
                        reason=reason,
                        detail={"quantile": f"{level:.2f}"},
                    )
                )
    return values


def _rain_rescaling_factor_quantiles(inputs: ValidationInputs) -> list[SeriesValue]:
    return _not_published_quantiles(inputs, DR6_REASON)


def _ntr_offset_quantiles(inputs: ValidationInputs) -> list[SeriesValue]:
    return _not_published_quantiles(inputs, DR6_REASON)


def _tide_time_shift_quantiles(inputs: ValidationInputs) -> list[SeriesValue]:
    events = series_events(inputs)
    values: list[SeriesValue] = []
    for event_class in _ordered_classes(inputs):
        class_events = _for_class(events, event_class)
        groups = _donor_groups(class_events)
        if not groups:
            counts = {"assigned_events": len(class_events), "offsets": 0}
            for level in QUANTILE_LEVELS:
                values.append(
                    SeriesValue(
                        event_class,
                        None,
                        "not computed",
                        None,
                        counts,
                        reason=NO_TIDE_OFFSET_REASON if not class_events else NO_DONOR_REASON,
                        detail={"quantile": f"{level:.2f}"},
                    )
                )
            continue
        for donor, donor_events in groups.items():
            offsets = [
                event.tide_offset
                for event in donor_events
                if event.tide_offset is not None and math.isfinite(event.tide_offset)
            ]
            counts = {"assigned_events": len(donor_events), "offsets": len(offsets)}
            for level in QUANTILE_LEVELS:
                if not offsets:
                    values.append(
                        SeriesValue(
                            event_class,
                            donor,
                            "not computed",
                            None,
                            counts,
                            reason=NO_TIDE_OFFSET_REASON,
                            detail={"quantile": f"{level:.2f}"},
                        )
                    )
                else:
                    values.append(
                        SeriesValue(
                            event_class,
                            donor,
                            "computed",
                            float(np.quantile(offsets, level)),
                            counts,
                            unit="h",
                            detail={"quantile": f"{level:.2f}"},
                        )
                    )
    return values


SERIES_STATISTICS: Mapping[str, SeriesStatistic] = MappingProxyType(
    {
        DONOR_REUSE_COUNT: SeriesStatistic(
            name=DONOR_REUSE_COUNT,
            unit="events",
            function=_donor_reuse_counts,
            assumptions=(
                "each assigned simulated event is rescaled from the donor identities its replay token records; an "
                "event that names a donor under both drivers is counted once for that donor"
            ),
        ),
        DISTINCT_DONOR_COUNT: SeriesStatistic(
            name=DISTINCT_DONOR_COUNT,
            unit="donors",
            function=_distinct_donor_counts,
            assumptions="each observed event of the class is an event with rain or surge against which the donors used are counted",
        ),
        LARGEST_DONOR_SHARE: SeriesStatistic(
            name=LARGEST_DONOR_SHARE,
            unit="share",
            function=_largest_donor_share,
            assumptions="the share is the largest per-donor event count over the class's assigned simulated events",
        ),
        ENVELOPE_QUANTILE: SeriesStatistic(
            name=ENVELOPE_QUANTILE,
            unit="series unit",
            function=_envelope_quantiles,
            assumptions=(
                "per event class, donor and series, the quantiles across the donor's aligned simulated events at each "
                "elapsed-time step, missing steps zero-filled as the legacy envelope chart does"
            ),
        ),
        OUTSIDE_BAND_SHARE: SeriesStatistic(
            name=OUTSIDE_BAND_SHARE,
            unit="share",
            function=lambda inputs: outside_band_shares(inputs),
            assumptions=(
                "the share of compared elapsed-time steps at which the donor's observed aligned series lies outside "
                "the envelope's outer quantile band"
            ),
        ),
        RAIN_RESCALING_FACTOR_QUANTILE: SeriesStatistic(
            name=RAIN_RESCALING_FACTOR_QUANTILE,
            unit="1",
            function=_rain_rescaling_factor_quantiles,
            assumptions="timeseries-synthesis does not publish the applied rain rescaling factor",
        ),
        NTR_OFFSET_QUANTILE: SeriesStatistic(
            name=NTR_OFFSET_QUANTILE,
            unit="m",
            function=_ntr_offset_quantiles,
            assumptions="timeseries-synthesis does not publish the applied NTR offset",
        ),
        TIDE_TIME_SHIFT_QUANTILE: SeriesStatistic(
            name=TIDE_TIME_SHIFT_QUANTILE,
            unit="h",
            function=_tide_time_shift_quantiles,
            assumptions="the tide time shift is the replay token's recorded tide offset in hours from the record origin",
        ),
    }
)


def _cell_id(statistic: str, value: SeriesValue) -> str:
    """Return the deterministic cell identifier of one statistic value, carrying every scope key the schema lacks."""
    parts = [SYNTHESIZED_SERIES, value.event_class, statistic]
    if value.donor is not None:
        parts.append(f"donor={value.donor}")
    if value.series is not None:
        parts.append(f"series={value.series}")
    for key in sorted(value.detail):
        parts.append(f"{key}={value.detail[key]}")
    return ":".join(parts)


def _row(statistic: SeriesStatistic, value: SeriesValue) -> dict[str, object]:
    row: dict[str, object] = {
        "row_kind": "statistic",
        "comparison_kind": SYNTHESIZED_SERIES,
        "event_class": value.event_class,
        "statistic": statistic.name,
        "cell_id": _cell_id(statistic.name, value),
        "method_identity": {"side": "current", "divergences": []},
        "reuse_qualification": DESCRIPTIVE,
        "status": value.status,
        "unit": value.unit if value.unit is not None else statistic.unit,
        "counts": {name: int(count) for name, count in value.counts.items()},
    }
    if value.status == "computed":
        row["value"] = float(value.value)  # type: ignore[arg-type]
    else:
        row["value"] = None
        row["reason"] = str(value.reason)
    return row


def no_bound_assess(row: Mapping[str, object], settings: Mapping[str, object]) -> dict[str, object]:
    """The `no_bound` series-acceptance route: add no field to a statistic row and never a run decision."""
    if not isinstance(row, Mapping):
        raise SeriesError(f"assess takes a statistic row mapping, not {type(row).__name__}")
    if not isinstance(settings, Mapping):
        raise SeriesError(f"no_bound settings {settings!r}: an empty table")
    return {}


def _bound_pair(name: object, raw: object) -> tuple[float, float]:
    """Return the `(lower, upper)` finite bounds one statistic's configured setting states."""
    if not isinstance(name, str) or name not in SERIES_STATISTICS:
        raise ValueError(
            f"statistic {name!r} is not a registered series statistic: the registered names are "
            f"{', '.join(repr(entry) for entry in SERIES_STATISTICS)}"
        )
    if isinstance(raw, Mapping):
        foreign = sorted(str(key) for key in raw if key not in BOUND_KEYS)
        if foreign:
            raise ValueError(
                f"bound for {name!r} carries the unknown key(s) {', '.join(foreign)}: it states lower and upper"
            )
        if "lower" not in raw or "upper" not in raw:
            raise ValueError(f"bound for {name!r} states {raw!r}: both 'lower' and 'upper' are required")
        lower_raw, upper_raw = raw["lower"], raw["upper"]
    elif isinstance(raw, Sequence) and not isinstance(raw, str | bytes) and len(raw) == 2:
        lower_raw, upper_raw = raw[0], raw[1]
    else:
        raise ValueError(f"bound for {name!r} is {raw!r}: a table of lower and upper or a pair [lower, upper]")
    bounds: list[float] = []
    for label, item in (("lower", lower_raw), ("upper", upper_raw)):
        if isinstance(item, bool) or not isinstance(item, int | float):
            raise ValueError(f"bound {label} for {name!r} is {item!r}: a finite number")
        number = float(item)
        if not math.isfinite(number):
            raise ValueError(f"bound {label} for {name!r} is {item!r}: a finite number")
        bounds.append(number)
    if bounds[0] > bounds[1]:
        raise ValueError(f"bound for {name!r} is [{bounds[0]!r}, {bounds[1]!r}]: lower does not exceed upper")
    return bounds[0], bounds[1]


def validate_configured_bounds(settings: Mapping[str, object]) -> Mapping[str, object]:
    """Validate and return the `configured_bounds` route settings: a non-empty table of registered names to bounds."""
    if not isinstance(settings, Mapping):
        raise ValueError(f"configured_bounds requires a table of statistic bounds, not {settings!r}")
    if not settings:
        raise ValueError(
            "configured_bounds requires at least one statistic bound: a table mapping a registered series "
            "statistic name (or its entry) to lower and upper"
        )
    validated: dict[str, Mapping[str, float]] = {}
    for name, raw in settings.items():
        lower, upper = _bound_pair(name, raw)
        validated[str(name)] = MappingProxyType({"lower": lower, "upper": upper})
    return MappingProxyType(validated)


def configured_bounds_assess(row: Mapping[str, object], settings: Mapping[str, object]) -> dict[str, object]:
    """The `configured_bounds` range: add `bound` and `outside_bound` to each computed row of a bounded statistic."""
    if not isinstance(row, Mapping):
        raise SeriesError(f"assess takes a statistic row mapping, not {type(row).__name__}")
    if not isinstance(settings, Mapping):
        raise SeriesError(f"configured_bounds settings {settings!r}: a table of statistic bounds")
    name = row.get("statistic")
    if not isinstance(name, str):
        raise SeriesError(f"statistic row carries statistic {name!r}: non-empty text")
    raw = settings.get(name)
    if raw is None:
        return {}
    if row.get("status") != "computed":
        return {}
    value = row.get("value")
    if isinstance(value, bool) or not isinstance(value, int | float) or not math.isfinite(float(value)):
        raise SeriesError(f"computed statistic row {row.get('cell_id', name)!r} carries no finite value")
    lower, upper = _bound_pair(name, raw)
    number = float(value)
    return {"bound": [lower, upper], "outside_bound": bool(number < lower or number > upper)}


def rows_for_series(inputs: ValidationInputs, routes: object = None) -> list[dict[str, object]]:
    """Build the descriptive series `statistic` rows in registry order, applying the selected acceptance route."""
    if not isinstance(inputs, ValidationInputs):
        raise SeriesError(f"inputs {inputs!r} is {type(inputs).__name__}: it is a ValidationInputs")
    if routes is None:
        selection = None
    else:
        selection = getattr(routes, "series_acceptance", None)
        if selection is None:
            raise SeriesError(f"routes {routes!r} carries no series_acceptance selection")
    if selection is None:
        assess: Callable[[Mapping[str, object], Mapping[str, object]], Mapping[str, object]] = no_bound_assess
        settings: Mapping[str, object] = MappingProxyType({})
    else:
        assessment = getattr(selection, "interface", None)
        if not callable(assessment):
            raise SeriesError(
                f"series-acceptance route {getattr(selection, 'name', selection)!r} carries a non-callable interface"
            )
        assess = assessment
        settings = getattr(selection, "settings", {})
        if not isinstance(settings, Mapping):
            raise SeriesError(f"series-acceptance settings {settings!r}: a mapping")
    rows: list[dict[str, object]] = []
    for statistic in SERIES_STATISTICS.values():
        for value in statistic.function(inputs):
            if not isinstance(value, SeriesValue):
                raise SeriesError(f"series statistic {statistic.name!r} produced {value!r}: a SeriesValue")
            row = _row(statistic, value)
            extra = assess(row, settings)
            if extra is None:
                extra = {}
            if not isinstance(extra, Mapping):
                raise SeriesError(
                    f"series-acceptance route returned {extra!r} for {row['cell_id']!r}: a mapping of added fields"
                )
            for field_name in extra:
                if field_name in row:
                    raise SeriesError(
                        f"series-acceptance route returned field {field_name!r}, already on row {row['cell_id']!r}"
                    )
            row.update(extra)
            rows.append(row)
    return rows


__all__ = [
    "BOUND_KEYS",
    "DESCRIPTIVE",
    "DISTINCT_DONOR_COUNT",
    "DONOR_REUSE_COUNT",
    "DR6_REASON",
    "ENVELOPE_QUANTILE",
    "LARGEST_DONOR_SHARE",
    "NO_DONOR_REASON",
    "NO_EVENTS_REASON",
    "NO_OBSERVED_SERIES_REASON",
    "NO_TIDE_OFFSET_REASON",
    "NTR_OFFSET_QUANTILE",
    "OUTER_BAND",
    "OUTSIDE_BAND_SHARE",
    "QUANTILE_LEVELS",
    "RAIN_RESCALING_FACTOR_QUANTILE",
    "SERIES_NAMES",
    "SERIES_STATISTICS",
    "SERIES_UNITS",
    "SERIES_VARIABLES",
    "TIDE_TIME_SHIFT_QUANTILE",
    "SeriesError",
    "SeriesEvent",
    "SeriesStatistic",
    "SeriesValue",
    "align_event_series",
    "align_series",
    "configured_bounds_assess",
    "no_bound_assess",
    "outside_band_share",
    "outside_band_shares",
    "rows_for_series",
    "series_events",
    "validate_configured_bounds",
]
