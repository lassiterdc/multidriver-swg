"""The current-side univariate labels: one return period per event, statistic and duration from the selected fit.

`univariate_labels` reads the fit artifact's fits and the run's selection, calls the fit library's selection-totality
check before any row is computed, and labels two event classes: `current_observed` rows for the observed event set's
events and `current_generated` rows for the generated events `generated.assigned_events` reads. A generated event's
value is its realised statistic, recomputed from its series by `combined_event_identification.statistics.event_statistics`
(a single-sample event or a window longer than the event gets no row and a reason in `unlabelled`, with the event,
statistic, duration and reason in key order). An observed event's value is the statistic the observed event set
states for it.

A row's `return_period` is the selected point fit's annual return period at the event's value; a value at or above the
fit's upper endpoint states an infinite period, never NaN. The interval is the `INTERVAL_LEVEL` bounds of the valid
replicates' annual periods, evaluated through `intervals.interval_bound`, and is missing when the share of replicates
stating a value is below the fit's minimum valid share. The row's count columns are the label contract's row-class
columns: a current generated row carries the record-year count, the synthetic-year count and, for a peaks-over-threshold
fit, the exceedance rate; a current observed row omits the synthetic-year count.

`label_frame` builds the long label table with its contract's columns, and `row_active` is the activation predicate of
the labelling row: the run has the `[event_frequency_assessment]` table and its fit artifact holds at least one fit.
"""

from __future__ import annotations

import hashlib
import json
import math
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import pandas as pd

from multidriver_swg.boundary_condition_output.label_tables import (
    check_table_keys,
    load_label_contracts,
)
from multidriver_swg.combined_event_identification.configuration import RAIN, SURGE
from multidriver_swg.combined_event_identification.statistics import (
    NAMES,
    PEAK,
    DurationStepError,
    StatisticKey,
    event_statistics,
    require_whole_steps,
)
from multidriver_swg.event_frequency_assessment.fit import (
    INTERVAL_LEVEL,
    FitError,
    PeaksOverThresholdFit,
    check_selection_totality,
)
from multidriver_swg.event_frequency_assessment.generated import GeneratedEvent
from multidriver_swg.event_frequency_assessment.intervals import interval_bound
from multidriver_swg.pairs import pair_side

__all__ = [
    "CURRENT_GENERATED",
    "CURRENT_OBSERVED",
    "PAIR_ASSIGNMENT",
    "REASON_MISSING_STATISTIC",
    "REASON_NO_SERIES",
    "REASON_SINGLE_SAMPLE",
    "REASON_WINDOW_EXCEEDS",
    "LabelError",
    "LabelTable",
    "SelectedFit",
    "build_label_frame",
    "empty_label_frame",
    "inactive_reason",
    "label_interval",
    "row_active",
    "selected_fits",
    "selection_document_id",
    "univariate_labels",
]

CURRENT_OBSERVED = "current_observed"
CURRENT_GENERATED = "current_generated"
PAIR_ASSIGNMENT = "event-frequency-assessment.univariate-assignment"

REASON_SINGLE_SAMPLE = "single sample"
REASON_WINDOW_EXCEEDS = "window exceeds event"
REASON_NO_SERIES = "no series"
REASON_MISSING_STATISTIC = "missing statistic"

_SELECTION_METHODS = {
    "annual-maxima": "annual_maxima",
    "peaks-over-threshold": "peaks_over_threshold",
}
_RAIN_SERIES = ("rain", "rainfall")
_SURGE_SERIES = ("surge", "storm_tide", "boundary")
_TEXT_COLUMNS = {"event", "statistic", "duration", "method", "fit_id", "selection_id"}


class LabelError(ValueError):
    """A labelling input the current-side function refuses, with the event, statistic or field in its message."""


@dataclass(frozen=True)
class SelectedFit:
    """One fitted statistic the run labels: its selection segments, variable, key and selected fit record.

    `statistic` is the variable-qualified segment of the selection's frequency table (`rain_trailing_mean`), `duration`
    its duration segment (`24h`), `variable` the modelled variable (`rain` or `surge`), `name` the statistic name
    before the duration, `key` its `StatisticKey`, and `record` the method's fit record.
    """

    statistic: str
    duration: str
    variable: str
    name: str
    key: StatisticKey
    record: Any


@dataclass(frozen=True)
class LabelTable:
    """The univariate label table: its long-form frame and the unlabelled keys in key order."""

    rows: pd.DataFrame
    unlabelled: tuple[tuple[str, str, str, str], ...]

    def unlabelled_json(self) -> str:
        """The `unlabelled` root attribute's text: JSON of `[event, statistic, duration, reason]` in key order."""
        return json.dumps([list(entry) for entry in self.unlabelled], allow_nan=False)


def selection_document_id(selection_path: Path | str) -> str:
    """The sha256 of the selection document's bytes, in hex."""
    try:
        return hashlib.sha256(Path(selection_path).read_bytes()).hexdigest()
    except OSError as error:
        raise LabelError(f"the selection document {str(selection_path)!r} cannot be read: {error}") from error


def _fit_mapping(fits: Any) -> Mapping[StatisticKey, Mapping[str, Any]]:
    """The artifact's statistic-to-method-to-fit mapping, from an `ExceedanceFits` or a mapping."""
    mapping = getattr(fits, "fits", fits)
    if not isinstance(mapping, Mapping):
        raise LabelError(f"fits {fits!r} is a {type(fits).__name__}: a fit artifact maps a statistic to its fits")
    return mapping


def row_active(table: Any, fits: Any) -> bool:
    """Whether the labelling row is active: the run has the system's table and its fit artifact holds a fit."""
    return table is not None and bool(_fit_mapping(fits))


def inactive_reason(table: Any, fits: Any) -> str | None:
    """The reason the labelling row is inactive, or `None` when it is active."""
    if table is None:
        return "no event_frequency_assessment table"
    if not _fit_mapping(fits):
        return "no fit"
    return None


def _selection_object(selection: Any) -> Any:
    """A selection artifact, loading a selection document path through the selection reader."""
    if isinstance(selection, str | Path):
        from multidriver_swg.run_configuration.selection_artifact import load_selection

        return load_selection(selection)
    return selection


def _frequency(selection: Any) -> Mapping[tuple[str, str], Any]:
    """The selection's frequency table, refusing a selection that states none."""
    selected = _selection_object(selection)
    if selected is None:
        raise LabelError("no selection document: an active labelling row reads the selection's frequency table")
    frequency = getattr(selected, "frequency", selected)
    if not isinstance(frequency, Mapping):
        raise LabelError(
            f"selection {selected!r} is a {type(selected).__name__}: it states a frequency mapping of statistic and "
            "duration to the chosen method"
        )
    return frequency


def _segment_key(statistic_segment: str, duration_segment: str) -> tuple[str, str, StatisticKey | None]:
    """The variable, statistic name and `StatisticKey` a frequency table entry states; non-modeled entries are skipped."""
    variable = None
    for candidate in (RAIN, SURGE):
        if statistic_segment.startswith(f"{candidate}_"):
            variable = candidate
            break
    if variable is None:
        return "", "", None
    name = statistic_segment[len(variable) + 1 :]
    if name not in NAMES:
        raise LabelError(
            f"frequency statistic {statistic_segment!r} names {name!r} for the {variable} fit: a statistic is one of "
            f"{', '.join(repr(candidate) for candidate in NAMES)}"
        )
    if name == PEAK:
        if duration_segment != "step":
            raise LabelError(
                f"frequency entry {statistic_segment}.{duration_segment} states a duration for {PEAK!r}: it is measured "
                "over one step, so its duration segment is 'step'"
            )
        key = StatisticKey(PEAK)
    else:
        key = StatisticKey(name, duration_segment)
    return variable, name, key


def _method_name(value: object, where: str) -> str | None:
    if value is None:
        return None
    if not isinstance(value, str):
        raise LabelError(f"{where} names method {value!r}: it is text or absent")
    mapped = _SELECTION_METHODS.get(value, value)
    if mapped not in ("annual_maxima", "peaks_over_threshold"):
        raise LabelError(
            f"{where} names method {value!r}: it is one of {', '.join(repr(name) for name in _SELECTION_METHODS)}"
        )
    return mapped


def selected_fits(fits: Any, selection: Any) -> tuple[SelectedFit, ...]:
    """The selected fit of every statistic the run labels, in selection segment order.

    Calls `check_selection_totality` on the artifact's method set and the selection's frequency methods, mapping the
    selection's `annual-maxima` and `peaks-over-threshold` spellings to the fit library's method names, before any row
    is computed. A statistic fitted by one method is read through that method; one fitted by both is read through the
    method the selection names.
    """
    mapping = _fit_mapping(fits)
    frequency = _frequency(selection)
    method_set = {key: tuple(by_method) for key, by_method in mapping.items()}
    parsed: dict[StatisticKey, tuple[str, str, str]] = {}
    selected_methods: dict[StatisticKey, str] = {}
    for (statistic_segment, duration_segment), entry in frequency.items():
        if not isinstance(statistic_segment, str) or not isinstance(duration_segment, str):
            raise LabelError(
                f"frequency entry ({statistic_segment!r}, {duration_segment!r}) is not keyed by statistic and duration "
                "text"
            )
        variable, name, key = _segment_key(statistic_segment, duration_segment)
        if variable == "":
            continue
        if key in parsed:
            other = parsed[key]
            raise LabelError(
                f"the selection maps both {other[2]!r}.{other[1]!r} and {statistic_segment!r}.{duration_segment!r} to "
                f"statistic {key}: the fit artifact keys a fit by its statistic alone"
            )
        parsed[key] = (variable, duration_segment, statistic_segment)
        method = _method_name(
            getattr(entry, "method", entry if isinstance(entry, str) else None),
            f"frequency.{statistic_segment}.{duration_segment}",
        )
        if method is not None:
            selected_methods[key] = method
    check_selection_totality(method_set, selected_methods)
    for key in parsed:
        if key not in mapping:
            raise LabelError(
                f"the selection names statistic {key} through {parsed[key][2]!r}.{parsed[key][1]!r}, which the fit "
                f"artifact does not fit: it holds {', '.join(str(held) for held in mapping) or 'no fit'}"
            )
    selected: list[SelectedFit] = []
    for key, by_method in mapping.items():
        if key not in parsed:
            raise LabelError(
                f"the fit artifact holds statistic {key}, which the selection's frequency table names no segment for"
            )
        variable, duration_segment, statistic_segment = parsed[key]
        if len(by_method) == 1:
            method = next(iter(by_method))
        else:
            method = selected_methods.get(key)
            if method is None:
                raise LabelError(
                    f"statistic {key} is fitted by {', '.join(sorted(by_method))} and the selection names no method"
                )
        selected.append(
            SelectedFit(
                statistic=statistic_segment,
                duration=duration_segment,
                variable=variable,
                name=key.name,
                key=key,
                record=by_method[method],
            )
        )
    selected.sort(key=lambda item: (item.statistic, item.duration))
    return tuple(selected)


def _annual_period_interval(record: Any, value: float) -> tuple[float | None, float | None]:
    """The `INTERVAL_LEVEL` bounds of the replicates' annual periods at `value`, or `(None, None)` below share.

    A replicate holding no fit counts invalid, one whose own forward transform raises `FitError` counts unsupported,
    and an infinite period is a supported value the bound rule keeps infinite. The bounds are refused when the valid
    share is below the fit's minimum valid share.
    """
    replicates = tuple(record.replicates)
    if not replicates:
        return None, None
    values: list[float] = []
    for replicate in replicates:
        if replicate.fit is None:
            continue
        try:
            values.append(replicate.fit.annual_period(value))
        except FitError:
            continue
    share = len(values) / len(replicates)
    if not values or share < record.min_valid_share:
        return None, None
    tail = (1.0 - INTERVAL_LEVEL) / 2.0
    lower = interval_bound(values, tail)
    upper = interval_bound(values, 1.0 - tail)
    return lower, upper


def label_interval(record: Any, value: float) -> tuple[float | None, float | None]:
    """The label row's interval bounds at `value`, through the one bound rule `intervals.interval_bound`."""
    return _annual_period_interval(record, value)


def _record_years(record: Any) -> int:
    return int(record.fit.years)


def _exceedance_rate(record: Any) -> float | None:
    if isinstance(record.fit, PeaksOverThresholdFit):
        return float(record.fit.rate)
    return None


def _row(
    *,
    event: str,
    fit: SelectedFit,
    value: float,
    row_class: str,
    selection_id: str,
    n_synthetic_years: int | None,
) -> dict[str, Any]:
    record = fit.record
    period = record.fit.annual_period(float(value))
    lower, upper = label_interval(record, float(value))
    return {
        "event": event,
        "statistic": fit.statistic,
        "duration": fit.duration,
        "method": record.method,
        "fit_id": record.identifier,
        "return_period": period,
        "interval_lower": lower,
        "interval_upper": upper,
        "selection_id": selection_id,
        "n_record_years": _record_years(record),
        "exceedance_rate": _exceedance_rate(record),
        "n_synthetic_years": n_synthetic_years if row_class == CURRENT_GENERATED else None,
    }


def _series_for(series: Mapping[str, pd.Series], variable: str) -> pd.Series | None:
    names = _RAIN_SERIES if variable == RAIN else _SURGE_SERIES
    for name in names:
        if name in series:
            return series[name]
    return None


def _observed_keys(fit: SelectedFit) -> tuple[str, ...]:
    name = fit.name
    keys: list[str] = [str(fit.key)]
    if fit.key.duration is not None:
        keys.append(f"{fit.variable}_{fit.key.name}@{fit.key.duration}")
        keys.append(f"{fit.variable}_{fit.key.name}@{fit.duration}")
    keys.append(f"{fit.variable}_{name}")
    keys.append(fit.statistic)
    if fit.key.duration is not None:
        keys.append(f"{fit.statistic}@{fit.duration}")
    seen: list[str] = []
    for key in keys:
        if key not in seen:
            seen.append(key)
    return tuple(seen)


def _observed_value(values: Mapping[Any, Any], fit: SelectedFit) -> float | None:
    if not isinstance(values, Mapping):
        raise LabelError(f"observed event statistics {values!r} is not a mapping")
    if fit.key in values:
        return _number_or_none(values[fit.key], fit)
    for name in _observed_keys(fit):
        if name in values:
            return _number_or_none(values[name], fit)
    return None


def _number_or_none(value: object, fit: SelectedFit) -> float | None:
    if value is None:
        return None
    if isinstance(value, bool) or not isinstance(value, int | float):
        raise LabelError(f"observed statistic {fit.statistic}.{fit.duration} is {value!r}, not a number or null")
    number = float(value)
    if math.isnan(number):
        return None
    return number


def _observed_identifier(event: object, position: int) -> str:
    identifier = getattr(event, "event", None)
    if identifier is None:
        identifier = getattr(event, "identifier", None)
    if not isinstance(identifier, str) or not identifier:
        raise LabelError(
            f"observed event {position} is {event!r}: it carries an 'event' or 'identifier' non-empty text"
        )
    return identifier


def _preflight_durations(generated: Sequence[GeneratedEvent], selected: Sequence[SelectedFit]) -> None:
    """Refuse a fitted duration that is not a whole number of a generated event's step, before any row is computed."""
    for event in generated:
        step = event.step
        if step is None:
            continue
        for fit in selected:
            duration = fit.key.duration
            if duration is None:
                continue
            try:
                require_whole_steps([duration], step)
            except DurationStepError as error:
                raise LabelError(
                    f"generated event {event.identity!r}: fitted duration {fit.duration} is not a whole number of the "
                    f"event's step {step}: {error}"
                ) from error


@pair_side(pair="event-frequency-assessment.univariate-assignment", side="current")
def univariate_labels(
    fits: Any,
    selection: Any,
    selection_id: str | None = None,
    observed: Iterable[object] = (),
    generated: Iterable[GeneratedEvent] = (),
    n_synthetic_years: int | None = None,
    *,
    rain_durations: Sequence[pd.Timedelta | str] = (),
    alpha: float | None = None,
    beta: float | None = None,
    assign_dup_vals_max_return: bool | None = None,
) -> LabelTable:
    """The current-side univariate label table and its unlabelled entries.

    `fits` is the fit artifact or its fits mapping, `selection` the selection document, its path or its frequency
    table, `selection_id` the sha256 of the selection document's bytes (computed from the path when omitted and
    `selection` is a path), `observed` the observed events (each carrying an identifier and a statistics mapping),
    `generated` the generated events, and `n_synthetic_years` the occurrence record's year count a generated row
    publishes. The keyword-only pre-refactor arguments (`rain_durations`, `alpha`, `beta`,
    `assign_dup_vals_max_return`) keep both sides of the pair on one signature and are not read by this side.
    """
    del rain_durations, alpha, beta, assign_dup_vals_max_return
    if isinstance(selection, str | Path):
        if selection_id is None:
            selection_id = selection_document_id(selection)
        selection = _selection_object(selection)
    if not isinstance(selection_id, str) or not selection_id:
        raise LabelError(f"selection_id {selection_id!r} is not the selection document's sha256 text")
    if n_synthetic_years is not None and (
        isinstance(n_synthetic_years, bool) or not isinstance(n_synthetic_years, int) or n_synthetic_years < 0
    ):
        raise LabelError(f"n_synthetic_years {n_synthetic_years!r} is not a whole number of synthetic years")
    selected = selected_fits(fits, selection)
    generated = tuple(generated)
    observed = tuple(observed)
    _preflight_durations(generated, selected)
    rows: list[dict[str, Any]] = []
    unlabelled: list[tuple[str, str, str, str]] = []

    for event in generated:
        if n_synthetic_years is None:
            raise LabelError(
                f"generated event {event.identity!r} has no synthetic-year count: a current generated row carries "
                "n_synthetic_years, read from the occurrence record"
            )
        if event.step is None:
            for fit in selected:
                unlabelled.append((event.identity, fit.statistic, fit.duration, REASON_SINGLE_SAMPLE))
            continue
        by_variable: dict[str, list[SelectedFit]] = {}
        for fit in selected:
            by_variable.setdefault(fit.variable, []).append(fit)
        statistics_by_variable: dict[str, Any] = {}
        series_by_variable: dict[str, pd.Series] = {}
        for variable, group in by_variable.items():
            series = _series_for(event.series, variable)
            if series is None:
                continue
            durations = tuple(dict.fromkeys(fit.key.duration for fit in group if fit.key.duration is not None))
            statistics_by_variable[variable] = event_statistics(
                series,
                [event.span],
                durations,
                variable=variable,
                aggregation="mean",
            )
            series_by_variable[variable] = series
        for fit in selected:
            if fit.variable not in series_by_variable:
                unlabelled.append((event.identity, fit.statistic, fit.duration, REASON_NO_SERIES))
                continue
            series = series_by_variable[fit.variable]
            if fit.key.duration is None:
                width = 1
            else:
                width = fit.key.duration // event.step
                if width * event.step != fit.key.duration:
                    raise LabelError(
                        f"generated event {event.identity!r}: fitted duration {fit.duration} is not a whole number of "
                        f"the event's step {event.step}"
                    )
            if width > len(series):
                unlabelled.append((event.identity, fit.statistic, fit.duration, REASON_WINDOW_EXCEEDS))
                continue
            statistics = statistics_by_variable[fit.variable]
            value = statistics.value(event.span.start, fit.key)
            if value is None:
                unlabelled.append((event.identity, fit.statistic, fit.duration, REASON_WINDOW_EXCEEDS))
                continue
            rows.append(
                _row(
                    event=event.identity,
                    fit=fit,
                    value=value,
                    row_class=CURRENT_GENERATED,
                    selection_id=selection_id,
                    n_synthetic_years=n_synthetic_years,
                )
            )

    for position, event in enumerate(observed):
        identifier = _observed_identifier(event, position)
        values = getattr(event, "values", None)
        if values is None:
            raise LabelError(f"observed event {identifier!r} carries no 'values' mapping")
        for fit in selected:
            value = _observed_value(values, fit)
            if value is None:
                unlabelled.append((identifier, fit.statistic, fit.duration, REASON_MISSING_STATISTIC))
                continue
            rows.append(
                _row(
                    event=identifier,
                    fit=fit,
                    value=value,
                    row_class=CURRENT_OBSERVED,
                    selection_id=selection_id,
                    n_synthetic_years=None,
                )
            )

    rows.sort(key=lambda row: (row["event"], row["statistic"], row["duration"]))
    unlabelled.sort(key=lambda entry: (entry[0], entry[1], entry[2], entry[3]))
    frame = build_label_frame(rows)
    return LabelTable(rows=frame, unlabelled=tuple(unlabelled))


def build_label_frame(rows: Iterable[Mapping[str, Any]], name: str = "labels_univariate") -> pd.DataFrame:
    """The long label table `name` with its contract's columns, absent cells missing, and its key checked."""
    contracts = load_label_contracts()
    if name not in contracts:
        raise LabelError(f"{name!r} is not a label table; the label tables are {sorted(contracts)}")
    contract = contracts[name]
    columns = [*contract.key, *contract.columns]
    materialized = list(rows)
    data: dict[str, list[Any]] = {column: [] for column in columns}
    for row in materialized:
        for column in columns:
            data[column].append(row.get(column))
    frame = pd.DataFrame(data)
    for column in columns:
        if column in _TEXT_COLUMNS:
            frame[column] = frame[column].astype(object)
        else:
            frame[column] = pd.to_numeric(frame[column], errors="coerce").astype("float64")
    frame = frame.loc[:, columns]
    if materialized:
        check_table_keys(contract, frame)
    return frame


def empty_label_frame(name: str = "labels_univariate") -> pd.DataFrame:
    """A zero-row label table with the contract's columns, for the labelling row's inactive form."""
    return build_label_frame((), name)
