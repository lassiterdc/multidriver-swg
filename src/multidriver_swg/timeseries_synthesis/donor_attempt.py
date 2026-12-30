"""Compose one stochastic donor unit into a synthesis attempt."""

from __future__ import annotations

import math
from collections.abc import Mapping
from dataclasses import dataclass, replace
from typing import TYPE_CHECKING

import numpy
import pandas

from multidriver_swg.timeseries_synthesis import donors, forms, ntr, rain, tide, timing
from multidriver_swg.timeseries_synthesis.acceptance import AcceptancePolicy
from multidriver_swg.timeseries_synthesis.attempt import AttemptResult, CompositionOutcomes, DesignStormComposition
from multidriver_swg.timeseries_synthesis.decisions import RouteSelection
from multidriver_swg.timeseries_synthesis.gate import (
    NTR,
    RAIN,
    SERIES_INTEGRITY_FAILED,
    GateInput,
    NtrPeakWaiver,
    check,
)
from multidriver_swg.timeseries_synthesis.rain import RAIN_COLUMN, RainRoles, RescalingNotConverged
from multidriver_swg.timeseries_synthesis.scenario import (
    MeanSeaLevelTerm,
    ScenarioEvent,
    SeaLevelScenario,
    msl_term,
    replay_term,
)
from multidriver_swg.timeseries_synthesis.window import window as apply_window

if TYPE_CHECKING:
    from multidriver_swg.timeseries_synthesis.orchestrator import Skipped

__all__ = [
    "DonorSelections",
    "ObservedDonors",
    "donor_attempt",
    "driver_rescale",
]

_LEGACY = forms.LEGACY_COMPONENTS
_SAMPLED = forms.SAMPLED_COMPONENTS
_LEGACY_ARM = "legacy"
_STOCHASTIC_ARM = "stochastic"
_HOUR = pandas.Timedelta(hours=1)
_EVIDENCE_RTOL = 1e-9
_EVIDENCE_ATOL = 1e-12


@dataclass(frozen=True)
class ObservedDonors:
    """The observed series and donor spans a donor unit reads."""

    rain: pandas.Series
    residual: pandas.Series
    tide: pandas.Series
    spans: Mapping[str, tuple[pandas.Timestamp, pandas.Timestamp]]
    rain_unit: str = "mm/h"
    water_level_unit: str = "ft"


@dataclass(frozen=True)
class DonorSelections:
    """The selections and run settings a donor attempt composes with."""

    rainfall: RouteSelection
    rain_roles: RainRoles
    ntr: RouteSelection
    lag_sequence: timing.LagSequence
    tide_route: tide.TideRoute
    window: RouteSelection
    policy: AcceptancePolicy
    scenario: SeaLevelScenario | None = None
    reference_time: float | None = None


def _record_step(series: pandas.Series) -> pandas.Timedelta:
    if not isinstance(series.index, pandas.DatetimeIndex) or len(series.index) < 2:
        raise ValueError("an observed donor series is datetime indexed with at least two steps")
    steps = pandas.Series(series.index).diff().dropna()
    step = steps.mode().iloc[0]
    if step <= pandas.Timedelta(0) or not (steps == step).all():
        raise ValueError("an observed donor series is on one uniform increasing step")
    return pandas.Timedelta(step)


def _slice(series: pandas.Series, span: tuple[pandas.Timestamp, pandas.Timestamp]) -> pandas.Series | None:
    start, end = span
    step = _record_step(series)
    expected = int((end - start) // step) + 1
    if expected < 1:
        return None
    chosen = series.loc[start:end]
    expected_index = pandas.date_range(start, periods=expected, freq=step)
    if len(chosen) != expected or not chosen.index.equals(expected_index):
        return None
    if bool(chosen.isna().any()):
        return None
    return chosen


def _max_observed_duration(observed: ObservedDonors) -> pandas.Timedelta:
    lengths = [end - start for start, end in observed.spans.values() if end >= start]
    if not lengths:
        return pandas.Timedelta(hours=1)
    longest = max(lengths)
    return longest if longest > pandas.Timedelta(0) else pandas.Timedelta(hours=1)


def _rain_targets(input: GateInput) -> dict[str, float]:  # noqa: A002
    return {stat.name: float(stat.target) for stat in input.statistics if stat.driver == RAIN}


def _rain_frame(series: pandas.Series) -> pandas.DataFrame:
    return pandas.DataFrame(
        {RAIN_COLUMN: series.to_numpy(dtype=float), "cell_0": series.to_numpy(dtype=float)}, index=series.index
    )


def _peak_definition(sequence: timing.LagSequence) -> tuple[str, float | None]:
    label = sequence.peak_definition
    if label == timing.INSTANTANEOUS_PEAK:
        return timing.INSTANTANEOUS_PEAK, None
    prefix = f"{timing.MOVING_WINDOW_PEAK}_"
    if label.startswith(prefix) and label.endswith("h"):
        return timing.MOVING_WINDOW_PEAK, float(label[len(prefix) : -1])
    return timing.INSTANTANEOUS_PEAK, None


def _donor_event(event_id: str | int, observed: ObservedDonors, label: str) -> timing.DonorEvent | None:
    span = observed.spans.get(str(event_id))
    if span is None:
        return None
    route, hours = _peak_definition(timing.LagSequence((timing.DONOR_EVENT_PEAK_LAG,), label, timing.NO_TRUNCATION))
    rain_slice = _slice(observed.rain, span)
    residual_slice = _slice(observed.residual, span)
    rain_peak = ntr_peak = None
    if rain_slice is not None:
        step_h = _record_step(rain_slice) / _HOUR
        times = numpy.arange(len(rain_slice), dtype=float) * step_h
        rain_peak = timing.peak_time(times, rain_slice.to_numpy(dtype=float), route, hours)
    if residual_slice is not None:
        step_h = _record_step(residual_slice) / _HOUR
        times = numpy.arange(len(residual_slice), dtype=float) * step_h
        ntr_peak = timing.peak_time(times, residual_slice.to_numpy(dtype=float), route, hours)
    return timing.DonorEvent(str(event_id), {label: timing.EventPeaks(rain_peak, ntr_peak)})


def driver_rescale(
    driver: str,
    donor: str | int,
    input: GateInput,  # noqa: A002
    selections: DonorSelections,
    observed: ObservedDonors,
) -> donors.Attempt:
    """Judge one driver's donor alone: steps 1 to 3 of table T-donor."""
    span = observed.spans.get(str(donor))
    if span is None:
        return donors.Attempt.INAPPLICABLE
    if driver == rain.DECISION or driver == "rain":
        series = _slice(observed.rain, span)
        if series is None:
            return donors.Attempt.INAPPLICABLE
        try:
            scaled = rain.rescale_unit(
                selections.rainfall,
                targets=_rain_targets(input),
                observed=_rain_frame(series),
                max_observed_duration=_max_observed_duration(observed),
                roles=selections.rain_roles,
            )
        except ntr.NtrError:
            return donors.Attempt.FAILED
        return donors.Attempt.FAILED if isinstance(scaled, RescalingNotConverged) else donors.Attempt.PASSED
    series = _slice(observed.residual, span)
    if series is None:
        return donors.Attempt.INAPPLICABLE
    target = input.ntr_peak_target
    if target is None:
        raise ValueError(f"input {input.identity!r} carries no NTR peak target")
    result = ntr.rescale(selections.ntr.entry.name, series, float(target), selections.ntr.parameters)
    if isinstance(result, ntr.NtrDonorInapplicable):
        return donors.Attempt.INAPPLICABLE
    return donors.Attempt.PASSED


def _form_for(route_name: str) -> tuple[str, str]:
    if route_name == tide.LEGACY_RECENT_YEARS:
        return _LEGACY, _LEGACY_ARM
    return _SAMPLED, _STOCHASTIC_ARM


def _composition(
    unit: donors.DonorUnit,
    form: str,
    arm: str,
    **fields,
) -> DesignStormComposition:
    return DesignStormComposition(
        design_event_id=f"{unit.rain}+{unit.ntr}",
        form=form,
        arm=arm,
        month=None,
        forcing=fields.get("forcing"),
        not_applicable=tuple(forms.form(form).not_applicable[arm]),
        patterns=(),
        catalog_sha256="",
        rain_role=None,
        rain_target=None,
        surge_source_route=None,
        surge_shape_digest=None,
        tide_resolution=fields.get("tide_resolution"),
        lag=fields.get("lag"),
        lag_token=fields.get("lag_token"),
        scenario_term=fields.get("scenario_term"),
        static_datum=None,
        failure=fields.get("failure"),
        window_extent=fields.get("window_extent"),
    )


def _evidence(
    input: GateInput, row: forms.FormRow, arm: str, before: pandas.DataFrame, after: pandas.DataFrame
) -> dict[str, bool]:
    evidence: dict[str, bool] = {}
    for statistic in input.statistics:
        a = float(statistic.recompute(before))
        b = float(statistic.recompute(after))
        evidence[statistic.name] = not (
            math.isfinite(a) and math.isfinite(b) and math.isclose(a, b, rel_tol=_EVIDENCE_RTOL, abs_tol=_EVIDENCE_ATOL)
        )
    if rain.RAIN_COLUMN in before.columns:
        a = before[rain.RAIN_COLUMN].to_numpy(dtype=float)
        b = after[rain.RAIN_COLUMN].to_numpy(dtype=float)
        evidence["rainfall"] = not (
            math.isclose(float(a.sum()), float(b.sum()), rel_tol=_EVIDENCE_RTOL, abs_tol=_EVIDENCE_ATOL)
            and math.isclose(float(a.min()), float(b.min()), rel_tol=_EVIDENCE_RTOL, abs_tol=_EVIDENCE_ATOL)
        )
    return evidence


def donor_attempt(
    unit: donors.DonorUnit,
    input: GateInput,  # noqa: A002
    selections: DonorSelections,
    observed: ObservedDonors,
    outcomes: CompositionOutcomes | None = None,
) -> AttemptResult | Skipped:
    """Compose one donor unit, returning the `AttemptResult` or a `Skipped` when a step is missing or inapplicable."""
    from multidriver_swg.timeseries_synthesis.orchestrator import Skipped

    form, arm = _form_for(selections.tide_route.name)
    row = forms.form(form)
    legacy = form == _LEGACY
    ntr_name = "raw_ntr" if legacy else "separated_ntr"
    tide_name = "tide" if legacy else "predicted_tide"
    outcomes = CompositionOutcomes() if outcomes is None else outcomes

    rain_span = observed.spans.get(str(unit.rain))
    ntr_span = observed.spans.get(str(unit.ntr))
    rain_slice = None if rain_span is None else _slice(observed.rain, rain_span)
    residual_slice = None if ntr_span is None else _slice(observed.residual, ntr_span)
    missing = tuple(name for name, value in (("rain", rain_slice), ("ntr", residual_slice)) if value is None)
    if missing:
        return Skipped(missing)
    assert rain_slice is not None and residual_slice is not None

    scaled = rain.rescale_unit(
        selections.rainfall,
        targets=_rain_targets(input),
        observed=_rain_frame(rain_slice),
        max_observed_duration=_max_observed_duration(observed),
        roles=selections.rain_roles,
    )
    if isinstance(scaled, RescalingNotConverged):
        return AttemptResult(_composition(unit, form, arm, failure=scaled.reason), None)

    if input.ntr_peak_target is None:
        raise ValueError(f"input {input.identity!r} carries no NTR peak target")
    target_peak = float(input.ntr_peak_target)
    rescaled_ntr = ntr.rescale(selections.ntr.entry.name, residual_slice, target_peak, selections.ntr.parameters)
    if isinstance(rescaled_ntr, ntr.NtrDonorInapplicable):
        return Skipped(("ntr",))
    input_for_gate = input
    if rescaled_ntr.marker is not None:
        surge_names = [statistic.name for statistic in input.statistics if statistic.driver == NTR]
        if len(surge_names) != 1:
            raise ValueError(f"input {input.identity!r} waives an NTR peak and carries {surge_names}")
        input_for_gate = replace(input, ntr_waiver=NtrPeakWaiver(surge_names[0], rescaled_ntr.donor_peak))
    if selections.ntr.entry.name == ntr.ADDITIVE_OFFSET_ROUTE:
        operation = lambda values: values + (target_peak - rescaled_ntr.donor_peak)  # noqa: E731
    else:
        operation = (
            (lambda values: values)
            if rescaled_ntr.marker is not None
            else (lambda values: values * (target_peak / rescaled_ntr.donor_peak))  # noqa: E731
        )

    step = _record_step(rain_slice)
    if _record_step(residual_slice) != step:
        raise ValueError("the rain donor and the surge donor are on different steps")
    hours = step / _HOUR
    rain_values = scaled.series[RAIN_COLUMN].to_numpy(dtype=float)
    ntr_values = numpy.asarray(rescaled_ntr.series, dtype=float)
    rain_peak = int(numpy.argmax(rain_values))
    ntr_peak = int(numpy.argmax(ntr_values))

    def donor_event(identity: str | int) -> timing.DonorEvent:
        event = _donor_event(identity, observed, selections.lag_sequence.peak_definition)
        if event is None:
            raise ValueError(f"observed donor event {identity!r} has no span or series")
        return event

    lag_unit = timing.LagUnit(
        identity=f"{unit.rain}+{unit.ntr}",
        rain_event=donor_event(unit.rain),
        ntr_event=donor_event(unit.ntr),
    )
    lag = timing.supply_lag(lag_unit, timing.LagVector(), selections.lag_sequence, outcomes.lag)
    if lag.lag is None:
        raise ValueError(f"lag method {lag.method!r} placed no lag for donor unit {lag_unit.identity!r}")
    lag_token = timing.lag_outcome(lag_unit, lag, selections.lag_sequence)
    offset_steps = int(round(lag.lag / hours))
    first = rain_peak + offset_steps - ntr_peak
    lo, hi = min(0, first), max(len(rain_values), first + len(ntr_values))
    anchor = residual_slice.index[0]

    def dates(start: int, end: int) -> pandas.DatetimeIndex:
        return pandas.date_range(anchor + step * (start - first), periods=end - start, freq=step)

    def build(start: int, end: int) -> pandas.DataFrame:
        positions = numpy.arange(start, end)
        inside = (positions >= 0) & (positions < len(rain_values))
        rain_column = numpy.zeros(end - start, dtype=float)
        rain_column[inside] = rain_values[positions[inside]]
        index = dates(start, end)
        observed_ntr = observed.residual.reindex(index)
        ntr_column = operation(observed_ntr.to_numpy(dtype=float))
        return pandas.DataFrame({"rainfall": rain_column, ntr_name: ntr_column}, index=index)

    initial = build(lo, hi)
    if initial[ntr_name].isna().any():
        return AttemptResult(_composition(unit, form, arm, failure=SERIES_INTEGRITY_FAILED), None)
    extent = apply_window(initial, row, arm, selections.window, ntr_column=ntr_name).extent
    start = min(lo, lo + extent.start_step)
    end = max(hi, lo + extent.end_step + 1)
    grid = initial if start == lo and end == hi else build(start, end)
    if grid[ntr_name].isna().any():
        return AttemptResult(_composition(unit, form, arm, failure=SERIES_INTEGRITY_FAILED), None)

    tide_unit = tide.TideUnit(length=step * (end - start - 1), step=step, start=grid.index[0])
    resolution = tide.resolve_window(
        tide_unit,
        selections.tide_route,
        outcomes.tide,
        requested_extent=None,
        month=None,
    )
    if resolution.window is None:
        return AttemptResult(_composition(unit, form, arm, tide_resolution=resolution, failure=resolution.reason), None)
    term: MeanSeaLevelTerm | None = None
    if not legacy:
        if selections.scenario is None:
            raise ValueError("the sampled_components form needs the run's sea-level scenario")
        if outcomes.msl_term is not None:
            term = replay_term(selections.scenario, outcomes.msl_term)
        else:
            if selections.reference_time is None:
                raise ValueError("the sampled_components form needs a reference time for the mean-sea-level term")
            term = msl_term(selections.scenario, ScenarioEvent(selections.reference_time))
    ntr_series = pandas.Series(grid[ntr_name].to_numpy(dtype=float), index=grid.index, name=ntr_name)
    composed = tide.compose_tide(resolution.window, ntr_series, None if term is None else term.value)
    frame = pandas.DataFrame(
        {
            "rainfall": grid["rainfall"].to_numpy(dtype=float),
            ntr_name: grid[ntr_name].to_numpy(dtype=float),
            tide_name: resolution.window.tide_on(grid.index).to_numpy(dtype=float),
            "storm_tide": composed.series.to_numpy(dtype=float),
        },
        index=grid.index,
    )
    if term is not None:
        frame[forms.MEAN_SEA_LEVEL_TERM] = term.value
    columns = list(row.published_variables[arm])
    if set(frame.columns) != set(columns):
        raise ValueError(
            f"the composed donor holds {sorted(frame.columns)} where form {form!r} arm {arm!r} publishes {columns}"
        )
    before = frame[columns]
    trimmed = apply_window(frame, row, arm, selections.window, ntr_column=ntr_name)
    final = trimmed.series[columns].copy()
    if final.isna().any().any():
        return AttemptResult(_composition(unit, form, arm, failure=SERIES_INTEGRITY_FAILED), None)
    final.index = (final.index - final.index[0]).rename("time")
    gate = check(
        final,
        input_for_gate,
        row,
        arm,
        selections.policy,
        _evidence(input_for_gate, row, arm, before, final),
    )
    composition = _composition(
        unit,
        form,
        arm,
        forcing=final,
        tide_resolution=resolution,
        lag=lag,
        lag_token=lag_token,
        scenario_term=term,
        window_extent=trimmed.extent,
    )
    return AttemptResult(composition, gate)
