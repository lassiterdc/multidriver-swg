"""The shared attempt: the one step that composes a design-storm unit along its form's path and is the only caller of route functions in a run.

`attempt(unit, input, selections, outcomes)` takes one catalog entry (`DesignStormEntry`), the gate's input vector
(`GateInput`), the run's selections and bindings (`CompositionSelections`) and the outcomes a rebuild injects
(`CompositionOutcomes`), and returns an `AttemptResult`: a composition failure (`rescaling_not_converged`,
`tide_pool_empty`), a gate failure or a pass. It is the only module that calls a selected route's function. It calls the
rainfall route (the run's `rainfall` selection scales the entry's composite once), the surge source (a combined target's
`surge_source` and `surge_shape_derivation` selections), the lag (`supply_lag` and `lag_outcome`), the tide
(`resolve_window`, with the window rule's `requested_extent` for the zero-NTR arm), the mean-sea-level term (`msl_term`,
or `replay_term` from a recorded term), `compose_tide`, the window rule and the gate. `design_storms.py` keeps the
deterministic pattern construction (`pattern_rain`) and registers the rebuild handlers that recompose through here.

A `component_sum` entry composes its rainfall (the placed patterns, scaled once by the run's `single_multiplier`
selection), its NTR (zero for the rainfall-target arm; for a combined target the surge shape scaled to the input's NTR peak
target and placed at the rain peak plus the lag `supply_lag` returns), the tide window `resolve_window` returns for the
entry's month, the mean-sea-level term and the storm tide. A `constant_boundary` entry composes its rainfall (when it has
any) and its constant boundary, `value` or base plus the term formed once at the entry's reference time. The window rule
then trims the composed series (for the zero-NTR arm the tide is resolved on the rule's required extent, so the trim never
shortens it), and the gate reads the final series. Every draw belongs to the attempt: the tide offset, the lag draw and the
term are recorded in the result's token fields, and injected outcomes draw nothing. A final series starts at elapsed time
zero.

A combined target under `constant_boundary` has no form and is refused as `surge_target_under_constant_boundary`. A tide
window that cannot be resolved returns the composition with `failure` set, and a rainfall statistic the rainfall route
cannot attain returns `rescaling_not_converged`; the gate then does not run.

Not established: that the callables the input supplies recompute the statistics they name, or that the window and
acceptance selections are sensible for a run's events; the attempt applies them as configured.
"""

from __future__ import annotations

import math
from collections.abc import Iterable, Mapping
from dataclasses import dataclass, replace

import numpy
import pandas

from multidriver_swg.timeseries_synthesis import forms
from multidriver_swg.timeseries_synthesis.acceptance import AcceptancePolicy
from multidriver_swg.timeseries_synthesis.admission import DERIVED_NTR_ROUTE, RAINFALL_DECISION, SURGE_SOURCE_DECISION
from multidriver_swg.timeseries_synthesis.decisions import RouteSelection
from multidriver_swg.timeseries_synthesis.design_storms import (
    COMBINED_TARGET,
    CONSTANT_BOUNDARY,
    SCENARIO_RELATIVE,
    SURGE_TARGET_UNDER_CONSTANT_BOUNDARY,
    DesignStormCatalog,
    DesignStormEntry,
    DesignStormError,
    PatternRecord,
    event_grid,
    pattern_rain,
)
from multidriver_swg.timeseries_synthesis.gate import GateFailure, GateInput, Pass, check
from multidriver_swg.timeseries_synthesis.outcomes import LagDraw, TideFailure, TideOffset
from multidriver_swg.timeseries_synthesis.rain import (
    RAIN_COLUMN,
    RESCALING_NOT_CONVERGED,
    SINGLE_MULTIPLIER,
    RainRescalingError,
    RainRoles,
)
from multidriver_swg.timeseries_synthesis.replay import register_rebuild
from multidriver_swg.timeseries_synthesis.scenario import (
    MeanSeaLevelTerm,
    ScenarioEvent,
    SeaLevelScenario,
    msl_term,
    replay_term,
)
from multidriver_swg.timeseries_synthesis.tide import (
    TideResolution,
    TideRoute,
    TideUnit,
    compose_tide,
    resolve_window,
)
from multidriver_swg.timeseries_synthesis.timing import (
    CARRIED_DELAY,
    SIGN_NTR_MINUS_RAIN,
    CarriedDelay,
    LagResult,
    LagSequence,
    LagToken,
    LagUnit,
    LagVector,
    lag_outcome,
    supply_lag,
)
from multidriver_swg.timeseries_synthesis.window import WindowExtent, required_extent, window

__all__ = [
    "AttemptResult",
    "CompositionOutcomes",
    "CompositionSelections",
    "DesignStormComposition",
    "attempt",
]

_RAINFALL = "rainfall"
_BOUNDARY = "boundary"
_BASE = "base"
_ZERO_NTR_ARM = "conventional_rainfall_target"
_NTR = "separated_ntr"
_ELAPSED = "time"
_EVIDENCE_RTOL = 1e-9
_EVIDENCE_ATOL = 1e-12


@dataclass(frozen=True)
class CompositionSelections:
    """What the run configured and bound for composing entries: every field is the run's own, and a field an entry's form does not read stays None.

    `catalog` holds the pattern declarations. `rainfall` is the run's `rainfall` selection (a conventional entry is scaled in
    place, so its route is `single_multiplier`), with `rain_roles`, the `rain_role` its statistic is and `rain_target` the
    vector's value for it. `huff`, `surge_source` and `surge_shape` are the run's selections of those decisions; a
    combined target also takes the `lag_sequence`. `tide_route` is the tide route bound to its record and generator,
    `scenario` the sea-level scenario, and `reference_time` the study reference time a `component_sum` entry's mean-sea-level
    term is formed at (a constant entry declares its own). `window` is the run's `window` selection (a coastal-only entry
    needs none) and `policy` the run's acceptance policy, which the gate reads.
    """

    catalog: DesignStormCatalog
    rainfall: RouteSelection | None = None
    rain_roles: RainRoles | None = None
    rain_role: str | None = None
    rain_target: float | None = None
    huff: RouteSelection | None = None
    surge_source: RouteSelection | None = None
    surge_shape: RouteSelection | None = None
    lag_sequence: LagSequence | None = None
    tide_route: TideRoute | None = None
    scenario: SeaLevelScenario | None = None
    reference_time: float | None = None
    window: RouteSelection | None = None
    policy: AcceptancePolicy | None = None
    carried_delay: CarriedDelay | None = None


@dataclass(frozen=True)
class CompositionOutcomes:
    """The recorded outcomes a composition replays instead of drawing: the tide outcome, the lag outcome, the mean-sea-level term and the digest of the surge shape.

    A field left None is drawn (tide, lag) or formed (term) afresh; `surge_shape_digest`, when given, must equal the digest of the shape the surge source yields.
    """

    tide: TideOffset | TideFailure | None = None
    lag: LagToken | LagDraw | None = None
    msl_term: MeanSeaLevelTerm | None = None
    surge_shape_digest: str | None = None


@dataclass(frozen=True)
class DesignStormComposition:
    """One composed design storm: its form and arm, its final forcing, the fields not applicable to it and the replay-token fields.

    `forcing` is a frame indexed by elapsed time (a `TimedeltaIndex` named `time`, starting at zero, endpoints included)
    holding each published variable of the form's arm on one uniform grid, after the window rule's trim. `window_extent`
    is the extent the rule gave, in steps from the entry's first sample. `forcing` is None when the composition failed,
    and then `failure` holds its reason (`tide_pool_empty` or `rescaling_not_converged`), and `tide_resolution` holds the
    failure outcome for a tide failure. `not_applicable` are the fields the form records as metadata. The token fields:
    `patterns`, `surge_source_route` with `surge_shape_digest`, the tide outcome in `tide_resolution`, the lag (`lag`, with
    its method and tag, and `lag_token`), the mean-sea-level `scenario_term`, and the scaling of the rain statistic.
    `outcomes` returns what a rebuild injects.
    """

    design_event_id: str
    form: str
    arm: str
    month: int | None
    forcing: pandas.DataFrame | None
    not_applicable: tuple[str, ...]
    patterns: tuple[PatternRecord, ...]
    catalog_sha256: str
    rain_role: str | None
    rain_target: float | None
    surge_source_route: str | None
    surge_shape_digest: str | None
    tide_resolution: TideResolution | None
    lag: LagResult | None
    lag_token: LagToken | LagDraw | None
    scenario_term: MeanSeaLevelTerm | None
    static_datum: str | None
    failure: str | None = None
    window_extent: WindowExtent | None = None

    @property
    def outcomes(self) -> CompositionOutcomes:
        """The outcomes a rebuild of this composition injects, so it draws nothing."""
        return CompositionOutcomes(
            tide=None if self.tide_resolution is None else self.tide_resolution.outcome,
            lag=self.lag_token,
            msl_term=self.scenario_term,
            surge_shape_digest=self.surge_shape_digest,
        )


@dataclass(frozen=True)
class AttemptResult:
    """The result of one attempt: the composition and the gate's verdict.

    `gate` is None when the composition failed before the gate could read a series. `reason` is the one primary reason of
    a failed attempt, public: the composition's failure, or the gate's primary reason. `attribution` is the gate's private
    attribution of a gate failure, which the retry controller alone reads.
    """

    composition: DesignStormComposition
    gate: Pass | GateFailure | None

    @property
    def passed(self) -> bool:
        """Whether the gate accepted the composed series."""
        return isinstance(self.gate, Pass)

    @property
    def reason(self) -> str | None:
        """The primary reason the attempt failed, or None when it passed."""
        if self.composition.failure is not None:
            return self.composition.failure
        return self.gate.reason if isinstance(self.gate, GateFailure) else None

    @property
    def attribution(self) -> str | None:
        """The gate's private attribution of a gate failure, and None for a pass or a composition failure."""
        return self.gate.attribution if isinstance(self.gate, GateFailure) else None


@dataclass(frozen=True)
class _Composed:
    """A composition and the series the window rule and the gate read; the series is None for a composition that failed.

    `extent` is the window rule's required extent when the tide was resolved on it (the zero-NTR arm), in steps from the entry's first sample.
    """

    composition: DesignStormComposition
    series: pandas.DataFrame | None
    extent: WindowExtent | None = None


def _need(value, ident: str, field: str, why: str):
    if value is None:
        raise DesignStormError(ident, field, why)
    return value


def _scaled_rain(
    entry: DesignStormEntry,
    selections: CompositionSelections,
    fractions: numpy.ndarray,
    grid: pandas.TimedeltaIndex,
) -> numpy.ndarray | None:
    """The entry's composite rainfall (mm per hour on `grid`) scaled once to the rain statistic, or None when the route cannot attain it."""
    ident = entry.design_event_id
    route = _need(
        selections.rainfall, ident, RAINFALL_DECISION, "a conventional entry needs the run's rainfall selection"
    )
    if route.entry.name != SINGLE_MULTIPLIER:
        raise DesignStormError(
            ident,
            RAINFALL_DECISION,
            f"a conventional entry is scaled in place by {SINGLE_MULTIPLIER!r}, not {route.entry.name!r}",
        )
    roles = _need(selections.rain_roles, ident, "rain_roles", "scaling reads the run's rain roles")
    role = _need(selections.rain_role, ident, "rain_role", "scaling reads the rain statistic's role")
    target = _need(selections.rain_target, ident, "rain_target", "scaling reads the vector's rain statistic")
    intensity = numpy.zeros(len(grid))
    intensity[: len(fractions)] = fractions / entry.step_hours
    frame = pandas.DataFrame({RAIN_COLUMN: intensity}, index=grid)
    try:
        scaled = route.entry.function(frame, target, role=role, roles=roles)
    except RainRescalingError:
        return None
    return scaled[RAIN_COLUMN].to_numpy(dtype=float)  # pyright: ignore[reportAttributeAccessIssue]


def _surge_shape(entry: DesignStormEntry, selections: CompositionSelections, outcomes: CompositionOutcomes):
    """The unit surge shape the run's `surge_source` selection yields, checked against the recorded digest and the separated basis."""
    ident = entry.design_event_id
    source = _need(
        selections.surge_source,
        ident,
        SURGE_SOURCE_DECISION,
        "a combined target needs the run's surge_source selection",
    )
    if source.entry.name == DERIVED_NTR_ROUTE:
        derivation = _need(
            selections.surge_shape,
            ident,
            "surge_shape",
            f"route {DERIVED_NTR_ROUTE!r} needs the run's surge_shape_derivation selection",
        )
        shape = source.entry.function(selections.catalog, derivation)
    else:
        shape = source.entry.function(selections.catalog)
    if shape.basis != forms.NTR_SEPARATED:
        raise DesignStormError(
            ident, "basis", f"the surge shape declares basis {shape.basis!r}, and {forms.NTR_SEPARATED!r} is required"
        )
    digest = shape.provenance.output_sha256
    if outcomes.surge_shape_digest is not None and outcomes.surge_shape_digest != digest:
        raise DesignStormError(
            ident,
            "surge_shape_digest",
            f"the token records shape digest {outcomes.surge_shape_digest!r} and the surge source yields {digest!r}",
        )
    return source.entry.name, shape


def _term(
    entry: DesignStormEntry,
    selections: CompositionSelections,
    outcomes: CompositionOutcomes,
    reference_time: float | None,
) -> MeanSeaLevelTerm:
    """The event's mean-sea-level term: formed once at `reference_time`, or recomputed from the recorded one."""
    scenario = _need(
        selections.scenario, entry.design_event_id, "scenario", "the entry's arm consumes a mean-sea-level term"
    )
    if outcomes.msl_term is not None:
        return replay_term(scenario, outcomes.msl_term)
    return msl_term(scenario, ScenarioEvent(reference_time))


def _check_published(row: forms.FormRow, arm: str, frames: Iterable[pandas.DataFrame | None], ident: str) -> None:
    held = {name for frame in frames if frame is not None for name in frame.columns}
    if held != set(row.published_variables[arm]):
        raise DesignStormError(
            ident,
            "arm",
            f"the composition holds {sorted(held)} where form {row.name!r} arm {arm!r} publishes {list(row.published_variables[arm])}",
        )


def _compose_sampled(
    entry: DesignStormEntry,
    input: GateInput,
    selections: CompositionSelections,
    outcomes: CompositionOutcomes,
) -> _Composed:
    ident = entry.design_event_id
    assert entry.duration_hours is not None
    row = forms.form(forms.SAMPLED_COMPONENTS)
    step = entry.step_hours
    grid = event_grid(entry.duration_hours, step, ident)
    unit_rain = pattern_rain(entry, selections.catalog, selections.huff)
    combined = entry.target_family == COMBINED_TARGET
    route_name, shape, digest = None, None, None
    lag, lag_token = None, None
    resolution: TideResolution | None = None

    def composed(term: MeanSeaLevelTerm | None, failure: str | None = None) -> DesignStormComposition:
        return DesignStormComposition(
            design_event_id=ident,
            form=row.name,
            arm=entry.arm,
            month=entry.month,
            forcing=None,
            not_applicable=tuple(row.not_applicable[entry.arm]),
            patterns=unit_rain.records,
            catalog_sha256=selections.catalog.sha256,
            rain_role=selections.rain_role,
            rain_target=selections.rain_target,
            surge_source_route=route_name,
            surge_shape_digest=digest,
            tide_resolution=resolution,
            lag=lag,
            lag_token=lag_token,
            scenario_term=term,
            static_datum=None,
            failure=failure,
        )

    rain = _scaled_rain(entry, selections, unit_rain.fractions, grid)
    if rain is None:
        return _Composed(composed(None, RESCALING_NOT_CONVERGED), None)
    peak = unit_rain.peak_hours
    if combined:
        route_name, shape = _surge_shape(entry, selections, outcomes)
        digest = shape.provenance.output_sha256
        sequence = _need(
            selections.lag_sequence, ident, "lag_sequence", "a combined target needs the run's lag sequence"
        )
        unit = LagUnit(identity=ident, configured_lag=entry.configured_lag_hours)
        delay = selections.carried_delay
        if delay is None and isinstance(outcomes.lag, LagToken) and outcomes.lag.method == CARRIED_DELAY:
            # A replay applies the recorded lag as the delay it was: no method is consulted and nothing is drawn.
            assert outcomes.lag.lag is not None
            delay = CarriedDelay(outcomes.lag.lag, SIGN_NTR_MINUS_RAIN)
        lag = supply_lag(unit, LagVector(delay=delay, places_lag=True), sequence, outcomes.lag)
        lag_token = lag_outcome(unit, lag, sequence)
        if lag.lag is None:
            raise DesignStormError(
                ident, "lag_sequence", f"lag method {lag.method!r} placed no lag for a combined target"
            )
        ntr_peak = peak + lag.lag
        if not 0 <= ntr_peak <= entry.duration_hours:
            raise DesignStormError(
                ident,
                "configured_lag_hours",
                f"the rain peak at {peak} h plus the lag {lag.lag} h is {ntr_peak} h, outside [0, {entry.duration_hours}] h",
            )
    route = _need(selections.tide_route, ident, "tide_route", "a component_sum entry needs the run's tide route")
    extent: WindowExtent | None = None
    requested_extent = None
    if entry.arm == _ZERO_NTR_ARM:
        extent = required_extent(rain, row, entry.arm, selections.window, step_hours=step)
        requested_extent = extent.requested_extent
    step_delta = pandas.Timedelta(hours=step).round("us")
    unit_tide = TideUnit(length=pandas.Timedelta(hours=entry.duration_hours).round("us"), step=step_delta)
    resolution = resolve_window(unit_tide, route, outcomes.tide, requested_extent, entry.month)
    if resolution.window is None:
        return _Composed(composed(None, resolution.reason), None)
    term = _term(entry, selections, outcomes, selections.reference_time)
    tide_window = resolution.window
    tide_grid = event_grid((len(tide_window.rows) - 1) * step, step, ident)
    if combined:
        assert shape is not None and lag is not None and lag.lag is not None
        target = _need(input.ntr_peak_target, ident, "ntr_peak_target", "a combined target carries its peak NTR target")
        if isinstance(target, bool) or not (math.isfinite(target) and target > 0):
            raise DesignStormError(
                ident, "ntr_peak_target", f"the NTR peak target {target!r} is a finite positive number"
            )
        hours = numpy.arange(len(tide_grid)) * step
        unit_ntr = numpy.interp(hours - (peak + lag.lag), shape.times_hours, shape.values, left=0.0, right=0.0)
        ntr = pandas.Series(target * unit_ntr, index=tide_grid, name=_NTR)
    else:
        ntr = pandas.Series(numpy.zeros(len(tide_grid)), index=tide_grid, name=_NTR)
    storm = compose_tide(tide_window, ntr, term.value)
    if extent is None:
        placed = rain
        if not tide_grid.equals(grid):
            raise DesignStormError(
                ident, "arm", "the tide window and the entry's grid differ and no extent was requested"
            )
    else:
        # The extent is in steps from the entry's first sample and may reach either side of the rain grid.
        source = numpy.arange(len(tide_grid)) + extent.start_step
        inside = (source >= 0) & (source < len(rain))
        placed = numpy.zeros(len(tide_grid))
        placed[inside] = rain[source[inside]]
    series = pandas.DataFrame(
        {
            _RAINFALL: placed,
            "predicted_tide": tide_window.tide_on(tide_grid).to_numpy(),
            _NTR: ntr.to_numpy(),
            forms.MEAN_SEA_LEVEL_TERM: numpy.full(len(tide_grid), term.value),
            "storm_tide": storm.series.to_numpy(),
        },
        index=tide_grid,
    )
    _check_published(row, entry.arm, (series,), ident)
    return _Composed(composed(term), series, extent)


def _compose_constant(
    entry: DesignStormEntry, selections: CompositionSelections, outcomes: CompositionOutcomes
) -> _Composed:
    ident = entry.design_event_id
    form_name = _need(entry.form_name, ident, "coastal_method", "the entry has no form")
    row = forms.form(form_name)
    constant = _need(entry.constant_boundary, ident, "value", "a constant-boundary entry states its level")
    step = entry.step_hours
    length = entry.duration_hours if entry.has_rainfall else entry.event_length_hours
    assert length is not None
    grid = event_grid(length, step, ident)
    records: tuple[PatternRecord, ...] = ()
    columns: dict[str, numpy.ndarray] = {}
    failed = False
    if entry.has_rainfall:
        unit_rain = pattern_rain(entry, selections.catalog, selections.huff)
        records = unit_rain.records
        rain = _scaled_rain(entry, selections, unit_rain.fractions, grid)
        if rain is None:
            failed = True
        else:
            columns[_RAINFALL] = rain
    term = None
    if not failed:
        if entry.arm == SCENARIO_RELATIVE:
            scenario = _need(
                selections.scenario, ident, "scenario", "a scenario_relative entry reads the run's scenario"
            )
            if scenario.datum != constant.static_datum:
                raise DesignStormError(
                    ident,
                    "static_datum",
                    f"the entry states datum {constant.static_datum!r} and the scenario {scenario.datum!r}",
                )
            term = _term(entry, selections, outcomes, constant.reference_time)
            columns[_BASE] = numpy.full(len(grid), constant.value)
            columns[forms.MEAN_SEA_LEVEL_TERM] = numpy.full(len(grid), term.value)
            columns[_BOUNDARY] = numpy.full(len(grid), constant.value + term.value)
        else:
            columns[_BOUNDARY] = numpy.full(len(grid), constant.value)
    series = None if failed else pandas.DataFrame(columns, index=grid)
    if series is not None:
        _check_published(row, entry.arm, (series,), ident)
    composition = DesignStormComposition(
        design_event_id=ident,
        form=form_name,
        arm=entry.arm,
        month=entry.month,
        forcing=None,
        not_applicable=tuple(row.not_applicable[entry.arm]),
        patterns=records,
        catalog_sha256=selections.catalog.sha256,
        rain_role=selections.rain_role if entry.has_rainfall else None,
        rain_target=selections.rain_target if entry.has_rainfall else None,
        surge_source_route=None,
        surge_shape_digest=None,
        tide_resolution=None,
        lag=None,
        lag_token=None,
        scenario_term=term,
        static_datum=constant.static_datum,
        failure=RESCALING_NOT_CONVERGED if failed else None,
    )
    return _Composed(composition, series)


def _windowed(
    entry: DesignStormEntry, row: forms.FormRow, series: pandas.DataFrame, selections: CompositionSelections
) -> tuple[pandas.DataFrame, WindowExtent]:
    """The series after the window rule, starting at elapsed time zero; a step the rule adds to a constant form holds the constant."""
    if row.window_kind == "configured_event_length":
        windowed = window(
            series,
            row,
            entry.arm,
            selections.window,
            event_length_hours=entry.event_length_hours,
            step_hours=entry.step_hours,
        )
    else:
        windowed = window(series, row, entry.arm, selections.window)
    final = windowed.series.copy()
    final.index = (final.index - final.index[0]).rename(_ELAPSED)
    if row.name != forms.SAMPLED_COMPONENTS:
        for name in final.columns:
            if name != _RAINFALL:
                final[name] = final[name].fillna(series[name].iloc[0])
    return final, windowed.extent


def _same(before: float, after: float) -> bool:
    return math.isclose(before, after, rel_tol=_EVIDENCE_RTOL, abs_tol=_EVIDENCE_ATOL)


def _read_evidence(
    input: GateInput, row: forms.FormRow, arm: str, composed: pandas.DataFrame, final: pandas.DataFrame
) -> Mapping[str, bool]:
    """For each value a gate check reads, whether the window step changed it: a statistic recomputed before and after, and the rainfall's depth and lowest rate."""
    evidence: dict[str, bool] = {}
    for statistic in input.statistics:
        before, after = float(statistic.recompute(composed)), float(statistic.recompute(final))
        evidence[statistic.name] = not (math.isfinite(before) and math.isfinite(after) and _same(before, after))
    if _RAINFALL in row.published_variables[arm]:
        before_rain, after_rain = composed[_RAINFALL].to_numpy(dtype=float), final[_RAINFALL].to_numpy(dtype=float)
        evidence[_RAINFALL] = not (
            _same(float(before_rain.sum()), float(after_rain.sum()))
            and _same(float(before_rain.min()), float(after_rain.min()))
        )
    return evidence


def attempt(
    unit: DesignStormEntry,
    input: GateInput,
    selections: CompositionSelections,
    outcomes: CompositionOutcomes | None = None,
) -> AttemptResult:
    """Compose one catalog entry along its form's path, apply the window rule and the gate, and return the result.

    `unit` is the entry; its form and arm select the path. `input` is the vector's gate input: its statistics, targets and
    the NTR peak target a combined entry scales its surge shape to. `outcomes` replay a token's recorded tide, lag and term
    and draw nothing for them. A gated composition (a pass or a gate failure) holds its final series in `forcing`; a
    composition that failed holds no series and is not gated. This step composes the entries of a design-storm catalog;
    the composition of a stochastic donor unit is the orchestrator's mode, which extends it.
    """
    ident = unit.design_event_id
    outcomes = CompositionOutcomes() if outcomes is None else outcomes
    if unit.form_name is None:
        raise DesignStormError(
            ident,
            "target_family",
            f"{SURGE_TARGET_UNDER_CONSTANT_BOUNDARY}: the {unit.target_family} family under {CONSTANT_BOUNDARY} has no form",
        )
    if not isinstance(input, GateInput):
        raise DesignStormError(ident, "input", f"the gate reads a GateInput, not {type(input).__name__}")
    policy = _need(selections.policy, ident, "policy", "the gate reads the run's acceptance policy")
    row = forms.form(unit.form_name)
    if unit.form_name == forms.SAMPLED_COMPONENTS:
        built = _compose_sampled(unit, input, selections, outcomes)
    else:
        built = _compose_constant(unit, selections, outcomes)
    if built.series is None:
        return AttemptResult(built.composition, None)
    final, windowed_extent = _windowed(unit, row, built.series, selections)
    verdict = check(final, input, row, unit.arm, policy, _read_evidence(input, row, unit.arm, built.series, final))
    # The tide of the zero-NTR arm was resolved on the required extent, which the window then leaves whole.
    extent = windowed_extent if built.extent is None else built.extent
    return AttemptResult(replace(built.composition, forcing=final, window_extent=extent), verdict)


def _rebuild_unit(
    unit: DesignStormEntry, input: GateInput, selections: CompositionSelections, outcomes: CompositionOutcomes
):
    """Rebuild a catalog entry from its token's recorded outcomes through `attempt`.

    A rebuild that needs an outcome the token lacks is refused, so nothing is drawn; a recorded typed tide failure is
    replayed before any term is formed.
    """
    needed = []
    if unit.form_name == forms.SAMPLED_COMPONENTS:
        needed = [("tide", outcomes.tide)]
        if not isinstance(outcomes.tide, TideFailure):
            needed.append(("msl_term", outcomes.msl_term))
        if unit.target_family == COMBINED_TARGET:
            needed.append(("lag", outcomes.lag))
    elif unit.arm == SCENARIO_RELATIVE:
        needed = [("msl_term", outcomes.msl_term)]
    for field, recorded in needed:
        if recorded is None:
            raise DesignStormError(
                unit.design_event_id, field, f"a rebuild draws nothing, and the token records no {field} outcome"
            )
    return attempt(unit, input, selections, outcomes)


# The (form, arm) pairs a catalog entry composes: every pair of the three forms no donor unit reaches.
for _form in (forms.SAMPLED_COMPONENTS, forms.RAINFALL_CONSTANT_BOUNDARY, forms.COASTAL_ONLY_CONSTANT):
    for _arm in forms.form(_form).arms:
        if _arm != "stochastic":
            register_rebuild(_form, _arm, _rebuild_unit)
