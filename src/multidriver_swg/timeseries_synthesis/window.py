"""The window rule: the extent a synthesized event's series covers, fixed by the run's configured buffers.

One decision, `window`, is registered with `DECISIONS` when this module is imported. It has no default, so a run selects a
route explicitly, and it has two routes:

- `configured_single_rule` declares `pre_rain_buffer_hours`, `post_rain_buffer_hours`, `peak_buffer_hours` and
  `significant_pulse_fraction`, and applies one rule to every rainfall form;
- `legacy_per_type` declares the three legacy buffer settings and the legacy maximum length of each event type
  (`max_length_hours_by_type`), and reproduces the legacy buffer through `event_buffer.legacy_event_buffer`. A conventional
  design-storm entry has no legacy event type, so the route is refused for one by a preflight contribution.

A parameter has no default, so the selection preflight refuses a configuration that omits one, naming the decision and the
field. A form whose window is its entry's configured event length (`configured_event_length`, the coastal-only form) needs
no route: `configured_event_window` gives its extent from the entry's length and step.

The module builds two functions over a form's `window_rule` slice (`window_kind`, `observed_parent`):

- `required_extent(scaled_rain, form, arm, selection, step_hours=...)` is the extent of a form whose window anchors on
  rainfall alone (the zero-NTR conventional arm and the rainfall constant-boundary form), computed from the scaled rainfall
  before the tide is resolved. It is the inclusive extent `[p0 - pre, max(p1, s + post)]`: `p0` and `p1` are the first and
  last positive rain step, `s` is the start of the last significant pulse, and the post buffer is not applied when no pulse
  is significant. A pulse is a block of `peak_buffer_hours` counted back from `p1`, the way the legacy buffer's resampling
  counts its blocks, and it is significant when its share of the rain depth is at least `significant_pulse_fraction`. The
  extent is only ever extended outward, never cropped, so it covers every positive rain step; it reads no NTR peak.
- `window(series, form, arm, selection, ...)` applies the rule to a composed series: the series is reindexed onto the
  extent of its rain steps and, for a form with an NTR, the buffer around its NTR peak.

Each buffer must be a whole number of steps of the pattern, checked on integer step counts and never by a floating-point
remainder. The preflight contribution `ts-acceptance-publication` refuses an off-grid buffer for every catalog entry with
rainfall, naming the buffer and the step.

Not established: that a buffer or a significance fraction is physically sensible for a run's events. The route accepts every
finite value inside the support the field states.
"""

from __future__ import annotations

import math
import numbers
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from fractions import Fraction

import numpy
import pandas

from multidriver_swg.run_configuration.routes import RouteEntry
from multidriver_swg.timeseries_synthesis import forms
from multidriver_swg.timeseries_synthesis.admission import (
    CONTRIBUTIONS,
    PreflightContext,
    PreflightRefusal,
    _supplied,
)
from multidriver_swg.timeseries_synthesis.decisions import (
    DECISIONS,
    Decision,
    RouteDeclaration,
    RouteSelection,
    RouteSelectionError,
    SelectionPolicy,
)
from multidriver_swg.timeseries_synthesis.design_storms import DesignStormCatalog
from multidriver_swg.timeseries_synthesis.event_buffer import legacy_event_buffer
from multidriver_swg.timeseries_synthesis.rain import RAIN_COLUMN

__all__ = [
    "CONFIGURED_SINGLE_RULE",
    "LEGACY_PER_TYPE",
    "WINDOW_DECISION",
    "WINDOW_DECISION_RECORD",
    "WINDOW_PLAN",
    "ConfiguredWindowRule",
    "LegacyWindowRule",
    "WindowError",
    "WindowExtent",
    "Windowed",
    "configured_event_window",
    "configured_single_rule",
    "legacy_per_type",
    "required_extent",
    "window",
]

WINDOW_DECISION = "window"
CONFIGURED_SINGLE_RULE = "configured_single_rule"
LEGACY_PER_TYPE = "legacy_per_type"
WINDOW_PLAN = "ts-acceptance-publication"

_ZERO_NTR_ARM = "conventional_rainfall_target"
_WINDOW_KIND_EVENT_LENGTH = "configured_event_length"
_WINDOW_KIND_RAIN = "rain_anchored"
_WINDOW_KIND_RAIN_AND_PEAK = "rain_and_peak_anchored"
_WINDOW_KIND_LEGACY = "legacy_route"
_CONVENTIONAL_ARMS = ("conventional_rainfall_target", "conventional_combined_target")
_DEFAULT_RAIN_COLUMN = "rainfall"
_DEFAULT_NTR_COLUMN = "separated_ntr"
_US_PER_HOUR = 3_600_000_000


class WindowError(ValueError):
    """A parameter value, series or selection the window rule refuses; `decision` and `field` name what was refused."""

    def __init__(self, field: str, message: str) -> None:
        super().__init__(f"decision {WINDOW_DECISION!r}, field {field!r}: {message}")
        self.decision = WINDOW_DECISION
        self.field = field


@dataclass(frozen=True)
class ConfiguredWindowRule:
    """The resolved numbers of the `configured_single_rule` route: the buffers (hours) and the pulse significance fraction."""

    route: str
    pre_rain_buffer_hours: float
    post_rain_buffer_hours: float
    peak_buffer_hours: float
    significant_pulse_fraction: float


@dataclass(frozen=True)
class LegacyWindowRule:
    """The resolved numbers of the `legacy_per_type` route: the three legacy buffer settings and the maximum length of each event type."""

    route: str
    timeseries_buffer_around_peaks_h: float
    timeseries_buffer_before_first_rain_h: float
    buffer_window_raindepth_fraction_to_trigger_tserties_extension: float
    max_length_hours_by_type: Mapping[str, float]


@dataclass(frozen=True)
class WindowExtent:
    """An inclusive extent on a step grid, in whole steps and in hours measured from the grid's first sample.

    `start_step` is negative when the extent reaches before the first sample, and `end_step` is at or beyond the last
    sample's step when it reaches after it. `post_buffer_applied` is False when no rain pulse was significant, so the
    post-rain buffer was not required and the end is the last positive rain step.
    """

    start_step: int
    end_step: int
    step_hours: float
    post_buffer_applied: bool = True

    @property
    def start_hours(self) -> float:
        """The first step of the extent, in hours from the grid's first sample."""
        return self.start_step * self.step_hours

    @property
    def end_hours(self) -> float:
        """The last step of the extent, in hours from the grid's first sample."""
        return self.end_step * self.step_hours

    @property
    def length_hours(self) -> float:
        """The duration of the extent, from its first step to its last."""
        return (self.end_step - self.start_step) * self.step_hours

    @property
    def requested_extent(self) -> pandas.Timedelta:
        """The duration of the extent as the `requested_extent` the tide resolution takes."""
        return pandas.Timedelta(round((self.end_step - self.start_step) * self.step_hours * _US_PER_HOUR), unit="us")


@dataclass(frozen=True)
class Windowed:
    """A series after the window rule, with the extent it was reindexed onto."""

    series: pandas.DataFrame
    extent: WindowExtent


def _finite(parameters: Mapping[str, object], field: str) -> float:
    """Return parameter `field` as a finite float, refusing a bool, a non-number and a non-finite number."""
    value = parameters[field]
    if isinstance(value, bool) or not isinstance(value, numbers.Real):
        raise WindowError(field, f"{value!r} is not a finite number")
    number = float(value)
    if not math.isfinite(number):
        raise WindowError(field, f"{value!r} is not a finite number")
    return number


def _buffer(parameters: Mapping[str, object], field: str) -> float:
    number = _finite(parameters, field)
    if number < 0:
        raise WindowError(field, f"{number!r} is a buffer and is at least zero")
    return number


def _fraction(parameters: Mapping[str, object], field: str) -> float:
    number = _finite(parameters, field)
    if not 0 < number <= 1:
        raise WindowError(field, f"{number!r} is a share of the rain depth and lies in (0, 1]")
    return number


def configured_single_rule(parameters: Mapping[str, object]) -> ConfiguredWindowRule:
    """Return the configured rule: one set of buffers and one significance fraction for every rainfall form."""
    peak = _buffer(parameters, "peak_buffer_hours")
    if peak <= 0:
        raise WindowError("peak_buffer_hours", f"{peak!r} is the width of a rain pulse and is above zero")
    return ConfiguredWindowRule(
        route=CONFIGURED_SINGLE_RULE,
        pre_rain_buffer_hours=_buffer(parameters, "pre_rain_buffer_hours"),
        post_rain_buffer_hours=_buffer(parameters, "post_rain_buffer_hours"),
        peak_buffer_hours=peak,
        significant_pulse_fraction=_fraction(parameters, "significant_pulse_fraction"),
    )


def legacy_per_type(parameters: Mapping[str, object]) -> LegacyWindowRule:
    """Return the legacy rule: the legacy buffer settings and the maximum length of each event type."""
    maxima = parameters["max_length_hours_by_type"]
    if not isinstance(maxima, Mapping) or not maxima:
        raise WindowError("max_length_hours_by_type", f"{maxima!r} maps each event type to its maximum length")
    lengths: dict[str, float] = {}
    for event_type, length in maxima.items():
        if not isinstance(event_type, str) or not event_type.strip():
            raise WindowError("max_length_hours_by_type", f"event type {event_type!r} is non-empty text")
        if isinstance(length, bool) or not isinstance(length, numbers.Real) or not math.isfinite(length) or length <= 0:
            raise WindowError(
                "max_length_hours_by_type",
                f"the maximum length {length!r} of {event_type!r} is a finite length above zero",
            )
        lengths[event_type] = float(length)
    return LegacyWindowRule(
        route=LEGACY_PER_TYPE,
        timeseries_buffer_around_peaks_h=_buffer(parameters, "timeseries_buffer_around_peaks_h"),
        timeseries_buffer_before_first_rain_h=_buffer(parameters, "timeseries_buffer_before_first_rain_h"),
        buffer_window_raindepth_fraction_to_trigger_tserties_extension=_fraction(
            parameters, "buffer_window_raindepth_fraction_to_trigger_tserties_extension"
        ),
        max_length_hours_by_type=lengths,
    )


WINDOW_DECISION_RECORD = DECISIONS.register(
    Decision(
        WINDOW_DECISION,
        (
            RouteDeclaration(
                entry=RouteEntry(WINDOW_DECISION, CONFIGURED_SINGLE_RULE, configured_single_rule, ()),
                outcome_type=ConfiguredWindowRule,
                parameters={
                    "pre_rain_buffer_hours": float,
                    "post_rain_buffer_hours": float,
                    "peak_buffer_hours": float,
                    "significant_pulse_fraction": float,
                },
                applicability="every form with rainfall, the conventional design-storm entries included",
            ),
            RouteDeclaration(
                entry=RouteEntry(
                    WINDOW_DECISION,
                    LEGACY_PER_TYPE,
                    legacy_per_type,
                    (
                        "A buffer that is not a whole number of steps re-anchors the series lattice at the buffered "
                        "start, so no original sample survives the reindex.",
                    ),
                ),
                outcome_type=LegacyWindowRule,
                parameters={
                    "timeseries_buffer_around_peaks_h": float,
                    "timeseries_buffer_before_first_rain_h": float,
                    "buffer_window_raindepth_fraction_to_trigger_tserties_extension": float,
                    "max_length_hours_by_type": dict,
                },
                applicability="an event with a legacy event type; a conventional design-storm entry has none",
            ),
        ),
        SelectionPolicy.EXPLICIT,
    )
)


def _step_count(hours: float, step_hours: float, field: str) -> int:
    """The whole number of `step_hours` steps in `hours`; an off-grid length is refused.

    Both lengths are read as the nearest fraction of small denominator, so a step such as five minutes, whose value
    in hours no decimal states exactly, divides the hours it divides.
    """
    if not (math.isfinite(step_hours) and step_hours > 0):
        raise WindowError("step_hours", f"{step_hours!r} is a step and is a finite number above zero")
    ratio = Fraction(float(hours)).limit_denominator(1_000_000) / Fraction(float(step_hours)).limit_denominator(
        1_000_000
    )
    if ratio.denominator != 1:
        raise WindowError(field, f"{hours!r} h is not a whole number of {step_hours!r} h steps")
    return int(ratio)


def _row(form: str | forms.FormRow) -> forms.FormRow:
    return form if isinstance(form, forms.FormRow) else forms.form(form)


def _configured(selection: RouteSelection | None, what: str) -> ConfiguredWindowRule:
    """The `configured_single_rule` numbers of `selection`; a missing selection and the legacy route are refused."""
    if selection is None:
        raise WindowError("route", f"{what} needs the run's window selection, and none was supplied")
    if selection.decision != WINDOW_DECISION:
        raise WindowError(
            "route", f"selection of decision {selection.decision!r} is not the {WINDOW_DECISION!r} selection"
        )
    if selection.entry.name != CONFIGURED_SINGLE_RULE:
        raise WindowError(
            "route", f"{what} reads route {CONFIGURED_SINGLE_RULE!r}, and the run selects {selection.entry.name!r}"
        )
    return configured_single_rule(selection.parameters)


def configured_event_window(event_length_hours: float, step_hours: float) -> WindowExtent:
    """The extent of a form whose window is its entry's configured event length: the grid from step 0 to the length."""
    steps = _step_count(event_length_hours, step_hours, "event_length_hours")
    if steps < 1:
        raise WindowError("event_length_hours", f"{event_length_hours!r} is an event length and is above zero")
    return WindowExtent(0, steps, step_hours)


def _pulse_start(rain: numpy.ndarray, p0: int, p1: int, width: int, fraction: float) -> int | None:
    """The step at which the last significant pulse starts, or None when no pulse is significant.

    The pulses are blocks of `width` steps counted back from the last positive step `p1`, so the last block holds `p1`
    alone with the steps after it, as the legacy resampling counts them; a pulse is significant when its share of the
    depth of the rain support `[p0, p1]` is at least `fraction`.
    """
    total = float(rain[p0 : p1 + 1].sum())
    start = p1
    last = None
    while True:
        block = float(rain[max(start, p0) : min(start + width, p1 + 1)].sum())
        if block / total >= fraction:
            last = start if last is None else max(last, start)
        if start <= p0:
            return last
        start -= width


def _rain_extent(rain: numpy.ndarray, rule: ConfiguredWindowRule, step_hours: float) -> tuple[int, int, int, bool]:
    """The rain-anchored extent of `rain` in steps: `(start, end, p1, post_applied)`; the extent covers every positive step."""
    positive = numpy.flatnonzero(rain > 0)
    if positive.size == 0:
        raise WindowError("scaled_rain", "the series holds no positive rain step to anchor a window on")
    p0, p1 = int(positive[0]), int(positive[-1])
    pre = _step_count(rule.pre_rain_buffer_hours, step_hours, "pre_rain_buffer_hours")
    post = _step_count(rule.post_rain_buffer_hours, step_hours, "post_rain_buffer_hours")
    width = _step_count(rule.peak_buffer_hours, step_hours, "peak_buffer_hours")
    pulse = _pulse_start(rain, p0, p1, width, rule.significant_pulse_fraction)
    if pulse is None:
        return p0 - pre, p1, p1, False
    return p0 - pre, max(p1, pulse + post), p1, True


def _rain_array(scaled_rain: object) -> numpy.ndarray:
    rain = numpy.asarray(scaled_rain, dtype=float)
    if rain.ndim != 1 or rain.size == 0 or not numpy.isfinite(rain).all():
        raise WindowError("scaled_rain", "the scaled rainfall is a non-empty one-dimensional array of finite numbers")
    return rain


def _rain_only(row: forms.FormRow, arm: str) -> bool:
    """Whether the window of `arm` of `row` anchors on rainfall alone: no NTR peak is read."""
    if row.window_kind == _WINDOW_KIND_RAIN:
        return True
    return row.window_kind == _WINDOW_KIND_RAIN_AND_PEAK and arm == _ZERO_NTR_ARM


def required_extent(
    scaled_rain: object,
    form: str | forms.FormRow,
    arm: str,
    selection: RouteSelection | None,
    *,
    step_hours: float,
) -> WindowExtent:
    """The inclusive extent `[p0 - pre, max(p1, s + post)]` of a rain-anchored arm, from its scaled rainfall alone.

    `scaled_rain` is the scaled rainfall (mm per hour) on the pattern grid, whose step is `step_hours`; the extent is in
    steps and hours from the grid's first sample, and is never shortened. The arm is a structural discriminator the caller
    passes from the event form and target family, never inferred from a zero array, and no NTR peak is read. An arm that
    anchors on an NTR peak is refused: its window is `window`'s.
    """
    row = _row(form)
    if arm not in row.arms:
        raise WindowError("arm", f"arm {arm!r} is not one of {list(row.arms)} of form {row.name!r}")
    if not _rain_only(row, arm):
        raise WindowError(
            "arm", f"arm {arm!r} of form {row.name!r} anchors on an NTR peak, and has no rain-only required extent"
        )
    rule = _configured(selection, "the required extent")
    start, end, _, applied = _rain_extent(_rain_array(scaled_rain), rule, step_hours)
    return WindowExtent(start, end, step_hours, applied)


def _grid_step(index: pandas.Index) -> pandas.Timedelta:
    """The one step of a uniform time index of at least two samples."""
    if not isinstance(index, pandas.DatetimeIndex | pandas.TimedeltaIndex) or len(index) < 2:
        raise WindowError("series", "the series is indexed by at least two datetimes or elapsed times")
    steps = index.to_series().diff().dropna()
    step = steps.iloc[0]
    if step <= pandas.Timedelta(0) or not (steps == step).all():
        raise WindowError("series", "the series is on one uniform, increasing step")
    return pandas.Timedelta(step)


def _reindexed(
    series: pandas.DataFrame, step: pandas.Timedelta, extent: WindowExtent, rain_column: str | None
) -> pandas.DataFrame:
    """`series` reindexed onto `extent`: steps outside it are dropped, and a step it adds carries zero rain (when it has a rain column) and nothing else."""
    first = series.index[0]
    offsets = pandas.to_timedelta(
        numpy.arange(extent.start_step, extent.end_step + 1) * (step / pandas.Timedelta(1, "us")), unit="us"
    )
    out = series.reindex(first + offsets)
    out.index.name = series.index.name
    if rain_column is not None and rain_column in out:
        out[rain_column] = out[rain_column].fillna(0.0)
    return out


def window(
    series: pandas.DataFrame,
    form: str | forms.FormRow,
    arm: str,
    selection: RouteSelection | None,
    *,
    rain_column: str = _DEFAULT_RAIN_COLUMN,
    ntr_column: str = _DEFAULT_NTR_COLUMN,
    event_length_hours: float | None = None,
    step_hours: float | None = None,
) -> Windowed:
    """Apply the window rule of `form` to the composed `series` and return it reindexed onto the extent.

    The rule branches on the form's `window_kind`. A form whose window is `configured_event_length` takes the entry's
    `event_length_hours` and `step_hours` and needs no route; the series is reindexed onto that grid. A rain-anchored arm
    is extended by the rain buffers alone. A form anchored on rain and the NTR peak (`rain_anchored` plus the peak of
    `ntr_column`) is extended to hold `peak_buffer_hours` either side of the NTR peak as well. Under `legacy_per_type` the
    series, which must be datetime-indexed, goes through `legacy_event_buffer`; the route is refused for a conventional arm.
    A step the extent adds carries zero rain and no other value, so the gate refuses a series left unfilled.
    """
    row = _row(form)
    if arm not in row.arms:
        raise WindowError("arm", f"arm {arm!r} is not one of {list(row.arms)} of form {row.name!r}")
    kind = row.window_kind
    if kind == _WINDOW_KIND_EVENT_LENGTH:
        if event_length_hours is None or step_hours is None:
            raise WindowError(
                "event_length_hours", f"form {row.name!r} reads its entry's event_length_hours and step_hours"
            )
        extent = configured_event_window(event_length_hours, step_hours)
        step = pandas.Timedelta(round(step_hours * _US_PER_HOUR), unit="us")
        return Windowed(_reindexed(series, step, extent, rain_column), extent)
    if kind not in (_WINDOW_KIND_RAIN, _WINDOW_KIND_RAIN_AND_PEAK, _WINDOW_KIND_LEGACY):
        raise WindowError("window_kind", f"form {row.name!r} declares window kind {kind!r}, which no window rule reads")
    if selection is None:
        raise WindowError("route", f"form {row.name!r} needs the run's window selection, and none was supplied")
    if selection.entry.name == LEGACY_PER_TYPE:
        return _legacy(series, row, arm, selection, rain_column, ntr_column)
    rule = _configured(selection, "the window")
    step = _grid_step(series.index)
    hours = step / pandas.Timedelta(hours=1)
    rain = _rain_array(series[rain_column].fillna(0.0).to_numpy())
    start, end, _, applied = _rain_extent(rain, rule, hours)
    if not _rain_only(row, arm):
        ntr = series[ntr_column].to_numpy(dtype=float)
        if not numpy.isnan(ntr).all():
            peak = int(numpy.nanargmax(ntr))
            around = _step_count(rule.peak_buffer_hours, hours, "peak_buffer_hours")
            start, end = min(start, peak - around), max(end, peak + around)
    extent = WindowExtent(start, end, hours, applied)
    return Windowed(_reindexed(series, step, extent, rain_column), extent)


def _legacy(
    series: pandas.DataFrame,
    row: forms.FormRow,
    arm: str,
    selection: RouteSelection,
    rain_column: str,
    ntr_column: str,
) -> Windowed:
    if arm in _CONVENTIONAL_ARMS:
        raise WindowError(
            "route",
            f"route {LEGACY_PER_TYPE!r} has no legacy event type for the conventional arm {arm!r} of form {row.name!r}",
        )
    if not isinstance(series.index, pandas.DatetimeIndex):
        raise WindowError("series", f"route {LEGACY_PER_TYPE!r} re-anchors a datetime index, and the series has none")
    rule = legacy_per_type(selection.parameters)
    step = _grid_step(series.index)
    frame = series.rename(columns={rain_column: RAIN_COLUMN})
    buffered = legacy_event_buffer(
        frame,
        None,
        ntr_column,
        timeseries_buffer_around_peaks_h=rule.timeseries_buffer_around_peaks_h,
        timeseries_buffer_before_first_rain_h=rule.timeseries_buffer_before_first_rain_h,
        buffer_window_raindepth_fraction_to_trigger_tserties_extension=rule.buffer_window_raindepth_fraction_to_trigger_tserties_extension,
    ).rename(columns={RAIN_COLUMN: rain_column})
    hours = step / pandas.Timedelta(hours=1)
    start = round((buffered.index[0] - series.index[0]) / step)
    end = round((buffered.index[-1] - series.index[0]) / step)
    return Windowed(buffered, WindowExtent(int(start), int(end), hours))


def _buffer_refusals(rule: ConfiguredWindowRule, catalog: DesignStormCatalog) -> list[PreflightRefusal]:
    refusals = []
    for entry in catalog.entries:
        if not entry.has_rainfall:
            continue
        for field in ("pre_rain_buffer_hours", "post_rain_buffer_hours", "peak_buffer_hours"):
            value = getattr(rule, field)
            try:
                _step_count(value, entry.step_hours, field)
            except WindowError:
                refusals.append(
                    PreflightRefusal(
                        WINDOW_DECISION,
                        field,
                        value,
                        f"entry {entry.design_event_id!r}: {field} {value!r} h is not a whole number of the pattern "
                        f"step {entry.step_hours!r} h",
                    )
                )
    return refusals


def _window_check(context: PreflightContext) -> Iterable[PreflightRefusal]:
    """Refuse `legacy_per_type` for a catalog's conventional entry, and a buffer that is not a whole number of pattern steps.

    Judges nothing when no catalog is given, no configuration states the decision, or its selection does not resolve (the
    selection check refuses that).
    """
    catalog = context.inputs.design_storm_catalog
    if not isinstance(catalog, DesignStormCatalog) or context.configuration is None:
        return []
    route, parameters = _supplied(context.configuration, WINDOW_DECISION)
    if route is None:
        return []
    try:
        selection = context.decisions.select(WINDOW_DECISION, route, parameters)
    except RouteSelectionError:
        return []
    conventional = [entry.design_event_id for entry in catalog.entries if entry.has_rainfall]
    if route == LEGACY_PER_TYPE:
        if not conventional:
            return []
        return [
            PreflightRefusal(
                WINDOW_DECISION,
                "route",
                route,
                f"route {route!r} has no legacy event type for the conventional entries {conventional}; "
                f"select {CONFIGURED_SINGLE_RULE!r}",
            )
        ]
    try:
        rule = selection.entry.function(selection.parameters)
    except WindowError as error:
        return [PreflightRefusal(WINDOW_DECISION, error.field, parameters.get(error.field), str(error))]
    return _buffer_refusals(rule, catalog) if isinstance(rule, ConfiguredWindowRule) else []


CONTRIBUTIONS.register(WINDOW_PLAN, _window_check)
