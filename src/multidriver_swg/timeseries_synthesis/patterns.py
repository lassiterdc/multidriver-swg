"""Unit rainfall patterns: their validation, resampling onto a step grid, superposition, the Chicago generator, the shipped NRCS distributions and the Huff and surge-shape derivations.

A `UnitPattern` is a dimensionless storm-time distribution of rainfall depth: a cumulative or incremental curve on a
normalized (fraction of the pattern duration) or an hours time axis. Validation is exact on supplied values: a
supplied CSV is parsed as `decimal.Decimal`, so "ends at one" and "sums to one" are tests of
equality on those decimals and no tolerance exists. Generated patterns (`chicago_pattern`) are normalised by
construction, so their final cumulative value is exactly 1.0.

The module registers three decisions with `DECISIONS` at import:

- `pattern_resampling`, with the one route `linear_cumulative` and no parameters. It places a pattern of configured
  duration (normalized axis) or of its own duration (hours axis) on a step grid by linear interpolation of the cumulative
  curve at step boundaries and differencing, which conserves the depth fraction. It applies to every unit pattern, so it
  is not a toggled alternative.
- `huff_derivation`, with the one route `huff_quartile_quantile` and the parameters `quartile`, `exceedance_probability`,
  `n_points` and `min_event_depth_mm`, none with a default. `derive_huff_curve` normalises each event of a rain event set to
  cumulative depth fraction against time fraction, keeps events of at least the minimum depth whose largest-depth quartile
  is the configured one, and returns the curve exceeded by the configured fraction of those events (the quantile at one
  minus the exceedance probability) at `n_points` equally spaced time fractions.
- `surge_shape_derivation`, with the one route `peak_aligned_ensemble_quantile` and the parameters `hours_before`,
  `hours_after`, `step_hours` and `quantile`, none with a default. `derive_surge_shape` aligns each separated-NTR event at
  its peak, divides it by that peak, crops it to the configured hours on the configured step, takes the configured quantile
  per step and renormalises to peak one.

Event sets are read by `read_event_set` from a CSV with columns `event_id`, `hours` and one value column; the file's sha256
enters the provenance of everything derived from it.

An incremental pattern's value `i` is the depth added at `times[i]`; the cumulative curve at a knot is the running sum, so
the first value is the depth already fallen at time 0. A cumulative first value above zero is likewise carried into the
first step of a resampled grid.

`check_placements` and `superpose` form the superposition of weighted, offset patterns on an entry grid of configured
duration and step. Everything here is a pure function of its arguments; it draws nothing and reads no configuration.

Not established: that a supplied distribution is the one its source states beyond its recorded digest, that a
composite of patterns is a physically plausible storm, or that a derived curve or shape represents events outside the set it was derived from.
"""

from __future__ import annotations

import csv
import hashlib
import io
import itertools
import json
import math
from collections.abc import Sequence
from dataclasses import dataclass
from decimal import Decimal, InvalidOperation
from fractions import Fraction
from importlib import resources
from pathlib import Path

import numpy

from multidriver_swg.run_configuration.routes import RouteEntry
from multidriver_swg.timeseries_synthesis.decisions import (
    DECISIONS,
    Decision,
    DecisionRegistry,
    RouteDeclaration,
    RouteSelection,
)
from multidriver_swg.timeseries_synthesis.forms import NTR_SEPARATED

__all__ = [
    "AXIS_HOURS",
    "AXIS_NORMALIZED",
    "FORM_CUMULATIVE",
    "FORM_INCREMENTAL",
    "HUFF_DERIVATION_DECISION",
    "HUFF_QUARTILE_QUANTILE",
    "IDF_TIME_UNITS",
    "LINEAR_CUMULATIVE",
    "PATTERN_RESAMPLING_DECISION",
    "PEAK_ALIGNED_ENSEMBLE_QUANTILE",
    "DerivationProvenance",
    "Event",
    "EventSet",
    "PatternError",
    "Placement",
    "SURGE_SHAPE_DERIVATION_DECISION",
    "SurgeShape",
    "UnitPattern",
    "check_placements",
    "chicago_pattern",
    "derive_huff_curve",
    "derive_surge_shape",
    "draw_pattern",
    "huff_derivation_decision",
    "parse_pattern_csv",
    "read_event_set",
    "read_pattern_csv",
    "register_derivation_decisions",
    "resample_pattern",
    "shipped_pattern",
    "shipped_pattern_names",
    "superpose",
    "surge_shape_derivation_decision",
]

PATTERN_RESAMPLING_DECISION = "pattern_resampling"
LINEAR_CUMULATIVE = "linear_cumulative"
HUFF_DERIVATION_DECISION = "huff_derivation"
HUFF_QUARTILE_QUANTILE = "huff_quartile_quantile"
SURGE_SHAPE_DERIVATION_DECISION = "surge_shape_derivation"
PEAK_ALIGNED_ENSEMBLE_QUANTILE = "peak_aligned_ensemble_quantile"

FORM_CUMULATIVE = "cumulative"
FORM_INCREMENTAL = "incremental"
AXIS_NORMALIZED = "normalized"
AXIS_HOURS = "hours"
IDF_TIME_UNITS = {"minutes": 60.0, "hours": 1.0}

_FORMS = (FORM_CUMULATIVE, FORM_INCREMENTAL)
_AXES = (AXIS_NORMALIZED, AXIS_HOURS)
_WHOLE_STEP_TOLERANCE = 1e-9
_GENERATED_END_TOLERANCE = 1e-9
_SHIPPED_PACKAGE = "multidriver_swg.timeseries_synthesis"
_SHIPPED_DIRECTORY = "patterns"
_SHIPPED_MANIFEST = "manifest.json"
_SHIPPED_TIME_COLUMN = "hours"
_SHIPPED_VALUE_COLUMN = "cumulative_fraction"
_EVENT_ID_COLUMN = "event_id"
_EVENT_TIME_COLUMN = "hours"
_QUARTILES = 4


class PatternError(ValueError):
    """A pattern, placement or generator setting the module refuses; `entry` and `pattern` name what was refused, each when known."""

    def __init__(self, entry: str | None, pattern: str | None, detail: str) -> None:
        where = ", ".join(
            part
            for part in (
                f"entry {entry!r}" if entry is not None else "",
                f"pattern {pattern!r}" if pattern is not None else "",
            )
            if part
        )
        super().__init__(f"{where}: {detail}" if where else detail)
        self.entry = entry
        self.pattern = pattern
        self.detail = detail


def _is_number(value: object) -> bool:
    """Whether `value` is a finite int, float or Decimal; a bool is never a number."""
    if isinstance(value, bool):
        return False
    if isinstance(value, Decimal):
        return value.is_finite()
    return isinstance(value, int | float) and math.isfinite(value)


def _text(value: object, what: str, name: str | None) -> str:
    """Return `value` as non-blank text, refusing anything else."""
    if not isinstance(value, str) or not value.strip():
        raise PatternError(None, name, f"{what} {value!r} is non-blank text")
    return value


@dataclass(frozen=True)
class UnitPattern:
    """A named unit rainfall pattern: its provenance, its declared form and axis and its curve.

    `form` is `cumulative` or `incremental`; `axis` is `normalized` (time as a fraction of the pattern duration, 0 to 1)
    or `hours`. `times` are strictly increasing from 0 and, on the normalized axis, end at 1. A cumulative pattern is
    zero or more at its first value, never decreases and ends at one; an incremental pattern's values are zero or more
    and sum to one. The values are either all `Decimal`, and the end-at-one and sum-to-one tests are exact on them, or
    all float/int, and the same tests are exact on the floats (`math.fsum` for a sum).
    """

    name: str
    source: str
    licence: str
    form: str
    axis: str
    times: tuple[float | Decimal, ...]
    values: tuple[float | Decimal, ...]

    def __post_init__(self) -> None:
        """Refuse a blank name, source or licence, an undeclared form or axis, malformed times, and values the declared form does not admit."""
        name = _text(self.name, "name", None)
        _text(self.source, "source", name)
        _text(self.licence, "licence", name)
        if self.form not in _FORMS:
            raise PatternError(None, name, f"form {self.form!r} is one of {list(_FORMS)}")
        if self.axis not in _AXES:
            raise PatternError(None, name, f"axis {self.axis!r} is one of {list(_AXES)}")
        times = tuple(self.times)
        values = tuple(self.values)
        if len(times) != len(values) or len(times) < 2:
            raise PatternError(
                None, name, f"times ({len(times)}) and values ({len(values)}) are equal in length and at least 2"
            )
        if not all(_is_number(t) for t in times) or not all(_is_number(v) for v in values):
            raise PatternError(None, name, "times and values are finite numbers")
        if times[0] != 0:
            raise PatternError(None, name, f"times start at 0, not {times[0]!r}")
        if any(later <= earlier for earlier, later in itertools.pairwise(times)):
            raise PatternError(None, name, "times are strictly increasing")
        if self.axis == AXIS_NORMALIZED and times[-1] != 1:
            raise PatternError(None, name, f"a normalized axis ends at 1, not {times[-1]!r}")
        exact = all(isinstance(v, Decimal) for v in values)
        if not exact and any(isinstance(v, Decimal) for v in values):
            raise PatternError(None, name, "values are all Decimal or none of them is; the two do not mix")
        one: float | Decimal = Decimal(1) if exact else 1.0
        if self.form == FORM_CUMULATIVE:
            if values[0] < 0:
                raise PatternError(None, name, f"a cumulative pattern starts at zero or more, not {values[0]!r}")
            if any(later < earlier for earlier, later in itertools.pairwise(values)):
                raise PatternError(None, name, "a cumulative pattern never decreases")
            if values[-1] != one:
                raise PatternError(None, name, f"a cumulative pattern ends at exactly one, not {values[-1]!r}")
        else:
            if any(v < 0 for v in values):
                raise PatternError(None, name, "an incremental pattern's values are zero or more")
            total = sum(values, Decimal(0)) if exact else math.fsum(values)
            if total != one:
                raise PatternError(None, name, f"an incremental pattern's values sum to exactly one, not {total!r}")
        object.__setattr__(self, "times", times)
        object.__setattr__(self, "values", values)

    @property
    def duration_hours(self) -> float | None:
        """The pattern's own duration in hours on the hours axis, and None on the normalized axis, whose duration is configured."""
        return float(self.times[-1]) if self.axis == AXIS_HOURS else None

    def cumulative(self) -> numpy.ndarray:
        """The cumulative curve at the pattern's knots as floats; an incremental pattern's is its running sum, taken exactly."""
        if self.form == FORM_CUMULATIVE:
            running: Sequence[float | Decimal] = self.values
        else:
            running = list(itertools.accumulate(self.values))
        return numpy.array([float(v) for v in running], dtype=float)


def _whole_steps(hours: float, step_hours: float) -> int | None:
    """The whole number of steps `hours` spans, or None when it is not a whole multiple of `step_hours`."""
    steps = round(hours / step_hours)
    if abs(hours - steps * step_hours) > _WHOLE_STEP_TOLERANCE * max(abs(hours), step_hours):
        return None
    return steps


def _positive_float(value: float | Decimal, what: str, entry: str | None, pattern: str | None) -> float:
    """Return `value` as a float, refusing anything that is not a finite positive number."""
    if not _is_number(value) or float(value) <= 0:
        raise PatternError(entry, pattern, f"{what} {value!r} is a finite positive number")
    return float(value)


def resample_pattern(
    pattern: UnitPattern,
    step_hours: float,
    duration_hours: float | None = None,
    entry: str | None = None,
) -> numpy.ndarray:
    """Place `pattern` on a grid of `step_hours` and return its depth fraction per step, summing to one.

    A normalized-axis pattern needs the configured `duration_hours` it is stretched to; an hours-axis pattern lasts its own
    last time and refuses a configured duration as conflicting. The duration is a whole number of steps. The cumulative
    curve is interpolated linearly at the step boundaries and differenced, with the depth already fallen at time 0 carried
    into the first step.
    """
    step = _positive_float(step_hours, "step_hours", entry, pattern.name)
    if pattern.axis == AXIS_NORMALIZED:
        if duration_hours is None:
            raise PatternError(
                entry, pattern.name, "a normalized-axis pattern is placed with a configured duration_hours"
            )
        duration = _positive_float(duration_hours, "duration_hours", entry, pattern.name)
    else:
        if duration_hours is not None:
            raise PatternError(
                entry,
                pattern.name,
                f"an hours-axis pattern lasts {pattern.times[-1]!r} h; the configured duration_hours {duration_hours!r} conflicts",
            )
        duration = float(pattern.times[-1])
    steps = _whole_steps(duration, step)
    if steps is None or steps < 1:
        raise PatternError(entry, pattern.name, f"duration {duration} h is not a whole multiple of step {step} h")
    boundaries = numpy.arange(steps + 1, dtype=float) * step
    if pattern.axis == AXIS_NORMALIZED:
        boundaries = boundaries / duration
        boundaries[-1] = 1.0
    else:
        boundaries[-1] = duration
    knots = numpy.array([float(t) for t in pattern.times], dtype=float)
    at_boundaries = numpy.interp(boundaries, knots, pattern.cumulative())
    per_step = numpy.diff(at_boundaries)
    per_step[0] += at_boundaries[0]
    return per_step


@dataclass(frozen=True)
class Placement:
    """One pattern of a composite: its weight (an exact `Decimal`), its start offset in hours and, on the normalized axis, its duration in hours."""

    pattern: UnitPattern
    weight: Decimal
    offset_hours: float
    duration_hours: float | None = None


def check_placements(
    entry: str,
    placements: Sequence[Placement],
    duration_hours: float,
    step_hours: float,
) -> tuple[tuple[int, int], ...]:
    """Refuse a composite the entry grid cannot hold and return each placement's (offset, length) in steps.

    The grid is `duration_hours` long on a `step_hours` step. Each refusal names the entry and the pattern: a start before
    hour 0, a placement that ends after the entry's duration, an offset or duration that is not a whole multiple of the
    step, a normalized-axis placement without a `duration_hours`, an hours-axis placement that has one, a weight that is not
    a positive `Decimal`, and weights whose exact sum is not one. Nothing is cut and the duration is never stretched.
    """
    total = _positive_float(duration_hours, "duration_hours", entry, None)
    step = _positive_float(step_hours, "step_hours", entry, None)
    grid_steps = _whole_steps(total, step)
    if grid_steps is None:
        raise PatternError(entry, None, f"duration {total} h is not a whole multiple of step {step} h")
    if not placements:
        raise PatternError(entry, None, "a composite holds at least one pattern")
    placed: list[tuple[int, int]] = []
    weights: list[Fraction] = []
    for placement in placements:
        name = placement.pattern.name
        weight = placement.weight
        if not isinstance(weight, Decimal) or not weight.is_finite() or weight <= 0:
            raise PatternError(entry, name, f"weight {weight!r} is a positive Decimal read as written")
        weights.append(Fraction(weight))
        offset = placement.offset_hours
        if not _is_number(offset):
            raise PatternError(entry, name, f"offset_hours {offset!r} is a finite number")
        if offset < 0:
            raise PatternError(entry, name, f"starts at {offset} h, before hour 0")
        if placement.pattern.axis == AXIS_NORMALIZED:
            if placement.duration_hours is None:
                raise PatternError(entry, name, "a normalized-axis placement states its duration_hours")
            length = float(_positive_float(placement.duration_hours, "duration_hours", entry, name))
        else:
            if placement.duration_hours is not None:
                raise PatternError(
                    entry,
                    name,
                    f"an hours-axis pattern lasts {placement.pattern.times[-1]!r} h; the configured duration_hours "
                    f"{placement.duration_hours!r} conflicts",
                )
            length = float(placement.pattern.times[-1])
        offset_steps = _whole_steps(float(offset), step)
        length_steps = _whole_steps(length, step)
        if offset_steps is None:
            raise PatternError(entry, name, f"offset {offset} h is not a whole multiple of step {step} h")
        if length_steps is None or length_steps < 1:
            raise PatternError(entry, name, f"duration {length} h is not a whole multiple of step {step} h")
        if offset_steps + length_steps > grid_steps:
            raise PatternError(
                entry, name, f"ends at {float(offset) + length} h, after the entry's duration of {total} h"
            )
        placed.append((offset_steps, length_steps))
    if sum(weights) != 1:
        raise PatternError(entry, None, f"weights sum to {sum(weights)} exactly, and one is required")
    return tuple(placed)


def superpose(
    entry: str,
    placements: Sequence[Placement],
    duration_hours: float,
    step_hours: float,
) -> numpy.ndarray:
    """Return the composite depth fraction per step: the weighted sum of each resampled pattern placed at its offset.

    The result is one incremental series on the entry grid and sums to one, since the weights do. It is a fraction of the
    composite's depth; the one scaling to a rain statistic is a later step.
    """
    placed = check_placements(entry, placements, duration_hours, step_hours)
    grid_steps = _whole_steps(float(duration_hours), float(step_hours))
    assert grid_steps is not None  # established by check_placements
    series = numpy.zeros(grid_steps, dtype=float)
    for placement, (offset_steps, length_steps) in zip(placements, placed, strict=True):
        resampled = resample_pattern(
            placement.pattern,
            step_hours,
            placement.duration_hours if placement.pattern.axis == AXIS_NORMALIZED else None,
            entry,
        )
        series[offset_steps : offset_steps + length_steps] += float(placement.weight) * resampled
    return series


def chicago_pattern(
    name: str,
    a: float,
    b: float,
    c: float,
    r: float,
    duration_hours: float,
    step_hours: float,
    idf_time_unit: str,
    source: str,
    *,
    entry: str | None = None,
) -> UnitPattern:
    """Return the cumulative Chicago design-storm pattern of an IDF depth curve, on the hours axis.

    With the depth of duration `tau` as D(tau) = a * tau / (tau + b)**c, `tau` expressed in `idf_time_unit` (`minutes` or
    `hours`, no default), the peak is at t_p = r * T and the cumulative depth is r*D(T) - r*D((t_p - t)/r) for t <= t_p and
    r*D(T) + (1 - r)*D((t - t_p)/(1 - r)) after, evaluated at step boundaries and divided by D(T). D(0) is defined as 0,
    which keeps the curve finite at b = 0, and the before-peak term is omitted at r = 0 and the after-peak term at r = 1.
    `a` cancels once the pattern is scaled to a depth and is still required.

    Refused, naming the entry when `entry` is given: a <= 0, b < 0, r outside [0, 1], D(T) not finite and positive, a
    duration that is not a whole multiple of the step, and a generated curve with a non-finite value or any decrease.
    """
    pattern_name = _text(name, "name", None)
    _text(source, "source", pattern_name)
    if idf_time_unit not in IDF_TIME_UNITS:
        raise PatternError(entry, pattern_name, f"idf_time_unit {idf_time_unit!r} is one of {list(IDF_TIME_UNITS)}")
    for label, value in (("a", a), ("b", b), ("c", c), ("r", r)):
        if not _is_number(value):
            raise PatternError(entry, pattern_name, f"{label} {value!r} is a finite number")
    if a <= 0:
        raise PatternError(entry, pattern_name, f"a {a!r} is positive")
    if b < 0:
        raise PatternError(entry, pattern_name, f"b {b!r} is zero or more")
    if not 0 <= r <= 1:
        raise PatternError(entry, pattern_name, f"r {r!r} lies in [0, 1]")
    total = _positive_float(duration_hours, "duration_hours", entry, pattern_name)
    step = _positive_float(step_hours, "step_hours", entry, pattern_name)
    steps = _whole_steps(total, step)
    if steps is None or steps < 1:
        raise PatternError(entry, pattern_name, f"duration {total} h is not a whole multiple of step {step} h")
    to_unit = IDF_TIME_UNITS[idf_time_unit]

    def depth(hours: numpy.ndarray | float) -> numpy.ndarray:
        """D at durations given in hours, with D(0) defined as 0."""
        tau = numpy.atleast_1d(numpy.asarray(hours, dtype=float)) * to_unit
        out = numpy.zeros_like(tau)
        positive = tau > 0
        with numpy.errstate(all="ignore"):
            out[positive] = a * tau[positive] / (tau[positive] + b) ** c
        return out

    depth_total = float(depth(total)[0])
    if not math.isfinite(depth_total) or depth_total <= 0:
        raise PatternError(entry, pattern_name, f"D(T) = {depth_total!r} is finite and positive")
    times = numpy.arange(steps + 1, dtype=float) * step
    times[-1] = total
    peak = r * total
    cumulative = numpy.zeros_like(times)
    before = times <= peak
    after = ~before
    if r > 0:
        cumulative[before] = r * depth_total - r * depth((peak - times[before]) / r)
    if r < 1:
        cumulative[after] = r * depth_total + (1 - r) * depth((times[after] - peak) / (1 - r))
    values = cumulative / depth_total
    values[0] = 0.0
    if not numpy.all(numpy.isfinite(values)):
        raise PatternError(entry, pattern_name, "the generated curve has a non-finite value")
    if numpy.any(numpy.diff(values) < 0):
        raise PatternError(entry, pattern_name, "the generated curve decreases")
    if abs(values[-1] - 1.0) > _GENERATED_END_TOLERANCE:
        raise PatternError(entry, pattern_name, f"the generated curve ends at {values[-1]!r}, not at one")
    values[-1] = 1.0
    return UnitPattern(
        name=pattern_name,
        source=source,
        licence="generated from the configured coefficients",
        form=FORM_CUMULATIVE,
        axis=AXIS_HOURS,
        times=tuple(float(t) for t in times),
        values=tuple(float(v) for v in values),
    )


def parse_pattern_csv(
    text: str,
    *,
    name: str,
    source: str,
    licence: str,
    form: str,
    axis: str,
    time_column: str,
    value_column: str,
) -> UnitPattern:
    """Parse a two-column CSV into a `UnitPattern`, reading both columns as exact `Decimal` text.

    A missing column, a blank or non-numeric cell and a file with no rows are refused naming the pattern.
    """
    reader = csv.DictReader(io.StringIO(text))
    fields = reader.fieldnames or []
    for column in (time_column, value_column):
        if column not in fields:
            raise PatternError(None, name, f"the CSV has no column {column!r}; its columns are {fields}")
    times: list[Decimal] = []
    values: list[Decimal] = []
    for line, row in enumerate(reader, start=2):
        try:
            times.append(Decimal(row[time_column].strip()))
            values.append(Decimal(row[value_column].strip()))
        except (InvalidOperation, AttributeError):
            raise PatternError(None, name, f"CSV line {line} holds a cell that is not a number: {row!r}") from None
    if not times:
        raise PatternError(None, name, "the CSV holds no rows")
    return UnitPattern(
        name=name,
        source=source,
        licence=licence,
        form=form,
        axis=axis,
        times=tuple(times),
        values=tuple(values),
    )


def read_pattern_csv(
    path: str | Path,
    *,
    name: str,
    source: str,
    licence: str,
    form: str,
    axis: str,
    time_column: str,
    value_column: str,
) -> UnitPattern:
    """Read the CSV at `path` as `parse_pattern_csv` does."""
    return parse_pattern_csv(
        Path(path).read_text(encoding="utf-8"),
        name=name,
        source=source,
        licence=licence,
        form=form,
        axis=axis,
        time_column=time_column,
        value_column=value_column,
    )


def _shipped_manifest() -> dict[str, dict[str, str]]:
    """The manifest of the shipped distributions: for each name its file, source, licence and values digest."""
    text = (resources.files(_SHIPPED_PACKAGE) / _SHIPPED_DIRECTORY / _SHIPPED_MANIFEST).read_text(encoding="utf-8")
    return json.loads(text)


def shipped_pattern_names() -> tuple[str, ...]:
    """The names `shipped_pattern` loads, in manifest order."""
    return tuple(_shipped_manifest())


def shipped_pattern(name: str) -> UnitPattern:
    """Load the shipped NRCS distribution `name`, verifying the file's sha256 against the manifest.

    A name the manifest does not list and a file whose digest differs from the manifest's are refused.
    """
    manifest = _shipped_manifest()
    if name not in manifest:
        raise PatternError(None, name, f"is not a shipped pattern; the shipped patterns are {list(manifest)}")
    record = manifest[name]
    data = (resources.files(_SHIPPED_PACKAGE) / _SHIPPED_DIRECTORY / record["file"]).read_bytes()
    digest = hashlib.sha256(data).hexdigest()
    if digest != record["sha256"]:
        raise PatternError(
            None, name, f"file {record['file']!r} has sha256 {digest}, the manifest records {record['sha256']}"
        )
    return parse_pattern_csv(
        data.decode("utf-8"),
        name=name,
        source=record["source"],
        licence=record["licence"],
        form=FORM_CUMULATIVE,
        axis=AXIS_HOURS,
        time_column=_SHIPPED_TIME_COLUMN,
        value_column=_SHIPPED_VALUE_COLUMN,
    )


PATTERN_RESAMPLING_RECORD = DECISIONS.register(
    Decision(
        name=PATTERN_RESAMPLING_DECISION,
        routes=(
            RouteDeclaration(
                entry=RouteEntry(PATTERN_RESAMPLING_DECISION, LINEAR_CUMULATIVE, resample_pattern),
                outcome_type=numpy.ndarray,
                applicability="every unit pattern: linear interpolation of the cumulative curve at step boundaries, differenced",
            ),
        ),
    )
)


@dataclass(frozen=True)
class Event:
    """One event of an event set: its identifier, its times in hours and its values, the two arrays equal in length."""

    event_id: str
    hours: numpy.ndarray
    values: numpy.ndarray


@dataclass(frozen=True)
class EventSet:
    """The events of one CSV, in file order, with the file's path, the value column read and the sha256 of its bytes.

    `basis` is the basis the catalog declares for the set; `read_event_set` carries it when it is given and None otherwise.
    """

    path: str
    value_column: str
    sha256: str
    events: tuple[Event, ...]
    basis: str | None = None


@dataclass(frozen=True)
class DerivationProvenance:
    """What a derived curve or shape records of its making: the method, its settings and the digests of its input and output."""

    method: str
    settings: tuple[tuple[str, object], ...]
    input_sha256: str
    output_sha256: str

    def text(self) -> str:
        """The provenance as one line of text."""
        settings = ", ".join(f"{key}={value!r}" for key, value in self.settings)
        return f"{self.method}({settings}); input sha256 {self.input_sha256}; output sha256 {self.output_sha256}"


@dataclass(frozen=True)
class SurgeShape:
    """A unit surge shape: times in hours relative to the peak, values with peak value 1 at `peak_index`, its basis and its provenance."""

    times_hours: tuple[float, ...]
    values: tuple[float, ...]
    peak_index: int
    basis: str
    provenance: DerivationProvenance


def read_event_set(path: str | Path, *, value_column: str, basis: str | None = None) -> EventSet:
    """Read an event-set CSV with columns `event_id`, `hours` and `value_column`, events in order of first appearance.

    A missing column, a blank or non-numeric cell, an event whose hours do not strictly increase, an event of fewer than two
    rows and a file with no rows are refused naming the file or the event.
    """
    data = Path(path).read_bytes()
    digest = hashlib.sha256(data).hexdigest()
    reader = csv.DictReader(io.StringIO(data.decode("utf-8")))
    fields = reader.fieldnames or []
    for column in (_EVENT_ID_COLUMN, _EVENT_TIME_COLUMN, value_column):
        if column not in fields:
            raise PatternError(
                None, None, f"event set {str(path)!r} has no column {column!r}; its columns are {fields}"
            )
    rows: dict[str, tuple[list[float], list[float]]] = {}
    for line, row in enumerate(reader, start=2):
        event_id = (row[_EVENT_ID_COLUMN] or "").strip()
        if not event_id:
            raise PatternError(None, None, f"event set {str(path)!r} line {line} has a blank event_id")
        try:
            hour, value = float(row[_EVENT_TIME_COLUMN].strip()), float(row[value_column].strip())
        except (ValueError, AttributeError):
            raise PatternError(
                None, None, f"event set {str(path)!r} line {line} holds a cell that is not a number: {row!r}"
            ) from None
        if not math.isfinite(hour) or not math.isfinite(value):
            raise PatternError(None, None, f"event set {str(path)!r} line {line} holds a non-finite number: {row!r}")
        hours, values = rows.setdefault(event_id, ([], []))
        hours.append(hour)
        values.append(value)
    if not rows:
        raise PatternError(None, None, f"event set {str(path)!r} holds no rows")
    events = []
    for event_id, (hours, values) in rows.items():
        if len(hours) < 2:
            raise PatternError(event_id, None, "an event has at least two rows")
        if any(later <= earlier for earlier, later in itertools.pairwise(hours)):
            raise PatternError(event_id, None, "an event's hours are strictly increasing")
        events.append(Event(event_id, numpy.array(hours, dtype=float), numpy.array(values, dtype=float)))
    return EventSet(str(path), value_column, digest, tuple(events), basis)


def _parameters(selection: RouteSelection | dict[str, object]) -> dict[str, object]:
    """The parameters of a route selection, or of a mapping standing for one."""
    return dict(selection.parameters if isinstance(selection, RouteSelection) else selection)


def _int_parameter(parameters: dict[str, object], key: str, lower: int, upper: int | None = None) -> int:
    """Return the integer parameter `key`, refusing a bool, a non-integer and a value outside `lower` to `upper`."""
    value = parameters.get(key)
    if isinstance(value, bool) or not isinstance(value, int) or value < lower or (upper is not None and value > upper):
        bound = f"{lower} to {upper}" if upper is not None else f"{lower} or more"
        raise PatternError(None, None, f"parameter {key!r} is an integer {bound}, not {value!r}")
    return value


def _float_parameter(
    parameters: dict[str, object], key: str, *, low: float, high: float | None, low_open: bool
) -> float:
    """Return the numeric parameter `key` as a float within the bounds, open or closed at `low` and closed at `high`."""
    value = parameters.get(key)
    if isinstance(value, Decimal) or not _is_number(value):
        raise PatternError(None, None, f"parameter {key!r} is a finite number, not {value!r}")
    number = float(value)  # pyright: ignore[reportArgumentType]
    if not (number > low if low_open else number >= low) or (high is not None and number > high):
        left = "(" if low_open else "["
        right = f"{high}]" if high is not None else "inf)"
        raise PatternError(None, None, f"parameter {key!r} lies in {left}{low}, {right}, not {value!r}")
    return number


def _digest_floats(*arrays: Sequence[float]) -> str:
    """The sha256 of the floats' shortest round-trip text, array by array."""
    text = ";".join(",".join(repr(float(v)) for v in array) for array in arrays)
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def _huff_event_curve(event: Event) -> tuple[numpy.ndarray, numpy.ndarray]:
    """An event's time fraction and cumulative depth at its interval boundaries.

    Row i's intensity holds from `hours[i]` to `hours[i + 1]`; the last row holds for the length of the one before it, so a
    uniform-step record keeps its last step. Depth is uniform within an interval, so the curve is piecewise linear.
    """
    if numpy.any(event.values < 0):
        raise PatternError(event.event_id, None, "rain intensity is zero or more")
    steps = numpy.diff(event.hours)
    steps = numpy.append(steps, steps[-1])
    ends = numpy.concatenate(([event.hours[0]], event.hours + steps))
    cumulative = numpy.concatenate(([0.0], numpy.cumsum(event.values * steps)))
    return (ends - ends[0]) / (ends[-1] - ends[0]), cumulative


def derive_huff_curve(
    events: EventSet,
    selection: RouteSelection | dict[str, object],
    *,
    name: str = "huff_derived",
    licence: str = "derived from the configured rain event set",
) -> UnitPattern:
    """Derive a cumulative normalized Huff curve from a rain event set.

    Each event is normalised to cumulative depth fraction against time fraction (`_huff_event_curve`). An event is kept
    when its depth is at least `min_event_depth_mm` (and above zero) and the time quartile holding most of its depth
    (the first on a tie) is `quartile`. The curve is the quantile at level `1 - exceedance_probability` of the kept events'
    cumulative fractions at `n_points` equally spaced time fractions, made non-decreasing by a running maximum and pinned to
    0 and 1 at its ends. The pattern's `source` carries the method, settings, event-set sha256 and curve sha256.

    Raises `PatternError` naming the quartile when no event qualifies, and for a parameter outside its range.
    """
    parameters = _parameters(selection)
    quartile = _int_parameter(parameters, "quartile", 1, _QUARTILES)
    exceedance = _float_parameter(parameters, "exceedance_probability", low=0.0, high=1.0, low_open=True)
    if exceedance >= 1.0:
        raise PatternError(None, None, f"parameter 'exceedance_probability' lies in (0, 1), not {exceedance!r}")
    n_points = _int_parameter(parameters, "n_points", 2)
    minimum = _float_parameter(parameters, "min_event_depth_mm", low=0.0, high=None, low_open=False)
    fractions = numpy.linspace(0.0, 1.0, n_points)
    quartile_edges = numpy.linspace(0.0, 1.0, _QUARTILES + 1)
    kept: list[numpy.ndarray] = []
    for event in events.events:
        time_fraction, cumulative = _huff_event_curve(event)
        depth = float(cumulative[-1])
        if depth <= 0 or depth < minimum:
            continue
        at_edges = numpy.interp(quartile_edges, time_fraction, cumulative)
        if int(numpy.argmax(numpy.diff(at_edges))) + 1 != quartile:
            continue
        kept.append(numpy.interp(fractions, time_fraction, cumulative) / depth)
    if not kept:
        raise PatternError(
            None,
            name,
            f"no event of the set qualifies for quartile {quartile} with a depth of at least {minimum} mm",
        )
    curve = numpy.quantile(numpy.vstack(kept), 1.0 - exceedance, axis=0)
    curve = numpy.maximum.accumulate(curve)
    curve[0], curve[-1] = 0.0, 1.0
    curve = numpy.clip(curve, 0.0, 1.0)
    provenance = DerivationProvenance(
        HUFF_QUARTILE_QUANTILE,
        (
            ("quartile", quartile),
            ("exceedance_probability", exceedance),
            ("n_points", n_points),
            ("min_event_depth_mm", minimum),
            ("events_kept", len(kept)),
        ),
        events.sha256,
        _digest_floats(fractions, curve),
    )
    return UnitPattern(
        name=name,
        source=provenance.text(),
        licence=licence,
        form=FORM_CUMULATIVE,
        axis=AXIS_NORMALIZED,
        times=tuple(float(t) for t in fractions),
        values=tuple(float(v) for v in curve),
    )


def derive_surge_shape(
    events: EventSet,
    selection: RouteSelection | dict[str, object],
    *,
    basis: str | None = None,
) -> SurgeShape:
    """Derive a unit surge shape from a set of separated-NTR events, peak-aligned.

    Each event is aligned at its first maximum, divided by that maximum and interpolated onto offsets of `step_hours` from
    `-hours_before` to `hours_after`; an offset outside the event's own hours is left out of that step's quantile. The
    configured quantile is taken per step and the result renormalised to peak one, which sits at offset 0.

    The set's declared basis, `basis` when given and `events.basis` otherwise, must be the separated basis: an undeclared or
    raw basis is refused before any value is read. Also refused: an event whose peak is not above zero, a step covered by no
    event and a parameter outside its range.
    """
    parameters = _parameters(selection)
    declared = basis if basis is not None else events.basis
    if declared != NTR_SEPARATED:
        shown = "no basis" if declared is None else f"the {declared} basis"
        raise PatternError(
            None, None, f"the surge event set declares {shown}; the shape derivation reads the {NTR_SEPARATED} basis"
        )
    before = _float_parameter(parameters, "hours_before", low=0.0, high=None, low_open=False)
    after = _float_parameter(parameters, "hours_after", low=0.0, high=None, low_open=False)
    step = _float_parameter(parameters, "step_hours", low=0.0, high=None, low_open=True)
    quantile = _float_parameter(parameters, "quantile", low=0.0, high=1.0, low_open=False)
    steps_before, steps_after = _whole_steps(before, step), _whole_steps(after, step)
    if steps_before is None or steps_after is None:
        raise PatternError(
            None, None, f"hours_before {before} and hours_after {after} are whole multiples of step_hours {step}"
        )
    offsets = numpy.arange(-steps_before, steps_after + 1, dtype=float) * step
    covered = numpy.full((len(events.events), len(offsets)), numpy.nan)
    for row, event in enumerate(events.events):
        peak = int(numpy.argmax(event.values))
        if event.values[peak] <= 0:
            raise PatternError(event.event_id, None, "an event's peak is above zero")
        aligned = event.hours - event.hours[peak]
        inside = (offsets >= aligned[0]) & (offsets <= aligned[-1])
        covered[row, inside] = numpy.interp(offsets[inside], aligned, event.values / event.values[peak])
    if numpy.any(numpy.all(numpy.isnan(covered), axis=0)):
        raise PatternError(None, None, "a step of the configured window is covered by no event")
    shape = numpy.nanquantile(covered, quantile, axis=0)
    peak_index = steps_before
    shape = shape / shape[peak_index]
    provenance = DerivationProvenance(
        PEAK_ALIGNED_ENSEMBLE_QUANTILE,
        (("hours_before", before), ("hours_after", after), ("step_hours", step), ("quantile", quantile)),
        events.sha256,
        _digest_floats(offsets, shape),
    )
    return SurgeShape(
        times_hours=tuple(float(t) for t in offsets),
        values=tuple(float(v) for v in shape),
        peak_index=peak_index,
        basis=declared,
        provenance=provenance,
    )


def huff_derivation_decision() -> Decision:
    """The `huff_derivation` decision: one route, `huff_quartile_quantile`, with its four parameters and no default."""
    return Decision(
        name=HUFF_DERIVATION_DECISION,
        routes=(
            RouteDeclaration(
                entry=RouteEntry(HUFF_DERIVATION_DECISION, HUFF_QUARTILE_QUANTILE, derive_huff_curve),
                outcome_type=UnitPattern,
                parameters={
                    "quartile": int,
                    "exceedance_probability": float,
                    "n_points": int,
                    "min_event_depth_mm": float,
                },
                applicability="a catalog pattern whose source_kind is huff_derived",
            ),
        ),
    )


def surge_shape_derivation_decision() -> Decision:
    """The `surge_shape_derivation` decision: one route, `peak_aligned_ensemble_quantile`, with its four parameters and no default."""
    return Decision(
        name=SURGE_SHAPE_DERIVATION_DECISION,
        routes=(
            RouteDeclaration(
                entry=RouteEntry(SURGE_SHAPE_DERIVATION_DECISION, PEAK_ALIGNED_ENSEMBLE_QUANTILE, derive_surge_shape),
                outcome_type=SurgeShape,
                parameters={"hours_before": float, "hours_after": float, "step_hours": float, "quantile": float},
                applicability="a run whose configuration selects derived_ntr_pattern for surge_source",
            ),
        ),
    )


def register_derivation_decisions(registry: DecisionRegistry = DECISIONS) -> tuple[Decision, Decision]:
    """Register `huff_derivation` and `surge_shape_derivation` with `registry` and return them."""
    return registry.register(huff_derivation_decision()), registry.register(surge_shape_derivation_decision())


HUFF_DERIVATION_RECORD, SURGE_SHAPE_DERIVATION_RECORD = register_derivation_decisions()


def draw_pattern(pool: Sequence[str], generator: numpy.random.Generator, recorded: str | None = None) -> str:
    """The pattern the `pattern_draw` temporal structure names for one design event: one of `pool`, drawn uniformly.

    `pool` is the names of the patterns a design event may take, in the order the caller states them; the draw is one
    integer from `generator`, which the caller builds from the run's seed interface keyed on the design event
    identifier, so the draw of one event does not depend on any other. A `recorded` name (a replay) is validated
    against the pool and returned with no draw.
    """
    names = tuple(pool)
    if not names or len(set(names)) != len(names):
        raise PatternError(f"the pattern pool {list(names)} is empty or repeats a name")
    if recorded is not None:
        if recorded not in names:
            raise PatternError(f"the recorded pattern {recorded!r} is not in the pool {list(names)}")
        return recorded
    return names[int(generator.integers(len(names)))]
