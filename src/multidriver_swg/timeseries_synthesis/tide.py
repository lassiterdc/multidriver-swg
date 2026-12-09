"""The tide decision: where a predicted-tide segment for one event comes from, and the storm tide composed from it.

A tide route is handed the observed predicted-tide record (`TideRecord`) and the unit it resolves a segment for
(`TideUnit`: how long the segment is, on what step, and, for a donor event, where it starts in the calendar). It draws
one start in the record with the run's seeded generator, accepts the start only if the segment from there covers every
step of the unit on the unit's grid with no missing value, and otherwise redraws within the route's pool. The accepted
start is recorded as one offset (`TideOffset`, hours from the first step of the record). A pool in which no start gives
a complete segment ends in the typed failure `TideFailure` and the reason `tide_pool_empty`; the failure is an outcome
like any other, so replaying it draws nothing and reproduces the same failure.

Three routes are registered with the decision `tide`, none of them a default:

- `legacy_recent_years` takes the donor's calendar date in a year chosen from the configured number of most recent
  years before the last year of the record, shifted by one uniform shift in a configured window, and adds no
  mean-sea-level term. It is the `pre_refactor` side of the pair it shares with `month_matched_any_year`.
- `month_matched_any_year` takes any step of the record whose calendar month is the donor event's month (or the
  month a conventional entry configures), in any year of the record, and reads only the predicted tide.
- `decomposed_window` takes the tide and the separated NTR together from one start within a configured window around
  the donor's calendar date in any year of the record. It reads the NTR, so it does not apply where the form it serves
  carries no observed residual series.

`resolve_window` resolves a window, drawing or replaying an outcome; `compose_tide` adds a separated NTR and a
mean-sea-level term to the window's tide (or a raw NTR and no term for the legacy form); `reached_inputs` states which
inputs of a form's arm the selected routes read. Every resolution reports the annual mean predicted tide of each year
a candidate segment was taken from, and refuses no segment because of it.

Not established: that the record's step and datum are the unit's. A segment is complete when every step of the unit's
grid is a time stamp of the record, so a record on a finer step than the unit is read at the unit's steps, and a
record on a coarser one yields no complete segment.
"""

from __future__ import annotations

import functools
import math
import numbers
from collections.abc import Mapping
from dataclasses import dataclass, field, replace
from types import MappingProxyType

import numpy
import pandas

from multidriver_swg.pairs import pair_side
from multidriver_swg.run_configuration import seed_propagation
from multidriver_swg.run_configuration.routes import RouteEntry
from multidriver_swg.timeseries_synthesis import forms
from multidriver_swg.timeseries_synthesis.admission import LEGACY_TIDE_ROUTE, SCENARIO_DECISION, TIDE_DECISION
from multidriver_swg.timeseries_synthesis.decisions import DECISIONS, Decision, RouteDeclaration
from multidriver_swg.timeseries_synthesis.outcomes import OutcomeError, TideFailure, TideOffset, ensure_outcome
from multidriver_swg.timeseries_synthesis.scenario import SCENARIO_DECISION_RECORD

__all__ = [
    "DECOMPOSED_WINDOW",
    "MONTH_MATCHED_ANY_YEAR",
    "TIDE_DECISION_RECORD",
    "TIDE_POOL_EMPTY",
    "StormTide",
    "TideError",
    "TideRecord",
    "TideResolution",
    "TideRoute",
    "TideUnit",
    "TideWindow",
    "compose_tide",
    "decomposed_window",
    "legacy_recent_years",
    "month_matched_any_year",
    "reached_inputs",
    "resolve_window",
    "tide_generator",
]

LEGACY_RECENT_YEARS = LEGACY_TIDE_ROUTE
MONTH_MATCHED_ANY_YEAR = "month_matched_any_year"
DECOMPOSED_WINDOW = "decomposed_window"
TIDE_POOL_EMPTY = "tide_pool_empty"
TIDE_RULE = "timeseries_synthesis.tide"
MSL_APPLIED = "applied"
MSL_NOT_SEPARATED = "not_separated"

_HOUR = pandas.Timedelta(1, unit="h")
_ZERO = pandas.Timedelta(0, unit="ns")
_MICROSECOND_NS = 1_000
_OFFSET_TOLERANCE_HOURS = 1e-6


class TideError(ValueError):
    """A tide unit, record, route or composition the module refuses; `decision` and `field` name what was refused."""

    def __init__(self, decision: str, field: str, message: str) -> None:
        super().__init__(f"decision {decision!r}, field {field!r}: {message}")
        self.decision = decision
        self.field = field


def _tide_error(field: str, message: str) -> TideError:
    return TideError(TIDE_DECISION, field, message)


def tide_generator(seed: int, wildcards: Mapping[str, str]):
    """Return the drawing object's generator and the origin that reproduces its stream, built by the run's seed interface."""
    return seed_propagation.seeded_generator(seed, TIDE_RULE, wildcards)


def _as_ns(index: pandas.DatetimeIndex) -> numpy.ndarray:
    """The index as int64 nanoseconds since the epoch, whatever resolution the index holds."""
    return numpy.asarray(index.to_numpy(dtype="datetime64[ns]")).astype(numpy.int64)


def _timestamp(ns: int) -> pandas.Timestamp:
    return pandas.Timestamp(numpy.datetime64(int(ns), "ns"))


def _check_series(series: object, field: str) -> pandas.Series:
    if not isinstance(series, pandas.Series):
        raise _tide_error(field, f"{field} is {type(series).__name__}: it is a pandas Series")
    index = series.index
    if not isinstance(index, pandas.DatetimeIndex) or index.tz is not None:
        raise _tide_error(field, f"{field} is indexed by {type(index).__name__}: it is a time-zone-naive DatetimeIndex")
    if len(index) == 0 or not index.is_monotonic_increasing or not index.is_unique:
        raise _tide_error(field, f"{field} holds no rows, or its time stamps are not strictly increasing")
    return series.astype(float)


@dataclass(frozen=True, eq=False)
class TideRecord:
    """The observed predicted-tide record the routes draw segments from, and optionally the separated NTR beside it.

    Both series are indexed by strictly increasing, time-zone-naive time stamps; a missing step is a missing row or a
    missing value. `ntr` is read only by `decomposed_window` and is on the same time stamps as `tide`.
    """

    tide: pandas.Series
    ntr: pandas.Series | None = None

    def __post_init__(self) -> None:
        """Refuse a series that is not a strictly increasing time-indexed series, and an NTR on other time stamps."""
        object.__setattr__(self, "tide", _check_series(self.tide, "tide"))
        if self.ntr is not None:
            ntr = _check_series(self.ntr, "ntr")
            if not ntr.index.equals(self.tide.index):
                raise _tide_error("ntr", "the NTR is on the time stamps of the tide")
            object.__setattr__(self, "ntr", ntr)

    @functools.cached_property
    def index_ns(self) -> numpy.ndarray:
        """The record's time stamps as int64 nanoseconds."""
        return _as_ns(self.tide.index)

    @functools.cached_property
    def years(self) -> tuple[int, ...]:
        """The calendar years the record holds a step in, ascending."""
        return tuple(int(year) for year in numpy.unique(self.tide.index.year))

    @functools.cached_property
    def annual_means(self) -> Mapping[int, float]:
        """The mean predicted tide of each calendar year of the record, over the steps that hold a value."""
        means = self.tide.groupby(self.tide.index.year).mean()
        return MappingProxyType({int(year): float(mean) for year, mean in means.items()})

    @functools.cached_property
    def _tide_values(self) -> numpy.ndarray:
        return self.tide.to_numpy(dtype=float)

    @functools.cached_property
    def _ntr_values(self) -> numpy.ndarray | None:
        return None if self.ntr is None else self.ntr.to_numpy(dtype=float)

    @property
    def origin(self) -> pandas.Timestamp:
        """The first time stamp of the record, from which an offset is counted."""
        return pandas.Timestamp(self.tide.index[0])

    def segment_positions(self, start_ns: int, count: int, step_ns: int, with_ntr: bool) -> numpy.ndarray | None:
        """Return the row of every step of the grid from `start_ns`, or None if any step is absent or holds no value."""
        grid = start_ns + numpy.arange(count, dtype=numpy.int64) * step_ns
        rows = self.index_ns.searchsorted(grid)
        if rows[-1] >= self.index_ns.size or not numpy.array_equal(self.index_ns[rows], grid):
            return None
        if numpy.isnan(self._tide_values[rows]).any():
            return None
        if with_ntr and numpy.isnan(self._ntr_values[rows]).any():
            return None
        return rows


@dataclass(frozen=True)
class TideUnit:
    """The segment a tide is resolved for: its length, its step and, for a donor event, where the event starts.

    `start` is the donor event's first time stamp, whose calendar date and time of day the donor-anchored routes carry
    to another year; it is None for a conventional entry, which has no donor. `length` is a whole number of steps.
    """

    length: pandas.Timedelta
    step: pandas.Timedelta
    start: pandas.Timestamp | None = None

    def __post_init__(self) -> None:
        """Refuse a nonpositive step or length, a length that is not whole steps, and a start that is not a naive time stamp."""
        if not isinstance(self.step, pandas.Timedelta) or self.step <= _ZERO:
            raise _tide_error("step", f"step {self.step!r} is a positive Timedelta")
        if not isinstance(self.length, pandas.Timedelta) or self.length <= _ZERO:
            raise _tide_error("length", f"length {self.length!r} is a positive Timedelta")
        if self.length % self.step != _ZERO:
            raise _tide_error("length", f"length {self.length} is not a whole number of steps of {self.step}")
        if self.start is not None and (not isinstance(self.start, pandas.Timestamp) or self.start.tzinfo is not None):
            raise _tide_error("start", f"start {self.start!r} is a time-zone-naive Timestamp")

    @classmethod
    def on_index(cls, index: pandas.Index, start: pandas.Timestamp, end: pandas.Timestamp) -> TideUnit:
        """The unit of a donor event whose series sits on `index`: the modal step of the index, and the span from `start` to `end`."""
        step = pandas.Series(index.diff()).mode().iloc[0]
        return cls(length=end - start, step=step, start=start)

    @property
    def count(self) -> int:
        """The number of steps of the segment, both ends included."""
        return int(self.length // self.step) + 1


@dataclass(frozen=True, eq=False)
class TideWindow:
    """One resolved tide segment: where it starts, the steps it holds, and, for a legacy draw, the shift and year that placed it.

    `start_offset` is the one recorded outcome, in hours from the record's first step. `tide` (and `ntr`, when the
    route reads it) are the segment's values on the record's own time stamps; `tide_on` puts the tide on another index.
    """

    route: str
    start_offset: float
    start: pandas.Timestamp
    length: pandas.Timedelta
    step: pandas.Timedelta
    record: TideRecord
    rows: numpy.ndarray
    reads_ntr: bool
    shift: pandas.Timedelta | None = None
    source_year: int | None = None

    @property
    def tide(self) -> pandas.Series:
        """The segment's predicted tide on the record's time stamps."""
        return self.record.tide.iloc[self.rows]

    @property
    def ntr(self) -> pandas.Series | None:
        """The segment's separated NTR when the route reads it, else None."""
        return self.record.ntr.iloc[self.rows] if self.reads_ntr and self.record.ntr is not None else None

    def tide_on(self, index: pandas.Index) -> pandas.Series:
        """The segment's tide with `index` as its index, one step for one step; refuse an index of another length."""
        if len(index) != len(self.rows):
            raise _tide_error("index", f"the window holds {len(self.rows)} steps and the index {len(index)}")
        tide = self.tide
        return pandas.Series(tide.to_numpy(), index=index, name=tide.name)


@dataclass(frozen=True)
class TideResolution:
    """The result of resolving a window: the window or None, the outcome that records it, the reason on failure, and the diagnostic.

    `outcome` is a `TideOffset` for a window and a `TideFailure` for `tide_pool_empty`. `annual_mean_tide` maps each year
    a candidate segment was taken from to that year's mean predicted tide; no segment is refused on it.
    """

    window: TideWindow | None
    outcome: TideOffset | TideFailure
    reason: str | None
    annual_mean_tide: Mapping[int, float]

    @property
    def ok(self) -> bool:
        """Whether a complete segment was found."""
        return self.window is not None


@dataclass(frozen=True, eq=False)
class TideRoute:
    """A selected route bound to the record it reads and the generator it draws with.

    `parameters` are the route's declared parameters, supplied in full and checked against the decision. `generator` is
    the one seeded generator of this drawing object, and may be None only for a resolution that replays an outcome.
    """

    name: str
    record: TideRecord
    parameters: Mapping[str, object] = field(default_factory=dict)
    generator: numpy.random.Generator | None = None

    def __post_init__(self) -> None:
        """Refuse an unregistered route, an omitted, extra or mistyped parameter, and a record that is not a `TideRecord`."""
        if not isinstance(self.record, TideRecord):
            raise _tide_error("record", f"record is {type(self.record).__name__}: it is a TideRecord")
        selection = DECISIONS.select(TIDE_DECISION, self.name, self.parameters)
        object.__setattr__(self, "parameters", selection.parameters)


def _hours(delta: pandas.Timedelta) -> float:
    return float(delta / _HOUR)


def _offset_start_ns(record: TideRecord, hours: float, field: str) -> int:
    """The start a recorded offset names, snapped to the microsecond so a float of hours lands back on its time stamp.

    An offset beyond the range of representable time stamps is refused as an outcome naming `field`.
    """
    try:
        delta = pandas.Timedelta(float(hours), unit="h").round("us")
        start_ns = int(record.index_ns[0]) + int(delta.value)
    except (OverflowError, ValueError) as error:  # OutOfBoundsTimedelta is a ValueError
        raise OutcomeError(
            TIDE_DECISION, field, f"offset {hours!r} h is beyond the representable range of time"
        ) from error
    if not pandas.Timestamp.min.value <= start_ns <= pandas.Timestamp.max.value:
        raise OutcomeError(TIDE_DECISION, field, f"offset {hours!r} h is beyond the representable range of time")
    return start_ns


def _same_calendar(start: pandas.Timestamp, year: int) -> pandas.Timestamp | None:
    """The donor's calendar date and time of day in `year`, or None when that date does not exist there."""
    try:
        return start.replace(year=int(year))
    except ValueError:
        return None


def _positive_int(value: object, field: str) -> int:
    if isinstance(value, bool) or not isinstance(value, numbers.Integral) or value < 1:
        raise _tide_error(field, f"{value!r} is a positive integer")
    return int(value)


def _non_negative_finite(value: object, field: str) -> float:
    if isinstance(value, bool) or not isinstance(value, numbers.Real) or not math.isfinite(value) or value < 0:
        raise _tide_error(field, f"{value!r} is a finite number of hours, zero or more")
    return float(value)


def _require_start(unit: TideUnit, route: str) -> pandas.Timestamp:
    if unit.start is None:
        raise _tide_error(
            "start", f"route {route!r} carries the donor's calendar date, and the unit has no donor start"
        )
    return unit.start


def _refuse_month(month: int | None, route: str) -> None:
    if month is not None:
        raise _tide_error(
            "month", f"route {route!r} reads the donor's calendar date and takes no month; {month!r} was supplied"
        )


def _month_rows(record: TideRecord, month: int) -> numpy.ndarray:
    """The rows of every step of the record whose calendar month is `month`."""
    return numpy.flatnonzero(record.tide.index.month.to_numpy() == month)


def _window_rows(record: TideRecord, start: pandas.Timestamp, window_hours: float) -> numpy.ndarray:
    """The rows within half the window either side of the donor's date and time of day, in each year of the record."""
    half = pandas.Timedelta(window_hours / 2, unit="h").round("us")
    spans = []
    for year in record.years:
        anchor = _same_calendar(start, year)
        if anchor is None:
            continue
        low = int(record.index_ns.searchsorted((anchor - half).value, side="left"))
        high = int(record.index_ns.searchsorted((anchor + half).value, side="right"))
        spans.append(numpy.arange(low, high))
    return numpy.unique(numpy.concatenate(spans)) if spans else numpy.empty(0, dtype=numpy.int64)


def _draw_segment(
    unit: TideUnit,
    record: TideRecord,
    generator: numpy.random.Generator,
    route: str,
    starts_ns: numpy.ndarray,
    years: numpy.ndarray,
    *,
    with_ntr: bool,
    shift: pandas.Timedelta | None = None,
) -> TideResolution:
    """Draw candidate starts from the pool without replacement until one gives a complete segment, or the pool is empty."""
    starts = starts_ns.copy()
    candidate_years = years.copy()
    step_ns, count = int(unit.step.value), unit.count
    rejected: list[float] = []
    tried: list[int] = []
    size = starts.size
    while size:
        pick = int(generator.integers(size))
        start_ns, year = int(starts[pick]), int(candidate_years[pick])
        size -= 1
        starts[pick], candidate_years[pick] = starts[size], candidate_years[size]
        if year not in tried:
            tried.append(year)
        rows = record.segment_positions(start_ns, count, step_ns, with_ntr)
        if rows is None:
            rejected.append(_hours(_timestamp(start_ns) - record.origin))
            continue
        offset = _hours(_timestamp(start_ns) - record.origin)
        window = TideWindow(
            route=route,
            start_offset=offset,
            start=_timestamp(start_ns),
            length=unit.length,
            step=unit.step,
            record=record,
            rows=rows,
            reads_ntr=with_ntr,
            shift=shift,
            source_year=year,
        )
        return TideResolution(window, TideOffset(offset), None, _diagnostic(record, tried))
    return TideResolution(None, TideFailure(tuple(rejected)), TIDE_POOL_EMPTY, _diagnostic(record, tried))


def _diagnostic(record: TideRecord, years: list[int]) -> Mapping[int, float]:
    return MappingProxyType({year: record.annual_means[year] for year in years})


@pair_side(pair="timeseries-synthesis.legacy_recent_years", side="pre_refactor")
def legacy_recent_years(
    unit: TideUnit,
    record: TideRecord,
    generator: numpy.random.Generator,
    month: int | None,
    recent_years: int,
    shift_window_hours: float,
) -> TideResolution:
    """Resolve a tide segment as the legacy draw does: the donor's date in a recent year, shifted once, redrawing the year.

    The pool is the `recent_years` most recent calendar years of the record before its last year; the shift is drawn
    once, uniform on the window of `shift_window_hours` centred on zero and rounded to the unit's step; each year is
    then drawn in turn without replacement until the segment from the donor's calendar date plus the shift is
    complete. A year in which the donor's date does not exist is not in the pool. The route reads no mean-sea-level
    term and takes no `month`.
    """
    _refuse_month(month, LEGACY_RECENT_YEARS)
    start = _require_start(unit, LEGACY_RECENT_YEARS)
    recent = _positive_int(recent_years, "recent_years")
    half_window = _non_negative_finite(shift_window_hours, "shift_window_hours") / 2
    pool_years = record.years[-(recent + 1) : -1]
    shift = pandas.Timedelta(float(generator.uniform(-half_window, half_window)), unit="h").round(unit.step)
    anchors = [(year, _same_calendar(start, year)) for year in pool_years]
    present = [(year, anchor) for year, anchor in anchors if anchor is not None]
    starts = numpy.array([(anchor + shift).value for _, anchor in present], dtype=numpy.int64)
    years = numpy.array([year for year, _ in present], dtype=numpy.int64)
    return _draw_segment(unit, record, generator, LEGACY_RECENT_YEARS, starts, years, with_ntr=False, shift=shift)


@pair_side(pair="timeseries-synthesis.legacy_recent_years", side="current")
def month_matched_any_year(
    unit: TideUnit,
    record: TideRecord,
    generator: numpy.random.Generator,
    month: int | None,
) -> TideResolution:
    """Resolve a tide segment whose first step falls in a calendar month, in any year of the record.

    The month is `month` when one is configured (a conventional entry), else the month of the donor event's start. The
    pool is every step of the record in that month; a start is drawn without replacement until the segment from it
    is complete. The route reads only the predicted tide.
    """
    if month is None:
        month = _require_start(unit, MONTH_MATCHED_ANY_YEAR).month
    elif isinstance(month, bool) or not isinstance(month, numbers.Integral) or not 1 <= month <= 12:
        raise _tide_error("month", f"month {month!r} is a calendar month from 1 to 12")
    rows = _month_rows(record, int(month))
    years = record.tide.index.year.to_numpy()[rows].astype(numpy.int64)
    return _draw_segment(unit, record, generator, MONTH_MATCHED_ANY_YEAR, record.index_ns[rows], years, with_ntr=False)


def decomposed_window(
    unit: TideUnit,
    record: TideRecord,
    generator: numpy.random.Generator,
    month: int | None,
    window_hours: float,
) -> TideResolution:
    """Resolve a tide and NTR segment from one start within `window_hours` around the donor's calendar date, in any year.

    The pool is every step of the record within half the window either side of the donor's date and time of day in
    each year of the record; a start is drawn without replacement until both the tide and the NTR are complete from
    it. The record must carry the NTR, and the route takes no `month`.
    """
    _refuse_month(month, DECOMPOSED_WINDOW)
    start = _require_start(unit, DECOMPOSED_WINDOW)
    if record.ntr is None:
        raise _tide_error("ntr", f"route {DECOMPOSED_WINDOW!r} co-reads the NTR, and the record carries none")
    rows = _window_rows(record, start, _non_negative_finite(window_hours, "window_hours"))
    years = record.tide.index.year.to_numpy()[rows].astype(numpy.int64)
    return _draw_segment(unit, record, generator, DECOMPOSED_WINDOW, record.index_ns[rows], years, with_ntr=True)


_ROUTE_FUNCTIONS = {
    LEGACY_RECENT_YEARS: legacy_recent_years,
    MONTH_MATCHED_ANY_YEAR: month_matched_any_year,
    DECOMPOSED_WINDOW: decomposed_window,
}


def resolve_window(
    unit: TideUnit,
    route: TideRoute,
    outcome: TideOffset | TideFailure | None = None,
    requested_extent: pandas.Timedelta | None = None,
    month: int | None = None,
) -> TideResolution:
    """Resolve the tide window of `unit` under `route`: draw it, or replay `outcome` and draw nothing.

    An absent outcome draws with the route's generator. A `TideOffset` is validated for coverage of the unit's segment
    length in the record and used as the window. A `TideFailure` is replayed: each recorded rejected offset must still
    give an incomplete segment, and the pool must be exactly the recorded offsets, else the replay is refused. A typed
    failure is never read as absent. `requested_extent` replaces the unit's length for this resolution, and `month` is
    the configured month of a conventional entry.
    """
    ensure_outcome(outcome, TIDE_DECISION, (TideOffset, TideFailure))
    if requested_extent is not None:
        unit = replace(unit, length=requested_extent)
    if outcome is None:
        if route.generator is None:
            raise _tide_error("generator", "a draw needs the route's seeded generator, and none was supplied")
        return _ROUTE_FUNCTIONS[route.name](unit, route.record, route.generator, month, **route.parameters)
    if isinstance(outcome, TideOffset):
        return _replay_offset(unit, route, outcome)
    return _replay_failure(unit, route, outcome, month)


def _require_ntr(route: TideRoute) -> None:
    """Refuse a route that co-reads the NTR bound to a record that carries none, as the draw path does."""
    if route.name == DECOMPOSED_WINDOW and route.record.ntr is None:
        raise _tide_error("ntr", f"route {DECOMPOSED_WINDOW!r} co-reads the NTR, and the record carries none")


def _replay_offset(unit: TideUnit, route: TideRoute, outcome: TideOffset) -> TideResolution:
    _require_ntr(route)
    record = route.record
    start_ns = _offset_start_ns(record, outcome.start_offset, "start_offset")
    with_ntr = route.name == DECOMPOSED_WINDOW
    rows = record.segment_positions(start_ns, unit.count, int(unit.step.value), with_ntr)
    if rows is None:
        raise OutcomeError(
            TIDE_DECISION,
            "start_offset",
            f"offset {outcome.start_offset!r} h does not cover the unit's segment of {unit.count} steps of "
            f"{unit.step}: a step is absent from the record or holds no value",
        )
    start = _timestamp(start_ns)
    window = TideWindow(
        route=route.name,
        start_offset=float(outcome.start_offset),
        start=start,
        length=unit.length,
        step=unit.step,
        record=record,
        rows=rows,
        reads_ntr=with_ntr,
        source_year=start.year,
    )
    return TideResolution(window, outcome, None, _diagnostic(record, [start.year]))


def _replay_failure(unit: TideUnit, route: TideRoute, outcome: TideFailure, month: int | None) -> TideResolution:
    _require_ntr(route)
    record = route.record
    with_ntr = route.name == DECOMPOSED_WINDOW
    recorded = numpy.array(
        [_offset_start_ns(record, hours, "rejected_offsets") for hours in outcome.rejected_offsets], dtype=numpy.int64
    )
    step_ns = int(unit.step.value)
    for hours, start_ns in zip(outcome.rejected_offsets, recorded, strict=True):
        if record.segment_positions(int(start_ns), unit.count, step_ns, with_ntr) is not None:
            raise OutcomeError(
                TIDE_DECISION,
                "rejected_offsets",
                f"the recorded rejected offset {hours!r} h now gives a complete segment: the pool is not the one the "
                "failure recorded",
            )
    pool = _failure_pool(unit, route, month, recorded)
    if pool is None or not numpy.array_equal(_microseconds(numpy.sort(recorded)), _microseconds(numpy.sort(pool))):
        held = 0 if pool is None else pool.size
        raise OutcomeError(
            TIDE_DECISION,
            "rejected_offsets",
            f"the pool of route {route.name!r} now holds {held} starts and the failure recorded {recorded.size}: "
            "a pool that differs from the recorded one is refused as a mismatch",
        )
    years = sorted({_timestamp(int(ns)).year for ns in recorded})
    return TideResolution(
        None, outcome, TIDE_POOL_EMPTY, _diagnostic(record, [y for y in years if y in record.annual_means])
    )


def _microseconds(starts_ns: numpy.ndarray) -> numpy.ndarray:
    return (starts_ns + _MICROSECOND_NS // 2) // _MICROSECOND_NS


def _failure_pool(unit: TideUnit, route: TideRoute, month: int | None, recorded: numpy.ndarray) -> numpy.ndarray | None:
    """The starts the route's pool holds now, as a failure replay compares them with the recorded rejected starts."""
    record = route.record
    if route.name == MONTH_MATCHED_ANY_YEAR:
        if month is None:
            month = _require_start(unit, MONTH_MATCHED_ANY_YEAR).month
        return record.index_ns[_month_rows(record, int(month))]
    start = _require_start(unit, route.name)
    if route.name == DECOMPOSED_WINDOW:
        return record.index_ns[_window_rows(record, start, float(route.parameters["window_hours"]))]
    recent = int(route.parameters["recent_years"])
    anchors = [_same_calendar(start, year) for year in record.years[-(recent + 1) : -1]]
    bases = numpy.array([anchor.value for anchor in anchors if anchor is not None], dtype=numpy.int64)
    if bases.size != recorded.size:
        return None
    if bases.size == 0:
        return bases
    ordered = numpy.sort(recorded)
    shifts = ordered - bases
    if numpy.any(numpy.abs(shifts - shifts[0]) > _MICROSECOND_NS):
        return None
    return bases + shifts[0]


@dataclass(frozen=True)
class StormTide:
    """The composed storm tide and what the composition says of the mean-sea-level term.

    `msl_term_status` is `applied` when a separated NTR and a term were summed, and `not_separated` when the legacy
    sum of tide and raw NTR left the term out; it is metadata, never a forcing variable.
    """

    series: pandas.Series
    msl_term_status: str


def compose_tide(
    window: TideWindow, ntr: pandas.Series | None, msl_term: float | None, name: str = "storm_tide"
) -> StormTide:
    """Compose the storm tide of a window at every step under the sum rule of its route family.

    A window of a current route (`month_matched_any_year`, `decomposed_window`) needs a term: the NTR is the separated
    one and the sum is tide + separated NTR + term. A window of `legacy_recent_years` takes `msl_term=None`: the sum is
    tide + raw NTR and the term's status is `not_separated`. The other pairing is refused naming `msl_term`, as is a
    term that is not finite. A route that reads the NTR with the window (`decomposed_window`) supplies none here, and
    every other route needs one of the same length as the window, which sets the index of the result.
    """
    legacy = window.route == LEGACY_RECENT_YEARS
    if legacy and msl_term is not None:
        raise _tide_error("msl_term", f"route {LEGACY_RECENT_YEARS!r} composes tide and raw NTR and adds no term")
    if not legacy and msl_term is None:
        raise _tide_error(
            "msl_term",
            f"route {window.route!r} composes tide, separated NTR and a mean-sea-level term, and no term was supplied",
        )
    if window.reads_ntr:
        if ntr is not None:
            raise _tide_error("ntr", f"route {window.route!r} carries the window's NTR, and a second NTR was supplied")
        ntr = window.ntr
    elif ntr is None:
        raise _tide_error("ntr", f"route {window.route!r} takes no NTR from its window, and none was supplied")
    if len(ntr) != len(window.rows):
        raise _tide_error("ntr", f"the window holds {len(window.rows)} steps and the NTR {len(ntr)}")
    total = window.tide.to_numpy(dtype=float) + ntr.to_numpy(dtype=float)
    status = MSL_NOT_SEPARATED
    if msl_term is not None:
        if isinstance(msl_term, bool) or not isinstance(msl_term, numbers.Real) or not math.isfinite(msl_term):
            raise _tide_error("msl_term", f"term {msl_term!r} is not a finite number")
        total = total + float(msl_term)
        status = MSL_APPLIED
    return StormTide(pandas.Series(total, index=ntr.index, name=name), status)


def reached_inputs(form: str, arm: str, routes: Mapping[str, str]) -> tuple[str, ...]:
    """The inputs of the form's `arm` that the selected tide and scenario routes read, in the order the form lists them.

    `routes` maps a decision name (`tide`, `sea_level_scenario`) to the route selected for it. Every tide route reads the
    predicted tide and `decomposed_window` also the observed residual series; a scenario route reads the observed
    baseline and the scenario source, whichever of the two the arm lists. An input the arm does not list is not
    reached: `decomposed_window` needs the residual series and is refused for an arm that lists none, which is the
    conventional rainfall-target arm. A route selected for a decision the arm does not publish a variable of (a tide
    for an arm with no tide, a scenario for an arm with no mean-sea-level term) is refused.
    """
    row = forms.form(form)
    listed = forms.slice(form, "tide_composition")["reached_inputs"]
    if arm not in listed:
        raise forms.FormError(form, f"arm {arm!r} is not one of {sorted(listed)}")
    reads: set[str] = set()
    tide_route = routes.get(TIDE_DECISION)
    if tide_route is not None:
        if not (row.publishes(forms.PREDICTED_TIDE_INPUT, arm) or row.publishes("tide", arm)):
            raise _tide_error(
                "route", f"form {form!r} arm {arm!r} publishes no tide, and route {tide_route!r} was selected"
            )
        if tide_route not in _ROUTE_FUNCTIONS:
            raise _tide_error(
                "route",
                f"{tide_route!r} is not a registered route; the registered routes are {sorted(_ROUTE_FUNCTIONS)}",
            )
        reads.add(forms.PREDICTED_TIDE_INPUT)
        if tide_route == DECOMPOSED_WINDOW:
            if forms.OBSERVED_RESIDUAL_INPUT not in listed[arm]:
                raise _tide_error(
                    "route",
                    f"route {DECOMPOSED_WINDOW!r} reads the observed residual series, which form {form!r} arm {arm!r} "
                    "does not list: the route is inapplicable to the arm",
                )
            reads.add(forms.OBSERVED_RESIDUAL_INPUT)
    scenario_route = routes.get(SCENARIO_DECISION)
    if scenario_route is not None:
        if scenario_route not in {route.name for route in SCENARIO_DECISION_RECORD.routes}:
            raise _tide_error(
                "route",
                f"{scenario_route!r} is not a registered scenario route; the registered routes are "
                f"{[route.name for route in SCENARIO_DECISION_RECORD.routes]}",
            )
        if not row.publishes(forms.MEAN_SEA_LEVEL_TERM, arm):
            raise _tide_error(
                "route",
                f"form {form!r} arm {arm!r} publishes no mean-sea-level term, and scenario "
                f"{routes[SCENARIO_DECISION]!r} was selected",
            )
        reads.update((forms.OBSERVED_BASELINE_INPUT, forms.SCENARIO_SOURCE_INPUT))
    return tuple(name for name in listed[arm] if name in reads)


TIDE_DECISION_RECORD = DECISIONS.register(
    Decision(
        name=TIDE_DECISION,
        routes=(
            RouteDeclaration(
                entry=RouteEntry(
                    TIDE_DECISION,
                    LEGACY_RECENT_YEARS,
                    legacy_recent_years,
                    (
                        "The route takes the tide from the most recent years of the record before its last year and adds no "
                        "mean-sea-level term, so each event carries the mean sea level of the year its tide was taken from.",
                    ),
                ),
                outcome_type=TideOffset,
                parameters={"recent_years": int, "shift_window_hours": float},
                applicability="a donor event; the form composes tide and raw NTR with the term's status as metadata",
            ),
            RouteDeclaration(
                entry=RouteEntry(TIDE_DECISION, MONTH_MATCHED_ANY_YEAR, month_matched_any_year),
                outcome_type=TideOffset,
                applicability="a donor event (its month) or a conventional entry (its configured month)",
            ),
            RouteDeclaration(
                entry=RouteEntry(TIDE_DECISION, DECOMPOSED_WINDOW, decomposed_window),
                outcome_type=TideOffset,
                parameters={"window_hours": float},
                applicability="a donor event whose form carries an observed residual series; not the conventional rainfall-target arm",
            ),
        ),
    )
)
