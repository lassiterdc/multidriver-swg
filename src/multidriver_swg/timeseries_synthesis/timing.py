"""Relative timing of rain and NTR: the lag methods and their sequence, the lag-measurement and truncation decisions, and the checks that run before any draw.

Three decisions are registered with `DECISIONS` when this module is imported:

- `lag_supply`, with the one route `ordered_lag_methods` whose setting is the ordered list of lag-method names. Each
  method in `LAG_METHODS` states its applicability by case and its own known issues; the first method that applies to a
  unit supplies its lag, and nothing the list does not name is tried;
- `lag_measurement`, with the routes `instantaneous_peak` and `moving_window_peak` (a window of a configured number of
  hours): the definition of a series' peak time that the donor-event methods and the lag supports are read under;
- `lag_truncation`, with the routes `no_truncation` and `truncate_to_observed_support`.

Two sign rules are kept apart. A carried delay statistic keeps the sign convention its artifact declares: the NTR series
is shifted until the delay, read under that convention, equals the target (`lag_of_carried_delay`,
`shift_for_carried_delay`), no lag method is consulted, and no carried delay is refused on its sign. Every lag a lag
method places or measures is the NTR-peak time minus the rain-peak time in hours, positive when the NTR peak follows.

`supply_lag` returns the lag of a unit, the method that supplied it, its tag and the methods it passed over. Applicability
is read along the ordered prefix up to the first method that applies, so a method after it is not evaluated and the
evidence it reads is not touched. A donor-event method on a peak that was evaluated and found absent does not apply and
the sequence goes on; a peak definition that was never evaluated for the event, at a method the prefix reaches, is
unavailable evidence and is refused. A draw method draws only after applicability is settled, through the generator the
caller holds, and `lag_outcome` states the draw as the replayable `LagDraw`. Given an outcome, `supply_lag` draws
nothing: a `LagToken` is re-derived from its named event, pair or setting and a `LagDraw` is validated against the
reached supports, and a token naming any method but the first applicable one is refused.

`lag_contributions` adds this module's checks to a preflight: every method named is registered, every reached
support entry is supplied and declares what the run selected, and every unit that can reach a lag call is covered. No
lag is converted, and no lag bound is configured or read.

Not established: that the supplied peaks were measured under the peak definition they are keyed by, or that a lag a
method supplies is physically plausible; a method supplies what its evidence says.
"""

from __future__ import annotations

import math
import numbers
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass
from typing import TYPE_CHECKING, NamedTuple

import numpy

from multidriver_swg.run_configuration.routes import KnownIssueReport, RouteEntry, known_issue_report
from multidriver_swg.timeseries_synthesis import forms
from multidriver_swg.timeseries_synthesis.admission import (
    ContributionRegistry,
    PreflightContext,
    PreflightRefusal,
)
from multidriver_swg.timeseries_synthesis.decisions import (
    DECISIONS,
    Decision,
    DecisionRegistry,
    RouteDeclaration,
    RouteSelectionError,
)
from multidriver_swg.timeseries_synthesis.lag_supports import (
    HOURS,
    FitEntry,
    LagKey,
    LagSupports,
    SampleEntry,
)
from multidriver_swg.timeseries_synthesis.outcomes import (
    EMPIRICAL_LAG_DRAW,
    FITTED_LAG_DRAW,
    LagDraw,
    OutcomeError,
    ensure_outcome,
)

if TYPE_CHECKING:
    from multidriver_swg.run_configuration.main_configuration import ComputeSystemTables

__all__ = [
    "CARRIED_DELAY",
    "LAG_MEASUREMENT_DECISION",
    "LAG_METHODS",
    "LAG_SUPPLY_DECISION",
    "LAG_TRUNCATION_DECISION",
    "NOT_APPLICABLE",
    "SIGN_NTR_MINUS_RAIN",
    "SIGN_RAIN_MINUS_NTR",
    "CarriedDelay",
    "DonorEvent",
    "EventPeaks",
    "LagCase",
    "LagMethod",
    "LagResult",
    "LagSequence",
    "LagToken",
    "LagUnit",
    "LagVector",
    "PassedOver",
    "PatternPair",
    "lag_contributions",
    "lag_known_issue_report",
    "lag_of_carried_delay",
    "lag_outcome",
    "lag_supports_reached",
    "measured_lag",
    "peak_definition_label",
    "peak_time",
    "reached_support_kinds",
    "register_decisions",
    "shift_for_carried_delay",
    "supply_lag",
]

LAG_SUPPLY_DECISION = "lag_supply"
LAG_MEASUREMENT_DECISION = "lag_measurement"
LAG_TRUNCATION_DECISION = "lag_truncation"

ORDERED_LAG_METHODS = "ordered_lag_methods"
INSTANTANEOUS_PEAK = "instantaneous_peak"
MOVING_WINDOW_PEAK = "moving_window_peak"
NO_TRUNCATION = "no_truncation"
OBSERVED_SUPPORT_TRUNCATION = "truncate_to_observed_support"

DONOR_EVENT_PEAK_LAG = "donor_event_peak_lag"
RAIN_DONOR_EVENT_PEAK_LAG = "rain_donor_event_peak_lag"
NTR_DONOR_EVENT_PEAK_LAG = "ntr_donor_event_peak_lag"
CONFIGURED_LAG = "configured_lag"
PAIRED_PATTERN_OFFSET = "paired_pattern_offset"

CARRIED_DELAY = "carried_delay"
NOT_APPLICABLE = "not_applicable"

SIGN_NTR_MINUS_RAIN = "ntr_peak_minus_rain_peak"
SIGN_RAIN_MINUS_NTR = "rain_peak_minus_ntr_peak"

SUPPORT_ARTIFACT = "lag-support file"

Verdict = tuple[bool, float | None, str, str]
"""What one method says of one unit: whether it applies, the lag it gives (None for a draw), its tag, and why it does not apply."""


@dataclass(frozen=True)
class EventPeaks:
    """The rain-peak and NTR-peak times, in hours, one peak definition evaluated for one observed event; None for a peak the evaluation found absent."""

    rain_peak_hours: float | None
    ntr_peak_hours: float | None


@dataclass(frozen=True)
class DonorEvent:
    """An observed event a lag method reads: its identity and the peaks of each peak definition that was evaluated for it.

    `peaks` is keyed by the peak-definition label (`peak_definition_label`). A definition with no key was not
    evaluated for this event, which is different from an evaluation that found a peak absent.
    """

    identity: str
    peaks: Mapping[str, EventPeaks]

    def __post_init__(self) -> None:
        """Refuse a blank identity."""
        if not isinstance(self.identity, str) or not self.identity.strip():
            raise ValueError(f"donor event identity {self.identity!r} is non-empty text")


@dataclass(frozen=True)
class PatternPair:
    """The rain and NTR patterns derived from the same observed events, and the offset in hours (NTR peak minus rain peak) the pairing declares."""

    name: str
    offset_hours: float


@dataclass(frozen=True)
class LagUnit:
    """One unit a lag is supplied for, with the evidence each method may read.

    A unit is shared when one observed event supplies both drivers (`rain_event` and `ntr_event` have one identity)
    and split when the two drivers have different events. `lag_key` is the key of the supplied lag supports and is
    None for a unit with no key. `configured_lag` is the unit's own configured constant, for a conventional entry;
    the sequence's constant serves a unit without one.
    """

    identity: str | int
    lag_key: LagKey | None = None
    rain_event: DonorEvent | None = None
    ntr_event: DonorEvent | None = None
    pattern_pair: PatternPair | None = None
    configured_lag: float | None = None

    @property
    def shared(self) -> bool:
        """Whether one observed event supplies both drivers."""
        return (
            self.rain_event is not None
            and self.ntr_event is not None
            and self.rain_event.identity == self.ntr_event.identity
        )


@dataclass(frozen=True)
class CarriedDelay:
    """A delay statistic a vector carries: its value in hours and the sign convention its artifact declares."""

    value_hours: float
    sign_convention: str

    def __post_init__(self) -> None:
        """Refuse a non-finite delay and a convention that is neither of the two the toolkit's artifacts declare."""
        if isinstance(self.value_hours, bool) or not math.isfinite(self.value_hours):
            raise OutcomeError(LAG_SUPPLY_DECISION, "value_hours", f"{self.value_hours!r} is not a finite delay")
        if self.sign_convention not in (SIGN_NTR_MINUS_RAIN, SIGN_RAIN_MINUS_NTR):
            raise OutcomeError(
                LAG_SUPPLY_DECISION,
                "sign_convention",
                f"{self.sign_convention!r} is not a declared convention; "
                f"it is one of {[SIGN_NTR_MINUS_RAIN, SIGN_RAIN_MINUS_NTR]}",
            )


@dataclass(frozen=True)
class LagVector:
    """What the lag decision reads of a vector: its carried delay, and whether the vector places a lag at all (a rainfall-target or constant-form vector does not)."""

    delay: CarriedDelay | None = None
    places_lag: bool = True

    @property
    def needs_method(self) -> bool:
        """Whether a lag method must be consulted: the vector places a lag and carries no delay."""
        return self.places_lag and self.delay is None


@dataclass(frozen=True)
class LagMethod:
    """One registered lag method: its name, whether it draws, the case it applies to, its known issues, and the function that judges a unit."""

    name: str
    draws: bool
    applicability: str
    known_issues: tuple[str, ...]
    judge: Callable[[LagUnit, LagSequence], Verdict]

    def entry(self) -> RouteEntry:
        """The shared route entry the known-issue report is built from."""
        return RouteEntry(LAG_SUPPLY_DECISION, self.name, self.judge, self.known_issues)


@dataclass(frozen=True)
class LagSequence:
    """A run's lag setting: the ordered methods, the selected peak definition and truncation route, the constant, the supports and the generator.

    `peak_definition` is the label of the selected lag-measurement route. `supports` holds the entries the run
    reached, and `generator` is the one generator a drawing object of the run draws from; a run that replays draws none.
    """

    methods: tuple[str, ...]
    peak_definition: str
    truncation_route: str
    configured_lag: float | None = None
    supports: LagSupports | None = None
    generator: numpy.random.Generator | None = None

    def __post_init__(self) -> None:
        """Refuse an empty or repeating list, an unregistered method name and an unregistered truncation route."""
        methods = tuple(self.methods)
        _refuse_method_names(methods)
        if self.truncation_route not in (NO_TRUNCATION, OBSERVED_SUPPORT_TRUNCATION):
            raise RouteSelectionError(
                LAG_TRUNCATION_DECISION,
                "route",
                f"{self.truncation_route!r} is not a registered route; the routes are "
                f"{[NO_TRUNCATION, OBSERVED_SUPPORT_TRUNCATION]}",
            )
        object.__setattr__(self, "methods", methods)

    @property
    def truncates(self) -> bool:
        """Whether the run truncates a fitted lag to the observed support."""
        return self.truncation_route == OBSERVED_SUPPORT_TRUNCATION


class PassedOver(NamedTuple):
    """A method the sequence tried before the one used, and why it did not apply."""

    method: str
    reason: str


class LagResult(NamedTuple):
    """The lag a unit receives, the method that supplied it, its tag, and the methods passed over; `lag` is None where no lag is placed."""

    lag: float | None
    method: str
    tag: str
    passed_over: tuple[PassedOver, ...]


@dataclass(frozen=True)
class LagToken:
    """The replayable record of a lag no draw produced: the method, the lag and the tag naming its source (event, pair, setting or carried delay)."""

    method: str
    lag: float | None
    tag: str


@dataclass(frozen=True)
class LagCase:
    """A unit and the vector it serves: one input that may reach a lag call."""

    unit: LagUnit
    vector: LagVector


def _hours(value: object, field: str, what: str) -> float:
    """Return `value` as a finite number of hours, refusing a bool, a non-number and a non-finite number naming `field`."""
    if isinstance(value, bool) or not isinstance(value, numbers.Real) or not math.isfinite(value):
        raise RouteSelectionError(LAG_SUPPLY_DECISION, field, f"{what} is {value!r}: a lag is a finite number of hours")
    return float(value)


def _window(window_hours: object) -> float:
    """Return a moving window's length, refusing anything but a positive finite number of hours."""
    if (
        isinstance(window_hours, bool)
        or not isinstance(window_hours, numbers.Real)
        or not math.isfinite(window_hours)
        or window_hours <= 0
    ):
        raise RouteSelectionError(
            LAG_MEASUREMENT_DECISION, "window_hours", f"window {window_hours!r} is a positive finite number of hours"
        )
    return float(window_hours)


def peak_definition_label(route: str, window_hours: float | None = None) -> str:
    """The label a lag measurement is keyed and declared by: the route, and for the moving window its length in hours."""
    if route == INSTANTANEOUS_PEAK:
        return INSTANTANEOUS_PEAK
    if route == MOVING_WINDOW_PEAK:
        if window_hours is None:
            raise RouteSelectionError(LAG_MEASUREMENT_DECISION, "window_hours", f"route {route!r} states its window")
        return f"{MOVING_WINDOW_PEAK}_{_window(window_hours):g}h"
    raise RouteSelectionError(
        LAG_MEASUREMENT_DECISION,
        "route",
        f"{route!r} is not a registered route; the routes are {[INSTANTANEOUS_PEAK, MOVING_WINDOW_PEAK]}",
    )


def peak_time(
    times_hours: Sequence[float], values: Sequence[float], route: str, window_hours: float | None = None
) -> float:
    """The peak time of one series, in hours, on the selected lag-measurement route.

    `instantaneous_peak` is the time of the greatest value. `moving_window_peak` is the centre time of the window of
    `window_hours` with the greatest mean; the window holds a whole number of steps of the uniform grid. Ties give
    the earliest time.
    """
    times = numpy.asarray(times_hours, dtype=float)
    series = numpy.asarray(values, dtype=float)
    if (
        times.ndim != 1
        or times.shape != series.shape
        or times.size == 0
        or not numpy.all(numpy.isfinite(series))
        or not numpy.all(numpy.isfinite(times))
    ):
        raise RouteSelectionError(
            LAG_MEASUREMENT_DECISION, "series", "a series is a non-empty finite sequence on one finite time axis"
        )
    if route == INSTANTANEOUS_PEAK:
        return float(times[int(numpy.argmax(series))])
    peak_definition_label(route, window_hours)
    assert window_hours is not None
    if times.size < 2:
        raise RouteSelectionError(LAG_MEASUREMENT_DECISION, "series", "a moving window needs at least two steps")
    steps = numpy.diff(times)
    step = float(steps[0])
    if not step > 0 or not numpy.allclose(steps, step):
        raise RouteSelectionError(
            LAG_MEASUREMENT_DECISION, "series", "a moving window is read on a uniform, increasing grid"
        )
    count = window_hours / step
    if not (count >= 1 and math.isclose(count, round(count), rel_tol=1e-9)) or round(count) > times.size:
        raise RouteSelectionError(
            LAG_MEASUREMENT_DECISION,
            "window_hours",
            f"{window_hours!r} h is not a whole number of {step:g} h steps within the series",
        )
    count = int(round(count))
    means = numpy.convolve(series, numpy.ones(count) / count, mode="valid")
    first = int(numpy.argmax(means))
    return float(numpy.mean(times[first : first + count]))


def measured_lag(
    rain: tuple[Sequence[float], Sequence[float]],
    ntr: tuple[Sequence[float], Sequence[float]],
    route: str,
    window_hours: float | None = None,
) -> float:
    """The lag of a rain series and an NTR series, each given as (times in hours, values): NTR-peak time minus rain-peak time."""
    return peak_time(*ntr, route, window_hours) - peak_time(*rain, route, window_hours)


def lag_of_carried_delay(delay: CarriedDelay) -> float:
    """The lag, NTR-peak time minus rain-peak time, a carried delay asks for, whichever sign convention it declares."""
    return delay.value_hours if delay.sign_convention == SIGN_NTR_MINUS_RAIN else -delay.value_hours


def shift_for_carried_delay(ntr_peak_hours: float, rain_peak_hours: float, delay: CarriedDelay) -> float:
    """The shift, in hours, to apply to the NTR series so that its peak and the rain peak stand as the carried delay says."""
    return lag_of_carried_delay(delay) - (ntr_peak_hours - rain_peak_hours)


def _event_verdict(event: DonorEvent | None, sequence: LagSequence, which: str) -> Verdict:
    if event is None:
        return False, None, "", f"the unit has no {which} donor event"
    peaks = event.peaks.get(sequence.peak_definition)
    if peaks is None:
        raise RouteSelectionError(
            LAG_MEASUREMENT_DECISION,
            "peak_definition",
            f"event {event.identity!r} has no evaluation of the selected peak definition {sequence.peak_definition!r}; "
            "the evidence is unavailable",
        )
    if peaks.rain_peak_hours is None:
        return False, None, "", f"event {event.identity!r} has no rain peak"
    if peaks.ntr_peak_hours is None:
        return False, None, "", f"event {event.identity!r} has no NTR peak"
    rain = _hours(peaks.rain_peak_hours, "rain_peak_hours", f"the rain peak of event {event.identity!r}")
    ntr = _hours(peaks.ntr_peak_hours, "ntr_peak_hours", f"the NTR peak of event {event.identity!r}")
    return True, ntr - rain, f"observed donor lag: event {event.identity}", ""


def _donor_event(unit: LagUnit, sequence: LagSequence) -> Verdict:
    if not unit.shared:
        return False, None, "", "the unit is not shared: no one event supplies both drivers"
    return _event_verdict(unit.rain_event, sequence, "rain")


def _rain_donor_event(unit: LagUnit, sequence: LagSequence) -> Verdict:
    return _event_verdict(unit.rain_event, sequence, "rain")


def _ntr_donor_event(unit: LagUnit, sequence: LagSequence) -> Verdict:
    if unit.shared:
        return False, None, "", "the unit is shared: its NTR donor event is its rain donor event"
    return _event_verdict(unit.ntr_event, sequence, "NTR")


def _configured(unit: LagUnit, sequence: LagSequence) -> Verdict:
    value = unit.configured_lag if unit.configured_lag is not None else sequence.configured_lag
    if value is None:
        return False, None, "", "no lag is configured"
    return True, _hours(value, "configured_lag", "the configured lag"), "configured value", ""


def _paired(unit: LagUnit, sequence: LagSequence) -> Verdict:
    if unit.pattern_pair is None:
        return False, None, "", "the unit's patterns are not paired"
    offset = _hours(unit.pattern_pair.offset_hours, "offset_hours", f"the offset of pair {unit.pattern_pair.name!r}")
    return True, offset, f"paired pattern offset: pair {unit.pattern_pair.name}", ""


def _key_of(unit: LagUnit) -> LagKey:
    if unit.lag_key is None:
        raise RouteSelectionError(
            LAG_SUPPLY_DECISION, "lag_key", f"unit {unit.identity!r} has no lag key to read a support by"
        )
    return unit.lag_key


def _fitted(unit: LagUnit, sequence: LagSequence) -> Verdict:
    key = _key_of(unit)
    supports = sequence.supports
    fit = None if supports is None else supports.fit(key)
    if fit is None:
        return False, None, "", f"no fit is supplied for lag key {key!r}"
    if sequence.truncates:
        sample = supports.sample(key)
        if sample is None:
            return False, None, "", f"no observed sample is supplied for lag key {key!r}, which the truncation reads"
        if not fit.mass_between(*sample.observed_support) > 0:
            return False, None, "", f"fit {fit.fit_identifier!r} gives no probability to the observed support"
    return True, None, f"fitted draw: fit {fit.fit_identifier}", ""


def _empirical(unit: LagUnit, sequence: LagSequence) -> Verdict:
    key = _key_of(unit)
    sample = None if sequence.supports is None else sequence.supports.sample(key)
    if sample is None:
        return False, None, "", f"no observed sample is supplied for lag key {key!r}"
    return True, None, f"empirical draw: sample {sample.sample_identity}", ""


LAG_METHODS: Mapping[str, LagMethod] = {
    method.name: method
    for method in (
        LagMethod(
            DONOR_EVENT_PEAK_LAG,
            False,
            "a shared unit whose one donor event has both peaks on the selected peak definition",
            (
                "the donor event may lack a rain peak or an NTR peak, in which case the method does not apply",
                "the lag is that of one observed event and carries its measurement noise unchanged",
            ),
            _donor_event,
        ),
        LagMethod(
            RAIN_DONOR_EVENT_PEAK_LAG,
            False,
            "a shared or split unit whose rain donor event has both peaks on the selected peak definition",
            ("the rain donor event may lack an NTR peak, in which case the method does not apply",),
            _rain_donor_event,
        ),
        LagMethod(
            NTR_DONOR_EVENT_PEAK_LAG,
            False,
            "a split unit whose NTR donor event has both peaks on the selected peak definition",
            ("the NTR donor event may lack a rain peak, in which case the method does not apply",),
            _ntr_donor_event,
        ),
        LagMethod(
            FITTED_LAG_DRAW,
            True,
            "every unit whose lag key has a supplied fit, and, under truncation, a supplied sample",
            (
                "a drawn lag is bounded only by the fit's admissible support and any truncation, so an untruncated draw can lie outside the observed lags",
            ),
            _fitted,
        ),
        LagMethod(
            EMPIRICAL_LAG_DRAW,
            True,
            "every unit whose lag key has a supplied observed sample",
            ("only lags already observed are drawn, never one between or beyond them",),
            _empirical,
        ),
        LagMethod(
            CONFIGURED_LAG,
            False,
            "every unit, when a lag is configured",
            ("one constant stands for every unit it serves, whatever the unit's observed lag",),
            _configured,
        ),
        LagMethod(
            PAIRED_PATTERN_OFFSET,
            False,
            "a unit whose rain and NTR patterns derive from the same observed events",
            (
                "applies only under that pairing, and the offset is that of the pattern pair, not of the unit's donor events",
            ),
            _paired,
        ),
    )
}
"""The registered lag methods in the order the toolkit lists them; a run's order is its own."""

_MEASUREMENT_ISSUES = {
    INSTANTANEOUS_PEAK: ("the peak time moves by whole steps with the noise of a single step's value",),
    MOVING_WINDOW_PEAK: ("the peak time is a window centre, so it is placed no finer than the window the run chose",),
}
_TRUNCATION_ISSUES = {
    NO_TRUNCATION: ("a fitted draw can fall outside the lags the observed events show",),
    OBSERVED_SUPPORT_TRUNCATION: (
        "the observed support is the extent of a finite sample and excludes lags the record does not happen to show",
    ),
}


def _refuse_method_names(methods: Sequence[str]) -> None:
    if not methods:
        raise RouteSelectionError(LAG_SUPPLY_DECISION, "methods", "the sequence names at least one method")
    for name in methods:
        if name not in LAG_METHODS:
            raise RouteSelectionError(
                LAG_SUPPLY_DECISION,
                "methods",
                f"{name!r} is not a registered lag method; the registered methods are {list(LAG_METHODS)}",
            )
    if len(set(methods)) != len(methods):
        raise RouteSelectionError(LAG_SUPPLY_DECISION, "methods", f"the sequence {list(methods)} names a method twice")


def _first_applicable(
    unit: LagUnit, sequence: LagSequence
) -> tuple[str | None, float | None, str, tuple[PassedOver, ...]]:
    """The first method of the sequence that applies to `unit`, with its lag and tag, and the methods passed over; reads no evidence past it and draws nothing."""
    passed: list[PassedOver] = []
    for name in sequence.methods:
        applies, lag, tag, reason = LAG_METHODS[name].judge(unit, sequence)
        if applies:
            return name, lag, tag, tuple(passed)
        passed.append(PassedOver(name, reason))
    return None, None, "", tuple(passed)


def supply_lag(
    unit: LagUnit,
    vector: LagVector,
    sequence: LagSequence,
    outcome: LagToken | LagDraw | None = None,
) -> LagResult:
    """Return the lag of `unit` for `vector`: (lag, method, tag, passed over).

    A carried delay is converted by its own convention and consults no method; a vector that places no lag gets
    `NOT_APPLICABLE` and no lag. Any other vector takes the first applicable method of `sequence`, and a unit no
    method covers is refused. A draw method draws through `sequence.generator`; with `outcome` supplied nothing is
    drawn, a token is re-derived and refused if it differs from what the sequence yields, and a draw is validated
    against the reached supports.
    """
    ensure_outcome(outcome, LAG_SUPPLY_DECISION, (LagToken, LagDraw))
    if vector.delay is not None:
        result = LagResult(lag_of_carried_delay(vector.delay), CARRIED_DELAY, "carried delay", ())
        _replay_derived(outcome, result, "a carried delay consults no method")
        return result
    if not vector.places_lag:
        result = LagResult(None, NOT_APPLICABLE, "not applicable", ())
        _replay_derived(outcome, result, "a vector that places no lag consults no method")
        return result
    method, lag, tag, passed = _first_applicable(unit, sequence)
    if method is None:
        raise RouteSelectionError(
            LAG_SUPPLY_DECISION,
            "methods",
            f"unit {unit.identity!r} is covered by none of {list(sequence.methods)}: "
            + "; ".join(f"{p.method}: {p.reason}" for p in passed),
        )
    if outcome is not None and outcome.method != method:
        raise OutcomeError(
            LAG_SUPPLY_DECISION,
            "method",
            f"the outcome names {outcome.method!r}, but the first applicable method for unit {unit.identity!r} is {method!r}",
        )
    if LAG_METHODS[method].draws:
        return LagResult(_draw(unit, sequence, method, outcome), method, tag, passed)
    result = LagResult(lag, method, tag, passed)
    _replay_derived(outcome, result, f"method {method!r} derives its lag from its evidence")
    return result


def _replay_derived(outcome: LagToken | LagDraw | None, result: LagResult, why: str) -> None:
    """Refuse an outcome that is not the token the derived `result` gives; nothing to check when no outcome is supplied."""
    if outcome is None:
        return
    if not isinstance(outcome, LagToken):
        raise OutcomeError(LAG_SUPPLY_DECISION, "outcome", f"{why}, so a draw {outcome!r} cannot be its outcome")
    if outcome.method != result.method:
        raise OutcomeError(
            LAG_SUPPLY_DECISION,
            "method",
            f"the token names {outcome.method!r} and the unit's method is {result.method!r}",
        )
    if outcome.tag != result.tag:
        raise OutcomeError(LAG_SUPPLY_DECISION, "tag", f"the token's tag {outcome.tag!r} is not {result.tag!r}")
    expected = result.lag
    if (expected is None) != (outcome.lag is None) or (
        expected is not None and not math.isclose(outcome.lag, expected, rel_tol=1e-9, abs_tol=1e-12)
    ):
        raise OutcomeError(
            LAG_SUPPLY_DECISION, "value", f"the token's lag {outcome.lag!r} is not the derived {expected!r}"
        )


def _reached_entries(unit: LagUnit, sequence: LagSequence, method: str) -> tuple[SampleEntry | None, FitEntry | None]:
    supports = sequence.supports
    key = _key_of(unit)
    if supports is None:
        return None, None
    if method == EMPIRICAL_LAG_DRAW:
        return supports.sample(key), None
    return (supports.sample(key) if sequence.truncates else None), supports.fit(key)


def _draw(unit: LagUnit, sequence: LagSequence, method: str, outcome: LagToken | LagDraw | None) -> float:
    sample, fit = _reached_entries(unit, sequence, method)
    if outcome is None:
        if sequence.generator is None:
            raise RouteSelectionError(
                LAG_SUPPLY_DECISION, "generator", f"method {method!r} draws and the sequence holds no generator"
            )
        if method == EMPIRICAL_LAG_DRAW:
            assert sample is not None
            return float(sample.values[int(sequence.generator.integers(len(sample.values)))])
        assert fit is not None
        truncation = None if sample is None else sample.observed_support
        return fit.draw(sequence.generator, truncation)
    if not isinstance(outcome, LagDraw):
        raise OutcomeError(
            LAG_SUPPLY_DECISION, "outcome", f"method {method!r} draws, so its outcome is a LagDraw, not {outcome!r}"
        )
    _validate_draw(unit, outcome, sample, fit, method)
    return float(outcome.value)


def _validate_draw(unit: LagUnit, draw: LagDraw, sample: SampleEntry | None, fit: FitEntry | None, method: str) -> None:
    key = _key_of(unit)
    if draw.lag_key != key:
        raise OutcomeError(
            LAG_SUPPLY_DECISION, "lag_key", f"the draw names key {draw.lag_key!r}, the unit's key is {key!r}"
        )
    if method == EMPIRICAL_LAG_DRAW:
        assert sample is not None
        if draw.sample_identity != sample.sample_identity:
            raise OutcomeError(
                LAG_SUPPLY_DECISION,
                "sample_identity",
                f"the draw names sample {draw.sample_identity!r}, the supplied sample is {sample.sample_identity!r}",
            )
        if draw.value not in sample.values:
            raise OutcomeError(
                LAG_SUPPLY_DECISION,
                "value",
                f"{draw.value!r} is not a member of the supplied sample {list(sample.values)}",
            )
        return
    assert fit is not None
    if draw.fit_identifier != fit.fit_identifier:
        raise OutcomeError(
            LAG_SUPPLY_DECISION,
            "fit_identifier",
            f"the draw names fit {draw.fit_identifier!r}, the supplied fit for key {key!r} is {fit.fit_identifier!r}",
        )
    expected_sample = fit.fit_sample_identity if sample is None else sample.sample_identity
    if draw.sample_identity != expected_sample:
        raise OutcomeError(
            LAG_SUPPLY_DECISION,
            "sample_identity",
            f"the draw names sample {draw.sample_identity!r}, the reached entry names {expected_sample!r}",
        )
    low, high = fit.admissible_support()
    if not low <= draw.value <= high:
        raise OutcomeError(
            LAG_SUPPLY_DECISION, "value", f"{draw.value!r} is outside the fit's admissible support [{low}, {high}]"
        )
    if sample is not None:
        low, high = sample.observed_support
        if not low <= draw.value <= high:
            raise OutcomeError(
                LAG_SUPPLY_DECISION, "value", f"{draw.value!r} is outside the observed support [{low}, {high}]"
            )


def lag_outcome(unit: LagUnit, result: LagResult, sequence: LagSequence) -> LagToken | LagDraw:
    """The outcome that replays `result`: a `LagDraw` naming the reached entries' identities for a draw, else a `LagToken`."""
    if result.method in LAG_METHODS and LAG_METHODS[result.method].draws:
        sample, fit = _reached_entries(unit, sequence, result.method)
        if result.lag is None:
            raise OutcomeError(LAG_SUPPLY_DECISION, "value", "a draw result carries its lag")
        if result.method == EMPIRICAL_LAG_DRAW:
            assert sample is not None
            return LagDraw(result.lag, result.method, _key_of(unit), sample.sample_identity, None)
        assert fit is not None
        identity = fit.fit_sample_identity if sample is None else sample.sample_identity
        return LagDraw(result.lag, result.method, _key_of(unit), identity, fit.fit_identifier)
    return LagToken(result.method, result.lag, result.tag)


def reached_support_kinds(methods: Sequence[str], truncation_route: str) -> tuple[bool, bool]:
    """Which support entries a run reaches, as (sample, fit): the sample for `empirical_lag_draw` and, under truncation, for `fitted_lag_draw`; the fit for `fitted_lag_draw`."""
    fitted = FITTED_LAG_DRAW in methods
    empirical = EMPIRICAL_LAG_DRAW in methods
    return empirical or (fitted and truncation_route == OBSERVED_SUPPORT_TRUNCATION), fitted


def lag_supports_reached(tables: ComputeSystemTables) -> bool:
    """Whether the run's configuration reaches either kind of lag-support entry: the predicate of the `timeseries_synthesis` row's reached read of `lag_supports.json`.

    True when either kind of entry is reached (`reached_support_kinds`) under the `lag_supply` methods and the
    `lag_truncation` route the `timeseries_synthesis` table names; false when the run carries no such table or the
    table names no `lag_supply`, so a `configured_lag`-only run reads no lag-support file. A run that names a
    drawing method and no truncation route reads the file whichever route would be chosen, because each drawing
    method reaches an entry under every route.
    """
    configuration = tables.timeseries_synthesis
    if configuration is None or configuration.lag_supply_methods is None:
        return False
    route = next((entry.route for entry in configuration.decisions if entry.decision == LAG_TRUNCATION_DECISION), None)
    return any(reached_support_kinds(configuration.lag_supply_methods, route or ""))


def lag_known_issue_report(methods: Sequence[str], peak_route: str, truncation_route: str) -> KnownIssueReport:
    """Warn once per known issue of every selected method and route, used or not, and return the consolidated report.

    A method the sequence names is selected whether or not any unit reaches it, so its issues are reported for a run
    in which `configured_lag` covers every unit and `fitted_lag_draw` is never reached.
    """
    _refuse_method_names(tuple(methods))
    if peak_route not in _MEASUREMENT_ISSUES:
        raise RouteSelectionError(
            LAG_MEASUREMENT_DECISION,
            "route",
            f"{peak_route!r} is not a registered route; the routes are {list(_MEASUREMENT_ISSUES)}",
        )
    if truncation_route not in _TRUNCATION_ISSUES:
        raise RouteSelectionError(
            LAG_TRUNCATION_DECISION,
            "route",
            f"{truncation_route!r} is not a registered route; the routes are {list(_TRUNCATION_ISSUES)}",
        )
    entries = [
        RouteEntry(LAG_SUPPLY_DECISION, ORDERED_LAG_METHODS, supply_lag, ()),
        *(LAG_METHODS[name].entry() for name in methods),
        RouteEntry(LAG_MEASUREMENT_DECISION, peak_route, peak_time, _MEASUREMENT_ISSUES[peak_route]),
        RouteEntry(LAG_TRUNCATION_DECISION, truncation_route, _truncation_bounds, _TRUNCATION_ISSUES[truncation_route]),
    ]
    return known_issue_report(entries)


def _truncation_bounds(sample: SampleEntry, truncation_route: str) -> tuple[float, float] | None:
    """The bounds a fitted draw is truncated to under `truncation_route`: the observed support, or none."""
    return sample.observed_support if truncation_route == OBSERVED_SUPPORT_TRUNCATION else None


def register_decisions(registry: DecisionRegistry) -> None:
    """Register the three timing decisions with `registry`."""
    registry.register(
        Decision(
            LAG_SUPPLY_DECISION,
            (
                RouteDeclaration(
                    entry=RouteEntry(LAG_SUPPLY_DECISION, ORDERED_LAG_METHODS, supply_lag, ()),
                    outcome_type=LagDraw,
                    parameters={"methods": tuple},
                    applicability="every unit whose vector places a lag and carries no delay; each method states its own case",
                ),
            ),
        )
    )
    registry.register(
        Decision(
            LAG_MEASUREMENT_DECISION,
            (
                RouteDeclaration(
                    entry=RouteEntry(
                        LAG_MEASUREMENT_DECISION, INSTANTANEOUS_PEAK, peak_time, _MEASUREMENT_ISSUES[INSTANTANEOUS_PEAK]
                    ),
                    outcome_type=float,
                    applicability="every series",
                ),
                RouteDeclaration(
                    entry=RouteEntry(
                        LAG_MEASUREMENT_DECISION, MOVING_WINDOW_PEAK, peak_time, _MEASUREMENT_ISSUES[MOVING_WINDOW_PEAK]
                    ),
                    outcome_type=float,
                    parameters={"window_hours": float},
                    applicability="every series on a uniform grid at least as long as the window",
                ),
            ),
        )
    )
    registry.register(
        Decision(
            LAG_TRUNCATION_DECISION,
            (
                RouteDeclaration(
                    entry=RouteEntry(
                        LAG_TRUNCATION_DECISION, NO_TRUNCATION, _truncation_bounds, _TRUNCATION_ISSUES[NO_TRUNCATION]
                    ),
                    outcome_type=float,
                    applicability="every fitted draw",
                ),
                RouteDeclaration(
                    entry=RouteEntry(
                        LAG_TRUNCATION_DECISION,
                        OBSERVED_SUPPORT_TRUNCATION,
                        _truncation_bounds,
                        _TRUNCATION_ISSUES[OBSERVED_SUPPORT_TRUNCATION],
                    ),
                    outcome_type=float,
                    applicability="every fitted draw whose lag key has a supplied observed sample",
                ),
            ),
        )
    )


register_decisions(DECISIONS)


@dataclass(frozen=True)
class _Selected:
    """The lag selections read from a configuration: the method list, the peak-definition label and route, and the truncation route."""

    methods: tuple[str, ...] | None
    peak_definition: str | None
    truncation_route: str | None


def _selected(context: PreflightContext) -> _Selected:
    configuration = context.configuration
    if configuration is None:
        return _Selected(None, None, None)
    peak = truncation = None
    for entry in configuration.decisions:
        if entry.decision == LAG_MEASUREMENT_DECISION:
            try:
                peak = peak_definition_label(entry.route, entry.parameters.get("window_hours"))
            except RouteSelectionError:
                peak = None
        elif entry.decision == LAG_TRUNCATION_DECISION:
            truncation = entry.route
    return _Selected(configuration.lag_supply_methods, peak, truncation)


def _window_refusals(context: PreflightContext) -> list[PreflightRefusal]:
    configuration = context.configuration
    if configuration is None:
        return []
    refusals = []
    for entry in configuration.decisions:
        if entry.decision == LAG_MEASUREMENT_DECISION and entry.route == MOVING_WINDOW_PEAK:
            window = entry.parameters.get("window_hours")
            try:
                _window(window)
            except RouteSelectionError as error:
                refusals.append(PreflightRefusal(error.decision, error.field, window, str(error)))
    return refusals


def _registered_methods(selected: _Selected) -> tuple[str, ...] | None:
    if selected.methods is None or any(name not in LAG_METHODS for name in selected.methods):
        return None
    return selected.methods


def _needs_lag(cases: Iterable[LagCase]) -> list[LagCase]:
    return [case for case in cases if case.vector.needs_method]


def lag_contributions(
    registry: ContributionRegistry,
    *,
    supports: LagSupports | None,
    cases: Sequence[LagCase] = (),
    configured_lag: float | None = None,
) -> None:
    """Register the timing checks with `registry` under the plan names `lag_methods`, `lag_supports` and `lag_coverage`.

    `supports` is what the run read of the lag-support file (None when it supplies none) and `cases` are the
    inputs that can reach a lag call, as the caller's mode defines them. The checks run no method and draw nothing.
    """

    def methods_check(context: PreflightContext) -> Iterable[PreflightRefusal]:
        """Refuse a name in the sequence that no lag method is registered under, and a moving window that is not a positive number of hours."""
        methods = _selected(context).methods
        refusals = _window_refusals(context)
        if methods is None:
            return refusals
        refusals += [
            PreflightRefusal(
                LAG_SUPPLY_DECISION,
                "methods",
                name,
                f"{name!r} is not a registered lag method; the registered methods are {list(LAG_METHODS)}",
            )
            for name in methods
            if name not in LAG_METHODS
        ]
        return refusals

    def supports_check(context: PreflightContext) -> Iterable[PreflightRefusal]:
        """Refuse a reached support that is absent or does not declare the lag key, identity, peak definition, sign, NTR basis and hours the run selects."""
        selected = _selected(context)
        methods = _registered_methods(selected)
        if methods is None:
            return []
        truncation = selected.truncation_route or NO_TRUNCATION
        want_sample, want_fit = reached_support_kinds(methods, truncation)
        if not (want_sample or want_fit):
            return []
        expected_basis = _expected_basis(context)
        refusals: list[PreflightRefusal] = []
        seen: set[object] = set()
        for case in _needs_lag(cases):
            key = case.unit.lag_key
            if key is None:
                refusals.append(
                    PreflightRefusal(
                        LAG_SUPPLY_DECISION,
                        "lag_key",
                        case.unit.identity,
                        f"unit {case.unit.identity!r} reaches a drawing method and has no lag key",
                    )
                )
                continue
            if key in seen:
                continue
            seen.add(key)
            refusals.extend(_entry_refusals(supports, key, want_sample, want_fit, selected, expected_basis))
        return refusals

    def coverage_check(context: PreflightContext) -> Iterable[PreflightRefusal]:
        """Refuse each unit that can reach a lag call and that no method of the sequence applies to; a unit with no lag key is the support check's refusal."""
        selected = _selected(context)
        methods = _registered_methods(selected)
        truncation = selected.truncation_route or NO_TRUNCATION
        if methods is None or selected.peak_definition is None or truncation not in _TRUNCATION_ISSUES:
            return []
        sequence = LagSequence(
            methods,
            selected.peak_definition,
            truncation,
            configured_lag=configured_lag,
            supports=supports,
        )
        refusals: list[PreflightRefusal] = []
        for case in _needs_lag(cases):
            try:
                method, _, _, passed = _first_applicable(case.unit, sequence)
            except RouteSelectionError as error:
                if error.field != "lag_key":
                    refusals.append(PreflightRefusal(error.decision, error.field, case.unit.identity, str(error)))
                continue
            if method is None:
                refusals.append(
                    PreflightRefusal(
                        LAG_SUPPLY_DECISION,
                        "methods",
                        case.unit.identity,
                        f"unit {case.unit.identity!r} is covered by none of {list(methods)}: "
                        + "; ".join(f"{p.method}: {p.reason}" for p in passed),
                    )
                )
        return refusals

    registry.register("lag_methods", methods_check)
    registry.register("lag_supports", supports_check)
    registry.register("lag_coverage", coverage_check)


def _expected_basis(context: PreflightContext) -> str | None:
    try:
        row = forms.form(context.inputs.form)
    except forms.FormError:
        return None
    return row.ntr_basis if row.ntr_basis in (forms.NTR_SEPARATED, forms.NTR_RAW) else None


def _entry_refusals(
    supports: LagSupports | None,
    key: LagKey,
    want_sample: bool,
    want_fit: bool,
    selected: _Selected,
    expected_basis: str | None,
) -> list[PreflightRefusal]:
    refusals: list[PreflightRefusal] = []
    if supports is None:
        return [
            PreflightRefusal(
                LAG_SUPPLY_DECISION,
                "lag_supports",
                key,
                f"the run reaches a drawing method for lag key {key!r} and supplies no {SUPPORT_ARTIFACT}",
            )
        ]
    sample = supports.sample(key) if want_sample else None
    fit = supports.fit(key) if want_fit else None
    for wanted, entry, kind in ((want_sample, sample, "sample"), (want_fit, fit, "fit")):
        if wanted and entry is None:
            refusals.append(
                PreflightRefusal(
                    LAG_SUPPLY_DECISION,
                    "lag_supports",
                    key,
                    f"the {SUPPORT_ARTIFACT} holds no {kind} entry for lag key {key!r}, which the run reaches",
                )
            )
    for kind, entry in (("sample", sample), ("fit", fit)):
        if entry is None:
            continue
        if entry.key != key:
            refusals.append(
                PreflightRefusal(
                    LAG_SUPPLY_DECISION,
                    "key",
                    entry.key,
                    f"the {kind} entry supplied for lag key {key!r} carries key {entry.key!r}",
                )
            )
            continue
        declared = entry.declarations
        checks = (
            ("peak_definition", declared.peak_definition, selected.peak_definition),
            ("sign_convention", declared.sign_convention, SIGN_NTR_MINUS_RAIN),
            ("ntr_basis", declared.ntr_basis, expected_basis),
            ("units", declared.units, HOURS),
        )
        for field_name, value, expected in checks:
            if expected is not None and value != expected:
                shown = "no declaration" if value is None else repr(value)
                refusals.append(
                    PreflightRefusal(
                        LAG_SUPPLY_DECISION,
                        field_name,
                        value,
                        f"the {kind} entry of lag key {key!r} makes {shown} for {field_name}; the run selects {expected!r}, and no lag is converted",
                    )
                )
    if sample is not None and fit is not None and fit.fit_sample_identity != sample.sample_identity:
        refusals.append(
            PreflightRefusal(
                LAG_SUPPLY_DECISION,
                "sample_identity",
                fit.fit_sample_identity,
                f"the fit of lag key {key!r} was fitted from sample {fit.fit_sample_identity!r}, not the supplied sample {sample.sample_identity!r}",
            )
        )
    return refusals
