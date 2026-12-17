"""The acceptance gate: one final series, one policy, one primary reason and a private attribution.

`check(final_series, gate_input, form, arm, policy, read_evidence)` reads the final series of one attempt, after the window
rule has trimmed it, and returns a `Pass` or a `GateFailure`.

The mandatory integrity check runs first under both policies: the series is on one uniform step with no step missing over
the declared window, and every variable the form's `published_variables[arm]` lists is present and finite at every step. A
failure carries `series_integrity_failed` and no policy check runs. The policy checks are then read from the form's
`acceptance_gate` slice (`gate_checks`); no list of checks is held here beyond the table that says which reason each name
of that slice reports.

Under `current_three_checks` the reasons rank `physically_infeasible`, `attainment_missed`, `duration_limit_exceeded`,
`outside_event_type`, `lag_out_of_bound`, and the first failing rank is the one primary reason. Feasibility is a rainfall
rate at or above zero at every step and the form's sum rule at every step (maximum minus minimum zero for a constant
form). Attainment recomputes each statistic of the input from the final series and compares it with its target at the
policy's `rtol` and `atol`. Under `legacy_attainment_only` only attainment runs after integrity.

The NTR peak waiver of `apply_unscaled` removes one statistic from attainment: it neither fails nor counts as attained,
and the result records the marker `ntr_target_not_attained_unscaled` with the target, donor and final recomputed peaks.

Attribution is decided over every failing predicate of the winning rank, never over the first that ran: the failure is
`rain` or `ntr` only when every such predicate reads that driver's component alone, `read_evidence` shows that no joint
step changed any value it read, and all of them name the same driver. Otherwise it is `unattributed`. Predicates of
lower-ranked reasons are not evaluated for attribution.

Not established: that the callables an input supplies recompute the statistics they name, or that the evidence an
orchestrator hands in is true. Legacy window constraints are applied by the window rule's `legacy_per_type` route before
a series reaches the gate; the gate has no predicate for them, because the reason order names none.
"""

from __future__ import annotations

import math
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field

import numpy
import pandas

from multidriver_swg.timeseries_synthesis import forms
from multidriver_swg.timeseries_synthesis.acceptance import (
    CURRENT_THREE_CHECKS,
    LEGACY_ATTAINMENT_ONLY,
    AcceptancePolicy,
)
from multidriver_swg.timeseries_synthesis.admission import SynthesisInput
from multidriver_swg.timeseries_synthesis.ntr import NTR_TARGET_NOT_ATTAINED_UNSCALED

__all__ = [
    "ATTAINMENT_MISSED",
    "DURATION_LIMIT_EXCEEDED",
    "LAG_OUT_OF_BOUND",
    "NTR",
    "OUTSIDE_EVENT_TYPE",
    "PHYSICALLY_INFEASIBLE",
    "RAIN",
    "REASON_ORDER",
    "SERIES_INTEGRITY_FAILED",
    "UNATTRIBUTED",
    "GateError",
    "GateFailure",
    "GateInput",
    "NtrPeakWaiver",
    "Pass",
    "StatisticTarget",
    "WaiverRecord",
    "check",
]

SERIES_INTEGRITY_FAILED = "series_integrity_failed"
PHYSICALLY_INFEASIBLE = "physically_infeasible"
ATTAINMENT_MISSED = "attainment_missed"
DURATION_LIMIT_EXCEEDED = "duration_limit_exceeded"
OUTSIDE_EVENT_TYPE = "outside_event_type"
LAG_OUT_OF_BOUND = "lag_out_of_bound"

# The attempt reasons in primary-reason order.
REASON_ORDER: tuple[str, ...] = (
    SERIES_INTEGRITY_FAILED,
    PHYSICALLY_INFEASIBLE,
    ATTAINMENT_MISSED,
    DURATION_LIMIT_EXCEEDED,
    OUTSIDE_EVENT_TYPE,
    LAG_OUT_OF_BOUND,
)

RAIN = "rain"
NTR = "ntr"
UNATTRIBUTED = "unattributed"
_DRIVERS = (RAIN, NTR)

_RAINFALL = "rainfall"
_BOUNDARY = "boundary"
_BASE = "base"
_STORM_TIDE = "storm_tide"
_TIDE_COLUMNS = ("predicted_tide", "tide")
_NTR_COLUMNS = ("separated_ntr", "raw_ntr")

# The reason each name of a form's `gate_checks` reports. "integrity" is mandatory under both policies and is not listed.
_CHECK_REASONS: Mapping[str, tuple[str, ...]] = {
    "feasibility": (PHYSICALLY_INFEASIBLE,),
    "rainfall_feasibility": (PHYSICALLY_INFEASIBLE,),
    "constancy": (PHYSICALLY_INFEASIBLE,),
    "equation": (PHYSICALLY_INFEASIBLE,),
    "attainment": (ATTAINMENT_MISSED,),
    "rainfall_attainment": (ATTAINMENT_MISSED,),
    "legacy_policy": (ATTAINMENT_MISSED,),
    "length": (DURATION_LIMIT_EXCEEDED,),
    "enabled_optional_checks": (OUTSIDE_EVENT_TYPE, LAG_OUT_OF_BOUND),
}
_INTEGRITY = "integrity"

# A sum rule or a constancy holds to floating-point rounding, not to the attainment tolerances.
_SUM_RTOL = 1e-9
_SUM_ATOL = 1e-12
_STEP_TOLERANCE = pandas.Timedelta(microseconds=1)
_HOUR = pandas.Timedelta(hours=1)


class GateError(ValueError):
    """A gate call the gate cannot answer: an unknown check, a form arm or policy it does not read, or an input missing what an enabled check reads."""


@dataclass(frozen=True)
class StatisticTarget:
    """One modelled statistic: its name, the driver its value reads, its target, and how to recompute it from a final series.

    `driver` is `rain` or `ntr` for a statistic that reads that driver's component alone, and None for any other (a joint
    statistic), whose failure is never attributed. `recompute` takes the final series frame and returns the statistic.
    """

    name: str
    driver: str | None
    target: float
    recompute: Callable[[pandas.DataFrame], float]

    def __post_init__(self) -> None:
        """Refuse a blank name and a driver outside `rain`, `ntr` and None."""
        if not isinstance(self.name, str) or not self.name:
            raise GateError(f"a statistic name is non-empty text; it is {self.name!r}")
        if self.driver is not None and self.driver not in _DRIVERS:
            raise GateError(f"statistic {self.name!r} driver {self.driver!r} is one of {list(_DRIVERS)} or None")


@dataclass(frozen=True)
class NtrPeakWaiver:
    """The `apply_unscaled` waiver of one attempt: the statistic of the NTR peak that is waived and the peak of the donor."""

    statistic: str
    donor_peak: float


@dataclass(frozen=True)
class GateInput(SynthesisInput):
    """What the gate reads of one input vector, beyond the identity, roles and NTR peak target `SynthesisInput` carries.

    `statistics` are the modelled statistics to attain. `ntr_waiver` is set only for an attempt whose NTR peak was applied
    unscaled. `window_hours` and `step_hours` are the declared window and step of the event, None where the event declares
    none. `outside_event_type` returns True when the recomputed statistics (a mapping of statistic name to value) lie
    outside the event type, and is needed when the policy enables that check; `carried_delay_hours` is the carried delay
    the lag bound reads, needed when the policy enables the lag check on a form arm that carries a lag.
    """

    statistics: tuple[StatisticTarget, ...] = ()
    ntr_waiver: NtrPeakWaiver | None = None
    window_hours: float | None = None
    step_hours: float | None = None
    outside_event_type: Callable[[Mapping[str, float]], bool] | None = None
    carried_delay_hours: float | None = None

    def __post_init__(self) -> None:
        """Freeze the roles and the statistics as tuples."""
        SynthesisInput.__post_init__(self)
        object.__setattr__(self, "statistics", tuple(self.statistics))


@dataclass(frozen=True)
class WaiverRecord:
    """The record of a waived NTR peak: the marker, the statistic, and the target, donor and final recomputed peaks."""

    marker: str
    statistic: str
    target_peak: float
    donor_peak: float
    final_peak: float


@dataclass(frozen=True)
class Pass:
    """An attempt the gate accepts; `waivers` holds the record of a waived NTR peak, which is neither a pass nor a failure of that check."""

    waivers: tuple[WaiverRecord, ...] = ()


@dataclass(frozen=True)
class GateFailure:
    """An attempt the gate rejects: its one primary `reason` (public) and its private `attribution`.

    `attribution` is `rain`, `ntr` or `unattributed`. It travels only through the attempt result to the retry controller,
    and it is kept out of the representation so no message or table carries it by accident.
    """

    reason: str
    attribution: str = field(default=UNATTRIBUTED, repr=False)
    waivers: tuple[WaiverRecord, ...] = ()


@dataclass(frozen=True)
class _Predicate:
    """One failing predicate: the driver its failure can establish (None when it can establish none) and the value it read."""

    driver: str | None
    read: str | None


def check(
    final_series: pandas.DataFrame,
    gate_input: GateInput,
    form: forms.FormRow,
    arm: str,
    policy: AcceptancePolicy,
    read_evidence: Mapping[str, bool],
) -> Pass | GateFailure:
    """Return `Pass`, or the `GateFailure` of the first failing rank in the order of REASON_ORDER.

    `final_series` is the frame of the attempt's final series, indexed by elapsed time or by date, with one column per
    variable of the form's arm. `read_evidence` maps the name of each value a check read (a statistic name, or `rainfall`
    for the rainfall-rate invariant) to True when a joint step changed it; a value it does not name counts as changed,
    since nothing shows it untouched.
    """
    checks = forms.slice(form.name, "acceptance_gate")["gate_checks"]
    unknown = [name for name in checks if name != _INTEGRITY and name not in _CHECK_REASONS]
    if unknown:
        raise GateError(f"form {form.name!r} lists gate checks {unknown} that the gate does not know")
    if arm not in form.published_variables:
        raise GateError(f"form {form.name!r} has no arm {arm!r}; its arms are {list(form.arms)}")
    if policy.route not in (CURRENT_THREE_CHECKS, LEGACY_ATTAINMENT_ONLY):
        raise GateError(f"acceptance policy route {policy.route!r} is not a route the gate reads")
    current = policy.route == CURRENT_THREE_CHECKS
    waivers = _waivers(final_series, gate_input)

    if not _integrity_holds(final_series, gate_input, form, arm):
        return GateFailure(SERIES_INTEGRITY_FAILED, UNATTRIBUTED, waivers)

    reasons = {reason for name in checks for reason in _CHECK_REASONS.get(name, ())}
    if not current:
        reasons &= {ATTAINMENT_MISSED}
    for reason in REASON_ORDER[1:]:
        if reason not in reasons:
            continue
        failing = _failing_predicates(reason, final_series, gate_input, form, arm, policy)
        if failing:
            return GateFailure(reason, _attribute(failing, read_evidence), waivers)
    return Pass(waivers)


def _waivers(final_series: pandas.DataFrame, gate_input: GateInput) -> tuple[WaiverRecord, ...]:
    waiver = gate_input.ntr_waiver
    if waiver is None:
        return ()
    waived = _statistic(gate_input, waiver.statistic)
    return (
        WaiverRecord(
            NTR_TARGET_NOT_ATTAINED_UNSCALED,
            waiver.statistic,
            waived.target,
            waiver.donor_peak,
            _recompute(waived, final_series),
        ),
    )


def _statistic(gate_input: GateInput, name: str) -> StatisticTarget:
    for statistic in gate_input.statistics:
        if statistic.name == name:
            return statistic
    raise GateError(f"input {gate_input.identity!r} waives statistic {name!r}, which it does not carry")


def _recompute(statistic: StatisticTarget, final_series: pandas.DataFrame) -> float:
    value = statistic.recompute(final_series)
    try:
        return float(value)
    except (TypeError, ValueError):
        return math.nan


def _integrity_holds(final_series: pandas.DataFrame, gate_input: GateInput, form: forms.FormRow, arm: str) -> bool:
    """Whether the series is on one uniform step over the declared window and every published variable is finite."""
    index = final_series.index
    if len(index) < 2 or bool(index.isna().any()):
        return False
    steps = pandas.Series(index).diff().dropna()
    first = steps.iloc[0]
    if first <= pandas.Timedelta(0) or bool(((steps - first).abs() > _STEP_TOLERANCE).any()):
        return False
    if (
        gate_input.step_hours is not None
        and abs(first - pandas.Timedelta(hours=gate_input.step_hours)) > _STEP_TOLERANCE
    ):
        return False
    if (
        gate_input.window_hours is not None
        and abs((index[-1] - index[0]) - pandas.Timedelta(hours=gate_input.window_hours)) > _STEP_TOLERANCE
    ):
        return False
    for variable in form.published_variables[arm]:
        if variable not in final_series.columns:
            return False
        values = pandas.to_numeric(final_series[variable], errors="coerce").to_numpy(dtype=float)
        if not bool(numpy.isfinite(values).all()):
            return False
    return True


def _failing_predicates(
    reason: str,
    final_series: pandas.DataFrame,
    gate_input: GateInput,
    form: forms.FormRow,
    arm: str,
    policy: AcceptancePolicy,
) -> list[_Predicate]:
    """Every predicate of `reason` that fails on the series, evaluated in full so attribution reads them all."""
    if reason == PHYSICALLY_INFEASIBLE:
        return _infeasible(final_series, form, arm)
    if reason == ATTAINMENT_MISSED:
        return _attainment_misses(final_series, gate_input, policy)
    if reason == DURATION_LIMIT_EXCEEDED:
        span = (final_series.index[-1] - final_series.index[0]) / _HOUR
        return [_Predicate(None, None)] if span > policy.max_length_hours else []
    if reason == OUTSIDE_EVENT_TYPE:
        return _outside_event_type(final_series, gate_input, form, arm, policy)
    if reason == LAG_OUT_OF_BOUND:
        return [_Predicate(None, None)] if _lag_out_of_bound(gate_input, form, arm, policy) else []
    raise GateError(f"reason {reason!r} has no predicate")


def _infeasible(final_series: pandas.DataFrame, form: forms.FormRow, arm: str) -> list[_Predicate]:
    failing: list[_Predicate] = []
    published = form.published_variables[arm]
    if _RAINFALL in published and bool((final_series[_RAINFALL].to_numpy(dtype=float) < 0).any()):
        failing.append(_Predicate(RAIN, _RAINFALL))
    if _sum_rule_broken(final_series, published):
        failing.append(_Predicate(None, None))
    return failing


def _sum_rule_broken(final_series: pandas.DataFrame, published: tuple[str, ...]) -> bool:
    """Whether the coastal boundary departs from its form's sum rule at any step, or a constant boundary is not constant."""
    if _BOUNDARY in published:
        boundary = final_series[_BOUNDARY].to_numpy(dtype=float)
        if float(boundary.max() - boundary.min()) != 0.0:
            return True
        if _BASE in published and forms.MEAN_SEA_LEVEL_TERM in published:
            expected = final_series[_BASE].to_numpy(dtype=float) + final_series[forms.MEAN_SEA_LEVEL_TERM].to_numpy(
                dtype=float
            )
            return not numpy.allclose(boundary, expected, rtol=_SUM_RTOL, atol=_SUM_ATOL)
        return False
    if _STORM_TIDE in published:
        tide = _first_published(final_series, published, _TIDE_COLUMNS)
        surge = _first_published(final_series, published, _NTR_COLUMNS)
        expected = tide + surge
        if forms.MEAN_SEA_LEVEL_TERM in published:
            expected = expected + final_series[forms.MEAN_SEA_LEVEL_TERM].to_numpy(dtype=float)
        return not numpy.allclose(
            final_series[_STORM_TIDE].to_numpy(dtype=float), expected, rtol=_SUM_RTOL, atol=_SUM_ATOL
        )
    return False


def _first_published(
    final_series: pandas.DataFrame, published: tuple[str, ...], names: tuple[str, ...]
) -> numpy.ndarray:
    for name in names:
        if name in published:
            return final_series[name].to_numpy(dtype=float)
    raise GateError(f"the sum rule needs one of {list(names)}, and the form publishes none of them")


def _attainment_misses(
    final_series: pandas.DataFrame, gate_input: GateInput, policy: AcceptancePolicy
) -> list[_Predicate]:
    waived = None if gate_input.ntr_waiver is None else gate_input.ntr_waiver.statistic
    failing: list[_Predicate] = []
    for statistic in gate_input.statistics:
        if statistic.name == waived:
            continue
        realized = _recompute(statistic, final_series)
        if not math.isfinite(realized) or abs(realized - statistic.target) > policy.atol + policy.rtol * abs(
            statistic.target
        ):
            failing.append(_Predicate(statistic.driver, statistic.name))
    return failing


def _outside_event_type(
    final_series: pandas.DataFrame, gate_input: GateInput, form: forms.FormRow, arm: str, policy: AcceptancePolicy
) -> list[_Predicate]:
    """The failing predicate of the optional `outside_event_type` check, when the policy enables it and the arm has an NTR target."""
    not_applicable = form.not_applicable[arm]
    if policy.outside_event_type and "ntr_target" not in not_applicable:
        if gate_input.outside_event_type is None:
            raise GateError(f"input {gate_input.identity!r} supplies no event-type criterion and the policy enables it")
        realized = {s.name: _recompute(s, final_series) for s in gate_input.statistics}
        if gate_input.outside_event_type(realized):
            return [_Predicate(None, None)]
    return []


def _lag_out_of_bound(gate_input: GateInput, form: forms.FormRow, arm: str, policy: AcceptancePolicy) -> bool:
    if not policy.lag_out_of_bound or "lag" in form.not_applicable[arm]:
        return False
    if gate_input.carried_delay_hours is None or policy.lag_bound_hours is None:
        raise GateError(
            f"input {gate_input.identity!r} carries no delay or the policy states no bound, and the lag check is on"
        )
    return abs(gate_input.carried_delay_hours) > policy.lag_bound_hours


def _attribute(failing: list[_Predicate], read_evidence: Mapping[str, bool]) -> str:
    """`rain` or `ntr` when every failing predicate of the rank names that driver and no joint step changed what it read."""
    drivers: set[str] = set()
    for predicate in failing:
        if predicate.driver is None or predicate.read is None or read_evidence.get(predicate.read, True):
            return UNATTRIBUTED
        drivers.add(predicate.driver)
    return drivers.pop() if len(drivers) == 1 else UNATTRIBUTED
