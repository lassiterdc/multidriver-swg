"""The vector contract: each admitted envelope is bound to synthesis roles, checked for attainability and completed.

`mcds-vector-and-ledger` completes each attempt of `mcds-target-sampling` into exactly one terminal outcome. For an
envelope the sampler admitted, in this order and each step only if the one before did not refuse it:

1. under the temporal structure that reads a timing copula, the lag is drawn (`timing_draw`) and recorded as a
   `CarriedDelay`, or the attempt is refused as `timing_draw_refused`;
2. the attainability constraints among the statistics the vector carries are checked, or the attempt is refused as
   `attainability_violated`, naming the realization and the statistics; a refused attempt is never redrawn, because a redraw
   would change the law of the attempted set;
3. the entry is written, and it maps one-to-one onto the synthesis admission input: `VectorEntry.synthesis_input()` is
   exactly the `SynthesisInput` of the design event, and `VectorEntry.lag_vector()` the lag decision's view of it.

An envelope the sampler refused (`placement_refused`, `conditional_draw_refused`) keeps its identity and values and is
terminal as it is: nothing is drawn for it and no attainability is checked on values it does not hold.

COORDINATE BINDING. A configured target binds every coordinate it carries (its statistics and its companions) to an
attainable role of the selected synthesis route, by statistic identity, unit and duration (`AttainableRole`,
`StatisticSpec`), under its registered coordinate scope. The default scope refuses a coordinate no role attains, by name
and before any draw (`CoordinateBindingError`); the audit scope records it with the role `audit`, a drawn value and the
statement that its law is not a law of the emitted forcing, and never as a forcing constraint. A further role the
synthesis route declares attainable is a further `AttainableRole` in the roles passed here, and nothing in this module
changes. A scope registered through the registration contract binds as the default scope does.

ATTAINABILITY CONSTRAINTS (ASR-14). Every constraint declared in `CONSTRAINTS` is checked on the bound coordinates of one
vector, grouped by the driver series their role belongs to. A statistic whose spec names the quantity
`MAXIMUM_ACCUMULATION` is the largest accumulation over a window of its duration. Of two such statistics on one series and
unit, with window durations `d1 < d2`, the longer window's value is at least the shorter's (a window of `d2` contains
one of `d1`) and at most `ceil(d2 / d1)` times it (it is covered by that many windows of `d1`): a 12-hour maximum of
60 mm with a 24-hour maximum of 40 mm is refused, and 40 mm with 60 mm passes. Every value is finite.

THE MODAL PRODUCT passes through the same binding and the same constraints (`complete_modal`); it has no attempt index and no
timing draw.
"""

from __future__ import annotations

import math
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from typing import Any

from multidriver_swg.monte_carlo_design_storms import routes
from multidriver_swg.monte_carlo_design_storms.companions import (
    ADMITTED,
    CONDITIONAL_DRAW_REFUSED,
    PLACEMENT_REFUSED,
    HandOffEnvelope,
)
from multidriver_swg.monte_carlo_design_storms.design_inputs import AdmittedTarget
from multidriver_swg.monte_carlo_design_storms.most_likely import MODAL_POINT_REFUSED, ModalProduct
from multidriver_swg.monte_carlo_design_storms.timing_draw import (
    REFUSED as TIMING_REFUSED,
)
from multidriver_swg.monte_carlo_design_storms.timing_draw import (
    TIMING_DRAW_REFUSED,
    TimingDraw,
    TimingPlan,
    draw_timing,
    reads_timing_copula,
)
from multidriver_swg.timeseries_synthesis.admission import SynthesisInput
from multidriver_swg.timeseries_synthesis.timing import CarriedDelay, LagVector

ATTAINABILITY_VIOLATED = "attainability_violated"
HANDED_ON = "handed_on"
REFUSED = "refused"
TERMINAL_OUTCOMES = (HANDED_ON, REFUSED)
REFUSAL_REASONS = (PLACEMENT_REFUSED, CONDITIONAL_DRAW_REFUSED, TIMING_DRAW_REFUSED, ATTAINABILITY_VIOLATED)
MODAL_REFUSAL_REASONS = (MODAL_POINT_REFUSED, ATTAINABILITY_VIOLATED)

RAIN_DRIVER = "rain"
NTR_DRIVER = "ntr"
DRIVERS = (RAIN_DRIVER, NTR_DRIVER)
AUDIT_ROLE = "audit"
AUDIT_STATEMENT = (
    "the law of an audit coordinate is not a law of the emitted forcing: it is never a forcing constraint or a label"
)

MAXIMUM_ACCUMULATION = "maximum_accumulation"
FINITE_VALUES = "finite_values"
NESTED_ACCUMULATION_ORDER = "nested_accumulation_order"
NESTED_ACCUMULATION_BOUND = "nested_accumulation_bound"

_TOLERANCE = 1e-12


class VectorError(ValueError):
    """A vector that cannot be completed because its inputs contradict the contract, refused by name."""


class CoordinateBindingError(VectorError):
    """A coordinate no attainable role carries (under the default scope), an ambiguous binding or a role bound twice."""


@dataclass(frozen=True)
class StatisticSpec:
    """The identity of one coordinate: its statistic, unit and, where one applies, its duration in hours.

    `quantity` names what the statistic measures where an attainability constraint reads it: `MAXIMUM_ACCUMULATION` for the
    largest accumulation over a window of `duration_hours`, which then must be given.
    """

    statistic: str
    unit: str
    duration_hours: float | None = None
    quantity: str | None = None

    def __post_init__(self) -> None:
        """Refuse a windowed quantity with no positive duration."""
        if self.quantity == MAXIMUM_ACCUMULATION and not (
            isinstance(self.duration_hours, int | float) and self.duration_hours > 0.0
        ):
            raise VectorError(
                f"the statistic {self.statistic!r} is a {MAXIMUM_ACCUMULATION}, so its duration is positive hours, "
                f"and it is {self.duration_hours!r}"
            )


@dataclass(frozen=True)
class AttainableRole:
    """A role of the selected synthesis route a vector can attain: its name, driver, and the statistic it carries.

    `name` is what `SynthesisInput.rain_roles` holds for a rain role; `driver` is `rain` or `ntr`; `statistic`, `unit` and
    `duration_hours` are the identity a coordinate binds by.
    """

    name: str
    driver: str
    statistic: str
    unit: str
    duration_hours: float | None = None

    def __post_init__(self) -> None:
        """Refuse a driver the synthesis input has no slot for."""
        if self.driver not in DRIVERS:
            raise VectorError(
                f"the role {self.name!r} names driver {self.driver!r}, and the drivers are {list(DRIVERS)}"
            )


@dataclass(frozen=True)
class BoundCoordinate:
    """One coordinate bound to a role."""

    statistic: str
    role: AttainableRole
    spec: StatisticSpec


@dataclass(frozen=True)
class CoordinateBinding:
    """The binding of one target's coordinates under its coordinate scope: the bound ones, in order, and the audit ones."""

    scope: str
    bound: tuple[BoundCoordinate, ...]
    audit: tuple[str, ...]

    def role_of(self, statistic: str) -> BoundCoordinate | None:
        """The binding of `statistic`, None for an audit coordinate."""
        return next((item for item in self.bound if item.statistic == statistic), None)

    @property
    def statistics(self) -> tuple[str, ...]:
        """Every coordinate the binding covers: bound ones first, in order, then the audit ones."""
        return (*(item.statistic for item in self.bound), *self.audit)


def bind_coordinates(
    statistics: Sequence[str],
    specs: Mapping[str, StatisticSpec],
    roles: Sequence[AttainableRole],
    scope: str,
) -> CoordinateBinding:
    """Bind each of `statistics` to the role of `roles` that carries its identity, unit and duration, under `scope`.

    The default scope refuses every coordinate no role attains, listing all of them in one `CoordinateBindingError`; the
    audit scope records them as audit coordinates. A role that two coordinates match, a coordinate two roles match and a
    second NTR role (the synthesis input holds one NTR peak target) are refused under every scope. An unregistered scope is
    refused by `routes`, naming the registered ones.
    """
    routes.COORDINATE_SCOPES.get(scope)
    auditing = scope == routes.AUDIT_COORDINATES
    bound: list[BoundCoordinate] = []
    audit: list[str] = []
    unattained: list[str] = []
    taken: dict[str, str] = {}
    for name in statistics:
        spec = specs.get(name)
        if spec is None:
            raise CoordinateBindingError(
                f"the coordinate {name!r} has no statistic spec: its unit and duration are unknown"
            )
        if spec.statistic != name:
            raise CoordinateBindingError(f"the spec held for {name!r} is for statistic {spec.statistic!r}")
        matches = [
            role
            for role in roles
            if role.statistic == spec.statistic
            and role.unit == spec.unit
            and role.duration_hours == spec.duration_hours
        ]
        if len(matches) > 1:
            raise CoordinateBindingError(
                f"the coordinate {name!r} (unit {spec.unit!r}, duration {spec.duration_hours!r}) is carried by more than "
                f"one role: {[role.name for role in matches]}"
            )
        if not matches:
            (audit if auditing else unattained).append(name)
            continue
        role = matches[0]
        if role.name in taken:
            raise CoordinateBindingError(f"the role {role.name!r} is bound to both {taken[role.name]!r} and {name!r}")
        taken[role.name] = name
        bound.append(BoundCoordinate(name, role, spec))
    if unattained:
        raise CoordinateBindingError(
            f"no attainable role of the selected synthesis route carries the coordinates {unattained}; "
            f"the roles are {[(role.name, role.statistic, role.unit, role.duration_hours) for role in roles]}"
        )
    ntr = [item.role.name for item in bound if item.role.driver == NTR_DRIVER]
    if len(ntr) > 1:
        raise CoordinateBindingError(
            f"the coordinates bind to the NTR roles {ntr}, and a vector carries one NTR peak target"
        )
    return CoordinateBinding(scope, tuple(bound), tuple(audit))


def bind_target(
    admitted: AdmittedTarget, specs: Mapping[str, StatisticSpec], roles: Sequence[AttainableRole]
) -> CoordinateBinding:
    """The binding of a target's statistics and companions under the coordinate scope it resolved to."""
    target = admitted.target
    return bind_coordinates((*target.statistics, *target.companions), specs, roles, target.coordinate_scope.value)


@dataclass(frozen=True)
class Violation:
    """One violated attainability constraint: its name, the statistics involved and the values."""

    constraint: str
    statistics: tuple[str, ...]
    detail: str

    def to_dict(self) -> dict[str, Any]:
        """The violation as plain data."""
        return {"constraint": self.constraint, "statistics": list(self.statistics), "detail": self.detail}


@dataclass(frozen=True)
class _Carried:
    statistic: str
    driver: str
    spec: StatisticSpec
    value: float


Constraint = Callable[[Sequence[_Carried]], list[Violation]]


def _finite_values(items: Sequence[_Carried]) -> list[Violation]:
    return [
        Violation(FINITE_VALUES, (item.statistic,), f"the value {item.value!r} of {item.statistic!r} is not finite")
        for item in items
        if not math.isfinite(item.value)
    ]


def _nested_pairs(items: Sequence[_Carried]):
    """Pairs `(shorter, longer)` of accumulation maxima on one driver series and unit, by strictly increasing duration."""
    windowed = [item for item in items if item.spec.quantity == MAXIMUM_ACCUMULATION and math.isfinite(item.value)]
    for short in windowed:
        for long in windowed:
            assert short.spec.duration_hours is not None and long.spec.duration_hours is not None
            if (
                short.driver == long.driver
                and short.spec.unit == long.spec.unit
                and short.spec.duration_hours < long.spec.duration_hours
            ):
                yield short, long


def _nested_order(items: Sequence[_Carried]) -> list[Violation]:
    return [
        Violation(
            NESTED_ACCUMULATION_ORDER,
            (short.statistic, long.statistic),
            f"the maximum {long.spec.duration_hours:g}-hour accumulation {long.value!r} {long.spec.unit} is below the maximum "
            f"{short.spec.duration_hours:g}-hour accumulation {short.value!r} {short.spec.unit} on one series, and a longer "
            "window contains a shorter one",
        )
        for short, long in _nested_pairs(items)
        if long.value < short.value * (1.0 - _TOLERANCE)
    ]


def _nested_bound(items: Sequence[_Carried]) -> list[Violation]:
    found = []
    for short, long in _nested_pairs(items):
        assert short.spec.duration_hours is not None and long.spec.duration_hours is not None
        windows = math.ceil(long.spec.duration_hours / short.spec.duration_hours - _TOLERANCE)
        if long.value > windows * short.value * (1.0 + _TOLERANCE):
            found.append(
                Violation(
                    NESTED_ACCUMULATION_BOUND,
                    (short.statistic, long.statistic),
                    f"the maximum {long.spec.duration_hours:g}-hour accumulation {long.value!r} {long.spec.unit} exceeds "
                    f"{windows} times the maximum {short.spec.duration_hours:g}-hour accumulation {short.value!r} "
                    f"{short.spec.unit} on one series, and {windows} windows of the shorter duration cover the longer",
                )
            )
    return found


CONSTRAINTS: Mapping[str, Constraint] = {
    FINITE_VALUES: _finite_values,
    NESTED_ACCUMULATION_ORDER: _nested_order,
    NESTED_ACCUMULATION_BOUND: _nested_bound,
}


@dataclass(frozen=True)
class AttainabilityResult:
    """The attainability check of one vector: whether it ran, the constraints it ran and the violations."""

    checked: bool
    constraints: tuple[str, ...]
    violations: tuple[Violation, ...]

    def to_dict(self) -> dict[str, Any]:
        """The result as plain data."""
        return {
            "checked": self.checked,
            "constraints": list(self.constraints),
            "violations": [violation.to_dict() for violation in self.violations],
        }


NOT_CHECKED = AttainabilityResult(False, (), ())


def check_attainability(values: Mapping[str, float], binding: CoordinateBinding) -> AttainabilityResult:
    """Every declared constraint, checked on the bound coordinates of one vector; audit coordinates are no constraint."""
    items = []
    for statistic, value in values.items():
        bound = binding.role_of(statistic)
        if bound is not None:
            items.append(_Carried(statistic, bound.role.driver, bound.spec, float(value)))
        elif statistic not in binding.audit:
            raise VectorError(
                f"the statistic {statistic!r} is covered by no coordinate of the binding {binding.statistics}"
            )
    violations = [violation for check in CONSTRAINTS.values() for violation in check(items)]
    return AttainabilityResult(True, tuple(CONSTRAINTS), tuple(violations))


@dataclass(frozen=True)
class VectorEntry:
    """The entry one handed-on design event writes: its identity, role values, NTR peak target, carried delay and audit values.

    It maps one-to-one onto the synthesis admission input (`synthesis_input`) and onto the lag decision's view (`lag_vector`).
    """

    identity: str
    target_id: str
    rain_values: dict[str, float]
    ntr_role: str | None
    ntr_peak_target: float | None
    delay: CarriedDelay | None
    audit_values: dict[str, float]

    def synthesis_input(self) -> SynthesisInput:
        """The `SynthesisInput` of this design event: its identity, its rain roles and its NTR peak target."""
        return SynthesisInput(self.identity, tuple(self.rain_values), self.ntr_peak_target)

    def lag_vector(self) -> LagVector:
        """The lag decision's view: the carried delay, and whether the vector places a lag (it carries an NTR target)."""
        return LagVector(delay=self.delay, places_lag=self.ntr_peak_target is not None)

    def to_dict(self) -> dict[str, Any]:
        """The entry as plain data, the synthesis input spelled out beside the values."""
        admitted = self.synthesis_input()
        return {
            "identity": self.identity,
            "target_id": self.target_id,
            "synthesis_input": {
                "identity": admitted.identity,
                "rain_roles": list(admitted.rain_roles),
                "ntr_peak_target": admitted.ntr_peak_target,
            },
            "rain_values": self.rain_values,
            "ntr_role": self.ntr_role,
            "carried_delay": None
            if self.delay is None
            else {"value_hours": self.delay.value_hours, "sign_convention": self.delay.sign_convention},
            "audit_values": {name: {"role": AUDIT_ROLE, "value": value} for name, value in self.audit_values.items()},
        }


def build_entry(
    identity: str,
    target_id: str,
    values: Mapping[str, float],
    binding: CoordinateBinding,
    delay: CarriedDelay | None = None,
) -> VectorEntry:
    """The entry of a vector's `values` under `binding`: rain values by role, the NTR peak target and the audit values."""
    rain: dict[str, float] = {}
    ntr_role = ntr_target = None
    audit: dict[str, float] = {}
    for statistic, value in values.items():
        bound = binding.role_of(statistic)
        if bound is None:
            audit[statistic] = float(value)
        elif bound.role.driver == NTR_DRIVER:
            ntr_role, ntr_target = bound.role.name, float(value)
        else:
            rain[bound.role.name] = float(value)
    return VectorEntry(identity, target_id, rain, ntr_role, ntr_target, delay, audit)


@dataclass(frozen=True)
class CompletedAttempt:
    """The terminal state of one attempt: its envelope, its timing draw, its attainability check and one outcome.

    `outcome` is `handed_on` (with a `vector`) or `refused`, and a refused attempt carries `reason`, one of `REFUSAL_REASONS`,
    and the `detail` that names it.
    """

    envelope: HandOffEnvelope
    timing: TimingDraw
    attainability: AttainabilityResult
    outcome: str
    reason: str | None
    detail: str | None
    vector: VectorEntry | None
    binding: CoordinateBinding


def _refusal_detail(envelope: HandOffEnvelope, violations: Sequence[Violation]) -> str:
    body = "; ".join(f"{list(violation.statistics)}: {violation.detail}" for violation in violations)
    return f"design event {envelope.design_event_id!r} (target {envelope.target_id!r}, attempt {envelope.attempt_index}) violates {body}"


def complete_attempt(
    admitted: AdmittedTarget,
    envelope: HandOffEnvelope,
    binding: CoordinateBinding,
    seed: int,
    plan: TimingPlan | None = None,
) -> CompletedAttempt:
    """Complete one envelope into its terminal state: timing draw, attainability check, then one outcome.

    `plan` is the target's `prepare_timing` result, required for a target whose temporal structure reads a timing copula.
    """
    if reads_timing_copula(admitted) and plan is None:
        raise VectorError(f"target {envelope.target_id!r} reads a timing copula, and no timing plan is given")
    timing = draw_timing(admitted, plan, envelope, seed)

    def terminal(reason: str, detail: str | None, attainability: AttainabilityResult = NOT_CHECKED) -> CompletedAttempt:
        return CompletedAttempt(envelope, timing, attainability, REFUSED, reason, detail, None, binding)

    if envelope.outcome != ADMITTED:
        return terminal(envelope.outcome, envelope.reason)
    if timing.outcome == TIMING_REFUSED:
        return terminal(TIMING_DRAW_REFUSED, timing.reason)
    values = {
        name: float(value)  # type: ignore[arg-type]
        for name, value in (*envelope.target_values.items(), *envelope.companion_values.items())
    }
    attainability = check_attainability(values, binding)
    if attainability.violations:
        return terminal(ATTAINABILITY_VIOLATED, _refusal_detail(envelope, attainability.violations), attainability)
    entry = build_entry(envelope.design_event_id, envelope.target_id, values, binding, timing.delay)
    return CompletedAttempt(envelope, timing, attainability, HANDED_ON, None, None, entry, binding)


@dataclass(frozen=True)
class CompletedModal:
    """The terminal state of a target's modal product: handed on with a vector, or refused with its typed reason."""

    product: ModalProduct
    attainability: AttainabilityResult
    outcome: str
    reason: str | None
    detail: str | None
    vector: VectorEntry | None
    binding: CoordinateBinding


def complete_modal(product: ModalProduct, binding: CoordinateBinding) -> CompletedModal:
    """The modal product through the same binding and constraints as an attempt, with no timing draw."""
    if product.values is None:
        return CompletedModal(product, NOT_CHECKED, REFUSED, product.outcome, product.reason, None, binding)
    values = {**product.values, **(product.companion_values or {})}
    attainability = check_attainability(values, binding)
    if attainability.violations:
        body = "; ".join(f"{list(violation.statistics)}: {violation.detail}" for violation in attainability.violations)
        detail = f"the modal vector of design event {product.design_event_id!r} (target {product.target_id!r}) violates {body}"
        return CompletedModal(product, attainability, REFUSED, ATTAINABILITY_VIOLATED, detail, None, binding)
    entry = build_entry(product.design_event_id, product.target_id, values, binding)
    return CompletedModal(product, attainability, HANDED_ON, None, None, entry, binding)


__all__ = [
    "ATTAINABILITY_VIOLATED",
    "AUDIT_ROLE",
    "AUDIT_STATEMENT",
    "CONSTRAINTS",
    "DRIVERS",
    "HANDED_ON",
    "MAXIMUM_ACCUMULATION",
    "MODAL_REFUSAL_REASONS",
    "NTR_DRIVER",
    "RAIN_DRIVER",
    "REFUSAL_REASONS",
    "REFUSED",
    "TERMINAL_OUTCOMES",
    "AttainabilityResult",
    "AttainableRole",
    "BoundCoordinate",
    "CompletedAttempt",
    "CompletedModal",
    "CoordinateBinding",
    "CoordinateBindingError",
    "StatisticSpec",
    "VectorEntry",
    "VectorError",
    "Violation",
    "bind_coordinates",
    "bind_target",
    "build_entry",
    "check_attainability",
    "complete_attempt",
    "complete_modal",
]
