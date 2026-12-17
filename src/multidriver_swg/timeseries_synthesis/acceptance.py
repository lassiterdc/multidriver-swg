"""The acceptance-policy decision: every number the acceptance gate and the stop rule of the attempt loop read.

One decision, `acceptance_policy`, is registered with `DECISIONS` when this module is imported. It has no default, so a
run selects a route explicitly, and it has two routes:

- `current_three_checks` declares `attempt_limit`, `rtol`, `atol` and `max_length_hours`, and the three settings of the
  optional checks: `outside_event_type` and `lag_out_of_bound` (whether each check is on) and `lag_bound_hours` (the
  bound the lag check reads);
- `legacy_attainment_only` declares the first four only: attainment and the legacy window constraints are its whole
  policy, so it has no optional check to switch.

A parameter has no default, so the selection preflight refuses a configuration that omits one, naming the decision and
the field. `legacy_attainment_only` is the legacy policy and `current_three_checks` the current one.

A route function takes the declared parameters of its selection and returns the `AcceptancePolicy` value the gate and the
orchestrator read; it checks each value against its support and draws nothing.

Not established: that a tolerance or a length is physically sensible for a run's events. The route accepts every finite
value inside the support the field states.
"""

from __future__ import annotations

import math
import numbers
from collections.abc import Mapping
from dataclasses import dataclass

from multidriver_swg.run_configuration.routes import RouteEntry
from multidriver_swg.timeseries_synthesis.decisions import (
    DECISIONS,
    Decision,
    RouteDeclaration,
    SelectionPolicy,
)

__all__ = [
    "ACCEPTANCE_POLICY_DECISION",
    "ACCEPTANCE_POLICY_DECISION_RECORD",
    "CURRENT_THREE_CHECKS",
    "LEGACY_ATTAINMENT_ONLY",
    "AcceptanceError",
    "AcceptancePolicy",
    "current_three_checks",
    "legacy_attainment_only",
]

ACCEPTANCE_POLICY_DECISION = "acceptance_policy"
CURRENT_THREE_CHECKS = "current_three_checks"
LEGACY_ATTAINMENT_ONLY = "legacy_attainment_only"


class AcceptanceError(ValueError):
    """A parameter value the acceptance policy refuses; `decision` and `field` name what was refused."""

    def __init__(self, field: str, message: str) -> None:
        super().__init__(f"decision {ACCEPTANCE_POLICY_DECISION!r}, field {field!r}: {message}")
        self.decision = ACCEPTANCE_POLICY_DECISION
        self.field = field


@dataclass(frozen=True)
class AcceptancePolicy:
    """The resolved numbers of one acceptance policy.

    `route` names the policy. `attempt_limit` bounds the attempts of a candidate; `rtol` and `atol` are the attainment
    tolerances and `max_length_hours` the maximum series length. `outside_event_type`, `lag_out_of_bound` and
    `lag_bound_hours` are the optional-check settings of `current_three_checks` and are None under
    `legacy_attainment_only`, which has no optional check.
    """

    route: str
    attempt_limit: int
    rtol: float
    atol: float
    max_length_hours: float
    outside_event_type: bool | None = None
    lag_out_of_bound: bool | None = None
    lag_bound_hours: float | None = None


def _finite(parameters: Mapping[str, object], field: str) -> float:
    """Return parameter `field` as a finite float, refusing a bool, a non-number and a non-finite number."""
    value = parameters[field]
    if isinstance(value, bool) or not isinstance(value, numbers.Real):
        raise AcceptanceError(field, f"{value!r} is not a finite number")
    number = float(value)
    if not math.isfinite(number):
        raise AcceptanceError(field, f"{value!r} is not a finite number")
    return number


def _core(route: str, parameters: Mapping[str, object]) -> dict[str, object]:
    """Return the four parameters both routes declare, each checked against its support."""
    limit = parameters["attempt_limit"]
    if isinstance(limit, bool) or not isinstance(limit, numbers.Integral) or limit < 1:
        raise AcceptanceError("attempt_limit", f"{limit!r} is not a positive integer")
    rtol = _finite(parameters, "rtol")
    atol = _finite(parameters, "atol")
    for field, value in (("rtol", rtol), ("atol", atol)):
        if value < 0:
            raise AcceptanceError(field, f"{value!r} is a tolerance and is at least zero")
    length = _finite(parameters, "max_length_hours")
    if length <= 0:
        raise AcceptanceError("max_length_hours", f"{length!r} is a length and is above zero")
    return {"route": route, "attempt_limit": int(limit), "rtol": rtol, "atol": atol, "max_length_hours": length}


def legacy_attainment_only(parameters: Mapping[str, object]) -> AcceptancePolicy:
    """Return the legacy policy: attainment at the stated tolerances and the legacy window constraints, no optional check."""
    return AcceptancePolicy(**_core(LEGACY_ATTAINMENT_ONLY, parameters))  # type: ignore[arg-type]


def current_three_checks(parameters: Mapping[str, object]) -> AcceptancePolicy:
    """Return the current policy: the three checks plus the optional `outside_event_type` and `lag_out_of_bound` as stated."""
    core = _core(CURRENT_THREE_CHECKS, parameters)
    flags: dict[str, object] = {}
    for field in ("outside_event_type", "lag_out_of_bound"):
        value = parameters[field]
        if not isinstance(value, bool):
            raise AcceptanceError(field, f"{value!r} is not a bool")
        flags[field] = value
    bound = _finite(parameters, "lag_bound_hours")
    if bound < 0:
        raise AcceptanceError("lag_bound_hours", f"{bound!r} is a bound and is at least zero")
    return AcceptancePolicy(**core, **flags, lag_bound_hours=bound)  # type: ignore[arg-type]


_CORE_PARAMETERS: dict[str, type] = {
    "attempt_limit": int,
    "rtol": float,
    "atol": float,
    "max_length_hours": float,
}

ACCEPTANCE_POLICY_DECISION_RECORD = DECISIONS.register(
    Decision(
        ACCEPTANCE_POLICY_DECISION,
        (
            RouteDeclaration(
                entry=RouteEntry(
                    ACCEPTANCE_POLICY_DECISION,
                    CURRENT_THREE_CHECKS,
                    current_three_checks,
                    (),
                ),
                outcome_type=AcceptancePolicy,
                parameters={
                    **_CORE_PARAMETERS,
                    "outside_event_type": bool,
                    "lag_out_of_bound": bool,
                    "lag_bound_hours": float,
                },
                applicability="every candidate; the run states whether each optional check is on",
            ),
            RouteDeclaration(
                entry=RouteEntry(
                    ACCEPTANCE_POLICY_DECISION,
                    LEGACY_ATTAINMENT_ONLY,
                    legacy_attainment_only,
                    (
                        "Only attainment and the legacy window constraints are checked, so a series that is "
                        "physically infeasible, lies outside its event type or places its lag out of bound is accepted.",
                    ),
                ),
                outcome_type=AcceptancePolicy,
                parameters=dict(_CORE_PARAMETERS),
                applicability="every candidate",
            ),
        ),
        SelectionPolicy.EXPLICIT,
    )
)
