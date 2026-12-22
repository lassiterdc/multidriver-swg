"""The target level of a configured target: what its target definition says its fitted level is.

`resolve_target_level` dispatches on the target definition the configuration resolved, through the registry in
`routes`, and runs that definition's own check on the level it returns. Two definitions ship, and each registers here
through the registry's contract:

`fitted_level` (the default). A univariate formulation reads the selected fit's annual inverse at the configured return
period `T`, and a `T` outside the fit's valid support is refused by name. A joint formulation reads the inverse
of the selected occurrence conversion to the per-event probability `p*` at which its level set is drawn
(`p* = -log1p(-1/T)/lambda` under `poisson_annual`) and goes to placement. Its check is that the conversion's forward
function returns `T` from `p*`.

`componentwise_marginal_levels` (`MCDS-AND` only). Every target statistic takes its own fit's annual inverse at `T`; no
`p*`, level set or placement is computed. The level carries one marginal label per statistic and no joint return
period, because it is not on a joint level set, and its check is that each component equals its marginal inverse. It
reads no occurrence record.
"""

from __future__ import annotations

import math
from dataclasses import dataclass

from multidriver_swg.event_frequency_assessment import conversions
from multidriver_swg.monte_carlo_design_storms import routes
from multidriver_swg.monte_carlo_design_storms.design_inputs import AdmittedTarget

UNIVARIATE_LEVEL = "univariate"
JOINT_LEVEL_SET = "joint_level_set"
COMPONENTWISE = "componentwise"

# The relative error with which a conversion's forward function must return the period its inverse was given.
ROUND_TRIP_TOLERANCE = 1e-9


class TargetLevelError(ValueError):
    """A target level that cannot be stated, naming the target, the statistic and the return period."""


@dataclass(frozen=True)
class TargetLevel:
    """What a target's definition resolves its level to.

    `values` holds the physical level of each statistic for a univariate or component-wise level and is None for a joint
    level set, whose points placement draws on `p_star`. `labels` holds one marginal label per statistic for a
    component-wise level, and `return_period` is the joint or univariate return period the level is labelled with, None
    for a component-wise level, which carries no joint return period.
    """

    kind: str
    values: dict[str, float] | None
    p_star: float | None
    labels: dict[str, str] | None
    return_period: float | None
    conversion: str | None
    scale: float | None


def _annual_inverse(admitted: AdmittedTarget, statistic: str) -> float:
    target = admitted.target
    margin = admitted.margins[statistic]
    assert margin.annual_inverse is not None
    try:
        value = float(margin.annual_inverse(target.return_period))
    except ValueError as error:
        raise TargetLevelError(
            f"target {target.index}: the fit {margin.identifier!r} of statistic {statistic!r} states no level at the "
            f"return period of {target.return_period:g} years: {error}"
        ) from error
    if not math.isfinite(value):
        raise TargetLevelError(
            f"target {target.index}: the annual inverse of the fit {margin.identifier!r} at {target.return_period:g} years is {value!r}"
        )
    return value


def _resolve_fitted_level(admitted: AdmittedTarget) -> TargetLevel:
    target = admitted.target
    if admitted.formulation.level_read == routes.UNIVARIATE:
        (statistic,) = target.statistics
        return TargetLevel(
            UNIVARIATE_LEVEL,
            {statistic: _annual_inverse(admitted, statistic)},
            None,
            None,
            target.return_period,
            None,
            None,
        )
    assert admitted.conversion is not None and admitted.scale is not None
    try:
        p_star = conversions.inverse(
            admitted.conversion.name, target.return_period, admitted.scale, target=target.return_period_scale.value
        )
    except conversions.ConversionError as error:
        raise TargetLevelError(f"target {target.index}: {error}") from error
    return TargetLevel(
        JOINT_LEVEL_SET, None, p_star, None, target.return_period, admitted.conversion.name, admitted.scale
    )


def _check_fitted_level(level: TargetLevel, admitted: AdmittedTarget) -> None:
    target = admitted.target
    if level.kind == UNIVARIATE_LEVEL:
        return
    assert level.p_star is not None and level.conversion is not None and level.scale is not None
    period = conversions.forward(level.conversion, level.p_star, level.scale)
    if not abs(period - target.return_period) <= ROUND_TRIP_TOLERANCE * target.return_period:
        raise TargetLevelError(
            f"target {target.index}: the per-event probability {level.p_star!r} returns the annual return period "
            f"{period!r} through {level.conversion!r}, not {target.return_period!r}"
        )


def _resolve_componentwise(admitted: AdmittedTarget) -> TargetLevel:
    target = admitted.target
    values = {name: _annual_inverse(admitted, name) for name in target.statistics}
    labels = dict.fromkeys(target.statistics, f"marginal annual return period {target.return_period:g} years")
    return TargetLevel(COMPONENTWISE, values, None, labels, None, None, None)


def _check_componentwise(level: TargetLevel, admitted: AdmittedTarget) -> None:
    target = admitted.target
    assert level.values is not None and level.labels is not None
    if level.p_star is not None or level.return_period is not None:
        raise TargetLevelError(
            f"target {target.index}: a component-wise level carries no p* and no joint return period"
        )
    if set(level.labels) != set(target.statistics):
        raise TargetLevelError(
            f"target {target.index}: a component-wise level carries one marginal label per statistic"
        )
    for name in target.statistics:
        expected = _annual_inverse(admitted, name)
        if level.values[name] != expected:
            raise TargetLevelError(
                f"target {target.index}: the component {name!r} is {level.values[name]!r}, and its marginal inverse is {expected!r}"
            )


def resolve_target_level(admitted: AdmittedTarget) -> TargetLevel:
    """The level of `admitted`, by its resolved target definition, after that definition's own check."""
    target = admitted.target
    entry = routes.TARGET_DEFINITIONS.get(target.target_definition.value)
    if target.formulation not in entry.formulations:
        raise TargetLevelError(
            f"target {target.index}: the target definition {entry.name!r} applies to {list(entry.formulations)}, not to {target.formulation!r}"
        )
    level = entry.resolve(admitted)
    entry.check(level, admitted)
    return level  # type: ignore[return-value]


routes.TARGET_DEFINITIONS.register(
    routes.TargetDefinition(
        name=routes.FITTED_LEVEL,
        inputs={
            routes.UNIVARIATE: (routes.MARGINAL_FIT,),
            routes.JOINT: (routes.MARGINAL_FIT, routes.DESIGN_STORM_COPULA, routes.OCCURRENCE_RECORD),
        },
        formulations=(routes.MCDS_U, routes.MCDS_AND, routes.MCDS_OR),
        label="the configured return period, annual exceedance",
        check=_check_fitted_level,
        resolve=_resolve_fitted_level,
    ),
    shipped=True,
)
routes.TARGET_DEFINITIONS.register(
    routes.TargetDefinition(
        name=routes.COMPONENTWISE_MARGINAL_LEVELS,
        inputs={routes.JOINT: (routes.MARGINAL_FIT,)},
        formulations=(routes.MCDS_AND,),
        label="one marginal return period per statistic and no joint return period",
        check=_check_componentwise,
        resolve=_resolve_componentwise,
    ),
    shipped=True,
)

__all__ = [
    "COMPONENTWISE",
    "JOINT_LEVEL_SET",
    "ROUND_TRIP_TOLERANCE",
    "UNIVARIATE_LEVEL",
    "TargetLevel",
    "TargetLevelError",
    "resolve_target_level",
]
