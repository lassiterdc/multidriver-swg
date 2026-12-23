"""The most likely design storm: the modal product of a target, computed once, with no attempt.

A target that selects `most_likely_design_storm` gets one multi-driver event derived from its return-period copula
alone, published beside and never inside its Monte Carlo sample: it is no attempt, enters none of the four attempt counts
and has no attempt index, so its identity is derived from the target identifier and the product kind.

- a JOINT target's event is the level-set point of highest joint density, the copula density times the margins' densities
  in physical statistic units, `c(u_a, u_b) f_a(x_a) f_b(x_b)` with `x = Q(u)`; the maximum is found over the chart table
  of the solved level set by its best node and a bounded refinement around it;
- a UNIVARIATE target's event is its univariate level, and a COMPONENT-WISE target's the vector of its marginal levels;
- every companion is set at its conditional mode: the companion values that maximise the copula density at the target
  values times the companions' densities in physical units, which is the density of the companions given the targets
  when the companions are every statistic the targets leave. A companion set that leaves a statistic of the copula out
  has no such mode, and the product is refused.

A product that cannot be computed (a missing density, a flat or non-finite objective, a refused level set) is recorded as
refused with `modal_point_refused` and its reason, never replaced by another point. `most_likely_point` is also a
placement law: it places every realization of a target at that same point and draws nothing.
"""

from __future__ import annotations

import math
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any

import numpy as np
from scipy import optimize
from scipy.special import expit

from multidriver_swg.monte_carlo_design_storms import routes
from multidriver_swg.monte_carlo_design_storms.design_inputs import AdmittedTarget
from multidriver_swg.monte_carlo_design_storms.placement import LevelSet, PlacedPoint, PlacementRefusedError
from multidriver_swg.monte_carlo_design_storms.sampling_config import modal_event_id
from multidriver_swg.monte_carlo_design_storms.target_level import TargetLevel

MODAL_POINT_REFUSED = "modal_point_refused"
ADMITTED = "admitted"

_COMPANION_SCAN = 801
_COMPANION_SPAN = 14.0
_MODE_KEY = "modal_point"


class ModalPointRefusedError(ValueError):
    """A modal point that cannot be computed, refused as `modal_point_refused`."""

    reason = MODAL_POINT_REFUSED


@dataclass(frozen=True)
class ModalPoint:
    """The level-set point of highest physical joint density: its levels, its chart value and the log density there."""

    u: tuple[float, float]
    w: float
    log_density: float


@dataclass(frozen=True)
class ModalProduct:
    """The modal product of one target, or its refusal.

    `values` holds the physical value of each target statistic and `companion_values` that of each companion, `probabilities`
    their copula-space coordinates, and `joint_density` the physical joint density of a joint target's modal point.
    `outcome` is `admitted` or `modal_point_refused`, with the reason in `reason`.
    """

    design_event_id: str
    target_id: str
    magnitude_key: str
    outcome: str
    reason: str | None
    values: dict[str, float] | None
    companion_values: dict[str, float] | None
    probabilities: dict[str, float] | None
    joint_density: float | None
    routes: dict[str, str | None]

    def to_dict(self) -> dict[str, Any]:
        """The product as plain data."""
        return {
            "design_event_id": self.design_event_id,
            "target_id": self.target_id,
            "magnitude_key": self.magnitude_key,
            "outcome": self.outcome,
            "reason": self.reason,
            "values": self.values,
            "companion_values": self.companion_values,
            "probabilities": self.probabilities,
            "joint_density": self.joint_density,
            "routes": self.routes,
        }


def _log(value: float) -> float:
    return math.log(value) if value > 0.0 and math.isfinite(value) else -math.inf


def _margin_functions(margins: Mapping[str, Any] | None, statistic: str) -> tuple[Any, Any]:
    margin = None if margins is None else margins.get(statistic)
    if margin is None or margin.quantile is None or margin.pdf is None:
        raise ModalPointRefusedError(
            f"the margin of statistic {statistic!r} states no quantile and density, which the modal point reads"
        )
    return margin.quantile, margin.pdf


def modal_point(level: LevelSet) -> ModalPoint:
    """The point of the level set with the highest physical joint density, found once per level set and cached."""
    cached = level.memo.get(_MODE_KEY)
    if cached is not None:
        return cached
    quantile_a, pdf_a = _margin_functions(level.margins, level.subset[0])
    quantile_b, pdf_b = _margin_functions(level.margins, level.subset[1])

    def log_density(density: float, u_a: float, u_b: float) -> float:
        return _log(density) + _log(pdf_a(quantile_a(u_a))) + _log(pdf_b(quantile_b(u_b)))

    scores = np.array(
        [
            log_density(float(c), float(b) + float(w), float(b))
            for c, b, w in zip(level.copula_density, level.u_b, level.w, strict=True)
        ]
    )
    if not np.any(np.isfinite(scores)):
        raise ModalPointRefusedError(
            f"the joint density is zero or not finite along the level set p* = {level.p_star!r}"
        )
    best = int(np.argmax(scores))
    low = float(level.w[max(best - 1, 0)])
    high = float(level.w[min(best + 1, len(level.w) - 1)])

    def negative(w: float) -> float:
        try:
            point = level.point(float(w))
            score = log_density(level.density(*point.u), *point.u)
        except PlacementRefusedError:
            return math.inf
        return -score if math.isfinite(score) else math.inf

    refined = optimize.minimize_scalar(negative, bounds=(low, high), method="bounded", options={"xatol": 1e-12})
    w = float(refined.x) if refined.success and -refined.fun >= scores[best] else float(level.w[best])
    point = level.point(w)
    result = ModalPoint(point.u, w, log_density(level.density(*point.u), *point.u))
    level.memo[_MODE_KEY] = result
    return result


def _place_modal(level: LevelSet, generator: np.random.Generator) -> PlacedPoint:
    """The most likely point as a placement: every realization sits at the modal point and no variate is drawn."""
    del generator
    try:
        mode = modal_point(level)
    except ModalPointRefusedError as error:
        raise PlacementRefusedError(str(error)) from error
    return level.point(mode.w)


def conditional_mode(admitted: AdmittedTarget, given: Mapping[str, float]) -> dict[str, float]:
    """The copula coordinate of each companion at its conditional mode given the targets' coordinates `given`.

    The objective is the copula density at the full coordinate times the companions' densities in physical units, so the
    mode is that of the companions' physical-unit density given the targets. Companions that leave a statistic of the
    copula out are refused, because that statistic would have to be integrated out.
    """
    copula = admitted.copula
    assert copula is not None
    names = copula.statistics
    companions = admitted.target.companions
    left = [name for name in names if name not in given and name not in companions]
    if left:
        raise ModalPointRefusedError(
            f"the companions {list(companions)} leave the statistics {left} of the copula out, so the conditional mode of the companions is not defined"
        )
    functions = {name: _margin_functions(admitted.margins, name) for name in companions}
    vine = copula.vinecop()
    given_positions = {names.index(name): float(u) for name, u in given.items()}
    positions = [names.index(name) for name in companions]

    def objective(z: np.ndarray) -> float:
        u = expit(np.asarray(z, dtype=float))
        full = np.empty(len(names))
        for position, value in given_positions.items():
            full[position] = value
        for position, value in zip(positions, u, strict=True):
            full[position] = value
        density = float(vine.pdf(full.reshape(1, -1))[0])
        score = _log(density)
        for name, value in zip(companions, u, strict=True):
            quantile, pdf = functions[name]
            score += _log(pdf(quantile(float(value))))
        return -score if math.isfinite(score) else math.inf

    if len(companions) == 1:
        grid = np.linspace(-_COMPANION_SPAN, _COMPANION_SPAN, _COMPANION_SCAN)
        values = np.array([objective(np.array([z])) for z in grid])
        if not np.any(np.isfinite(values)):
            raise ModalPointRefusedError("the companion's conditional density is zero or not finite everywhere")
        best = int(np.argmin(values))
        bounds = (float(grid[max(best - 1, 0)]), float(grid[min(best + 1, len(grid) - 1)]))
        refined = optimize.minimize_scalar(
            lambda z: objective(np.array([z])), bounds=bounds, method="bounded", options={"xatol": 1e-12}
        )
        z = float(refined.x) if refined.fun <= values[best] else float(grid[best])
        solutions = [np.array([z])]
    else:
        solutions = []
        for start in (0.0, -1.0, 1.0):
            run = optimize.minimize(
                objective,
                np.full(len(companions), start),
                method="Nelder-Mead",
                options={"xatol": 1e-10, "fatol": 1e-12, "maxiter": 4000},
            )
            if math.isfinite(run.fun):
                solutions.append(np.asarray(run.x))
        if not solutions:
            raise ModalPointRefusedError("the companions' conditional density is zero or not finite from every start")
        solutions = [min(solutions, key=objective)]
    u = expit(solutions[0])
    return {name: float(value) for name, value in zip(companions, u, strict=True)}


def modal_product(
    admitted: AdmittedTarget, level: TargetLevel, level_set: LevelSet | None, refusal: str | None = None
) -> ModalProduct:
    """The modal product of `admitted`, computed once, or recorded as refused with `modal_point_refused`.

    `level_set` is the solved level set of a joint target, and `refusal` the reason it could not be solved.
    """
    target = admitted.target
    identity = {
        "design_event_id": modal_event_id(target),
        "target_id": target.target_id,
        "magnitude_key": target.magnitude_key,
        "routes": target.routes_record(),
    }

    def refused(reason: str) -> ModalProduct:
        return ModalProduct(
            outcome=MODAL_POINT_REFUSED,
            reason=reason,
            values=None,
            companion_values=None,
            probabilities=None,
            joint_density=None,
            **identity,
        )

    try:
        probabilities: dict[str, float] = {}
        density = None
        if level.values is not None:
            values = dict(level.values)
            if target.companions:
                for name in target.statistics:
                    cdf = admitted.margins[name].cdf
                    assert cdf is not None
                    probabilities[name] = float(cdf(values[name]))
        else:
            if level_set is None:
                return refused(refusal or "the level set is not available")
            mode = modal_point(level_set)
            probabilities = dict(zip(target.statistics, mode.u, strict=True))
            values = {name: float(admitted.margins[name].quantile(u)) for name, u in probabilities.items()}  # type: ignore[misc]
            density = math.exp(mode.log_density)
        companion_values: dict[str, float] = {}
        if target.companions:
            modes = conditional_mode(admitted, {name: probabilities[name] for name in target.statistics})
            probabilities.update(modes)
            companion_values = {name: float(admitted.margins[name].quantile(u)) for name, u in modes.items()}  # type: ignore[misc]
    except (ModalPointRefusedError, PlacementRefusedError, ValueError) as error:
        return refused(str(error))
    return ModalProduct(
        outcome=ADMITTED,
        reason=None,
        values=values,
        companion_values=companion_values,
        probabilities=probabilities,
        joint_density=density,
        **identity,
    )


routes.PLACEMENT_LAWS.register(
    routes.PlacementLaw(
        name=routes.MOST_LIKELY_POINT,
        law=(
            "every realization of a target at the level-set point of highest joint density, the copula density times the "
            "marginal densities in physical statistic units"
        ),
        samplers=(routes.MODAL_OPTIMISER,),
        benchmark="an optimiser of the same density over the level set that shares no code with the placement",
        place=_place_modal,
    ),
    shipped=True,
)

__all__ = [
    "ADMITTED",
    "MODAL_POINT_REFUSED",
    "ModalPoint",
    "ModalPointRefusedError",
    "ModalProduct",
    "conditional_mode",
    "modal_point",
    "modal_product",
]
