"""The placement of attempted joint target points on a fitted level set `g(u) = p*`.

A JOINT TARGET is a pair of statistics `(a, b)`. `g` is the per-event joint exceedance (`AND` or `OR`) of the pair at
the marginal non-exceedance levels `u = (u_a, u_b)`, evaluated through the one forward function of
`event_frequency_assessment.multivariate.joint_exceedance_probability` on its `regular_joint_exceedance` route; this
module holds no second evaluator. `p*` is the per-event probability the target's occurrence conversion inverts the
configured return period to.

THE CHART. Both partial derivatives of `g` are non-positive, so the level set is one monotone curve from the edge of the
unit square to the edge, and the anti-diagonal `w = u_a - u_b` parametrizes it once: along the line `u_a = u_b + w`, `g`
falls from its value on the lower-left edge to its value on the upper-right edge, so the level set meets each line once,
and `solve_level_set` finds that point by bracketed inversion. `w` ranges over `(-W, W)`, with `W = 1 - p*` for `AND` and
`W = p*` for `OR`, because a copula equals zero on the lower edges and `u` on the upper ones. One chart covers every
contributing patch of the level set, so no part of it is counted twice.

THE COAREA WEIGHT. Along a regular level set the density of the target subset's law conditional on `g = p*`, with respect
to surface measure, is the copula density `c(u)` over the gradient norm `|grad g|` (the coarea formula). In the chart `w`
the surface element is `|grad g| / |g_a + g_b| dw`, so the conditional thin-band law has chart density
`c(u(w)) / |g_a + g_b|` with no further arc factor, and the density-times-arc-length law has chart density
`c(u(w)) |grad g| / |g_a + g_b|`. The copula density is the mixed derivative of `g` (`c = +d g_a / d u_b` for `AND` and
`-d g_a / d u_b` for `OR`), taken by a central difference of the evaluator's own gradient along the axis farther from the
unit square's edge, so it needs no density function of the evaluator.

THE TABLE. `solve_level_set` solves the level set at `nodes` values of `w`, evaluates the weights there, and keeps the
table. Placement draws one uniform variate from the attempt's `placement` substream, inverts the law's normalised
cumulative weight over the table to a `w`, interpolates the level set there and polishes the point by Newton steps on the
evaluator until its residual `g - p*` is within the solver tolerance, so every placed point is on the level set to that
tolerance; its residual is recorded.

A LEVEL THAT IS NOT REGULAR IS REFUSED, by name, as `placement_refused`: an unresolved bracket (an empty level set), a
gradient with `|g_a + g_b|` below `MIN_SLOPE` (a flat region or a singular fit), a value or density that is not finite,
or a table with no mass. Nothing here snaps to an endpoint or falls back to another law or to the counted query.
"""

from __future__ import annotations

import math
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from typing import Any

import numpy as np
from scipy import optimize

from multidriver_swg.dependence_modelling import regular_exceedance
from multidriver_swg.dependence_modelling.artifact import JointModelArtifact
from multidriver_swg.event_frequency_assessment import multivariate
from multidriver_swg.monte_carlo_design_storms import routes

PLACEMENT_REFUSED = "placement_refused"

DEFAULT_TOLERANCE = 1e-10
DEFAULT_NODES = 1025
MIN_SLOPE = 1e-12

_EDGE = 1e-12
_TRIM = 1e-7
_DENSITY_STEP = 1e-5
_NEWTON_STEPS = 30


class PlacementRefusedError(ValueError):
    """A level that is not regular, or a placement that cannot be resolved, refused as `placement_refused`."""

    reason = PLACEMENT_REFUSED


@dataclass(frozen=True)
class PlacedPoint:
    """One placed point: its marginal levels in the subset's order, its residual `g - p*` and the evaluations it took."""

    u: tuple[float, float]
    residual: float
    iterations: int


@dataclass
class LevelSet:
    """The solved level set of one joint target, as a table over the anti-diagonal chart `w`.

    `subset` is the target's pair of statistics in the order its points are given in, `kind` is `AND` or `OR`, `p_star` the
    per-event probability, `margins` the marginal fits (read by the modal law and by the physical values of a point), and
    `w`, `u_b`, `copula_density`, `slope` (`|g_a + g_b|`) and `gradient_norm` the table. `evaluations` counts the forward
    evaluations spent.
    """

    artifact: JointModelArtifact
    subset: tuple[str, str]
    kind: str
    p_star: float
    evaluator: str | None
    tolerance: float
    margins: Mapping[str, Any] | None
    w: np.ndarray
    u_b: np.ndarray
    copula_density: np.ndarray
    slope: np.ndarray
    gradient_norm: np.ndarray
    evaluations: int = 0
    _cumulative: dict[str, np.ndarray] = field(default_factory=dict, repr=False)
    memo: dict[str, Any] = field(default_factory=dict, repr=False)

    def evaluate(self, u_a: float, u_b: float) -> tuple[float, float, float]:
        """`(g, g_a, g_b)` at a point, through the forward function."""
        self.evaluations += 1
        try:
            result = multivariate.joint_exceedance_probability(
                self.artifact, self.subset, self.kind, (u_a, u_b), evaluator=self.evaluator
            )
        except (multivariate.MultivariateError, regular_exceedance.RegularExceedanceError) as error:
            raise PlacementRefusedError(f"the forward function refused the point {(u_a, u_b)!r}: {error}") from error
        return float(result.probability), float(result.gradient[0]), float(result.gradient[1])

    def density(self, u_a: float, u_b: float) -> float:
        """The copula density of the pair at a point: the mixed derivative of `g`, by a central difference of its gradient.

        The difference runs along the axis farther from the unit square's edge, on the gradient component the other
        axis does not move, so the step is proportionate to a distance that is never small at both coordinates.
        """
        sign = 1.0 if self.kind == regular_exceedance.AND else -1.0
        if min(u_b, 1.0 - u_b) >= min(u_a, 1.0 - u_a):
            step = _DENSITY_STEP * min(u_b, 1.0 - u_b)
            high = self.evaluate(u_a, u_b + step)[1]
            low = self.evaluate(u_a, u_b - step)[1]
        else:
            step = _DENSITY_STEP * min(u_a, 1.0 - u_a)
            high = self.evaluate(u_a + step, u_b)[2]
            low = self.evaluate(u_a - step, u_b)[2]
        return sign * (high - low) / (2.0 * step)

    def cumulative(self, weight_name: str, weight: np.ndarray) -> np.ndarray:
        """The normalised cumulative of `weight` over the table by the trapezoid rule, cached under `weight_name`."""
        cached = self._cumulative.get(weight_name)
        if cached is not None:
            return cached
        if not np.all(np.isfinite(weight)) or np.any(weight < 0.0):
            raise PlacementRefusedError(
                f"the {weight_name} weight of the level set p* = {self.p_star!r} is not finite and non-negative"
            )
        steps = np.diff(self.w) * 0.5 * (weight[1:] + weight[:-1])
        total = float(steps.sum())
        if not (math.isfinite(total) and total > 0.0):
            raise PlacementRefusedError(
                f"the {weight_name} weight of the level set p* = {self.p_star!r} has no mass: its total is {total!r}"
            )
        cumulative = np.concatenate([[0.0], np.cumsum(steps) / total])
        self._cumulative[weight_name] = cumulative
        return cumulative

    def bounds(self, w: float) -> tuple[float, float]:
        """The interval of `u_b` on the line `u_a = u_b + w` that lies inside the open unit square."""
        return max(0.0, -w) + _EDGE, min(1.0, 1.0 - w) - _EDGE

    def point(self, w: float) -> PlacedPoint:
        """The level-set point on the chart value `w`, polished to the solver tolerance, with its residual."""
        low, high = self.bounds(w)
        u_b = float(np.clip(np.interp(w, self.w, self.u_b), low, high))
        iterations = 0
        residual = math.inf
        for _ in range(_NEWTON_STEPS):
            g, g_a, g_b = self.evaluate(u_b + w, u_b)
            iterations += 1
            residual = g - self.p_star
            if abs(residual) <= self.tolerance:
                return PlacedPoint((u_b + w, u_b), residual, iterations)
            slope = g_a + g_b
            if not slope < -MIN_SLOPE:
                break
            step = -residual / slope
            moved = u_b + step
            if not low <= moved <= high:
                break
            u_b = moved
        u_b, residual, extra = self._bisect(w, low, high)
        return PlacedPoint((u_b + w, u_b), residual, iterations + extra)

    def _bisect(self, w: float, low: float, high: float) -> tuple[float, float, int]:
        """The bracketed solution on the line of `w`, the fallback when the polish does not converge."""
        count = 0

        def shifted(u_b: float) -> float:
            nonlocal count
            count += 1
            return self.evaluate(u_b + w, u_b)[0] - self.p_star

        try:
            root = optimize.brentq(shifted, low, high, xtol=1e-15, rtol=4 * np.finfo(float).eps)
        except ValueError as error:
            raise PlacementRefusedError(
                f"the level set p* = {self.p_star!r} is not bracketed on the chart value w = {w!r}: {error}"
            ) from error
        return float(root), shifted(float(root)), count + 1


def _chart_range(kind: str, p_star: float) -> float:
    return (1.0 - p_star) if kind == regular_exceedance.AND else p_star


def solve_level_set(
    artifact: JointModelArtifact,
    subset: Sequence[str],
    kind: str,
    p_star: float,
    *,
    margins: Mapping[str, Any] | None = None,
    evaluator: str | None = None,
    tolerance: float = DEFAULT_TOLERANCE,
    nodes: int = DEFAULT_NODES,
) -> LevelSet:
    """The table of the level set `g = p*` of `subset`, refused as `placement_refused` where it is not regular.

    A subset no registered evaluator admits raises `RegularExceedanceError` before any evaluation.
    """
    subset = tuple(subset)
    if len(subset) != 2:
        raise regular_exceedance.RegularExceedanceError(
            f"a level set is placed on a pair of statistics, and the subset is {list(subset)}"
        )
    regular_exceedance.select(artifact, subset, evaluator)
    if kind not in regular_exceedance.KINDS:
        raise PlacementRefusedError(f"the kind is {kind!r}, and the kinds are {list(regular_exceedance.KINDS)}")
    if not (isinstance(p_star, float | int) and 0.0 < p_star < 1.0):
        raise PlacementRefusedError(f"the per-event probability p* is {p_star!r}: it is strictly inside (0, 1)")
    if not tolerance > 0.0 or nodes < 9:
        raise PlacementRefusedError(
            f"the tolerance is {tolerance!r} and the node count {nodes!r}: they are positive and at least 9"
        )
    limit = _chart_range(kind, float(p_star)) * (1.0 - _TRIM)
    grid = np.linspace(-limit, limit, int(nodes))
    level = LevelSet(
        artifact=artifact,
        subset=(subset[0], subset[1]),
        kind=kind,
        p_star=float(p_star),
        evaluator=evaluator,
        tolerance=float(tolerance),
        margins=margins,
        w=grid,
        u_b=np.empty_like(grid),
        copula_density=np.empty_like(grid),
        slope=np.empty_like(grid),
        gradient_norm=np.empty_like(grid),
    )
    for position, w in enumerate(grid):
        low, high = level.bounds(float(w))

        def shifted(u_b: float, w: float = float(w)) -> float:
            return level.evaluate(u_b + w, u_b)[0] - level.p_star

        try:
            root = float(optimize.brentq(shifted, low, high, xtol=1e-15, rtol=4 * np.finfo(float).eps))
        except ValueError as error:
            raise PlacementRefusedError(
                f"the level set p* = {level.p_star!r} is not bracketed on the chart value w = {float(w)!r}: it is empty "
                f"or not resolved there ({error})"
            ) from error
        u_a = root + float(w)
        g, g_a, g_b = level.evaluate(u_a, root)
        slope = abs(g_a + g_b)
        if not (math.isfinite(g) and math.isfinite(g_a) and math.isfinite(g_b)):
            raise PlacementRefusedError(f"the forward function is not finite at {(u_a, root)!r}")
        if not slope > MIN_SLOPE:
            raise PlacementRefusedError(
                f"the level set p* = {level.p_star!r} is flat or singular at {(u_a, root)!r}: |g_a + g_b| is {slope!r}"
            )
        density = level.density(u_a, root)
        if not math.isfinite(density):
            raise PlacementRefusedError(f"the copula density is not finite at {(u_a, root)!r}")
        level.u_b[position] = root
        level.copula_density[position] = max(density, 0.0)
        level.slope[position] = slope
        level.gradient_norm[position] = math.hypot(g_a, g_b)
    return level


def thin_band_weight(level: LevelSet) -> np.ndarray:
    """The conditional thin-band chart density `c / |g_a + g_b|` at the table's nodes (the coarea weight)."""
    return level.copula_density / level.slope


def arc_length_weight(level: LevelSet) -> np.ndarray:
    """The density-times-arc-length chart density `c |grad g| / |g_a + g_b|` at the table's nodes."""
    return level.copula_density * level.gradient_norm / level.slope


def _place_by_quadrature(name: str, weight: Any) -> Any:
    def place(level: LevelSet, generator: np.random.Generator) -> PlacedPoint:
        cumulative = level.cumulative(name, weight(level))
        w = float(np.interp(float(generator.random()), cumulative, level.w))
        return level.point(w)

    return place


def forward_check(
    level: LevelSet,
    point: PlacedPoint | Sequence[float],
    conversion: str | None = None,
    scale: float | None = None,
    target: str | None = None,
) -> multivariate.JointExceedance:
    """The forward evaluation of a placed vector: its probability and, through `conversion`, its annual return period."""
    u = point.u if isinstance(point, PlacedPoint) else tuple(point)
    return multivariate.joint_exceedance_probability(
        level.artifact,
        level.subset,
        level.kind,
        u,
        conversion=conversion,
        scale=scale,
        target=target,
        evaluator=level.evaluator,
    )


routes.PLACEMENT_LAWS.register(
    routes.PlacementLaw(
        name=routes.CONDITIONAL_THIN_BAND,
        law=(
            "the target subset's copula law conditional on g = p* in the limit of a symmetric probability band: "
            "chart density c(u(w)) / |g_a + g_b| over the anti-diagonal chart w = u_a - u_b, the coarea weight"
        ),
        samplers=(routes.QUADRATURE_INVERSE_CDF,),
        benchmark=(
            "a two-sample comparison of the attempted points with unconditional draws kept in a band of g around p*, "
            "and the exact conditional law of the independence copula"
        ),
        place=_place_by_quadrature(routes.CONDITIONAL_THIN_BAND, thin_band_weight),
    ),
    shipped=True,
)
routes.PLACEMENT_LAWS.register(
    routes.PlacementLaw(
        name=routes.DENSITY_ARC_LENGTH,
        law=(
            "the copula density along the level set by arc length: chart density c(u(w)) |grad g| / |g_a + g_b| over "
            "the anti-diagonal chart"
        ),
        samplers=(routes.QUADRATURE_INVERSE_CDF,),
        benchmark="quadrature of the law's own weight along the level set, computed without the placement code",
        place=_place_by_quadrature(routes.DENSITY_ARC_LENGTH, arc_length_weight),
    ),
    shipped=True,
)

__all__ = [
    "DEFAULT_NODES",
    "DEFAULT_TOLERANCE",
    "MIN_SLOPE",
    "PLACEMENT_REFUSED",
    "LevelSet",
    "PlacedPoint",
    "PlacementRefusedError",
    "arc_length_weight",
    "forward_check",
    "solve_level_set",
    "thin_band_weight",
]
