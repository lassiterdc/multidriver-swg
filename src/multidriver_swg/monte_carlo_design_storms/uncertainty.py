"""The uncertainty of a target's level at its configured return period: a resample plan and the level intervals.

The configured return period carries no interval; the LEVEL does. Every realization sits at the point-fit level, and
beside each target this module states the interval of the level at the configured period, under the scope
`return_level_at_configured_period`.

THE UNIVARIATE INTERVAL (`univariate_interval`) reads a selected fit's stored replicates, each with its own parameters
and valid domain, and takes the annual inverse at the period of each. It needs no plan: the replicates were drawn when the
fit was made. A replicate that holds no fit is counted invalid, and a replicate whose own domain refuses the period is
counted unsupported, each with its reason; neither is replaced.

THE RESAMPLE PLAN (`build_resample_plan`) is the joint interval's one source of replicates. For one joint target it holds
one versioned list of replicates, each a shared replicate identifier and the list of record years the replicate is
refitted on. The years are drawn through the registered resampling scheme (`record_year_bootstrap` unless a target names
another) from ALL the observed record years, zero-event years included, from a stream keyed on the run's seed and the
target, so a rerun reproduces the plan byte for byte. The plan's scope states whether the occurrence count is resampled
with the years (`resampled_rate`) or the rate is held at the point fit (`fixed_rate`, whose intervals are labelled
conditional on the rate). The plan is published with the interval, and every owner's refit callable is given the plan's
year list for its replicate.

THE JOINT INTERVAL (`joint_interval`) pairs the refits of the owners with the plan BY REPLICATE IDENTIFIER and never by
position: the refits may arrive in any order and the result is the one the plan's order gives, a plan replicate without a
refit is counted invalid, and a refit that names no plan replicate, or one refitted on years other than the plan's, is
refused. Each replicate holds its own margins, copula and (under `resampled_rate`) annualising scale, so its own
per-event probability `p*` and its own level set. The loading direction is FROZEN in physical statistic units before any
replicate is read: an origin, per-axis scales and the ray through the point-fit placed vector, fixed in that chart for
every replicate. Each replicate's margins map the ray's points into its own uniform coordinates, and the crossing is
found along the frozen ray where the replicate's forward exceedance equals its `p*`; no ray is defined in a replicate's
uniform coordinates. The direction's components are positive, so the exceedance falls monotonically along the ray and a
replicate has at most one crossing; a ray whose crossing lies outside the common support is counted with its reason.
The interval is pointwise along the direction, not a confidence region.

WITHHELD STATES. An interval whose valid share of the plan's replicates is below the configured minimum is withheld with
the state `valid_share_below_minimum`; one over no replicate is withheld as `no_replicates`; one whose bounds coincide is
withheld as `zero_width`. A withheld interval states no bound, so no zero-width interval is ever published.
"""

from __future__ import annotations

import math
from collections.abc import Callable, Hashable, Iterable, Mapping, Sequence
from dataclasses import dataclass

import numpy as np
from scipy import optimize

from multidriver_swg.dependence_modelling import regular_exceedance
from multidriver_swg.dependence_modelling.artifact import JointModelArtifact
from multidriver_swg.event_frequency_assessment import conversions, multivariate
from multidriver_swg.event_frequency_assessment.fit import INTERVAL_LEVEL, FitError, FittedStatistic
from multidriver_swg.event_occurrence_modelling.observed_occurrence import (
    RECORD_YEAR_BOOTSTRAP,
    draw_years,
    resampling_scheme,
)
from multidriver_swg.monte_carlo_design_storms import routes
from multidriver_swg.monte_carlo_design_storms.design_inputs import AdmittedTarget, MarginFit
from multidriver_swg.monte_carlo_design_storms.sampling_config import RULE_NAME, TargetConfig
from multidriver_swg.monte_carlo_design_storms.target_level import resolve_target_level
from multidriver_swg.run_configuration import seeded_generator

INTERVAL_SCOPE = "return_level_at_configured_period"
PLAN_VERSION = 1
RESAMPLE_STREAM = "resample_plan"

# The resample plan's rate scopes.
FIXED_RATE = "fixed_rate"
RESAMPLED_RATE = "resampled_rate"
RATE_SCOPES = (FIXED_RATE, RESAMPLED_RATE)
CONDITIONAL_ON_RATE = "conditional_on_rate"
RATE_RESAMPLED = "rate_resampled"

# The state of an interval: published, or withheld with its type.
PUBLISHED = "published"
WITHHELD_NO_REPLICATES = "no_replicates"
WITHHELD_VALID_SHARE = "valid_share_below_minimum"
WITHHELD_ZERO_WIDTH = "zero_width"
WITHHELD_STATES = (WITHHELD_NO_REPLICATES, WITHHELD_VALID_SHARE, WITHHELD_ZERO_WIDTH)

# Why a replicate is counted invalid.
NO_FIT = "no_fit"
UNSUPPORTED_PERIOD = "unsupported_period"
MISSING_REFIT = "missing_refit"
REFIT_FAILED = "refit_failed"
NO_CROSSING = "no_crossing_in_common_support"
EVALUATOR_REFUSED = "evaluator_refused"
INVALID_RATE = "invalid_rate"

# The percentile positions the fits' intervals read, kept equal to `event_frequency_assessment.fit`'s plotting convention.
QUANTILE_METHOD = "weibull"

DEFAULT_SPAN = (0.05, 20.0)
DEFAULT_NODES = 97
_EDGE = 1e-12


class UncertaintyError(ValueError):
    """A plan, refit, direction or interval request this module refuses, naming the offending value."""


def _share(value: object, name: str) -> float:
    if isinstance(value, bool) or not isinstance(value, int | float) or not 0.0 < float(value) <= 1.0:
        raise UncertaintyError(f"{name} is {value!r}: it is a share in (0, 1]")
    return float(value)


# ---------------------------------------------------------------------------------------------------------------
# The resample plan
# ---------------------------------------------------------------------------------------------------------------


@dataclass(frozen=True)
class PlanReplicate:
    """One replicate of a plan: its identifier, shared by every owner's refit, and the record years it is refitted on."""

    replicate_id: str
    years: tuple[Hashable, ...]


@dataclass(frozen=True)
class ResamplePlan:
    """The versioned resample plan of one joint target.

    `record_years` are all the observed record years, zero-event years included, and each replicate's `years` is drawn
    from them by `scheme` with the `seed_origin` stream. `scope` is `fixed_rate` or `resampled_rate`.
    """

    version: int
    target_id: str
    scheme: str
    scope: str
    record_years: tuple[Hashable, ...]
    replicates: tuple[PlanReplicate, ...]
    draw_law: str
    seed_use: str
    seed_origin: Mapping[str, object]

    def replicate(self, replicate_id: str) -> PlanReplicate:
        """The plan's replicate `replicate_id`, refusing an identifier the plan does not hold."""
        for item in self.replicates:
            if item.replicate_id == replicate_id:
                return item
        raise UncertaintyError(f"the plan of {self.target_id!r} holds no replicate {replicate_id!r}")

    def to_record(self) -> dict[str, object]:
        """The plan as the document published with the interval."""
        return {
            "version": self.version,
            "target_id": self.target_id,
            "scheme": self.scheme,
            "scope": self.scope,
            "draw_law": self.draw_law,
            "seed_use": self.seed_use,
            "seed_origin": dict(self.seed_origin),
            "record_years": list(self.record_years),
            "replicates": [{"replicate_id": item.replicate_id, "years": list(item.years)} for item in self.replicates],
        }


def build_resample_plan(
    target: TargetConfig,
    record_years: Sequence[Hashable],
    replicates: int,
    *,
    seed: int,
    scope: str = FIXED_RATE,
    scheme: str = RECORD_YEAR_BOOTSTRAP,
) -> ResamplePlan:
    """The plan of `replicates` year lists drawn from `record_years` for the joint `target`, from the run's `seed`.

    `record_years` lists every observed record year once, zero-event years included. The stream is keyed on the run's
    seed and the target's identifier, so the plan does not depend on the other targets or the order they run in.
    """
    if scope not in RATE_SCOPES:
        raise UncertaintyError(f"the plan scope is {scope!r}, and the scopes are {list(RATE_SCOPES)}")
    if isinstance(replicates, bool) or not isinstance(replicates, int) or replicates < 1:
        raise UncertaintyError(f"the replicate count is {replicates!r}: it is a positive whole number")
    chosen = resampling_scheme(scheme)
    chosen.check(record_years)
    generator, origin = seeded_generator(seed, RULE_NAME, {"target_id": target.target_id, "substream": RESAMPLE_STREAM})
    drawn = tuple(
        PlanReplicate(f"{target.target_id}:r{index:05d}", draw_years(record_years, generator, scheme))
        for index in range(replicates)
    )
    return ResamplePlan(
        version=PLAN_VERSION,
        target_id=target.target_id,
        scheme=scheme,
        scope=scope,
        record_years=tuple(record_years),
        replicates=drawn,
        draw_law=chosen.draw_law,
        seed_use=chosen.seed_use,
        seed_origin=origin.to_document(),
    )


# ---------------------------------------------------------------------------------------------------------------
# Intervals
# ---------------------------------------------------------------------------------------------------------------


@dataclass(frozen=True)
class ReplicateOutcome:
    """What one replicate contributed: its levels, or the reason it was counted invalid."""

    replicate_id: str
    levels: tuple[float, ...] | None
    reason: str | None = None
    detail: str | None = None

    @property
    def valid(self) -> bool:
        """Whether the replicate stated a level."""
        return self.levels is not None


@dataclass(frozen=True)
class LevelInterval:
    """The interval of a target's level at the configured period, or the typed state that withholds it.

    `low` and `high` hold one bound per statistic and are None exactly when the interval is withheld. `valid` and `invalid`
    count the replicates, `reasons` the invalid ones by reason, and `valid_share` the valid share the minimum is held to.
    """

    scope: str
    statistics: tuple[str, ...]
    return_period: float
    state: str
    low: tuple[float, ...] | None
    high: tuple[float, ...] | None
    level: float
    valid: int
    invalid: int
    reasons: Mapping[str, int]
    min_valid_share: float
    outcomes: tuple[ReplicateOutcome, ...]

    @property
    def published(self) -> bool:
        """Whether the interval is published, which is when it states its bounds."""
        return self.state == PUBLISHED

    @property
    def replicates(self) -> int:
        """How many replicates the interval stands on or was withheld over."""
        return self.valid + self.invalid

    @property
    def valid_share(self) -> float:
        """The share of the replicates that stated a level."""
        return self.valid / self.replicates if self.replicates else 0.0


def _bounds(values: Sequence[float], level: float) -> tuple[float, float]:
    tail = (1.0 - level) / 2.0
    low, high = (float(bound) for bound in np.quantile(values, [tail, 1.0 - tail], method=QUANTILE_METHOD))
    return low, high


def _interval(
    statistics: tuple[str, ...],
    period: float,
    outcomes: tuple[ReplicateOutcome, ...],
    minimum: float,
    level: float,
    *,
    width_of: Callable[[], tuple[float, float]] | None = None,
) -> LevelInterval:
    """Assemble the interval of the outcomes, or the typed withheld state: no replicate, a low valid share, zero width."""
    valid = tuple(item for item in outcomes if item.valid)
    reasons: dict[str, int] = {}
    for item in outcomes:
        if item.reason is not None:
            reasons[item.reason] = reasons.get(item.reason, 0) + 1
    state = PUBLISHED
    low: tuple[float, ...] | None = None
    high: tuple[float, ...] | None = None
    if not outcomes:
        state = WITHHELD_NO_REPLICATES
    elif len(valid) / len(outcomes) < minimum:
        state = WITHHELD_VALID_SHARE
    else:
        columns = np.asarray([item.levels for item in valid], dtype=float)
        pairs = [_bounds(columns[:, position], level) for position in range(len(statistics))]
        lows = tuple(pair[0] for pair in pairs)
        highs = tuple(pair[1] for pair in pairs)
        probe = width_of() if width_of is not None else (lows[0], highs[0])
        if not probe[1] > probe[0]:
            state = WITHHELD_ZERO_WIDTH
        else:
            low, high = lows, highs
    return LevelInterval(
        scope=INTERVAL_SCOPE,
        statistics=statistics,
        return_period=period,
        state=state,
        low=low,
        high=high,
        level=level,
        valid=len(valid),
        invalid=len(outcomes) - len(valid),
        reasons=reasons,
        min_valid_share=minimum,
        outcomes=outcomes,
    )


def univariate_interval(
    fitted: FittedStatistic,
    period: float,
    *,
    min_valid_share: float | None = None,
    level: float = INTERVAL_LEVEL,
) -> LevelInterval:
    """The interval of an `MCDS-U` target's level at `period`: the selected fit's annual inverse over its stored replicates.

    The minimum valid share is the fit's own unless `min_valid_share` overrides it. A replicate without a fit is counted
    invalid as `no_fit`, and one whose own domain refuses `period` as `unsupported_period`; neither is replaced.
    """
    minimum = _share(fitted.min_valid_share if min_valid_share is None else min_valid_share, "min_valid_share")
    outcomes: list[ReplicateOutcome] = []
    for index, replicate in enumerate(fitted.replicates):
        identifier = f"{fitted.identifier}:r{index:05d}"
        if replicate.fit is None:
            outcomes.append(ReplicateOutcome(identifier, None, NO_FIT, replicate.reason))
            continue
        try:
            outcomes.append(ReplicateOutcome(identifier, (float(replicate.fit.annual_level(period)),)))
        except FitError as error:
            outcomes.append(ReplicateOutcome(identifier, None, UNSUPPORTED_PERIOD, str(error)))
    return _interval((str(fitted.key),), float(period), tuple(outcomes), minimum, level)


@dataclass(frozen=True)
class LoadingDirection:
    """The ray a joint interval is read along, frozen in physical statistic units before any replicate is read.

    The chart is `z = (x - origin) / scales` per statistic; `direction` is the ray in that chart and the placed vector sits
    at `t = 1`. The components are positive, which makes the exceedance fall monotonically along the ray.
    """

    statistics: tuple[str, str]
    origin: tuple[float, float]
    scales: tuple[float, float]
    direction: tuple[float, float]

    @classmethod
    def through(
        cls,
        statistics: Sequence[str],
        placed: Sequence[float],
        origin: Sequence[float],
        scales: Sequence[float],
    ) -> LoadingDirection:
        """The ray from `origin` through the point-fit `placed` vector, in the chart of `scales`; all in physical units."""
        parts = {"statistics": statistics, "placed": placed, "origin": origin, "scales": scales}
        for name, value in parts.items():
            if len(value) != 2:
                raise UncertaintyError(f"{name} is {list(value)!r}: a loading direction is over a pair of statistics")
        if not all(math.isfinite(float(value)) and float(value) > 0.0 for value in scales):
            raise UncertaintyError(f"the scales are {list(scales)!r}: they are positive and finite")
        direction = tuple((float(x) - float(o)) / float(s) for x, o, s in zip(placed, origin, scales, strict=True))
        if not all(math.isfinite(value) and value > 0.0 for value in direction):
            raise UncertaintyError(
                f"the ray from the origin {list(origin)!r} through the placed vector {list(placed)!r} has components "
                f"{list(direction)!r}: each is positive, so the placed vector lies above the origin on both statistics"
            )
        return cls(
            (str(statistics[0]), str(statistics[1])),
            (float(origin[0]), float(origin[1])),
            (float(scales[0]), float(scales[1])),
            (direction[0], direction[1]),
        )

    def point(self, t: float) -> tuple[float, float]:
        """The physical values at the ray's parameter `t`."""
        return (
            self.origin[0] + self.scales[0] * self.direction[0] * t,
            self.origin[1] + self.scales[1] * self.direction[1] * t,
        )

    def to_record(self) -> dict[str, object]:
        """The direction as published with the interval: origin, per-axis scales and direction, in physical units."""
        return {
            "statistics": list(self.statistics),
            "origin": list(self.origin),
            "scales": list(self.scales),
            "direction": list(self.direction),
        }


@dataclass(frozen=True)
class JointReplicate:
    """One refit of the owners on a plan replicate's years: its copula, its margins and its annualising scale.

    `years` is the year list the refit was made on, which must be the plan's list for `replicate_id`. `scale` is the
    replicate's own annualising scale (its refitted event rate under `poisson_annual`), read only under `resampled_rate`.
    """

    replicate_id: str
    years: tuple[Hashable, ...]
    artifact: JointModelArtifact
    margins: Mapping[str, MarginFit]
    scale: float | None = None


@dataclass(frozen=True)
class FailedRefit:
    """A replicate whose refit raised: it is counted invalid with its reason and is never replaced."""

    replicate_id: str
    detail: str


def refit_all(
    plan: ResamplePlan, refit: Callable[[str, tuple[Hashable, ...]], JointReplicate]
) -> tuple[JointReplicate | FailedRefit, ...]:
    """Run `refit(replicate_id, years)` for each replicate of `plan`, each on the plan's own year list.

    A refit that raises `ValueError` (every refusal of the owners' refit operations is one) is recorded as a failed refit
    of its replicate rather than dropped.
    """
    results: list[JointReplicate | FailedRefit] = []
    for item in plan.replicates:
        try:
            results.append(refit(item.replicate_id, item.years))
        except ValueError as error:
            results.append(FailedRefit(item.replicate_id, str(error)))
    return tuple(results)


@dataclass(frozen=True)
class JointLevelInterval:
    """A joint target's level interval with the plan scope, the frozen loading direction and the rate label it is read under."""

    interval: LevelInterval
    kind: str
    plan_version: int
    plan_scope: str
    rate_label: str
    direction: LoadingDirection
    point_p_star: float
    pointwise: bool = True
    ray_parameters: tuple[float, ...] = ()

    @property
    def published(self) -> bool:
        """Whether the interval is published."""
        return self.interval.published


def physical_values(admitted: AdmittedTarget, u: Sequence[float]) -> tuple[float, float]:
    """The physical values of a placed point with marginal levels `u`, through the point-fit margins of the target."""
    values = []
    for statistic, level in zip(admitted.target.statistics, u, strict=True):
        quantile = admitted.margins[statistic].quantile
        if quantile is None:
            raise UncertaintyError(f"the margin of {statistic!r} states no quantile function")
        values.append(float(quantile(level)))
    return (values[0], values[1])


def _pair(
    refits: Iterable[JointReplicate | FailedRefit], plan: ResamplePlan
) -> dict[str, JointReplicate | FailedRefit]:
    held: dict[str, JointReplicate | FailedRefit] = {}
    known = {item.replicate_id for item in plan.replicates}
    for refit in refits:
        if refit.replicate_id not in known:
            raise UncertaintyError(f"a refit names the replicate {refit.replicate_id!r}, which the plan holds none of")
        if refit.replicate_id in held:
            raise UncertaintyError(f"the replicate {refit.replicate_id!r} has more than one refit")
        if isinstance(refit, JointReplicate) and tuple(refit.years) != plan.replicate(refit.replicate_id).years:
            raise UncertaintyError(
                f"the refit of {refit.replicate_id!r} was made on years other than the plan's list for that replicate"
            )
        held[refit.replicate_id] = refit
    return held


def _crossing(
    replicate: JointReplicate,
    direction: LoadingDirection,
    kind: str,
    p_star: float,
    evaluator: str | None,
    span: tuple[float, float],
    nodes: int,
) -> float | None:
    """The ray parameter where `replicate`'s forward exceedance equals `p_star`, or None outside the common support."""
    cdfs = []
    for statistic in direction.statistics:
        cdf = replicate.margins[statistic].cdf
        if cdf is None:
            raise UncertaintyError(f"the refit margin of {statistic!r} states no cdf")
        cdfs.append(cdf)

    def excess(t: float) -> float | None:
        x = direction.point(t)
        u = (float(cdfs[0](x[0])), float(cdfs[1](x[1])))
        if not all(_EDGE < value < 1.0 - _EDGE for value in u):
            return None
        probability = multivariate.joint_exceedance_probability(
            replicate.artifact, direction.statistics, kind, u, evaluator=evaluator
        ).probability
        return float(probability) - p_star

    grid = np.geomspace(span[0], span[1], nodes)
    held = [(float(t), excess(float(t))) for t in grid]
    inside = [(t, value) for t, value in held if value is not None]
    for (t_low, low), (t_high, high) in zip(inside, inside[1:], strict=False):
        if low == 0.0:
            return t_low
        if low > 0.0 >= high:
            root = optimize.brentq(lambda t: excess(t) or 0.0, t_low, t_high, xtol=1e-13, rtol=4 * np.finfo(float).eps)
            return float(root)
    return None


def joint_interval(
    admitted: AdmittedTarget,
    plan: ResamplePlan,
    refits: Iterable[JointReplicate | FailedRefit],
    direction: LoadingDirection,
    *,
    min_valid_share: float,
    level: float = INTERVAL_LEVEL,
    span: tuple[float, float] = DEFAULT_SPAN,
    nodes: int = DEFAULT_NODES,
) -> JointLevelInterval:
    """The interval of a joint target's levels along the frozen `direction`, over the plan's refitted replicates.

    The replicates are the plan's, in the plan's order, each paired with its refit by replicate identifier. Each is read
    at its own `p*` (the point fit's under `fixed_rate`, the one its own scale gives under `resampled_rate`), and its
    crossing is where the ray meets its level set. A replicate with no refit, a failed refit, no crossing in the common
    support or a refused evaluation is counted invalid with its reason. Below `min_valid_share` the interval is withheld.
    """
    target = admitted.target
    if admitted.formulation.level_read != routes.JOINT or admitted.formulation.kind is None:
        raise UncertaintyError(f"target {target.index} is not a joint target: a joint interval reads a level set")
    if plan.target_id != target.target_id:
        raise UncertaintyError(f"the plan is of {plan.target_id!r}, and the target is {target.target_id!r}")
    if tuple(direction.statistics) != tuple(target.statistics):
        raise UncertaintyError(
            f"the loading direction is over {list(direction.statistics)!r}, and the target's statistics are "
            f"{list(target.statistics)!r}"
        )
    minimum = _share(min_valid_share, "min_valid_share")
    kind = admitted.formulation.kind
    level_set = resolve_target_level(admitted)
    assert level_set.p_star is not None and admitted.conversion is not None and admitted.scale is not None
    held = _pair(refits, plan)
    outcomes: list[ReplicateOutcome] = []
    parameters: list[float] = []
    for item in plan.replicates:
        refit = held.get(item.replicate_id)
        if refit is None:
            outcomes.append(ReplicateOutcome(item.replicate_id, None, MISSING_REFIT))
            continue
        if isinstance(refit, FailedRefit):
            outcomes.append(ReplicateOutcome(item.replicate_id, None, REFIT_FAILED, refit.detail))
            continue
        p_star = level_set.p_star
        if plan.scope == RESAMPLED_RATE:
            try:
                if refit.scale is None:
                    raise conversions.ConversionError(f"the refit of {item.replicate_id!r} states no annualising scale")
                p_star = conversions.inverse(
                    admitted.conversion.name,
                    target.return_period,
                    refit.scale,
                    target=target.return_period_scale.value,
                )
            except conversions.ConversionError as error:
                outcomes.append(ReplicateOutcome(item.replicate_id, None, INVALID_RATE, str(error)))
                continue
        try:
            t = _crossing(refit, direction, kind, p_star, admitted.evaluator, span, nodes)
        except (multivariate.MultivariateError, regular_exceedance.RegularExceedanceError) as error:
            outcomes.append(ReplicateOutcome(item.replicate_id, None, EVALUATOR_REFUSED, str(error)))
            continue
        if t is None:
            outcomes.append(ReplicateOutcome(item.replicate_id, None, NO_CROSSING))
            continue
        parameters.append(t)
        outcomes.append(ReplicateOutcome(item.replicate_id, direction.point(t)))
    interval = _interval(
        tuple(direction.statistics),
        float(target.return_period),
        tuple(outcomes),
        minimum,
        level,
        width_of=lambda: _bounds(parameters, level),
    )
    return JointLevelInterval(
        interval=interval,
        kind=kind,
        plan_version=plan.version,
        plan_scope=plan.scope,
        rate_label=CONDITIONAL_ON_RATE if plan.scope == FIXED_RATE else RATE_RESAMPLED,
        direction=direction,
        point_p_star=float(level_set.p_star),
        ray_parameters=tuple(parameters),
    )


__all__ = [
    "CONDITIONAL_ON_RATE",
    "DEFAULT_NODES",
    "DEFAULT_SPAN",
    "EVALUATOR_REFUSED",
    "FIXED_RATE",
    "INTERVAL_SCOPE",
    "INVALID_RATE",
    "MISSING_REFIT",
    "NO_CROSSING",
    "NO_FIT",
    "PLAN_VERSION",
    "PUBLISHED",
    "RATE_RESAMPLED",
    "RATE_SCOPES",
    "REFIT_FAILED",
    "RESAMPLED_RATE",
    "UNSUPPORTED_PERIOD",
    "WITHHELD_NO_REPLICATES",
    "WITHHELD_STATES",
    "WITHHELD_VALID_SHARE",
    "WITHHELD_ZERO_WIDTH",
    "FailedRefit",
    "JointLevelInterval",
    "JointReplicate",
    "LevelInterval",
    "LoadingDirection",
    "PlanReplicate",
    "ReplicateOutcome",
    "ResamplePlan",
    "UncertaintyError",
    "build_resample_plan",
    "joint_interval",
    "physical_values",
    "refit_all",
    "univariate_interval",
]
