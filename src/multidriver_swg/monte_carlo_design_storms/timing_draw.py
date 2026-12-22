"""The timing draw: the lag of one attempt, drawn from the auxiliary timing copula given the attempt's placed values.

A temporal structure whose registered inputs include the timing copula (`routes.TIMING_COPULA_READ`) asks this system to
draw the lag. The draw is a conditional draw of the auxiliary timing copula given the placed values of the statistics the
timing copula shares with the target (the targets and the companions that were drawn), on the attempt's `timing`
substream, which is keyed on the run's seed, the `target_id`, the substream name and the attempt index. No other
substream is read or advanced, so a timing draw leaves every placement and companion variate of every attempt unchanged,
and a refusal at one attempt leaves later attempts' variates unchanged. The return-period copula and the return-period
computation never read it.

`prepare_timing` is the per-target check, made once before any draw: it refuses by name a lag margin that is not the
timing copula's one lag statistic, a conditioning set the timing copula does not admit and a margin that states no
quantile. `draw_timing` is the per-attempt draw. It returns a `TimingDraw`: `drawn`, with the lag recorded as a
`CarriedDelay` that keeps the sign convention the lag margin's artifact declares, or `refused` with the reason
(`timing_draw_refused`), or `not_applicable` for an attempt that was never placed or whose temporal structure reads no
timing copula. A lag is a timing value and no coordinate of the return-period copula.
"""

from __future__ import annotations

import math
from dataclasses import dataclass
from typing import Any

from multidriver_swg.dependence_modelling import sampling
from multidriver_swg.dependence_modelling.artifact import JointModelArtifact, lag_statistics
from multidriver_swg.monte_carlo_design_storms import routes
from multidriver_swg.monte_carlo_design_storms.companions import ADMITTED, HandOffEnvelope
from multidriver_swg.monte_carlo_design_storms.design_inputs import AdmittedTarget, MarginFit
from multidriver_swg.monte_carlo_design_storms.sampling_config import TIMING_SUBSTREAM, substream
from multidriver_swg.timeseries_synthesis.timing import (
    SIGN_NTR_MINUS_RAIN,
    SIGN_RAIN_MINUS_NTR,
    CarriedDelay,
)

TIMING_DRAW_REFUSED = "timing_draw_refused"
DRAWN = "drawn"
REFUSED = "refused"
NOT_APPLICABLE = "not_applicable"
TIMING_OUTCOMES = (DRAWN, REFUSED, NOT_APPLICABLE)
SIGN_CONVENTIONS = (SIGN_NTR_MINUS_RAIN, SIGN_RAIN_MINUS_NTR)


class TimingInputError(ValueError):
    """A timing input refused by name before any draw."""


@dataclass(frozen=True)
class TimingInputs:
    """What the timing draw reads beyond the timing copula: the lag's margin and the sign convention its artifact declares.

    `margin.statistic` is the timing copula's lag statistic, and `margin.quantile` maps the copula coordinate of the lag to
    hours.
    """

    margin: MarginFit
    sign_convention: str


@dataclass(frozen=True)
class TimingPlan:
    """A target's timing draw, checked once: the copula, the lag statistic, the conditioning set and the lag margin."""

    copula: JointModelArtifact
    lag_statistic: str
    conditioning: tuple[str, ...]
    margin: MarginFit
    sign_convention: str


@dataclass(frozen=True)
class TimingDraw:
    """The result of one attempt's timing draw: `drawn`, `refused` (with its reason) or `not_applicable`.

    `lag_hours` is the drawn lag and `delay` the same value as a `CarriedDelay` with its sign convention; both are None
    unless `outcome` is `drawn`. `coordinate` is the lag's copula coordinate.
    """

    outcome: str
    reason: str | None
    lag_hours: float | None
    coordinate: float | None
    delay: CarriedDelay | None
    sign_convention: str | None
    lag_statistic: str | None
    timing_copula_identifier: str | None
    substream_key: dict[str, Any] | None

    def to_dict(self) -> dict[str, Any]:
        """The result as plain data, for a ledger row."""
        return {
            "outcome": self.outcome,
            "reason": self.reason,
            "lag_hours": self.lag_hours,
            "lag_coordinate": self.coordinate,
            "lag_sign_convention": self.sign_convention,
            "lag_statistic": self.lag_statistic,
            "timing_copula_identifier": self.timing_copula_identifier,
            "substream_key": self.substream_key,
        }


def reads_timing_copula(admitted: AdmittedTarget) -> bool:
    """Whether the target's resolved temporal structure adds the timing copula to its reads."""
    structure = routes.TEMPORAL_STRUCTURES.get(admitted.target.temporal_structure.value)
    return routes.TIMING_COPULA_READ in structure.inputs


def prepare_timing(admitted: AdmittedTarget, inputs: TimingInputs | None) -> TimingPlan | None:
    """The target's checked timing plan, None for a target whose temporal structure reads no timing copula.

    Refused by name, before any draw: a missing lag margin, a sign convention that is neither declared convention, a lag
    margin that is not the timing copula's one lag statistic or that states no quantile, and a conditioning set (the
    timing copula's statistics that the target's statistics and companions carry) the timing copula's conditional
    operation does not admit.
    """
    if not reads_timing_copula(admitted):
        return None
    where = f"target {admitted.target.index}"
    copula = admitted.timing_copula
    assert copula is not None
    if inputs is None:
        raise TimingInputError(f"{where}: its temporal structure reads the timing copula, and no lag margin is given")
    if inputs.sign_convention not in SIGN_CONVENTIONS:
        raise TimingInputError(
            f"{where}: the sign convention {inputs.sign_convention!r} is not one of {list(SIGN_CONVENTIONS)}"
        )
    lags = lag_statistics(copula.statistics)
    if len(lags) != 1:
        raise TimingInputError(
            f"{where}: the timing copula {admitted.target.timing_copula!r} holds the lag statistics {list(lags)}; "
            "it holds exactly one"
        )
    if inputs.margin.statistic != lags[0] or inputs.margin.quantile is None:
        raise TimingInputError(
            f"{where}: the lag margin is for statistic {inputs.margin.statistic!r} and states "
            f"{'a' if inputs.margin.quantile is not None else 'no'} quantile; the timing copula's lag is {lags[0]!r}"
        )
    carried = {*admitted.target.statistics, *admitted.target.companions}
    conditioning = tuple(name for name in copula.statistics if name in carried)
    if not conditioning:
        raise TimingInputError(
            f"{where}: the timing copula's statistics {list(copula.statistics)} include none of the target's "
            f"statistics {sorted(carried)}, so the lag has nothing to be conditioned on"
        )
    known = copula.admissible_sets if copula.admissible_sets is not None else sampling.admissible_sets(copula)
    if not any(set(candidate) == set(conditioning) for candidate in known):
        raise TimingInputError(
            f"{where}: the conditioning set {list(conditioning)} is not one the timing copula admits; "
            f"the admissible sets are {[list(candidate) for candidate in known]}"
        )
    return TimingPlan(copula, lags[0], conditioning, inputs.margin, inputs.sign_convention)


def _not_applicable(admitted: AdmittedTarget) -> TimingDraw:
    return TimingDraw(NOT_APPLICABLE, None, None, None, None, None, None, admitted.target.timing_copula, None)


def _coordinate(admitted: AdmittedTarget, envelope: HandOffEnvelope, name: str) -> float:
    known = envelope.coordinates.get(name)
    if known is not None:
        return float(known)
    margin = admitted.margins[name]
    value = envelope.target_values.get(name, envelope.companion_values.get(name))
    if margin.cdf is None or not isinstance(value, float):
        raise sampling.SamplingError(f"the placed value of {name!r} has no copula coordinate: its margin states no cdf")
    return float(margin.cdf(value))


def draw_timing(admitted: AdmittedTarget, plan: TimingPlan | None, envelope: HandOffEnvelope, seed: int) -> TimingDraw:
    """The lag of one attempt, drawn on its `timing` substream, or the refusal `timing_draw_refused`.

    An attempt the sampling refused, and a target whose temporal structure reads no timing copula, are
    `not_applicable` and draw nothing.
    """
    if plan is None or envelope.outcome != ADMITTED:
        return _not_applicable(admitted)
    target = admitted.target
    key = envelope.timing["substream_key"]

    def refused(reason: str) -> TimingDraw:
        return TimingDraw(
            REFUSED, reason, None, None, None, plan.sign_convention, plan.lag_statistic, target.timing_copula, key
        )

    generator, _ = substream(seed, target, TIMING_SUBSTREAM, envelope.attempt_index)
    try:
        given = {name: _coordinate(admitted, envelope, name) for name in plan.conditioning}
        drawn = sampling.sample_conditional(plan.copula, given, 1, generator)
    except sampling.SamplingError as error:
        return refused(str(error))
    coordinate = float(drawn[0, plan.copula.statistics.index(plan.lag_statistic)])
    assert plan.margin.quantile is not None
    try:
        hours = float(plan.margin.quantile(coordinate))
    except (ValueError, ArithmeticError) as error:
        return refused(f"the lag margin refused the coordinate {coordinate!r}: {error}")
    if not math.isfinite(hours):
        return refused(f"the lag margin returned {hours!r} hours at the coordinate {coordinate!r}")
    delay = CarriedDelay(hours, plan.sign_convention)
    return TimingDraw(
        DRAWN, None, hours, coordinate, delay, plan.sign_convention, plan.lag_statistic, target.timing_copula, key
    )


__all__ = [
    "DRAWN",
    "NOT_APPLICABLE",
    "REFUSED",
    "SIGN_CONVENTIONS",
    "TIMING_DRAW_REFUSED",
    "TIMING_OUTCOMES",
    "TimingDraw",
    "TimingInputError",
    "TimingInputs",
    "TimingPlan",
    "draw_timing",
    "prepare_timing",
    "reads_timing_copula",
]
