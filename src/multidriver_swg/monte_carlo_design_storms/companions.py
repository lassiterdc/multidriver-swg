"""The companion draw and the per-attempt hand-off envelope of the sampler.

`sample_target` runs one admitted target: it resolves the target's level, solves its level set where it has one, and
emits one `HandOffEnvelope` per attempt. For each attempt it

1. allocates the attempt's identity (`design_event_id`, `target_id`, attempt index) before the first fallible step, so a
   refusal at placement or at the companion draw leaves later attempts' identities unchanged;
2. places the target values: a univariate or component-wise level is its deterministic level, and a joint level is a
   point placed by the target's placement law from the attempt's `placement` substream, or refused as
   `placement_refused` with every value `not_placed` and every companion `not_drawn`;
3. draws the companions through `sampling.sample_conditional` given the placed target values, from the attempt's
   `companion` substream, or records `conditional_draw_refused`: the placed target values are kept, each missing
   companion is `not_drawn` and the attempt is not replaced.

THE ENVELOPE crosses to the vector-and-ledger system. It holds the identity, each placed target value or `not_placed`,
each companion value or `not_drawn`, the sampling outcome (`admitted`, `placement_refused` or `conditional_draw_refused`)
and the timing inputs that system needs: the resolved temporal-structure route, the timing copula identifier where one is
read and the `timing` substream key. It carries no timing value and no attainability result. It also publishes the route
every decision resolved to, the target's labels, and the placement residual and realised return period of a joint
vector, which are what a ledger row of this system's own sampling reports. `serialize` writes an envelope as canonical
JSON, so two runs from one seed compare byte for byte.
"""

from __future__ import annotations

import json
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any

import numpy as np

from multidriver_swg.dependence_modelling import sampling
from multidriver_swg.monte_carlo_design_storms import routes
from multidriver_swg.monte_carlo_design_storms.design_inputs import AdmittedTarget
from multidriver_swg.monte_carlo_design_storms.placement import (
    LevelSet,
    PlacedPoint,
    PlacementRefusedError,
    forward_check,
    solve_level_set,
)
from multidriver_swg.monte_carlo_design_storms.sampling_config import (
    COMPANION_SUBSTREAM,
    PLACEMENT_SUBSTREAM,
    RULE_NAME,
    TIMING_SUBSTREAM,
    design_event_id,
    substream,
    substream_key,
)
from multidriver_swg.monte_carlo_design_storms.target_level import JOINT_LEVEL_SET, TargetLevel, resolve_target_level

ADMITTED = "admitted"
PLACEMENT_REFUSED = "placement_refused"
CONDITIONAL_DRAW_REFUSED = "conditional_draw_refused"
OUTCOMES = (ADMITTED, PLACEMENT_REFUSED, CONDITIONAL_DRAW_REFUSED)
NOT_PLACED = "not_placed"
NOT_DRAWN = "not_drawn"


@dataclass(frozen=True)
class HandOffEnvelope:
    """One attempt's hand-off from target sampling to the vector-and-ledger system.

    `target_values` maps each target statistic to its physical value or `not_placed`, `companion_values` each companion
    to its value or `not_drawn`, and `coordinates` the copula-space coordinate of every value that has one. `timing` holds
    the temporal-structure route, the timing copula identifier and the timing substream key.
    """

    design_event_id: str
    target_id: str
    attempt_index: int
    magnitude_key: str
    formulation: str
    outcome: str
    reason: str | None
    target_values: dict[str, float | str]
    companion_values: dict[str, float | str]
    coordinates: dict[str, float]
    routes: dict[str, str | None]
    return_period: float | None
    labels: dict[str, str] | None
    solver: dict[str, float | int | None]
    timing: dict[str, Any]

    def to_dict(self) -> dict[str, Any]:
        """The envelope as plain data."""
        return {
            "design_event_id": self.design_event_id,
            "target_id": self.target_id,
            "attempt_index": self.attempt_index,
            "magnitude_key": self.magnitude_key,
            "formulation": self.formulation,
            "outcome": self.outcome,
            "reason": self.reason,
            "target_values": self.target_values,
            "companion_values": self.companion_values,
            "coordinates": self.coordinates,
            "routes": self.routes,
            "return_period": self.return_period,
            "labels": self.labels,
            "solver": self.solver,
            "timing": self.timing,
        }

    def serialize(self) -> bytes:
        """The envelope as canonical JSON: sorted keys, compact separators, one trailing newline."""
        return (json.dumps(self.to_dict(), sort_keys=True, separators=(",", ":"), allow_nan=False) + "\n").encode(
            "utf-8"
        )


def _timing_inputs(admitted: AdmittedTarget, attempt_index: int) -> dict[str, Any]:
    target = admitted.target
    reads_timing_copula = admitted.timing_copula is not None
    return {
        "temporal_structure": target.temporal_structure.value,
        "timing_copula_identifier": target.timing_copula if reads_timing_copula else None,
        "substream_key": (
            {"rule": RULE_NAME, **substream_key(target, TIMING_SUBSTREAM, attempt_index)}
            if reads_timing_copula
            else None
        ),
    }


def _envelope(
    admitted: AdmittedTarget,
    level: TargetLevel,
    attempt_index: int,
    outcome: str,
    reason: str | None,
    target_values: dict[str, float | str],
    companion_values: dict[str, float | str],
    coordinates: dict[str, float],
    solver: dict[str, float | int | None],
) -> HandOffEnvelope:
    target = admitted.target
    return HandOffEnvelope(
        design_event_id=design_event_id(target, attempt_index),
        target_id=target.target_id,
        attempt_index=attempt_index,
        magnitude_key=target.magnitude_key,
        formulation=target.formulation,
        outcome=outcome,
        reason=reason,
        target_values=target_values,
        companion_values=companion_values,
        coordinates=coordinates,
        routes=target.routes_record(),
        return_period=level.return_period,
        labels=level.labels,
        solver=solver,
        timing=_timing_inputs(admitted, attempt_index),
    )


def draw_companions(
    admitted: AdmittedTarget, given: Mapping[str, float], generator: np.random.Generator
) -> dict[str, float]:
    """The companions' copula coordinates drawn given the targets' coordinates, or `SamplingError` when the draw is refused."""
    assert admitted.copula is not None
    drawn = sampling.sample_conditional(admitted.copula, dict(given), 1, generator)
    names = admitted.copula.statistics
    return {name: float(drawn[0, names.index(name)]) for name in admitted.target.companions}


def solve_target_level_set(admitted: AdmittedTarget, level: TargetLevel) -> tuple[LevelSet | None, str | None]:
    """The level set of a joint level, or None and the reason it was refused as `placement_refused`."""
    if level.kind != JOINT_LEVEL_SET:
        return None, None
    assert admitted.copula is not None and level.p_star is not None and admitted.formulation.kind is not None
    try:
        return (
            solve_level_set(
                admitted.copula,
                admitted.target.statistics,
                admitted.formulation.kind,
                level.p_star,
                margins=admitted.margins,
                evaluator=admitted.evaluator,
            ),
            None,
        )
    except PlacementRefusedError as error:
        return None, str(error)


def _attempt(
    admitted: AdmittedTarget,
    level: TargetLevel,
    level_set: LevelSet | None,
    refusal: str | None,
    seed: int,
    attempt_index: int,
) -> HandOffEnvelope:
    target = admitted.target
    no_solver: dict[str, float | int | None] = {"residual": None, "iterations": None, "realised_return_period": None}
    if level.kind == JOINT_LEVEL_SET:
        if level_set is None:
            return _envelope(
                admitted,
                level,
                attempt_index,
                PLACEMENT_REFUSED,
                refusal,
                dict.fromkeys(target.statistics, NOT_PLACED),
                dict.fromkeys(target.companions, NOT_DRAWN),
                {},
                no_solver,
            )
        assert target.placement is not None
        law = routes.PLACEMENT_LAWS.get(target.placement.value)
        generator, _ = substream(seed, target, PLACEMENT_SUBSTREAM, attempt_index)
        try:
            point: PlacedPoint = law.place(level_set, generator)  # type: ignore[assignment]
        except PlacementRefusedError as error:
            return _envelope(
                admitted,
                level,
                attempt_index,
                PLACEMENT_REFUSED,
                str(error),
                dict.fromkeys(target.statistics, NOT_PLACED),
                dict.fromkeys(target.companions, NOT_DRAWN),
                {},
                no_solver,
            )
        coordinates = dict(zip(target.statistics, point.u, strict=True))
        values: dict[str, float | str] = {
            name: float(admitted.margins[name].quantile(u))  # type: ignore[misc]
            for name, u in coordinates.items()
        }
        assert admitted.conversion is not None
        period = forward_check(
            level_set, point, admitted.conversion.name, admitted.scale, target.return_period_scale.value
        ).period
        solver: dict[str, float | int | None] = {
            "residual": point.residual,
            "iterations": point.iterations,
            "realised_return_period": period,
        }
    else:
        assert level.values is not None
        values = dict(level.values)
        coordinates = {}
        solver = no_solver
        if target.companions:
            for name in target.statistics:
                cdf = admitted.margins[name].cdf
                assert cdf is not None
                coordinates[name] = float(cdf(level.values[name]))

    if not target.companions:
        return _envelope(admitted, level, attempt_index, ADMITTED, None, values, {}, coordinates, solver)
    generator, _ = substream(seed, target, COMPANION_SUBSTREAM, attempt_index)
    try:
        drawn = draw_companions(admitted, {name: coordinates[name] for name in target.statistics}, generator)
    except sampling.SamplingError as error:
        return _envelope(
            admitted,
            level,
            attempt_index,
            CONDITIONAL_DRAW_REFUSED,
            str(error),
            values,
            dict.fromkeys(target.companions, NOT_DRAWN),
            coordinates,
            solver,
        )
    companion_values: dict[str, float | str] = {
        name: float(admitted.margins[name].quantile(u))  # type: ignore[misc]
        for name, u in drawn.items()
    }
    return _envelope(
        admitted, level, attempt_index, ADMITTED, None, values, companion_values, {**coordinates, **drawn}, solver
    )


def sample_target(admitted: AdmittedTarget, seed: int) -> tuple[HandOffEnvelope, ...]:
    """One hand-off envelope per attempt of `admitted`: none for a target that selects the modal product alone."""
    target = admitted.target
    if not target.draws_attempts:
        return ()
    level = resolve_target_level(admitted)
    level_set, refusal = solve_target_level_set(admitted, level)
    return tuple(_attempt(admitted, level, level_set, refusal, seed, index) for index in range(target.realizations))


__all__ = [
    "ADMITTED",
    "CONDITIONAL_DRAW_REFUSED",
    "NOT_DRAWN",
    "NOT_PLACED",
    "OUTCOMES",
    "PLACEMENT_REFUSED",
    "HandOffEnvelope",
    "draw_companions",
    "sample_target",
    "solve_target_level_set",
]
