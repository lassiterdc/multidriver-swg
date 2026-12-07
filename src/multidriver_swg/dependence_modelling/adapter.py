"""The one converter between copula space and real space: a draw goes out through each statistic's inverse map, and a
real-space threshold comes in through its forward map.

Every sampling operation of this package acts in copula space only. This module is the only place a marginal map is
applied to a draw or to a threshold, so no other module and no consumer applies one.

A MAP IS PUBLISHED WITH ITS DIRECTION. Each statistic's map is handed in as a `MarginalMap`: its inverse (copula
coordinate to the statistic's own units), its forward (units to copula coordinate), the interval of the statistic's
own units the inverse is defined on, and whether the forward map increases or decreases with the statistic. A
statistic whose upper bound was reflected during its marginal fit decreases. The direction is read from the map and
is never worked out from two evaluations, which fails silently where a map is flat or undefined at an interval's edge,
so a map that states no direction, or a direction that is neither `increasing` nor `decreasing`, is refused when it is
built and no draw or threshold is ever converted through it.

A REAL-SPACE DRAW KEEPS EVERY ROW. A coordinate whose inverse is not finite or falls outside the map's interval comes
back as `nan` with its mask entry false, a copula coordinate outside the open unit interval is invalid the same way,
and no row is dropped: the mask and the invalid share say what the consumer must handle.

A REAL-SPACE EXCEEDANCE IS A COPULA INEQUALITY. "The statistic exceeds x" is read in the statistic's own physical
orientation. Under an increasing map it is the copula coordinate lying above the forward value of x, and under a
decreasing map it is the coordinate lying below it, so a reflected statistic's exceedance is the opposite copula
inequality of an unreflected one's.
"""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from typing import Literal

import numpy as np

INCREASING = "increasing"
DECREASING = "decreasing"
DIRECTIONS = (INCREASING, DECREASING)


class MapError(ValueError):
    """A map, a draw or a threshold the adapter refuses, with the reason in its message."""


@dataclass(frozen=True)
class MarginalMap:
    """One statistic's published map, with the direction the adapter needs.

    `inverse` and `forward` take and return arrays. `interval` is the closed interval of the statistic's own units
    the inverse is defined on, with infinite bounds where it has none. `direction` is the direction of `forward`.
    """

    statistic: str
    inverse: Callable[[np.ndarray], np.ndarray]
    forward: Callable[[np.ndarray], np.ndarray]
    interval: tuple[float, float]
    direction: str | None

    def __post_init__(self) -> None:
        if self.direction not in DIRECTIONS:
            raise MapError(
                f"the map of {self.statistic!r} states the direction {self.direction!r}, and a map carries "
                f"one of {list(DIRECTIONS)}; the adapter never infers a direction from evaluations of the map"
            )
        low, high = self.interval
        if not (low < high):
            raise MapError(
                f"the interval {self.interval!r} of the map of {self.statistic!r} is not a non-empty interval"
            )


@dataclass(frozen=True)
class RealSpaceDraw:
    """A copula-space draw sent through the inverse maps.

    `values` has the shape of the draw, with `nan` where `valid` is false. `invalid_share` is the share of rows
    with at least one invalid coordinate, and `invalid_share_by_statistic` the share of rows invalid in each statistic.
    """

    statistics: tuple[str, ...]
    values: np.ndarray
    valid: np.ndarray
    invalid_share: float
    invalid_share_by_statistic: dict[str, float]


@dataclass(frozen=True)
class CopulaInequality:
    """The copula-space event a real-space exceedance of one statistic is: the coordinate above or below `threshold`."""

    statistic: str
    threshold: float
    side: Literal["above", "below"]

    def holds(self, coordinate: np.ndarray) -> np.ndarray:
        """Which of the copula coordinates satisfy the inequality, strictly."""
        return coordinate > self.threshold if self.side == "above" else coordinate < self.threshold


def _map_for(maps: Mapping[str, MarginalMap], statistic: str) -> MarginalMap:
    try:
        return maps[statistic]
    except KeyError:
        raise MapError(
            f"no map is published for the statistic {statistic!r}; the maps are for {sorted(maps)}"
        ) from None


def to_real_space(draw: np.ndarray, statistics: Sequence[str], maps: Mapping[str, MarginalMap]) -> RealSpaceDraw:
    """Send a copula-space draw of shape `(n, d)` through the inverse map of each column's statistic.

    Column `j` is the statistic `statistics[j]`. A coordinate is invalid when it is not in the open unit interval,
    when its inverse is not finite, or when the inverse lies outside the map's interval. No row is dropped.
    """
    coordinates = np.asarray(draw, dtype=float)
    if coordinates.ndim != 2 or coordinates.shape[1] != len(statistics):
        raise MapError(
            f"the draw has shape {coordinates.shape}, and a draw of the statistics {list(statistics)} has "
            f"{len(statistics)} columns"
        )
    rows = coordinates.shape[0]
    values = np.full(coordinates.shape, np.nan)
    valid = np.zeros(coordinates.shape, dtype=bool)
    for column, name in enumerate(statistics):
        marginal = _map_for(maps, name)
        u = coordinates[:, column]
        inside = np.isfinite(u) & (u > 0.0) & (u < 1.0)
        real = np.full(rows, np.nan)
        if inside.any():
            with np.errstate(all="ignore"):
                real[inside] = np.asarray(marginal.inverse(u[inside]), dtype=float)
        low, high = marginal.interval
        ok = inside & np.isfinite(real) & (real >= low) & (real <= high)
        values[ok, column] = real[ok]
        valid[:, column] = ok
    invalid_rows = ~valid
    return RealSpaceDraw(
        statistics=tuple(statistics),
        values=values,
        valid=valid,
        invalid_share=float(invalid_rows.any(axis=1).mean()) if rows else 0.0,
        invalid_share_by_statistic={
            name: float(invalid_rows[:, column].mean()) if rows else 0.0 for column, name in enumerate(statistics)
        },
    )


def exceedance_inequalities(
    thresholds: Mapping[str, float], maps: Mapping[str, MarginalMap]
) -> tuple[CopulaInequality, ...]:
    """The copula inequality each real-space exceedance `statistic > threshold` is, in the order of `thresholds`.

    The threshold goes through the statistic's forward map. Under an increasing map the event is the coordinate above
    that value and under a decreasing map it is the coordinate below it. A threshold the forward map sends outside
    the closed unit interval or to no number is refused, because it is not a value the map is defined on.
    """
    found: list[CopulaInequality] = []
    for name, threshold in thresholds.items():
        marginal = _map_for(maps, name)
        with np.errstate(all="ignore"):
            forward = float(np.asarray(marginal.forward(np.asarray([threshold], dtype=float)), dtype=float)[0])
        if not (0.0 <= forward <= 1.0):
            raise MapError(
                f"the threshold {threshold!r} of {name!r} maps to {forward!r}, which is not a copula coordinate "
                "in the closed unit interval"
            )
        found.append(CopulaInequality(name, forward, "above" if marginal.direction == INCREASING else "below"))
    return tuple(found)
