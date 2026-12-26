"""The one module that evaluates a published distribution, and the one table of the families it knows.

A fit record publishes a family spelling, the family's parameters, the chain of transformations the sample went
through, the chain's fitted constants and the interval the chain can produce. A decision view draws what those say,
and this module is how it evaluates them: it takes a published spelling and parameters to a density, a distribution
function or a quantile at given points, and a real-space value through the published chain to the truncated
distribution function the producer's `ChainMap.forward` returns. It evaluates and never estimates: it draws no random
number and fits nothing, and `test_import_boundary.py` refuses the calls that would (`rvs`, `fit`, a generator).

`FAMILIES` is the table: one row per published family spelling, the `scipy.stats` distribution object and its parameter
order, which is scipy's own (the shape parameters the distribution declares, then location and scale), the order a
record lists them in. The rows are the spellings of marginal-distribution-fitting's `FAMILY_VOCABULARY`, which already
hold the two families event-frequency-assessment fits (genextreme, genpareto); a spelling and its fixed-location twin
share a distribution, because a fixed location is an estimation setting and evaluates the same. A family a producer adds
fails one named test until its row is added here. A spelling the table does not hold is refused by `UnknownFamilyError`
naming the spelling and the table.

`to_fit_domain` applies a published chain (the steps `reflect`, `shift`, `standardize`, `boxcox`, or `identity`) to real
values: the published parameters describe the transformed value and not the observation, so a figure that draws the
family beside the observations needs it. The constants are the record's `chain_constants` (`mean`, `std`,
`boxcox_exponent`, `boxcox_shift`) and `bound` is the record's one `bound`: the upper bound a reflection reflects
about, or the lower bound whose negation is a shift's amount. `real_space_cdf` is the family's distribution function
truncated to the published `interval` and read through the chain, increasing in the real value whatever the chain's
orientation.
"""

from __future__ import annotations

import math
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Any

import numpy as np
from scipy import stats

REFLECT = "reflect"
SHIFT = "shift"
STANDARDIZE = "standardize"
BOXCOX = "boxcox"
IDENTITY = "identity"
CHAIN_STEPS = (REFLECT, SHIFT, STANDARDIZE, BOXCOX, IDENTITY)


class UnknownFamilyError(ValueError):
    """A family spelling the table `FAMILIES` does not hold, named with the table's spellings."""


class DistributionError(ValueError):
    """A parameter list, a chain, its constants or an interval this module cannot evaluate, named in the message."""


@dataclass(frozen=True)
class Family:
    """One row of the family table: the `scipy.stats` distribution and the order of its parameters in a record."""

    distribution: Any
    parameters: tuple[str, ...]


def _family(distribution: Any) -> Family:
    shapes = tuple(distribution.shapes.split(", ")) if distribution.shapes else ()
    return Family(distribution, (*shapes, "loc", "scale"))


FAMILIES: Mapping[str, Family] = {
    "chi": _family(stats.chi),
    "chi_fixed_loc": _family(stats.chi),
    "exponpow": _family(stats.exponpow),
    "exponpow_fixed_loc": _family(stats.exponpow),
    "gamma": _family(stats.gamma),
    "genextreme": _family(stats.genextreme),
    "genextreme_fixed_loc": _family(stats.genextreme),
    "genpareto": _family(stats.genpareto),
    "genpareto_fixed_loc": _family(stats.genpareto),
    "gumbel_l": _family(stats.gumbel_l),
    "gumbel_r": _family(stats.gumbel_r),
    "lognorm": _family(stats.lognorm),
    "norm": _family(stats.norm),
    "pearson3": _family(stats.pearson3),
    "pearson3_fixed_loc": _family(stats.pearson3),
    "t": _family(stats.t),
    "t_fixed_loc": _family(stats.t),
    "weibull_max": _family(stats.weibull_max),
    "weibull_max_fixed_loc": _family(stats.weibull_max),
    "weibull_min": _family(stats.weibull_min),
    "weibull_min_fixed_loc": _family(stats.weibull_min),
}


def _frozen(family: str, parameters: Sequence[float]) -> Any:
    """The distribution of the spelling `family` with `parameters` in the table's order."""
    try:
        row = FAMILIES[family]
    except KeyError:
        raise UnknownFamilyError(
            f"family spelling {family!r} is not in distributions.FAMILIES; the table holds {', '.join(FAMILIES)}"
        ) from None
    if len(parameters) != len(row.parameters):
        raise DistributionError(
            f"family {family!r} takes {len(row.parameters)} parameters ({', '.join(row.parameters)}), "
            f"not {len(parameters)}: {list(parameters)!r}"
        )
    return row.distribution(*(float(item) for item in parameters))


def pdf(family: str, parameters: Sequence[float], points: Any) -> np.ndarray:
    """The density of `family` with `parameters` at `points`."""
    return np.asarray(_frozen(family, parameters).pdf(np.asarray(points, dtype=float)), dtype=float)


def cdf(family: str, parameters: Sequence[float], points: Any) -> np.ndarray:
    """The distribution function of `family` with `parameters` at `points`."""
    return np.asarray(_frozen(family, parameters).cdf(np.asarray(points, dtype=float)), dtype=float)


def ppf(family: str, parameters: Sequence[float], probabilities: Any) -> np.ndarray:
    """The quantile of `family` with `parameters` at each probability."""
    return np.asarray(_frozen(family, parameters).ppf(np.asarray(probabilities, dtype=float)), dtype=float)


def _constant(constants: Mapping[str, float], name: str, step: str) -> float:
    if name not in constants:
        raise DistributionError(f"the {step} step needs the chain constant {name!r}, which the record's constants lack")
    return float(constants[name])


def _bound(bound: float | None, step: str) -> float:
    if bound is None:
        raise DistributionError(f"the {step} step needs the record's bound, which is null")
    return float(bound)


def _chain(chain: Sequence[str]) -> tuple[str, ...]:
    steps = tuple(chain)
    unknown = [step for step in steps if step not in CHAIN_STEPS]
    if unknown:
        raise DistributionError(
            f"the chain {list(steps)!r} names {unknown!r}: a step is one of {', '.join(CHAIN_STEPS)}"
        )
    if REFLECT in steps and SHIFT in steps:
        raise DistributionError(
            f"the chain {list(steps)!r} has a reflection and a shift: the record carries one bound, "
            "which cannot give both"
        )
    return steps


def to_fit_domain(
    values: Any, chain: Sequence[str], constants: Mapping[str, float], bound: float | None = None
) -> np.ndarray:
    """The values the published family describes: `values` carried through the published `chain`, in the order it lists.

    A reflection takes `bound - x`, a shift adds `-bound`, a standardization subtracts the `mean` and divides by the
    `std`, and a Box-Cox power is `((x + boxcox_shift) ** boxcox_exponent - 1) / boxcox_exponent`, or its logarithm at
    exponent 0, `nan` where `x + boxcox_shift` is below 0. `identity` changes nothing. A step whose constant or bound
    the record lacks is refused naming it.
    """
    transformed = np.array(values, dtype=float)
    for step in _chain(chain):
        if step == REFLECT:
            transformed = _bound(bound, step) - transformed
        elif step == SHIFT:
            transformed = transformed - _bound(bound, step)
        elif step == STANDARDIZE:
            std = _constant(constants, "std", step)
            if not std > 0.0:
                raise DistributionError(f"the standardization's std is {std!r}: it is above 0")
            transformed = (transformed - _constant(constants, "mean", step)) / std
        elif step == BOXCOX:
            exponent = _constant(constants, "boxcox_exponent", step)
            base = transformed + _constant(constants, "boxcox_shift", step)
            with np.errstate(divide="ignore", invalid="ignore", over="ignore"):
                base = np.where(base >= 0.0, base, np.nan)
                transformed = np.log(base) if exponent == 0.0 else (np.power(base, exponent) - 1.0) / exponent
    return transformed


def _mass_between(frozen: Any, lower: Any, upper: Any) -> np.ndarray:
    """The probability `frozen` puts between `lower` and `upper`, measured from the tail the interval lies in.

    A difference of two distribution values near 1 loses the small mass between them, so an interval in the upper half
    is measured by survival functions and one in the lower half by distribution functions.
    """
    low, high = np.asarray(lower, dtype=float), np.asarray(upper, dtype=float)
    return np.where(
        frozen.cdf(low) >= 0.5,
        frozen.sf(low) - frozen.sf(high),
        frozen.cdf(high) - frozen.cdf(low),
    )


def real_space_cdf(
    values: Any,
    family: str,
    parameters: Sequence[float],
    chain: Sequence[str],
    constants: Mapping[str, float],
    bound: float | None,
    interval: Sequence[float | str],
) -> np.ndarray:
    """The family's distribution function truncated to `interval` and read through the chain, at each real value.

    `interval` is the record's published interval of the transformed domain, ends as numbers or as the strings
    `"inf"` and `"-inf"` a record writes. The result is 0 at and below the values the chain can produce and 1 at and above
    them, increasing in the value for every chain (a reflection reverses the transformed order, and the map reverses it
    back), and `nan` where the value is `nan`. It equals the producer's `ChainMap.forward` for the same fit.
    """
    steps = _chain(chain)
    frozen = _frozen(family, parameters)
    if len(interval) != 2:
        raise DistributionError(f"the interval is {list(interval)!r}: it is a lower and an upper end")
    lower, upper = float(interval[0]), float(interval[1])
    mass = float(_mass_between(frozen, lower, upper))
    if not mass > 0.0:
        raise DistributionError(f"the family {family!r} has no mass inside the interval [{lower}, {upper}]")
    real = np.asarray(values, dtype=float)
    increasing = steps.count(REFLECT) % 2 == 0
    transformed = to_fit_domain(real, steps, constants, bound)
    outside_domain = np.isnan(transformed) & ~np.isnan(real)
    clipped = np.clip(np.where(np.isnan(transformed), lower, transformed), lower, upper)
    part = _mass_between(frozen, lower, clipped) if increasing else _mass_between(frozen, clipped, upper)
    result = np.clip(part / mass, 0.0, 1.0)
    result = np.where(outside_domain, 0.0 if increasing else 1.0, result)
    return np.where(np.isnan(real), math.nan, result)


__all__ = [
    "BOXCOX",
    "CHAIN_STEPS",
    "FAMILIES",
    "IDENTITY",
    "REFLECT",
    "SHIFT",
    "STANDARDIZE",
    "DistributionError",
    "Family",
    "UnknownFamilyError",
    "cdf",
    "pdf",
    "ppf",
    "real_space_cdf",
    "to_fit_domain",
]
