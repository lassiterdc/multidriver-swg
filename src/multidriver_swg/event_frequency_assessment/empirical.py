"""The empirical frequency primitives, copied from the flood frequency toolkit.

`calculate_positions` is the flood frequency toolkit's function of that name, taken from
`src/flood_frequency_toolkit/core/empirical_frequency_analysis.py:38-99` at commit `c8aae10`, and tagged in
place here with that source. `empirical_cdf` is this system's empirical distribution function over the same
positions, adding the tie rule a sample with repeated values needs.

PLOTTING POSITIONS. The generalized Hazen family assigns the value of ascending rank `i`, in a sample of `n`
values,

    F_i = (i - alpha) / (n + 1 - alpha - beta)

The named methods and their `(alpha, beta)`:

    Weibull     (0.0,   0.0)    unbiased for any distribution
    Hazen       (0.5,   0.5)    the midpoint of each class interval
    Cunnane     (0.4,   0.4)    approximately unbiased for the normal distribution
    Gringorten  (0.44,  0.44)   approximately unbiased for the Gumbel distribution
    Blom        (0.375, 0.375)  approximately unbiased for the normal distribution

No convention has a default: `alpha` and `beta` are required, because a default would rank a sample against a
convention its operator never chose and the run's record would name no convention at all.

TIES. A sample may hold one value more than once — two events of the same depth, say — and a position ranks
values, so the members of a tie group have to reach one value of the distribution. `empirical_cdf` takes the
rule as an argument and none of the rules is a default:

- `average` gives every member of a group the mean of the positions its members take, which is the mid-rank;
- `max` reproduces the flood toolkit's duplicate-value reduction, which leaves a group on one position, the one
  its first occupant in ascending order takes.

MISSING VALUES. A NaN is not a value to rank. `calculate_positions` refuses it unless the caller passes a
`fillna_val`, and then substitutes that value, ranks the substituted sample, and gives the substituted entries one
position — the largest of the positions they jointly take — as the toolkit does.
"""

from __future__ import annotations

import numpy as np
from scipy.stats.mstats import plotting_positions

# The source of `calculate_positions`, named in place so a later reader can diff the copy against the original.
SOURCE = "flood-frequency-toolkit src/flood_frequency_toolkit/core/empirical_frequency_analysis.py:38-99 at c8aae10"

TIES: tuple[str, ...] = ("average", "max")
"""The tie rules `empirical_cdf` takes; none of them is a default."""


class EmpiricalError(ValueError):
    """An empirical assignment that cannot be computed from what it was given, with the reason in its message."""


def calculate_positions(data: np.ndarray, alpha: float, beta: float, fillna_val: float = np.nan) -> np.ndarray:
    """The plotting position of every value of `data`, in the input's order, under the convention `(alpha, beta)`.

    `alpha` and `beta` carry no default. The positions rank values, so the two are the whole of the convention a
    sample is read against, and a sample ranked against a convention no operator chose is a sample whose figure
    the run's record cannot name. `fillna_val` defaults to NaN, which fills nothing: a NaN in `data` is refused
    until the caller states the value to substitute, because a NaN ranks nowhere and silently dropping it would
    shorten the sample behind a figure that claims its size.
    """
    values = np.asarray(data, dtype=float)
    idx_null = np.isnan(values)
    if idx_null.any():
        if np.isnan(fillna_val):
            raise EmpiricalError(
                f"calculate_positions: {int(idx_null.sum())} of {values.size} values are NaN and no fill was "
                "given, so there is no value to rank: pass fillna_val to substitute one"
            )
        values = values.copy()
        values[idx_null] = fillna_val
    positions = np.asarray(plotting_positions(values, alpha=alpha, beta=beta), dtype=float)
    if idx_null.any():
        positions[idx_null] = positions[idx_null].max()
    return positions


def empirical_cdf(data: np.ndarray, alpha: float, beta: float, ties: str) -> np.ndarray:
    """The empirical CDF of every value of `data`, in the input's order, under `(alpha, beta)` and the rule `ties`.

    `ties` is one of `TIES` and names no default: `average` gives a tie group the mean of its members' positions,
    and `max` gives it the position its first occupant in ascending order takes, which is the flood toolkit's
    duplicate-value reduction.
    """
    if ties not in TIES:
        raise EmpiricalError(
            f"empirical_cdf: {ties!r} is not a tie rule; the rules are {', '.join(TIES)}, and none of them is a default"
        )
    values = np.asarray(data, dtype=float)
    if values.ndim != 1:
        raise EmpiricalError(f"empirical_cdf: the sample carries {values.ndim} axes and a sample is one series")
    positions = calculate_positions(values, alpha, beta)
    if values.size == 0:
        return positions
    _, inverse = np.unique(values, return_inverse=True)
    if ties == "average":
        reduced = np.bincount(inverse, weights=positions) / np.bincount(inverse)
    else:
        reduced = np.full(int(inverse.max()) + 1, np.inf, dtype=float)
        np.minimum.at(reduced, inverse, positions)
    return reduced[inverse]
