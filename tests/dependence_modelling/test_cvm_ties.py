"""The tie rule of the Cramér-von Mises replicate's pseudo-observations.

A parametric-bootstrap replicate's statistic is computed on rank pseudo-observations of the drawn table, and
`cvm._pseudo_observations` reads them through the vendored empirical CDF at the Weibull convention `(0, 0)` under the
averaged tie rule. Those are the values the module's own `rankdata(column, method="average") / (rows + 1)` gave, now
stated as the primitive's arguments rather than as a division, so the tie rule is named at the one call that takes it.
"""

from __future__ import annotations

import numpy as np

from multidriver_swg.dependence_modelling.cvm import _pseudo_observations


def test_a_tie_group_takes_the_mid_rank() -> None:
    """Property: a repeated value reads the mean of the positions its members jointly take, so `[1, 1, 3]` reads `[.375, .375, .75]`.

    Class: a sample holding one value twice. Why: `average` is the legacy mid-rank, and a tie group read by the other
    rule the primitive takes (`max`, the flood toolkit's duplicate reduction) states a different empirical CDF at the
    same sample. Kills: a call that leaves the tie rule to a default, or passes `max`.
    Second implementation: the same values through `empirical_cdf` directly; only this call path is pinned.
    """
    pseudo = _pseudo_observations(np.array([[1.0], [1.0], [3.0]]))
    assert pseudo[:, 0].tolist() == [0.375, 0.375, 0.75]


def test_distinct_values_read_the_weibull_positions_in_the_input_order() -> None:
    """Property: without a tie each value reads `i / (n + 1)` at its own rank, in the order the draw came in.

    Class: a column with no repeated value. Why: the Weibull convention is what the removed division computed, so
    another `(alpha, beta)` or a reading that returns values in ascending order would move every replicate's statistic.
    Kills: a different convention, or a reading ordered by value rather than by position.
    Second implementation: any sample of distinct values; four keep the assertion readable.
    """
    pseudo = _pseudo_observations(np.array([[3.0], [1.0], [2.0], [4.0]]))
    np.testing.assert_allclose(pseudo[:, 0], [0.6, 0.2, 0.4, 0.8], rtol=0, atol=0)
