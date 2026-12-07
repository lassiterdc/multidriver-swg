"""Equivalence test of the legacy unit `_b6_simulate_from_vincop.py:746-770` owned by generator-validation.

The test runs the unit's lift (the stored legacy text with declared bindings, on committed synthetic fixtures),
asks the owning system's registered callable for the same output, and compares the two. No callable is registered
yet, so the test fails at its comparison against a placeholder lying outside its licence. The licence is a literal
in the test: floating-point data compares at a relative tolerance of one part in a billion, with everything else
(labels, texts, counts) exact.

The unit is a cell that compares the simulated events with the observed ones and reaches a draw only through a
function it calls: the pandas bootstrap of `_utils.py:733`, a resample that reads numpy's global state and names no
seed. It does not draw from the vine library, so no seed fixture is read. Because a draw reached through a callee
cannot be fixed by the lift, the lift declares `unseeded`, its value is not stored, and the test compares only what
does not depend on the draw: the lift packs the draw-dependent components under names containing `draw`, and the
licence drops them by name. Running the lift twice, the full values differ from run to run, so the draws are real;
every component that moved between the two runs is among the dropped ones.

- lines 746-770: the pair names and observed Kendall's tau of the last source tested, and for each of the four saved
  figures the path, the keyword arguments, the axis labels, the dashed observed-statistic lines and the titles of the
  observed and simulated panels. Dropped: the test's result, p-value and simulated tau bounds, and per figure the
  titles that state a test's result, the histogram bars and the percentile text.

The comparison cell of lines 597-626 moved to dependence-modelling with the ledger re-scope of DR-15.

`RULINGS` records the register entries this unit reaches through the functions it calls, each under the register's
own key: the `OBLIGED` entries at `_utils.py:598` and `:723`, and the `LICENSED` unseeded-draw entry at `_utils.py:733`,
whose draw is exactly what the dropped components depend on, and the one at `_utils.py:431`, which the unit reaches by
static call (the evaluator names `simulate_from_copula`) and never executes, since the cell passes no copula. The unit
holds no entry in its own lines and none of the texts it runs holds a stop marker.
"""

import pytest

from tests.correspondence import compare
from tests.equivalence import _support

RULINGS = {
    "_utils.py:421-434": {431: "LICENSED"},
    "_utils.py:597-604": {598: "OBLIGED"},
    "_utils.py:718-746": {723: "OBLIGED", 733: "LICENSED"},
}

DEFAULT = compare.Tolerance(rtol=1e-9, atol=0.0)
PAIR_DRAW_COMPONENTS = [
    "result_draw_mc_result",
    "result_draw_mc_pvalue",
    "result_draw_lowerbound",
    "result_draw_upperbound",
] + [f"fig{index:02d}__{name}" for index in range(4) for name in ("draw_titles_tests", "draw_bars", "draw_texts")]


@pytest.mark.equivalence(unit="_b6_simulate_from_vincop.py:746-770", system="generator-validation")
def test_the_pairwise_rank_correlation_cell_reports_the_same_pairs_and_figures(new_side, request):
    """Equivalence of the pairs, observed Kendall's tau and the four saved figures; the bootstrap-dependent test results, bounds, bars and texts are dropped by name."""
    licence = _support.Rescoped(DEFAULT, PAIR_DRAW_COMPONENTS)
    _support.check(request, new_side, licence)
