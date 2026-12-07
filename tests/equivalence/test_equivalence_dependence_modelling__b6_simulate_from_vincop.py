"""Equivalence tests of the legacy units of `_b6_simulate_from_vincop.py` owned by dependence-modelling.

Each test runs the unit's lift (the stored legacy text with declared bindings, on committed synthetic fixtures), asks
the owning system's registered callable for the same output, and compares the two. No callable is registered yet, so
each test fails at its comparison against a placeholder lying outside its licence. The licence is a literal in each
test. The registered callable is called as `callable(part, inputs)`.

The simulation cell of lines 489-596 is shared by three systems (DQ-3, option 2; keys corrected by DR-20 to the project
architecture's row 6), and this system owns the part that draws from the fitted vine copula and transforms the draw
back to real space: the key `_b6_simulate_from_vincop.py:522-548`. The range is the middle of the legacy per-type
loop, so its lift is the adapted form: the loop's own header is added in front of it and one line after it keeps each
type's real-space draw.

The value test compares the nine real-space columns of the over-simulation (three per event type), bit for bit, a NaN
matching a NaN: the licence is `compare.Exact()`. The vine copula's `simulate` is seeded: the legacy call names its
seeds (`seeds = random_seed`), so it keeps them (the rule for named seeds), and the lift binds that name to the
committed fixture `seed`, which the test hands to the registered callable as `inputs["seed"]`; the callable passes it
to each of the three `simulate` calls. The source tag and the fraction invalid (lines 556-562), the counts and the kept
samples belong to event-occurrence-modelling, and the thresholds and labels to combined-event-identification.

The second test, lines 597-626, is a comparison cell moved here from generator-validation (DR-15): per copula source it
keeps the simulated table's statistic columns and, for each statistic, calls `compare_2_distributions`, which resamples
with the pandas bootstrap of `_utils.py:1015-1016` on numpy's global state and names no seed. The lift declares
`unseeded`, packs the draw-dependent components under names containing `draw`, and the licence drops them by name. It
compares the per-source simulated tables, the folders asked for, and for each of the twelve saved figures the path, the
keyword arguments of the save, the axis counts, labels and limits; for the six full-sample histograms their bars,
lines, texts and legend, and for the six bootstrap p-value figures the names of their panels. Dropped: the panel titles
that state a rejection rate and the p-value histogram bars of those six figures.

`RULINGS` records the register entries the units reach through the functions they call, each under the register's
own key: the unseeded copula sampling of `_utils.py:421-434`, which the draw lines call with seeds named, and for lines
597-626 the `OBLIGED` entry at `_utils.py:902` and the `LICENSED` unseeded-draw entries at `_utils.py:1015` and `:1016`,
whose draws are exactly what the dropped components depend on.
"""

import pytest

from tests.correspondence import compare
from tests.equivalence import _support

RULINGS = {
    "_utils.py:421-434": {431: "LICENSED"},
    "_utils.py:857-921": {902: "OBLIGED"},
    "_utils.py:991-1055": {1015: "LICENSED", 1016: "LICENSED"},
}

DEFAULT = compare.Tolerance(rtol=1e-9, atol=0.0)
# six `compare_2_distributions` calls save a bootstrap p-value figure and then a histogram, so figures 0, 2, ... 10 are the first kind
DISTRIBUTION_DRAW_COMPONENTS = [
    f"fig{index:02d}__{name}" for index in range(0, 12, 2) for name in ("draw_titles", "draw_bars")
]


@pytest.mark.equivalence(unit="_b6_simulate_from_vincop.py:522-548", system="dependence-modelling")
def test_the_inverse_transform_leaves_the_same_real_space_over_simulation(new_side, request):
    """Equivalence, bit for bit, of the nine real-space columns of the over-simulation (three per event type), a NaN matching a NaN."""
    _support.check(request, new_side, compare.Exact())


@pytest.mark.equivalence(unit="_b6_simulate_from_vincop.py:597-626", system="dependence-modelling")
def test_the_distribution_comparison_cell_saves_the_same_figures_and_tables(new_side, request):
    """Equivalence of the per-source simulated tables and the twelve saved figures; the bootstrap-dependent rates and bars are dropped by name."""
    licence = _support.Rescoped(DEFAULT, DISTRIBUTION_DRAW_COMPONENTS)
    _support.check(request, new_side, licence)
