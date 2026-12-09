"""Equivalence tests of the legacy units of `_b6_simulate_from_vincop.py` owned by event-occurrence-modelling.

Each test runs the unit's lift (the stored legacy text with declared bindings, on committed synthetic fixtures), asks the
owning system's registered callable for the same output, and compares the two. No callable is registered yet, so each
test fails at its comparison against a placeholder lying outside its licence. The licence is a literal in each test:
floating-point data compares at a relative tolerance of one part in a billion, with everything else (dates, counts,
labels, texts) exact.

Each unit yields several tables, rates or charts, so each test compares them packed as the named components of one
dataset (a chart is compared as the data it draws). The registered callable is called as `callable(part, inputs)`.
The unit `479-488` holds one random-draw routine, a seeded bootstrap of rows with replacement: its value test compares
the seeded draw exactly, and a second test, `part="draw-law"`, tests the new routine's draws against the law the legacy
call specifies (uniform picks over the rows, four tests at 0.001 each, 100,000 draws, a seed written here that is the
one `derived_seed` gives for the unit). The unit `627-745` reaches the legacy two-sample test function, whose register
site is recorded in `RULINGS`. No unit of this file reaches a register stop marker.

The simulation cell of lines 489-596 is shared by three systems (DQ-3, option 2; keys corrected by DR-20 to the project
architecture's rows 6 and 7), and this system owns the key `489-489,493-521,556-596`: the cell header, the counts per
type and the over-simulation sizes, the per-type loop's lists, header and skip, the source tag and the invalid share,
the filters and kept samples of each type's valid draws and the four count checks. Its lines 556-596 are the loop body
and what follows it, so its lifts are the adapted form: the loop's header over `dic_labelled_draws` is added in front of
that range, and the star-import of the legacy functions module in the other is replaced by a comment. Its inputs are
the per-type real-space draws AFTER combined-event-identification's labelling (lines 549-555), which the fixture holds,
so its equivalence is conditional on that system's labelling, which that system's own `490-492,549-555` test covers.
The value test compares the three `frac_invalid_*` values, each type's `copula_source` (the returned source) and the
other components, and drops the checks `chk2` and `chk3` by name: they count the sampled surge-only and rain-only
events, which the licensed correction of the filters at lines 564 and 567 changes (the legacy filter
`(a == True) & b == False` reads as `((a == True) & b) == False`, so it keeps every row that is not both). The kept
samples are drawn with `.sample` on numpy's global state, so the lift declares `unseeded`, and its value is not stored.
The draw-law test is the sampling law of the unit's `.sample` calls (the kept-sample draw of lines 565, 568 and 571): a
uniform sample, without replacement, of `k` of the `pool` valid compound events, in uniformly random order (four tests at
0.001 each, 100,000 draws, the seed `derived_seed` gives for this key). Its lift runs the ranges over the compound type
alone, whose filter has no defect, so the pool is twice the count. `RULINGS` also records the five register entries of
the key's own lines (sites 564, 565, 567, 568 and 571), each licensed.
"""

import pytest

from tests.correspondence import compare
from tests.correspondence.binding import RegistrationError
from tests.equivalence import _support

RULINGS = {
    "_utils.py:857-921": {902: "OBLIGED"},
    "_b6_simulate_from_vincop.py:489-489,493-521,556-596": {
        564: "LICENSED",
        565: "LICENSED",
        567: "LICENSED",
        568: "LICENSED",
        571: "LICENSED",
    },
}


@pytest.mark.equivalence(unit="_b6_simulate_from_vincop.py:100-216", system="event-occurrence-modelling")
def test_the_occurrence_count_function_returns_the_same_yearly_tables(new_side, request):
    """Equivalence of the yearly event-count tables the function returns for a calendar-year and a mid-year start."""
    _support.check(request, new_side, compare.Tolerance(rtol=1e-9, atol=0.0))


@pytest.mark.equivalence(unit="_b6_simulate_from_vincop.py:217-233", system="event-occurrence-modelling")
def test_the_observed_count_cell_leaves_the_same_tables(new_side, request):
    """Equivalence of the yearly counts, the counts kept for fitting, the occurrence table and the valid dates the cell leaves."""
    _support.check(request, new_side, compare.Tolerance(rtol=1e-9, atol=0.0))


@pytest.mark.equivalence(unit="_b6_simulate_from_vincop.py:384-392", system="event-occurrence-modelling")
def test_the_poisson_rate_function_returns_the_same_rates(new_side, request):
    """Equivalence of the Poisson rate the function estimates for each event type."""
    _support.check(request, new_side, compare.Tolerance(rtol=1e-9, atol=0.0))


@pytest.mark.equivalence(unit="_b6_simulate_from_vincop.py:393-398", system="event-occurrence-modelling")
def test_the_poisson_draw_function_gives_the_same_counts(new_side, request):
    """Equivalence of the yearly counts the function draws for each of three known rates under the seed."""
    _support.check(request, new_side, compare.Tolerance(rtol=1e-9, atol=0.0))


@pytest.mark.equivalence(unit="_b6_simulate_from_vincop.py:399-455", system="event-occurrence-modelling")
def test_the_poisson_rates_cell_leaves_the_same_rates(new_side, request):
    """Equivalence of the three Poisson rates the cell leaves."""
    _support.check(request, new_side, compare.Tolerance(rtol=1e-9, atol=0.0))


@pytest.mark.equivalence(unit="_b6_simulate_from_vincop.py:456-478", system="event-occurrence-modelling")
def test_the_monthly_event_chart_draws_the_same_data(new_side, request):
    """Equivalence of the data the monthly event-count chart draws."""
    _support.check(request, new_side, compare.Tolerance(rtol=1e-9, atol=0.0))


@pytest.mark.equivalence(unit="_b6_simulate_from_vincop.py:479-488", system="event-occurrence-modelling")
def test_the_bootstrap_cell_gives_the_same_sampled_counts_and_chart(new_side, request):
    """Equivalence of the seeded sampled counts, the counts written and the chart the callee draws."""
    _support.check(request, new_side, compare.Tolerance(rtol=1e-9, atol=0.0))


@pytest.mark.equivalence(unit="_b6_simulate_from_vincop.py:627-745", system="event-occurrence-modelling")
@pytest.mark.xfail(raises=RegistrationError, strict=False, reason="registered by the candidate-supply chunk")
def test_the_event_distribution_cell_leaves_the_same_tables_and_charts(new_side, request):
    """Equivalence of the simulated tables, the event counter and the comparison charts the cell leaves."""
    _support.check(request, new_side, compare.Tolerance(rtol=1e-9, atol=0.0))


@pytest.mark.equivalence(
    unit="_b6_simulate_from_vincop.py:479-488", system="event-occurrence-modelling", part="draw-law"
)
def test_the_bootstrap_draws_follow_uniform_picks_over_the_rows(new_side, request):
    """Draw-law test: 100,000 draws of the new bootstrap routine are uniform picks with replacement over the observed rows."""
    _support.check(request, new_side, _support.bootstrap_law(), seed=3012265033)


@pytest.mark.equivalence(
    unit="_b6_simulate_from_vincop.py:489-489,493-521,556-596", system="event-occurrence-modelling"
)
@pytest.mark.xfail(raises=RegistrationError, strict=False, reason="registered by the candidate-supply chunk")
def test_the_simulation_cell_leaves_the_same_counts_fraction_invalid_and_kept_samples(new_side, request):
    """Equivalence of the event counts, the fraction invalid of each type, the number, source and columns of the events returned for each type and the four count checks; the sampled-event checks dropped by name."""
    licence = _support.Rescoped(compare.Tolerance(rtol=1e-9, atol=0.0), ["chk2", "chk3"])
    _support.check(request, new_side, licence)


@pytest.mark.equivalence(
    unit="_b6_simulate_from_vincop.py:489-489,493-521,556-596", system="event-occurrence-modelling", part="draw-law"
)
@pytest.mark.xfail(raises=RegistrationError, strict=False, reason="registered by the candidate-supply chunk")
def test_the_event_sampling_follows_a_uniform_subset_of_the_valid_events(new_side, request):
    """Draw-law test: 100,000 draws of the new sampling routine are uniform samples without replacement, in random order, of the valid compound events."""
    _support.check(request, new_side, _support.subset_law(), seed=3653746351)
