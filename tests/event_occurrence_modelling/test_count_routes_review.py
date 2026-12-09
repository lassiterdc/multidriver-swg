"""Reviewer probes of the count routes: the statistics of each route's draw and the invariants every simulated record keeps.

Each test states a property of the routes or of the pair's legacy side that the builder's tests leave to a fixed
small draw; a failing test is a finding. Every record below is invented and every draw is seeded.
"""

from __future__ import annotations

import numpy as np
import pandas as pd
import pytest

from multidriver_swg.event_occurrence_modelling import (
    ROUTES,
    OccurrenceRecord,
    independent_poisson,
    legacy_simulated_counts,
    rate,
    resample_record_years,
    simulate_counts,
)

TYPES = ("rain", "surge", "compound")


def _observed(counts: list[tuple[int, int, int]], covered_days: int | None = None) -> OccurrenceRecord:
    """An observed record of one row per count triple (rain, surge, compound), one year each from 2001 on."""
    frame = pd.DataFrame(counts, columns=list(TYPES))
    frame["any"] = frame[list(TYPES)].sum(axis=1)
    frame["first_day"] = pd.to_datetime([f"{2001 + i}-01-01" for i in range(len(frame))])
    frame["uncovered_days"] = 0
    frame["uncovered_rainfall_days"] = 0
    frame["uncovered_water_level_days"] = 0
    days = 365 * len(frame) if covered_days is None else covered_days
    return OccurrenceRecord("observed", frame, len(frame), year_start="01-01", missing_day_limit=7, covered_days=days)


def test_the_resampling_route_draws_every_observed_year_with_equal_probability():
    """Over many draws each observed year is drawn about as often as every other, the last one included.

    Class: four observed years, 40,000 simulated years; a share of each year within four standard deviations of 1/4.
    Why: the route is a uniform draw with replacement; a bound that leaves out the last row, favours the first, or
    weights years by their counts moves a share far outside the band while any 200-draw coverage check still passes.
    Killed by: an exclusive upper bound one too low, drawing positions with unequal weights, drawing without replacement.
    Second correct implementation: any uniform draw of row positions; the shares land inside the band.
    """
    observed = _observed([(3, 0, 1), (0, 4, 2), (1, 1, 5), (6, 2, 0)])
    draws = 40_000

    simulated = resample_record_years(observed, draws, np.random.default_rng(101))

    shares = simulated.counts["source_year"].value_counts().reindex(range(4), fill_value=0).to_numpy() / draws
    band = 4 * np.sqrt(0.25 * 0.75 / draws)
    assert np.abs(shares - 0.25).max() < band, shares.tolist()


def test_the_poisson_route_draws_its_types_independently_of_one_another():
    """Three types with one rate each draw three unrelated sequences: their pairwise correlation is near zero and no two are equal.

    Class: observed totals equal across the three types (rate 2 each), 20,000 simulated years.
    Why: the route's known issue is that it LOSES the dependence between types, so it must draw each type on its own;
    a draw that repeats one generator state per type returns three identical columns, and a draw that shares one
    uniform across types returns perfectly correlated ones, with the right mean in both cases.
    Killed by: re-seeding the generator for each type, or drawing one Poisson column and copying it.
    Second correct implementation: any draw that advances one generator through the three types in turn.
    """
    observed = _observed([(2, 2, 2)] * 5)

    simulated = independent_poisson(observed, 20_000, np.random.default_rng(7))

    columns = simulated.counts[list(TYPES)]
    correlation = columns.corr().to_numpy()
    assert np.abs(correlation[np.triu_indices(3, k=1)]).max() < 0.05, correlation.tolist()
    assert not (columns["rain"] == columns["surge"]).all()
    assert not (columns["surge"] == columns["compound"]).all()


def test_the_poisson_route_rates_are_per_record_year_even_when_the_record_covers_fewer_days():
    """With a record that covers 1,000 days over four years, each type's mean simulated count is its total over its four years.

    Class: observed totals of 10, 6 and 2 over four years, 1,000 covered days, 50,000 simulated years.
    Why: the covered-day rate is the pre-refactor side's; the route's own rate is per record year, and a route that
    reached for the covered-day rate would draw at 10 / (1000 / 365) = 3.65 for rain instead of 2.5.
    Killed by: reading `rate_over_covered_days`, or dividing by anything but the year count.
    Second correct implementation: any route that draws at `rate(observed, type)`; each mean is within 0.05 of it.
    """
    observed = _observed([(4, 3, 1), (3, 2, 1), (2, 1, 0), (1, 0, 0)], covered_days=1000)

    simulated = independent_poisson(observed, 50_000, np.random.default_rng(13))

    for event_type, expected in zip(TYPES, (2.5, 1.5, 0.5), strict=True):
        assert rate(observed, event_type) == expected
        assert simulated.counts[event_type].mean() == pytest.approx(expected, abs=0.05)


@pytest.mark.parametrize("route", sorted(ROUTES))
def test_a_simulated_record_keeps_its_invariants_and_leaves_the_observed_record_unchanged(route):
    """For either route the simulated record is a new record: any is the sum of the three types, each year has a source tag or none, the observed record is not touched.

    Class: each registered route over four observed years of distinct vectors, 60 simulated years.
    Why: later components read `any`, `source_year`, the observed year count and the number of distinct count vectors
    off the record; a route that edited the observed frame in place, left `any` stale, or counted vectors from the
    observed record would pass a check of the three type columns alone.
    Killed by: writing into the observed frame, `any` copied from the observed row, a distinct-vector count of the
    observed record, a source tag on the Poisson route or a missing one on the resampling route.
    Second correct implementation: any route building its record from the drawn counts alone.
    """
    observed = _observed([(3, 0, 1), (0, 4, 2), (1, 1, 5), (6, 2, 0)])
    before = observed.counts.copy()

    simulated = simulate_counts(observed, 60, route, np.random.default_rng(21))

    counts = simulated.counts
    assert simulated.kind == "simulated"
    assert simulated.year_count == len(counts) == 60
    assert simulated.observed_year_count == observed.year_count
    assert (counts["any"] == counts[list(TYPES)].sum(axis=1)).all()
    assert simulated.distinct_count_vectors == len(counts[list(TYPES)].drop_duplicates())
    assert counts["source_year"].isna().all() == (route == "independent_poisson")
    assert observed.counts.equals(before)


def test_the_legacy_side_resolves_an_absent_route_to_the_default_and_refuses_an_unknown_one():
    """The pair's pre-refactor side reads a route of None as the resampling route, and an unknown name is refused naming the registered ones.

    Class: the legacy side with no route and with a misspelled one.
    Why: the two sides are compared on one input, so the pre-refactor side must take the same route argument as the
    current side; a side that treated None as the Poisson route, or that drew the resampling route for any name it did
    not know, would be compared with the current side on a different route than the run configured.
    Killed by: a default other than the resampling route on the legacy side, a silent fallback for an unknown name.
    Second correct implementation: resolving the route through the registry before or after the draw's size.
    """
    observed = _observed([(3, 0, 1), (0, 4, 2), (1, 1, 5), (6, 2, 0)])

    unnamed = legacy_simulated_counts(observed, 12, None)
    named = legacy_simulated_counts(observed, 12, "resample_record_years")

    assert unnamed == named
    with pytest.raises(ValueError) as caught:
        legacy_simulated_counts(observed, 12, "poisson")
    assert "'poisson'" in str(caught.value)
    assert all(f"'{name}'" in str(caught.value) for name in ROUTES)
