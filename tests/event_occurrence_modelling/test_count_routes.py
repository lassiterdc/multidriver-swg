"""Tests of the count routes: what each route draws, how a route name is resolved, the legacy draw of the pair, and the histogram bars.

Every record below is invented. Each expectation is stated from the definition of the route or of the figure: the
resampling route copies a drawn year's three counts together and tags the year, the Poisson route draws each type at
its own rate and tags nothing, the pair's pre-refactor side draws 1.5 times the years under the legacy seed, and
the bars of a series of whole-number bins sum to one.
"""

from __future__ import annotations

import numpy as np
import pandas as pd
import pytest

import multidriver_swg.event_occurrence_modelling.count_routes as count_routes
from multidriver_swg.dispatch import SideSelection, function_for
from multidriver_swg.event_occurrence_modelling import (
    DEFAULT_ROUTE,
    ROUTES,
    OccurrenceRecord,
    OccurrenceRecordError,
    count_histograms,
    independent_poisson,
    read_occurrence_record,
    resample_record_years,
    resolve_route,
    simulate_counts,
    write_occurrence_record,
)

PAIR = "event-occurrence-modelling.simulated-counts"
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


# Four years whose count vectors are all different and whose three counts differ within each year, so a year copied
# whole and three counts drawn apart cannot give the same table.
OBSERVED = _observed([(3, 0, 1), (0, 4, 2), (1, 1, 5), (6, 2, 0)])


def test_the_resampling_route_copies_each_drawn_years_three_counts_together_and_tags_the_year():
    """Every simulated year holds the rain, surge and compound counts of the observed year its `source_year` names, and the record holds exactly the years asked for.

    Class: the resampling route over four observed years of distinct vectors, 200 simulated years.
    Killed by: drawing each type's year separately (the vectors would stop being observed vectors), copying the
    counts without the source tag, or drawing more or fewer years than asked.
    Second correct implementation: any uniform draw with replacement of row positions; the rows still match.
    """
    simulated = resample_record_years(OBSERVED, 200, np.random.default_rng(5))

    assert simulated.kind == "simulated"
    assert simulated.year_count == len(simulated.counts) == 200
    assert simulated.observed_year_count == 4
    source = simulated.counts["source_year"].to_numpy(dtype=int)
    assert set(source) == {0, 1, 2, 3}  # 200 draws over 4 years reach each
    for column in (*TYPES, "any"):
        assert simulated.counts[column].to_numpy().tolist() == OBSERVED.counts[column].to_numpy()[source].tolist()
    assert simulated.distinct_count_vectors == 4


def test_two_draws_from_generators_built_from_one_seed_write_byte_identical_records(tmp_path):
    """Equal seeds give equal written records on both routes, and a different seed gives a different record.

    Class: both routes, the writer, 50 simulated years of 4 observed years.
    Killed by: a route that draws from global state, or that names a seed of its own.
    Second correct implementation: any route that uses the generator it is given and no other source.
    """
    for route in ROUTES:
        written = []
        for index, seed in enumerate((11, 11, 12)):
            record = simulate_counts(OBSERVED, 50, route, np.random.default_rng(seed))
            path = tmp_path / f"{route}-{index}.json"
            write_occurrence_record(record, path, synthetic_years=50)
            written.append(path.read_bytes())
        assert written[0] == written[1]
        assert written[0] != written[2]


def test_the_poisson_route_draws_each_type_at_the_rate_the_rate_function_gives_it(monkeypatch):
    """Each type's counts follow the rate `rate` returns for that type, and the route tags no source year.

    Class: the Poisson route with `rate` replaced by a function that gives rain and compound a rate of 0 and
    surge a rate of 1,000, so a route that read the totals directly or one rate for all types is told apart.
    Killed by: reading the totals instead of `rate`, one rate for every type, or tagging a source year.
    Second correct implementation: any draw whose mean per year is the rate; the three bounds below hold.
    """
    monkeypatch.setattr(count_routes, "rate", lambda record, event_type: 1000.0 if event_type == "surge" else 0.0)

    simulated = independent_poisson(OBSERVED, 40, np.random.default_rng(3))

    assert (simulated.counts["rain"] == 0).all()
    assert (simulated.counts["compound"] == 0).all()
    assert simulated.counts["surge"].between(800, 1200).all()
    assert (simulated.counts["any"] == simulated.counts["surge"]).all()
    assert simulated.counts["source_year"].isna().all()


def test_the_poisson_route_reads_the_rate_of_the_observed_record_through_rate():
    """With the real `rate`, the mean simulated count per year is the observed type's total over its year count.

    Class: observed totals of 10 rain events over 4 years, so the rate is 2.5; 4,000 simulated years.
    Killed by: dividing by something other than the year count.
    Second correct implementation: any unbiased draw; the mean of 4,000 Poisson(2.5) draws lies within 0.2.
    """
    observed = _observed([(4, 0, 0), (3, 0, 0), (2, 0, 0), (1, 0, 0)])

    simulated = independent_poisson(observed, 4000, np.random.default_rng(8))

    assert simulated.counts["rain"].mean() == pytest.approx(2.5, abs=0.2)
    assert (simulated.counts["surge"] == 0).all()


def test_a_route_that_is_none_runs_the_default_route_and_resolves_to_its_name():
    """`None` resolves to the default route's entry and draws what naming it draws.

    Class: the unnamed route against the default's own name, from equal seeds.
    Killed by: a default that is a different route, or one that is not registered.
    Second correct implementation: resolving the default before or after the registry lookup; same records.
    """
    named = simulate_counts(OBSERVED, 30, DEFAULT_ROUTE, np.random.default_rng(2))
    unnamed = simulate_counts(OBSERVED, 30, None, np.random.default_rng(2))

    assert DEFAULT_ROUTE == "resample_record_years"
    assert resolve_route(None) is ROUTES[DEFAULT_ROUTE]
    assert resolve_route(None).name == DEFAULT_ROUTE
    assert unnamed == named


def test_an_unknown_route_is_refused_naming_it_and_every_registered_name():
    """A name the registry does not hold raises, and the message names the value and both registered names.

    Class: a misspelled route name.
    Killed by: falling back to the default for an unknown name, or naming only the value.
    Second correct implementation: any refusal that carries the same two facts.
    """
    with pytest.raises(ValueError) as caught:
        simulate_counts(OBSERVED, 10, "poisson", np.random.default_rng(1))

    message = str(caught.value)
    assert "'poisson'" in message
    assert all(f"'{name}'" in message for name in ROUTES)


def test_only_the_poisson_route_carries_a_known_issue_and_every_entry_names_its_decision():
    """The registry's two entries carry the decision that admits them, and the dependence the Poisson route loses is its known issue.

    Class: the two registered entries.
    Killed by: a known issue on the resampling route, none on the Poisson route, or an entry with no decision.
    Second correct implementation: any registry holding the same facts.
    """
    assert set(ROUTES) == {"resample_record_years", "independent_poisson"}
    assert ROUTES["resample_record_years"].known_issues == ()
    assert len(ROUTES["independent_poisson"].known_issues) == 1
    assert "dependence between event types" in ROUTES["independent_poisson"].known_issues[0]
    assert all(entry.decision == "DR-5" and entry.name == name for name, entry in ROUTES.items())


@pytest.mark.parametrize("years", [0, -3, 1.5, True])
def test_a_synthetic_year_count_that_is_not_a_positive_whole_number_is_refused(years):
    """A route refuses a year count of zero, a negative, a fraction or a boolean, naming it.

    Class: four values outside the form, on the resampling route.
    Killed by: drawing no years, or treating True as one.
    Second correct implementation: any check of the same four values.
    """
    with pytest.raises(ValueError, match=repr(years)):
        resample_record_years(OBSERVED, years, np.random.default_rng(1))


def test_an_observed_record_with_no_year_has_nothing_to_draw_from_and_is_refused():
    """A route refuses an observed record of zero years rather than drawing from nothing.

    Class: an observed record with an empty frame, on each route.
    Killed by: an index error from the generator instead of the record's own refusal.
    Second correct implementation: any refusal naming the record's year count.
    """
    empty = OccurrenceRecord("observed", OBSERVED.counts.iloc[0:0], 0, year_start="01-01", missing_day_limit=7)

    for route in ROUTES.values():
        with pytest.raises(OccurrenceRecordError, match="0 year"):
            route.function(empty, 5, np.random.default_rng(1))


def test_the_pair_sides_are_the_current_route_dispatch_and_the_legacy_draw():
    """The pair registers `simulate_counts` as its current side and `legacy_simulated_counts` as its pre-refactor side.

    Class: the dispatch of the pair under each default side.
    Killed by: registering both sides to one function, or swapping them.
    Second correct implementation: any registration that dispatches the same two functions.
    """
    assert function_for(PAIR, SideSelection(default_side="current")) is simulate_counts
    assert function_for(PAIR, SideSelection(default_side="pre_refactor")) is count_routes.legacy_simulated_counts


@pytest.mark.parametrize("route", sorted(ROUTES))
def test_the_legacy_side_draws_one_and_a_half_times_the_years_and_the_current_side_draws_the_years_asked_for(route):
    """The legacy side returns ceil(1.5 x years) years where the current side returns exactly the years asked for.

    Class: both routes at 7 years (11 legacy years: 10.5 rounded up) and at 20 (30).
    Killed by: rounding down, a factor of 1, or a current side that over-simulates.
    Second correct implementation: any draw of that many years under either side.
    """
    legacy = function_for(PAIR, SideSelection(default_side="pre_refactor"))
    for years, expected in ((7, 11), (20, 30)):
        assert legacy(OBSERVED, years, route).year_count == expected
        assert simulate_counts(OBSERVED, years, route, np.random.default_rng(1)).year_count == years


def test_the_legacy_resampling_is_the_seeded_pandas_resampling_of_the_observed_rows_under_seed_24():
    """The legacy side's resampled counts are the rows `DataFrame.sample(n, replace=True, random_state=24)` picks.

    Class: the resampling route at 20 years, against the library call the legacy script makes.
    Killed by: another seed, sampling without replacement, or drawing the wrong number of rows.
    Second correct implementation: the same rows through any equivalent seeded call.
    """
    legacy = function_for(PAIR, SideSelection(default_side="pre_refactor"))
    expected = OBSERVED.counts[["rain", "surge", "compound"]].sample(n=30, replace=True, random_state=24)

    simulated = legacy(OBSERVED, 20, "resample_record_years")

    assert simulated.counts[list(TYPES)].to_numpy().tolist() == expected.to_numpy().tolist()
    assert simulated.counts["source_year"].to_numpy(dtype=int).tolist() == expected.index.tolist()


def test_the_legacy_poisson_draw_reads_the_rate_from_the_covered_days_and_the_legacy_seed():
    """The legacy Poisson counts are scipy's seeded draws at the covered-day rate, a type's total over covered days divided by 365.

    Class: the Poisson route at 20 years over an observed record of 4 years covering 1,000 days, so the rain rate
    is 10 / (1000 / 365), and the same counts when the record's years are covered in full.
    Killed by: the current rate (total over years), another seed, or a draw of the wrong length.
    Second correct implementation: the same draw through any call that names the seed 24.
    """
    from scipy.stats import poisson

    legacy = function_for(PAIR, SideSelection(default_side="pre_refactor"))
    observed = _observed([(4, 0, 1), (3, 1, 0), (2, 1, 0), (1, 0, 1)], covered_days=1000)

    simulated = legacy(observed, 20, "independent_poisson")

    rain_rate = 10 / (1000 / 365)
    assert simulated.counts["rain"].tolist() == poisson.rvs(rain_rate, size=30, random_state=24).tolist()
    assert simulated.counts["source_year"].isna().all()


def test_the_legacy_poisson_draw_refuses_an_observed_record_without_covered_days():
    """The legacy side needs the covered days its rate divides by and refuses a record that has none.

    Class: the Poisson route over an observed record whose covered days are missing.
    Killed by: falling back to the current rate for a record without covered days.
    Second correct implementation: any refusal that names the covered days.
    """
    observed = OccurrenceRecord("observed", OBSERVED.counts, 4, year_start="01-01", missing_day_limit=7)
    legacy = function_for(PAIR, SideSelection(default_side="pre_refactor"))

    with pytest.raises(OccurrenceRecordError, match="covered days"):
        legacy(observed, 10, "independent_poisson")


def test_a_simulated_record_round_trips_through_the_writer_and_reader(tmp_path):
    """A simulated record from either route is accepted by the writer at the configured years and read back equal.

    Class: both routes, 25 years, with a missing source year under the Poisson route.
    Killed by: a frame the writer refuses or a source year the reader cannot rebuild.
    Second correct implementation: any frame of the same columns and dtypes.
    """
    for route in ROUTES:
        record = simulate_counts(OBSERVED, 25, route, np.random.default_rng(9))
        path = tmp_path / f"{route}.json"

        write_occurrence_record(record, path, synthetic_years=25)

        assert read_occurrence_record(path) == record


# ---- the histogram bars ----


def _frames() -> tuple[pd.DataFrame, pd.DataFrame]:
    """A simulated and an observed table of the four count columns, with different ranges so the bins span both."""
    simulated = pd.DataFrame({"rain": [0, 1, 1, 4], "surge": [0, 0, 2, 2], "compound": [1, 1, 0, 0]})
    observed = pd.DataFrame({"rain": [1, 2, 6], "surge": [0, 1, 1], "compound": [0, 2, 2]})
    for frame in (simulated, observed):
        frame["any"] = frame[["rain", "surge", "compound"]].sum(axis=1)
    return simulated, observed


def test_each_series_of_each_panel_has_densities_that_sum_to_one_over_its_whole_number_bins():
    """The bars of a series are a density histogram over unit bins, so its heights sum to one and its bins span both samples.

    Class: four panels over samples whose ranges differ (rain 0 to 4 against 1 to 6).
    Killed by: counts instead of densities, bins taken from one sample only, or a series missing from a panel.
    Second correct implementation: any density histogram on the same edges.
    """
    simulated, observed = _frames()

    bars = count_histograms(simulated, observed)

    assert list(bars["panel"].unique()) == ["any", "rain", "surge", "compound"]
    for _, group in bars.groupby(["panel", "series"], sort=False):
        assert group["height"].sum() == pytest.approx(1.0)
    rain = bars[(bars["panel"] == "rain") & (bars["series"] == "Simulated")]
    assert len(rain) == 7  # whole numbers 0 to 6: the observed maximum widens the bins
    assert list(bars["series"].unique()) == ["Simulated", "Observed"]


def test_the_three_lower_panels_share_one_axis_and_state_the_observed_years_and_events():
    """The rain, surge and compound panels run from -0.5 to half a unit above the largest simulated count of the three, and every panel states the observed years and events.

    Class: the shared limit (largest simulated count 4, so 4.5) and the observed notes (3 years; rain 9, any 15 events).
    Killed by: limits per panel, a limit from the observed counts, or notes counted over the simulated sample.
    Second correct implementation: any frame stating the same limits and counts.
    """
    simulated, observed = _frames()

    bars = count_histograms(simulated, observed)

    lower = bars[bars["panel"] != "any"]
    assert (lower["x_min"] == -0.5).all()
    assert (lower["x_max"] == 4.5).all()
    assert (bars["observed_years"] == 3).all()
    note = bars.drop_duplicates("panel").set_index("panel")["observed_events"]
    assert note["rain"] == 9
    assert note["any"] == 15


def test_the_top_panel_scales_itself_with_a_margin_of_five_percent_of_its_extent():
    """The `any` panel's limits are the extent of its bars less and plus five percent of that extent.

    Class: the top panel of the frames above.
    Killed by: a margin from the bin edges, a different fraction, or the lower panels' shared axis.
    Second correct implementation: any frame whose limits are the extent widened by 5 percent each side.
    """
    simulated, observed = _frames()

    top = count_histograms(simulated, observed).query("panel == 'any'")

    low, high = top["left"].min(), (top["left"] + top["width"]).max()
    assert top["x_min"].iloc[0] == pytest.approx(low - 0.05 * (high - low))
    assert top["x_max"].iloc[0] == pytest.approx(high + 0.05 * (high - low))
