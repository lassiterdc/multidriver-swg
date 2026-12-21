"""Reviewer tests of the candidate supply: the pool's bookkeeping, the keep filters, the assignment and the comparison data.

Every model, map, predicate and table below is invented. Each expectation is stated from the definition rather than from
the implementation: a pool's counts add up whatever the batches were, the legacy keep is the script's own expression
evaluated as Python reads it, the k-th slot of a type takes the k-th accepted candidate whatever the order the slots
arrive in, and the comparison data are what a histogram, a kernel density estimate and the test battery give.
"""

from __future__ import annotations

import itertools
import json

import numpy as np
import pandas as pd
import pytest
import pyvinecopulib as pv
from scipy.stats import expon, gaussian_kde, rankdata

import multidriver_swg.event_occurrence_modelling as eom
from multidriver_swg.dependence_modelling import JointModelArtifact
from multidriver_swg.dependence_modelling.adapter import MarginalMap, to_real_space
from multidriver_swg.dependence_modelling.sampling import sample
from multidriver_swg.event_occurrence_modelling import (
    CandidatePool,
    CandidateShortfall,
    assign,
    candidate_pool,
    event_statistics_comparison,
    keep_by_predicate,
    legacy_keep,
    supply_candidates,
    threshold_problems,
)
from multidriver_swg.generator_validation.shared_tests import two_sample_tests
from multidriver_swg.run_configuration import seed_keyring

STATISTICS = ("peak", "lag")
SLOT_KEY = ["event_type", "year", "event_number"]


def _artifact() -> JointModelArtifact:
    raw = np.random.default_rng(11).uniform(size=(200, 2))
    raw[:, 1] = (raw[:, 0] + raw[:, 1]) / 2
    table = np.column_stack([rankdata(column) / (len(column) + 1) for column in raw.T])
    vine = pv.Vinecop.from_data(table, controls=pv.FitControlsVinecop(num_threads=1))
    return JointModelArtifact(
        event_class="wet",
        statistics=STATISTICS,
        fit_setting={},
        fit_controls={},
        fit_threads=1,
        model=json.loads(vine.to_json()),
    )


def _maps() -> dict[str, MarginalMap]:
    """`peak` is exponential on 0 to 2, so its upper draws are invalid; `lag` is the identity on the unit interval."""
    return {
        "peak": MarginalMap("peak", expon.ppf, expon.cdf, (0.0, 2.0), "increasing"),
        "lag": MarginalMap("lag", lambda u: u, lambda x: x, (0.0, 1.0), "increasing"),
    }


def _identity_maps() -> dict[str, MarginalMap]:
    return {name: MarginalMap(name, lambda u: u, lambda x: x, (0.0, 1.0), "increasing") for name in STATISTICS}


def _predicate(frame: pd.DataFrame) -> np.ndarray:
    return np.where(frame["peak"] > 0.7, "big", "small")


@pytest.fixture(scope="module")
def artifact() -> JointModelArtifact:
    return _artifact()


@pytest.mark.parametrize("seed", range(8))
def test_the_counts_of_a_pool_add_up_to_the_vectors_drawn_whatever_the_seed_and_size(artifact, seed):
    """Valid vectors of the type, invalid vectors and vectors of another type partition every vector drawn.

    Class: the bookkeeping the pool reports. Killed by: a count taken over a batch the pool then cut, or a vector
    counted as both invalid and of another type.
    """
    slots = 3 + 4 * seed
    pool = candidate_pool(artifact, _maps(), _predicate, "big", slots, 0.25, 1_000_000, np.random.default_rng(seed))
    assert len(pool.vectors) == int(np.ceil(slots * 1.25))
    assert pool.drawn == len(pool.vectors) + pool.invalid + pool.other_type
    assert pool.invalid > 0
    assert pool.other_type > 0
    assert not pool.vectors.isna().any().any()
    assert (_predicate(pool.vectors) == "big").all()


def test_the_pool_holds_the_vectors_of_one_draw_in_the_order_the_model_gave_them(artifact):
    """With every vector kept and a limit equal to the target, the pool is the one draw sent to real space, row for row.

    Class: draw order. Killed by: a pool sorted, shuffled or drawn through some other generator.
    """

    def everything(frame):
        return np.full(len(frame), "big")

    pool = candidate_pool(artifact, _identity_maps(), everything, "big", 12, 0.0, 12, np.random.default_rng(5))
    expected = to_real_space(sample(artifact, 12, np.random.default_rng(5)), artifact.statistics, _identity_maps())
    assert pool.vectors.to_numpy() == pytest.approx(expected.values)
    assert pool.vectors.columns.tolist() == list(STATISTICS)


def test_a_refusal_after_some_vectors_were_kept_reports_the_kept_and_exactly_the_limit_drawn(artifact):
    """A rare label and a limit that is no multiple of any batch draw exactly the limit; the refusal names what was kept.

    Class: the draw limit with a partly filled pool. Killed by: drawing a whole batch past the limit.
    """

    def rarely(frame):
        return np.where(frame["peak"] > 1.6, "big", "small")

    with pytest.raises(CandidateShortfall) as error:
        candidate_pool(artifact, _maps(), rarely, "big", 100, 0.0, 77, np.random.default_rng(2))
    refusal = error.value
    assert refusal.drawn == 77
    assert refusal.slots == 100
    assert 0 < refusal.kept < 100
    assert "big" in str(refusal)
    assert str(refusal.kept) in str(refusal)


def test_the_supply_does_not_depend_on_the_order_the_types_are_listed_in(artifact):
    """Each type draws from its own stream of the keyring, so listing `small` before `big` changes neither pool.

    Class: stream independence. Killed by: a stream consumed in listing order.
    """
    slots = pd.DataFrame(
        {"event_type": ["big"] * 5 + ["small"] * 7, "year": list(range(5)) + list(range(7)), "event_number": [1] * 12}
    )

    def supply(models):
        return supply_candidates(
            models, _maps(), _predicate, slots, 0.5, 100_000, seed_keyring(3, "event_occurrence_candidates", {})
        )

    forward = supply({"big": artifact, "small": artifact})
    backward = supply({"small": artifact, "big": artifact})
    for event_type in ("big", "small"):
        assert forward[event_type].vectors.equals(backward[event_type].vectors)
        assert forward[event_type].drawn == backward[event_type].drawn


def test_a_pool_supplied_through_the_keyring_is_the_pool_of_that_types_own_stream(artifact):
    """The pool of `big` equals one built by hand from the stream named `candidates:big` of a keyring with the same seed.

    Class: the stream a type reads. Killed by: a stream named for another type or for the whole supply.
    """
    slots = pd.DataFrame({"event_type": ["big"] * 6, "year": range(6), "event_number": 1})

    def supplied(seed):
        keyring = seed_keyring(seed, "event_occurrence_candidates", {})
        return supply_candidates({"big": artifact}, _maps(), _predicate, slots, 0.5, 100_000, keyring)["big"]

    generator = seed_keyring(9, "event_occurrence_candidates", {}).object_generator("candidates:big")
    by_hand = candidate_pool(artifact, _maps(), _predicate, "big", 6, 0.5, 100_000, generator)
    assert supplied(9).vectors.equals(by_hand.vectors)
    assert not supplied(10).vectors.equals(by_hand.vectors)


@pytest.mark.parametrize("surge,rain,compound", list(itertools.product([False, True], repeat=3)))
def test_the_legacy_keep_is_the_scripts_own_expression_evaluated_as_python_reads_it(surge, rain, compound):
    """For every combination of the three labels the legacy surge and rain keeps equal `(a == True) & c == False` read by Python.

    Class: the legacy filter on every label combination. Killed by: a keep written as the author meant it.
    """
    draws = pd.DataFrame({"peak": [1.0], "surge_event": [surge], "rain_event": [rain], "compound_event": [compound]})
    surge_expected = bool(((draws["surge_event"] == True) & draws["compound_event"] == False).iloc[0])  # noqa: E712
    rain_expected = bool(((draws["rain_event"] == True) & draws["compound_event"] == False).iloc[0])  # noqa: E712
    assert len(legacy_keep(draws, "surge")) == int(surge_expected)
    assert len(legacy_keep(draws, "rain")) == int(rain_expected)
    assert len(legacy_keep(draws, "compound")) == int(compound)


def test_the_legacy_keep_drops_a_row_with_an_undefined_value_in_any_column_before_filtering():
    """An undefined statistic removes the row from every type's keep, the surge and rain filters that admit other rows too.

    Class: validity before the filter. Killed by: filtering first and testing validity on the label columns only.
    """
    draws = pd.DataFrame(
        {
            "peak": [1.0, np.nan, 2.0],
            "surge_event": [True, True, False],
            "rain_event": [False, False, False],
            "compound_event": [False, False, False],
        }
    )
    assert legacy_keep(draws, "surge").index.tolist() == [0, 2]
    assert legacy_keep(draws, "rain").index.tolist() == [0, 2]


def test_the_current_keep_returns_the_surviving_rows_under_their_original_index_in_their_original_order():
    """Rows 4, 0 and 3 labelled with the type survive under those labels, and a list of labels works as well as an array.

    Class: what the keep returns. Killed by: a reset index or a sorted result.
    """
    draws = pd.DataFrame({"peak": [0.9, 0.1, np.nan, 0.8, 0.95]}, index=[4, 2, 7, 0, 3])
    kept = keep_by_predicate(draws, "big", lambda frame: ["big" if value > 0.5 else "small" for value in frame["peak"]])
    assert kept.index.tolist() == [4, 0, 3]
    assert kept["peak"].tolist() == [0.9, 0.8, 0.95]


def test_the_assignment_follows_year_then_number_whatever_the_order_the_slots_arrive_in():
    """Slots listed out of order and mixed with another type's still take the accepted candidates in year, number order.

    Class: the order of the slots. Killed by: assigning in row order of the table.
    """
    pool = CandidatePool("rain", pd.DataFrame({"x": list("ABCD")}), 4, 0, 0)
    slots = pd.DataFrame([("surge", 0, 1), ("rain", 1, 2), ("rain", 1, 1), ("rain", 0, 1)], columns=SLOT_KEY)
    before = slots.copy()
    result = assign(pool, slots, [True, True, True, False])
    assert result[["year", "event_number"]].values.tolist() == [[0, 1], [1, 1], [1, 2]]
    assert result["x"].tolist() == ["A", "B", "C"]
    assert slots.equals(before)


def test_an_assignment_uses_the_first_accepted_candidates_and_leaves_the_surplus_unused():
    """With more accepted candidates than slots the extra ones fill nothing, and a rejected one is never used.

    Class: the surplus. Killed by: refusing a surplus, or wrapping around to it.
    """
    pool = CandidatePool("rain", pd.DataFrame({"x": list("ABCDE")}), 5, 0, 0)
    slots = pd.DataFrame([("rain", 0, 1), ("rain", 0, 2)], columns=SLOT_KEY)
    result = assign(pool, slots, [False, True, False, True, True])
    assert result["x"].tolist() == ["B", "D"]
    assert result["candidate"].tolist() == [1, 3]


def test_a_type_with_no_slot_is_assigned_nothing_whatever_the_mask():
    """An empty slot set takes no candidate, so a pool whose candidates are all rejected is not a shortfall.

    Class: the empty assignment. Killed by: demanding one accepted candidate of a type with no slot.
    """
    pool = CandidatePool("rain", pd.DataFrame({"x": list("AB")}), 2, 0, 0)
    slots = pd.DataFrame([("surge", 0, 1)], columns=SLOT_KEY)
    assert len(assign(pool, slots, [False, False])) == 0


def test_the_assignment_refusal_names_the_type_and_its_shortfall():
    """Two slots and one accepted candidate refuse, with the type, the slots, the accepted count and the shortfall of one.

    Class: the refusal's figures. Killed by: a refusal that names a size but not the type.
    """
    pool = CandidatePool("rain", pd.DataFrame({"x": list("AB")}), 2, 0, 0)
    slots = pd.DataFrame([("rain", 0, 1), ("rain", 0, 2)], columns=SLOT_KEY)
    with pytest.raises(CandidateShortfall) as error:
        assign(pool, slots, [True, False])
    assert (error.value.event_type, error.value.slots, error.value.kept) == ("rain", 2, 1)
    assert "rain" in str(error.value)
    assert "shortfall of 1" in str(error.value)


@pytest.mark.parametrize(
    "event_type,surge,rain,expected",
    [
        ("surge", 3.0, 40.0, 1),
        ("surge", 3.0, 39.99, 0),
        ("rain", 2.5, 50.0, 1),
        ("rain", 2.49, 50.0, 0),
        ("compound", 2.5, 40.0, 0),
        ("compound", 2.49, 40.0, 1),
        ("compound", 2.5, 39.99, 1),
    ],
)
def test_the_thresholds_count_a_value_equal_to_a_threshold_as_meeting_it(event_type, surge, rain, expected):
    """A value at a threshold meets it: a surge event at the rain threshold also meets it, a compound one at both is clean.

    Class: the boundary of each comparison. Killed by: a strict inequality where the legacy cell uses a loose one.
    """
    simulated = pd.DataFrame({"surge_peak_ft": [surge], "precip_depth_mm": [rain]})
    assert len(threshold_problems(event_type, simulated, 2.5, 40.0)) == expected


def test_the_threshold_messages_count_the_events_and_name_the_type():
    """Three surge events at or above the rain threshold give one finding that says three and names the type.

    Class: the message. Killed by: a count of rows rather than of offending rows.
    """
    simulated = pd.DataFrame({"surge_peak_ft": [3.0] * 4, "precip_depth_mm": [10.0, 40.0, 41.0, 90.0]})
    assert threshold_problems("surge", simulated, 2.5, 40.0) == [
        "There are 3 surge that also meet the rain event threshold."
    ]


def _sample(seed: int, centre: float, count: int = 60) -> np.ndarray:
    return np.random.default_rng(seed).normal(centre, 1.0, count)


def test_the_curves_are_the_gaussian_kernel_densities_on_the_grid_the_figure_draws():
    """Each curve is `gaussian_kde` at 200 points from three bandwidths below the sample's minimum to three above its maximum.

    Class: the curve data. Killed by: a grid over the data range only, or a bandwidth that is not Scott's.
    """
    observed = pd.DataFrame({"surge_peak_ft": _sample(1, 3.0)})
    simulated = pd.DataFrame({"surge_peak_ft": _sample(2, 3.5)})
    chart = event_statistics_comparison("surge", observed, simulated, ["surge_peak_ft"], 2.5, 40.0)
    for series, frame in (("Observed", observed), ("Simulated", simulated)):
        values = frame["surge_peak_ft"].to_numpy()
        density = gaussian_kde(values)
        bandwidth = float(np.sqrt(density.covariance.squeeze()))
        curve = chart[(chart["element"] == "kde") & (chart["series"] == series)]
        assert curve["position"].iloc[0] == pytest.approx(values.min() - 3 * bandwidth)
        assert curve["position"].iloc[-1] == pytest.approx(values.max() + 3 * bandwidth)
        assert curve["height"].to_numpy() == pytest.approx(density(curve["position"].to_numpy()))


def test_the_histograms_are_fifteen_density_bins_over_each_samples_own_range():
    """Bars of a series start at its minimum, end at its maximum and are contiguous, whatever the other series' range.

    Class: the bins. Killed by: a shared range for the two series.
    """
    observed = pd.DataFrame({"surge_peak_ft": _sample(3, 3.0)})
    simulated = pd.DataFrame({"surge_peak_ft": _sample(4, 6.0)})
    chart = event_statistics_comparison("surge", observed, simulated, ["surge_peak_ft"], 2.5, 40.0)
    for series, frame in (("Observed", observed), ("Simulated", simulated)):
        values = frame["surge_peak_ft"].to_numpy()
        bars = chart[(chart["element"] == "bar") & (chart["series"] == series)]
        assert len(bars) == 15
        assert bars["position"].iloc[0] == pytest.approx(values.min())
        assert (bars["position"] + bars["width"]).iloc[-1] == pytest.approx(values.max())
        assert (bars["position"] + bars["width"]).iloc[:-1].to_numpy() == pytest.approx(bars["position"].iloc[1:])


def test_an_undefined_observed_value_is_dropped_and_changes_nothing_in_the_comparison():
    """An observed sample with two missing values gives the data of the sample without them, in every row.

    Class: the observed sample. Killed by: a missing value reaching the histogram, the density or the tests.
    """
    clean = _sample(5, 3.0)
    padded = np.insert(clean, [3, 10], np.nan)
    simulated = pd.DataFrame({"surge_peak_ft": _sample(6, 3.2)})
    with_gaps = event_statistics_comparison(
        "surge", pd.DataFrame({"surge_peak_ft": padded}), simulated, ["surge_peak_ft"], 2.5, 40.0
    )
    without = event_statistics_comparison(
        "surge", pd.DataFrame({"surge_peak_ft": clean}), simulated, ["surge_peak_ft"], 2.5, 40.0
    )
    pd.testing.assert_frame_equal(with_gaps, without)


def test_the_test_rows_are_the_batteries_lines_in_the_batteries_order_with_the_alpha_passed():
    """Each test row's position is its p-value and its text the legacy line, with the conclusion read at the alpha given.

    Class: the test rows. Killed by: an alpha that is ignored, or lines in another order.
    """
    observed = pd.DataFrame({"precip_depth_mm": _sample(7, 40.0)})
    simulated = pd.DataFrame({"precip_depth_mm": _sample(8, 40.4)})
    chart = event_statistics_comparison("rain", observed, simulated, ["precip_depth_mm"], 2.5, 40.0, alpha=0.9)
    rows = chart[chart["element"] == "test"]
    battery = two_sample_tests(
        observed["precip_depth_mm"].to_numpy(), simulated["precip_depth_mm"].to_numpy(), alpha=0.9
    )
    assert rows["position"].tolist() == pytest.approx(battery["p-value"].tolist())
    assert rows["text"].tolist() == [
        f"{row['Test']}: {row['p-value']:.2f} ({row['Conclusion']})\n" for _, row in battery.iterrows()
    ]
    assert battery["Conclusion"].eq("reject").any()


def test_a_threshold_row_appears_only_on_the_statistic_it_belongs_to_and_the_panels_follow_the_given_order():
    """Statistics listed as (rain, surge) give their panels in that order, each with its own threshold row only.

    Class: the threshold rows and panel order. Killed by: a threshold on every panel, or panels sorted by name.
    """
    both = pd.DataFrame({"precip_depth_mm": _sample(9, 40.0), "surge_peak_ft": _sample(10, 3.0)})
    chart = event_statistics_comparison("compound", both, both.copy(), ["precip_depth_mm", "surge_peak_ft"], 2.5, 40.0)
    assert chart["statistic"].drop_duplicates().tolist() == ["precip_depth_mm", "surge_peak_ft"]
    thresholds = chart[chart["element"] == "threshold"]
    assert thresholds["statistic"].tolist() == ["precip_depth_mm", "surge_peak_ft"]
    assert thresholds["position"].tolist() == [40.0, 2.5]
    other = event_statistics_comparison("compound", both, both.copy(), ["precip_depth_mm"], 2.5, 40.0)
    assert other[other["element"] == "threshold"]["statistic"].tolist() == ["precip_depth_mm"]


def test_every_name_the_package_lists_is_importable_from_it():
    """The package's public list names only things it has, and the candidate supply's names are on it.

    Class: the public surface. Killed by: a name listed but not imported, or imported but not listed.
    """
    for name in eom.__all__:
        assert hasattr(eom, name), name
    for name in (
        "CandidatePool",
        "CandidateShortfall",
        "assign",
        "candidate_pool",
        "event_statistics_comparison",
        "keep_by_predicate",
        "supply_candidates",
        "threshold_problems",
    ):
        assert name in eom.__all__


def test_the_comparison_chart_passes_the_routes_record_and_test_generator_to_the_battery(monkeypatch):
    """The chart hands the battery the caller's `routes` record and test generator as keyword arguments.

    Killed by: dropping the selected route or test generator on the way to `two_sample_tests`.
    """
    from multidriver_swg.event_occurrence_modelling import candidate_supply as supply
    from multidriver_swg.generator_validation.routes import resolve_routes

    captured = []
    original = supply.two_sample_tests

    def spy(*args, **kwargs):
        captured.append(kwargs)
        return original(*args, **kwargs)

    monkeypatch.setattr(supply, "two_sample_tests", spy)
    routes = resolve_routes({"tau_statistic": "kendall_tau_b"})
    generator = np.random.default_rng(4)
    event_statistics_comparison(
        "surge",
        pd.DataFrame({"surge_peak_ft": _sample(11, 3.0)}),
        pd.DataFrame({"surge_peak_ft": _sample(12, 3.4)}),
        ["surge_peak_ft"],
        2.5,
        40.0,
        routes=routes,
        test_generator=generator,
    )
    assert len(captured) == 1
    assert captured[0]["routes"] is routes and captured[0]["generator"] is generator
    assert captured[0]["alpha"] == 0.05


def test_the_comparison_chart_uses_the_selected_manuscript_six_battery():
    """Under `manuscript_six` the chart holds six test rows without Welch's t; the default holds seven with it.

    Killed by: a chart that ignores the selected battery route and always draws the seven-test default.
    """
    from multidriver_swg.generator_validation.routes import resolve_routes

    observed = pd.DataFrame({"surge_peak_ft": _sample(13, 3.0)})
    simulated = pd.DataFrame({"surge_peak_ft": _sample(14, 3.4)})
    six = event_statistics_comparison(
        "surge",
        observed,
        simulated,
        ["surge_peak_ft"],
        2.5,
        40.0,
        routes=resolve_routes({"tau_statistic": "kendall_tau_b", "two_sample_battery": "manuscript_six"}),
    )
    default = event_statistics_comparison("surge", observed, simulated, ["surge_peak_ft"], 2.5, 40.0)
    six_tests = six[six["element"] == "test"]["text"]
    default_tests = default[default["element"] == "test"]["text"]
    assert len(six_tests) == 6 and not six_tests.str.contains("Welch").any()
    assert len(default_tests) == 7 and default_tests.str.contains("Welch").any()
