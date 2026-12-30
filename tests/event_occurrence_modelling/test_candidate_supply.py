"""Tests of the candidate supply: the pool of kept vectors, its refusals, the assignment to slots and the comparison data.

Every model, map, predicate and table below is invented. Each expectation is stated from the definition: a pool holds
`ceil(slots * (1 + reserve))` vectors that are valid and that the predicate gives the type, in draw order; a supply that
cannot reach that size within the draw limit is refused with its figures; the k-th slot of a type, by year and then
number, takes the k-th accepted candidate; and the legacy keep admits rows of other types by operator precedence where
the current keep does not.
"""

from __future__ import annotations

import json

import numpy as np
import pandas as pd
import pytest
import pyvinecopulib as pv
from scipy.special import ndtri
from scipy.stats import expon, rankdata

from multidriver_swg.dependence_modelling import JointModelArtifact
from multidriver_swg.dependence_modelling.adapter import MarginalMap
from multidriver_swg.dispatch import SideSelection, function_for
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
from multidriver_swg.run_configuration import seed_keyring

KEEP_PAIR = "event-occurrence-modelling.candidate-keep"
STATISTICS = ("peak", "lag")


def _artifact() -> JointModelArtifact:
    """A fitted vine on two positively dependent statistics, saved in the form a consumer reads."""
    raw = np.random.default_rng(0).uniform(size=(150, 2))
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
    """`peak` is exponential on 0 to 2, so its upper draws fall outside its interval; `lag` is the identity on the unit interval."""
    return {
        "peak": MarginalMap("peak", expon.ppf, expon.cdf, (0.0, 2.0), "increasing"),
        "lag": MarginalMap("lag", lambda u: u, lambda x: x, (0.0, 1.0), "increasing"),
    }


def _predicate(frame: pd.DataFrame) -> np.ndarray:
    """One label per row: `big` for a peak above 0.7 and `small` for the rest."""
    return np.where(frame["peak"] > 0.7, "big", "small")


@pytest.fixture(scope="module")
def artifact() -> JointModelArtifact:
    return _artifact()


def _pool(artifact, event_type="big", slots=20, reserve=0.5, draw_limit=100_000, seed=1) -> CandidatePool:
    return candidate_pool(
        artifact, _maps(), _predicate, event_type, slots, reserve, draw_limit, np.random.default_rng(seed)
    )


def test_a_pool_holds_the_slots_times_one_plus_the_reserve_of_valid_vectors_the_predicate_gives_the_type(artifact):
    """Every kept vector is defined and labelled with the pool's type, in the number the target states, and the counts add up.

    Class: pool contents and size. Killed by: keeping an invalid vector, keeping another type's vector, or stopping short.
    """
    pool = _pool(artifact, "big", slots=20, reserve=0.5)
    assert len(pool.vectors) == 30
    assert pool.vectors.columns.tolist() == list(STATISTICS)
    assert not pool.vectors.isna().any().any()
    assert (_predicate(pool.vectors) == "big").all()
    assert pool.drawn == len(pool.vectors) + pool.invalid + pool.other_type
    assert pool.invalid > 0
    assert pool.other_type > 0
    assert list(pool.rejected_vectors.columns) == list(STATISTICS)
    assert len(pool.rejected_vectors) == pool.invalid + pool.other_type
    invalid_rows = pool.rejected_vectors.isna().any(axis=1)
    assert int(invalid_rows.sum()) == pool.invalid
    assert int((~invalid_rows).sum()) == pool.other_type


def test_the_target_rounds_up_and_a_float_sum_just_over_a_whole_number_does_not_add_one(artifact):
    """7 slots with a reserve of 0.5 need 11 (10.5 rounds up); 10 slots with 0.1 need 11, though 10 * 1.1 is 11.000000000000002.

    Class: the rounding of the target. Killed by: truncating, or taking the ceiling of the unrounded float.
    """
    assert len(_pool(artifact, "small", slots=7, reserve=0.5).vectors) == 11
    assert len(_pool(artifact, "small", slots=10, reserve=0.1).vectors) == 11


def test_a_type_with_no_slot_holds_an_empty_pool_and_draws_nothing(artifact):
    """Zero slots need zero candidates, whatever the reserve: nothing is drawn.

    Class: the empty supply. Killed by: drawing one vector for a type that has no slot.
    """
    pool = _pool(artifact, "big", slots=0, reserve=0.5)
    assert len(pool.vectors) == 0
    assert pool.drawn == 0
    assert pool.vectors.columns.tolist() == list(STATISTICS)


def test_two_pools_from_one_seed_are_equal_and_a_pool_from_another_seed_is_not(artifact):
    """The pool is a function of the model, the sizes and the generator's seed.

    Class: reproducibility. Killed by: a draw from a source other than the generator.
    """
    first = _pool(artifact, seed=5)
    assert first.vectors.equals(_pool(artifact, seed=5).vectors)
    assert not first.vectors.equals(_pool(artifact, seed=6).vectors)


def test_a_supply_that_cannot_reach_its_target_within_the_draw_limit_is_refused_with_its_figures(artifact):
    """A predicate that never gives the type, and a limit of 50, draw exactly 50 vectors and keep none; the refusal names all four.

    Class: the draw limit. Killed by: drawing past the limit, or a refusal that omits a figure.
    """

    def never(frame):
        return np.full(len(frame), "small")

    with pytest.raises(CandidateShortfall) as error:
        candidate_pool(artifact, _maps(), never, "big", 4, 0.5, 50, np.random.default_rng(1))
    assert (error.value.event_type, error.value.slots, error.value.kept, error.value.drawn) == ("big", 4, 0, 50)
    for figure in ("big", "4", "0", "50"):
        assert figure in str(error.value)


def test_a_limit_reached_by_the_batch_that_completes_the_pool_is_not_a_refusal(artifact):
    """With a limit equal to the first batch, a model whose every vector is kept completes the pool in that batch.

    Class: the boundary of the limit. Killed by: refusing when the drawn count equals the limit.
    """

    def always(frame):
        return np.full(len(frame), "big")

    maps = {
        "peak": MarginalMap("peak", lambda u: u, lambda x: x, (0.0, 1.0), "increasing"),
        "lag": MarginalMap("lag", lambda u: u, lambda x: x, (0.0, 1.0), "increasing"),
    }
    pool = candidate_pool(artifact, maps, always, "big", 10, 0.0, 10, np.random.default_rng(1))
    assert len(pool.vectors) == 10
    assert pool.drawn == 10


@pytest.mark.parametrize("reserve", [-0.1, float("nan"), float("inf")])
def test_a_reserve_that_is_not_a_finite_number_of_at_least_zero_is_refused(artifact, reserve):
    with pytest.raises(ValueError, match="reserve"):
        _pool(artifact, reserve=reserve)


def test_the_pool_is_assigned_to_the_slots_in_order_by_year_then_number_by_position_in_the_sequence():
    """Two one-slot years take `A` then `B`; with `B` rejected the assignment is refused, naming the shortfall of one.

    Class: the order of assignment and the shortfall. Killed by: assigning by event number (both slots are number 1).
    """
    pool = CandidatePool("rain", pd.DataFrame({"x": ["A", "B"]}), 2, 0, 0)
    slots = pd.DataFrame({"event_type": ["rain", "rain"], "year": [1, 0], "event_number": [1, 1]})
    result = assign(pool, slots, [True, True])
    assert result["year"].tolist() == [0, 1]
    assert result["x"].tolist() == ["A", "B"]
    with pytest.raises(CandidateShortfall, match="shortfall of 1") as error:
        assign(pool, slots, [True, False])
    assert error.value.event_type == "rain"


def test_a_rejected_candidate_is_skipped_and_each_accepted_one_fills_one_slot_whatever_the_event_number():
    """Slots (year 0 numbers 1 and 2; year 1 number 1) take the accepted candidates A, C, D when B is rejected; other types' slots are ignored.

    Class: `k` is a position in the type's whole slot sequence. Killed by: restarting `k` each year, reusing a candidate.
    """
    pool = CandidatePool("rain", pd.DataFrame({"x": list("ABCD")}), 4, 0, 0)
    slots = pd.DataFrame(
        {
            "event_type": ["rain", "surge", "rain", "rain"],
            "year": [1, 0, 0, 0],
            "event_number": [1, 1, 2, 1],
        }
    )
    result = assign(pool, slots, [True, False, True, True])
    assert [tuple(row) for row in result[["year", "event_number"]].itertuples(index=False)] == [(0, 1), (0, 2), (1, 1)]
    assert result["x"].tolist() == ["A", "C", "D"]
    assert result["candidate"].tolist() == [0, 2, 3]
    assert result["event_type"].unique().tolist() == ["rain"]


def test_a_mask_that_does_not_match_the_pool_is_refused():
    pool = CandidatePool("rain", pd.DataFrame({"x": ["A", "B"]}), 2, 0, 0)
    slots = pd.DataFrame({"event_type": ["rain"], "year": [0], "event_number": [1]})
    with pytest.raises(ValueError, match="flags"):
        assign(pool, slots, [True])


def test_changing_one_types_reserve_leaves_the_other_types_pool_byte_identical(artifact):
    """Each type draws from its own named stream of the keyring, so `small`'s pool does not move when `big`'s reserve does.

    Class: stream independence. Killed by: one stream shared by the types.
    """
    models = {"big": artifact, "small": artifact}
    slots = pd.DataFrame(
        {
            "event_type": ["big"] * 6 + ["small"] * 6,
            "year": list(range(6)) * 2,
            "event_number": [1] * 12,
        }
    )

    def supply(reserves):
        keyring = seed_keyring(7, "event_occurrence_candidates", {})
        return supply_candidates(models, _maps(), _predicate, slots, reserves, 100_000, keyring)

    first = supply({"big": 0.5, "small": 0.5})
    second = supply({"big": 3.0, "small": 0.5})
    assert len(first["big"].vectors) != len(second["big"].vectors)
    assert first["small"].vectors.equals(second["small"].vectors)
    assert first["small"].drawn == second["small"].drawn
    assert len(first["small"].vectors) == 9


def test_the_current_keep_labels_by_the_predicate_and_never_shows_it_an_undefined_statistic():
    """A row with an undefined statistic is dropped before the predicate runs; the others are kept when labelled with the type.

    Class: validity before the label. Killed by: passing a NaN row to the predicate, or keeping on anything but the label.
    """
    seen = []

    def predicate(frame):
        seen.append(frame.copy())
        return np.where(frame["peak"] > 1, "big", "small")

    draws = pd.DataFrame({"peak": [0.5, np.nan, 2.0, 3.0], "lag": [0.1, 0.2, 0.3, np.nan]})
    kept = keep_by_predicate(draws, "big", predicate)
    assert kept.index.tolist() == [2]
    assert not seen[0].isna().any().any()
    assert len(seen[0]) == 2


def test_a_predicate_that_returns_the_wrong_number_of_labels_is_refused():
    draws = pd.DataFrame({"peak": [0.5, 2.0], "lag": [0.1, 0.2]})
    with pytest.raises(ValueError, match="one label per row"):
        keep_by_predicate(draws, "big", lambda frame: ["big"])


def _labelled() -> pd.DataFrame:
    """Four valid draws (a surge-only, a rain-only, a combined and one of no type) and one with an undefined depth."""
    return pd.DataFrame(
        {
            "precip_depth_mm": [10.0, 50.0, 60.0, 5.0, np.nan],
            "surge_event": [True, False, True, False, True],
            "rain_event": [False, True, True, False, False],
            "compound_event": [False, False, True, False, False],
        }
    )


def test_the_legacy_keep_admits_other_types_by_operator_precedence_where_the_current_keep_does_not():
    """The legacy surge filter reads `((surge == True) & combined) == False`, so it keeps every valid row that is not combined, the rain-only and typeless rows included.

    Class: the licensed correction of the keep. Killed by: implementing the legacy filter as its author meant it.
    """
    draws = _labelled()
    assert legacy_keep(draws, "surge").index.tolist() == [0, 1, 3]
    assert legacy_keep(draws, "rain").index.tolist() == [0, 1, 3]
    assert legacy_keep(draws, "combined").index.tolist() == [2]

    def label(frame):
        return np.select(
            [frame["compound_event"], frame["surge_event"], frame["rain_event"]], ["combined", "surge", "rain"], "none"
        )

    assert keep_by_predicate(draws, "surge", label).index.tolist() == [0]
    assert keep_by_predicate(draws, "rain", label).index.tolist() == [1]


def test_the_legacy_keep_is_the_pre_refactor_side_of_its_pair_and_refuses_an_unknown_type():
    assert function_for(KEEP_PAIR, SideSelection(default_side="pre_refactor")) is legacy_keep
    assert function_for(KEEP_PAIR, SideSelection(default_side="current")) is keep_by_predicate
    with pytest.raises(ValueError, match="event type"):
        legacy_keep(_labelled(), "hail")


def _events(kind: str) -> pd.DataFrame:
    """Twelve events with the surge peak and rain depth the thresholds 2.5 ft and 40 mm separate by type."""
    steps = ndtri(np.linspace(0.05, 0.95, 12))
    surge = 3.5 + 0.3 * steps if kind != "rain" else 1.5 + 0.4 * steps
    rain = 50.0 + 5.0 * steps if kind != "surge" else 20.0 + 5.0 * steps
    return pd.DataFrame({"surge_peak_ft": surge, "precip_depth_mm": rain})


def test_the_thresholds_check_names_each_type_that_misses_its_own_or_meets_another_types():
    """A combined event must reach both thresholds; a surge event must miss the rain threshold; a rain event must miss the surge one.

    Class: the cell's four threshold findings. Killed by: swapping the two columns or the two comparisons.
    """
    for kind in ("surge", "rain", "combined"):
        assert threshold_problems(kind, _events(kind), 2.5, 40.0) == []
    surge = _events("surge")
    surge.loc[0, "precip_depth_mm"] = 41.0
    assert threshold_problems("surge", surge, 2.5, 40.0) == [
        "There are 1 surge that also meet the rain event threshold."
    ]
    rain = _events("rain")
    rain.loc[0, "surge_peak_ft"] = 2.5
    assert threshold_problems("rain", rain, 2.5, 40.0) == ["There are 1 rain that also meet the surge event threshold."]
    combined = _events("combined")
    combined.loc[0, "surge_peak_ft"] = 2.0
    combined.loc[1, "precip_depth_mm"] = 39.0
    assert threshold_problems("combined", combined, 2.5, 40.0) == [
        "There are 1 combined that do not meet the rain event threshold.",
        "There are 1 combined that do not meet the surge event threshold.",
    ]


def test_the_comparison_data_hold_each_statistics_histograms_curves_threshold_and_tests():
    """For the two statistics of a combined type: 15 bars of each series that integrate to one, 200 curve points of each, one threshold and seven test lines.

    Class: the data the figure draws. Killed by: a histogram that is not a density, a missing series, or a threshold on the wrong statistic.
    """
    chart = event_statistics_comparison(
        "combined", _events("combined"), _events("combined").iloc[::-1], ["surge_peak_ft", "precip_depth_mm"], 2.5, 40.0
    )
    assert chart.columns.tolist() == [
        "event_type",
        "statistic",
        "series",
        "element",
        "position",
        "width",
        "height",
        "text",
    ]
    labels = {
        "surge_peak_ft": "Surge\nevent\nthreshold (ft) = 2.50",
        "precip_depth_mm": "Rain\nevent\nthreshold (mm) = 40.00",
    }
    for statistic, label in labels.items():
        panel = chart[chart["statistic"] == statistic]
        for series in ("Observed", "Simulated"):
            bars = panel[(panel["element"] == "bar") & (panel["series"] == series)]
            assert len(bars) == 15
            assert (bars["width"] * bars["height"]).sum() == pytest.approx(1.0)
            assert len(panel[(panel["element"] == "kde") & (panel["series"] == series)]) == 200
        assert panel[panel["element"] == "threshold"]["text"].tolist() == [label]
        tests = panel[panel["element"] == "test"]
        assert len(tests) == 7
        assert tests["text"].str.endswith(")\n").all()
