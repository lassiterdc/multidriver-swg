"""Tests of the joint-exceedance query: counts on one shared sample per replicate, ordering of the events, the
unresolved-precision status, and one seed per replicate from the caller's generator."""

from __future__ import annotations

import json

import numpy as np
import pytest
import pyvinecopulib as pv
from scipy.stats import expon, rankdata

import multidriver_swg.dependence_modelling as package
from multidriver_swg.dependence_modelling import JointModelArtifact
from multidriver_swg.dependence_modelling.adapter import MarginalMap
from multidriver_swg.dependence_modelling.query import (
    DRAW_THREADS,
    MIN_REPLICATES,
    RESOLVED,
    UNRESOLVED_PRECISION,
    QueryError,
    exceedance,
)
from multidriver_swg.dependence_modelling.seed import vine_seeds

STATISTICS = ("peak", "volume", "duration")


def _artifact(vine: pv.Vinecop) -> JointModelArtifact:
    return JointModelArtifact(
        event_class="wet",
        statistics=STATISTICS,
        fit_setting={},
        fit_controls={},
        fit_threads=1,
        model=json.loads(vine.to_json()),
    )


@pytest.fixture(scope="module")
def independent() -> JointModelArtifact:
    """The 3-dimensional independence fixture: every pair copula is the independence copula."""
    return _artifact(pv.Vinecop.from_dimension(3))


@pytest.fixture(scope="module")
def dependent() -> JointModelArtifact:
    raw = np.random.default_rng(0).uniform(size=(150, 3))
    for column in (1, 2):
        raw[:, column] = (raw[:, column] + raw[:, column - 1]) / 2
    table = np.column_stack([rankdata(column) / (len(column) + 1) for column in raw.T])
    return _artifact(pv.Vinecop.from_data(table, controls=pv.FitControlsVinecop(num_threads=1)))


ALL_HIGH = dict.fromkeys(STATISTICS, 0.999)


def test_at_threshold_0_999_on_the_independence_fixture_every_replicate_estimate_is_zero_and_the_status_is_unresolved(
    independent,
):
    result = exceedance(independent, ALL_HIGH, 10_000, 8, np.random.default_rng(11))
    assert result.joint_and.counts == (0,) * 8
    assert np.array_equal(result.joint_and.estimates, np.zeros(8))
    assert result.joint_and.status == UNRESOLVED_PRECISION
    assert result.joint_and.interval is None and result.joint_and.relative_standard_error is None
    assert result.joint_and.standard_error == 0.0


def test_the_ordering_and_at_most_each_single_at_most_or_holds_in_every_replicate_and_in_the_means(dependent):
    thresholds = {"peak": 0.6, "volume": 0.7, "duration": 0.5}
    result = exceedance(dependent, thresholds, 2000, 10, np.random.default_rng(3))
    singles = np.array([result.single[name].estimates for name in STATISTICS])
    assert np.all(result.joint_and.estimates <= singles.min(axis=0))
    assert np.all(singles.max(axis=0) <= result.joint_or.estimates)
    assert result.joint_and.mean <= min(event.mean for event in result.single.values())
    assert max(event.mean for event in result.single.values()) <= result.joint_or.mean
    assert result.joint_and.mean > 0 and result.joint_or.mean < 1


def test_the_estimates_are_the_integer_counts_over_n_and_the_mean_standard_error_and_t_interval_follow(independent):
    result = exceedance(independent, {"peak": 0.5, "volume": 0.5}, 4000, 12, np.random.default_rng(5))
    event = result.joint_and
    assert np.array_equal(event.estimates, np.array(event.counts) / 4000)
    assert event.mean == event.estimates.mean()
    assert event.standard_error == pytest.approx(event.estimates.std(ddof=1) / np.sqrt(12))
    low, high = event.interval
    assert low < event.mean < high
    assert event.relative_standard_error == pytest.approx(event.standard_error / event.mean)
    assert event.status == RESOLVED


def test_on_independence_the_probabilities_are_the_product_and_the_inclusion_exclusion_values(independent):
    result = exceedance(independent, {"peak": 0.5, "volume": 0.5}, 20_000, 8, np.random.default_rng(1))
    assert result.joint_and.mean == pytest.approx(0.25, abs=0.01)
    assert result.joint_or.mean == pytest.approx(0.75, abs=0.01)
    assert result.single["peak"].mean == pytest.approx(0.5, abs=0.01)
    assert result.statistics == ("peak", "volume") and result.n == 20_000 and result.replicates == 8


def test_a_replicate_takes_one_seeded_quasi_random_library_call_on_one_thread_and_one_integer_from_the_generator(
    independent, monkeypatch
):
    calls = []
    vine = independent.vinecop()

    class Recorder:
        def sample(self, n, **kwargs):
            calls.append((n, kwargs))
            return vine.sample(n, **kwargs)

    monkeypatch.setattr(JointModelArtifact, "vinecop", lambda self: Recorder())
    used, twin = np.random.default_rng(21), np.random.default_rng(21)
    exceedance(independent, {"peak": 0.5, "volume": 0.4}, 300, 9, used)
    assert len(calls) == 9
    assert [call[1]["seeds"] for call in calls] == [vine_seeds(twin) for _ in range(9)]
    assert all(n == 300 and kwargs["qrng"] is True and kwargs["num_threads"] == DRAW_THREADS for n, kwargs in calls)
    assert vine_seeds(used) == vine_seeds(twin)


def test_the_replicates_are_independently_seeded_so_they_differ(dependent):
    """The first margin of a scrambled quasi-random sample is stratified, so the joint event is the one that varies."""
    result = exceedance(dependent, {"peak": 0.5, "volume": 0.5}, 1000, 8, np.random.default_rng(2))
    assert len(set(result.joint_and.counts)) > 1


def test_a_query_repeats_under_one_generator_state(dependent):
    first = exceedance(dependent, {"peak": 0.7, "volume": 0.7}, 500, 8, np.random.default_rng(9))
    again = exceedance(dependent, {"peak": 0.7, "volume": 0.7}, 500, 8, np.random.default_rng(9))
    assert first.joint_and.counts == again.joint_and.counts and first.joint_or.counts == again.joint_or.counts


@pytest.mark.parametrize("replicates", [0, 7, -1, True, 8.0, "8", None])
def test_fewer_than_eight_replicates_or_a_replicate_count_that_is_not_a_whole_number_is_refused(
    independent, replicates
):
    assert MIN_REPLICATES == 8
    with pytest.raises(QueryError, match="replicates"):
        exceedance(independent, {"peak": 0.5}, 100, replicates, np.random.default_rng(1))


@pytest.mark.parametrize("size", [0, -5, True, 2.5, None])
def test_a_size_that_is_not_a_positive_whole_number_is_refused(independent, size):
    with pytest.raises(QueryError, match="number of vectors"):
        exceedance(independent, {"peak": 0.5}, size, 8, np.random.default_rng(1))


@pytest.mark.parametrize(
    ("thresholds", "match"),
    [
        ({}, "at least one statistic"),
        ({"depth": 0.5}, "not statistics of this model"),
        ({"peak": 1.5}, "closed unit interval"),
        ({"peak": float("nan")}, "closed unit interval"),
        ({"peak": "high"}, "a number"),
    ],
)
def test_a_malformed_threshold_set_is_refused_and_the_generator_is_untouched(independent, thresholds, match):
    used = np.random.default_rng(4)
    with pytest.raises(QueryError, match=match):
        exceedance(independent, thresholds, 100, 8, used)
    assert vine_seeds(used) == vine_seeds(np.random.default_rng(4))


@pytest.mark.parametrize("generator", [7, None, [1], np.random.RandomState(1)])
def test_a_seed_source_that_is_not_a_generator_is_refused(independent, generator):
    with pytest.raises(TypeError, match="Generator"):
        exceedance(independent, {"peak": 0.5}, 100, 8, generator)


@pytest.mark.parametrize("confidence", [0.0, 1.0, 1.5, True, None])
def test_a_confidence_level_outside_the_open_unit_interval_is_refused(independent, confidence):
    with pytest.raises(QueryError, match="confidence"):
        exceedance(independent, {"peak": 0.5}, 100, 8, np.random.default_rng(1), confidence=confidence)


def test_a_wider_confidence_level_gives_a_wider_interval(dependent):
    thresholds = {"peak": 0.5, "volume": 0.5}
    narrow = exceedance(dependent, thresholds, 500, 8, np.random.default_rng(6), confidence=0.8).joint_and
    wide = exceedance(dependent, thresholds, 500, 8, np.random.default_rng(6), confidence=0.99).joint_and
    assert wide.interval[1] - wide.interval[0] > narrow.interval[1] - narrow.interval[0] > 0


def test_an_event_the_support_makes_certain_is_resolved_and_one_it_does_not_is_unresolved(independent):
    impossible = exceedance(independent, {"peak": 1.0, "volume": 0.5}, 200, 8, np.random.default_rng(1))
    assert impossible.joint_and.status == RESOLVED and impossible.joint_and.mean == 0.0
    assert impossible.joint_and.interval == (0.0, 0.0)
    assert impossible.single["peak"].status == RESOLVED
    assert impossible.joint_or.status == RESOLVED and impossible.joint_or.mean > 0

    sure = exceedance(independent, {"peak": 0.0, "volume": 0.5}, 200, 8, np.random.default_rng(1))
    assert sure.joint_or.status == RESOLVED and sure.joint_or.mean == 1.0
    assert sure.single["peak"].status == RESOLVED and sure.single["peak"].mean == 1.0

    nearly_sure = exceedance(independent, {"peak": 1e-12}, 200, 8, np.random.default_rng(1))
    assert nearly_sure.single["peak"].counts == (200,) * 8
    assert nearly_sure.single["peak"].status == UNRESOLVED_PRECISION
    assert nearly_sure.single["peak"].interval is None


def test_an_all_zero_joint_event_still_reports_its_resolvable_single_events(independent):
    """The joint event of three 0.999 exceedances is unresolved at N 1000, while the singles, which count, are not."""
    result = exceedance(independent, ALL_HIGH, 1000, 8, np.random.default_rng(11))
    assert result.joint_and.status == UNRESOLVED_PRECISION
    assert any(event.mean > 0 for event in result.single.values())
    assert all(event.status == RESOLVED for event in result.single.values() if event.mean > 0)


def _real_space_maps():
    upper = 10.0
    return {
        "peak": MarginalMap("peak", expon.ppf, expon.cdf, (0.0, np.inf), "increasing"),
        "volume": MarginalMap(
            "volume", lambda u: upper - expon.ppf(u), lambda x: expon.cdf(upper - x), (-np.inf, upper), "decreasing"
        ),
    }


def test_a_real_space_query_uses_the_adapters_inequality_direction_and_returns_m_out_beside_the_probabilities(
    independent,
):
    thresholds = {"peak": 1.2, "volume": 8.5}
    result = exceedance(
        independent,
        thresholds,
        20_000,
        8,
        np.random.default_rng(1),
        maps=_real_space_maps(),
        m_out={"peak": 0.0, "volume": 0.01},
    )
    assert result.m_out == {"peak": 0.0, "volume": 0.01}
    assert result.single["peak"].mean == pytest.approx(1 - expon.cdf(1.2), abs=0.01)
    # the reflected statistic exceeds 8.5 when its copula coordinate lies BELOW the forward value, not above it
    assert result.single["volume"].mean == pytest.approx(expon.cdf(10.0 - 8.5), abs=0.01)
    assert result.joint_and.mean == pytest.approx((1 - expon.cdf(1.2)) * expon.cdf(1.5), abs=0.01)


def test_a_real_space_query_without_the_m_out_of_a_statistic_it_involves_is_refused(independent):
    used = np.random.default_rng(4)
    with pytest.raises(QueryError, match="m_out"):
        exceedance(
            independent, {"peak": 1.0, "volume": 8.0}, 100, 8, used, maps=_real_space_maps(), m_out={"peak": 0.0}
        )
    with pytest.raises(QueryError, match="m_out"):
        exceedance(independent, {"peak": 1.0}, 100, 8, used, maps=_real_space_maps())
    assert vine_seeds(used) == vine_seeds(np.random.default_rng(4))


def test_m_out_with_a_copula_space_query_and_a_statistic_with_no_map_are_refused(independent):
    with pytest.raises(QueryError, match="real-space query"):
        exceedance(independent, {"peak": 0.5}, 100, 8, np.random.default_rng(1), m_out={"peak": 0.0})
    with pytest.raises(QueryError, match="no map"):
        exceedance(
            independent,
            {"duration": 1.0},
            100,
            8,
            np.random.default_rng(1),
            maps=_real_space_maps(),
            m_out={"duration": 0.0},
        )


@pytest.mark.parametrize("m_out", [-0.1, 1.5, float("nan")])
def test_an_m_out_that_is_not_a_probability_is_refused(independent, m_out):
    with pytest.raises(QueryError, match="m_out"):
        exceedance(
            independent, {"peak": 1.0}, 100, 8, np.random.default_rng(1), maps=_real_space_maps(), m_out={"peak": m_out}
        )


def test_the_package_publishes_the_query():
    assert package.exceedance is exceedance
    assert "exceedance" in package.__all__
