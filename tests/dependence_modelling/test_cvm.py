"""Tests of the Cramér-von Mises test and the per-margin screen, on a vine the installed library fitted to the fixture table.

The table is the `rain` class of the fixtures: 12 complete events over three statistics, rank pseudo-observations. Every
test that counts replicates uses a small B so the file runs in seconds; the figures of B the module names are checked as
constants.
"""

from __future__ import annotations

import json
import math
from pathlib import Path

import numpy as np
import pytest
import pyvinecopulib as pv

import multidriver_swg.dependence_modelling as package
from multidriver_swg.dependence_modelling import cvm
from multidriver_swg.dependence_modelling.cvm import (
    CANDIDATE_REPLICATES,
    CDF_POINTS,
    FAILED_CALIBRATION,
    SELECTED_REPLICATES,
    CvmError,
    cvm_statistic,
    cvm_test,
    empirical_joint_cdf,
    margin_screen,
)
from multidriver_swg.dependence_modelling.fit import FitError, refit
from multidriver_swg.generator_validation import shared_tests
from multidriver_swg.run_configuration import FitSetting

FIXTURES = Path(__file__).parent / "fixtures"
SETTING = FitSetting("aic", "mle", "tau", False)
STATISTICS = ("volume", "intensity", "duration")
ALPHA = 0.05


def _table():
    rows = json.loads((FIXTURES / "copula_input.json").read_text(encoding="utf-8"))["classes"]["rain"]["rows"]
    return np.array(rows)


def _artifact(table=None, setting=SETTING):
    return refit("rain", STATISTICS, _table() if table is None else table, setting, np.random.default_rng(0))


def _generator(seed=1):
    return np.random.default_rng(seed)


def test_the_empirical_function_counts_rows_no_larger_in_every_column_over_the_count_plus_one():
    table = np.array([[1.0, 1.0], [2.0, 2.0], [3.0, 1.0]])
    np.testing.assert_allclose(empirical_joint_cdf(table), [1 / 4, 2 / 4, 2 / 4])
    assert empirical_joint_cdf(np.array([[1.0, 1.0], [2.0, 2.0], [3.0, 3.0]])).max() == 3 / 4  # never reaches 1


def test_the_empirical_function_counts_a_tied_row_for_each_row_it_ties_with():
    table = np.array([[1.0, 1.0], [1.0, 1.0]])
    np.testing.assert_allclose(empirical_joint_cdf(table), [2 / 3, 2 / 3])


def test_the_statistic_is_the_sum_of_squared_gaps():
    assert cvm_statistic(np.array([0.5, 0.25]), np.array([0.25, 0.75])) == pytest.approx(0.0625 + 0.25)


def test_the_replicate_counts_are_ninety_nine_for_a_candidate_and_four_ninety_nine_for_a_selected_setting():
    assert (CANDIDATE_REPLICATES, SELECTED_REPLICATES, CDF_POINTS) == (99, 499, 10_000)


def test_a_calibrated_result_publishes_the_p_value_its_standard_error_and_the_verdict():
    result = cvm_test(_artifact(), _table(), "rank", 9, ALPHA, _generator())
    assert result.status == "calibrated" and result.n_failed == 0 and result.first_failure is None
    assert result.replicates == 9
    assert (10 * result.p_value) == pytest.approx(round(10 * result.p_value)) and 0.1 <= result.p_value <= 1.0
    assert result.standard_error == pytest.approx(math.sqrt(result.p_value * (1 - result.p_value) / 9))
    assert result.verdict == ("reject" if result.p_value < ALPHA else "fail to reject")
    assert math.isfinite(result.statistic) and result.statistic >= 0


def test_a_result_repeats_for_one_generator_seed_and_the_observed_statistic_moves_with_the_seed():
    first = cvm_test(_artifact(), _table(), "rank", 9, ALPHA, _generator(4))
    assert first == cvm_test(_artifact(), _table(), "rank", 9, ALPHA, _generator(4))
    assert first.statistic != cvm_test(_artifact(), _table(), "rank", 9, ALPHA, _generator(5)).statistic


def test_a_model_that_does_not_fit_the_table_has_the_larger_statistic():
    table = _table()
    dependent = _artifact(table)
    shuffled = table.copy()
    shuffled[:, 1] = shuffled[::-1, 1]  # same margins, a different dependence
    fitted = cvm_test(dependent, table, "rank", 3, ALPHA, _generator()).statistic
    unfitted = cvm_test(dependent, shuffled, "rank", 3, ALPHA, _generator()).statistic
    assert unfitted > fitted


def test_a_failed_refit_gives_failed_calibration_with_the_count_and_the_first_reason_and_no_p_value(monkeypatch):
    calls = []
    original = cvm.refit

    def sometimes_failing(*args, **kwargs):
        calls.append(1)
        if len(calls) % 2 == 0:
            raise FitError(f"refit {len(calls)} cannot run")
        return original(*args, **kwargs)

    monkeypatch.setattr(cvm, "refit", sometimes_failing)
    result = cvm_test(_artifact(), _table(), "rank", 6, ALPHA, _generator())
    assert result.status == FAILED_CALIBRATION and result.n_failed == 3
    assert result.first_failure == "refit 2 cannot run"
    assert result.p_value is None and result.standard_error is None and result.verdict is None
    assert len(calls) == 6  # every replicate is attempted, so the count is the whole count


def test_a_replicate_whose_statistic_is_not_finite_fails_the_calibration(monkeypatch):
    original = cvm._replicate_statistic
    seen = []

    def sometimes_nan(*args, **kwargs):
        seen.append(1)
        return math.nan if len(seen) == 2 else original(*args, **kwargs)

    monkeypatch.setattr(cvm, "_replicate_statistic", sometimes_nan)
    result = cvm_test(_artifact(), _table(), "rank", 4, ALPHA, _generator())
    assert result.status == FAILED_CALIBRATION and result.n_failed == 1
    assert "nan" in result.first_failure and result.p_value is None and result.verdict is None


def test_a_replicate_of_a_table_built_from_fitted_marginals_is_refused_with_the_missing_function_named(monkeypatch):
    monkeypatch.setattr(cvm, "sample", lambda *a, **k: pytest.fail("a refused replicate draws nothing"))
    result = cvm_test(_artifact(), _table(), "fitted-marginal", 3, ALPHA, _generator())
    assert result.status == FAILED_CALIBRATION and result.n_failed == 3
    assert "single-sample fit function" in result.first_failure and "'fitted-marginal'" in result.first_failure
    assert result.p_value is None and result.verdict is None


def test_every_library_call_that_draws_names_one_thread_and_takes_one_seed_from_the_generator(monkeypatch):
    seen = []
    original = pv.Vinecop.cdf

    def spy(self, u, **kwargs):
        seen.append((kwargs["N"], kwargs["num_threads"], tuple(kwargs["seeds"])))
        return original(self, u, **kwargs)

    monkeypatch.setattr(pv.Vinecop, "cdf", spy)
    cvm_test(_artifact(), _table(), "rank", 5, ALPHA, _generator())
    assert len(seen) == 1 + 5  # the observed statistic and one for each replicate
    for count, threads, seeds in seen:
        assert (count, threads) == (CDF_POINTS, 1) and len(seeds) == 1 and 0 <= seeds[0] < 2**31
    assert len({seeds for _, _, seeds in seen}) == len(seen)  # a seed for each call


def test_a_test_refuses_what_it_cannot_run(monkeypatch):
    artifact, table = _artifact(), _table()
    with pytest.raises(TypeError, match="numpy.random.Generator"):
        cvm_test(artifact, table, "rank", 3, ALPHA, 7)
    with pytest.raises(CvmError, match="route is 'clipped'"):
        cvm_test(artifact, table, "clipped", 3, ALPHA, _generator())
    with pytest.raises(CvmError, match=r"table has shape \(12, 2\)"):
        cvm_test(artifact, table[:, :2], "rank", 3, ALPHA, _generator())
    with pytest.raises(CvmError, match="not a finite number|not a finite"):
        cvm_test(artifact, np.where(np.eye(12, 3) > 0, np.nan, table), "rank", 3, ALPHA, _generator())
    with pytest.raises(CvmError, match="at least 2"):
        cvm_test(artifact, table[:1], "rank", 3, ALPHA, _generator())
    for replicates in (0, -1, 2.5, True):
        with pytest.raises(CvmError, match="number of replicates"):
            cvm_test(artifact, table, "rank", replicates, ALPHA, _generator())
    for alpha in (0.0, 1.0, 1.5):
        with pytest.raises(CvmError, match="alpha"):
            cvm_test(artifact, table, "rank", 3, alpha, _generator())


def test_the_screen_is_not_applicable_under_rank_pseudo_observations_and_says_why(monkeypatch):
    monkeypatch.setattr(cvm, "sample", lambda *a, **k: pytest.fail("a screen that does not apply draws nothing"))
    screen = margin_screen(_artifact(), _table(), "rank", 4, 3, ALPHA, _generator())
    assert screen.status == "not applicable" and screen.results == ()
    assert "uniform by construction" in screen.reason


def test_the_screen_gives_a_rate_and_a_p_value_for_each_statistic_and_test():
    screen = margin_screen(_artifact(), _table(), "fitted-marginal", 4, 3, ALPHA, _generator())
    assert screen.status == "screened" and screen.reason is None
    assert len(screen.results) == 3 * 7
    assert {result.statistic for result in screen.results} == set(STATISTICS)
    assert len({result.test for result in screen.results}) == 7
    for result in screen.results:
        assert result.observed_rejection_rate * 4 == pytest.approx(round(result.observed_rejection_rate * 4))
        assert len(result.null_rejection_rates) == 3 and all(0 <= rate <= 1 for rate in result.null_rejection_rates)
        expected = (1 + sum(rate >= result.observed_rejection_rate for rate in result.null_rejection_rates)) / 4
        assert result.p_value == pytest.approx(expected)


def test_the_screen_repeats_for_one_generator_seed():
    first = margin_screen(_artifact(), _table(), "fitted-marginal", 3, 2, ALPHA, _generator(8))
    assert first == margin_screen(_artifact(), _table(), "fitted-marginal", 3, 2, ALPHA, _generator(8))


def test_a_margin_the_vine_does_not_reproduce_has_the_least_possible_p_value():
    table = _table()
    shifted = table.copy()
    shifted[:, 0] = 0.9 + 0.1 * table[:, 0]  # the first margin sits in the top tenth, where the vine's does not
    screen = margin_screen(_artifact(), shifted, "fitted-marginal", 6, 4, ALPHA, _generator())
    first = [result for result in screen.results if result.statistic == "volume"]
    assert all(result.observed_rejection_rate > 0.5 for result in first)
    assert all(result.p_value == pytest.approx(1 / 5) for result in first)  # no null rate reaches the observed one


def test_the_screen_refuses_counts_and_levels_it_cannot_use():
    for name, kwargs in (("n_samples", {"n_samples": 0, "n_null": 2}), ("n_null", {"n_samples": 2, "n_null": 0})):
        with pytest.raises(CvmError, match=name):
            margin_screen(_artifact(), _table(), "fitted-marginal", alpha=ALPHA, generator=_generator(), **kwargs)
    with pytest.raises(CvmError, match="alpha"):
        margin_screen(_artifact(), _table(), "fitted-marginal", 2, 2, 0.0, _generator())


def test_the_two_sample_battery_is_the_shared_one_and_this_module_defines_no_test_of_its_own():
    assert cvm.two_sample_tests is shared_tests.two_sample_tests


def test_the_module_adds_no_name_to_the_packages_public_surface():
    assert not {"cvm_test", "margin_screen", "CvmResult", "empirical_joint_cdf"} & set(package.__all__)
