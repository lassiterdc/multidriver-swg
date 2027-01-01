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
    fitted_marginals,
    margin_screen,
)
from multidriver_swg.dependence_modelling.fit import FitError, refit
from multidriver_swg.generator_validation import shared_tests
from multidriver_swg.run_configuration import FitSetting
from multidriver_swg.workers import map_units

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
        assert (result.attempted, result.tested, result.reason) == (4, 4, None)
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


def _scripted_margin_battery(monkeypatch, outcomes):
    """Replace the battery and the sampler with a scripted sequence; an outcome is `tested` or `not_tested`."""
    import pandas as pd

    counter = [0]
    monkeypatch.setattr(cvm, "sample", lambda artifact, rows, generator: np.zeros((rows, len(artifact.statistics))))

    def fake_two_sample_tests(*args, **kwargs):
        outcome = outcomes[0] if len(outcomes) == 1 else outcomes[counter[0] % 2]
        counter[0] += 1
        if outcome == "tested":
            row = {
                "Test": "Cramer-von Mises",
                "p-value": 0.01,
                "Conclusion": "reject",
                "status": "tested",
                "reason": None,
            }
        else:
            row = {
                "Test": "Cramer-von Mises",
                "p-value": math.nan,
                "Conclusion": "not_tested",
                "status": "not tested",
                "reason": "undefined statistic",
            }
        return pd.DataFrame([row])

    monkeypatch.setattr(cvm, "two_sample_tests", fake_two_sample_tests)
    return fake_two_sample_tests


def test_the_screen_counts_a_rejection_over_tested_draws_only(monkeypatch):
    """One reject and one not-tested draw give the rate 1/1, with two attempted and one tested.

    Killed by: dividing by every attempted draw, which gives 1/2, or counting a not-tested row as tested.
    """
    _scripted_margin_battery(monkeypatch, ["tested", "not_tested"])
    screen = margin_screen(_artifact(), _table(), "fitted-marginal", 2, 1, ALPHA, _generator())
    assert screen.status == "screened"
    assert all(
        (result.attempted, result.tested, result.reason) == (2, 1, None)
        and result.observed_rejection_rate == pytest.approx(1.0)
        for result in screen.results
    )


def test_the_screen_at_zero_tested_publishes_the_attempted_count_and_reason_with_no_rate(monkeypatch):
    """Two not-tested draws give no observed rate and no p-value, and name the reason beside the attempted count.

    Killed by: publishing a 0.0 rate at zero tested, or dropping the reason.
    """
    _scripted_margin_battery(monkeypatch, ["not_tested"])
    screen = margin_screen(_artifact(), _table(), "fitted-marginal", 2, 1, ALPHA, _generator())
    assert screen.status == "screened"
    for result in screen.results:
        assert (result.attempted, result.tested) == (2, 0)
        assert result.observed_rejection_rate is None and result.p_value is None
        assert result.null_rejection_rates == (None,)
        assert result.reason == "undefined statistic"


def test_the_screen_passes_the_routes_and_test_generator_to_every_battery_call(monkeypatch):
    """Every battery call receives the caller's `routes` record and test generator as keyword arguments.

    Killed by: dropping the record or generator on the way to `two_sample_tests`.
    """
    from multidriver_swg.generator_validation.routes import resolve_routes

    captured = []
    original = cvm.two_sample_tests

    def spy(first, second, alpha, **kwargs):
        captured.append(kwargs)
        return original(first, second, alpha, **kwargs)

    monkeypatch.setattr(cvm, "two_sample_tests", spy)
    routes = resolve_routes({"tau_statistic": "kendall_tau_b"})
    test_generator = _generator(99)
    margin_screen(
        _artifact(),
        _table(),
        "fitted-marginal",
        1,
        1,
        ALPHA,
        _generator(),
        routes=routes,
        test_generator=test_generator,
    )
    assert captured and all(kwargs == {"routes": routes, "generator": test_generator} for kwargs in captured)


def test_the_screen_refuses_the_input_generator_passed_as_the_test_generator():
    """A `test_generator` that is the input `generator` is refused by the screen's own check.

    Killed by: letting one generator serve both the input draws and the test draws.
    """
    generator = _generator()
    with pytest.raises(CvmError, match="test generator"):
        margin_screen(_artifact(), _table(), "fitted-marginal", 1, 1, ALPHA, generator, test_generator=generator)


def test_the_screen_refuses_counts_and_levels_it_cannot_use():
    for name, kwargs in (("n_samples", {"n_samples": 0, "n_null": 2}), ("n_null", {"n_samples": 2, "n_null": 0})):
        with pytest.raises(CvmError, match=name):
            margin_screen(_artifact(), _table(), "fitted-marginal", alpha=ALPHA, generator=_generator(), **kwargs)
    with pytest.raises(CvmError, match="alpha"):
        margin_screen(_artifact(), _table(), "fitted-marginal", 2, 2, 0.0, _generator())


def test_the_two_sample_battery_is_the_shared_one_and_this_module_defines_no_test_of_its_own():
    assert cvm.two_sample_tests is shared_tests.two_sample_tests


def test_the_screen_runs_the_selected_manuscript_six_battery():
    """Under `manuscript_six` the screen counts six tests and no Welch's t; the default counts seven and includes it.

    Killed by: a screen that ignores the caller's battery route record.
    """
    from multidriver_swg.generator_validation.routes import resolve_routes

    six_routes = resolve_routes({"tau_statistic": "kendall_tau_b", "two_sample_battery": "manuscript_six"})
    six = margin_screen(_artifact(), _table(), "fitted-marginal", 1, 1, ALPHA, _generator(), routes=six_routes)
    names_six = {result.test for result in six.results}
    assert len(names_six) == 6 and not any("Welch" in name for name in names_six)
    default = margin_screen(_artifact(), _table(), "fitted-marginal", 1, 1, ALPHA, _generator())
    names_default = {result.test for result in default.results}
    assert len(names_default) == 7 and any("Welch" in name for name in names_default)


def test_the_screen_refuses_a_randomized_battery_route_without_a_test_generator_and_repeats_with_one(monkeypatch):
    """A randomized route needs the screen's test generator; two seeded runs give equal results and draw nothing global.

    Killed by: dropping the test generator, or drawing randomized battery draws from numpy's global state.
    """
    from multidriver_swg.generator_validation import routes as routes_module
    from multidriver_swg.generator_validation.routes import (
        TWO_SAMPLE_BATTERY_DECISION,
        Route,
        resolve_routes,
    )
    from multidriver_swg.run_configuration.routes import RouteEntry

    def randomized_test(a, b, generator, settings):
        draws = generator.random(3)
        return float(np.mean(a) - np.mean(b)), float(np.mean(draws)), None

    specs = (("Randomized mean", True, randomized_test),)
    route = Route(
        RouteEntry(TWO_SAMPLE_BATTERY_DECISION, "randomized_one", lambda: specs, known_issues=()),
        interface=specs,
        randomized=True,
    )
    monkeypatch.setattr(
        routes_module,
        "REGISTRIES",
        {
            **routes_module.REGISTRIES,
            TWO_SAMPLE_BATTERY_DECISION: {**routes_module.TWO_SAMPLE_BATTERY_ROUTES, "randomized_one": route},
        },
    )
    routes = resolve_routes({"tau_statistic": "kendall_tau_b", "two_sample_battery": "randomized_one"})
    with pytest.raises(ValueError, match="generator"):
        margin_screen(_artifact(), _table(), "fitted-marginal", 1, 1, ALPHA, _generator(), routes=routes)
    before = np.random.get_state()
    one = margin_screen(
        _artifact(),
        _table(),
        "fitted-marginal",
        1,
        1,
        ALPHA,
        _generator(3),
        routes=routes,
        test_generator=_generator(9),
    )
    again = margin_screen(
        _artifact(),
        _table(),
        "fitted-marginal",
        1,
        1,
        ALPHA,
        _generator(3),
        routes=routes,
        test_generator=_generator(9),
    )
    after = np.random.get_state()
    assert one == again
    assert before[0] == after[0] and np.array_equal(before[1], after[1]) and before[2:] == after[2:]


def test_the_module_adds_no_name_to_the_packages_public_surface():
    assert not {"cvm_test", "margin_screen", "CvmResult", "empirical_joint_cdf"} & set(package.__all__)


def _calibrated_under_fitted_marginals(clipped):
    entry = {"family": "weibull_min_fixed_loc", "parameters": [1.5, 2.0, 3.0], "chain": ["reflect"], "bound": 9.0}
    marginals = fitted_marginals({name: {**entry, "chain_constants": {}} for name in STATISTICS}, clipped)
    return cvm_test(_artifact(), _table(), "fitted-marginal", 3, ALPHA, _generator(), marginals=marginals)


def test_replicates_refit_their_marginals_in_worker_processes():
    results = map_units(_calibrated_under_fitted_marginals, [True, False], cpus=2)
    for result in results:
        assert result.n_failed == 0, result.first_failure
        assert result.status == "calibrated" and 0.25 <= result.p_value <= 1.0
