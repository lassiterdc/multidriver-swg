"""Tests of the manuscript's lower-tail Cramér-von Mises rule, the pre-refactor sister of the current test.

The rule scores the observed table and a null of tables drawn from the fitted vine (never refitted), reads the p-value as
the share of the null at most the observed statistic, takes the critical value as the smallest null statistic whose share
at most itself reaches the level, and rejects when the observed statistic is below it. The tests stand in for the vine, so
that every statistic is known, and for the statistic where only the rule's reading of a known null is under test.
"""

from __future__ import annotations

import numpy as np
import pandas as pd
import pytest

from multidriver_swg import pairs
from multidriver_swg.dependence_modelling import cvm, manuscript_cvm_rule
from multidriver_swg.dependence_modelling.legacy_fit_tests import compute_cvm_criterion, empirical_multivariate_cdf
from multidriver_swg.dependence_modelling.manuscript_cvm_rule import lower_tail_cvm_rule, upper_tail_cvm_test
from multidriver_swg.dispatch import SideSelection, function_for

PAIR = "dependence-modelling.manuscript-lower-tail-cvm"


class _Vine:
    """A stand-in vine: its distribution function is the first column and its draws are fixed tables, all calls recorded."""

    def __init__(self, tables=None):
        self.tables = tables or [np.zeros((3, 2))]
        self.draws = 0
        self.cdf_calls = []
        self.simulate_calls = []

    def cdf(self, table, **keywords):
        self.cdf_calls.append(keywords)
        return np.asarray(table, dtype=float)[:, 0]

    def simulate(self, n, **keywords):
        self.simulate_calls.append(keywords)
        drawn = self.tables[self.draws % len(self.tables)]
        self.draws += 1
        assert len(drawn) == n
        return drawn


def _observed() -> pd.DataFrame:
    return pd.DataFrame({"a": [0.25, 0.50, 0.75], "b": [0.10, 0.50, 0.90]})


def _preset_statistics(monkeypatch, observed: float, null: list[float]) -> None:
    """Make the rule read `observed` for the observed table and `null` in order for the drawn tables."""
    values = iter([observed, *null])
    monkeypatch.setattr(manuscript_cvm_rule, "_statistic", lambda table, vine, seeds: next(values))


def _run(monkeypatch, observed: float, null: list[float], alpha: float):
    _preset_statistics(monkeypatch, observed, null)
    return lower_tail_cvm_rule(len(null), _observed(), _Vine(), alpha)


NULL = [0.10, 0.20, 0.30, 0.40, 0.50, 0.60, 0.70, 0.80, 0.90, 1.00]


def test_the_p_value_is_the_share_of_the_null_at_most_the_observed_statistic_with_ties_counted(monkeypatch):
    """Property: the p-value is the share of null statistics less than or equal to the observed one, so a statistic equal to a null value counts it.

    Class: an observed statistic between two null values, equal to one, below all and above all.
    Why it is required: the manuscript reads the null distribution function at the observed statistic, and a strict comparison would give an observed value on a null value a smaller p-value.
    Killed by: counting strictly below, counting above instead of below, or dividing by another count.
    """
    for observed, expected in ((0.35, 0.3), (0.30, 0.3), (0.05, 0.0), (2.0, 1.0), (0.10, 0.1)):
        verdict, pvalue, statistic, critical, null = _run(monkeypatch, observed, NULL, 0.05)
        assert pvalue == pytest.approx(expected), observed
        assert statistic == observed


@pytest.mark.parametrize(
    ("alpha", "expected"),
    [(0.05, 0.10), (0.10, 0.10), (0.11, 0.20), (0.30, 0.30), (0.31, 0.40), (1.0, 1.00)],
)
def test_the_critical_value_is_the_smallest_null_statistic_whose_share_at_most_it_reaches_the_level(
    monkeypatch, alpha, expected
):
    """Property: with ten distinct null statistics the critical value for a level is the first one whose share reaches it, a share equal to the level qualifying.

    Class: levels below, on and just above a multiple of one tenth, and the level 1.
    Why it is required: the critical value is `F^{-1}(alpha)` read as the smallest `t` with `F(t) >= alpha`; the readings one above and one below it each move the threshold of the decision.
    Killed by: a strict comparison with the level, taking the statistic before it, or the nearest value.
    """
    _, _, _, critical, _ = _run(monkeypatch, 5.0, NULL, alpha)
    assert critical == pytest.approx(expected)


def test_ties_in_the_null_take_the_last_of_a_run_of_equal_values_for_the_share(monkeypatch):
    """Property: a null value repeated counts every repeat at or below it, so the p-value of an observed statistic on the tied value reads the tied run whole.

    Class: a null of 1, 1, 2, 3 (a repeated smallest value) and an observed statistic equal to it.
    Why it is required: the null distribution function is a step function, and reading a tied value as one observation understates the share at it.
    Killed by: counting strictly below (mutation run: fails), which gives nothing instead of a half.
    """
    verdict, pvalue, _, critical, _ = _run(monkeypatch, 1.0, [1.0, 1.0, 2.0, 3.0], 0.25)
    assert critical == 1.0
    assert pvalue == 0.5
    assert verdict == "fail to reject"


def test_a_statistic_below_the_critical_value_is_rejected_and_one_at_or_above_it_is_not(monkeypatch):
    """Property: the fit is rejected exactly when the observed statistic is below the critical value, which is the same as the p-value being below the level.

    Class: statistics below, on and above the critical value, and a very large one.
    Why it is required: the rejection tail is the LOWER one, which is where the rule differs from the current test; a rule that rejected large distances would reject every poor fit and pass a suspiciously close one.
    Killed by: flipping the tail, rejecting at or below the critical value, or rejecting on a large statistic.
    """
    alpha = 0.25
    critical = 0.30
    for observed, rejected in ((0.05, True), (0.29, True), (0.30, False), (0.31, False), (50.0, False)):
        verdict, pvalue, _, found, _ = _run(monkeypatch, observed, NULL, alpha)
        assert found == pytest.approx(critical)
        assert (verdict == "reject") is rejected, observed
        assert (pvalue < alpha) is rejected, observed


def test_the_result_holds_the_two_verdict_strings_numbers_and_the_null_as_a_series(monkeypatch):
    """Property: the rule returns the verdict as `reject` or `fail to reject`, then the p-value, the observed statistic and the critical value as floats, then the null as a series of the draws in order.

    Class: one rejected and one unrejected call.
    Why it is required: the verdict strings are the ones the legacy unit and the shared tests use and a consumer compares them; the null is the series the legacy unit returned.
    Killed by: another spelling of a verdict, returning an array or a list, or reordering the values.
    """
    rejected = _run(monkeypatch, 0.05, NULL, 0.25)
    unrejected = _run(monkeypatch, 5.0, NULL, 0.25)
    assert rejected[0] == "reject" and unrejected[0] == "fail to reject"
    for result in (rejected, unrejected):
        assert all(isinstance(value, float) for value in result[1:4])
        null = result[4]
        assert isinstance(null, pd.Series) and list(null.index) == list(range(len(NULL)))
        assert list(null) == NULL


def test_the_observed_statistic_and_the_null_equal_what_the_legacy_helpers_compute_from_the_same_arrays():
    """Property: on a stand-in vine the observed statistic and each null statistic equal the squared discrepancy the legacy helpers compute (the empirical joint probability over the count plus one against the vine's distribution function).

    Class: the observed table and three fixed null tables.
    Why it is required: the rule reuses the legacy statistic so that its sister relation to the legacy test is about the tail and the null only, never about the statistic.
    Killed by: a different denominator of the empirical function or another scoring of the drawn tables.
    """
    tables = [np.array([[0.30 + 0.05 * k, 0.2], [0.55, 0.5], [0.80 - 0.04 * k, 0.9]]) for k in range(3)]
    observed_table = _observed()

    def reference(table):
        frame = pd.DataFrame(table, columns=["a", "b"])
        return float(compute_cvm_criterion(empirical_multivariate_cdf(frame), pd.Series(frame["a"].to_numpy())))

    _, _, statistic, _, null = lower_tail_cvm_rule(3, observed_table, _Vine(tables), 0.5)

    assert statistic == pytest.approx(reference(observed_table))
    assert list(null) == pytest.approx([reference(table) for table in tables])


def test_every_distribution_and_draw_call_names_one_thread_and_the_seeds_the_caller_passed():
    """Property: each call of the vine's distribution function and of its draw names `num_threads=1` and the caller's seeds as a list (a single seed wrapped), and names no seeds when the caller names none.

    Class: seeds None, a list and a single number.
    Why it is required: the rule is a pre-refactor side, so its reproducibility rests on the seeds reaching every call and its thread count on the ruled constant.
    Killed by: dropping the thread count, dropping the seeds from the distribution function or the draw, or sending a bare number to the library.
    """
    for seeds, expected in ((None, None), ([3, 4], [3, 4]), (5, [5])):
        vine = _Vine()
        lower_tail_cvm_rule(4, _observed(), vine, 0.25, seeds=seeds)
        calls = vine.cdf_calls + vine.simulate_calls
        assert len(vine.cdf_calls) == 1 + 4 and len(vine.simulate_calls) == 4
        for keywords in calls:
            assert keywords["num_threads"] == 1
            if expected is None:
                assert "seeds" not in keywords
            else:
                assert keywords["seeds"] == expected


def test_both_sides_of_the_pair_are_registered_and_the_current_side_is_the_current_test(monkeypatch):
    """Property: the pair has its two sides registered, the pre-refactor side is the rule and the current side hands its arguments to `cvm.cvm_test` and returns its result.

    Class: the dispatch of the pair under each side.
    Why it is required: a run that selects a side reaches the function through the registry, and a current side that did not call the current test would not be the test the rule is a sister of.
    Killed by: an unregistered side, a swapped side, or a current side that changes an argument.
    """
    assert PAIR in pairs.registered_pairs()
    assert function_for(PAIR, SideSelection(default_side="pre_refactor")) is lower_tail_cvm_rule
    assert function_for(PAIR, SideSelection(default_side="current")) is upper_tail_cvm_test

    seen = {}

    def recorder(*arguments):
        seen["arguments"] = arguments
        return "the result"

    monkeypatch.setattr(cvm, "cvm_test", recorder)
    arguments = ("artifact", "table", "rank", 99, 0.05, "generator")

    assert upper_tail_cvm_test(*arguments) == "the result"
    assert seen["arguments"] == arguments
