"""Tests of the two shared tests: the pairwise tau test and the battery of two-sample tests, each beside its legacy side.

Every draw function below is deterministic or seeded from the generator the test passes, so each result is a fixed
number for a given commit. The legacy sides are fetched through the dispatcher, as a run that selected them would.
"""

from __future__ import annotations

import numpy
import pandas
import pytest
import pyvinecopulib
from scipy import stats

from multidriver_swg import pairs
from multidriver_swg.dispatch import SideSelection, function_for
from multidriver_swg.generator_validation import shared_tests
from multidriver_swg.generator_validation.shared_tests import (
    bootstrap_draw,
    pairwise_tau_test,
    two_sample_tests,
)

PRE_REFACTOR = SideSelection(default_side=pairs.PRE_REFACTOR)
TAU_PAIR = "generator-validation.pairwise-tau-test"
TWO_SAMPLE_PAIR = "generator-validation.two-sample-tests"
BATTERY = [
    "Cramer-von Mises",
    "Kolmogorov-Smirnov",
    "Mann-Whitney U",
    "Wilcoxon rank-sum",
    "Student’s t-test (equal variances)",
    "Welch’s t-test (unequal variances)",
    "Anderson-Darling",
]


def _observed(rows: int = 40, seed: int = 1) -> pandas.DataFrame:
    """A three-column table whose first two columns are correlated and whose third is independent noise."""
    rng = numpy.random.default_rng(seed)
    first = rng.uniform(size=rows)
    return pandas.DataFrame(
        {"volume": first, "peak": first + 0.3 * rng.uniform(size=rows), "duration": rng.uniform(size=rows)}
    )


def _independent_draw(columns):
    """A draw function of independent uniform columns, seeded from the generator the test passes."""

    def draw(rows, generator):
        return pandas.DataFrame(generator.uniform(size=(rows, len(columns))), columns=columns)

    return draw


def test_tau_of_the_observed_pair_is_tau_b_over_the_rows_where_both_columns_are_present():
    observed = _observed()
    observed.loc[3, "peak"] = numpy.nan
    observed.loc[7, "volume"] = numpy.nan
    (result,) = pairwise_tau_test(
        observed[["volume", "peak"]], _independent_draw(["volume", "peak"]), 5, 0.05, numpy.random.default_rng(0)
    )
    both = observed[["volume", "peak"]].dropna()
    assert result.observed_tau == stats.kendalltau(both["volume"], both["peak"], variant="b").statistic
    assert result.columns == ("volume", "peak")


def test_tau_test_draws_the_requested_number_of_tables_each_as_long_as_the_complete_rows():
    observed = _observed(rows=30)
    observed.loc[0, "peak"] = numpy.nan
    seen = []

    def draw(rows, generator):
        seen.append((rows, generator))
        return _independent_draw(["volume", "peak"])(rows, generator)

    generator = numpy.random.default_rng(3)
    (result,) = pairwise_tau_test(observed[["volume", "peak"]], draw, 7, 0.05, generator)
    assert [rows for rows, _ in seen] == [29] * 7
    assert all(passed is generator for _, passed in seen)
    assert len(result.simulated_taus) == 7


ROWS = 14


def _prefix_reversed(length: int) -> pandas.DataFrame:
    """Fourteen rows whose second column is the first with its first `length` entries reversed."""
    first = list(range(ROWS))
    second = first[:length][::-1] + first[length:]
    return pandas.DataFrame({"a": first, "b": second})


def _tail_draws():
    """Twelve tables with twelve different taus, all strictly between -1 and 1, one table per call."""
    tables = iter([_prefix_reversed(length) for length in range(2, ROWS)])
    return lambda rows, generator: next(tables)


@pytest.mark.parametrize(
    ("observed", "alpha", "p_value", "result"),
    [
        (_prefix_reversed(0), 0.05, 1.0, "reject"),  # tau 1: above every draw, the upper tail
        (_prefix_reversed(ROWS), 0.2, 1 / 12, "reject"),  # tau -1: below every draw, the lower tail
        (_prefix_reversed(8), 0.05, 0.5, "fail to reject"),  # tau equal to the sixth of twelve draws, between the tails
        (_prefix_reversed(ROWS), 0.1, 1 / 12, "fail to reject"),  # the lower tail is 0.05 wide and 1/12 lies beyond it
    ],
    ids=["upper-tail", "lower-tail", "between", "just-outside-the-tail"],
)
def test_tau_p_value_is_the_rank_of_the_nearest_simulated_tau_and_a_tail_on_either_side_rejects(
    observed, alpha, p_value, result
):
    (found,) = pairwise_tau_test(observed, _tail_draws(), 12, alpha, numpy.random.default_rng(0))
    assert found.p_value == pytest.approx(p_value)
    assert found.result == result


def test_tau_test_gives_every_pair_of_columns_in_column_order_and_each_pair_draws_for_itself():
    observed = _observed()
    calls = []

    def draw(rows, generator):
        calls.append(rows)
        return _independent_draw(list(observed.columns))(rows, generator)

    results = pairwise_tau_test(observed, draw, 4, 0.05, numpy.random.default_rng(0))
    assert [result.columns for result in results] == [
        ("volume", "peak"),
        ("volume", "duration"),
        ("peak", "duration"),
    ]
    assert len(calls) == 3 * 4


def test_tau_test_is_repeated_exactly_by_the_same_seed_and_changed_by_another():
    observed = _observed()
    draw = bootstrap_draw(_observed(rows=60, seed=9))
    first = pairwise_tau_test(observed, draw, 25, 0.05, numpy.random.default_rng(11))
    again = pairwise_tau_test(observed, draw, 25, 0.05, numpy.random.default_rng(11))
    other = pairwise_tau_test(observed, draw, 25, 0.05, numpy.random.default_rng(12))
    for one, two in zip(first, again, strict=True):
        assert one.p_value == two.p_value and one.simulated_taus.equals(two.simulated_taus)
    assert not first[0].simulated_taus.equals(other[0].simulated_taus)


def test_tau_bootstrap_draw_picks_rows_of_the_simulated_table_uniformly_with_replacement():
    simulated = pandas.DataFrame({"a": range(10), "b": range(10, 20)})
    picked = bootstrap_draw(simulated)(100_000, numpy.random.default_rng(4))
    assert len(picked) == 100_000
    assert (picked["b"] == picked["a"] + 10).all()
    counts = picked["a"].value_counts().reindex(range(10)).to_numpy()
    assert stats.chisquare(counts).pvalue > 0.001
    assert picked["a"].duplicated().any()


@pytest.mark.parametrize(
    ("generator", "n_samples", "alpha", "message"),
    [
        (7, 5, 0.05, "Generator"),
        (numpy.random.RandomState(1), 5, 0.05, "Generator"),
        (numpy.random.default_rng(1), 0, 0.05, "n_samples"),
        (numpy.random.default_rng(1), True, 0.05, "n_samples"),
        (numpy.random.default_rng(1), 5, -0.1, "alpha"),
        (numpy.random.default_rng(1), 5, 1.5, "alpha"),
    ],
)
def test_tau_test_refuses_a_generator_that_is_not_one_a_count_that_is_not_positive_and_a_level_outside_zero_to_one(
    generator, n_samples, alpha, message
):
    with pytest.raises((TypeError, ValueError), match=message):
        pairwise_tau_test(_observed(), _independent_draw(["volume", "peak", "duration"]), n_samples, alpha, generator)


def _fitted_vine(observed: pandas.DataFrame) -> pyvinecopulib.Vinecop:
    ranks = observed.rank(pct=True).to_numpy() * 0.98 + 0.01
    return pyvinecopulib.Vinecop.from_data(ranks, controls=pyvinecopulib.FitControlsVinecop(num_threads=1))


def test_tau_pre_refactor_side_agrees_with_the_current_side_on_the_same_seeded_draws():
    """The legacy function and the current one give the same results when every draw is the same table."""
    observed = _observed(rows=35)
    fitted = _fitted_vine(observed)
    threads = []

    class Vine:
        """The vine as the legacy call reads it, with each draw seeded from one generator and its thread count noted."""

        def __init__(self, generator):
            self.generator = generator

        def simulate(self, n, num_threads):
            threads.append(num_threads)
            return fitted.sample(n, seeds=[int(self.generator.integers(1, 2**31 - 1))], num_threads=num_threads)

    legacy = function_for(TAU_PAIR, PRE_REFACTOR)
    result, p_value, taus, tau_obs = legacy(
        observed, 0, 2, cop_fitted=Vine(numpy.random.default_rng(5)), n_samples=12, alpha=0.3
    )
    generator = numpy.random.default_rng(5)

    def draw(rows, passed):
        table = pandas.DataFrame(
            fitted.sample(rows, seeds=[int(passed.integers(1, 2**31 - 1))], num_threads=1), columns=observed.columns
        )
        return table

    (current,) = pairwise_tau_test(observed[["volume", "duration"]], draw, 12, 0.3, generator)
    assert threads == [shared_tests.DRAW_THREADS] * 12
    assert (result, p_value, tau_obs) == (current.result, current.p_value, current.observed_tau)
    assert taus.equals(current.simulated_taus)


def test_tau_pre_refactor_side_bootstraps_a_simulated_table_when_no_vine_is_given():
    observed, simulated = _observed(rows=30), _observed(rows=50, seed=2)
    legacy = function_for(TAU_PAIR, PRE_REFACTOR)
    result, p_value, taus, tau_obs = legacy(observed, 0, 1, df_simulated=simulated, n_samples=9, alpha=0.05)
    assert len(taus) == 9 and 0.0 < p_value <= 1.0 and result in {"reject", "fail to reject"}
    assert tau_obs == stats.kendalltau(observed["volume"], observed["peak"]).statistic


def test_tau_and_two_sample_tests_are_registered_as_the_current_side_of_a_pair_with_their_legacy_side():
    registry = pairs.registered_pairs()
    assert registry[TAU_PAIR]["current"] is pairwise_tau_test
    assert registry[TAU_PAIR]["pre_refactor"] is shared_tests.legacy_monte_carlo_tau_test
    assert registry[TWO_SAMPLE_PAIR]["current"] is two_sample_tests
    assert registry[TWO_SAMPLE_PAIR]["pre_refactor"] is shared_tests.legacy_perform_two_sample_tests
    assert function_for(TWO_SAMPLE_PAIR, SideSelection()) is two_sample_tests


def _samples():
    rng = numpy.random.default_rng(6)
    return rng.normal(0.0, 1.0, 40), rng.normal(0.4, 1.3, 55)


def test_two_sample_battery_runs_the_seven_tests_in_order_with_their_own_p_values():
    first, second = _samples()
    table = two_sample_tests(first, second, alpha=0.05)
    assert list(table["Test"]) == BATTERY
    assert list(table.columns) == ["Test", "p-value", "Conclusion"]
    expected = [
        stats.cramervonmises_2samp(first, second).pvalue,
        stats.ks_2samp(first, second)[1],
        stats.mannwhitneyu(first, second, alternative="two-sided")[1],
        stats.ranksums(first, second)[1],
        stats.ttest_ind(first, second, equal_var=True)[1],
        stats.ttest_ind(first, second, equal_var=False)[1],
        stats.anderson_ksamp([first, second]).pvalue,
    ]
    assert list(table["p-value"]) == expected


def test_two_sample_battery_rejects_exactly_where_a_p_value_is_below_the_level():
    first, second = _samples()
    for alpha in (0.0, 0.01, 0.2, 0.5, 1.0):
        table = two_sample_tests(first, second, alpha=alpha)
        assert list(table["Conclusion"]) == ["reject" if p < alpha else "fail_to_reject" for p in table["p-value"]]
    assert set(two_sample_tests(first, second, alpha=0.0)["Conclusion"]) == {"fail_to_reject"}


def test_two_sample_pre_refactor_side_gives_the_same_table_as_the_current_side():
    first, second = _samples()
    legacy = function_for(TWO_SAMPLE_PAIR, PRE_REFACTOR)
    for alpha in (0.05, 0.5):
        pandas.testing.assert_frame_equal(legacy(first, second, alpha=alpha), two_sample_tests(first, second, alpha))


def test_two_sample_battery_reads_any_sequence_as_floats():
    first, second = _samples()
    from_lists = two_sample_tests(list(first), pandas.Series(second), alpha=0.05)
    pandas.testing.assert_frame_equal(from_lists, two_sample_tests(first, second, alpha=0.05))
