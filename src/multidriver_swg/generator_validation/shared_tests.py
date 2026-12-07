"""The two tests that generator validation and the dependence model share, each beside the legacy test it replaces.

A generated table is checked against an observed one in two ways. `pairwise_tau_test` asks, for each pair of
columns, whether the observed rank correlation lies where the generator's own tables put theirs, by drawing tables
from a caller-supplied generator of tables. `two_sample_tests` asks whether two samples of one statistic could come
from one distribution, by running a fixed battery of seven tests at one significance level. Neither is owned by the
dependence model, which imports them from here and defines neither.

EACH TEST IS THE CURRENT SIDE OF A PAIR. `legacy_monte_carlo_tau_test` and `legacy_perform_two_sample_tests` are the
legacy functions of `_utils.py` lines 718-746 and 857-921 reproduced under their own names, registered as the
`pre_refactor` sides so that a run can select them. Where the two sides differ, it is in seeding only: the legacy
bootstrap resamples with no seed, so the current test takes a draw function that is given the run's generator.

THE LEGACY CHOICES THE CURRENT TESTS KEEP. The rank correlation is Kendall's tau-b, which corrects its denominator
for ties, as the legacy test computes it. The p-value of the observed tau is the percentile rank of the nearest
simulated tau, not the empirical distribution function at the observed value; the two differ by up to the gap
between neighbouring simulated values. A tau in either tail is a rejection. The battery runs seven tests. Each is
kept so that the current tests reject exactly where the legacy tests did.
"""

from __future__ import annotations

import itertools
from collections.abc import Callable
from dataclasses import dataclass

import numpy
import pandas as pd
from scipy import stats

from multidriver_swg.pairs import pair_side

# The legacy test draws from the vine library with its default of one thread; naming it keeps the draw the same if a
# later library version changes that default.
DRAW_THREADS = 1

REJECT = "reject"
FAIL_TO_REJECT = "fail to reject"
TWO_SAMPLE_FAIL_TO_REJECT = "fail_to_reject"

DrawTable = Callable[[int, numpy.random.Generator], pd.DataFrame]


@dataclass(frozen=True)
class TauTestResult:
    """The result of the tau test of one pair of columns.

    - `columns` — the two column names, in the observed table's order.
    - `observed_tau` — Kendall's tau-b of the pair over the rows of the observed table where both are present.
    - `simulated_taus` — the same statistic of each of the `n_samples` drawn tables.
    - `p_value` — the percentile rank of the simulated tau nearest the observed one.
    - `result` — `"reject"` when the p-value lies below half the significance level or above one minus it, and
      `"fail to reject"` otherwise.
    """

    columns: tuple[str, str]
    observed_tau: float
    simulated_taus: pd.Series
    p_value: float
    result: str


def _nearest_rank(series: pd.Series, value: float) -> float:
    """The percentile rank, among `series`, of the member of `series` nearest `value`."""
    ranks = series.rank(pct=True)
    closest_value = series.iloc[(series - value).abs().argsort()[:1]].values[0]
    return ranks[series == closest_value].iloc[0]


def _result(p_value: float, alpha: float) -> str:
    """Reject when the p-value lies in either tail, `alpha / 2` wide, and fail to reject between them."""
    if p_value < alpha / 2 or p_value > 1 - (alpha / 2):
        return REJECT
    return FAIL_TO_REJECT


def bootstrap_draw(simulated: pd.DataFrame) -> DrawTable:
    """A draw function that resamples the rows of `simulated` with replacement, using the generator it is given."""

    def draw(rows: int, generator: numpy.random.Generator) -> pd.DataFrame:
        """`rows` rows of `simulated`, each picked uniformly and independently."""
        return simulated.sample(n=rows, replace=True, random_state=generator)

    return draw


@pair_side(pair="generator-validation.pairwise-tau-test", side="current")
def pairwise_tau_test(
    observed: pd.DataFrame,
    draw: DrawTable,
    n_samples: int,
    alpha: float,
    generator: numpy.random.Generator,
) -> tuple[TauTestResult, ...]:
    """Test every pair of columns of `observed` against tables drawn by `draw`, one result per pair in column order.

    For a pair, the rows where both columns are present give the observed tau, and `draw(rows, generator)` is called
    `n_samples` times with that row count to get the tables whose tau of the same pair is compared. `draw` returns a
    table holding at least the pair's two columns, under the observed table's names. Every pair draws its own
    tables, so a pair's result does not depend on which other columns the table holds, and `generator` is the only
    source of randomness the test adds.
    """
    if not isinstance(generator, numpy.random.Generator):
        raise TypeError(
            f"pairwise_tau_test takes the numpy.random.Generator the calling rule constructed, and was given "
            f"{type(generator).__name__}"
        )
    if isinstance(n_samples, bool) or not isinstance(n_samples, int) or n_samples < 1:
        raise ValueError(f"n_samples is {n_samples!r}: the test needs a positive whole number of drawn tables")
    if not 0.0 <= alpha <= 1.0:
        raise ValueError(f"alpha is {alpha!r}: a significance level lies between 0 and 1")
    results = []
    for first, second in itertools.combinations(observed.columns, 2):
        subset = observed[[first, second]].dropna()
        observed_tau = stats.kendalltau(subset[first], subset[second]).statistic
        taus = []
        for _ in range(n_samples):
            sampled = draw(len(subset), generator)
            taus.append(stats.kendalltau(sampled[first], sampled[second]).statistic)
        simulated_taus = pd.Series(taus)
        p_value = _nearest_rank(simulated_taus, observed_tau)
        results.append(TauTestResult((first, second), observed_tau, simulated_taus, p_value, _result(p_value, alpha)))
    return tuple(results)


@pair_side(pair="generator-validation.pairwise-tau-test", side="pre_refactor")
def legacy_monte_carlo_tau_test(
    df_obs, col1_iloc, col2_iloc, df_simulated=None, cop_fitted=None, n_samples=1000, alpha=0.05
):
    """The legacy tau test of one pair of columns, drawing from a fitted vine or bootstrapping a simulated table.

    With `cop_fitted`, each of the `n_samples` tables is `cop_fitted.simulate`, named to run on one thread; without
    it, each is a resample of `df_simulated` that names no seed. Returns the result, the p-value, the simulated taus
    and the observed tau, in the order the legacy function returned them.
    """
    df_obs_subset = df_obs.iloc[:, [col1_iloc, col2_iloc]].dropna()
    tau_obs, _ = stats.kendalltau(df_obs_subset.iloc[:, 0], df_obs_subset.iloc[:, 1])

    simulated_taus = []
    for _ in range(n_samples):
        if cop_fitted is not None:
            df_sampled_for_tau = pd.DataFrame(cop_fitted.simulate(n=len(df_obs_subset), num_threads=DRAW_THREADS))
            df_sampled_for_tau.columns = df_obs.columns
        else:
            df_sampled_for_tau = df_simulated.sample(n=len(df_obs_subset), replace=True)
        tau_simulated, _ = stats.kendalltau(
            df_sampled_for_tau.iloc[:, col1_iloc], df_sampled_for_tau.iloc[:, col2_iloc]
        )
        simulated_taus.append(tau_simulated)

    simulated_taus = pd.Series(simulated_taus)

    pvalue = _nearest_rank(simulated_taus, tau_obs)
    return _result(pvalue, alpha), pvalue, simulated_taus, tau_obs


# The seven tests of the battery, by the name the results table gives each and the function that returns the
# statistic and p-value. The names are the legacy table's, down to its typographic apostrophes.
_BATTERY: tuple[tuple[str, Callable[[numpy.ndarray, numpy.ndarray], float]], ...] = (
    ("Cramer-von Mises", lambda a, b: stats.cramervonmises_2samp(a, b).pvalue),
    ("Kolmogorov-Smirnov", lambda a, b: stats.ks_2samp(a, b)[1]),
    ("Mann-Whitney U", lambda a, b: stats.mannwhitneyu(a, b, alternative="two-sided")[1]),
    ("Wilcoxon rank-sum", lambda a, b: stats.ranksums(a, b)[1]),
    ("Student’s t-test (equal variances)", lambda a, b: stats.ttest_ind(a, b, equal_var=True)[1]),
    ("Welch’s t-test (unequal variances)", lambda a, b: stats.ttest_ind(a, b, equal_var=False)[1]),
    ("Anderson-Darling", lambda a, b: stats.anderson_ksamp([a, b]).pvalue),
)


@pair_side(pair="generator-validation.two-sample-tests", side="current")
def two_sample_tests(sample_1, sample_2, alpha: float = 0.05) -> pd.DataFrame:
    """Run the battery of seven two-sample tests and return one row each: `Test`, `p-value` and `Conclusion`.

    The conclusion is `reject` when the test's p-value is below `alpha` and `fail_to_reject` otherwise. The tests are
    Cramér-von Mises, Kolmogorov-Smirnov, Mann-Whitney U, Wilcoxon rank-sum, Student's t with equal variances, Welch's
    t with unequal variances and Anderson-Darling, in that order.
    """
    first = numpy.asarray(sample_1, dtype=float)
    second = numpy.asarray(sample_2, dtype=float)
    names, p_values = [], []
    for name, test in _BATTERY:
        names.append(name)
        p_values.append(test(first, second))
    return pd.DataFrame(
        {
            "Test": names,
            "p-value": p_values,
            "Conclusion": [REJECT if p < alpha else TWO_SAMPLE_FAIL_TO_REJECT for p in p_values],
        }
    )


@pair_side(pair="generator-validation.two-sample-tests", side="pre_refactor")
def legacy_perform_two_sample_tests(sample1, sample2, alpha=0.05):
    """The legacy battery of seven two-sample tests, one test after another, returned as the table of its results."""
    sample1 = numpy.asarray(sample1, dtype=float)
    sample2 = numpy.asarray(sample2, dtype=float)

    results = {}

    cvm_result = stats.cramervonmises_2samp(sample1, sample2)
    cvm_pvalue = cvm_result.pvalue
    results["Cramer-von Mises"] = (cvm_pvalue, "reject" if cvm_pvalue < alpha else "fail_to_reject")

    ks_stat, ks_pvalue = stats.ks_2samp(sample1, sample2)
    results["Kolmogorov-Smirnov"] = (ks_pvalue, "reject" if ks_pvalue < alpha else "fail_to_reject")

    mannwhitney_stat, mannwhitney_pvalue = stats.mannwhitneyu(sample1, sample2, alternative="two-sided")
    results["Mann-Whitney U"] = (mannwhitney_pvalue, "reject" if mannwhitney_pvalue < alpha else "fail_to_reject")

    wilcoxon_stat, wilcoxon_pvalue = stats.ranksums(sample1, sample2)
    results["Wilcoxon rank-sum"] = (wilcoxon_pvalue, "reject" if wilcoxon_pvalue < alpha else "fail_to_reject")

    ttest_stat, ttest_pvalue = stats.ttest_ind(sample1, sample2, equal_var=True)
    results["Student’s t-test (equal variances)"] = (
        ttest_pvalue,
        "reject" if ttest_pvalue < alpha else "fail_to_reject",
    )

    welch_stat, welch_pvalue = stats.ttest_ind(sample1, sample2, equal_var=False)
    results["Welch’s t-test (unequal variances)"] = (
        welch_pvalue,
        "reject" if welch_pvalue < alpha else "fail_to_reject",
    )

    anderson_stat = stats.anderson_ksamp([sample1, sample2])
    anderson_pvalue = anderson_stat.pvalue
    results["Anderson-Darling"] = (anderson_pvalue, "reject" if anderson_pvalue < alpha else "fail_to_reject")
    return pd.DataFrame(
        {
            "Test": list(results.keys()),
            "p-value": [result[0] for result in results.values()],
            "Conclusion": [result[1] for result in results.values()],
        }
    )
