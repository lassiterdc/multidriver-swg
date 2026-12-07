"""The manuscript's lower-tail Cramér-von Mises rule, as the pre-refactor sister of the current test.

The manuscript tests a fitted vine copula against the observed table in two steps. The statistic of a table is the
sum of squared differences between the empirical joint distribution of its rows (the share of rows at or below each
row in every variable, over the count plus one) and the fitted vine's distribution function at the rows (equation
E-13). The null is the distribution of that statistic over tables drawn from the fitted vine with as many rows as the
observed table, each scored against the same vine and none refitted; the fit is judged against it by equation E-14.

EQUATION E-14. Let F be the empirical distribution function of the null statistics (the share of them at most t). The
p-value is F(t_obs); the critical value c is the smallest null statistic with F(c) at least alpha; the fit is rejected
when t_obs is below c, which is the same as the p-value being below alpha. The rejection tail is the LOWER one: an
observed distance unusually small is what is rejected. This is where the rule differs from the current test of `cvm`,
which rejects the upper tail and whose null refits each replicate.

`lower_tail_cvm_rule` reproduces the rule through the legacy helpers of the Monte Carlo test (the empirical joint
probability, the distance and the draw from a copula) so its statistic and null equal theirs on the same arrays. Every
call of the copula's distribution function and of its draw names one thread and, when the caller names seeds, those
seeds; with `seeds=None` the calls are unseeded as the legacy test's are. The same seeds reach every draw of the null,
so a seeded null repeats one table: a seeded call reproduces a run, and it is the caller's to vary the seeds between
calls when it wants a spread.

`upper_tail_cvm_test` is the current side of the pair `dependence-modelling.manuscript-lower-tail-cvm`: the call shape
of the legacy Monte Carlo test's current side, which is `cvm.cvm_test`.
"""

from __future__ import annotations

import numpy as np
import pandas as pd

from multidriver_swg.dependence_modelling import cvm
from multidriver_swg.dependence_modelling.legacy_fit_tests import (
    DRAW_THREADS,
    compute_cvm_criterion,
    empirical_multivariate_cdf,
    simulate_from_copula,
)
from multidriver_swg.pairs import pair_side


def _seed_list(seeds):
    """The seeds as the list the library takes: a list is kept and a single seed is wrapped."""
    try:
        return list(seeds)
    except TypeError:
        return [seeds]


def _statistic(df_table, cop_fitted, seeds):
    """The distance of the fitted copula's probabilities at the rows of `df_table` from their empirical ones."""
    s_emp_cdf = empirical_multivariate_cdf(df_table)
    if seeds is None:
        fitted = cop_fitted.cdf(df_table, num_threads=DRAW_THREADS)
    else:
        fitted = cop_fitted.cdf(df_table, seeds=_seed_list(seeds), num_threads=DRAW_THREADS)
    return compute_cvm_criterion(s_emp_cdf, pd.Series(fitted, index=df_table.index))


@pair_side(pair="dependence-modelling.manuscript-lower-tail-cvm", side="pre_refactor")
def lower_tail_cvm_rule(n_samps_for_dist, df_obs, cop_fitted, alpha, seeds=None):
    """The manuscript's lower-tail test: returns the verdict, the p-value F(t_obs), the observed statistic, the critical value and the null statistics.

    The null is `n_samps_for_dist` statistics of tables drawn from `cop_fitted` with as many rows as `df_obs` and not
    refitted. The verdict is "reject" exactly when the observed statistic is below the critical value, the smallest null
    statistic whose share at most itself reaches `alpha`.
    """
    observed = _statistic(df_obs, cop_fitted, seeds)
    null = pd.Series(index=np.arange(n_samps_for_dist), dtype=float)
    for sim_idx in np.arange(n_samps_for_dist):
        df_simulated = simulate_from_copula(df_obs=df_obs, n=len(df_obs), cop_fitted=cop_fitted, seeds=seeds)
        null.loc[sim_idx] = _statistic(df_simulated, cop_fitted, seeds)
    ordered = np.sort(null.to_numpy(dtype=float))
    # F at a null value counts every statistic at most it, so a tie takes the last of its run of equal values.
    at_most = np.searchsorted(ordered, ordered, side="right") / len(ordered)
    critical = float(ordered[np.argmax(at_most >= alpha)]) if len(ordered) else float("nan")
    pvalue = float(np.searchsorted(ordered, observed, side="right") / len(ordered)) if len(ordered) else float("nan")
    verdict = "reject" if observed < critical else "fail to reject"
    return verdict, pvalue, observed, critical, null


@pair_side(pair="dependence-modelling.manuscript-lower-tail-cvm", side="current")
def upper_tail_cvm_test(artifact, table, route, replicates, alpha, generator):
    """The one-sided Cramér-von Mises test of a fitted model against its table, rejecting the upper tail, calibrated by a refitting bootstrap."""
    return cvm.cvm_test(artifact, table, route, replicates, alpha, generator)
