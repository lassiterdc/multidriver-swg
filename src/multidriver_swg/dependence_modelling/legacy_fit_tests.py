"""The legacy checks of a fitted vine copula, reproduced as the pre-refactor sides of their pairs.

The legacy fitting script of the vine copulas checks each fit in four ways and keeps the checks in eight units: the
comparison of each margin with the observed margin (lines 38-57), the empirical joint probability of each observation
(58-71), the Cramér-von Mises distance between two series of probabilities (72-75), the Monte Carlo test of that
distance (76-96), the figures that show a fit (97-119), the distance of a fitted copula at the observations (120-127),
the sensitivity of the fit to its controls over a grid of settings (128-240) and the final fit with its figures
(297-328). Each is reproduced here with the legacy computation and the legacy seeding, so a run can select it and the
equivalence tests can compare it with what the legacy code produced.

WHAT IS NOT REPRODUCED. Two unconditional stops of the legacy script, at lines 48 and 78, halt the margin comparison and
the Monte Carlo test before they compute anything; they are the author's own notes on what the checks still needed, and
the run behind the kept outputs passed them. They are passed here: the computation after each runs, and the one-sided
rejection and the null distribution of rejection rates the notes ask for belong to the current side. The legacy
progress bar of the sensitivity cell is left out, because it writes to the terminal and changes no result.

WHAT IS CHANGED, AND WHY IT DOES NOT MOVE A RESULT. The legacy code targets an older release of the vine library, whose
copulas take tables and are built by one call. `pv` below is the library behind that interface: a copula takes arrays,
and a call that draws or evaluates names one thread, as every call of this package does. The legacy calls name no seed,
so by default these sides draw from the library's own entropy and two runs differ; a caller that wants a replayable run
passes a copula object whose methods seed the library, which is how the equivalence tests run them. The legacy figures
are drawn with seaborn, which this package does not declare; the histograms are drawn with matplotlib's own, and every
label, title, dashed line and saved path is the legacy one.

THE CALLED LEGACY FUNCTIONS OF OTHER UNITS are reproduced beside the unit that calls them where no pre-refactor side of
theirs exists: the quantile of a value among simulated ones, the figure of an observed statistic against its Monte Carlo
distribution, the contour figures and the Kendall's tau comparison of each pair, and the reader of the fitted-marginal
table. The draw of a table from a copula, the tau test of one pair and the battery of two-sample tests are imported from
their own pre-refactor sides.

THE CURRENT SIDES of the pairs below are the functions of `cvm` in the call shape of the legacy function they replace.
"""

from __future__ import annotations

import contextlib
import itertools
import shutil
import sys
import textwrap
import types
from pathlib import Path

import matplotlib.patches as mpatches
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd
import pyvinecopulib as library
from matplotlib.lines import Line2D
from scipy.stats import gaussian_kde, kendalltau

from multidriver_swg.dependence_modelling import cvm
from multidriver_swg.dependence_modelling.legacy_comparison import plot_pvalue_distributions
from multidriver_swg.dependence_modelling.legacy_draw import simulate_from_copula
from multidriver_swg.dependence_modelling.seed import vine_seeds
from multidriver_swg.generator_validation.shared_tests import (
    legacy_monte_carlo_tau_test,
    legacy_perform_two_sample_tests,
)
from multidriver_swg.pairs import pair_side

# Every call of the vine library that draws or evaluates runs on one thread, as the legacy call's default does.
DRAW_THREADS = 1

# The folder the legacy script reads the fitted-marginal tables from.
dir_fitting_maringals = "marginals/"


class LegacyVine:
    """A fitted vine copula as the legacy calls use it, over the installed library's array interface."""

    def __init__(self, fitted):
        self.fitted = fitted

    @property
    def trunc_lvl(self):
        """The truncation level of the fit."""
        return self.fitted.trunc_lvl

    def cdf(self, u, **kwargs):
        """The copula's probabilities at the rows of `u`."""
        return self.fitted.cdf(np.asfortranarray(np.asarray(u, dtype=float)), **kwargs)

    def simulate(self, n, seeds=None, **kwargs):
        """`n` draws as an array, seeded only when the caller names seeds."""
        if seeds is not None:
            kwargs["seeds"] = list(seeds)
        return self.fitted.simulate(n=n, **kwargs)

    def select(self, data=None, controls=None):
        """Select the structure and pair copulas for `data` in place."""
        self.fitted.select(np.asfortranarray(np.asarray(data, dtype=float)), controls)

    def to_json(self, path=None):
        """The copula as json text, written to `path` too when one is given."""
        text = self.fitted.to_json()
        if path is not None:
            Path(path).write_text(text, encoding="utf-8")
        return text


def _vinecop(source=None, data=None, controls=None):
    """A copula fitted to `data` under `controls`, or loaded from the json file named by `source`."""
    if data is not None:
        return LegacyVine(library.Vinecop.from_data(np.asfortranarray(np.asarray(data, dtype=float)), controls))
    return LegacyVine(library.Vinecop.from_file(str(source)))


# The library as the legacy script names it: `pv.FitControlsVinecop()` and `pv.Vinecop(...)`.
pv = types.SimpleNamespace(FitControlsVinecop=library.FitControlsVinecop, Vinecop=_vinecop)


# ---- the called legacy functions of other units ----


def format_fitted_cdf_values_for_fitting_copula(event_type_key, verbose=True):
    """One column per statistic of the fitted distribution function values of each observation, rows with a gap dropped."""
    df_fitted_vs_empirical = pd.read_csv(f"{dir_fitting_maringals}{event_type_key}_empirical_vs_fitted.csv")
    df_data = df_fitted_vs_empirical[["observation_id", "data", "cdf_fit"]]
    df_obs = df_data.pivot(index="observation_id", columns="data", values="cdf_fit")
    n_rows_with_atleast1_missing_val = df_obs.isnull().any(axis=1).sum()
    if n_rows_with_atleast1_missing_val > 0:
        df_obs = df_obs.dropna()  # only include those where all values are valid
        if verbose:
            print(
                f"Dropping {n_rows_with_atleast1_missing_val} obs. with missing rain or surge data from dataset "
                f"leaving {len(df_obs)} observations for fitting"
            )
    return df_obs


def get_quantile_from_value(series, value):
    """The percentile rank of the simulated value nearest `value`."""
    ranks = series.rank(pct=True)
    closest_value = series.iloc[(series - value).abs().argsort()[:1]].values[0]
    return ranks[series == closest_value].iloc[0]


def compute_common_percentiles(df_obs, df_simulated, num_levels, percentile):
    """The common top of the density colour scale and the range of the differences between observed and simulated densities."""
    all_z_obs = []
    all_z_sim = []
    all_diffs = []
    n_vars = df_obs.shape[1]
    for i in range(n_vars):
        for j in range(i + 1, n_vars):
            df_obs_subset = df_obs.iloc[:, [i, j]].dropna()
            obs_x, obs_y = df_obs_subset.iloc[:, 0], df_obs_subset.iloc[:, 1]
            sim_x, sim_y = df_simulated.iloc[:, i], df_simulated.iloc[:, j]

            x_min = min(obs_x.min(), sim_x.min())
            x_max = max(obs_x.max(), sim_x.max())
            y_min = min(obs_y.min(), sim_y.min())
            y_max = max(obs_y.max(), sim_y.max())

            x_grid, y_grid = np.meshgrid(np.linspace(x_min, x_max, 100), np.linspace(y_min, y_max, 100))
            grid_coords = np.vstack([x_grid.ravel(), y_grid.ravel()])

            kde_obs = gaussian_kde(np.vstack([obs_x, obs_y]))
            kde_sim = gaussian_kde(np.vstack([sim_x, sim_y]))

            z_obs = kde_obs(grid_coords).reshape(x_grid.shape)
            z_sim = kde_sim(grid_coords).reshape(x_grid.shape)

            all_z_obs.extend(z_obs.ravel())
            all_z_sim.extend(z_sim.ravel())

            diff = z_obs - z_sim
            all_diffs.extend(diff.ravel())

    all_z_obs = np.array(all_z_obs)
    all_z_sim = np.array(all_z_sim)
    all_diffs = np.array(all_diffs)

    z_max = np.percentile(np.concatenate([all_z_obs, all_z_sim]), percentile)
    diff_min = np.percentile(all_diffs, 100 - percentile)
    diff_max = np.percentile(all_diffs, percentile)

    return {"z_max": z_max, "diff_min": diff_min, "diff_max": diff_max}


def plot_obs_vs_montecarlo_simulated_statstic(
    varname_test,
    s_mc_simulated_stat,
    val_obs_stat,
    pvalue,
    string_two_sided_test_result,
    alpha,
    n_obs,
    n_mc_sims,
    fig_maintitle="",
    fig=None,
    ax=None,
    clearfigs=True,
    f_savefig=None,
    sim_type="monte_carlo",
):
    """The histogram of a statistic's Monte Carlo distribution with the observed value as a dashed line."""
    if sim_type not in ["monte_carlo", "bootstrap"]:
        sys.exit("sim_type not recognized")
    if (ax is None) and (fig is None):
        fig, ax = plt.subplots(figsize=(8, 6), dpi=300)
    ax.hist(s_mc_simulated_stat, bins=30)
    ax.set_ylabel("Count")  # the label a seaborn histogram of counts gives its axis
    ax.set_xlabel(f"{varname_test}")
    lower_boundary = s_mc_simulated_stat.quantile(alpha / 2)
    upper_boundary = s_mc_simulated_stat.quantile(1 - alpha / 2)
    ax.axvspan(-9999, lower_boundary, color="red", alpha=alpha)
    ax.axvspan(upper_boundary, 9999, color="red", alpha=alpha)
    ax.axvspan(lower_boundary, upper_boundary, color="green", alpha=alpha)
    ax.set_xlim((s_mc_simulated_stat.min(), s_mc_simulated_stat.max()))
    ax.axvline(x=val_obs_stat, color="blue", linestyle="--")
    fig_maintitle = textwrap.fill(fig_maintitle, width=80)
    if sim_type == "monte_carlo":
        txt_ax_title = (
            f"{fig_maintitle}\n{varname_test} Distribution from\n{n_mc_sims} {n_obs}-sample Monte-Carlo Simulations\n"
            f"{string_two_sided_test_result} at significance = {alpha}"
        )
    elif sim_type == "bootstrap":
        txt_ax_title = (
            f"{fig_maintitle}\n{varname_test} Distribution from\n{n_mc_sims} n={n_obs} bootstrapped samples\n"
            f"{string_two_sided_test_result} at significance = {alpha}"
        )

    ax_title = txt_ax_title
    ax.set_title(ax_title, fontsize=12)
    percentile_rounded = round(pvalue * 100, 0)
    remainder = percentile_rounded % 10
    if remainder == 1:
        sfx = "st"
    elif remainder == 2:
        sfx = "nd"
    elif percentile_rounded == 12:
        sfx = "th"
    elif remainder == 3:
        sfx = "rd"
    else:
        sfx = "th"
    line_text = f"({(pvalue * 100):.0f}{sfx}\npercentile)"
    ax.text(val_obs_stat + 0.01, ax.get_ylim()[1] * 0.88, line_text, color="blue")
    red_patch = mpatches.Patch(color="red", alpha=alpha, label="Reject")
    green_patch = mpatches.Patch(color="green", alpha=alpha, label="Fail to\nReject")
    blue_line = Line2D([0], [0], color="blue", linestyle="--", label=f"Observed\n{varname_test}")
    ax.legend(handles=[red_patch, green_patch, blue_line], loc="best")
    if ax is None:
        fig.tight_layout()
    if f_savefig is not None:
        plt.savefig(f_savefig, bbox_inches="tight")
    if clearfigs:
        plt.clf()
    return fig, ax


def evaluate_copula_fit_based_on_comparing_kendalltaus_for_each_variable_pair(
    df_obs,
    alpha,
    n_for_montecarlo_tau_test,
    cop_fitted=None,
    n_cop_sim_for_dnsty_plts=10000,
    df_simulated=None,
    plot=True,
    fldr_plots=None,
    fig_main_title="",
):
    """The Monte Carlo test of Kendall's tau for each pair of columns, with a figure of three panels for each pair when asked."""
    if cop_fitted is not None:
        df_simulated = simulate_from_copula(df_obs, n_cop_sim_for_dnsty_plts, cop_fitted=cop_fitted)
    n_sim = len(df_simulated)
    n_vars = len(df_obs.columns)
    df_mc_results_combined = pd.DataFrame(
        columns=["var1", "var2", "obs_kendalltau", "mc_result", "mc_pvalue", "lowerbound_sim_tau", "upperbound_sim_tau"]
    )
    idx_row = -1
    for i in range(n_vars):
        for j in range(i + 1, n_vars):
            idx_row += 1
            df_mc_results_combined.loc[idx_row, "var1"] = df_obs.columns[i]
            df_mc_results_combined.loc[idx_row, "var2"] = df_obs.columns[j]
            df_obs_subset = df_obs.iloc[:, [i, j]].dropna()
            obs_x, obs_y = df_obs_subset.iloc[:, 0], df_obs_subset.iloc[:, 1]
            if cop_fitted is not None:
                sim_type = "monte_carlo"
                mc_result, pvalue, simulated_taus, tau_obs = legacy_monte_carlo_tau_test(
                    df_obs=df_obs,
                    col1_iloc=i,
                    col2_iloc=j,
                    cop_fitted=cop_fitted,
                    n_samples=n_for_montecarlo_tau_test,
                    alpha=alpha,
                )
            else:
                sim_type = "bootstrap"
                mc_result, pvalue, simulated_taus, tau_obs = legacy_monte_carlo_tau_test(
                    df_obs=df_obs,
                    col1_iloc=i,
                    col2_iloc=j,
                    df_simulated=df_simulated,
                    n_samples=n_for_montecarlo_tau_test,
                    alpha=alpha,
                )

            df_mc_results_combined.loc[idx_row, "obs_kendalltau"] = tau_obs
            df_mc_results_combined.loc[idx_row, "mc_pvalue"] = pvalue
            df_mc_results_combined.loc[idx_row, "mc_result"] = mc_result
            df_mc_results_combined.loc[idx_row, "lowerbound_sim_tau"] = simulated_taus.quantile(alpha / 2)
            df_mc_results_combined.loc[idx_row, "upperbound_sim_tau"] = simulated_taus.quantile(1 - alpha / 2)
            if plot:
                sim_x, sim_y = df_simulated.iloc[:, i], df_simulated.iloc[:, j]
                tau_sim, _ = kendalltau(sim_x, sim_y)

                n_cols = 3

                x_min = min(obs_x.min(), sim_x.min())
                x_max = max(obs_x.max(), sim_x.max())
                y_min = min(obs_y.min(), sim_y.min())
                y_max = max(obs_y.max(), sim_y.max())

                x_limits = (min(x_min, 0), max(x_max, 1))
                y_limits = (min(y_min, 0), max(y_max, 1))

                x_grid, y_grid = np.meshgrid(np.linspace(x_min, x_max, 100), np.linspace(y_min, y_max, 100))

                grid_coords = np.vstack([x_grid.ravel(), y_grid.ravel()])

                kde_obs = gaussian_kde(np.vstack([obs_x, obs_y]))
                kde_sim = gaussian_kde(np.vstack([sim_x, sim_y]))
                z_obs = kde_obs(grid_coords).reshape(x_grid.shape)
                z_sim = kde_sim(grid_coords).reshape(x_grid.shape)

                dic_plot_params = compute_common_percentiles(df_obs, df_simulated, num_levels=20, percentile=98)
                z_min = 0
                z_max = round(dic_plot_params["z_max"], 2)
                levels = np.linspace(z_min, z_max, 20)

                fig, axes = plt.subplots(1, n_cols, figsize=(6 * n_cols, 6))
                fig.suptitle(f"{fig_main_title}\n[{df_obs.columns[i]}] vs. [{df_obs.columns[j]}]", fontsize=16)
                contour_obs = axes[0].contourf(
                    x_grid, y_grid, z_obs, cmap="Blues", levels=levels, vmin=z_min, vmax=z_max, extend="both"
                )
                fig.colorbar(contour_obs, ax=axes[0])
                axes[0].scatter(obs_x, obs_y, facecolors="none", edgecolors="black")
                axes[0].set_xlim(x_limits)
                axes[0].set_ylim(y_limits)
                axes[0].set_title(f"Observed Data (n={len(df_obs_subset)})\nKendall's Tau: {tau_obs:.2f}")

                contour_sim = axes[1].contourf(
                    x_grid, y_grid, z_sim, cmap="Blues", levels=levels, vmin=z_min, vmax=z_max, extend="both"
                )
                fig.colorbar(contour_sim, ax=axes[1])
                axes[1].set_xlim(x_limits)
                axes[1].set_ylim(y_limits)
                axes[1].set_title(f"Simulated Data (n={n_sim})\nKendall's Tau: {tau_sim:.2f}")
                varname_test = "Kendall Tau"
                fig, new_axis = plot_obs_vs_montecarlo_simulated_statstic(
                    varname_test=varname_test,
                    s_mc_simulated_stat=simulated_taus,
                    val_obs_stat=tau_obs,
                    pvalue=pvalue,
                    string_two_sided_test_result=mc_result,
                    alpha=alpha,
                    n_obs=len(df_obs_subset),
                    n_mc_sims=n_for_montecarlo_tau_test,
                    fig_maintitle=fig_main_title,
                    ax=axes[2],
                    fig=fig,
                    clearfigs=False,
                    f_savefig=None,
                    sim_type=sim_type,
                )
                fig.tight_layout()
                if fldr_plots is not None:
                    f_savefig = f"{fldr_plots}contours_{df_obs.columns[i]}_vs_{df_obs.columns[j]}.png"
                    plt.savefig(f_savefig, bbox_inches="tight")
                    plt.clf()
    return df_mc_results_combined


# ---- the eight units ----


@pair_side(pair="dependence-modelling.margin-comparison", side="pre_refactor")
def evaluate_copula_fit_based_on_comparing_simulated_marginals_with_obervations(
    df_obs, cop_fitted, n_samps, fldr_plots, alpha
):
    """Lines 38-57: the two-sample tests of each simulated margin against the observed one, repeated, and the figure of their p-values.

    The legacy stop inside the loop is passed; the rejection rate is reported with no null distribution and the
    observations are not resampled, as the code after the stop did.
    """
    n_vars = len(df_obs.columns)
    for col_iloc in range(n_vars):
        s_obs = df_obs.iloc[:, col_iloc]
        lst_results = []
        for samp_id in np.arange(n_samps):
            df_simulated_to_compare = simulate_from_copula(df_obs=df_obs, n=len(df_obs), cop_fitted=cop_fitted)
            s_sim = df_simulated_to_compare.iloc[:, col_iloc]
            df_results = legacy_perform_two_sample_tests(s_obs, s_sim, alpha=alpha)
            df_results["samp_id"] = samp_id
            lst_results.append(df_results)

        df_mc_results = pd.concat(lst_results).reset_index(drop=True)
        fig_title = (
            f"{s_obs.name}\n2-sample test results comparing observed and simulated data\n"
            f"n-per-sample: {len(df_obs)} | n samples: {n_samps}"
        )
        plot_pvalue_distributions(
            df_mc_results,
            alpha=alpha,
            fig_title=fig_title,
            fname_savefig=f"{fldr_plots}obs_vs_sim_2samp_test_results_{s_obs.name}.png",
        )


@pair_side(pair="dependence-modelling.empirical-joint-probability", side="pre_refactor")
def empirical_multivariate_cdf(df_samples):
    """Lines 58-71: for each sample, the share of samples at or below it in every variable, over the count plus one."""
    n_samples = len(df_samples)
    s_emp_cdf = pd.Series(index=df_samples.index).astype(float)
    for emp_cdf_index, sample_values in df_samples.iterrows():
        df_exceedance = df_samples <= sample_values
        n_all_lessthan_or_equal_to = df_exceedance.all(axis=1).sum()
        emp_cdf_val = n_all_lessthan_or_equal_to / (n_samples + 1)
        s_emp_cdf.loc[emp_cdf_index] = emp_cdf_val
    return s_emp_cdf


@pair_side(pair="dependence-modelling.cvm-distance", side="pre_refactor")
def compute_cvm_criterion(s_sample, s_fitted):
    """Lines 72-75: the sum of squared differences between two series of probabilities."""
    cvm_stat = ((s_sample - s_fitted) ** 2).sum()
    return cvm_stat


@pair_side(pair="dependence-modelling.monte-carlo-cvm-test", side="pre_refactor")
def compare_emp_cvm_criterion_to_dist_from_copula_sims(n_samps_for_dist, df_obs, cop_fitted, alpha):
    """Lines 76-96: the Monte Carlo test of the observed distance against the distances of samples from the copula.

    The legacy stop at the head is passed. The test is two-sided: a distance unusually small is rejected as well as
    one unusually large. Returns the result, the percentile of the observed distance, the observed distance and the
    simulated distances.
    """
    s_emp_cdf_obs = empirical_multivariate_cdf(df_obs)
    s_cop_cdf_obs = pd.Series(cop_fitted.cdf(df_obs, num_threads=DRAW_THREADS), index=df_obs.index)
    cvm_crit_obs = compute_cvm_criterion(s_emp_cdf_obs, s_cop_cdf_obs)
    s_cvm_crit_sim = pd.Series(index=np.arange(n_samps_for_dist))
    for sim_idx in np.arange(n_samps_for_dist):
        df_simulated = simulate_from_copula(df_obs=df_obs, n=len(df_obs), cop_fitted=cop_fitted)
        s_emp_cdf_sim = empirical_multivariate_cdf(df_simulated)
        s_cop_cdf_sim = pd.Series(cop_fitted.cdf(df_simulated, num_threads=DRAW_THREADS), index=df_simulated.index)
        cvm_crit_sim = compute_cvm_criterion(s_emp_cdf_sim, s_cop_cdf_sim)
        s_cvm_crit_sim.loc[sim_idx] = cvm_crit_sim
    pvalue = get_quantile_from_value(s_cvm_crit_sim, cvm_crit_obs)
    mc_result = "reject" if pvalue < alpha / 2 or pvalue > (1 - (alpha / 2)) else "fail to reject"
    return mc_result, pvalue, cvm_crit_obs, s_cvm_crit_sim


def create_vinecop_gof_plots(
    df_obs,
    cop_fitted,
    n_for_density_plot,
    n_for_marginal_cdf_comparison,
    n_for_montecarlo_tau_test,
    n_for_montecarlo_cvm_test,
    alpha,
    fldr_plots,
    event_key,
    clearfigs=True,
):
    """Lines 97-119: the figures that show a fit: the distance's distribution, each margin's tests and each pair's contours."""
    df_simulated = simulate_from_copula(df_obs=df_obs, n=n_for_density_plot, cop_fitted=cop_fitted)

    if n_for_montecarlo_cvm_test is not None:
        mc_result, pvalue, cvm_crit_obs, s_cvm_crit_sim = compare_emp_cvm_criterion_to_dist_from_copula_sims(
            n_samps_for_dist=n_for_montecarlo_cvm_test, df_obs=df_obs, cop_fitted=cop_fitted, alpha=alpha
        )
        varname_test = "CVM Statistic"
        f_savefig = f"{fldr_plots}{varname_test}_monte_carlo.png"
        plot_obs_vs_montecarlo_simulated_statstic(
            varname_test=varname_test,
            s_mc_simulated_stat=s_cvm_crit_sim,
            val_obs_stat=cvm_crit_obs,
            pvalue=pvalue,
            string_two_sided_test_result=mc_result,
            alpha=alpha,
            n_obs=len(df_obs),
            n_mc_sims=n_for_montecarlo_cvm_test,
            fig_maintitle=event_key,
            ax=None,
            fig=None,
            clearfigs=True,
            f_savefig=f_savefig,
        )

    evaluate_copula_fit_based_on_comparing_simulated_marginals_with_obervations(
        df_obs, cop_fitted=cop_fitted, n_samps=n_for_marginal_cdf_comparison, fldr_plots=fldr_plots, alpha=alpha
    )
    evaluate_copula_fit_based_on_comparing_kendalltaus_for_each_variable_pair(
        df_obs,
        alpha,
        n_for_montecarlo_tau_test,
        cop_fitted,
        df_simulated=df_simulated,
        plot=True,
        fldr_plots=fldr_plots,
        fig_main_title=event_key,
    )


@pair_side(pair="dependence-modelling.observed-cvm-distance", side="pre_refactor")
def compute_obs_cvm_stat(df_obs, vinecop):
    """Lines 120-127: the distance between a fitted copula's probabilities at the observations and their empirical ones."""
    s_emp_cdf_obs = empirical_multivariate_cdf(df_obs)
    s_cop_cdf_obs = pd.Series(vinecop.cdf(df_obs, num_threads=DRAW_THREADS), index=df_obs.index)
    cvm_crit_obs = compute_cvm_criterion(s_emp_cdf_obs, s_cop_cdf_obs)
    return cvm_crit_obs


def fit_control_sensitivity(
    dic_event_summaries, dir_vinecop, n_for_montecarlo_cvm_test=50, n_for_montecarlo_tau_test=200
):
    """Lines 128-240: fit a vine under every combination of the controls, test each fit, save its figure, and write the table of results.

    Only the event types the legacy cell had not yet done are run: it skips three by name. The legacy stop at the head
    of the Monte Carlo test is passed, so the result column holds the two-sided result. The sample counts of the two
    Monte Carlo tests are the legacy cell's, kept as the defaults.
    """
    lst_selection_criterion = ["loglik", "aic", "bic"]
    lst_parametric_method = ["mle", "itau"]
    lst_tree_criterion = ["tau", "hoeffd", "rho", "mcor"]
    lst_select_trunc_lvl = [True, False]
    alpha = 0.05

    for key in dic_event_summaries:
        if key == "surge_events":
            continue  # done
        if key == "rain_events":
            continue  # done
        if key == "compound_events":  # legacy event-table key (DQ-1)
            continue  # done
        fldr_cntrl_sensitivity = dir_vinecop + f"plots_{key}_control_testing/"
        with contextlib.suppress(OSError):
            shutil.rmtree(fldr_cntrl_sensitivity)
        Path(fldr_cntrl_sensitivity).mkdir(parents=True, exist_ok=True)
        df_obs = format_fitted_cdf_values_for_fitting_copula(event_type_key=key)

        combinations = list(
            itertools.product(lst_selection_criterion, lst_parametric_method, lst_tree_criterion, lst_select_trunc_lvl)
        )

        df_controls = pd.DataFrame(
            combinations, columns=["selection_criterion", "parametric_method", "tree_criterion", "select_trunc_lvl"]
        )

        dic_simulated_cvms = {"control_set_index": [], "simulated_cvm_stats": []}
        df_results = pd.DataFrame(
            index=df_controls.index,
            columns=[
                "pvalue",
                "result",
                "cvm_obs",
                "nsims",
                "cvm_sims_lower_bound",
                "cvm_sims_upper_bound",
                "cvm_sims_median",
                "f_vinecop_params",
                "cvm_obs_before_exporting",
                "cvm_obs_after_loading_from_json",
                "problems",
            ],
        )
        for cntrl_set_idx, row_cntrl in df_controls.iterrows():
            fitcontrols = pv.FitControlsVinecop()
            fitcontrols.selection_criterion = row_cntrl["selection_criterion"]
            fitcontrols.parametric_method = row_cntrl["parametric_method"]
            fitcontrols.threshold = 0.01
            fitcontrols.tree_criterion = row_cntrl["tree_criterion"]
            fitcontrols.select_trunc_lvl = row_cntrl["select_trunc_lvl"]
            try:
                vinecop = pv.Vinecop(data=df_obs, controls=fitcontrols)
                vinecop.select(data=df_obs, controls=fitcontrols)
            except Exception as e:  # the legacy cell records any failure of a setting and goes on
                df_results.loc[cntrl_set_idx, "problems"] = e
                continue
            txt_test_id = ""
            txt_for_fname_fig = ""
            for control_var, control_val in row_cntrl.items():
                txt_test_id += f"{control_var}: {control_val!s} |"
                txt_for_fname_fig += f"{control_val!s}_"
            txt_test_id += f"trunc_lvl: {vinecop.trunc_lvl}"
            varname_test = "CVM_stat"
            df_results.loc[cntrl_set_idx, "f_vinecop_params"] = (
                f"{fldr_cntrl_sensitivity}cntrl_idx{cntrl_set_idx}_vinecop_params_{txt_for_fname_fig}"
                f"{vinecop.trunc_lvl}.json"
            )
            vinecop.to_json(df_results.loc[cntrl_set_idx, "f_vinecop_params"])
            cvm_crit_obs = compute_obs_cvm_stat(df_obs, vinecop)
            df_results.loc[cntrl_set_idx, "cvm_obs_before_exporting"] = cvm_crit_obs
            vinecop = pv.Vinecop(df_results.loc[cntrl_set_idx, "f_vinecop_params"])
            cvm_crit_obs_after_reloading_from_json = compute_obs_cvm_stat(df_obs, vinecop)
            df_results.loc[cntrl_set_idx, "cvm_obs_after_loading_from_json"] = cvm_crit_obs_after_reloading_from_json
            if not np.isclose(cvm_crit_obs_after_reloading_from_json, cvm_crit_obs, atol=1e-2):
                print(
                    "WARNING: FOR SOME REASON THE COPULA IS REPORTING DIFFERENT CDF VALUES AFTER RE-LOADING FROM JSON"
                )
            mc_result, pvalue, cvm_crit_obs, s_cvm_crit_sim = compare_emp_cvm_criterion_to_dist_from_copula_sims(
                n_for_montecarlo_cvm_test, df_obs, vinecop, alpha
            )
            df_kendalltau_fits = evaluate_copula_fit_based_on_comparing_kendalltaus_for_each_variable_pair(
                df_obs, alpha, n_for_montecarlo_tau_test, cop_fitted=vinecop, plot=False
            )
            for _tau_idx, tau_row in df_kendalltau_fits.iterrows():
                colname = f"{tau_row.var1}_vs_{tau_row.var2}_kendall_tau_pvalue"
                val = tau_row.mc_pvalue
                df_results.loc[cntrl_set_idx, colname] = val
                colname = f"{tau_row.var1}_vs_{tau_row.var2}_kendall_tau_mc_result"
                val = tau_row.mc_result
                df_results.loc[cntrl_set_idx, colname] = val

            dic_simulated_cvms["control_set_index"].append(cntrl_set_idx)
            dic_simulated_cvms["simulated_cvm_stats"].append(s_cvm_crit_sim)
            df_results.loc[cntrl_set_idx, "pvalue"] = pvalue
            df_results.loc[cntrl_set_idx, "result"] = mc_result
            df_results.loc[cntrl_set_idx, "cvm_obs"] = cvm_crit_obs
            df_results.loc[cntrl_set_idx, "nsims"] = n_for_montecarlo_cvm_test
            df_results.loc[cntrl_set_idx, "cvm_sims_lower_bound"] = s_cvm_crit_sim.quantile(alpha / 2)
            df_results.loc[cntrl_set_idx, "cvm_sims_upper_bound"] = s_cvm_crit_sim.quantile(1 - alpha / 2)
            df_results.loc[cntrl_set_idx, "cvm_sims_median"] = s_cvm_crit_sim.quantile(0.5)
            df_results.loc[cntrl_set_idx, "trunc_lvl"] = vinecop.trunc_lvl

            f_savefig = (
                f"{fldr_cntrl_sensitivity}cntrl_idx{cntrl_set_idx}_{mc_result}_p{pvalue:.2f}_{txt_for_fname_fig}"
                f"{vinecop.trunc_lvl}.png"
            )

            fig_maintitle = f"({key})\n{txt_test_id}"
            plot_obs_vs_montecarlo_simulated_statstic(
                varname_test=varname_test,
                s_mc_simulated_stat=s_cvm_crit_sim,
                val_obs_stat=cvm_crit_obs,
                pvalue=pvalue,
                string_two_sided_test_result=mc_result,
                alpha=alpha,
                n_obs=len(df_obs),
                n_mc_sims=n_for_montecarlo_cvm_test,
                fig_maintitle=fig_maintitle,
                ax=None,
                clearfigs=True,
                f_savefig=f_savefig,
            )

        df_controls_and_results = df_results.join(df_controls).sort_values("pvalue")
        df_controls_and_results.index.name = "control_idx"

        df_controls_and_results.to_csv(f"{fldr_cntrl_sensitivity}copula_fit_sensitivity_analysis_results.csv")


def plot_final_fits(
    dic_event_summaries,
    dir_vinecop,
    control_idx,
    n_for_density_plot=1000,
    n_for_marginal_cdf_comparison=1000,
    n_for_montecarlo_cvm_test=500,
    n_for_montecarlo_tau_test=500,
):
    """Lines 297-328: for each event type not yet done, copy the chosen fit to the main folder and draw the figures that show it.

    The sample counts are the legacy cell's, kept as the defaults.
    """
    alpha = 0.05
    for key in dic_event_summaries:
        fldr_cntrl_sensitivity = dir_vinecop + f"plots_{key}_control_testing/"
        if key in ("surge_events", "rain_events", "compound_events"):  # legacy event-table keys (DQ-1)
            continue  # done
        df_controls_and_results = pd.read_csv(
            f"{fldr_cntrl_sensitivity}copula_fit_sensitivity_analysis_results.csv", index_col="control_idx"
        )
        fldr_plots = dir_vinecop + f"plots_{key}/"
        with contextlib.suppress(OSError):
            shutil.rmtree(fldr_plots)
        Path(fldr_plots).mkdir(parents=True, exist_ok=True)
        df_obs = format_fitted_cdf_values_for_fitting_copula(event_type_key=key)
        cop_json = f"{dir_vinecop}vinecop_params_{key}.json"
        shutil.copy(df_controls_and_results.loc[control_idx, "f_vinecop_params"], cop_json)
        vinecop = pv.Vinecop(cop_json)
        print(f"Plotting copula fits for {key}")
        create_vinecop_gof_plots(
            df_obs=df_obs,
            cop_fitted=vinecop,
            n_for_density_plot=n_for_density_plot,
            n_for_marginal_cdf_comparison=n_for_marginal_cdf_comparison,
            n_for_montecarlo_tau_test=n_for_montecarlo_tau_test,
            n_for_montecarlo_cvm_test=n_for_montecarlo_cvm_test,
            alpha=alpha,
            fldr_plots=fldr_plots,
            event_key=key,
        )


# ---- the current sides, in the call shape of the legacy function each replaces ----


@pair_side(pair="dependence-modelling.empirical-joint-probability", side="current")
def empirical_joint_probability(df_samples):
    """The share of samples at or below each sample in every variable, over the count plus one, as a series on the samples' index."""
    return pd.Series(cvm.empirical_joint_cdf(df_samples.to_numpy(dtype=float)), index=df_samples.index)


@pair_side(pair="dependence-modelling.cvm-distance", side="current")
def cvm_distance(s_sample, s_fitted):
    """The sum of squared differences between two series of probabilities."""
    return cvm.cvm_statistic(s_sample, s_fitted)


@pair_side(pair="dependence-modelling.observed-cvm-distance", side="current")
def observed_cvm_distance(df_obs, vinecop, generator):
    """The distance between a fitted copula's probabilities at the observations and their empirical ones.

    The copula's probabilities are evaluated with the integration points of the current test, one seed taken from the
    run's generator, and one thread.
    """
    table = df_obs.to_numpy(dtype=float)
    fitted = vinecop.cdf(table, N=cvm.CDF_POINTS, seeds=vine_seeds(generator), num_threads=cvm.DRAW_THREADS)
    return cvm.cvm_statistic(cvm.empirical_joint_cdf(table), fitted)


@pair_side(pair="dependence-modelling.monte-carlo-cvm-test", side="current")
def monte_carlo_cvm_test(artifact, table, route, replicates, alpha, generator):
    """The one-sided Cramér-von Mises test of a fitted model against its table, calibrated by a refitting bootstrap."""
    return cvm.cvm_test(artifact, table, route, replicates, alpha, generator)


@pair_side(pair="dependence-modelling.margin-comparison", side="current")
def margin_comparison(artifact, table, route, n_samples, n_null, alpha, generator):
    """The per-margin screen of a fitted model against its table, with a null distribution of each rejection rate."""
    return cvm.margin_screen(artifact, table, route, n_samples, n_null, alpha, generator)
