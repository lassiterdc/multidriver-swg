"""The legacy cell that compares each simulated statistic with its observed one, reproduced as the pre-refactor side.

The cell is lines 597-626 of the legacy simulation script. For each copula source of the simulated table it keeps the
statistics that source's rows all hold and, for each, calls `compare_2_distributions` of `_utils.py` (lines 991-1055):
1000 bootstrap resamples of both samples run through the legacy battery of two-sample tests, a figure of the
bootstrapped p-values, and a histogram of the full samples with the full-sample tests written under it. The function
here reproduces that cell and the two functions it calls, with the legacy seven-test battery taken from its own
pre-refactor side.

WHAT RUNS ON GLOBAL STATE. The legacy resamples with pandas `sample` and names no seed, so it draws from numpy's
global random state and two runs of one record differ. That is kept: this is the side a run selects to reproduce the
legacy cell, and the current side draws from the caller's generator instead.

WHAT DOES NOT RUN. The legacy code draws its histograms and kernel density lines with seaborn, which this package does
not declare as a dependency. The histograms are drawn with matplotlib's own, and the density line is computed the way
seaborn computes it for one sample: a Gaussian kernel density with Scott's bandwidth, evaluated on 200 points from
three bandwidths below the smallest value to three above the largest. The equivalence test compares the figures this
produces with the figures of the legacy text run on seaborn, so the substitution is held to the legacy figure's bars,
lines, texts, labels and limits.
"""

from __future__ import annotations

from pathlib import Path

import matplotlib.pyplot as plt
import numpy as np
import pandas as pd
from matplotlib import patches as mpatches
from scipy import stats

from multidriver_swg.generator_validation.shared_tests import (
    legacy_perform_two_sample_tests as perform_two_sample_tests,
)
from multidriver_swg.pairs import pair_side

# The columns of the simulated table that are tags of the event and not statistics to compare; the combined event's
# legacy column name is the one the legacy tables carry (DQ-1).
TAG_COLUMNS = ("rain_event", "surge_event", "compound_event", "copula_source")


def _density_line(values):
    """The grid and the kernel density of one sample, as a kernel density plot of one sample draws them."""
    data = np.asarray(values, dtype=float)
    kde = stats.gaussian_kde(data)
    bandwidth = np.sqrt(kde.covariance.squeeze())
    grid = np.linspace(data.min() - bandwidth * 3, data.max() + bandwidth * 3, 200)
    return grid, kde(grid)


def plot_pvalue_distributions(df_mc_results, alpha, fname_savefig=None, fig_title=None):
    """The legacy figure of one histogram of bootstrapped p-values per test, the rejection rate in each title."""
    unique_tests = df_mc_results["Test"].unique()

    n_tests = len(unique_tests)
    rows = 2
    cols = (n_tests + 1) // 2
    fig, axes = plt.subplots(rows, cols, figsize=(15, 8))

    axes = axes.flatten()

    bin_edges = np.linspace(0, 1, 21)

    for test_idx, test_name in enumerate(unique_tests):
        ax = axes[test_idx]

        test_data = df_mc_results[df_mc_results["Test"] == test_name]

        n_rejected = len(test_data[test_data["p-value"] < alpha])
        rejection_rate = n_rejected / len(test_data) * 100

        ax.hist(test_data["p-value"], bins=bin_edges)

        ax.axvspan(0, alpha, color="red", alpha=0.2)
        ax.axvspan(alpha, 1, color="green", alpha=0.2)

        ax.set_title(f"{test_name}\n{rejection_rate:.2f}% rejected", fontsize=12, pad=20)
        ax.set_xlabel("p-value")
        ax.set_ylabel("Frequency")

        ax.set_xlim(0, 1)

        if test_name == "Anderson-Darling":
            ax.set_xlim(0, 0.25)

    for unused_idx in range(test_idx + 1, len(axes)):
        fig.delaxes(axes[unused_idx])

    red_patch = mpatches.Patch(color="red", alpha=0.2, label="Reject")
    green_patch = mpatches.Patch(color="green", alpha=0.2, label="Fail to Reject")

    axes[0].legend(handles=[red_patch, green_patch], loc="upper left")

    if fig_title is not None:
        fig.suptitle(fig_title, fontsize=16)
    plt.tight_layout()
    if fname_savefig is not None:
        plt.savefig(fname_savefig)
        plt.clf()
    else:
        plt.show()


def compare_2_distributions(
    s_dataset1,
    s_dataset2,
    dataset_name,
    n_bootstrap,
    n_per_sample,
    alpha,
    bins=30,
    include_kde=True,
    dir_savefig=None,
    figtitle_supplementary_text=None,
    fig_fname_prefix=None,
    do_bootstrapping=True,
    plot_hist=True,
):
    """The legacy comparison of two samples: bootstrapped two-sample tests and a figure of their p-values, then a histogram."""
    if (s_dataset1.name is not None) and (s_dataset2.name is not None):
        txt_data_desc = f"{s_dataset1.name} vs. {s_dataset2.name}"
    else:
        txt_data_desc = ""
    fig_title = f"{dataset_name}\n2-sample test results {txt_data_desc}\nn-per-sample: {n_per_sample} | n samples: {n_bootstrap}"
    if figtitle_supplementary_text is not None:
        fig_title += f"\n{figtitle_supplementary_text}"
    if fig_fname_prefix is None:
        fig_fname_prefix = ""
    if dir_savefig is not None:
        Path(dir_savefig).mkdir(parents=True, exist_ok=True)
        fname_savefig = f"{dir_savefig}{txt_data_desc}_{dataset_name}_{fig_fname_prefix}.png"
    else:
        fname_savefig = None
    if do_bootstrapping:
        lst_results = []
        for samp_id in np.arange(n_bootstrap):
            df_results = perform_two_sample_tests(
                s_dataset1.sample(n=n_per_sample, replace=True, random_state=None),
                s_dataset2.sample(n=n_per_sample, replace=True, random_state=None),
                alpha=alpha,
            )
            df_results["samp_id"] = samp_id
            lst_results.append(df_results)
        df_mc_results = pd.concat(lst_results).reset_index(drop=True)
        plot_pvalue_distributions(df_mc_results, alpha=alpha, fig_title=fig_title, fname_savefig=fname_savefig)
    if plot_hist:
        fig, ax = plt.subplots(dpi=250, figsize=(7, 7))
        rwidth_value = 0.8
        align = "left"
        if isinstance(bins, int):
            min_val = min(s_dataset1.min(), s_dataset2.min())
            max_val = max(s_dataset1.max(), s_dataset2.max())
            bin_edges = np.linspace(min_val, max_val, bins + 1)
        else:
            bin_edges = bins
        ax.hist(
            s_dataset1,
            bins=bin_edges,
            color="blue",
            alpha=0.3,
            label=s_dataset1.name,
            density=True,
            align=align,
            rwidth=rwidth_value,
        )
        ax.hist(
            s_dataset2,
            bins=bin_edges,
            color="green",
            alpha=0.3,
            label=s_dataset2.name,
            density=True,
            align=align,
            rwidth=rwidth_value,
        )
        if include_kde:
            grid, density = _density_line(s_dataset1)
            ax.plot(grid, density, color="blue", label=s_dataset1.name)
            grid, density = _density_line(s_dataset2)
            ax.plot(grid, density, color="green", label=s_dataset2.name)
        df_results = perform_two_sample_tests(s_dataset1, s_dataset2, alpha=alpha)
        txt = ""
        for _result_idx, result_row in df_results.iterrows():
            txt += f"{result_row['Test']}: {result_row['p-value']:.2f} ({result_row['Conclusion']})\n"
        ax.text(0.2, -0.3, txt, ha="left", va="center", transform=ax.transAxes, fontsize=8)
        ax.set_title(f"{dataset_name} {figtitle_supplementary_text}")
        ax.set_xlabel(dataset_name, fontsize=12)
        ax.set_ylabel("Density", fontsize=12)
        ax.legend()
        fig.suptitle(f"{txt_data_desc}", fontsize=16)
        fig.tight_layout()
        if dir_savefig is not None:
            fname_savefig = f"{dir_savefig}{dataset_name}_{fig_fname_prefix}{txt_data_desc}_histogram.png"
            plt.savefig(f"{fname_savefig}")
            plt.clf()
        else:
            fname_savefig = None
            plt.show()


@pair_side(pair="dependence-modelling.source-comparison", side="pre_refactor")
def compare_sources_legacy(df_simulated_realspace, dic_event_summaries, dir_plot):
    """The legacy cell: compare each statistic of each copula source with its observed one, saving the legacy figures.

    `df_simulated_realspace` holds the simulated events with their `copula_source`; `dic_event_summaries` maps each source
    to the table of its observed event statistics; `dir_plot` is the folder the figures are saved under. Returns the
    simulated table of each source, with the columns all of its rows hold, as the legacy cell kept them.
    """
    dic_simulations = {}
    for event_type in df_simulated_realspace.copula_source.unique():
        df_simulated_realspace_subset = df_simulated_realspace[df_simulated_realspace["copula_source"] == event_type]
        df_simulated_realspace_overlapping_vars = df_simulated_realspace_subset.dropna(axis=1)
        dic_simulations[event_type] = df_simulated_realspace_overlapping_vars.reset_index(drop=True)
        df_event_summaries = dic_event_summaries[event_type]
        lst_vars_in_common = []
        for var in df_simulated_realspace_overlapping_vars.columns:
            if var not in TAG_COLUMNS:
                lst_vars_in_common.append(var)

        alpha = 0.05
        n_bootstrap = 1000
        dir_savefig = dir_plot + f"sim_vs_obs_{event_type}/"
        figtitle_supplementary_text = ""
        fig_fname_prefix = f"{event_type}_comparison_"
        cols_to_compare = lst_vars_in_common
        for dataset in cols_to_compare:
            s_dataset1 = df_event_summaries[dataset].dropna()
            s_dataset1.name = "observed"
            s_dataset2 = df_simulated_realspace_overlapping_vars[dataset]
            s_dataset2.name = "simulated"
            n_per_sample = len(s_dataset1)
            compare_2_distributions(
                s_dataset1,
                s_dataset2,
                dataset,
                n_bootstrap,
                n_per_sample,
                alpha,
                bins=30,
                include_kde=True,
                dir_savefig=dir_savefig,
                figtitle_supplementary_text=figtitle_supplementary_text,
                fig_fname_prefix=fig_fname_prefix,
            )
    return dic_simulations
