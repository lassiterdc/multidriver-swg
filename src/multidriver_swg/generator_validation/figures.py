"""The pairwise rank-correlation comparison of a source's simulated events with its observed ones, and the figures it saves.

For one source of events, the comparison tests every pair of statistics: the observed Kendall's tau of the pair against the
tau of tables the simulated events resample into (`shared_tests.pairwise_tau_test` with `bootstrap_draw`), and it
saves one figure for each pair into a folder of the source's own. `pairwise_realspace_comparison` does both and returns
the test's results.

THE FOLDER of a source is `{plot_directory}pairwise_realspace_comp_{source}/`, created with its parents and without
complaint when it exists. A figure is saved as `{folder}contours_{first}_vs_{second}.png` with a tight bounding box.

THE FIGURE of a pair has three panels under a title naming the pair. The first draws the density of the observed pair as
filled contours with the observations over it, the second the density of the simulated pair on the same scale, and each
panel's title states the number of events and the tau of its data. The third is the histogram of the taus the resampled
tables gave, with the region where the test rejects shaded, the observed tau as a dashed line and its percentile written
beside it. The two density panels share one colour scale, whose top is the 98th percentile of the density values of every pair of
the source, so figures of different pairs of one source can be read against each other.

A figure is built without the plotting library's global state: it is a `matplotlib.figure.Figure` made here and saved
through the caller's `save`, which defaults to the figure's own `savefig`. `make_directory` makes a folder from its path
and defaults to `pathlib.Path`; a caller that must write nothing passes a stand-in for either.

Not established: that a figure is readable at any size of table; the contours need at least three observations of a pair
that are not on a line, which the density estimate refuses otherwise.
"""

from __future__ import annotations

import itertools
import textwrap
from collections.abc import Callable
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd
from matplotlib import patches as mpatches
from matplotlib.figure import Figure
from matplotlib.lines import Line2D
from scipy import stats

from multidriver_swg.generator_validation.shared_tests import TauTestResult, bootstrap_draw, pairwise_tau_test

FOLDER_NAME = "pairwise_realspace_comp_{source}/"
FOLDER_OPTIONS = {"parents": True, "exist_ok": True}
SAVE_OPTIONS = {"bbox_inches": "tight"}
STATISTIC_NAME = "Kendall Tau"
COLOUR_SCALE_PERCENTILE = 98
CONTOUR_LEVELS = 20
GRID_POINTS = 100
HISTOGRAM_BINS = 30
PANELS = 3


def pairwise_folder(plot_directory: str, source: str) -> str:
    """The folder `source`'s figures are saved in, under `plot_directory` (which ends in its separator)."""
    return f"{plot_directory}{FOLDER_NAME.format(source=source)}"


def figure_path(folder: str, first: str, second: str) -> str:
    """The file the figure of the pair `first`, `second` is saved to."""
    return f"{folder}contours_{first}_vs_{second}.png"


def _pair_density(observed: pd.DataFrame, simulated: pd.DataFrame, first: str, second: str):
    """The grid both densities of a pair are evaluated on, the two densities, and the observed events of the pair."""
    subset = observed[[first, second]].dropna()
    obs_x, obs_y = subset[first], subset[second]
    sim_x, sim_y = simulated[first], simulated[second]
    x_min, x_max = min(obs_x.min(), sim_x.min()), max(obs_x.max(), sim_x.max())
    y_min, y_max = min(obs_y.min(), sim_y.min()), max(obs_y.max(), sim_y.max())
    x_grid, y_grid = np.meshgrid(np.linspace(x_min, x_max, GRID_POINTS), np.linspace(y_min, y_max, GRID_POINTS))
    coordinates = np.vstack([x_grid.ravel(), y_grid.ravel()])
    z_obs = stats.gaussian_kde(np.vstack([obs_x, obs_y]))(coordinates).reshape(x_grid.shape)
    z_sim = stats.gaussian_kde(np.vstack([sim_x, sim_y]))(coordinates).reshape(x_grid.shape)
    return x_grid, y_grid, z_obs, z_sim, subset, (x_min, x_max, y_min, y_max)


def colour_scale_top(observed: pd.DataFrame, simulated: pd.DataFrame) -> float:
    """The top of the shared density colour scale: the 98th percentile of every density value of every pair, to 2 places."""
    values: list[np.ndarray] = []
    for first, second in itertools.combinations(observed.columns, 2):
        _, _, z_obs, z_sim, _, _ = _pair_density(observed, simulated, first, second)
        values.extend([z_obs.ravel(), z_sim.ravel()])
    return round(float(np.percentile(np.concatenate(values), COLOUR_SCALE_PERCENTILE)), 2)


def _ordinal_suffix(percentile: float) -> str:
    """The ending of a percentile written as a number: 1st, 2nd, 3rd, and th otherwise (so 11th, 12th and 13th)."""
    rounded = round(percentile, 0)
    remainder = rounded % 10
    if remainder == 1:
        return "st"
    if remainder == 2:
        return "nd"
    if rounded == 12:
        return "th"
    if remainder == 3:
        return "rd"
    return "th"


def _histogram_panel(axis, result: TauTestResult, alpha: float, observations: int, samples: int, title: str) -> None:
    """The third panel: the histogram of resampled taus, the rejection regions, the observed tau and its percentile."""
    taus = result.simulated_taus
    observed_tau = result.observed_tau
    axis.hist(taus, bins=HISTOGRAM_BINS)
    axis.set_ylabel("Count")
    axis.set_xlabel(STATISTIC_NAME)
    lower, upper = taus.quantile(alpha / 2), taus.quantile(1 - alpha / 2)
    axis.axvspan(-9999, lower, color="red", alpha=alpha)
    axis.axvspan(upper, 9999, color="red", alpha=alpha)
    axis.axvspan(lower, upper, color="green", alpha=alpha)
    axis.set_xlim((taus.min(), taus.max()))
    axis.axvline(x=observed_tau, color="blue", linestyle="--")
    heading = textwrap.fill(title, width=80)
    axis.set_title(
        f"{heading}\n{STATISTIC_NAME} Distribution from\n{samples} n={observations} bootstrapped samples\n"
        f"{result.result} at significance = {alpha}",
        fontsize=12,
    )
    percentile = result.p_value * 100
    axis.text(
        observed_tau + 0.01,
        axis.get_ylim()[1] * 0.88,
        f"({percentile:.0f}{_ordinal_suffix(percentile)}\npercentile)",
        color="blue",
    )
    axis.legend(
        handles=[
            mpatches.Patch(color="red", alpha=alpha, label="Reject"),
            mpatches.Patch(color="green", alpha=alpha, label="Fail to\nReject"),
            Line2D([0], [0], color="blue", linestyle="--", label=f"Observed\n{STATISTIC_NAME}"),
        ],
        loc="best",
    )


def pair_figure(
    observed: pd.DataFrame,
    simulated: pd.DataFrame,
    result: TauTestResult,
    *,
    alpha: float,
    samples: int,
    title: str,
    colour_top: float,
) -> Figure:
    """The three-panel figure of the pair `result` tests, for `observed` and `simulated` events and a shared colour scale."""
    first, second = result.columns
    x_grid, y_grid, z_obs, z_sim, subset, (x_min, x_max, y_min, y_max) = _pair_density(
        observed, simulated, first, second
    )
    obs_x, obs_y = subset[first], subset[second]
    tau_sim = stats.kendalltau(simulated[first], simulated[second]).statistic
    x_limits, y_limits = (min(x_min, 0), max(x_max, 1)), (min(y_min, 0), max(y_max, 1))
    levels = np.linspace(0, colour_top, CONTOUR_LEVELS)
    figure = Figure(figsize=(6 * PANELS, 6))
    axes = figure.subplots(1, PANELS)
    figure.suptitle(f"{title}\n[{first}] vs. [{second}]", fontsize=16)
    contour_obs = axes[0].contourf(
        x_grid, y_grid, z_obs, cmap="Blues", levels=levels, vmin=0, vmax=colour_top, extend="both"
    )
    figure.colorbar(contour_obs, ax=axes[0])
    axes[0].scatter(obs_x, obs_y, facecolors="none", edgecolors="black")
    axes[0].set_xlim(x_limits)
    axes[0].set_ylim(y_limits)
    axes[0].set_title(f"Observed Data (n={len(subset)})\nKendall's Tau: {result.observed_tau:.2f}")
    contour_sim = axes[1].contourf(
        x_grid, y_grid, z_sim, cmap="Blues", levels=levels, vmin=0, vmax=colour_top, extend="both"
    )
    figure.colorbar(contour_sim, ax=axes[1])
    axes[1].set_xlim(x_limits)
    axes[1].set_ylim(y_limits)
    axes[1].set_title(f"Simulated Data (n={len(simulated)})\nKendall's Tau: {tau_sim:.2f}")
    _histogram_panel(axes[2], result, alpha, len(subset), samples, title)
    figure.tight_layout()
    return figure


def _default_save(figure: Figure, path: str, **options: Any) -> None:
    figure.savefig(path, **options)


def pairwise_realspace_comparison(
    observed: pd.DataFrame,
    simulated: pd.DataFrame,
    *,
    source: str,
    plot_directory: str,
    generator: np.random.Generator,
    alpha: float,
    samples: int,
    title: str,
    make_directory: Callable[[str], Any] = Path,
    save: Callable[..., None] = _default_save,
) -> tuple[TauTestResult, ...]:
    """Test every pair of `observed`'s statistics against `simulated`, saving each pair's figure into `source`'s folder.

    `observed` and `simulated` hold the same statistic columns. The folder is made with `make_directory(folder).mkdir(**FOLDER_OPTIONS)`
    before the test runs, and each figure is handed to `save(figure, path, **SAVE_OPTIONS)` in the order of the pairs.
    Returns the results `pairwise_tau_test` gave, one per pair.
    """
    if list(observed.columns) != list(simulated.columns):
        raise ValueError(
            f"the observed events hold the statistics {list(observed.columns)} and the simulated ones "
            f"{list(simulated.columns)}: a pair is tested on the same two columns of both"
        )
    folder = pairwise_folder(plot_directory, source)
    make_directory(folder).mkdir(**FOLDER_OPTIONS)
    results = pairwise_tau_test(observed, bootstrap_draw(simulated), samples, alpha, generator)
    colour_top = colour_scale_top(observed, simulated)
    for result in results:
        figure = pair_figure(
            observed, simulated, result, alpha=alpha, samples=samples, title=title, colour_top=colour_top
        )
        save(figure, figure_path(folder, *result.columns), **SAVE_OPTIONS)
    return results


__all__ = [
    "FOLDER_OPTIONS",
    "SAVE_OPTIONS",
    "colour_scale_top",
    "figure_path",
    "pair_figure",
    "pairwise_folder",
    "pairwise_realspace_comparison",
]
