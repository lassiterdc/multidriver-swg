"""The pairwise rank-correlation comparison of a source's simulated events with its observed ones, and its figures.

For one source of events, the comparison tests every pair of statistics: the observed Kendall's tau of the pair against the
tau of tables the simulated events resample into (`shared_tests.pairwise_tau_test` with `bootstrap_draw`), and it hands
one figure for each pair to the caller's save. `pairwise_realspace_comparison` does both and returns the test's results.

Each figure is handed to the caller's save as `save(figure, name)` with the name `contours_{first}_vs_{second}` and no
directory, so the module chooses no path and the caller chooses the destination.

THE FIGURE of a pair has three panels under a title naming the pair. The first draws the density of the observed pair as
filled contours with the observations over it, the second the density of the simulated pair on the same scale, and each
panel's title states the number of events and the tau of its data. The third is the histogram of the taus the resampled
tables gave, with the region where the test rejects shaded, the observed tau as a dashed line and its percentile written
beside it. The two density panels share one colour scale, whose top is the 98th percentile of the density values of every pair of
the source, so figures of different pairs of one source can be read against each other.

A figure is built without the plotting library's global state: it is a `matplotlib.figure.Figure` made here and handed
to the caller's save.

Not established: that a figure is readable at any size of table; the contours need at least three observations of a pair
that are not on a line, which the density estimate refuses otherwise.
"""

from __future__ import annotations

import itertools
import textwrap
from collections.abc import Callable

import numpy as np
import pandas as pd
from matplotlib import patches as mpatches
from matplotlib.figure import Figure
from matplotlib.lines import Line2D
from scipy import stats

from multidriver_swg.generator_validation.routes import ValidationRoutes, resolve_routes
from multidriver_swg.generator_validation.shared_tests import TauTestResult, bootstrap_draw, pairwise_tau_test

STATISTIC_NAME = "Kendall Tau"
COLOUR_SCALE_PERCENTILE = 98
CONTOUR_LEVELS = 20
GRID_POINTS = 100
HISTOGRAM_BINS = 30
PANELS = 3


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


def _histogram_panel(
    axis,
    result: TauTestResult,
    alpha: float,
    observations: int,
    samples: int,
    title: str,
    draw_kind: str = "bootstrap",
) -> None:
    """The third panel: the histogram of resampled taus, the rejection regions, the observed tau and its percentile.

    `draw_kind` names the draw the histogram charts: `monte_carlo` for a fitted-copula draw, `bootstrap` for a
    resample. The title states the matching legacy wording.
    """
    if draw_kind not in ("monte_carlo", "bootstrap"):
        raise ValueError(f"draw_kind is {draw_kind!r}: use 'monte_carlo' or 'bootstrap'")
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
    if draw_kind == "monte_carlo":
        source = f"{samples} {observations}-sample Monte-Carlo Simulations"
    else:
        source = f"{samples} n={observations} bootstrapped samples"
    axis.set_title(
        f"{heading}\n{STATISTIC_NAME} Distribution from\n{source}\n{result.result} at significance = {alpha}",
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
    draw_kind: str = "bootstrap",
) -> Figure:
    """The three-panel figure of the pair `result` tests, for `observed` and `simulated` events and a shared colour scale.

    `draw_kind` is handed to the histogram panel: `monte_carlo` for a fitted-copula draw, `bootstrap` for a resample.
    """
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
    _histogram_panel(axes[2], result, alpha, len(subset), samples, title, draw_kind=draw_kind)
    figure.tight_layout()
    return figure


def pairwise_realspace_comparison(
    observed: pd.DataFrame,
    simulated: pd.DataFrame,
    *,
    generator: np.random.Generator,
    alpha: float,
    samples: int,
    title: str,
    routes: ValidationRoutes | None = None,
    save: Callable[[Figure, str], None],
) -> tuple[TauTestResult, ...]:
    """Test every pair of `observed`'s statistics against `simulated` and hand each pair's figure to `save`.

    `observed` and `simulated` hold the same statistic columns. Each figure is handed to `save(figure, name)` in the
    order of the pairs, with the name `contours_{first}_vs_{second}` and no directory, so the caller chooses the
    destination. `routes` is the caller's resolved `ValidationRoutes` record and is passed to `pairwise_tau_test`;
    since the tau statistic requires an explicit selection, omitting it is refused before any draw. Returns the results
    `pairwise_tau_test` gave, one per pair.
    """
    if list(observed.columns) != list(simulated.columns):
        raise ValueError(
            f"the observed events hold the statistics {list(observed.columns)} and the simulated ones "
            f"{list(simulated.columns)}: a pair is tested on the same two columns of both"
        )
    if routes is None:
        resolve_routes()
    results = pairwise_tau_test(observed, bootstrap_draw(simulated), samples, alpha, generator, routes=routes)
    colour_top = colour_scale_top(observed, simulated)
    for result in results:
        figure = pair_figure(
            observed,
            simulated,
            result,
            alpha=alpha,
            samples=samples,
            title=title,
            colour_top=colour_top,
            draw_kind="bootstrap",
        )
        first, second = result.columns
        save(figure, f"contours_{first}_vs_{second}")
    return results


__all__ = [
    "colour_scale_top",
    "pair_figure",
    "pairwise_realspace_comparison",
]
