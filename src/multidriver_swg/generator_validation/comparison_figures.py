"""The comparison figures of `_b7.1:117-312`, drawn from the comparison cells' values and handed to the caller's save.

Two chart families are translated from the legacy validation script. For each published event class, one figure
compares the observed and simulated values of every modelled statistic of that class: a panel per statistic draws the
two density histograms on common bin edges over their pooled range and the two Gaussian KDE curves on one grid. For
each pair of modelled statistics of an event class, the pairwise contour figure is drawn by
`figures.pairwise_realspace_comparison`, which tests the pair with the cell's routes and hands each contour figure to
the caller's save; this contributor adds the event class to that name so every contour is reported as
`contours_{event_class}_{first}_vs_{second}`, unique across the event classes that chart the same pair. When a pair's
values are collinear or too few for a Gaussian 2-D density, the helper's density estimate has no defined value; the
same `contours_{event_class}_{first}_vs_{second}` figure is then drawn from a two-dimensional histogram density of
the exact pair values (`contour_density`, `contour_figure`), so no contour of the run is omitted and no value is
invented.

Each figure's charted quantities are computed first as values (`DistributionPanel`, `DistributionChart`,
`ContourDensity`) and drawn from those values, so a test can check the values on a known input. No function here
chooses a path: every figure is a `ReportFigure` carrying its bare report name and reaches the caller's save through
the rule body's `save`. The legacy threshold lines are not drawn because no published input the rule reads carries
those thresholds, and the rule reads only its declared inputs.
"""

from __future__ import annotations

import math
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import NamedTuple

import numpy as np
import pandas as pd
from matplotlib.figure import Figure
from scipy import stats

from multidriver_swg.generator_validation import cells as cells_module
from multidriver_swg.generator_validation.cells import (
    ALPHA,
    Cell,
    CellGenerators,
    build_cells,
    observed_frame,
    simulated_frame,
)
from multidriver_swg.generator_validation.figures import colour_scale_top, pairwise_realspace_comparison
from multidriver_swg.generator_validation.inputs import ValidationInputs
from multidriver_swg.generator_validation.qualification import PAIR_DISTRIBUTION
from multidriver_swg.generator_validation.routes import ValidationRoutes, resolve_routes

DISTRIBUTION_BINS = 20
KDE_GRID_POINTS = 200
HISTOGRAM_ALPHA = 0.3
CONTOUR_HISTOGRAM_BINS = 20
CONTOUR_LEVELS = 20
OBSERVED_COLOUR = "blue"
SIMULATED_COLOUR = "green"


class ComparisonFigureError(ValueError):
    """A comparison figure, its charted quantities or its contributor this module refuses."""


class ReportFigure(NamedTuple):
    """One report item: a drawn figure and the bare name the caller's save receives."""

    figure: Figure
    name: str


@dataclass(frozen=True)
class DistributionPanel:
    """The charted quantities of one modelled statistic's observed-versus-simulated density panel."""

    statistic: str
    bin_edges: tuple[float, ...]
    observed_density: tuple[float, ...]
    simulated_density: tuple[float, ...]
    kde_x: tuple[float, ...]
    observed_kde: tuple[float, ...]
    simulated_kde: tuple[float, ...]
    observed_count: int
    simulated_count: int


@dataclass(frozen=True)
class DistributionChart:
    """The charted quantities of one event class's observed-versus-simulated distribution figure."""

    event_class: str
    panels: tuple[DistributionPanel, ...]


@dataclass(frozen=True)
class ContourDensity:
    """The charted quantities of one pair's histogram-contour figure: both grid densities and both point sets."""

    first: str
    second: str
    x_edges: tuple[float, ...]
    y_edges: tuple[float, ...]
    observed_density: tuple[tuple[float, ...], ...]
    simulated_density: tuple[tuple[float, ...], ...]
    observed_points: tuple[tuple[float, float], ...]
    simulated_points: tuple[tuple[float, float], ...]


def _finite_values(values: pd.Series | Sequence[float] | np.ndarray) -> np.ndarray:
    """The finite numeric values of `values`, in order, with missing and non-finite entries left out."""
    series = values if isinstance(values, pd.Series) else pd.Series(values, dtype=float)
    numeric = pd.to_numeric(series, errors="coerce").to_numpy(dtype=float)
    return numeric[np.isfinite(numeric)]


def _bin_edges(values: np.ndarray, bins: int) -> np.ndarray:
    """`bins + 1` common bin edges over the pooled range of `values`, padding a zero-width range."""
    if values.size == 0:
        return np.empty(0, dtype=float)
    low, high = float(values.min()), float(values.max())
    if low == high:
        low, high = low - 0.5, high + 0.5
    return np.linspace(low, high, bins + 1)


def _density_histogram(values: np.ndarray, edges: np.ndarray) -> np.ndarray:
    """The density histogram of `values` on `edges`: count over total count and bin width."""
    if edges.size < 2 or values.size == 0:
        return np.zeros(max(edges.size - 1, 0), dtype=float)
    counts, _ = np.histogram(values, bins=edges)
    total = counts.sum()
    if total == 0:
        return np.zeros_like(counts, dtype=float)
    return counts / (total * np.diff(edges))


def _kde_density(values: np.ndarray, grid: np.ndarray) -> np.ndarray:
    """The Gaussian KDE of `values` evaluated on `grid`, zeros where a KDE is undefined."""
    if grid.size == 0 or values.size < 2 or float(np.ptp(values)) == 0.0:
        return np.zeros(grid.size, dtype=float)
    try:
        density = stats.gaussian_kde(values)(grid)
    except (np.linalg.LinAlgError, ValueError):
        return np.zeros(grid.size, dtype=float)
    return np.asarray(density, dtype=float)


def distribution_panel(
    observed: pd.Series | Sequence[float] | np.ndarray,
    simulated: pd.Series | Sequence[float] | np.ndarray,
    *,
    statistic: str,
    bins: int = DISTRIBUTION_BINS,
) -> DistributionPanel:
    """Return the charted quantities of one statistic's observed-versus-simulated density panel.

    The two samples share the bin edges spanning their pooled finite range; each density histogram is the count of
    its bin over its total count and its bin width, and each KDE is the Gaussian density evaluated on one grid over
    the same range. A missing or non-finite value is left out of both counts and densities.
    """
    if isinstance(bins, bool) or not isinstance(bins, int) or bins < 1:
        raise ComparisonFigureError(f"bins is {bins!r}: a positive whole number")
    if not isinstance(statistic, str) or not statistic.strip():
        raise ComparisonFigureError(f"statistic is {statistic!r}: non-empty text")
    observed_values = _finite_values(observed)
    simulated_values = _finite_values(simulated)
    pooled = np.concatenate([observed_values, simulated_values]) if observed_values.size + simulated_values.size else []
    pooled = np.asarray(pooled, dtype=float)
    edges = _bin_edges(pooled, bins)
    grid = np.linspace(float(edges[0]), float(edges[-1]), KDE_GRID_POINTS) if edges.size else np.empty(0, dtype=float)
    return DistributionPanel(
        statistic=statistic,
        bin_edges=tuple(float(value) for value in edges),
        observed_density=tuple(float(value) for value in _density_histogram(observed_values, edges)),
        simulated_density=tuple(float(value) for value in _density_histogram(simulated_values, edges)),
        kde_x=tuple(float(value) for value in grid),
        observed_kde=tuple(float(value) for value in _kde_density(observed_values, grid)),
        simulated_kde=tuple(float(value) for value in _kde_density(simulated_values, grid)),
        observed_count=int(observed_values.size),
        simulated_count=int(simulated_values.size),
    )


def distribution_chart(
    inputs: ValidationInputs,
    event_class: str,
    *,
    bins: int = DISTRIBUTION_BINS,
) -> DistributionChart:
    """Return the charted quantities of `event_class`'s observed-versus-simulated distribution figure."""
    if not isinstance(inputs, ValidationInputs):
        raise ComparisonFigureError(
            f"inputs {inputs!r} is {type(inputs).__name__}: the chart is drawn from ValidationInputs"
        )
    if event_class not in inputs.modelled_statistics:
        raise ComparisonFigureError(f"event class {event_class!r} is not one of the published classes {inputs.classes}")
    observed = observed_frame(inputs, event_class)
    simulated = simulated_frame(inputs, event_class)
    panels = tuple(
        distribution_panel(observed[statistic], simulated[statistic], statistic=statistic, bins=bins)
        for statistic in inputs.modelled_statistics[event_class]
    )
    return DistributionChart(event_class=event_class, panels=panels)


def distribution_figure(chart: DistributionChart) -> Figure:
    """Draw the observed-versus-simulated distribution figure from its charted quantities."""
    if not isinstance(chart, DistributionChart):
        raise ComparisonFigureError(f"chart {chart!r} is {type(chart).__name__}: it is a DistributionChart")
    panels = chart.panels
    columns = 2 if len(panels) > 1 else 1
    rows = max(1, math.ceil(len(panels) / columns))
    figure = Figure(figsize=(9 * columns, 4.5 * rows))
    axes = figure.subplots(rows, columns, squeeze=False).ravel()
    for axis, panel in zip(axes, panels, strict=False):
        if panel.bin_edges:
            edges = np.asarray(panel.bin_edges, dtype=float)
            widths = np.diff(edges)
            axis.bar(
                edges[:-1],
                panel.observed_density,
                width=widths,
                align="edge",
                color=OBSERVED_COLOUR,
                alpha=HISTOGRAM_ALPHA,
                label="Observed Hist",
            )
            axis.bar(
                edges[:-1],
                panel.simulated_density,
                width=widths,
                align="edge",
                color=SIMULATED_COLOUR,
                alpha=HISTOGRAM_ALPHA,
                label="Simulated Hist",
            )
        if panel.kde_x:
            axis.plot(panel.kde_x, panel.observed_kde, color=OBSERVED_COLOUR, label="Observed KDE")
            axis.plot(panel.kde_x, panel.simulated_kde, color=SIMULATED_COLOUR, label="Simulated KDE")
        axis.set_title(panel.statistic)
        axis.set_xlabel(panel.statistic)
        axis.set_ylabel("Density")
        if panel.bin_edges or panel.kde_x:
            axis.legend()
    for unused in axes[len(panels) :]:
        unused.set_visible(False)
    figure.suptitle(f"{chart.event_class} observed vs. simulated")
    figure.tight_layout(rect=(0, 0, 1, 0.96))
    return figure


def _two_dimensional_density(points: np.ndarray, x_edges: np.ndarray, y_edges: np.ndarray) -> np.ndarray:
    """The density histogram of `points` on the grid `x_edges` by `y_edges`, in `(x, y)` bin order."""
    shape = (max(x_edges.size - 1, 0), max(y_edges.size - 1, 0))
    if points.size == 0 or min(shape) <= 0:
        return np.zeros(shape, dtype=float)
    counts, _, _ = np.histogram2d(points[:, 0], points[:, 1], bins=[x_edges, y_edges])
    total = counts.sum()
    if total == 0:
        return np.zeros(shape, dtype=float)
    area = np.diff(x_edges)[:, None] * np.diff(y_edges)[None, :]
    return counts / (total * area)


def contour_density(
    observed: pd.DataFrame,
    simulated: pd.DataFrame,
    *,
    first: str,
    second: str,
    bins: int = CONTOUR_HISTOGRAM_BINS,
) -> ContourDensity:
    """Return the charted quantities of one pair's histogram-contour figure from the pair's exact values.

    Each pair column shares the bin edges spanning its pooled finite range in the observed and simulated values, and
    each 2-D density histogram is its bin count over its total count and bin area.
    """
    if isinstance(bins, bool) or not isinstance(bins, int) or bins < 1:
        raise ComparisonFigureError(f"bins is {bins!r}: a positive whole number")
    for frame, role in ((observed, "observed"), (simulated, "simulated")):
        if not isinstance(frame, pd.DataFrame):
            raise ComparisonFigureError(f"{role} pair values {frame!r} is {type(frame).__name__}: it is a DataFrame")
        missing = [name for name in (first, second) if name not in frame.columns]
        if missing:
            raise ComparisonFigureError(f"{role} pair values hold no column(s) {', '.join(missing)}")
    observed_rows = observed[[first, second]].dropna().to_numpy(dtype=float)
    simulated_rows = simulated[[first, second]].dropna().to_numpy(dtype=float)
    x_values = (
        np.concatenate([observed_rows[:, 0], simulated_rows[:, 0]]) if observed_rows.size + simulated_rows.size else []
    )
    y_values = (
        np.concatenate([observed_rows[:, 1], simulated_rows[:, 1]]) if observed_rows.size + simulated_rows.size else []
    )
    x_edges = _bin_edges(np.asarray(x_values, dtype=float), bins)
    y_edges = _bin_edges(np.asarray(y_values, dtype=float), bins)
    observed_density = _two_dimensional_density(observed_rows, x_edges, y_edges)
    simulated_density = _two_dimensional_density(simulated_rows, x_edges, y_edges)
    return ContourDensity(
        first=first,
        second=second,
        x_edges=tuple(float(value) for value in x_edges),
        y_edges=tuple(float(value) for value in y_edges),
        observed_density=tuple(tuple(float(value) for value in row) for row in observed_density),
        simulated_density=tuple(tuple(float(value) for value in row) for row in simulated_density),
        observed_points=tuple((float(row[0]), float(row[1])) for row in observed_rows),
        simulated_points=tuple((float(row[0]), float(row[1])) for row in simulated_rows),
    )


def contour_figure(density: ContourDensity, *, title: str) -> Figure:
    """Draw the pair's two-panel histogram-contour figure from its charted quantities."""
    if not isinstance(density, ContourDensity):
        raise ComparisonFigureError(f"density {density!r} is {type(density).__name__}: it is a ContourDensity")
    figure = Figure(figsize=(12, 6))
    axes = figure.subplots(1, 2)
    figure.suptitle(f"{title}\n[{density.first}] vs. [{density.second}]", fontsize=16)
    if density.x_edges and density.y_edges:
        x_centers = (np.asarray(density.x_edges[:-1]) + np.asarray(density.x_edges[1:])) / 2
        y_centers = (np.asarray(density.y_edges[:-1]) + np.asarray(density.y_edges[1:])) / 2
        for axis, densities, points, panel_title in (
            (axes[0], density.observed_density, density.observed_points, "Observed Data"),
            (axes[1], density.simulated_density, density.simulated_points, "Simulated Data"),
        ):
            values = np.asarray(densities, dtype=float).T
            top = float(values.max()) if values.size else 0.0
            levels = np.linspace(0.0, top if top > 0.0 else 1.0, CONTOUR_LEVELS + 1)
            if top > 0.0:
                contour = axis.contourf(x_centers, y_centers, values, cmap="Blues", levels=levels, extend="both")
                figure.colorbar(contour, ax=axis)
            if points:
                xs, ys = zip(*points, strict=False)
                axis.scatter(xs, ys, facecolors="none", edgecolors="black")
            axis.set_title(f"{panel_title} (n={len(points)})")
            axis.set_xlabel(density.first)
            axis.set_ylabel(density.second)
    figure.tight_layout()
    return figure


def _contour_scale_usable(observed: pd.DataFrame, simulated: pd.DataFrame) -> bool:
    """Whether the helper's density estimate gives a positive finite colour top and increasing contour levels.

    The helper draws contours from a Gaussian 2-D density whose top is the 98th percentile rounded to two places.
    Collinear or too-few values make the density undefined (`LinAlgError` or `ValueError`), and a nearly singular
    pair can round that top to `0.0`, making the helper's contour levels non-increasing. In either case the pair is
    drawn from its exact values by `contour_density`/`contour_figure` instead of calling the helper.
    """
    try:
        top = colour_scale_top(observed, simulated)
    except (np.linalg.LinAlgError, ValueError):
        return False
    return bool(math.isfinite(top) and top > 0.0)


def _degenerate_plotting_error(error: ValueError) -> bool:
    """Whether the helper's `ValueError` is its zero colour-scale levels or its unbinable near-constant tau histogram."""
    message = str(error)
    return "Contour levels must be increasing" in message or "Too many bins for data range" in message


class ComparisonFiguresContributor:
    """The fixed-order contributor of the comparison figures; it adds no rows and returns the figures as report items.

    It draws one distribution figure per published event class and one contour figure for each pair cell through
    `figures.pairwise_realspace_comparison`, with the cell's `routes` and its test generator. Each contour figure is
    named `contours_{event_class}_{first}_vs_{second}`: the event class the helper's bare name lacks is added, so the
    rain and compound charts of one statistic pair carry distinct names. A pair whose Gaussian density is undefined,
    whose colour scale rounds to zero, or whose bootstrap rank correlations are so nearly constant that the helper's
    fixed histogram cannot bin them is drawn with `contour_figure` from its exact values under the same
    class-carrying name. Every figure is returned as a `ReportFigure` carrying its bare report name for the rule
    body to hand to the caller's save.
    """

    def contribute(
        self, inputs: object, generators: Mapping[str, CellGenerators]
    ) -> tuple[list[dict[str, object]], tuple[ReportFigure, ...]]:
        loaded = getattr(inputs, "inputs", inputs)
        routes = getattr(inputs, "routes", None)
        alpha = getattr(inputs, "alpha", ALPHA)
        if not isinstance(loaded, ValidationInputs):
            raise ComparisonFigureError(
                f"contributor inputs {loaded!r} is {type(loaded).__name__}: it is a ValidationInputs"
            )
        if routes is None:
            routes = resolve_routes()
        if not isinstance(routes, ValidationRoutes):
            raise ComparisonFigureError(
                f"routes {routes!r} is {type(routes).__name__}: it is a ValidationRoutes record"
            )
        if not isinstance(generators, Mapping):
            raise ComparisonFigureError(
                f"generators {generators!r} is {type(generators).__name__}: a mapping of cell identifier to "
                "CellGenerators"
            )
        pair_cells: dict[str, list[Cell]] = {}
        for cell in build_cells(loaded):
            if cell.comparison_kind == PAIR_DISTRIBUTION:
                pair_cells.setdefault(cell.event_class, []).append(cell)
        items: list[ReportFigure] = []
        for event_class in loaded.classes:
            chart = distribution_chart(loaded, event_class)
            items.append(ReportFigure(distribution_figure(chart), f"simulated_vs_observed_{event_class}"))
            for cell in pair_cells.get(event_class, ()):
                cell_generators = generators.get(cell.cell_id)
                if not isinstance(cell_generators, CellGenerators):
                    raise ComparisonFigureError(
                        f"no CellGenerators were built for cell {cell.cell_id!r}: its pair figure needs its test "
                        "generator"
                    )
                if cell.paired_statistic is None:
                    raise ComparisonFigureError(f"pair cell {cell.cell_id!r} states no paired_statistic")
                columns = [cell.statistic, cell.paired_statistic]
                observed = observed_frame(loaded, cell.event_class)[columns].dropna()
                simulated = simulated_frame(loaded, cell.event_class)[columns].dropna()
                if observed.empty or simulated.empty:
                    continue
                title = f"{cell.event_class} observed vs. simulated"

                def collect(
                    figure: Figure,
                    name: str,
                    items: list[ReportFigure] = items,
                    event_class: str = cell.event_class,
                ) -> None:
                    suffix = name.removeprefix("contours_")
                    items.append(ReportFigure(figure, f"contours_{event_class}_{suffix}"))

                saved_before = len(items)
                drawable = _contour_scale_usable(observed, simulated)
                if drawable:
                    try:
                        pairwise_realspace_comparison(
                            observed,
                            simulated,
                            generator=cell_generators.test,
                            alpha=float(alpha),
                            samples=cells_module.TAU_SAMPLES,
                            title=title,
                            routes=routes,
                            save=collect,
                        )
                    except np.linalg.LinAlgError:
                        drawable = False
                    except ValueError as error:
                        if not _degenerate_plotting_error(error):
                            raise
                        drawable = False
                if not drawable and len(items) == saved_before:
                    density = contour_density(
                        observed,
                        simulated,
                        first=cell.statistic,
                        second=cell.paired_statistic,
                    )
                    name = f"contours_{cell.event_class}_{cell.statistic}_vs_{cell.paired_statistic}"
                    items.append(ReportFigure(contour_figure(density, title=title), name))
        return [], tuple(items)


COMPARISON_FIGURES_CONTRIBUTOR = ComparisonFiguresContributor()


__all__ = [
    "COMPARISON_FIGURES_CONTRIBUTOR",
    "CONTOUR_HISTOGRAM_BINS",
    "CONTOUR_LEVELS",
    "DISTRIBUTION_BINS",
    "HISTOGRAM_ALPHA",
    "KDE_GRID_POINTS",
    "OBSERVED_COLOUR",
    "SIMULATED_COLOUR",
    "ComparisonFigureError",
    "ComparisonFiguresContributor",
    "ContourDensity",
    "DistributionChart",
    "DistributionPanel",
    "ReportFigure",
    "contour_density",
    "contour_figure",
    "distribution_chart",
    "distribution_figure",
    "distribution_panel",
]
