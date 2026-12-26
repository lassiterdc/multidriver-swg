"""The fit rows' figure, four panels of one candidate fit, and the two rows' renderers.

`marginal` draws, in this order: the density of the transformed observations with the fitted density; the cumulative
distribution against the observations, empirical and fitted; the probability plot of the transformed observations
against the family's quantiles; and the densities of the fitted and of the empirical cumulative values.

The renderers take every observation from the event set and everything fitted from the published candidate record,
evaluated by `distributions.py`: the chain carries the observations to the domain the family describes, and the fitted
cumulative values are the family's distribution truncated to the published interval and read through the chain.
Nothing here reads a file, fits a model or draws a random number.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence

import numpy as np
from matplotlib.axes import Axes
from matplotlib.colors import to_hex
from matplotlib.figure import Figure
from matplotlib.patches import Rectangle

from multidriver_swg.interactive_decision_support import distributions
from multidriver_swg.interactive_decision_support.adapters.fits import fits_of
from multidriver_swg.interactive_decision_support.adapters.statistics import event_values
from multidriver_swg.interactive_decision_support.figure_names import candidate_figure_name
from multidriver_swg.interactive_decision_support.figures._density import density_curve
from multidriver_swg.interactive_decision_support.figures._svg import svg_text

SALT = "ids-marginal"
FITTED_COLOUR = "red"
OBSERVED_COLOUR = "blue"
PLOTTING_POSITION = 0.44  # Gringorten's constant


class MarginalFigureError(ValueError):
    """A candidate fit whose observations the event set does not hold."""


def gringorten(values: object) -> np.ndarray:
    """The Gringorten plotting position of each value, in the order given: `(rank - 0.44) / (n + 0.12)`."""
    sample = np.asarray(values, dtype=float)
    positions = np.empty(sample.size)
    positions[np.argsort(sample, kind="stable")] = (np.arange(1, sample.size + 1) - PLOTTING_POSITION) / (
        sample.size + 1.0 - PLOTTING_POSITION - PLOTTING_POSITION
    )
    return positions


def _filliben(count: int) -> np.ndarray:
    """Filliben's estimate of the median of each uniform order statistic, the probability plot's positions."""
    medians = np.empty(count)
    medians[-1] = 0.5 ** (1.0 / count)
    medians[0] = 1.0 - medians[-1]
    medians[1:-1] = (np.arange(2, count) - 0.3175) / (count + 0.365)
    return medians


def _histogram_range(values: np.ndarray, bins: int) -> tuple[float, float] | None:
    """None, or the range of width 1 about a sample whose spread is too small to hold `bins` bins.

    A fit can publish cumulative values that differ only in their last places. A sample of one value gets the same
    range from numpy itself.
    """
    low, high = float(values.min()), float(values.max())
    if np.all(np.diff(np.linspace(low, high, bins + 1)) > 0):
        return None
    return low - 0.5, high + 0.5


def _density_line(axes: Axes, values: np.ndarray, bw_adjust: float, colour: str, label: str) -> None:
    curve = density_curve(values, bw_adjust)
    if curve is None:
        return
    (line,) = axes.plot(*curve, color=colour, label=label)
    line.sticky_edges.y[:] = (0, np.inf)  # no margin below the curve's baseline


def _probability_plot(axes: Axes, family: str, parameters: Sequence[float], transformed: np.ndarray) -> None:
    theoretical = distributions.ppf(family, parameters, _filliben(transformed.size))
    ordered = np.sort(transformed)
    variance, covariance, _, _ = np.cov(theoretical, ordered, bias=True).flat
    slope = covariance / variance
    intercept = np.mean(ordered) - slope * np.mean(theoretical)
    axes.plot(theoretical, ordered, "bo")
    axes.plot(theoretical, slope * theoretical + intercept, "r-")
    axes.set_title("Probability Plot")
    axes.set_xlabel("Theoretical quantiles")
    axes.set_ylabel("Ordered Values")


def _drawn_panel(axes: Axes) -> dict:
    """What one panel holds: its texts, limits, patches and lines."""
    legend = axes.get_legend()
    return {
        "title": axes.get_title(),
        "xlabel": axes.get_xlabel(),
        "ylabel": axes.get_ylabel(),
        "xlim": [float(item) for item in axes.get_xlim()],
        "ylim": [float(item) for item in axes.get_ylim()],
        "patches": [
            {
                "kind": type(patch).__name__,
                "facecolor": to_hex(patch.get_facecolor(), keep_alpha=True),
                "edgecolor": to_hex(patch.get_edgecolor(), keep_alpha=True),
                "alpha": patch.get_alpha(),
                "fill": patch.get_fill(),
                "rectangle": [patch.get_x(), patch.get_y(), patch.get_width(), patch.get_height()]
                if isinstance(patch, Rectangle)
                else None,
                "xy": None if isinstance(patch, Rectangle) else np.asarray(patch.get_xy(), dtype=float),
                "vertices": np.asarray(patch.get_path().vertices, dtype=float),
            }
            for patch in axes.patches
        ],
        "lines": [
            {
                "label": str(line.get_label()),
                "colour": to_hex(line.get_color()),
                "style": str(line.get_linestyle()),
                "x": np.asarray(line.get_xdata(), dtype=float),
                "y": np.asarray(line.get_ydata(), dtype=float),
            }
            for line in axes.lines
        ],
        "legend": [] if legend is None else [text.get_text() for text in legend.get_texts()],
    }


def marginal(
    observations: object,
    transformed: object,
    positions: object,
    fitted: object,
    *,
    family: str,
    parameters: Sequence[float],
    statistic: str,
    transformed_label: str,
    title: str,
    record: dict | None = None,
) -> str:
    """The SVG text of the four panels of one fit.

    `observations`, `transformed`, `positions` and `fitted` align event by event: the value, the value carried through
    the fit's chain, its empirical cumulative position and the fitted cumulative value. `family` and `parameters` are
    the published ones, which describe the transformed value. The panels list events in the order of `positions`.

    When `record` is given it is filled with `panels`, what each of the four drew (titles, labels, limits, patches,
    lines and legend), so a caller can read the data and not the picture. The SVG is the same with or without it.
    """
    order = np.argsort(np.asarray(positions, dtype=float), kind="stable")
    real, domain, empirical, cumulative = (
        np.asarray(item, dtype=float)[order] for item in (observations, transformed, positions, fitted)
    )
    figure = Figure(figsize=(10.0, 9.0))
    (density, distribution), (probability, values) = figure.subplots(2, 2)

    values.hist(
        cumulative,
        bins=30,
        range=_histogram_range(cumulative, 30),
        alpha=0.3,
        label="CDF Fit",
        color=FITTED_COLOUR,
        density=True,
    )
    _density_line(values, cumulative, 0.4, FITTED_COLOUR, "CDF Fit")
    values.hist(
        empirical,
        bins=30,
        range=_histogram_range(empirical, 30),
        alpha=0.3,
        label="CDF Empirical",
        color=OBSERVED_COLOUR,
        density=True,
    )
    _density_line(values, empirical, 0.4, OBSERVED_COLOUR, "CDF Empirical")
    values.set_title("Density of Empirical (Gringorten) vs. Fitted CDF Values")
    values.set_ylabel("Probability Density")
    values.set_xlabel("CDF Value Operated at Observation")
    values.set_xlim((-0.1, 1.1))

    density.hist(
        domain,
        density=True,
        histtype="stepfilled",
        alpha=0.2,
        label="empirical",
        color=OBSERVED_COLOUR,
        bins=20,
        range=_histogram_range(domain, 20),
    )
    _density_line(density, domain, 0.6, OBSERVED_COLOUR, "empirical")
    low, high = domain.min(), domain.max()
    extension = 0.35 * (high - low)
    grid = np.linspace(low - extension * 2, high + extension * 2, 1000)
    density.plot(grid, distributions.pdf(family, parameters, grid), label="fitted", color=FITTED_COLOUR)
    density.set_xlim((low - extension, high + extension))
    density.set_ylabel("Probability Density")
    density.set_xlabel(transformed_label)
    density.set_title("Probability Density Function")

    distribution.plot(real, empirical, label="empirical", color=OBSERVED_COLOUR)
    distribution.plot(real, cumulative, label="fitted", color=FITTED_COLOUR, ls="--")
    distribution.legend()
    distribution.set_ylabel("Cumulative Probability")
    distribution.set_title("Cumulative Density Function")
    distribution.set_xlabel(statistic)

    _probability_plot(probability, family, parameters, domain)
    figure.suptitle(title)
    figure.set_layout_engine("tight")
    if record is not None:
        record["panels"] = [_drawn_panel(axes) for axes in (density, distribution, probability, values)]
    return svg_text(figure, SALT)


def _render(records: Mapping[str, object], row_key: str) -> dict[str, str]:
    """The SVG of every candidate fit the row offers, by file name."""
    fits = fits_of(records, row_key)
    if not fits:
        return {}
    observed = event_values(records)
    drawn: dict[str, str] = {}
    for fit in fits:
        event_class, statistic = fit.key
        sample = np.asarray(list(observed.get(event_class, {}).get(statistic, {}).values()), dtype=float)
        if sample.size == 0:
            raise MarginalFigureError(
                f"the event set holds no value of {statistic!r} in class {event_class!r}, "
                f"which the fit {fit.identifier!r} was made on"
            )
        record = fit.record
        family, parameters, chain = record["family"], record["parameters"], record["chain"]
        constants, bound = record["chain_constants"], record["bound"]
        steps = [step for step in chain if step != distributions.IDENTITY]
        drawn[candidate_figure_name(row_key, fit.key, fit.identifier)] = marginal(
            sample,
            distributions.to_fit_domain(sample, chain, constants, bound),
            gringorten(sample),
            distributions.real_space_cdf(sample, family, parameters, chain, constants, bound, record["interval"]),
            family=family,
            parameters=parameters,
            statistic=statistic,
            transformed_label=f"{statistic} after {', '.join(steps)}" if steps else statistic,
            title=fit.identifier,
        )
    return drawn


def render_marginals(records: Mapping[str, object]) -> Mapping[str, str]:
    """The figures of the `marginals` row."""
    return _render(records, "marginals")


def render_lag_supports(records: Mapping[str, object]) -> Mapping[str, str]:
    """The figures of the `lag-supports` row."""
    return _render(records, "lag-supports")


__all__ = ["MarginalFigureError", "gringorten", "marginal", "render_lag_supports", "render_marginals"]
