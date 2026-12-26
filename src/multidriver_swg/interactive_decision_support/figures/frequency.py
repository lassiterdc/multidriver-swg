"""The frequency row's figure: three panels of one published fit, and the row's renderer.

`frequency` draws, in this order: the histogram of the fitted sample with the fitted density, on one scale (a censored
fit's bars hold the sample's share of the record years, and a mixture fit's curve is the density conditional on its
censoring level); the quantile plot of the
ordered sample against the fitted quantiles; and the published return levels against their return periods.

The quantile plot's probabilities depend on what the fit was estimated on, which the fit's method and year rule decide,
so `PLOTTING_PROBABILITIES` states one row per pair and a pair with no row is refused by name. Every row ranks by the
Gringorten plotting position. A peaks-over-threshold fit's sample holds the excesses over its threshold, which its
family describes, while its return levels are levels.

The renderer takes the sample, the law and the levels from the published record and evaluates the family by
`distributions.py`. Nothing here reads a file, fits a model or draws a random number.
"""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from typing import Any

import numpy as np
from matplotlib.figure import Figure

from multidriver_swg.interactive_decision_support import distributions
from multidriver_swg.interactive_decision_support.adapters.frequency import (
    FrequencyViewError,
    figure_file,
    published_fits,
)
from multidriver_swg.interactive_decision_support.figures._svg import svg_text
from multidriver_swg.interactive_decision_support.figures.marginal import gringorten

SALT = "ids-frequency"
FITTED_COLOUR = "red"
OBSERVED_COLOUR = "blue"


def _within_sample(count: int, law: Mapping[str, Any], family: str) -> np.ndarray:
    """The positions of a sample that is the whole of what the family describes."""
    return gringorten(np.arange(count))


def _among_record_years(count: int, law: Mapping[str, Any], family: str) -> np.ndarray:
    """A censored fit's positions: its values are the largest of all record years, the censored years below them."""
    return gringorten(np.arange(law["record_years"]))[-count:]


def _above_censoring_level(count: int, law: Mapping[str, Any], family: str) -> np.ndarray:
    """A mixture fit's probabilities: its family is conditional on exceeding the censoring level."""
    below = float(distributions.cdf(family, law["parameters"], law["censoring_level"]))
    return below + (1.0 - below) * _within_sample(count, law, family)


#: The family probability of each ascending value of a fitted sample, by fit method and annual-maxima year rule; a
#: peaks-over-threshold fit states no year rule.
PLOTTING_PROBABILITIES: Mapping[tuple[str, str | None], Callable[[int, Mapping[str, Any], str], np.ndarray]] = {
    ("annual_maxima", "censored"): _among_record_years,
    ("annual_maxima", "mixture"): _above_censoring_level,
    ("annual_maxima", "candidate_maxima"): _within_sample,
    ("peaks_over_threshold", None): _within_sample,
}


def plotting_probabilities(method: str, law: Mapping[str, Any], family: str, count: int) -> np.ndarray:
    """The quantile plot's probabilities for the `count` values of a fit of `method` whose law is `law`."""
    year_rule = law.get("year_rule")
    try:
        row = PLOTTING_PROBABILITIES[(method, year_rule)]
    except KeyError:
        raise FrequencyViewError(
            f"no plotting probabilities are stated for the method {method!r} with the year rule {year_rule!r}"
        ) from None
    return row(count, law, family)


def frequency(
    sample: Sequence[float],
    *,
    method: str,
    law: Mapping[str, Any],
    family: str,
    return_levels: Sequence[Mapping[str, float]],
    title: str,
    record: dict | None = None,
) -> str:
    """The SVG text of the three panels of one fit.

    `sample` is the fitted sample, `law` the fit's published law members and `return_levels` its `{period, level}`
    entries. When `record` is given it is filled with the data drawn: the ascending `sample`, the quantile plot's
    `probabilities` and fitted `quantiles`, and the `periods` and `levels` of the third panel. The SVG is the same with
    or without it.
    """
    ordered = np.sort(np.asarray(sample, dtype=float))
    parameters = law["parameters"]
    probabilities = plotting_probabilities(method, law, family, ordered.size)
    quantiles = distributions.ppf(family, parameters, probabilities)
    periods = [item["period"] for item in return_levels]
    levels = [item["level"] for item in return_levels]
    value_label = "Excess over threshold" if method == "peaks_over_threshold" else "Annual maximum"

    figure = Figure(figsize=(12.0, 4.0))
    density, quantile, returns = figure.subplots(1, 3)

    edges = np.histogram_bin_edges(ordered, bins=20)
    extension = 0.35 * (ordered[-1] - ordered[0])
    lowest, mass = ordered[0] - extension, 1.0
    # The bars and the curve have to share one scale, and a censoring year rule's sample holds only the years at or
    # above the censoring level.
    if law.get("year_rule") == "censored":
        # The curve keeps its whole mass, so the bars take the sample's share of all record years.
        heights = np.full(ordered.size, 1.0 / (law["record_years"] * (edges[1] - edges[0])))
        density.hist(ordered, bins=edges, weights=heights, alpha=0.3, color=OBSERVED_COLOUR, label="sample")
    else:
        density.hist(ordered, bins=edges, density=True, alpha=0.3, color=OBSERVED_COLOUR, label="sample")
    if law.get("year_rule") == "mixture":
        # The family is conditional on exceeding the censoring level.
        lowest = law["censoring_level"]
        mass = 1.0 - float(distributions.cdf(family, parameters, lowest))
    grid = np.linspace(lowest, ordered[-1] + extension, 500)
    density.plot(grid, distributions.pdf(family, parameters, grid) / mass, color=FITTED_COLOUR, label="fitted")
    density.set_title("Probability Density Function")
    density.set_xlabel(value_label)
    density.set_ylabel("Probability Density")
    density.legend()

    quantile.plot(quantiles, ordered, "o", color=OBSERVED_COLOUR)
    ends = [min(quantiles[0], ordered[0]), max(quantiles[-1], ordered[-1])]
    quantile.plot(ends, ends, color=FITTED_COLOUR)
    quantile.set_title("Quantile Plot")
    quantile.set_xlabel("Fitted quantiles")
    quantile.set_ylabel(value_label)

    returns.plot(periods, levels, "o-", color=FITTED_COLOUR)
    returns.set_xscale("log")
    returns.set_title("Return Levels")
    returns.set_xlabel("Return period (years)")
    returns.set_ylabel("Level")
    if not periods:
        returns.text(0.5, 0.5, "no published return level", ha="center", transform=returns.transAxes)

    figure.suptitle(title)
    figure.set_layout_engine("tight")
    if record is not None:
        record.update(
            sample=ordered,
            probabilities=probabilities,
            quantiles=quantiles,
            periods=periods,
            levels=levels,
        )
    return svg_text(figure, SALT)


def render_frequency(records: Mapping[str, object]) -> Mapping[str, str]:
    """The figure of every fit the frequency row offers, by file name."""
    return {
        figure_file(fit.key, fit.identifier): frequency(
            fit.entry["fitted_sample"],
            method=fit.entry["method"],
            law=fit.entry["fit"],
            family=fit.entry["family"],
            return_levels=fit.entry["return_levels"],
            title=f"{fit.key[0]} at {fit.key[1]}: {fit.identifier}",
        )
        for fit in published_fits(records)
    }


__all__ = ["PLOTTING_PROBABILITIES", "frequency", "plotting_probabilities", "render_frequency"]
