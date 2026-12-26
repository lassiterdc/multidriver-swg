"""The thresholds row's figure: each source's events per year against threshold, with the candidate's threshold marked.

One line per source. The candidate's threshold is a vertical line with the element id `ids-threshold`.

Nothing here reads a file: a figure is a function of what it is handed.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence

from matplotlib.figure import Figure

from multidriver_swg.interactive_decision_support.adapters.thresholds import figure_file, sweep, thresholds
from multidriver_swg.interactive_decision_support.figures._svg import svg_text

SALT = "ids-threshold-sweep"
THRESHOLD_ID = "ids-threshold"


def threshold_sweep(
    variable: str, sources: Mapping[str, Sequence[Mapping[str, float]]], identifier: str, threshold: float
) -> str:
    """The SVG text of `variable`'s sweep over `sources`, marked at the candidate `identifier`'s `threshold`."""
    figure = Figure(figsize=(9.0, 4.6), layout="constrained")
    axes = figure.subplots()
    for source, entries in sources.items():
        axes.plot(
            [entry["threshold"] for entry in entries],
            [entry["events_per_year"] for entry in entries],
            marker="o",
            markersize=4,
            label=source,
        )
    axes.axvline(threshold, color="black", linewidth=1, linestyle="--", gid=THRESHOLD_ID)
    axes.set_title(f"{variable} threshold: {identifier}")
    axes.set_xlabel(f"{variable} threshold")
    axes.set_ylabel("events per year")
    axes.legend()
    return svg_text(figure, SALT)


def render_threshold_sweep(records: Mapping[str, object]) -> Mapping[str, str]:
    """Each candidate's figure by file name; nothing for a stub's empty record."""
    return {
        figure_file(variable, identifier): threshold_sweep(variable, sources, identifier, value)
        for variable, sources in sweep(records).items()
        for identifier, value in thresholds(sources).items()
    }
