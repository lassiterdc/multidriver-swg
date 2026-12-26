"""The pooling row's figure: the radar rainfall rate against the gridded one, hour by hour and event by event.

`source_scatter` draws the two panels of `licence_pairs.json`, each with a 1:1 line. `render_pooling` is the pooling
row's renderer: it returns that figure under the one name the adapter's comparison units give it, and no figure when no
rejected statistic has one.

Nothing here reads a file or draws a random number: a figure is a function of what it is handed.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence

from matplotlib.figure import Figure

from multidriver_swg.interactive_decision_support.adapters.pooling import (
    PANELS,
    SCATTER_FILE,
    has_scatter,
    paired_rates,
    rejected_statistics,
)
from multidriver_swg.interactive_decision_support.figures._svg import _drawn, svg_text

SALT = "ids-source-scatter"
# Each panel's title and the quantity both of its axes hold. An event point is the sum of the event's hourly rates.
_PANEL_TEXT = {
    "hourly": ("Hourly", "rainfall rate (mm/h)"),
    "event": ("Events", "summed hourly rainfall rates (mm)"),
}


def source_scatter(pairs: Mapping[str, Sequence[Mapping[str, object]]], *, record: dict | None = None) -> str:
    """The SVG text of the hourly panel and the event panel of radar against gridded rate, each with a 1:1 line.

    `pairs` holds under `hourly` and `event` rows with a `radar_rate` and a `gridded_rate`, as `licence_pairs.json`
    states them. When `record` is given it is filled with what the figure drew, as `statistic_pair` fills it: the
    hourly panel then the event panel. The SVG returned is the same with or without it.
    """
    figure = Figure(figsize=(9.0, 4.6), layout="constrained")
    panels = figure.subplots(1, 2)
    for axes, name in zip(panels, PANELS, strict=True):
        title, quantity = _PANEL_TEXT[name]
        rows = pairs[name]
        axes.scatter([row["radar_rate"] for row in rows], [row["gridded_rate"] for row in rows], s=18)
        # The limits are the points'; `axline` would stretch them to its anchor, so they are put back.
        limits = axes.get_xlim(), axes.get_ylim()
        axes.axline((0.0, 0.0), slope=1.0, color="0.5", linewidth=0.8, linestyle="--")
        axes.set(xlim=limits[0], ylim=limits[1])
        axes.set_title(f"{title} ({len(rows)} points)")
        axes.set_xlabel(f"radar {quantity}")
        axes.set_ylabel(f"gridded {quantity}")
    figure.suptitle("Radar against gridded rainfall")
    if record is not None:
        record.update(_drawn(figure, tuple(panels)))
    return svg_text(figure, SALT)


def render_pooling(records: Mapping[str, object]) -> Mapping[str, str]:
    """The source scatter by file name, or nothing when no rejected statistic has one."""
    statistics = rejected_statistics(records)
    if not statistics:
        return {}
    pairs = paired_rates(records)
    if not any(has_scatter(variable, pairs) for variable, _ in statistics):
        return {}
    return {SCATTER_FILE: source_scatter(pairs)}
