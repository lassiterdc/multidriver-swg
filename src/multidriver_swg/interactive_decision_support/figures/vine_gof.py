"""The dependence row's figure: a fitted vine's simulated sample under the observed pseudo-observations, pair by pair.

`vine_gof` draws one panel per pair of statistics of one fit setting: the published simulated points as one rasterised
layer, which bounds the file size when the grid holds many settings, with the observed pseudo-observations over them,
titled with the published observed Kendall's tau of the pair. `render_vine_gof` is the dependence row's renderer: it
draws every record of the diagnostics and returns the files by name, the names `adapters.dependence.figure_file` gives.

Nothing here reads a file or draws a random number: a figure is a function of what it is handed.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from typing import Any

import numpy as np
from matplotlib.figure import Figure
from numpy.typing import ArrayLike

from multidriver_swg.interactive_decision_support.adapters.dependence import (
    EVIDENCE_RECORD,
    DependenceViewError,
    as_list,
    as_mapping,
    class_records,
    field,
    figure_file,
    pair_columns,
    tau_pairs,
)
from multidriver_swg.interactive_decision_support.figures._svg import svg_text

SALT = "ids-vine-gof"
COLUMNS = 3
PANEL_INCHES = 4.0


def _title(first: str, second: str, tau: float | None) -> str:
    shown = "undefined" if tau is None else f"{tau:.2f}"
    return f"{first} against {second}\nobserved Kendall's tau {shown}"


def vine_gof(
    observed: Mapping[str, ArrayLike],
    simulated: Mapping[str, ArrayLike],
    taus: Sequence[tuple[str, str, float | None]],
    *,
    title: str,
    record: dict | None = None,
) -> str:
    """The SVG text of one fit setting's panels, one per entry of `taus`, the simulated points under the observed ones.

    `observed` and `simulated` map a statistic to its column of points, and `taus` holds, per panel, the pair's two
    statistics and its observed tau, or None where it is undefined.

    When `record` is given it is filled with what the figure drew: `suptitle` and `panels`, each `{title, xlabel,
    ylabel, observed, simulated}` with the points as x then y per point. The SVG returned is the same with or without it.
    """
    if not taus:
        raise DependenceViewError(f"{title}: there is no pair of statistics to draw")
    columns = min(COLUMNS, len(taus))
    rows = -(-len(taus) // columns)
    figure = Figure(figsize=(PANEL_INCHES * columns, PANEL_INCHES * rows), layout="constrained")
    panels = figure.subplots(rows, columns, squeeze=False).ravel()
    for axes in panels[len(taus) :]:
        axes.remove()
    drawn = []
    for axes, (first, second, tau) in zip(panels, taus, strict=False):
        cloud = axes.scatter(simulated[first], simulated[second], s=6, alpha=0.4, rasterized=True, label="simulated")
        points = axes.scatter(
            observed[first], observed[second], s=18, facecolors="none", edgecolors="black", label="observed"
        )
        axes.set_xlabel(first)
        axes.set_ylabel(second)
        axes.set_title(_title(first, second, tau))
        drawn.append((axes, points, cloud))
    figure.legend(handles=[drawn[0][1], drawn[0][2]], loc="outside lower center", ncols=2)
    figure.suptitle(title)
    if record is not None:
        record["suptitle"] = title
        record["panels"] = [
            {
                "title": axes.get_title(),
                "xlabel": axes.get_xlabel(),
                "ylabel": axes.get_ylabel(),
                "observed": np.asarray(points.get_offsets(), dtype=float).ravel().tolist(),
                "simulated": np.asarray(cloud.get_offsets(), dtype=float).ravel().tolist(),
            }
            for axes, points, cloud in drawn
        ]
    return svg_text(figure, SALT)


def _columns(record: Mapping[str, Any], name: str, where: str) -> dict[str, np.ndarray]:
    """The published table `name` of one record as statistic to column."""
    table = as_mapping(field(record, name, where), f"{where} {name}")
    statistics = as_list(table.get("statistics"), f"{where} {name}.statistics")
    values = np.asarray(as_list(table.get("rows"), f"{where} {name}.rows"), dtype=float)
    if values.ndim != 2 or values.shape[1] != len(statistics):
        raise DependenceViewError(
            f"{where} {name}.rows has shape {values.shape}: each row holds one value for each of {statistics}"
        )
    return dict(zip(statistics, values.T, strict=True))


def render_vine_gof(records: Mapping[str, object]) -> Mapping[str, str]:
    """The SVG of every fit setting of every event class, by file name, drawn from the diagnostics."""
    drawn: dict[str, str] = {}
    for event_class, items in class_records(records).items():
        where = f"{EVIDENCE_RECORD} {event_class}"
        for record in items:
            identifier = str(field(record, "key", where))
            taus = [(*pair_columns(pair, where), pair.get("observed_tau")) for pair in tau_pairs(record, where)]
            drawn[figure_file(event_class, identifier)] = vine_gof(
                _columns(record, "observed_pseudo_observations", where),
                _columns(record, "simulated_sample", where),
                taus,
                title=f"{event_class}: {identifier}",
            )
    return drawn
