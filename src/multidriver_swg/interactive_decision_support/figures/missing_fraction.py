"""The exclusion row's figure: the percent of each selection event's widened span that holds no reading.

One marker per event and variable. A percent candidate's file draws that percent as its one threshold line, with the
element id `ids-threshold`. The page's inline figure draws no line and gives each marker the id `ids-event-{identifier}`,
so the controller can mark the events of a list composed on the page.

Nothing here reads a file: a figure is a function of what it is handed.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence

from matplotlib.figure import Figure
from matplotlib.ticker import MaxNLocator

from multidriver_swg.interactive_decision_support.adapters.exclusion import (
    INLINE_FIGURE,
    PERCENT_CANDIDATES,
    EventMeasure,
    event_measures,
    figure_file,
)
from multidriver_swg.interactive_decision_support.figures._svg import svg_text

SALT = "ids-missing-fraction"
MARKER_PREFIX = "ids-event-"
THRESHOLD_ID = "ids-threshold"


def missing_fraction(events: Sequence[EventMeasure], percent: float | None) -> str:
    """The SVG text of the events' markers, with the threshold line at `percent`, or identified markers when None."""
    figure = Figure(figsize=(9.0, 4.6), layout="constrained")
    axes = figure.subplots()
    variables = dict.fromkeys(event.variable for event in events)
    for number, variable in enumerate(variables):
        points = [
            (position, event, 100 * event.missing_steps / event.span_steps)
            for position, event in enumerate(events)
            if event.variable == variable
        ]
        # No edge colour: matplotlib writes it on the shared marker path, where the page's marking could not override it.
        style = {"linestyle": "none", "marker": "o", "markersize": 6, "color": f"C{number}", "markeredgecolor": "none"}
        if percent is None:
            for index, (position, event, value) in enumerate(points):
                label = variable if index == 0 else None
                axes.plot([position], [value], gid=f"{MARKER_PREFIX}{event.identifier}", label=label, **style)
        else:
            axes.plot([point[0] for point in points], [point[2] for point in points], label=variable, **style)
    if percent is not None:
        axes.axhline(percent, color="black", linewidth=1, linestyle="--", gid=THRESHOLD_ID)
        axes.set_title(f"Threshold: {percent} percent missing")
    else:
        axes.set_title("Chosen events are marked")
    axes.set_xlabel("event")
    axes.xaxis.set_major_locator(MaxNLocator(integer=True))
    axes.set_ylabel("percent of the widened span missing")
    if variables:
        axes.legend()
    return svg_text(figure, SALT)


def render_missing_fraction(records: Mapping[str, object]) -> Mapping[str, str]:
    """Each percent candidate's figure and the page's inline figure, by file name; nothing for a stub's empty record."""
    events = event_measures(records)
    if events is None:
        return {}
    drawn = {figure_file(str(percent)): missing_fraction(events, percent) for percent in PERCENT_CANDIDATES}
    drawn[INLINE_FIGURE] = missing_fraction(events, None)
    return drawn
