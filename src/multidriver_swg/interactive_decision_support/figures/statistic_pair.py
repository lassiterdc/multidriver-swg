"""The statistics row's figure: one pair's positions scatter beside its values scatter, and the renderer of every pair.

`statistic_pair` draws one pair of statistics of an event class under one plotting-positions convention: the positions
of the pair's events as a scatter, and beside it the same events' values as a scatter, captioned with every
correlation coefficient of the pair. `render_statistics` is the statistics row's renderer: it draws every pair of the
evidence under every convention and returns the files by name, the names `figure_names.figure_name` gives them.

Nothing here reads a file or draws a random number: a figure is a function of what it is handed.
"""

from __future__ import annotations

from collections.abc import Mapping

from matplotlib.figure import Figure

from multidriver_swg.interactive_decision_support.adapters.statistics import (
    as_mapping,
    event_values,
    evidence_classes,
    evidence_conventions,
    evidence_pairs,
    evidence_tie_rule,
    is_stub_record,
    pair_members,
)
from multidriver_swg.interactive_decision_support.figure_names import figure_name
from multidriver_swg.interactive_decision_support.figures._svg import _drawn, svg_text

EVIDENCE_RECORD = "statistic_evidence.json"
SALT = "ids-statistic-pair"


def _coefficient_text(name: str, value: float | None) -> str:
    return f"{name} undefined" if value is None else f"{name} {value:.3f}"


def statistic_pair(
    first: str,
    second: str,
    *,
    convention: str,
    ties: str,
    positions: tuple[Mapping[str, float], Mapping[str, float]],
    values: tuple[Mapping[str, float], Mapping[str, float]],
    coefficients: Mapping[str, float | None],
    record: dict | None = None,
) -> str:
    """The SVG text of one pair's positions scatter beside its values scatter, captioned with every coefficient.

    `positions` and `values` each hold the pair's two statistics, `first` then `second`, as event identifier to
    number. The scatters hold the events both statistics have a value for. `coefficients` is method name to
    coefficient, or None where the method leaves it undefined, in the order the caption lists them.

    When `record` is given it is filled with what the figure drew, so a caller can read the data and not the picture:
    `suptitle`, `caption`, `size` (inches, then dpi) and `panels`, the positions panel then the values panel, each
    `{title, xlabel, ylabel, scatter, scatter_colour, xlim, ylim}` with `scatter` the points as x then y per point.
    The SVG returned is the same with or without it.
    """
    shared = [identifier for identifier in positions[0] if identifier in positions[1] and identifier in values[0]]
    shared = [identifier for identifier in shared if identifier in values[1]]
    figure = Figure(figsize=(9.0, 4.6), layout="constrained")
    left, right = figure.subplots(1, 2)
    left.scatter([positions[0][item] for item in shared], [positions[1][item] for item in shared], s=18)
    left.set_xlabel(f"{first}: {convention} position")
    left.set_ylabel(f"{second}: {convention} position")
    left.set_title(f"Positions ({ties} ties, {len(shared)} events)")
    right.scatter([values[0][item] for item in shared], [values[1][item] for item in shared], s=18)
    right.set_xlabel(f"{first}: value")
    right.set_ylabel(f"{second}: value")
    right.set_title("Values")
    figure.suptitle(f"{first} against {second}: {convention} plotting positions")
    figure.supxlabel("; ".join(_coefficient_text(name, value) for name, value in coefficients.items()), fontsize=9)
    if record is not None:
        record.update(_drawn(figure, (left, right)))
    return svg_text(figure, SALT)


def render_statistics(records: Mapping[str, object]) -> Mapping[str, str]:
    """The SVG of every pair under every convention, by file name, drawn from the evidence and the event set's values."""
    if is_stub_record(records):
        return {}
    conventions = evidence_conventions(records)
    ties = evidence_tie_rule(records)
    values = event_values(records)
    drawn: dict[str, str] = {}
    for event_class, body in evidence_classes(records).items():
        positions = as_mapping(body.get("positions"), f"{EVIDENCE_RECORD} classes.{event_class}.positions")
        for pair in evidence_pairs(body, event_class):
            first, second = pair_members(pair, event_class)
            coefficients = as_mapping(pair.get("coefficients"), "pair coefficients")
            column = values.get(event_class, {})
            for convention in conventions:
                table = as_mapping(
                    as_mapping(positions.get(convention), f"positions.{convention}").get(ties),
                    f"positions.{convention}.{ties}",
                )
                drawn[figure_name(event_class, first, second, convention)] = statistic_pair(
                    first,
                    second,
                    convention=convention,
                    ties=ties,
                    positions=(table.get(first, {}), table.get(second, {})),
                    values=(column.get(first, {}), column.get(second, {})),
                    coefficients=coefficients,
                )
    return drawn
