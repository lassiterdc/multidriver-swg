"""The decision views' figures, drawn as SVG text so a view directory holds them as plain files.

`statistic_pair` draws one pair of statistics of an event class under one plotting-positions convention: the positions
of the pair's events as a scatter, and beside it the same events' values as a scatter, captioned with every
correlation coefficient of the pair. `figure_name` is the one file name a figure of a pair and convention is written
under, so the adapter that names a figure and the row body that writes it cannot disagree.

Nothing here reads a record or draws a random number: a figure is a function of what it is handed.
"""

from __future__ import annotations

import hashlib
import io
import re
from collections.abc import Mapping

from matplotlib import rc_context
from matplotlib.figure import Figure

FIGURE_SUFFIX = ".svg"

_UNSAFE = re.compile(r"[^A-Za-z0-9._-]+")


def figure_name(event_class: str, first: str, second: str, convention: str) -> str:
    """The file name of the figure of the pair `first`, `second` of `event_class` under `convention`.

    The readable part is the identifiers with every character outside letters, digits, dot, underscore and hyphen
    replaced; the digest of the exact identifiers follows it, so two identifiers that read alike never share a file.
    """
    digest = hashlib.sha256("\x00".join((event_class, first, second, convention)).encode("utf-8")).hexdigest()[:10]
    readable = _UNSAFE.sub("_", f"{event_class}-{first}-{second}-{convention}")
    return f"{readable}-{digest}{FIGURE_SUFFIX}"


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
) -> str:
    """The SVG text of one pair's positions scatter beside its values scatter, captioned with every coefficient.

    `positions` and `values` each hold the pair's two statistics, `first` then `second`, as event identifier to
    number. The scatters hold the events both statistics have a value for. `coefficients` is method name to
    coefficient, or None where the method leaves it undefined, in the order the caption lists them.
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
    buffer = io.StringIO()
    # Fixed salt and no date metadata: the same inputs give the same bytes, so a rerun does not change the report.
    with rc_context({"svg.hashsalt": "ids-statistic-pair", "svg.fonttype": "none"}):
        figure.savefig(buffer, format="svg", metadata={"Date": None})
    return buffer.getvalue()


__all__ = ["FIGURE_SUFFIX", "figure_name", "statistic_pair"]
