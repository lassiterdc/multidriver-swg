"""What every figure of the decision views shares: the SVG text of a figure, and the record of what it drew.

`svg_text` writes a figure with a fixed hash salt and no date metadata, so equal inputs give equal bytes and a rerun
does not change the report. `_drawn` reads back the data a scatter figure drew, so a caller can compare the data and not
the picture.
"""

from __future__ import annotations

import io

import numpy as np
from matplotlib import rc_context
from matplotlib.colors import to_hex
from matplotlib.figure import Figure


def _drawn(figure: Figure, panels: tuple) -> dict:
    return {
        "suptitle": figure.get_suptitle(),
        "caption": figure.get_supxlabel(),
        "size": [float(item) for item in figure.get_size_inches()] + [float(figure.get_dpi())],
        "panels": [
            {
                "title": axes.get_title(),
                "xlabel": axes.get_xlabel(),
                "ylabel": axes.get_ylabel(),
                "scatter": [float(item) for item in np.asarray(axes.collections[0].get_offsets(), dtype=float).ravel()],
                "scatter_colour": to_hex(axes.collections[0].get_facecolor()[0], keep_alpha=True),
                "xlim": [float(item) for item in axes.get_xlim()],
                "ylim": [float(item) for item in axes.get_ylim()],
            }
            for axes in panels
        ],
    }


def svg_text(figure: Figure, salt: str) -> str:
    """The SVG text of `figure`, with `salt` as the hash salt of its element identifiers and no date in it."""
    buffer = io.StringIO()
    with rc_context({"svg.hashsalt": salt, "svg.fonttype": "none"}):
        figure.savefig(buffer, format="svg", metadata={"Date": None})
    return buffer.getvalue()
