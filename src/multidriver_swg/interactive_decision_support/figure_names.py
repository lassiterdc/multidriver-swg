"""The file names of the decision views' figures, in a module that draws nothing.

A figure's file name is stated once, here, so the adapter that names a figure in a comparison unit and the renderer
that writes it cannot disagree, and so an adapter can name a figure without importing any drawing code. Each name is a
readable part, the identifiers with every character outside letters, digits, dot, underscore and hyphen replaced, then
a digest of the exact identifiers, so two identifiers that read alike never share a file.
"""

from __future__ import annotations

import hashlib
import re

FIGURE_SUFFIX = ".svg"

_UNSAFE = re.compile(r"[^A-Za-z0-9._-]+")


def _named(parts: tuple[str, ...]) -> str:
    digest = hashlib.sha256("\x00".join(parts).encode("utf-8")).hexdigest()[:10]
    readable = _UNSAFE.sub("_", "-".join(parts))
    return f"{readable}-{digest}{FIGURE_SUFFIX}"


def figure_name(event_class: str, first: str, second: str, convention: str) -> str:
    """The file name of the figure of the pair `first`, `second` of `event_class` under `convention`."""
    return _named((event_class, first, second, convention))


def candidate_figure_name(row_key: str, key: tuple[str, ...] | str, identifier: str) -> str:
    """The file name of the figure of one candidate of the row `row_key`, under its choice key `key`.

    `key` is the candidate's choice key, or one text for a row whose key is a single field. The name has the same
    readable-plus-digest form as a pair's, so a one-member comparison unit names its figure the way a pair does.
    """
    key_parts = (key,) if isinstance(key, str) else tuple(key)
    return _named((row_key, *key_parts, identifier))


__all__ = ["FIGURE_SUFFIX", "candidate_figure_name", "figure_name"]
