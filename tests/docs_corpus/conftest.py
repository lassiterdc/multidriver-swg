"""The documentation corpus directory's collection hook: every test here joins the corpus job.

A page check is a test that runs a documentation page, so it belongs to the job that runs on every
push and needs no bookkeeping of its own. This hook adds the `docs_corpus` marker to every collected
item whose path is under this directory, which is the one statement of membership: a test placed here
is selected by `-m docs_corpus` without carrying a marker, and a test removed from here leaves the
selection with it. A marker written on the test itself would be a second statement that drifts.
"""

from __future__ import annotations

from collections.abc import Iterable
from pathlib import Path

import pytest

DIRECTORY = Path(__file__).resolve().parent


def pytest_collection_modifyitems(config: pytest.Config, items: Iterable[pytest.Item]) -> None:
    """Add the corpus marker to every item whose file is under this directory."""
    for item in items:
        path = Path(item.path).resolve()
        if DIRECTORY in path.parents and item.get_closest_marker("docs_corpus") is None:
            item.add_marker(pytest.mark.docs_corpus)
