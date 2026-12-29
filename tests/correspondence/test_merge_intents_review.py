"""Reviewer test of the repair: the two merges kept both intents of `extent.py`, and the root names agree across the documents.

Each assertion is read from the tree by behaviour or by file, not by the chunk's own tests.
"""

import inspect
import re

import pytest

import multidriver_swg
from tests.correspondence import extent, ledger, port_state

pytestmark = pytest.mark.state_check

ROOT = extent.REPO_ROOT


def test_extent_keeps_the_sibling_marker_and_section_intent_and_this_runs_split_intent():
    """Property: `extent` has the sibling's `is_marker`, `sections`, `section_of` and this run's splits, `root` keyword and refusals.

    Why: the merge conflicted in this file and was resolved by keeping both sides. Killed by: dropping either side's
    hunk (a missing name or keyword). Second correct implementation: reading each name from the module source.
    """
    assert extent.is_marker("#%%") and extent.is_marker("# %% cell") and not extent.is_marker("#  %%")
    assert callable(extent.sections) and callable(extent.section_of)
    assert extent.SPLITS_PATH.as_posix() == "tests/correspondence/unit_splits.toml"
    assert inspect.signature(extent.extents).parameters["root"].kind is inspect.Parameter.KEYWORD_ONLY
    text = "#%%\na = 1\nb = 2\n"
    found, counts = extent.extents("_x.py", text, root=ROOT)
    assert counts["refused"] == [] and counts["units"] == len(found)
    for call in (ledger, port_state):
        assert "root=root" in inspect.getsource(call), call.__name__


def test_the_marker_regex_is_used_everywhere_the_marker_prefix_was():
    """Property: no `startswith(MARKER)` remains in `extent.py`, so a one-space marker is a cell marker in every rule part."""
    source = inspect.getsource(extent)
    assert "startswith(MARKER)" not in source


def test_the_root_names_are_twenty_one_in_every_document_that_lists_them():
    """Property: `__all__`, the README, the usage page and the API page agree on twenty-one sorted names."""
    names = list(multidriver_swg.__all__)
    assert len(names) == 21 and names == sorted(names)
    readme = (ROOT / "README.md").read_text(encoding="utf-8")
    usage = (ROOT / "docs/usage.md").read_text(encoding="utf-8")
    api = (ROOT / "docs/api.md").read_text(encoding="utf-8")
    assert "twenty-one modules and subpackages" in readme and "twenty-one modules and subpackages" in usage
    assert re.findall(r"^::: multidriver_swg\.(\w+)$", api, flags=re.M) == names
    for name in names:
        assert f"`{name}`" in readme, name
