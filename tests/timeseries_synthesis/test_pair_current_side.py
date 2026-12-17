"""The two legacy synthesis cells each pair with the synthesis run as their current side."""

from __future__ import annotations

import importlib
from pathlib import Path

import pytest

from multidriver_swg import pairs
from multidriver_swg.timeseries_synthesis import legacy_cells, orchestrator

FILL_PAIR = "timeseries-synthesis.fill_and_extend"
FINALISING_PAIR = "timeseries-synthesis.finalising_cell"


@pytest.mark.parametrize(
    ("pair", "legacy"),
    [(FILL_PAIR, legacy_cells.legacy_fill_and_extend), (FINALISING_PAIR, legacy_cells.legacy_finalising_cell)],
)
def test_each_legacy_cell_pairs_with_the_synthesis_run_as_its_current_side(pair, legacy):
    sides = pairs.registered_pairs()[pair]

    assert sides[pairs.CURRENT] is orchestrator.synthesize
    assert sides[pairs.PRE_REFACTOR] is legacy


def test_the_declared_pair_count_equals_the_pairs_the_package_registers():
    package = Path(importlib.import_module("multidriver_swg").__file__).parent
    for path in package.rglob("*.py"):
        if "pair_side(" in path.read_text(encoding="utf-8"):
            relative = path.relative_to(package.parent).with_suffix("")
            importlib.import_module(".".join(relative.parts))

    assert len(pairs.registered_pairs()) == pairs.EXPECTED_PAIR_COUNT
