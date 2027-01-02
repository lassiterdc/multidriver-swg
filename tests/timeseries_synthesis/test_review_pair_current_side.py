"""Independent checks of the synthesis run's registration as the current side of the two legacy-cell pairs.

The pair registry, a static scan of the source, the divergence ledger and the declared pair count are read
against each other, so a pair that one of them misses is visible.
"""

from __future__ import annotations

import importlib
import inspect
from pathlib import Path

import pytest

from multidriver_swg import divergence_ledger, pairs
from multidriver_swg.timeseries_synthesis import legacy_cells, orchestrator
from tests.correspondence import divergence, pair_scan

FILL_PAIR = "timeseries-synthesis.fill_and_extend"
FINALISING_PAIR = "timeseries-synthesis.finalising_cell"
LEGACY_OF = {FILL_PAIR: "legacy_fill_and_extend", FINALISING_PAIR: "legacy_finalising_cell"}
PACKAGE_DIR = Path(pairs.__file__).resolve().parent


def _resolve(dotted: str):
    module, _, name = dotted.partition(":")
    return getattr(importlib.import_module(module), name)


def _ledger_pair(pair_id: str) -> dict:
    entries = [entry for entry in divergence_ledger.load().pairs if entry["id"] == pair_id]
    assert len(entries) == 1
    return entries[0]


def _import_every_pair_module() -> None:
    for path in PACKAGE_DIR.rglob("*.py"):
        if "pair_side(" in path.read_text(encoding="utf-8"):
            relative = path.relative_to(PACKAGE_DIR.parent).with_suffix("")
            importlib.import_module(".".join(relative.parts))


@pytest.mark.parametrize("pair_id", [FILL_PAIR, FINALISING_PAIR])
def test_the_registry_holds_exactly_the_legacy_function_and_the_run_for_each_pair(pair_id):
    _import_every_pair_module()
    sides = pairs.registered_pairs()[pair_id]

    assert set(sides) == {pairs.PRE_REFACTOR, pairs.CURRENT}
    assert sides[pairs.CURRENT] is orchestrator.synthesize
    assert sides[pairs.PRE_REFACTOR] is getattr(legacy_cells, LEGACY_OF[pair_id])
    assert sides[pairs.CURRENT] is not sides[pairs.PRE_REFACTOR]


@pytest.mark.parametrize("pair_id", [FILL_PAIR, FINALISING_PAIR])
def test_the_ledger_entry_names_the_functions_the_registry_holds(pair_id):
    _import_every_pair_module()
    entry = _ledger_pair(pair_id)
    sides = pairs.registered_pairs()[pair_id]

    assert _resolve(entry["current"]["function"]) is sides[pairs.CURRENT]
    assert _resolve(entry["pre_refactor"]["function"]) is sides[pairs.PRE_REFACTOR]
    assert entry["diverges"] is True
    for side in (entry["current"], entry["pre_refactor"]):
        assert side["function"] in side["functions"]
        for function in side["functions"]:
            assert callable(_resolve(function))


def test_registering_the_run_leaves_its_signature_and_identity_unchanged():
    parameters = list(inspect.signature(orchestrator.synthesize).parameters)

    assert parameters == ["run_inputs", "configuration", "keyring", "cpus"]
    assert orchestrator.synthesize.__module__ == "multidriver_swg.timeseries_synthesis.orchestrator"
    assert not hasattr(orchestrator.synthesize, "__wrapped__")


def test_the_run_is_declared_as_the_current_side_of_exactly_these_two_pairs_in_source():
    scan = pair_scan.scan_pairs(PACKAGE_DIR)

    assert scan.findings == []
    run_site = scan.pairs[FILL_PAIR][pairs.CURRENT][:2]
    assert run_site[0].endswith("timeseries_synthesis/orchestrator.py")
    assert run_site[1] == "synthesize"
    declared_on_run = sorted(
        pair_id for pair_id, sides in scan.pairs.items() if sides.get(pairs.CURRENT, ("", "", 0))[:2] == run_site
    )
    assert declared_on_run == [FILL_PAIR, FINALISING_PAIR]


def test_registry_scan_ledger_and_declared_count_agree():
    _import_every_pair_module()
    scan = pair_scan.scan_pairs(PACKAGE_DIR)
    ledger_ids = sorted(entry["id"] for entry in divergence_ledger.load().pairs)

    assert pair_scan.registry_mismatch(scan, pairs.registered_pairs(), pairs.EXPECTED_PAIR_COUNT) == []
    assert sorted(scan.pairs) == ledger_ids
    assert len(ledger_ids) == pairs.EXPECTED_PAIR_COUNT


def test_the_detector_finds_no_disagreement_between_the_ledger_fingerprints_and_the_source():
    report = divergence.detect()

    assert report.findings == []
