"""Refusals of the design-storm set assembly that no published table could show."""

from __future__ import annotations

from pathlib import Path

import pytest

from multidriver_swg.monte_carlo_design_storms import catalog_contract as contract
from multidriver_swg.monte_carlo_design_storms import ledger
from multidriver_swg.monte_carlo_design_storms.catalog_set import design_storm_set
from tests.monte_carlo_design_storms.test_catalog_set import TABLE, _run


def test_a_synthesis_outcome_of_an_event_the_sampler_does_not_hold_is_refused_by_name(tmp_path: Path) -> None:
    files, design, _ = _run(tmp_path, names=("fixed",))
    path = files[ledger.ATTEMPTS_FILE]
    first, *rest = ledger.AttemptLedger.from_bytes(path.read_bytes()).rows
    path.write_bytes(ledger.AttemptLedger(rest).serialize())

    with pytest.raises(contract.CatalogContractError, match=first["design_event_id"]) as refusal:
        design_storm_set(design, TABLE, files)
    assert refusal.value.name == contract.CONTRADICTORY_LINK
