"""Review of the split rows: what a row returns or raises does not depend on the CPUs it was given."""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from multidriver_swg.dispatch import SideSelection
from multidriver_swg.marginal_distribution_fitting.candidate_fitting import fit_candidates
from multidriver_swg.run_configuration.main_configuration import MarginalDistributionFittingConfiguration
from multidriver_swg.run_configuration.seed_propagation import seed_keyring
from multidriver_swg.timeseries_synthesis.admission import PreflightInputs
from multidriver_swg.timeseries_synthesis.orchestrator import (
    Candidate,
    RunInputs,
    SnapshotGuardReached,
    SynthesisRunFailure,
    synthesize,
)
from tests.timeseries_synthesis.test_orchestrator import ARM, FORM, LEGACY, UNITS, _input, log  # noqa: F401


def _guarded(unit):
    raise SnapshotGuardReached("the_guard")


def test_a_reached_snapshot_guard_raises_the_run_failure(log) -> None:  # noqa: F811
    """`synthesize` states `SynthesisRunFailure` with its record."""
    candidates = [
        Candidate(
            form=FORM,
            arm=ARM,
            input=_input(name),
            provenance_record_id="prov",
            provenance_record_sha256="ab" * 32,
            compose=_guarded,
            design_event_id=name,
            units=("a",),
        )
        for name in ("X", "Y")
    ]
    inputs = RunInputs((PreflightInputs(FORM, ARM),), LEGACY, UNITS, return_level=candidates)
    with pytest.raises(SynthesisRunFailure) as raised:
        synthesize(inputs, None, log)
    assert raised.value.record.detail == "the_guard"


def test_a_class_whose_events_state_no_statistic_keeps_its_entry_in_the_candidate_record(tmp_path: Path) -> None:
    """Every class of the event set has an entry with its event count, as before the row was split."""
    events = [{"id": f"r{i}", "class": "rain", "statistics": {"peak": 1.0 + 0.1 * i}} for i in range(12)]
    events.append({"id": "s0", "class": "surge", "statistics": {}})
    path = tmp_path / "event_set.json"
    path.write_text(json.dumps({"events": events}), encoding="utf-8")
    table = MarginalDistributionFittingConfiguration(
        fit_metric_set="legacy-scales", gof_pvalue_calibration="legacy-screen", pvalue_thresholds=(0.05, 0.1)
    )
    record = fit_candidates(path, table, SideSelection(), seed_keyring(7, "marginal_distribution_fitting", {}))
    assert record["classes"]["surge"] == {"events": 1, "statistics": {}}
