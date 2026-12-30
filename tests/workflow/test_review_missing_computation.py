"""Check that no start and no row body keeps or writes a stub output in a run that did not ask for the stub graph."""

from __future__ import annotations

import json
from pathlib import Path

import pytest

import multidriver_swg.workflow.cli as cli
from multidriver_swg.run_configuration.main_configuration import ComputeSystemTables
from multidriver_swg.run_configuration.provenance import ImplementationIdentity
from multidriver_swg.workflow.graph import rule_named
from multidriver_swg.workflow.missing_computation import REBUILD_PENDING_FILE, REBUILD_PENDING_RULE
from multidriver_swg.workflow.modes import BATCH_SCRIPT_NAME
from multidriver_swg.workflow.rule_bodies import RuleContext, body_for
from multidriver_swg.workflow.run_start import RUN_START_FILE, RunStart
from multidriver_swg.workflow.stubs import StubBodyError
from tests.workflow.conftest import ToolkitCopy, baseline_compute_system_tables
from tests.workflow.test_requests import _ALLOCATION_TABLE, _estate


def test_a_one_allocation_start_forces_the_rows_left_on_the_rebuild_list(
    tmp_path: Path, toolkit_copy: ToolkitCopy, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Property: every start passes all listed rows to `--forcerun`, also when the engine line is in a batch script."""
    estate = _estate(tmp_path, toolkit_copy, mode="1_job_many_srun_tasks", table=_ALLOCATION_TABLE)
    row = "observed_record_pre_selection"

    def prepare(configuration, configuration_path):
        document = {"format": REBUILD_PENDING_RULE, "rows": {row: "token"}}
        (estate.run_output / REBUILD_PENDING_FILE).write_text(json.dumps(document), encoding="utf-8")

    def submit(*args, **kwargs):
        raise OSError("not submitted by this test")

    monkeypatch.setattr(cli, "prepare_run", prepare)
    monkeypatch.setattr(cli, "_run_engine", submit)
    with pytest.raises(OSError, match="not submitted"):
        cli.main([str(estate.configuration)])

    script = (estate.run_output / BATCH_SCRIPT_NAME).read_text(encoding="utf-8")
    assert f"--forcerun {row}" in script


@pytest.mark.parametrize("row", ["dependence_modelling", "timeseries_synthesis"])
def test_a_registered_body_does_not_write_stub_outputs_in_a_run_that_did_not_ask_for_them(
    row: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Property: empty upstream files in a real run refuse the row; they are not passed on under a real identity."""
    monkeypatch.chdir(tmp_path)
    RunStart(
        main_configuration=str(tmp_path / "run.toml"),
        targets=("stub/out.json",),
        selection=None,
        judgement="kept-absent",
        compute_system_tables=ComputeSystemTables.from_document(baseline_compute_system_tables(), "test"),
    ).write(tmp_path / RUN_START_FILE)
    rule = rule_named(row)
    inputs = tuple(tmp_path / "upstream" / name for name in rule.reads)
    for path in inputs:
        path.parent.mkdir(exist_ok=True)
        path.touch()
    outputs = tuple(tmp_path / row / name for name in rule.outputs)
    (tmp_path / row).mkdir()
    body = body_for(row)
    context = RuleContext(
        row, rule.system, inputs, outputs, ImplementationIdentity(rule.system, body.implementation, "x", ())
    )

    with pytest.raises(StubBodyError):
        body.run(context)
    assert not any(path.exists() for path in outputs)
