"""Check that no start and no row body keeps or writes a stub output in a run that did not ask for the stub graph."""

from __future__ import annotations

from pathlib import Path

import pytest

from multidriver_swg.run_configuration.main_configuration import ComputeSystemTables
from multidriver_swg.run_configuration.provenance import ImplementationIdentity
from multidriver_swg.workflow.graph import rule_named
from multidriver_swg.workflow.rule_bodies import RuleContext, body_for
from multidriver_swg.workflow.run_start import RUN_START_FILE, RunStart
from multidriver_swg.workflow.stubs import StubBodyError
from tests.workflow.conftest import ToolkitCopy, baseline_compute_system_tables
from tests.workflow.test_requests import _ALLOCATION_TABLE, _estate


def test_a_cluster_engine_command_forces_the_rows_left_on_the_rebuild_list(
    tmp_path: Path, toolkit_copy: ToolkitCopy, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Property: the cluster engine job passes every row left on the rebuild list to `--forcerun`."""
    from multidriver_swg.run_configuration.main_configuration import MainConfiguration
    from multidriver_swg.workflow import attempt, modes

    estate = _estate(tmp_path, toolkit_copy, mode="1_job_many_srun_tasks", table=_ALLOCATION_TABLE)
    row = "observed_record_pre_selection"
    configuration = MainConfiguration.load(estate.configuration)
    command = modes.cluster_engine_command(
        configuration,
        identity="mswg000000000000",
        snakefile=toolkit_copy.snakefile,
        run_output=estate.run_output,
        pending=(row,),
    )
    assert command[command.index("--forcerun") + 1] == row
    assert attempt.attempt_batch_script(
        configuration,
        identity="mswg000000000000",
        number=1,
        snakefile=toolkit_copy.snakefile,
        run_output=estate.run_output,
        log_path=estate.run_output / "engine.log",
    ).endswith("\n")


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
