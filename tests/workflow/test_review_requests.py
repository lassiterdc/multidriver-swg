"""Review checks of the one-allocation mode, run through the real engine.

The chunk's own time-limit check calls the row runner directly. The first check here submits the mode
table's batch script, so the watcher ends a row the engine launched, and the engine's own handling of that
death is what decides whether a finished output survives. The second runs the chunk's own waiting check
and requires each of its rows to last long enough that running beside another would be seen.
"""

from __future__ import annotations

import os
import time
from dataclasses import replace
from pathlib import Path

import pytest

from multidriver_swg.run_configuration.main_configuration import MainConfiguration
from tests.workflow.conftest import commit_all, committed_copy, write_record
from tests.workflow.test_requests import (
    ROW_A,
    ROW_B,
    ROW_C,
    SLURM_ACCOUNT,
    _allocation_script,
    _estate,
    _run_allocation,
)
from tests.workflow.test_requests import (
    test_allocation_two_rows_that_fit_run_together_and_a_third_waits as waiting_check,
)
from tests.workflow.test_ruling_stop import stubbed_bodies

_BODIES = f"""

def _overrun_stub():
    def run(context):
        import subprocess as _subprocess
        import sys as _sys
        import time as _time
        from pathlib import Path as _Path

        for output in context.outputs:
            _Path(output).parent.mkdir(parents=True, exist_ok=True)
            _Path(output).write_bytes(b"partial")
        worker = _subprocess.Popen([_sys.executable, "-c", "import time; time.sleep(60)"])
        _Path("worker.pid").write_text(str(worker.pid), encoding="utf-8")
        _time.sleep(60)
        return None

    return RuleBody("overrun-stub", run)


def _quick_stub():
    def run(context):
        from pathlib import Path as _Path

        for output in context.outputs:
            _Path(output).parent.mkdir(parents=True, exist_ok=True)
            _Path(output).write_bytes(b"done")
        return None

    return RuleBody("quick-stub", run)


RULE_BODIES["{ROW_A}"] = _overrun_stub()
RULE_BODIES["{ROW_C}"] = _quick_stub()
"""


def test_allocation_the_engine_leaves_no_output_of_a_row_that_passed_its_time(tmp_path: Path):
    """Property: under the real engine an overrunning row fails the job, its worker dies and its partial output is gone."""
    toolkit = stubbed_bodies(committed_copy(tmp_path / "toolkit"))
    bodies = toolkit.package / "workflow" / "rule_bodies.py"
    bodies.write_text(bodies.read_text(encoding="utf-8") + _BODIES, encoding="utf-8")
    # One request minute lasts five seconds in this copy, so the row's one-minute limit passes within the test.
    watcher = toolkit.package / "workflow" / "requests.py"
    source = watcher.read_text(encoding="utf-8")
    assert "SECONDS_PER_MINUTE = 60\n" in source
    watcher.write_text(source.replace("SECONDS_PER_MINUTE = 60\n", "SECONDS_PER_MINUTE = 5\n"), encoding="utf-8")
    toolkit = replace(toolkit, commit=commit_all(toolkit.root, "the overrunning stub body"))
    table = f"""
[slurm]
partition = "standard"
account = "{SLURM_ACCOUNT}"

[slurm.default]
cpus = 1
memory_mb = 2000
time_minutes = 30

[slurm.rows.{ROW_A}]
time_minutes = 1

[slurm.allocation]
cpus = 3
memory_mb = 9000
time_minutes = 120
engine_cpus = 1
engine_memory_mb = 1000
"""
    estate = _estate(tmp_path, toolkit, mode="1_job_many_srun_tasks", table=table)
    write_record(estate, [f"{ROW_A}/pre_selection.json", f"{ROW_C}/selection_summary.html"], stub_graph=True)
    _allocation_script(MainConfiguration.load(estate.configuration), toolkit, estate)

    started = time.monotonic()
    completed, _ = _run_allocation(estate, tmp_path)

    log = (estate.run_output / "engine.log").read_text(encoding="utf-8")
    assert completed.returncode != 0, log
    assert time.monotonic() - started < 55, "the overrunning row ran out its own sleep instead of being ended"
    assert not (estate.run_output / ROW_A / "pre_selection.json").exists(), log
    assert not (estate.run_output / ROW_A / "implementation_identity.json").exists(), log
    worker_pid = int((estate.run_output / "worker.pid").read_text(encoding="utf-8"))
    try:
        os.kill(worker_pid, 0)
    except ProcessLookupError:
        pass
    else:
        pytest.fail(f"the row's worker {worker_pid} outlived the row")


def test_each_row_of_the_waiting_check_lasts_long_enough_to_be_seen_beside_another(tmp_path: Path):
    """Property: a disjoint-intervals claim needs intervals with length, so no timed row ends as soon as it starts."""
    waiting_check(tmp_path)

    run_output = tmp_path / "run-estate"
    lengths = {
        row: float((run_output / f"{row}.end").read_text(encoding="utf-8"))
        - float((run_output / f"{row}.start").read_text(encoding="utf-8"))
        for row in (ROW_A, ROW_B, ROW_C)
    }
    assert min(lengths.values()) >= 1.0, f"a timed row is near-instant, so an overlap can go unseen: {lengths}"
