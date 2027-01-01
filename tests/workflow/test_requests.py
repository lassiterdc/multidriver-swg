"""Check the machine file's per-row requests and their use in both cluster modes.

The request tables state one default and a named row's override of any field; this module checks the
resolution those tables give, the refusals the pre-run step makes from them, the engine options that turn
each request into a row's `threads`, `mem_mb` and `runtime`, the `{row}/granted.json` record the row
runner writes, the watcher that ends a row passing its time in the one-allocation mode, and that changing
a request rebuilds nothing.

The cluster-mode checks run the real engine over a committed copy of the toolkit: under `batch_job` through
the SLURM shim, whose call record is the evidence for each row's submission request; under
`1_job_many_srun_tasks` through the mode table's own batch script and the shim's synchronous `sbatch --wait`.
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
import time
from dataclasses import replace
from pathlib import Path

import pytest

from multidriver_swg.run_configuration.main_configuration import (
    EventOccurrenceModellingConfiguration,
    LocalConfiguration,
    MainConfiguration,
    MarginalDistributionFittingConfiguration,
    ResourceOverride,
    ResourceRequest,
    SlurmConfiguration,
)
from multidriver_swg.workflow import modes, pre_run, requests
from multidriver_swg.workflow.graph import GRAPH
from tests.workflow.conftest import (
    PROJECT,
    REPO_ROOT,
    Estate,
    ToolkitCopy,
    bind_three_keys,
    commit_all,
    committed_copy,
    configuration_text,
    run_engine,
    write_record,
)
from tests.workflow.test_ruling_stop import stubbed_bodies

SHIM = Path(__file__).resolve().parent / "slurm_shim"

# Two rows that read nothing in the design-less graph and one that can use several CPUs; each runs the
# stub body in the stubbed copy, so the cluster checks build only their own outputs.
ROW_A = "observed_record_pre_selection"
ROW_B = "monte_carlo_design_storms"
ROW_C = "selection_summary"

SLURM_ACCOUNT = "shim"

_SLURM_TABLE = f"""
[slurm]
partition = "standard"
account = "{SLURM_ACCOUNT}"
jobs = 4

[slurm.default]
cpus = 1
memory_mb = 2000
time_minutes = 30

[slurm.rows.{ROW_A}]
memory_mb = 3000
time_minutes = 20

[slurm.rows.{ROW_B}]
cpus = 2
memory_mb = 4000
time_minutes = 40

[slurm.engine]
cpus = 1
memory_mb = 1000
time_minutes = 60
"""

_ALLOCATION_TABLE = f"""
[slurm]
partition = "standard"
account = "{SLURM_ACCOUNT}"

[slurm.default]
cpus = 1
memory_mb = 2000
time_minutes = 30

[slurm.rows.{ROW_A}]
memory_mb = 3000
time_minutes = 20

[slurm.rows.{ROW_B}]
cpus = 2
memory_mb = 4000
time_minutes = 40

[slurm.allocation]
cpus = 4
memory_mb = 9000
time_minutes = 120
engine_cpus = 1
engine_memory_mb = 1000
"""


def _estate(tmp_path: Path, toolkit: ToolkitCopy, *, mode: str, table: str, name: str = "estate") -> Estate:
    """Write an estate whose configuration is in `mode` with `table` as its `[slurm]` overlay."""
    root = tmp_path / name
    project_directory = root / "projects" / "smoke"
    project_directory.mkdir(parents=True)
    (root / "config").mkdir(parents=True)
    run_output = tmp_path / f"run-{name}"
    run_output.mkdir()

    bindings = root / "config" / "paths_test.toml"
    bindings.write_text(
        'rule = "path-bindings:1"\n\n[paths]\n'
        f'"{PROJECT}.project_directory" = "{project_directory}"\n'
        f'"{PROJECT}.run_output" = "{run_output}"\n'
        f'"{PROJECT}.selection" = "{project_directory / "selection.toml"}"\n',
        encoding="utf-8",
    )
    (project_directory / "toolkit_revision.toml").write_text(
        f'rule = "toolkit-revision:1"\ncommit = "{toolkit.commit}"\n', encoding="utf-8"
    )
    configuration = root / "config" / "run.toml"
    configuration.write_text(
        configuration_text(
            estate_root=root,
            bindings="config/paths_test.toml",
            project=PROJECT,
            mode=mode,
            overlay={"local": "[local]\ncores = 1\n" if mode == "local" else None, "slurm": table},
        ),
        encoding="utf-8",
    )
    return Estate(
        root=root,
        project_directory=project_directory,
        configuration=configuration,
        bindings=bindings,
        run_output=run_output,
    )


def _grants(estate: Estate, *rows: str) -> dict[str, dict[str, object]]:
    """Read each named row's grant from the run output."""
    return {
        row: json.loads((estate.run_output / row / requests.GRANTED_FILE).read_text(encoding="utf-8")) for row in rows
    }


def _allocation_script(configuration: MainConfiguration, toolkit: ToolkitCopy, estate: Estate) -> str:
    """Write the allocation's script with the mode table's own builder and return its text."""
    script = modes.engine_batch_script(
        configuration,
        snakefile=toolkit.snakefile,
        run_output=estate.run_output,
        log_path=estate.run_output / "engine.log",
    )
    (estate.run_output / modes.BATCH_SCRIPT_NAME).write_text(script, encoding="utf-8")
    return script


def _run_allocation(estate: Estate, tmp_path: Path) -> tuple[subprocess.CompletedProcess[str], str]:
    """Run the written allocation script through the shim's synchronous submission and return it with the call record."""
    record = tmp_path / "calls.txt"
    environment = dict(os.environ)
    environment["PATH"] = str(SHIM) + os.pathsep + environment.get("PATH", "")
    environment["SHIM_STATE_DIR"] = str(tmp_path / "slurm_state")
    environment["SHIM_CALL_RECORD"] = str(record)
    environment["SHIM_JOB_OUTPUT"] = str(tmp_path / "job_output.log")
    environment["XDG_CACHE_HOME"] = str(tmp_path / "cache")
    completed = subprocess.run(
        ["sbatch", "--wait", str(estate.run_output / modes.BATCH_SCRIPT_NAME)],
        cwd=estate.run_output,
        env=environment,
        capture_output=True,
        text=True,
        check=False,
    )
    return completed, record.read_text(encoding="utf-8") if record.is_file() else ""


def test_row_requests_take_the_default_and_the_named_override_field_by_field() -> None:
    """Property: a named row's override wins field by field over the default and absent fields keep the default."""
    configuration = MainConfiguration(
        rule="main-configuration:1",
        estate_root="/estate",
        bindings="config/paths.toml",
        project="smoke.run",
        mode="batch_job",
        seed=12345,
        marginal_distribution_fitting=_tables()[0],
        event_occurrence_modelling=_tables()[1],
        slurm=_slurm(
            default=ResourceRequest(cpus=4, memory_mb=2000, time_minutes=60),
            rows={ROW_B: ResourceOverride(cpus=2, memory_mb=5000), ROW_C: ResourceOverride(time_minutes=10)},
        ),
    )

    resolved = requests.resolve_requests(configuration, GRAPH)

    assert resolved[ROW_B] == requests.RowRequest(cpus=2, memory_mb=5000, time_minutes=60)
    assert resolved[ROW_C] == requests.RowRequest(cpus=1, memory_mb=2000, time_minutes=10)
    assert resolved[ROW_A] == requests.RowRequest(cpus=1, memory_mb=2000, time_minutes=60)
    multi = (rule for rule in GRAPH if rule.multi_cpu)
    assert all(resolved[rule.name].cpus == 4 for rule in multi if rule.name not in (ROW_B,))


def _tables():
    """The two compute-system tables every direct configuration carries."""
    return (
        MarginalDistributionFittingConfiguration(
            fit_metric_set="legacy-scales",
            gof_pvalue_calibration="legacy-screen",
            pvalue_thresholds=(0.05, 0.1),
        ),
        EventOccurrenceModellingConfiguration(
            year_start="01-01",
            missing_day_limit=10,
            synthetic_years=1000,
            reserve=0.5,
            draw_limit=1000000,
        ),
    )


def _slurm(**values):
    """A `SlurmConfiguration` with the connection defaults and `values` applied."""
    base = {
        "partition": "standard",
        "account": SLURM_ACCOUNT,
        "jobs": 4,
        "engine": ResourceRequest(cpus=1, memory_mb=1000, time_minutes=30),
    }
    base.update(values)
    return SlurmConfiguration(**base)


def test_the_engine_arguments_carry_each_rows_request_as_threads_and_resources() -> None:
    """Property: `request_arguments` emits `--set-threads` and `--set-resources` pairs for each row, with the multi-CPU row's own CPU count."""
    configuration = MainConfiguration(
        rule="main-configuration:1",
        estate_root="/estate",
        bindings="config/paths.toml",
        project="smoke.run",
        mode="batch_job",
        seed=12345,
        marginal_distribution_fitting=_tables()[0],
        event_occurrence_modelling=_tables()[1],
        slurm=_slurm(
            default=ResourceRequest(cpus=1, memory_mb=2000, time_minutes=60),
            rows={ROW_B: ResourceOverride(cpus=2, memory_mb=4000, time_minutes=40)},
        ),
    )

    arguments = requests.request_arguments(configuration, GRAPH)

    threads_start = arguments.index("--set-threads")
    resources_start = arguments.index("--set-resources")
    threads = arguments[threads_start + 1 : resources_start]
    resources = arguments[resources_start + 1 :]
    assert f"{ROW_B}=2" in threads
    assert f"{ROW_A}=1" in threads
    assert f"{ROW_B}:mem_mb=4000" in resources
    assert f"{ROW_B}:runtime=40" in resources
    assert f"{ROW_A}:mem_mb=2000" in resources


def test_a_local_configuration_with_no_slurm_table_has_no_request_arguments() -> None:
    """Property: a local configuration with no `[slurm]` table resolves no requests and adds no request option."""
    configuration = MainConfiguration(
        rule="main-configuration:1",
        estate_root="/estate",
        bindings="config/paths.toml",
        project="smoke.run",
        mode="local",
        seed=12345,
        marginal_distribution_fitting=_tables()[0],
        event_occurrence_modelling=_tables()[1],
        local=LocalConfiguration(cores=2),
    )

    assert requests.resolve_requests(configuration, GRAPH) == {}
    assert requests.request_arguments(configuration, GRAPH) == ()
    assert modes.engine_arguments(configuration) == ("--cores", "2")


def test_an_unknown_row_a_multi_cpu_one_cpu_row_and_a_request_that_cannot_fit_are_refused_before_the_start(
    tmp_path: Path, toolkit_copy: ToolkitCopy, estate: Estate, monkeypatch: pytest.MonkeyPatch
):
    """Property: the pre-run step refuses a row name the graph does not hold, several CPUs for a row that cannot use them, and a request larger than the allocation less the engine's share."""
    bind_three_keys(estate, estate.project_directory / "selection.toml")
    monkeypatch.setattr(pre_run, "running_package_directory", lambda: toolkit_copy.package)

    cases = [
        (
            "batch_job",
            _SLURM_TABLE.replace(
                f"[slurm.rows.{ROW_A}]",
                "[slurm.rows.no_such_row]",
            ),
            "slurm.rows.no_such_row",
        ),
        (
            "batch_job",
            _SLURM_TABLE.replace(
                f"[slurm.rows.{ROW_A}]\nmemory_mb = 3000\ntime_minutes = 20",
                f"[slurm.rows.{ROW_A}]\ncpus = 2\nmemory_mb = 3000\ntime_minutes = 20",
            ),
            f"slurm.rows.{ROW_A}.cpus",
        ),
        (
            "1_job_many_srun_tasks",
            _ALLOCATION_TABLE.replace("cpus = 4\nmemory_mb = 9000", "cpus = 2\nmemory_mb = 9000"),
            f"slurm.rows.{ROW_B}.cpus",
        ),
    ]
    for index, (mode, table, expected) in enumerate(cases):
        configuration = estate.configuration
        configuration.write_text(
            configuration_text(
                estate_root=estate.root,
                bindings="config/paths_test.toml",
                project=PROJECT,
                mode=mode,
                overlay={"local": None, "slurm": table},
            ),
            encoding="utf-8",
        )
        loaded = MainConfiguration.load(configuration)
        with pytest.raises(pre_run.PreRunError) as caught:
            pre_run.prepare_run(loaded, configuration)
        assert expected in str(caught.value), index


def test_each_cluster_mode_gives_each_row_its_own_granted_resources_and_one_submission_its_size(
    tmp_path: Path,
):
    """Property: with a default and two named rows of different requests, each row's `granted.json` holds its own CPUs, memory and time in both cluster modes; under `batch_job` the stand-in's record of that row's submission holds the same three; in the one-allocation mode the one submission holds the allocation's size."""
    toolkit = stubbed_bodies(committed_copy(tmp_path / "toolkit"))
    targets = [f"{ROW_A}/pre_selection.json", f"{ROW_B}/design_storm_targets.json"]

    batch_estate = _estate(tmp_path, toolkit, mode="batch_job", table=_SLURM_TABLE, name="batch-estate")
    write_record(batch_estate, targets, stub_graph=True)
    batch_configuration = MainConfiguration.load(batch_estate.configuration)
    calls = tmp_path / "batch_calls.txt"
    completed = subprocess.run(
        [
            sys.executable,
            "-m",
            "snakemake",
            "--snakefile",
            str(toolkit.snakefile),
            "--directory",
            str(batch_estate.run_output),
            "--profile",
            "none",
            "--workflow-profile",
            "none",
            "--rerun-incomplete",
            "--slurm-init-seconds-before-status-checks",
            "1",
            "--seconds-between-status-checks",
            "1",
            *modes.engine_arguments(batch_configuration),
        ],
        cwd=batch_estate.run_output,
        env={
            **{key: value for key, value in os.environ.items() if key != "PYTHONPATH"},
            "XDG_CACHE_HOME": str(tmp_path / "batch-cache"),
            "PATH": str(SHIM) + os.pathsep + os.environ.get("PATH", ""),
            "SHIM_STATE_DIR": str(tmp_path / "batch_state"),
            "SHIM_CALL_RECORD": str(calls),
            "SHIM_JOB_OUTPUT": str(tmp_path / "batch_job_output.log"),
        },
        capture_output=True,
        text=True,
        check=False,
    )
    assert completed.returncode == 0, completed.stderr
    assert _grants(batch_estate, ROW_A, ROW_B) == {
        ROW_A: {"cpus": 1, "memory_mb": 3000, "time_minutes": 20},
        ROW_B: {"cpus": 2, "memory_mb": 4000, "time_minutes": 40},
    }
    recorded = calls.read_text(encoding="utf-8").splitlines()
    submissions = {row: next(line for line in recorded if f"rule_{row}" in line) for row in (ROW_A, ROW_B)}
    assert "--cpus-per-task=1" in submissions[ROW_A]
    assert "--mem 3000" in submissions[ROW_A]
    assert "-t 20" in submissions[ROW_A]
    assert "--cpus-per-task=2" in submissions[ROW_B]
    assert "--mem 4000" in submissions[ROW_B]
    assert "-t 40" in submissions[ROW_B]

    allocation_estate = _estate(
        tmp_path, toolkit, mode="1_job_many_srun_tasks", table=_ALLOCATION_TABLE, name="allocation-estate"
    )
    write_record(allocation_estate, targets, stub_graph=True)
    allocation_configuration = MainConfiguration.load(allocation_estate.configuration)
    script = _allocation_script(allocation_configuration, toolkit, allocation_estate)
    assert "#SBATCH --cpus-per-task=4" in script
    assert "#SBATCH --mem=9000" in script
    assert "#SBATCH --time=120" in script
    assert "--cores 3 --resources mem_mb=8000" in script

    allocation_completed, allocation_calls = _run_allocation(allocation_estate, tmp_path)

    assert allocation_completed.returncode == 0, allocation_completed.stderr
    assert _grants(allocation_estate, ROW_A, ROW_B) == {
        ROW_A: {"cpus": 1, "memory_mb": 3000, "time_minutes": 20},
        ROW_B: {"cpus": 2, "memory_mb": 4000, "time_minutes": 40},
    }
    assert len(allocation_calls.splitlines()) == 1


def test_changing_a_request_rebuilds_nothing(tmp_path: Path):
    """Property: editing a row's request and running again rebuilds no row: outputs, identity and grant keep their bytes and mtimes."""
    toolkit = stubbed_bodies(committed_copy(tmp_path / "toolkit"))
    table = f"""
[slurm]
partition = "standard"
account = "{SLURM_ACCOUNT}"

[slurm.default]
cpus = 1
memory_mb = 2000
time_minutes = 30

[slurm.rows.{ROW_A}]
memory_mb = 3000
"""
    estate = _estate(tmp_path, toolkit, mode="local", table=table)
    write_record(estate, [f"{ROW_A}/pre_selection.json"], stub_graph=True)
    configuration = MainConfiguration.load(estate.configuration)
    first = run_engine(
        toolkit,
        estate,
        cache_root=tmp_path / "cache",
        extra_arguments=requests.request_arguments(configuration, GRAPH),
    )
    assert first.returncode == 0, first.stderr
    directory = estate.run_output / ROW_A
    preserved = {
        path: path.stat().st_mtime_ns
        for path in (
            directory / "pre_selection.json",
            directory / "implementation_identity.json",
            directory / requests.GRANTED_FILE,
        )
    }

    changed = table.replace("memory_mb = 2000", "memory_mb = 5000").replace("time_minutes = 30", "time_minutes = 90")
    estate.configuration.write_text(
        configuration_text(
            estate_root=estate.root,
            bindings="config/paths_test.toml",
            project=PROJECT,
            mode="local",
            overlay={"local": "[local]\ncores = 1\n", "slurm": changed},
        ),
        encoding="utf-8",
    )
    new_configuration = MainConfiguration.load(estate.configuration)
    second = run_engine(
        toolkit,
        estate,
        cache_root=tmp_path / "cache",
        extra_arguments=requests.request_arguments(new_configuration, GRAPH),
    )

    assert requests.request_arguments(new_configuration, GRAPH) != requests.request_arguments(configuration, GRAPH)
    assert second.returncode == 0, second.stderr
    assert preserved == {path: path.stat().st_mtime_ns for path in preserved}
    assert json.loads((directory / requests.GRANTED_FILE).read_text(encoding="utf-8")) == {
        "cpus": 1,
        "memory_mb": 3000,
        "time_minutes": 30,
    }


_TIMING_BODIES = """

import time as _timing_time

_TIMING_PEERS = {
    "observed_record_pre_selection": ("selection_summary",),
    "selection_summary": ("observed_record_pre_selection",),
    "monte_carlo_design_storms": (),
}


def _timing_stub():
    def run(context):
        from pathlib import Path as _Path

        name = context.rule_name
        _Path(f"{name}.start").write_text(repr(_timing_time.time()), encoding="utf-8")
        deadline = _timing_time.time() + 20
        while _timing_time.time() < deadline:
            if all(_Path(f"{other}.start").exists() for other in _TIMING_PEERS[name]):
                break
            _timing_time.sleep(0.05)
        _timing_time.sleep(3)
        for output in context.outputs:
            _Path(output).parent.mkdir(parents=True, exist_ok=True)
            _Path(output).write_bytes(b"")
        _Path(f"{name}.end").write_text(repr(_timing_time.time()), encoding="utf-8")
        return None

    return RuleBody("timed-stub", run)


for _timed_row in (
    "observed_record_pre_selection",
    "selection_summary",
    "monte_carlo_design_storms",
):
    RULE_BODIES[_timed_row] = _timing_stub()
"""


def test_allocation_two_rows_that_fit_run_together_and_a_third_waits(tmp_path: Path):
    """Property: in the one-allocation mode the two one-CPU rows overlap and the two-CPU row runs alone, disjoint from both."""
    toolkit = stubbed_bodies(committed_copy(tmp_path / "toolkit"))
    bodies = toolkit.package / "workflow" / "rule_bodies.py"
    bodies.write_text(bodies.read_text(encoding="utf-8") + _TIMING_BODIES, encoding="utf-8")
    toolkit = replace(toolkit, commit=commit_all(toolkit.root, "the timed stub bodies"))
    table = f"""
[slurm]
partition = "standard"
account = "{SLURM_ACCOUNT}"

[slurm.default]
cpus = 1
memory_mb = 2000
time_minutes = 30

[slurm.rows.{ROW_B}]
cpus = 2
memory_mb = 3000
time_minutes = 30

[slurm.allocation]
cpus = 3
memory_mb = 9000
time_minutes = 120
engine_cpus = 1
engine_memory_mb = 1000
"""
    estate = _estate(tmp_path, toolkit, mode="1_job_many_srun_tasks", table=table)
    targets = [
        f"{ROW_A}/pre_selection.json",
        f"{ROW_B}/design_storm_targets.json",
        f"{ROW_C}/selection_summary.html",
    ]
    write_record(estate, targets, stub_graph=True)
    configuration = MainConfiguration.load(estate.configuration)
    _allocation_script(configuration, toolkit, estate)

    completed, _ = _run_allocation(estate, tmp_path)

    assert completed.returncode == 0, completed.stderr
    start = {
        row: float((estate.run_output / f"{row}.start").read_text(encoding="utf-8")) for row in (ROW_A, ROW_B, ROW_C)
    }
    end = {row: float((estate.run_output / f"{row}.end").read_text(encoding="utf-8")) for row in (ROW_A, ROW_B, ROW_C)}
    assert start[ROW_A] < end[ROW_C] and start[ROW_C] < end[ROW_A], "the two fitting rows did not run together"
    for row in (ROW_A, ROW_C):
        disjoint = end[ROW_B] <= start[row] or start[ROW_B] >= end[row]
        assert disjoint, "the two-CPU row ran beside a one-CPU row"


_TIME_LIMIT_CHILD = """
import json
import sys
import time
from pathlib import Path

from multidriver_swg.workflow import requests, rule_bodies
from multidriver_swg.workflow.rule_bodies import RuleBody
from multidriver_swg.workflow.rule_runner import run_rule

requests.SECONDS_PER_MINUTE = 1.0


def body(context):
    import subprocess

    worker = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(60)"])
    Path("worker.pid").write_text(str(worker.pid), encoding="utf-8")
    Path("body.started").write_text("1", encoding="utf-8")
    time.sleep(60)


rule_bodies.RULE_BODIES["probe_row"] = RuleBody("probe", body)
with requests.granted_scope(threads=2, resources={"mem_mb": 3000, "runtime": 1}, mode=requests.ALLOCATION_MODE):
    run_rule("probe_row", "probe-system", [], ["probe_row/artifact.txt"])
Path("body.finished").write_text("1", encoding="utf-8")
"""


def test_allocation_a_row_that_passes_its_time_is_ended_with_its_workers_and_leaves_no_finished_output(
    tmp_path: Path,
):
    """Property: a row whose time passes in the one-allocation mode is ended with its worker process and leaves no declared output, while its grant is on record."""
    script = tmp_path / "run_row.py"
    script.write_text(_TIME_LIMIT_CHILD, encoding="utf-8")
    environment = dict(os.environ)
    environment["PYTHONPATH"] = str(REPO_ROOT / "src")

    completed = subprocess.run(
        [sys.executable, str(script)],
        cwd=tmp_path,
        env=environment,
        capture_output=True,
        text=True,
        timeout=30,
    )

    assert completed.returncode != 0, completed.stdout + completed.stderr
    worker_pid = int((tmp_path / "worker.pid").read_text(encoding="utf-8"))
    deadline = time.monotonic() + 5
    while time.monotonic() < deadline:
        try:
            os.kill(worker_pid, 0)
        except ProcessLookupError:
            break
        time.sleep(0.05)
    else:
        pytest.fail(f"the row's worker {worker_pid} outlived the row")
    assert not (tmp_path / "body.finished").exists()
    assert not (tmp_path / "probe_row" / "artifact.txt").exists()
    assert not (tmp_path / "probe_row" / "implementation_identity.json").exists()
    assert json.loads((tmp_path / "probe_row" / requests.GRANTED_FILE).read_text(encoding="utf-8")) == {
        "cpus": 2,
        "memory_mb": 3000,
        "time_minutes": 1,
    }


_SHORT_ROW_CHILD = """
from pathlib import Path

from multidriver_swg.workflow import requests, rule_bodies
from multidriver_swg.workflow.rule_bodies import RuleBody
from multidriver_swg.workflow.rule_runner import run_rule


def body(context):
    Path(context.outputs[0]).parent.mkdir(parents=True, exist_ok=True)
    Path(context.outputs[0]).write_text("done", encoding="utf-8")


rule_bodies.RULE_BODIES["probe_row"] = RuleBody("probe", body)
with requests.granted_scope(threads=2, resources={"mem_mb": 3000, "runtime": 1}, mode=requests.ALLOCATION_MODE):
    run_rule("probe_row", "probe-system", [], ["probe_row/artifact.txt"])
"""


def test_a_short_row_stops_its_own_watcher_and_leaves_its_grant_and_records(tmp_path: Path):
    """Property: a row that finishes inside its time writes its grant, entry and identity and returns with its watcher stopped."""
    script = tmp_path / "short_row.py"
    script.write_text(_SHORT_ROW_CHILD, encoding="utf-8")
    environment = dict(os.environ)
    environment["PYTHONPATH"] = str(REPO_ROOT / "src")

    completed = subprocess.run(
        [sys.executable, str(script)],
        cwd=tmp_path,
        env=environment,
        capture_output=True,
        text=True,
        timeout=30,
    )

    assert completed.returncode == 0, completed.stdout + completed.stderr
    assert (tmp_path / "probe_row" / "artifact.txt").is_file()
    assert (tmp_path / "probe_row" / "implementation_identity.json").is_file()
    assert json.loads((tmp_path / "probe_row" / requests.GRANTED_FILE).read_text(encoding="utf-8")) == {
        "cpus": 2,
        "memory_mb": 3000,
        "time_minutes": 1,
    }
