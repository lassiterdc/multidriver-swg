"""Check the engine benchmark files and the end-of-run `resource_use.json` record.

The busy-row acceptance check shows three concurrent workers at least twice as many CPU seconds as wall
seconds in `resource_use.json`, and the sampled peak memory including theirs. DR-19's stop clause is
checked by a stopped run: the record is written there too and names the rows that ran.
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
from dataclasses import replace
from pathlib import Path

from multidriver_swg.run_configuration.main_configuration import MainConfiguration
from multidriver_swg.workflow import modes
from multidriver_swg.workflow.end_of_run import (
    BENCHMARK_FILE,
    END_OF_RUN_RECORD,
    RESOURCE_USE_FILE,
    RESOURCE_USE_RULE,
)
from multidriver_swg.workflow.graph import GRAPH, IDENTITY_FILE
from tests.workflow.conftest import (
    PROJECT,
    Estate,
    ToolkitCopy,
    bind_three_keys,
    commit_all,
    committed_copy,
    configuration_text,
    install_stub_documents,
    run_engine,
    write_record,
)
from tests.workflow.test_ruling_stop import UNRULED_SELECTION, stubbed_bodies

BUSY_ROW = "monte_carlo_design_storms"
WORKER_COUNT = 3
WORKER_BYTES = 80 * 1024 * 1024
WORKER_SECONDS = 10.0

_BUSY_TABLE = f"""
[slurm]
partition = "standard"
account = "shim"

[slurm.default]
cpus = 1
memory_mb = 2000
time_minutes = 30

[slurm.rows.{BUSY_ROW}]
cpus = 3
memory_mb = 4000
time_minutes = 10
"""

_STOP_TABLE = """
[slurm]
partition = "standard"
account = "shim"

[slurm.default]
cpus = 1
memory_mb = 2000
time_minutes = 30
"""

# Appended to the committed copy's `rule_bodies.py`: a row body that maps three units through `map_units`,
# each unit holding a resident payload and burning CPU for a known time, and writes its files only after
# the map returns. The row's first declared output carries the parent and worker RSS figures so the test
# can check that the engine's sampled peak includes the workers' memory.
_BUSY_BODY_TEXT = f"""
import json as _busy_json
import resource as _busy_resource
import time as _busy_time
from pathlib import Path as _BusyPath

from multidriver_swg.workers import map_units as _busy_map_units

_BUSY_WORKER_BYTES = {WORKER_BYTES}
_BUSY_WORKER_SECONDS = {WORKER_SECONDS}
_BUSY_WORKER_COUNT = {WORKER_COUNT}


def _busy_rss_mb():
    return _busy_resource.getrusage(_busy_resource.RUSAGE_SELF).ru_maxrss / 1024


def _busy_unit(unit):
    payload = bytearray(_BUSY_WORKER_BYTES)
    step = 4096
    payload[::step] = b"\\x01" * ((_BUSY_WORKER_BYTES + step - 1) // step)
    rss_mb = _busy_rss_mb()
    deadline = _busy_time.process_time() + _BUSY_WORKER_SECONDS
    while _busy_time.process_time() < deadline:
        pass
    return {{"unit": unit, "rss_mb": rss_mb}}


def _busy_workers_body(context):
    parent_mb = _busy_rss_mb()
    workers = _busy_map_units(_busy_unit, list(range(_BUSY_WORKER_COUNT)), context.cpus)
    document = _busy_json.dumps({{"parent_before_mb": parent_mb, "workers": workers}})
    for output in context.outputs:
        path = _BusyPath(output)
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(document, encoding="utf-8")
    return None


RULE_BODIES[{BUSY_ROW!r}] = RuleBody("busy-workers", _busy_workers_body)
"""


def _estate(tmp_path: Path, toolkit: ToolkitCopy, *, table: str, cores: int, name: str) -> Estate:
    """Write an estate in `local` mode with `[local] cores` and `table` as its `[slurm]` overlay."""
    root = tmp_path / name
    project_directory = root / "projects" / "smoke"
    project_directory.mkdir(parents=True)
    (root / "config").mkdir(parents=True)
    run_output = tmp_path / f"run-{name}"
    run_output.mkdir()
    bindings = root / "config" / "paths_test.toml"
    (project_directory / "toolkit_revision.toml").write_text(
        f'rule = "toolkit-revision:1"\ncommit = "{toolkit.commit}"\n', encoding="utf-8"
    )
    configuration = root / "config" / "run.toml"
    configuration.write_text(
        configuration_text(
            estate_root=root,
            bindings="config/paths_test.toml",
            project=PROJECT,
            mode="local",
            overlay={"local": f"[local]\ncores = {cores}\n", "slurm": table},
        ),
        encoding="utf-8",
    )
    estate = Estate(
        root=root,
        project_directory=project_directory,
        configuration=configuration,
        bindings=bindings,
        run_output=run_output,
    )
    bind_three_keys(estate, project_directory / "selection.toml")
    return estate


def _run_local_engine(
    toolkit: ToolkitCopy, estate: Estate, configuration: MainConfiguration, cache_root: Path
) -> subprocess.CompletedProcess[str]:
    """Run the engine in `local` mode with the mode table's own arguments, including the per-row requests."""
    environment = dict(os.environ)
    environment.pop("PYTHONPATH", None)
    environment["XDG_CACHE_HOME"] = str(cache_root)
    return subprocess.run(
        [
            sys.executable,
            "-m",
            "snakemake",
            "--snakefile",
            str(toolkit.snakefile),
            "--directory",
            str(estate.run_output),
            "--profile",
            "none",
            "--workflow-profile",
            "none",
            *modes.engine_arguments(configuration),
        ],
        cwd=estate.run_output,
        env=environment,
        capture_output=True,
        text=True,
        check=False,
    )


def _read_resource_use(estate: Estate) -> dict[str, object]:
    """Read and shape-check the run's `resource_use.json`."""
    path = estate.run_output / END_OF_RUN_RECORD / RESOURCE_USE_FILE
    document = json.loads(path.read_text(encoding="utf-8"))
    assert document["format"] == RESOURCE_USE_RULE
    assert isinstance(document["rows"], dict)
    return document


def test_a_row_with_three_busy_workers_reports_their_cpu_seconds_and_peak_memory(tmp_path: Path) -> None:
    """Property: a row with three busy workers has at least twice as many CPU seconds as seconds in `resource_use.json`, and its peak memory includes the workers' own memory.

    Class: `monte_carlo_design_storms`, granted three CPUs, running a body that maps three units through
    `map_units`; each unit holds 80 MiB resident and burns ten CPU seconds, so the serial start-up of the job is small beside the parallel work, while the engine samples.
    Why it is required: the busy-row acceptance criterion; this is the measurement that chose the engine benchmark over a custom
    row-runner timer (O10) and shows the sampled peak is the row tree's memory and not the parent's alone.
    What kills it: a benchmark record that keeps only the parent's CPU time, or a resource use entry that
    writes the request in place of the grant or omits the workers' memory.
    Second correct implementation: any per-row record read from the engine's benchmark of the job tree.
    """
    toolkit = stubbed_bodies(committed_copy(tmp_path / "toolkit"))
    bodies = toolkit.package / "workflow" / "rule_bodies.py"
    bodies.write_text(bodies.read_text(encoding="utf-8") + _BUSY_BODY_TEXT, encoding="utf-8")
    toolkit = replace(toolkit, commit=commit_all(toolkit.root, "register the busy-worker row body"))
    estate = _estate(tmp_path, toolkit, table=_BUSY_TABLE, cores=3, name="busy-estate")
    write_record(estate, [f"{BUSY_ROW}/design_storm_targets.json", END_OF_RUN_RECORD], stub_graph=True)
    configuration = MainConfiguration.load(estate.configuration)

    completed = _run_local_engine(toolkit, estate, configuration, tmp_path / "busy-cache")

    assert completed.returncode == 0, completed.stderr
    assert (estate.run_output / BUSY_ROW / BENCHMARK_FILE).is_file()
    document = _read_resource_use(estate)
    entry = document["rows"][BUSY_ROW]
    assert entry["request"] == {"cpus": 3, "memory_mb": 4000, "time_minutes": 10}
    assert entry["grant"] == {"cpus": 3, "memory_mb": 4000, "time_minutes": 10}
    assert entry["seconds"] is not None and entry["cpu_seconds"] is not None
    assert entry["cpu_seconds"] >= 2 * entry["seconds"], entry
    assert entry["peak_memory_mb"] is not None

    figures = json.loads((estate.run_output / BUSY_ROW / "design_storm_targets.json").read_text(encoding="utf-8"))
    workers = figures["workers"]
    assert len(workers) == WORKER_COUNT
    theirs = sum(worker["rss_mb"] for worker in workers)
    assert entry["peak_memory_mb"] >= theirs, (entry, figures)
    declared = {output for rule in GRAPH for output in rule.outputs}
    assert BENCHMARK_FILE not in declared
    assert RESOURCE_USE_FILE not in declared


def test_a_stopped_run_writes_resource_use_for_the_rows_it_ran(tmp_path: Path) -> None:
    """Property: a run that ends at a checkpoint stop still writes `resource_use.json`, naming every row that ran with its request, grant and figures, and every ran row has its benchmark file.

    Class: a licence stop with a full target list over the stubbed copy, a local configuration whose
    `[slurm]` table states a default request, and no request options passed to the engine.
    Why it is required: DR-19 says a stopped run has the record too and every rendered row carries
    `benchmark: {row}/benchmark.tsv`; a stopped run and a row missing its benchmark would otherwise pass a
    record of only completed runs.
    What kills it: writing the record only after a completed run, omitting the request or grant, or
    rendering a rule without the benchmark directive.
    Second correct implementation: any end-of-run step that reads the rows' benchmark and grant files.
    """
    toolkit = stubbed_bodies(committed_copy(tmp_path / "toolkit"))
    estate = _estate(tmp_path, toolkit, table=_STOP_TABLE, cores=1, name="stop-estate")
    toolkit = install_stub_documents(toolkit, estate, {"observed_record_licence": ("combined.rainfall_depth",)}, {})
    targets = [f"{rule.name}/{output}" for rule in GRAPH for output in rule.outputs] + [END_OF_RUN_RECORD]
    write_record(estate, targets, selection=UNRULED_SELECTION, stub_graph=True)

    completed = run_engine(toolkit, estate, cache_root=tmp_path / "stop-cache")

    assert completed.returncode == 0, completed.stderr
    document = _read_resource_use(estate)
    ran = {
        path.name
        for path in estate.run_output.iterdir()
        if path.is_dir() and not path.name.startswith(".") and (path / IDENTITY_FILE).is_file()
    }
    assert ran
    assert "observed_record_assembly" not in ran
    assert set(document["rows"]) == ran
    for row in ran:
        assert (estate.run_output / row / BENCHMARK_FILE).is_file(), row
        entry = document["rows"][row]
        assert entry["request"] == {"cpus": 1, "memory_mb": 2000, "time_minutes": 30}, row
        granted = json.loads((estate.run_output / row / "granted.json").read_text(encoding="utf-8"))
        assert entry["grant"] == granted, row
        assert entry["seconds"] is not None and entry["seconds"] >= 0
        assert entry["cpu_seconds"] is not None and entry["cpu_seconds"] >= 0
        assert entry["peak_memory_mb"] is not None and entry["peak_memory_mb"] > 0
