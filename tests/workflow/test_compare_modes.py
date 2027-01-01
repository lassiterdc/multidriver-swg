"""The worked example under the three modes compares equal, and a run that may not stand for a result is refused.

Each run is started by the acceptance launcher, over a committed copy of the toolkit, into an empty output of its
own. The cluster modes submit to the stand-in scheduler, so this does not show them on a real cluster.
"""

from __future__ import annotations

import json
import os
import shutil
import subprocess
import sys
from dataclasses import dataclass
from pathlib import Path

import netCDF4
import pytest

from multidriver_swg.workflow.end_of_run import END_OF_RUN_RECORD
from multidriver_swg.workflow.exercised_set import PROVENANCE_FILE
from tests.workflow import compare_modes
from tests.workflow.conftest import REPO_ROOT, ToolkitCopy, committed_copy

LAUNCHER = REPO_ROOT / "tests" / "workflow" / "real_cluster" / "launch_acceptance.py"

SHIM = Path(__file__).resolve().parent / "slurm_shim"

LOCAL_TABLE = "[local]\ncores = 4\n\n"

SLURM_TABLES = """[slurm]
partition = "standard"
account = "shim"
jobs = 4

[slurm.default]
cpus = 2
memory_mb = 2000
time_minutes = 60

[slurm.engine]
cpus = 1
memory_mb = 2000
time_minutes = 120

[slurm.allocation]
cpus = 5
memory_mb = 9000
time_minutes = 120
engine_cpus = 1
engine_memory_mb = 1000

"""


@dataclass
class Example:
    """A prepared worked example and the toolkit copy that runs it."""

    toolkit: ToolkitCopy
    root: Path

    def configure(self, name: str, *, mode: str = "local", review: bool = False) -> tuple[Path, Path]:
        """Write one run's binding document and configuration, and return the configuration and its empty output."""
        run_output = self.root / f"run-{name}"
        run_output.mkdir()
        bindings = self.root / "config" / f"paths-{name}.toml"
        bindings.write_text(
            (self.root / "config" / "paths.toml")
            .read_text(encoding="utf-8")
            .replace(f'run_output" = "{self.root / "run"}"', f'run_output" = "{run_output}"'),
            encoding="utf-8",
        )
        text = (
            (self.root / "config" / "run.toml")
            .read_text(encoding="utf-8")
            .replace('bindings = "config/paths.toml"', f'bindings = "config/{bindings.name}"')
            .replace('mode = "local"', f'mode = "{mode}"')
        )
        if mode != "local":
            text = text.replace(LOCAL_TABLE, SLURM_TABLES)
        if review:
            text = text.replace(LOCAL_TABLE, f"[judgement]\nreview = true\n\n{LOCAL_TABLE}")
        configuration = self.root / "config" / f"{name}.toml"
        configuration.write_text(text, encoding="utf-8")
        return configuration, run_output

    def launch(self, name: str, **options) -> Path:
        """Run the example as `name` through the launcher and return its run output."""
        configuration, run_output = self.configure(name, **options)
        environment = {
            **os.environ,
            "PYTHONPATH": str(self.toolkit.root / "src"),
            "PATH": str(SHIM) + os.pathsep + os.environ.get("PATH", ""),
            "XDG_CACHE_HOME": str(self.root / f"cache-{name}"),
            "SHIM_STATE_DIR": str(self.root / f"scheduler-{name}"),
        }
        completed = subprocess.run(
            [sys.executable, str(LAUNCHER), str(configuration), "--poll-seconds", "5", "--wait-seconds", "1500"],
            cwd=self.toolkit.root,
            env=environment,
            capture_output=True,
            text=True,
            check=False,
        )
        log = "".join(path.read_text(encoding="utf-8") for path in run_output.glob("attempts/*/engine.log"))
        assert completed.returncode == 0, completed.stdout + completed.stderr + log
        return run_output


@pytest.fixture(scope="module")
def example(tmp_path_factory: pytest.TempPathFactory) -> Example:
    base = tmp_path_factory.mktemp("acceptance")
    toolkit = committed_copy(base / "toolkit")
    root = base / "example"
    prepared = subprocess.run(
        [sys.executable, str(toolkit.root / "examples" / "worked_example" / "setup.py"), str(root)],
        env={**os.environ, "PYTHONPATH": str(toolkit.root / "src")},
        capture_output=True,
        text=True,
        check=False,
    )
    assert prepared.returncode == 0, prepared.stderr
    return Example(toolkit=toolkit, root=root)


@pytest.fixture(scope="module")
def local_run(example: Example) -> Path:
    return example.launch("local")


def _copy(run: Path, tmp_path: Path) -> Path:
    return Path(shutil.copytree(run, tmp_path / "copy", ignore=shutil.ignore_patterns(".snakemake")))


@pytest.mark.parametrize("mode", ["batch_job", "1_job_many_srun_tasks"])
def test_a_cluster_mode_run_of_the_example_completes_and_equals_the_local_run(
    example: Example, local_run: Path, mode: str, capsys: pytest.CaptureFixture[str]
):
    cluster_run = example.launch(mode, mode=mode)

    status = compare_modes.main([str(local_run), str(cluster_run)])

    assert status == compare_modes.EXIT_EQUAL, capsys.readouterr().out


def test_one_changed_number_in_a_json_or_netcdf_output_is_reported_with_its_path(
    local_run: Path, tmp_path: Path, capsys: pytest.CaptureFixture[str]
):
    changed = _copy(local_run, tmp_path)
    counts = changed / "event_occurrence_counts" / "event_slots.json"
    document = json.loads(counts.read_text(encoding="utf-8"))
    trail = _change_first_number(document)
    counts.write_text(json.dumps(document), encoding="utf-8")
    with netCDF4.Dataset(changed / "timeseries_synthesis" / "synthetic_forcing.nc", "a") as root:
        group, name, variable = _first_float_variable(root)
        variable.set_auto_maskandscale(False)
        first = (0,) * variable.ndim
        variable[first] = variable[first] + 1.0

    status = compare_modes.main([str(local_run), str(changed)])

    printed = capsys.readouterr().out
    assert status == compare_modes.EXIT_DIFFERENT
    lines = printed.splitlines()
    assert len(lines) == 2, printed
    assert any(line.startswith(f"event_occurrence_counts/event_slots.json: ${trail}: ") for line in lines), printed
    assert any(
        line.startswith(f"timeseries_synthesis/synthetic_forcing.nc:{group} {name}{list(first)}: ") for line in lines
    ), printed


def _change_first_number(value: object, trail: str = "") -> str | None:
    """Add one to the first number inside `value` and return where it was."""
    items = value.items() if isinstance(value, dict) else enumerate(value) if isinstance(value, list) else ()
    for key, item in items:
        where = f"{trail}.{key}" if isinstance(value, dict) else f"{trail}[{key}]"
        if isinstance(item, int | float) and not isinstance(item, bool):
            value[key] = item + 1
            return where
        found = _change_first_number(item, where)
        if found is not None:
            return found
    return None


def _first_float_variable(group: netCDF4.Dataset, path: str = "/"):
    """Return the group path, name and handle of the first non-empty floating-point variable."""
    for name, variable in group.variables.items():
        if variable.dtype != str and variable.dtype.kind == "f" and variable.ndim and variable.size:
            return path, name, variable
    for name, child in group.groups.items():
        found = _first_float_variable(child, f"{path.rstrip('/')}/{name}")
        if found is not None:
            return found
    return None


def test_a_run_naming_a_stub_is_refused(local_run: Path, tmp_path: Path, capsys: pytest.CaptureFixture[str]):
    stubbed = _copy(local_run, tmp_path)
    record = stubbed / END_OF_RUN_RECORD / PROVENANCE_FILE
    document = json.loads(record.read_text(encoding="utf-8"))
    document["rule_identities"]["selection_summary"]["implementation"] = "stub"
    record.write_text(json.dumps(document), encoding="utf-8")

    status = compare_modes.main([str(local_run), str(stubbed)])

    assert status == compare_modes.EXIT_REFUSED
    assert "stub for row(s) selection_summary" in capsys.readouterr().err


def test_a_run_without_an_end_of_run_record_is_refused(
    local_run: Path, tmp_path: Path, capsys: pytest.CaptureFixture[str]
):
    unfinished = _copy(local_run, tmp_path)
    shutil.rmtree(unfinished / END_OF_RUN_RECORD)

    status = compare_modes.main([str(unfinished), str(local_run)])

    assert status == compare_modes.EXIT_REFUSED
    assert "no end-of-run record" in capsys.readouterr().err


def test_a_run_ended_at_a_judgement_is_refused(example: Example, local_run: Path, capsys: pytest.CaptureFixture[str]):
    stopped = example.launch("judgement", review=True)

    status = compare_modes.main([str(local_run), str(stopped)])

    assert status == compare_modes.EXIT_REFUSED
    assert "ended at a judgement" in capsys.readouterr().err


def test_the_launcher_refuses_an_output_that_already_holds_a_run(example: Example):
    configuration, run_output = example.configure("occupied")
    (run_output / "left_over").write_text("", encoding="utf-8")

    completed = subprocess.run(
        [sys.executable, str(LAUNCHER), str(configuration)],
        env={**os.environ, "PYTHONPATH": str(example.toolkit.root / "src")},
        capture_output=True,
        text=True,
        check=False,
    )

    assert completed.returncode == 1
    assert "is not empty" in completed.stderr
    assert sorted(path.name for path in run_output.iterdir()) == ["left_over"]
