"""Tests of the worked example: the setup step, its three refusals, and the run it prepares.

The example is the one route through this toolkit that a reader follows with no estate, no private data and
no configuration of their own, so the properties held here are the ones that decide whether that route
exists: the setup step writes what a run reads, refuses the three inputs it cannot prepare from, and the run
it prepares completes and leaves its record.

Everything runs in `committed_copy`'s copy, over that copy's own script and fixture, with the copy's `src`
on `PYTHONPATH`, because the run's gate compares the commit and the cleanliness of the checkout that HOLDS
the running package; a run prepared against this working tree would be gated by this tree's uncommitted
files instead. The copy is built by a fixture here rather than by the one beside the workflow tests, because
a fixture is visible only to the tests under the directory whose `conftest.py` declares it.

Every test here is NEW CAPABILITY: the example is new, so a regression bar has nothing to be red on. Each
docstring names the plausible wrong step this test is red under, the consequence that makes the property
required, and the production change that makes the test fail.
"""

from __future__ import annotations

import hashlib
import json
import os
import subprocess
import sys
import tomllib
from pathlib import Path

import pytest

from tests.workflow.conftest import ToolkitCopy, commit_all, committed_copy

REPO_ROOT = Path(__file__).resolve().parents[2]
EXAMPLE = Path("examples") / "worked_example"
SETUP = EXAMPLE / "setup.py"
PROJECT = "example.tutorial"
RECORD = Path("end_of_run") / "record"
CONFIGURATION = Path("config") / "run.toml"
BINDINGS = Path("config") / "paths.toml"
REVISION = Path("projects") / "example" / "toolkit_revision.toml"
FIXTURE = Path("projects") / "example" / "fixture"
RUN_OUTPUT = Path("run")
KEYS = (f"{PROJECT}.project_directory", f"{PROJECT}.run_output", f"{PROJECT}.selection")


@pytest.fixture
def toolkit(tmp_path: Path) -> ToolkitCopy:
    """A committed copy of the working toolkit, holding the example, so the gate sees a clean checkout."""
    return committed_copy(tmp_path / "toolkit")


def _environment(toolkit: ToolkitCopy, tmp_path: Path) -> dict[str, str]:
    """The child environment a run of the copy needs: the copy's `src` first, and a cache under the test."""
    environment = dict(os.environ)
    environment["PYTHONPATH"] = str(toolkit.root / "src")
    environment["XDG_CACHE_HOME"] = str(tmp_path / "cache")
    return environment


def _setup(toolkit: ToolkitCopy, destination: Path, tmp_path: Path) -> subprocess.CompletedProcess[str]:
    """Run the copy's own setup step for `destination`."""
    return subprocess.run(
        [sys.executable, str(SETUP), str(destination)],
        cwd=toolkit.root,
        env=_environment(toolkit, tmp_path),
        capture_output=True,
        text=True,
        timeout=120,
    )


def _run_example(toolkit: ToolkitCopy, destination: Path, tmp_path: Path) -> subprocess.CompletedProcess[str]:
    """Run the example's prepared configuration through the command a reader types."""
    return subprocess.run(
        [sys.executable, "-m", "multidriver_swg.workflow", str(destination / CONFIGURATION)],
        cwd=toolkit.root,
        env=_environment(toolkit, tmp_path),
        capture_output=True,
        text=True,
        timeout=2400,
    )


def _digest(path: Path) -> str:
    """The sha256 of `path`'s bytes."""
    return hashlib.sha256(path.read_bytes()).hexdigest()


def test_the_setup_step_writes_everything_the_run_reads(toolkit, tmp_path):
    """One call writes the bindings, the run output, the fixture copy, the revision and the configuration.

    Class: NEW CAPABILITY -- the example's preparation.
    Why: the run resolves its three path keys from the binding document and gates on the revision
    declaration, so a step that wrote a partial set would leave the reader with a configuration whose
    first refusal names a file the step never wrote.
    What kills it: a binding document missing a key or binding a relative path, a run output the step
    never created, a fixture copied from anywhere but the shipping fixture, a revision naming another
    commit, and a configuration missing a required field.
    """
    destination = tmp_path / "example"

    completed = _setup(toolkit, destination, tmp_path)

    assert completed.returncode == 0, completed.stderr
    bindings = tomllib.loads((destination / BINDINGS).read_text(encoding="utf-8"))
    assert bindings["rule"] == "path-bindings:1"
    assert set(KEYS) <= set(bindings["paths"])
    for value in bindings["paths"].values():
        assert Path(value).is_absolute()
        assert destination in Path(value).parents
    assert (destination / RUN_OUTPUT).is_dir()
    copied = sorted(path.name for path in (destination / FIXTURE).iterdir())
    assert copied == sorted(
        [
            "LICENCE",
            "SHA256SUMS",
            "gauge_rainfall.csv",
            "gridded_rainfall.csv",
            "radar_rainfall.csv",
            "water_level_6min.csv",
            "water_level_hourly.csv",
        ]
    )
    revision = tomllib.loads((destination / REVISION).read_text(encoding="utf-8"))
    assert revision == {"rule": "toolkit-revision:1", "commit": toolkit.commit}
    configuration = tomllib.loads((destination / CONFIGURATION).read_text(encoding="utf-8"))
    assert configuration["rule"] == "main-configuration:1"
    assert configuration["estate_root"] == str(destination)
    assert configuration["bindings"] == "config/paths.toml"
    assert configuration["project"] == PROJECT
    assert configuration["mode"] == "local"
    assert configuration["seed"] == 1
    for table in (
        "event_frequency_assessment",
        "combined_event_identification",
        "observed_record_assembly",
        "dependence_modelling",
        "reconciliation",
        "generator_validation",
        "timeseries_synthesis",
    ):
        assert table in configuration, table
    assert (destination / "projects" / "example" / "selection.toml").is_file()
    assert (destination / "projects" / "example" / "design_storm_target.toml").is_file()


def test_the_prepared_example_runs_to_its_end_of_run_record(toolkit, tmp_path):
    """The two commands a reader types complete, exit 0, and leave the run's end-of-run record.

    Class: NEW CAPABILITY -- the example is runnable end to end.
    Why: the worked example exists so a reader with no estate can watch a run finish; a step whose
    configuration the command refuses, or a run that stops before its last rule, would leave the page
    that documents it describing a run nobody can reproduce.
    What kills it: a configuration missing a required field, a binding that resolves nowhere, a
    revision declaration that disagrees with the copy's commit, and a run output the engine cannot
    write.
    """
    destination = tmp_path / "example"
    assert _setup(toolkit, destination, tmp_path).returncode == 0

    completed = _run_example(toolkit, destination, tmp_path)

    assert completed.returncode == 0, completed.stdout + completed.stderr
    record = destination / RUN_OUTPUT / RECORD
    assert (record / "provenance.json").is_file()
    assert json.loads((destination / RUN_OUTPUT / "run_start.json").read_text(encoding="utf-8"))["format"] == (
        "run-start:4"
    )


def test_the_setup_step_refuses_a_destination_inside_the_clone(toolkit, tmp_path):
    """A destination inside the copy is refused, naming the checkout and the destination.

    Class: NEW CAPABILITY -- the destination rule.
    Why: the run's gate reads the checkout's own cleanliness, so a run prepared inside the clone would
    make every later run of that clone refuse on files the example itself wrote.
    What kills it: a suffix test that admits a nested directory, and a refusal that names only one of
    the two paths a reader needs to see.
    """
    destination = toolkit.root / "example"

    completed = _setup(toolkit, destination, tmp_path)

    assert completed.returncode == 2
    assert "refused:" in completed.stderr
    assert str(toolkit.root.resolve()) in completed.stderr
    assert str(destination.resolve()) in completed.stderr
    assert not (destination / CONFIGURATION).exists()


def test_the_setup_step_refuses_a_destination_a_shell_would_rewrite(toolkit, tmp_path):
    """A destination whose absolute path carries `$` is refused, naming the character.

    Class: NEW CAPABILITY -- the placeholder rule.
    Why: the configuration and the binding document quote the destination, so a path a shell expands
    would name a directory nobody wrote and fail later at a run whose message points at the path.
    What kills it: a check on the argument as typed that misses a relative argument under a directory
    carrying the character, and a refusal that does not name the character.
    """
    destination = tmp_path / "$example"

    completed = _setup(toolkit, destination, tmp_path)

    assert completed.returncode == 2
    assert "refused:" in completed.stderr
    assert "'$'" in completed.stderr
    assert not destination.exists()


def test_the_setup_step_refuses_a_fixture_file_whose_byte_changed(tmp_path):
    """One changed byte in a fixture table is refused, naming that file, and nothing is prepared.

    Class: NEW CAPABILITY -- the digest rule.
    Why: the fixture is what makes the example reproducible, and a table edited after its sums were
    written would run silently as a different example than the one the page describes.
    What kills it: a digest check over a different directory than the copy's own fixture, and a
    refusal that prepares the destination anyway.
    """
    mutated = committed_copy(tmp_path / "mutated")
    sums = mutated.root / EXAMPLE / "fixture" / "SHA256SUMS"
    lines = sums.read_text(encoding="utf-8").splitlines()
    lines[1] = "0" * 64 + lines[1][64:]
    sums.write_text("\n".join(lines) + "\n", encoding="utf-8")
    commit_all(mutated.root, "a changed fixture digest")
    destination = tmp_path / "example"

    completed = _setup(mutated, destination, tmp_path)

    assert completed.returncode == 2
    assert "refused:" in completed.stderr
    assert "gauge_rainfall.csv" in completed.stderr
    assert not (destination / CONFIGURATION).exists()
