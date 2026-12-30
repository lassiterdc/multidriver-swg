"""Independent arms for the engine proof and the SLURM stand-in repair, written against DR-18.

The engine proof asks which published methods a run named; these arms ask what its three bindings and its
forced rerun leave beside the record (the entry file, the section, the rule's own identity file), and whether
the stand-in the batch binding runs over behaves as the cluster's commands do where the repair claims it does.
"""

from __future__ import annotations

import json
import os
import subprocess
import time
from pathlib import Path

import pytest

from tests.method_attribution.test_attribution_engine import (
    A_CURRENT,
    A_PRE,
    B_CURRENT,
    B_PRE,
    FIXTURE_RULE,
    SECTION,
    SHIM_DIRECTORY,
    _entries,
    _estate,
    _fixture_copy,
    _named,
    _start_in_mode,
    _targets,
)
from tests.workflow.conftest import Estate, ToolkitCopy, run_engine, write_record


def _shim(command: str, *arguments: str, state: Path, **environment: str) -> subprocess.CompletedProcess[str]:
    """Run one stand-in command with its own state directory and the extra environment given."""
    return subprocess.run(
        [str(SHIM_DIRECTORY / command), *arguments],
        env={**os.environ, "SHIM_STATE_DIR": str(state), **environment},
        capture_output=True,
        text=True,
        check=False,
    )


@pytest.fixture
def committed(tmp_path: Path) -> ToolkitCopy:
    """The engine proof's own committed copy, built once per arm."""
    return _fixture_copy(tmp_path / "toolkit")


@pytest.fixture
def estate(tmp_path: Path, committed: ToolkitCopy) -> Estate:
    """The estate the arms declare their target list through."""
    return _estate(tmp_path, committed)


@pytest.mark.parametrize("mode", ["local", "batch_job", "1_job_many_srun_tasks"])
def test_each_binding_leaves_the_same_entry_file_section_and_no_unused_side(
    mode: str,
    tmp_path: Path,
    committed: ToolkitCopy,
    estate: Estate,
):
    """Property: in every binding the rule's entry file, the record and the page hold the two called sides and neither uncalled one.

    Class: each binding over one copy, with the entry file and the rendered page read, not only the record.
    Why: DR-18 states that the entry file and the record name the same two, and the engine arm reads the
    record alone, so a binding whose job wrote a different entry file but a record read from elsewhere would pass it.
    Killed by: an entry file written outside the scope in one binding, or a page that lists a side not called.
    """
    completed = _start_in_mode(committed, estate, mode, tmp_path)

    assert completed.returncode == 0, completed.stderr
    called = sorted((A_PRE, B_CURRENT))
    assert _entries(estate) == called
    assert _named(estate) == called
    page = (estate.run_output / "method_attribution" / SECTION).read_text(encoding="utf-8")
    assert A_PRE in page and B_CURRENT in page
    assert A_CURRENT not in page and B_PRE not in page


def test_a_forced_second_invocation_really_reruns_the_rule(
    tmp_path: Path,
    committed: ToolkitCopy,
    estate: Estate,
):
    """Property: the second invocation that keeps the outputs rewrites the rule's entry file, so equal contents are not an untouched file.

    Class: the forced rerun of the one rule, observed by the file's modification time.
    Why: the engine arm compares the entry file before and after, and an engine that skipped the forced rule
    would leave the first run's file and pass; the property DR-18 states is about a second INVOCATION.
    Killed by: a forced run that does not run the rule.
    """
    write_record(estate, _targets(), stub_graph=True)
    first = run_engine(committed, estate, cache_root=tmp_path / "cache-one")
    assert first.returncode == 0, first.stderr
    path = estate.run_output / FIXTURE_RULE / "method_entries.json"
    before = path.stat().st_mtime_ns
    time.sleep(0.05)

    write_record(estate, _targets(), stub_graph=True)
    second = run_engine(
        committed,
        estate,
        cache_root=tmp_path / "cache-two",
        extra_arguments=("--forcerun", FIXTURE_RULE),
    )

    assert second.returncode == 0, second.stderr
    assert path.stat().st_mtime_ns > before
    assert json.loads(path.read_text(encoding="utf-8"))["entries"] == sorted((A_PRE, B_CURRENT))


def test_a_submitted_job_whose_payload_fails_is_not_reported_completed(tmp_path: Path):
    """Property: after a non-waiting submission whose payload exits 2, `squeue` reports a state other than COMPLETED.

    Class: the repaired stand-in's job state, the failing payload. Why: the README states that the stand-in
    reproduces what a scheduler reports rather than an idealised behaviour, and a scheduler reports FAILED
    for a job that exited non-zero; a stand-in that writes COMPLETED whatever the payload did lets a batch run
    over a failing rule read as finished. Killed by: a state file written without the payload's exit status.
    """
    state = tmp_path / "state"
    script = tmp_path / "payload.sh"
    script.write_text("#!/bin/bash\nexit 2\n", encoding="utf-8")

    submitted = _shim("sbatch", "--parsable", str(script), state=state)
    assert submitted.returncode == 0
    job = submitted.stdout.strip()
    deadline = time.monotonic() + 5
    listing = ""
    while time.monotonic() < deadline:
        listing = _shim("squeue", "--format=%i|%T", "--noheader", state=state).stdout
        if f"{job}|RUNNING" not in listing:
            break
        time.sleep(0.05)

    assert f"{job}|" in listing
    assert f"{job}|COMPLETED" not in listing, listing


@pytest.mark.parametrize("option", ["--mem-per-cpu", "--export", "--gpus-per-task", "-o", "-e"])
def test_srun_takes_the_separate_value_of_an_option_with_it(tmp_path: Path, option: str):
    """Property: `srun {option} VALUE command args` runs `command args` whatever option precedes it.

    Class: srun options whose value is given as its own argument. Why: the README states that an option
    that takes a separate value takes that value with it; the shim lists only some, so another option's value
    is run as the command. Killed by: an option list closed over a few names.
    """
    result = _shim("srun", option, "somevalue", "echo", "-n", "hello", state=tmp_path / "state")

    assert result.returncode == 0, result.stderr
    assert result.stdout == "hello"


def test_sbatch_runs_the_payload_in_the_directory_it_was_given(tmp_path: Path):
    """Property: `sbatch --chdir DIR --wait --wrap COMMAND` runs COMMAND with DIR as its working directory.

    Class: the working-directory option the stand-in parses. Why: the shim reads the value and discards it,
    so a payload that writes a relative path writes it where the submitter stood, not where the job was told
    to run. Killed by: reading `--chdir` and not applying it.
    """
    target = tmp_path / "jobdir"
    target.mkdir()

    result = _shim("sbatch", "--wait", "--chdir", str(target), "--wrap", "pwd > where.txt", state=tmp_path / "state")

    assert result.returncode == 0, result.stderr
    assert (target / "where.txt").is_file()


@pytest.mark.parametrize("flag", ["-l", "-u", "--label", "--unbuffered", "--exclusive", "-v"])
def test_srun_does_not_take_a_value_for_a_flag(tmp_path: Path, flag: str):
    """Property: an srun option that takes no argument leaves the command that follows it intact.

    Class: srun's flags, the short ones that the value table could mistake for value-taking. Why: `-l`
    (`--label`) and `-u` (`--unbuffered`) take no argument in the real command, and a table that lists them as
    value-taking swallows the command's first word. Killed by: a value table that lists a flag.
    """
    result = _shim("srun", flag, "echo", "-n", "hello", state=tmp_path / "state")

    assert result.returncode == 0, result.stderr
    assert result.stdout == "hello"


@pytest.mark.parametrize(
    "option",
    ["--ntasks-per-node", "--mem-bind", "--gpu-bind", "--threads-per-core", "--mail-user", "--hint", "--begin"],
)
def test_srun_takes_the_value_of_every_long_option_the_command_has(tmp_path: Path, option: str):
    """Property: any long srun option with a required value takes its separate value word with it.

    Class: long options the shim's table does not name. Why: the README states the table is the real
    command's short and long forms; an option missing from it runs its value as the command.
    Killed by: a table that stops at the options the first run needed.
    """
    result = _shim("srun", option, "somevalue", "echo", "-n", "hello", state=tmp_path / "state")

    assert result.returncode == 0, result.stderr
    assert result.stdout == "hello"


@pytest.mark.parametrize("wait", [True, False])
@pytest.mark.parametrize("payload", ["wrap", "script"])
def test_sbatch_applies_the_directory_to_every_payload_shape(tmp_path: Path, wait: bool, payload: str):
    """Property: the job's working directory is the `--chdir` one for a wrapped and a script payload, waiting or not.

    Class: the four submission shapes. Why: the directory option must be applied wherever the payload runs, and
    the payload's output file shows where. Killed by: applying the directory in one branch only.
    """
    target = tmp_path / "jobdir"
    target.mkdir()
    state = tmp_path / "state"
    arguments = ["--chdir", str(target)] + (["--wait"] if wait else [])
    if payload == "wrap":
        arguments += ["--wrap", "pwd > where.txt"]
    else:
        script = tmp_path / "payload.sh"
        script.write_text("#!/bin/bash\npwd > where.txt\n", encoding="utf-8")
        arguments.append(str(script))

    result = _shim("sbatch", *arguments, state=state)

    assert result.returncode == 0, result.stderr
    deadline = time.monotonic() + 5
    while not (target / "where.txt").exists() and time.monotonic() < deadline:
        time.sleep(0.05)
    assert (target / "where.txt").read_text(encoding="utf-8").strip() == str(target.resolve())


def test_sbatch_finds_a_relative_script_by_where_it_was_submitted_from(tmp_path: Path):
    """Property: a relative script path names the file in the submitting directory even when `--chdir` moves the job.

    Class: a script given relative, with a different job directory. Why: a scheduler reads the script at
    submission, from the submitter's directory, and only then runs it in the job's; changing directory before
    resolving the script path loses it. Killed by: resolving the script after the directory change.
    """
    target = tmp_path / "jobdir"
    target.mkdir()
    (tmp_path / "payload.sh").write_text("#!/bin/bash\ntouch ran.txt\n", encoding="utf-8")

    result = subprocess.run(
        [str(SHIM_DIRECTORY / "sbatch"), "--wait", "--chdir", str(target), "payload.sh"],
        cwd=tmp_path,
        env={**os.environ, "SHIM_STATE_DIR": str(tmp_path / "state")},
        capture_output=True,
        text=True,
        check=False,
    )

    assert result.returncode == 0, result.stderr
    assert (target / "ran.txt").is_file()


@pytest.mark.parametrize("wait", [True, False])
def test_sacct_reports_a_failed_payload_as_failed_with_its_exit_code(tmp_path: Path, wait: bool):
    """Property: after a submission whose payload exits 2, `sacct` for that job reads FAILED and `2:0`.

    Class: the spike's exit-2 arm through the submission path, not through the knob. Why: the README says the
    stand-in leaves FAILED/2:0 for the exit-2 arm, and the state file now records that the payload failed;
    `sacct` answers COMPLETED for the same job unless a test sets the knob by hand. Killed by: a sacct that never
    reads the job's recorded state.
    """
    state = tmp_path / "state"
    script = tmp_path / "payload.sh"
    script.write_text("#!/bin/bash\nexit 2\n", encoding="utf-8")
    submitted = _shim("sbatch", "--parsable", *(["--wait"] if wait else []), str(script), state=state)
    job = submitted.stdout.strip()
    deadline = time.monotonic() + 5
    while time.monotonic() < deadline and f"{job}|RUNNING" in _shim("squeue", "--format=%i|%T", state=state).stdout:
        time.sleep(0.05)

    row = _shim("sacct", "-X", "--parsable2", "--noheader", "--format=JobIdRaw,State,ExitCode", "-j", job, state=state)

    assert row.stdout.strip() == f"{job}|FAILED|2:0", row.stdout
