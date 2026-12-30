"""Review tests for the HPC bindings: the configuration-only rule, the band constants' agreement with the command, and the script's fixed options.

These checks cross boundaries the mode tests cannot see from inside one value comparison. A binding can
produce the right tuple while reading a hostname, a script can carry the right directives while writing
itself into the toolkit, and the band classifier can agree with every test while numbering its arms
differently from the command's bands. Each check reads the module as a source, compares it with the
command's own constants, or compares two generated scripts, so it fails on those changes and not on a
value.

They deliberately do not restate the batch_job tuple, the script's directives or the band table: the
mode tests own those, and a review test that copied them would double the maintenance without adding a
check.
"""

from __future__ import annotations

import ast
import re
from pathlib import Path

import pytest

import multidriver_swg.workflow.cli as cli
import multidriver_swg.workflow.modes as modes
from multidriver_swg.run_configuration.main_configuration import AllocationConfiguration
from tests.workflow.conftest import ToolkitCopy, assembly_binding_lines, configuration_text
from tests.workflow.test_ruling_stop import stubbed_bodies

SOURCE = Path(modes.__file__).resolve()

# The ambient facts a binding must not read: the mode is a property of the configuration, and the shape says
# so in one sentence that lists exactly this kind of value. They are read as attribute or call names rather
# than as substrings, because the module's own prose says "environment" about the rule it follows.
AMBIENT_ATTRIBUTES = {"environ", "getcwd", "gethostname", "getuser", "expanduser", "home"}

# The fixed options the command's own engine invocation carries. The allocation's script runs the same engine,
# so the same options must appear in its line, or an allocation run differs from a local one in more than its
# launch.
FIXED_ENGINE_OPTIONS = (
    "--snakefile",
    "--directory",
    "--profile",
    "--workflow-profile",
    "--rerun-incomplete",
    "--report",
    "--report-after-run",
)


def _tree() -> ast.Module:
    """Return the module parsed as a syntax tree."""
    return ast.parse(SOURCE.read_text(encoding="utf-8"))


def _configuration(mode: str, **slurm):
    """A validated configuration in `mode`, built directly so the checks need no file."""
    from multidriver_swg.run_configuration.main_configuration import (
        AllocationConfiguration,
        EventOccurrenceModellingConfiguration,
        LocalConfiguration,
        MainConfiguration,
        MarginalDistributionFittingConfiguration,
        ResourceRequest,
        SlurmConfiguration,
    )

    table = MarginalDistributionFittingConfiguration(
        fit_metric_set="legacy-scales",
        gof_pvalue_calibration="legacy-screen",
        pvalue_thresholds=(0.05, 0.1),
    )
    eom_table = EventOccurrenceModellingConfiguration(
        year_start="01-01",
        missing_day_limit=10,
        synthetic_years=1000,
        reserve=0.5,
        draw_limit=1000000,
    )

    if mode == "local":
        return MainConfiguration(
            rule="main-configuration:1",
            estate_root="/estate",
            bindings="config/paths.toml",
            project="smoke.run",
            mode="local",
            seed=12345,
            marginal_distribution_fitting=table,
            event_occurrence_modelling=eom_table,
            local=LocalConfiguration(cores=1),
        )
    values = {
        "partition": "standard",
        "account": "allocation",
        "default": ResourceRequest(cpus=1, memory_mb=2000, time_minutes=60),
        "engine": ResourceRequest(cpus=1, memory_mb=1000, time_minutes=30),
        "allocation": AllocationConfiguration(
            cpus=4, memory_mb=4000, time_minutes=120, engine_cpus=1, engine_memory_mb=1000
        ),
    }
    values.update(slurm)
    if mode == "batch_job":
        values.setdefault("jobs", 4)
    return MainConfiguration(
        rule="main-configuration:1",
        estate_root="/estate",
        bindings="config/paths.toml",
        project="smoke.run",
        mode=mode,
        seed=12345,
        marginal_distribution_fitting=table,
        event_occurrence_modelling=eom_table,
        slurm=SlurmConfiguration(**values),  # type: ignore[arg-type]
    )


def test_the_bindings_read_the_configuration_only() -> None:
    """Property: the module mentions no environment, hostname, working directory, home directory or user.

    Class: the module's whole source text.
    Why it is required: a mode is a property of the machine's configuration; a value read from the process
    would make the same configuration launch differently on two invocations and nothing would record which.
    What kills it: reading an environment variable for a partition, or gating on a hostname.
    Second correct implementation: any source that names none of those; the scan is what decides.
    """
    read: list[str] = []
    for node in ast.walk(_tree()):
        if isinstance(node, ast.Attribute):
            read.append(node.attr)
        elif isinstance(node, ast.Name):
            read.append(node.id)

    assert set(read) & AMBIENT_ATTRIBUTES == set()


def test_the_band_constants_agree_with_the_commands() -> None:
    """Property: the module's four band constants equal the command's four."""
    assert modes.BAND_COMPLETED == cli.EXIT_COMPLETED
    assert modes.BAND_SUBMITTED == cli.EXIT_SUBMITTED
    assert modes.BAND_REFUSED == cli.EXIT_REFUSED
    assert modes.BAND_FAILED == cli.EXIT_ENGINE_FAILED


def test_each_generated_script_takes_its_values_from_the_configuration_it_is_given() -> None:
    """Property: two configurations differing only in partition, account, time and CPUs produce scripts differing in exactly those directives.

    Class: two allocation configurations.
    Why it is required: a script that carried a literal from the spike (the partition or account) would run
    on the wrong allocation while every single-configuration test stayed green.
    What kills it: formatting a spike value into the directives instead of the configuration's field.
    Second correct implementation: any template reading the fields; the per-line comparison decides.
    """
    first = modes.engine_batch_script(
        _configuration(
            "1_job_many_srun_tasks",
            allocation=AllocationConfiguration(
                cpus=2, memory_mb=4000, time_minutes=10, engine_cpus=1, engine_memory_mb=1000
            ),
        ),
        snakefile="/checkout/Snakefile",
        run_output="/runs/one",
    )
    second = modes.engine_batch_script(
        _configuration(
            "1_job_many_srun_tasks",
            partition="other",
            account="other-account",
            allocation=AllocationConfiguration(
                cpus=8, memory_mb=4000, time_minutes=45, engine_cpus=1, engine_memory_mb=1000
            ),
        ),
        snakefile="/checkout/Snakefile",
        run_output="/runs/one",
    )

    changed = [pair for pair in zip(first.splitlines(), second.splitlines(), strict=True) if pair[0] != pair[1]]
    directive_changes = {old.split("=")[0] for old, _ in changed if old.startswith("#SBATCH")}
    assert directive_changes == {
        "#SBATCH --partition",
        "#SBATCH --account",
        "#SBATCH --time",
        "#SBATCH --cpus-per-task",
    }
    assert any("--cores 1 " in line for line in first.splitlines())
    assert any("--cores 7 " in line for line in second.splitlines())


def test_the_script_writer_targets_the_run_output_and_the_module_writes_nothing_beside_itself(tmp_path: Path) -> None:
    """Property: the only write call in the module writes the file under the given run output.

    Class: every call whose attribute names a write, and the path the writer constructs.
    Why it is required: the script carries this machine's partition and account, so a copy written beside the
    module would publish machine values into the installed package; the shape places the script estate-side.
    What kills it: writing beside `__file__`, or a second write call for a copy.
    Second correct implementation: the same single write through another path expression; the target decides.
    """
    writes = [
        node.func.attr
        for node in ast.walk(_tree())
        if isinstance(node, ast.Call)
        and isinstance(node.func, ast.Attribute)
        and node.func.attr in {"write", "write_text"}
    ]
    assert writes == ["write_text"]

    run_output = tmp_path / "modes-review-run"
    run_output.mkdir(parents=True, exist_ok=True)
    written = modes.write_engine_batch_script(
        _configuration("1_job_many_srun_tasks"),
        snakefile="/checkout/Snakefile",
        run_output=run_output,
    )
    assert written.parent == run_output
    assert written.parent != SOURCE.parent


def test_the_allocation_engine_line_carries_the_commands_fixed_options() -> None:
    """Property: the script's engine line and the command's engine argv name the same fixed options.

    Class: the command's `engine_command` argv for a local configuration and the script's last line.
    Why it is required: the allocation runs the same workflow file through the same engine; a fixed option
    missing from the script (the report pair, `--rerun-incomplete`, a closed profile channel) would make an
    allocation run differ from a local one in behaviour nobody chose.
    What kills it: adding an option to the command's invocation and not to the script's line.
    Second correct implementation: both built from one option tuple; the two sets agree.
    """
    command = cli.engine_command(_configuration("local"), run_output=Path("/runs/one"))
    script_line = modes.engine_batch_script(
        _configuration("1_job_many_srun_tasks"), snakefile="/checkout/Snakefile", run_output="/runs/one"
    ).splitlines()[-1]
    words = re.findall(r"--[a-z-]+", script_line)

    command_options = {word for word in command if word.startswith("--")}
    script_options = set(words)
    for option in FIXED_ENGINE_OPTIONS:
        assert option in command_options, option
        assert option in script_options, option


def test_accepted_wrapped_jobs_execute_with_and_without_wait(tmp_path: Path) -> None:
    """Accepted submissions must run their payload even when the caller does not wait.

    Class: wrapped submissions from a driver executor, and waiting allocation submissions.
    A fake job id without executing its payload makes accounting report success for outputs
    that were never produced, so the shim cannot exercise the driver executor.
    Killed by: returning an accepted id without scheduling the wrapped command.
    Second correct implementation: execute synchronously in the shim, or launch a worker
    and return early for non-waiting submissions; both eventually produce the marker.
    """
    import os
    import shlex
    import subprocess
    import time

    shim = Path(__file__).parent / "slurm_shim" / "sbatch"
    environment = dict(os.environ)
    environment["SHIM_SBATCH_REFUSE"] = "0"
    for waiting in (True, False):
        marker = tmp_path / ("waiting" if waiting else "nonwaiting")
        command = [str(shim), "--parsable"]
        if waiting:
            command.append("--wait")
        command.append(f"--wrap=touch {shlex.quote(str(marker))}")
        completed = subprocess.run(command, env=environment, capture_output=True, text=True, timeout=10)
        assert completed.returncode == 0, completed.stderr
        assert completed.stdout.strip(), "the accepted submission did not identify a job"
        deadline = time.monotonic() + 2
        while not marker.exists() and time.monotonic() < deadline:
            time.sleep(0.02)
        assert marker.exists(), f"accepted wrapped job never executed: waiting={waiting}"


def test_account_query_returns_the_single_column_the_executor_requests() -> None:
    """Account listings must use the column format the executor actually requests.

    Class: account-validation queries requesting one account column, not a parsable pair.
    The executor compares whole stripped lines with the configured account, so an added
    pipe or second column makes every advertised account fail validation.
    Killed by: always emitting a two-column account row regardless of the query format.
    Second correct implementation: list one account or several accounts on separate lines;
    either preserves the requested scalar-column grammar.
    """
    import subprocess

    shim = Path(__file__).parent / "slurm_shim" / "sacctmgr"
    completed = subprocess.run(
        [str(shim), "-n", "-s", "list", "user", "probe-user", "format=account%256"],
        capture_output=True,
        text=True,
        timeout=10,
    )
    assert completed.returncode == 0, completed.stderr
    accounts = [line.strip() for line in completed.stdout.splitlines() if line.strip()]
    assert accounts
    assert all("|" not in account for account in accounts), accounts


def test_accounting_query_yields_the_configured_state_to_the_real_executor(tmp_path: Path, monkeypatch) -> None:
    """The accounting shim must report state where its consumer reads state.

    Class: successful and failed job-status queries using the executor's own query builder.
    A spike's six-column diagnostic row places the job name in the status position,
    leaving a real driver unable to recognize completion even when the job ran.
    Killed by: emitting the diagnostic row for every requested accounting format.
    Second correct implementation: honor the requested column list generically, or
    support the executor's two-column query and the diagnostic query separately.
    """
    import asyncio
    import logging
    import os

    from snakemake_executor_plugin_slurm.job_status_query import query_job_status, query_job_status_sacct

    shim = Path(__file__).parent / "slurm_shim"
    monkeypatch.setenv("PATH", str(shim) + os.pathsep + os.environ.get("PATH", ""))
    monkeypatch.delenv("SHIM_SACCT_EMPTY", raising=False)
    for expected in ("COMPLETED", "FAILED"):
        monkeypatch.setenv("SHIM_SACCT_STATE", expected)
        statuses, _ = asyncio.run(query_job_status(query_job_status_sacct("probe-run"), logging.getLogger(__name__)))
        assert statuses, "the shim returned no accounting state"
        assert set(statuses.values()) == {expected}, statuses


@pytest.fixture
def toolkit_copy(toolkit_copy: ToolkitCopy) -> ToolkitCopy:
    """The committed copy with the rows these checks stub removed, its command asking for the stub graph by name."""
    from dataclasses import replace

    from tests.workflow.conftest import commit_all

    toolkit = stubbed_bodies(toolkit_copy)
    cli_file = toolkit.package / "workflow" / "cli.py"
    cli_file.write_text(
        cli_file.read_text(encoding="utf-8")
        + "\n\n_command_prepare_run = prepare_run\n\n\n"
        + "def prepare_run(configuration, configuration_path, **kwargs):\n"
        + "    kwargs['stub_graph'] = True\n"
        + "    return _command_prepare_run(configuration, configuration_path, **kwargs)\n",
        encoding="utf-8",
    )
    return replace(toolkit, commit=commit_all(toolkit.root, "ask for the stub graph by name"))


def _allocation_cli_environment(tmp_path, toolkit_copy, estate):
    """Configure an estate and isolated child environment for the real allocation command."""
    import os

    estate.bindings.write_text(
        'rule = "path-bindings:1"\n\n[paths]\n'
        f'"smoke.run.project_directory" = "{estate.project_directory}"\n'
        f'"smoke.run.run_output" = "{estate.run_output}"\n'
        f'"smoke.run.selection" = "{estate.project_directory / "selection.toml"}"\n'
        + assembly_binding_lines(estate.project_directory),
        encoding="utf-8",
    )
    estate.configuration.write_text(
        configuration_text(
            estate_root=estate.root,
            mode="1_job_many_srun_tasks",
            overlay={
                "local": None,
                "slurm": (
                    '[slurm]\npartition = "standard"\naccount = "allocation"\n\n'
                    "[slurm.default]\ncpus = 1\nmemory_mb = 1000\ntime_minutes = 10\n\n"
                    "[slurm.allocation]\ncpus = 2\nmemory_mb = 4000\ntime_minutes = 10\n"
                    "engine_cpus = 1\nengine_memory_mb = 1000\n"
                ),
            },
        ),
        encoding="utf-8",
    )
    environment = dict(os.environ)
    environment["PYTHONPATH"] = str(toolkit_copy.root / "src")
    environment["XDG_CACHE_HOME"] = str(tmp_path / "cache")
    environment["PATH"] = str(Path(__file__).parent / "slurm_shim") + os.pathsep + environment.get("PATH", "")
    environment["SHIM_JOB_OUTPUT"] = str(tmp_path / "allocation.log")
    environment["SHIM_STATE_DIR"] = str(tmp_path / "slurm_state")
    environment["SHIM_SBATCH_REFUSE"] = "0"
    return environment


def _wait_for_json(path, predicate, timeout=120):
    import json
    import time

    deadline = time.monotonic() + timeout
    value = None
    while time.monotonic() < deadline:
        try:
            value = json.loads(Path(path).read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            value = None
        if isinstance(value, dict) and predicate(value):
            return value
        time.sleep(0.05)
    raise AssertionError(f"timed out waiting for {path}; last value {value!r}")


def test_allocation_command_refuses_without_jobs_then_submits_and_the_job_runs_the_real_graph(
    tmp_path, toolkit_copy, estate
) -> None:
    """A rejected allocation runs nothing; an accepted one returns submitted and its job builds the copied graph."""
    import json
    import subprocess
    import sys

    environment = _allocation_cli_environment(tmp_path, toolkit_copy, estate)
    command = [sys.executable, "-m", "multidriver_swg.workflow", str(estate.configuration)]
    environment["SHIM_SBATCH_REFUSE"] = "1"
    refused = subprocess.run(command, env=environment, capture_output=True, text=True, timeout=30)
    assert refused.returncode == 2, refused.stderr
    assert not list(estate.run_output.glob("*/implementation_identity.json"))
    # A refused submission leaves the attempt answered as refused, so a new start is admitted.
    environment["SHIM_SBATCH_REFUSE"] = "0"
    submitted = subprocess.run(command, env=environment, capture_output=True, text=True, timeout=30)
    assert submitted.returncode == 4, submitted.stderr
    claim = json.loads((estate.run_output / "claims" / "2.json").read_text(encoding="utf-8"))
    attempt_dir = estate.run_output / "attempts" / claim["identity"]
    ended = _wait_for_json(attempt_dir / "ended.json", lambda document: document["outcome"] == "completed")
    assert ended["exit"] == 0
    record = json.loads((estate.run_output / "run_start.json").read_text(encoding="utf-8"))
    assert record["targets"]
    assert all((estate.run_output / target).exists() for target in record["targets"])
    assert (estate.run_output / "report.zip").is_file()


def test_an_accepted_job_with_a_nonzero_exit_still_returns_submitted(tmp_path, toolkit_copy, estate) -> None:
    """A scheduler that prints a job id is an accepted submission whatever its own exit code."""
    import os
    import subprocess
    import sys

    environment = _allocation_cli_environment(tmp_path, toolkit_copy, estate)
    scheduler = tmp_path / "scheduler"
    scheduler.mkdir()
    sbatch = scheduler / "sbatch"
    sbatch.write_text("#!/bin/sh\nprintf '9002\\n'\nexit 2\n", encoding="utf-8")
    sbatch.chmod(0o755)
    environment["PATH"] = str(scheduler) + os.pathsep + environment["PATH"]
    completed = subprocess.run(
        [sys.executable, "-m", "multidriver_swg.workflow", str(estate.configuration)],
        env=environment,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert completed.returncode == 4, completed.stderr
    assert "9002" in completed.stdout


def test_the_stand_in_answers_by_job_name_cancels_only_the_named_run_and_can_fail_or_delay(tmp_path: Path) -> None:
    """The stand-in filters status and cancellation by job name, kills the payload, and exposes failure and delay knobs."""
    import os
    import subprocess
    import time

    shim = Path(__file__).parent / "slurm_shim"
    state = tmp_path / "state"
    record = tmp_path / "calls.txt"
    environment = {
        **os.environ,
        "PATH": str(shim) + os.pathsep + os.environ.get("PATH", ""),
        "SHIM_STATE_DIR": str(state),
        "SHIM_CALL_RECORD": str(record),
    }
    first = subprocess.run(
        ["sbatch", "--parsable", "--job-name", "mswg111111111111", "--wrap", "sleep 30"],
        env=environment,
        capture_output=True,
        text=True,
        timeout=10,
    )
    second = subprocess.run(
        ["sbatch", "--parsable", "--job-name", "mswg222222222222", "--wrap", "sleep 30"],
        env=environment,
        capture_output=True,
        text=True,
        timeout=10,
    )
    assert first.returncode == second.returncode == 0
    by_name = subprocess.run(
        ["squeue", "--format=%i|%T|%j", "--states=all", "--noheader", "--name", "mswg111111111111"],
        env=environment,
        capture_output=True,
        text=True,
        timeout=10,
    )
    rows = [line for line in by_name.stdout.splitlines() if line.strip()]
    assert len(rows) == 1 and rows[0].split("|")[2] == "mswg111111111111"
    cancelled = subprocess.run(
        ["scancel", "--name", "mswg111111111111"],
        env=environment,
        capture_output=True,
        text=True,
        timeout=10,
    )
    assert cancelled.returncode == 0
    deadline = time.monotonic() + 5
    states = ""
    while time.monotonic() < deadline:
        states = subprocess.run(
            [
                "sacct",
                "-X",
                "--parsable2",
                "--noheader",
                "--format=JobIdRaw,State,JobName",
                "--name",
                "mswg111111111111",
            ],
            env=environment,
            capture_output=True,
            text=True,
            timeout=10,
        ).stdout
        if "CANCELLED" in states:
            break
        time.sleep(0.05)
    assert "CANCELLED" in states
    other = subprocess.run(
        ["sacct", "-X", "--parsable2", "--noheader", "--format=JobIdRaw,State,JobName", "--name", "mswg222222222222"],
        env=environment,
        capture_output=True,
        text=True,
        timeout=10,
    ).stdout
    assert "RUNNING" in other
    subprocess.run(["scancel", second.stdout.strip()], env=environment, check=False)
    failed = subprocess.run(
        ["squeue", "--format=%i|%T", "--name", "x"],
        env={**environment, "SHIM_QUERY_FAIL": "1"},
        capture_output=True,
        text=True,
        timeout=10,
    )
    assert failed.returncode != 0
    delayed = subprocess.run(
        ["sacct", "-X", "--parsable2", "--noheader", "--format=JobIdRaw,State", "--job", "1"],
        env={**environment, "SHIM_SACCT_DELAY": "0.05", "SHIM_SACCT_EMPTY": "1"},
        capture_output=True,
        text=True,
        timeout=10,
    )
    assert delayed.returncode == 0 and delayed.stdout == ""
    assert "scancel --name mswg111111111111" in record.read_text(encoding="utf-8")
