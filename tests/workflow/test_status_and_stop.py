"""Check the status and stop operations: the seven printed conditions, exit codes, cancellation and resolution.

Status runs as a fresh process over a temporary run output and the SLURM stand-in, so each condition is read
from the files and scheduler rows an operator's login node sees. Stop is driven through the command over the
same stand-in: it closes fences, cancels the attempt's jobs and none of another run, finds an unrecorded job
by name, and leaves an unanswered submission unknown until stop runs on the login node that started it.
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
from pathlib import Path

import pytest

import multidriver_swg.workflow.attempt as attempt
import multidriver_swg.workflow.cli as cli
import multidriver_swg.workflow.condition as condition
from tests.workflow.conftest import REPO_ROOT, Estate, bind_three_keys

SHIM = Path(__file__).resolve().parent / "slurm_shim"
IDENTITY = "mswg111111111111"
OTHER = "mswg222222222222"


def _write_shim_state(state: Path, jobs: dict[str, tuple[str, str]]) -> None:
    (state / "jobs").mkdir(parents=True, exist_ok=True)
    (state / "names").mkdir(parents=True, exist_ok=True)
    for job_id, (job_state, name) in jobs.items():
        (state / "jobs" / job_id).write_text(f"{job_state} 0\n", encoding="utf-8")
        (state / "names" / job_id).write_text(f"{name}\n", encoding="utf-8")


def _shim_status(state: Path, job_id: str) -> str:
    return (state / "jobs" / job_id).read_text(encoding="utf-8").split()[0]


def _write_attempt(
    root: Path,
    *,
    host: str = attempt.current_host(),
    pid: int | None = None,
    start_time: int | None = None,
    submit: str | None = "submitting",
    run: str | None = None,
    answer: str | None = "job",
    job_id: str | None = "100",
    ended: tuple[int, str] | None = None,
    stop_mark: bool = False,
    resolved: bool = False,
    number: int = 1,
    identity: str = IDENTITY,
) -> Path:
    claims = root / "claims"
    claims.mkdir(parents=True, exist_ok=True)
    claim = attempt.Claim(
        number=number,
        identity=identity,
        mode="1_job_many_srun_tasks",
        time=attempt.now_utc(),
        host=host,
        pid=os.getpid() if pid is None else pid,
        process_start_time=(attempt.process_start_time(os.getpid()) if pid is None else start_time),
    )
    (claims / f"{number}.json").write_text(json.dumps(claim.to_document(), indent=2) + "\n", encoding="utf-8")
    if submit is not None:
        (claims / f"{number}.submit").write_text(f"{submit}\n", encoding="utf-8")
    if run is not None:
        (claims / f"{number}.run").write_text(f"{run}\n", encoding="utf-8")
    directory = root / "attempts" / identity
    directory.mkdir(parents=True, exist_ok=True)
    if answer is not None:
        document = {"format": attempt.SUBMISSION_FORMAT, "answer": answer}
        if answer == "job" and job_id is not None:
            document["job_id"] = job_id
        (directory / "submission.json").write_text(json.dumps(document) + "\n", encoding="utf-8")
    if ended is not None:
        (directory / "ended.json").write_text(
            json.dumps({"format": attempt.ENDED_FORMAT, "exit": ended[0], "outcome": ended[1]}) + "\n",
            encoding="utf-8",
        )
    if stop_mark:
        (directory / "stop.json").write_text(
            json.dumps({"format": attempt.STOP_FORMAT, "host": host, "time": attempt.now_utc()}) + "\n",
            encoding="utf-8",
        )
    if resolved:
        (directory / "resolved.json").write_text(
            json.dumps({"format": attempt.RESOLVED_FORMAT, "host": host, "time": attempt.now_utc()}) + "\n",
            encoding="utf-8",
        )
    return directory


def _environment(state: Path) -> dict[str, str]:
    environment = dict(os.environ)
    existing = environment.get("PYTHONPATH", "")
    environment["PYTHONPATH"] = str(REPO_ROOT / "src") + (os.pathsep + existing if existing else "")
    environment["PATH"] = str(SHIM) + os.pathsep + environment.get("PATH", "")
    environment["SHIM_STATE_DIR"] = str(state)
    return environment


def _run_status(estate: Estate, state: Path, **extra: str) -> subprocess.CompletedProcess[str]:
    environment = _environment(state)
    environment.update(extra)
    return subprocess.run(
        [sys.executable, "-m", "multidriver_swg.workflow", "status", str(estate.configuration)],
        env=environment,
        capture_output=True,
        text=True,
        timeout=20,
    )


@pytest.fixture
def lifecycle_estate(estate: Estate) -> Estate:
    bind_three_keys(estate, estate.project_directory / "selection.toml")
    return estate


@pytest.mark.parametrize(
    ("condition_expected", "exit_code", "setup"),
    [
        ("unknown", 2, "unanswered"),
        ("running", 0, "running"),
        ("waiting", 0, "waiting"),
        ("completed", 0, "completed"),
        ("ended at a judgement", 0, "judgement"),
        ("stopped", 0, "stopped"),
        ("failed", 0, "failed"),
    ],
)
def test_status_prints_each_condition_and_its_exit_code(
    condition_expected: str,
    exit_code: int,
    setup: str,
    tmp_path: Path,
    lifecycle_estate: Estate,
) -> None:
    root = lifecycle_estate.run_output
    state = tmp_path / "state"
    jobs: dict[str, tuple[str, str]] = {}
    if setup == "unanswered":
        _write_attempt(root, answer=None, submit="submitting")
    elif setup == "running":
        jobs = {"101": ("RUNNING", f"{IDENTITY}_row")}
        _write_attempt(root, job_id="101")
    elif setup == "waiting":
        jobs = {"100": ("COMPLETED", IDENTITY), "101": ("PENDING", f"{IDENTITY}_row")}
        _write_attempt(root, job_id="100")
    elif setup == "completed":
        jobs = {"100": ("COMPLETED", IDENTITY)}
        _write_attempt(root, job_id="100", ended=(0, "completed"))
    elif setup == "judgement":
        jobs = {"100": ("COMPLETED", IDENTITY)}
        _write_attempt(root, job_id="100", ended=(0, "judgement"))
    elif setup == "stopped":
        _write_attempt(root, submit="closed", answer=None, stop_mark=True)
    elif setup == "failed":
        jobs = {"100": ("COMPLETED", IDENTITY), "200": ("FAILED", IDENTITY)}
        earlier = _write_attempt(root, number=1, identity=OTHER, answer="job", job_id="100", ended=(0, "completed"))
        del earlier
        _write_attempt(root, number=2, identity=IDENTITY, answer="job", job_id="200", ended=(1, "failed"))
    _write_shim_state(state, jobs)

    completed = _run_status(lifecycle_estate, state)

    assert completed.returncode == exit_code, completed.stderr + completed.stdout
    assert completed.stdout.splitlines()[0] == condition_expected
    if setup == "waiting":
        assert "101" in completed.stdout
        assert "queued" in completed.stdout


def test_a_failed_query_makes_status_unknown_and_refuses_a_new_start(
    tmp_path: Path, lifecycle_estate: Estate, monkeypatch: pytest.MonkeyPatch
) -> None:
    state = tmp_path / "state"
    _write_shim_state(state, {"100": ("COMPLETED", IDENTITY)})
    _write_attempt(lifecycle_estate.run_output, job_id="100", ended=(0, "completed"))
    failed = _run_status(lifecycle_estate, state, SHIM_QUERY_FAIL="1")
    assert failed.returncode == 2
    assert failed.stdout.splitlines()[0] == "unknown"
    monkeypatch.setenv("PATH", str(SHIM) + os.pathsep + os.environ.get("PATH", ""))
    monkeypatch.setenv("SHIM_STATE_DIR", str(state))
    monkeypatch.setenv("SHIM_QUERY_FAIL", "1")
    assert condition.condition(lifecycle_estate.run_output) == condition.UNKNOWN
    from tests.workflow.conftest import PROJECT, configuration_text

    lifecycle_estate.configuration.write_text(
        configuration_text(
            estate_root=lifecycle_estate.root,
            bindings="config/paths_test.toml",
            project=PROJECT,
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
    assert cli.main([str(lifecycle_estate.configuration)]) == 2
    assert len(list((lifecycle_estate.run_output / "claims").glob("*.json"))) == 1


def test_stop_cancels_waiting_and_running_jobs_and_leaves_another_runs_job(
    tmp_path: Path, lifecycle_estate: Estate, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    state = tmp_path / "state"
    _write_shim_state(
        state,
        {
            "100": ("COMPLETED", IDENTITY),
            "101": ("PENDING", f"{IDENTITY}_row1"),
            "102": ("RUNNING", f"{IDENTITY}_row2"),
            "900": ("RUNNING", f"{OTHER}_other"),
        },
    )
    _write_attempt(lifecycle_estate.run_output, job_id="100", answer="job")
    monkeypatch.setenv("PATH", str(SHIM) + os.pathsep + os.environ.get("PATH", ""))
    monkeypatch.setenv("SHIM_STATE_DIR", str(state))
    band = cli.main(["stop", str(lifecycle_estate.configuration)])
    assert band == 0
    assert capsys.readouterr().out.splitlines()[0] == "stopped"
    assert _shim_status(state, "101") == "CANCELLED"
    assert _shim_status(state, "102") == "CANCELLED"
    assert _shim_status(state, "900") == "RUNNING"


def test_stop_finds_an_unrecorded_job_by_name(
    tmp_path: Path, lifecycle_estate: Estate, monkeypatch: pytest.MonkeyPatch
) -> None:
    state = tmp_path / "state"
    _write_shim_state(state, {"100": ("COMPLETED", IDENTITY), "101": ("RUNNING", f"{IDENTITY}_lost")})
    _write_attempt(lifecycle_estate.run_output, job_id="100")
    monkeypatch.setenv("PATH", str(SHIM) + os.pathsep + os.environ.get("PATH", ""))
    monkeypatch.setenv("SHIM_STATE_DIR", str(state))
    band = cli.main(["stop", str(lifecycle_estate.configuration)])
    assert band == 0
    assert _shim_status(state, "101") == "CANCELLED"
    assert (lifecycle_estate.run_output / "attempts" / IDENTITY / "jobs" / "101.json").is_file()


def test_unanswered_stop_is_unknown_on_another_host_and_stops_on_the_starting_host(
    tmp_path: Path, lifecycle_estate: Estate, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    state = tmp_path / "state"
    _write_shim_state(state, {})
    _write_attempt(
        lifecycle_estate.run_output,
        host="login-a",
        pid=999999,
        start_time=None,
        answer=None,
        submit="submitting",
    )
    monkeypatch.setenv("PATH", str(SHIM) + os.pathsep + os.environ.get("PATH", ""))
    monkeypatch.setenv("SHIM_STATE_DIR", str(state))
    monkeypatch.setattr(attempt, "current_host", lambda: "login-b")
    assert cli.main(["stop", str(lifecycle_estate.configuration)]) == 2
    out = capsys.readouterr().out
    assert out.splitlines()[0] == "unknown"
    assert "login-a" in out
    directory = lifecycle_estate.run_output / "attempts" / IDENTITY
    assert not (directory / "resolved.json").exists()
    assert cli.main(["stop", str(lifecycle_estate.configuration)]) == 2
    assert capsys.readouterr().out.splitlines()[0] == "unknown"
    status = _run_status(lifecycle_estate, state)
    assert status.returncode == 2 and status.stdout.splitlines()[0] == "unknown"
    monkeypatch.setattr(attempt, "current_host", lambda: "login-a")
    assert cli.main(["stop", str(lifecycle_estate.configuration)]) == 0
    assert capsys.readouterr().out.splitlines()[0] == "stopped"
    assert (directory / "resolved.json").is_file()
