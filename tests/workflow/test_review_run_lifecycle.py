"""Check claim, fence, status and stop against the way the scheduler and a shared filesystem behave.

The scheduler commands here match job names exactly, as `squeue --name` and `sacct --name` do, and
`squeue --jobs` with one job the controller has already purged fails, as the real command does.
"""

from __future__ import annotations

import contextlib
import errno
import os
import signal
import subprocess
import sys
import time
from pathlib import Path

import pytest

import multidriver_swg.workflow.attempt as attempt
import multidriver_swg.workflow.cli as cli
import multidriver_swg.workflow.condition as condition

REPO_ROOT = Path(__file__).resolve().parents[2]

_QUERY = """\
import os, sys
command = os.path.basename(sys.argv[0])
names = ids = None
args = iter(sys.argv[1:])
for arg in args:
    if arg in ("--name", "-n"):
        names = next(args).split(",")
    elif arg.startswith("--name="):
        names = arg[7:].split(",")
    elif arg in ("--jobs", "-j"):
        ids = next(args).split(",")
    elif arg.startswith("--jobs="):
        ids = arg[7:].split(",")
table = os.environ["REVIEW_JOBS"]
rows = [line.split("|") for line in open(table).read().splitlines()] if os.path.exists(table) else []
if command == "squeue":
    rows = [row for row in rows if row[3] == "1"]
    if ids and len(ids) == 1 and ids[0] not in {row[0] for row in rows}:
        sys.exit("slurm_load_jobs error: Invalid job id specified")
for job_id, state, name, _ in rows:
    if (names is None or name in names) and (ids is None or job_id in ids):
        print(f"{job_id}|{state}|{name}")
"""


def _command(directory: Path, name: str, text: str) -> None:
    path = directory / name
    path.write_text(f"#!{sys.executable}\n{text}", encoding="utf-8")
    path.chmod(0o755)


@pytest.fixture
def scheduler(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    """Put the review scheduler on PATH and return its command directory."""
    commands = tmp_path / "bin"
    commands.mkdir()
    for name in ("squeue", "sacct"):
        _command(commands, name, _QUERY)
    _command(commands, "scancel", "")
    monkeypatch.setenv("PATH", f"{commands}{os.pathsep}{os.environ['PATH']}")
    monkeypatch.setenv("REVIEW_JOBS", str(tmp_path / "jobs"))
    return commands


def _prepared(root: Path, claim: attempt.Claim) -> attempt.PreparedAttempt:
    directory = attempt.attempt_directory(root, claim.identity)
    directory.mkdir(parents=True, exist_ok=True)
    return attempt.PreparedAttempt(
        claim=claim,
        attempt_directory=directory,
        log_path=directory / attempt.LOG_FILE,
        script_path=directory / "engine_batch.sh",
        record_path=directory / "record",
    )


def _submitted(root: Path, job_id: str) -> attempt.PreparedAttempt:
    prepared = _prepared(root, attempt.claim_attempt(root, "batch_job"))
    prepared.submit_fence.write_text(f"{attempt.SUBMIT_SUBMITTING}\n", encoding="utf-8")
    attempt.write_submission(prepared.attempt_directory, attempt.SubmissionOutcome(answer="job", job_id=job_id))
    return prepared


def test_a_rows_job_left_by_a_dead_engine_is_found_by_name(tmp_path: Path, scheduler: Path) -> None:
    root = tmp_path / "out"
    prepared = _submitted(root, "100")
    identity = prepared.claim.identity
    (tmp_path / "jobs").write_text(
        f"100|FAILED|{identity}|1\n101|RUNNING|{identity}_6f1c0d9e-0000-4000-8000-000000000000|1\n",
        encoding="utf-8",
    )

    assert condition.condition(root) == "running"


def test_a_completed_run_stays_completed_after_the_controller_purges_its_job(tmp_path: Path, scheduler: Path) -> None:
    root = tmp_path / "out"
    prepared = _submitted(root, "100")
    (tmp_path / "jobs").write_text(f"100|COMPLETED|{prepared.claim.identity}|0\n", encoding="utf-8")
    attempt.write_ended(prepared.attempt_directory, exit_code=0, outcome="completed")

    assert condition.condition(root) == "completed"


def test_an_engine_that_ends_while_status_queries_is_not_reported_failed(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    root = tmp_path / "out"
    prepared = _submitted(root, "100")

    def ends_during_query(*args: object, **kwargs: object) -> tuple[attempt.Job, ...]:
        attempt.write_ended(prepared.attempt_directory, exit_code=0, outcome="completed")
        return ()

    monkeypatch.setattr(condition, "query_attempt_jobs", ends_during_query)

    assert condition.condition(root) == "completed"


def test_stop_does_not_resolve_from_a_query_made_before_the_starter_ended(
    tmp_path: Path, scheduler: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    root = tmp_path / "out"
    claim = attempt.claim_attempt(root, "batch_job")
    _prepared(root, claim).submit_fence.write_text(f"{attempt.SUBMIT_SUBMITTING}\n", encoding="utf-8")

    def submits_then_ends(_claim: attempt.Claim) -> bool:
        (tmp_path / "jobs").write_text(f"100|PENDING|{claim.identity}|1\n", encoding="utf-8")
        return True

    monkeypatch.setattr(attempt, "_starter_has_ended", submits_then_ends)
    state = attempt.stop_attempt(root, attempt.current_host())

    assert state not in attempt.ADMITS_NEW_START


def test_stop_does_not_resolve_while_a_killed_starters_sbatch_still_runs(tmp_path: Path, scheduler: Path) -> None:
    root = tmp_path / "out"
    marker = tmp_path / "sbatch.pid"
    _command(
        scheduler,
        "sbatch",
        f"import os, time\nopen({str(marker)!r}, 'w').write(str(os.getpid()))\ntime.sleep(30)\n",
    )
    starter = (
        "from pathlib import Path\n"
        "import multidriver_swg.workflow.attempt as a\n"
        f"root = Path({str(root)!r})\n"
        "c = a.claim_attempt(root, 'batch_job')\n"
        "d = a.attempt_directory(root, c.identity)\n"
        "d.mkdir(parents=True)\n"
        "a.submit_attempt(a.PreparedAttempt(c, d, d / 'log', d / 'script', d / 'record'), root)\n"
    )
    process = subprocess.Popen(
        [sys.executable, "-c", starter],
        env={**os.environ, "PYTHONPATH": str(REPO_ROOT / "src")},
        start_new_session=True,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    try:
        deadline = time.monotonic() + 20
        while not (marker.exists() and marker.read_text()) and time.monotonic() < deadline:
            time.sleep(0.02)
        sbatch_pid = int(marker.read_text())
        process.kill()
        process.wait(timeout=10)
        time.sleep(0.2)
        try:
            sbatch_alive = Path(f"/proc/{sbatch_pid}/stat").read_text().rsplit(") ", 1)[1][0] != "Z"
        except FileNotFoundError:
            sbatch_alive = False

        state = attempt.stop_attempt(root, attempt.current_host())

        # Either sbatch dies with its starter, or stop must keep the submission unanswered while it lives.
        assert not sbatch_alive or state == "unknown"
    finally:
        with contextlib.suppress(ProcessLookupError):
            os.killpg(process.pid, signal.SIGKILL)
        process.wait(timeout=10)


def test_a_submission_that_timed_out_on_the_controller_cannot_start_a_late_engine(
    tmp_path: Path, scheduler: Path
) -> None:
    root = tmp_path / "out"
    _command(
        scheduler,
        "sbatch",
        "import sys\nsys.exit('sbatch: error: Batch job submission failed: Socket timed out on send/recv operation')\n",
    )
    prepared = _prepared(root, attempt.claim_attempt(root, "batch_job"))
    attempt.submit_attempt(prepared, root)

    # The controller may have accepted the job: either the attempt stays blocking or its run fence is closed.
    assert (
        condition.condition(root) not in attempt.ADMITS_NEW_START
        or attempt.read_fence(prepared.run_fence) == attempt.FENCE_CLOSED
    )


@pytest.mark.parametrize("name", ["claims/1.json", "claims/1.submit", "claims/1.run"])
def test_a_write_that_fails_on_a_full_disk_leaves_no_empty_claim_or_fence(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, name: str
) -> None:
    path = tmp_path / name

    def full_disk(descriptor: int, data: bytes) -> int:
        raise OSError(errno.ENOSPC, "No space left on device")

    with monkeypatch.context() as patched:
        patched.setattr(os, "write", full_disk)
        with pytest.raises(OSError):
            attempt._create_exclusive(path, "submitting\n")

    assert not path.exists()


def test_an_interrupt_during_submission_does_not_claim_that_nothing_was_launched(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    def interrupted(*args: object, **kwargs: object) -> None:
        raise KeyboardInterrupt

    monkeypatch.setattr(cli.MainConfiguration, "load", lambda path: object())
    monkeypatch.setattr(cli, "run_output_directory", lambda configuration: tmp_path)
    monkeypatch.setattr(cli, "engine_placement", lambda configuration: cli.OWN_JOB)
    monkeypatch.setattr(cli.attempt_module, "prepare_cluster_attempt", lambda *a, **k: None)
    monkeypatch.setattr(cli.attempt_module, "submit_attempt", interrupted)
    configuration = tmp_path / "main.toml"
    configuration.write_text("", encoding="utf-8")

    cli.main([str(configuration)])

    assert "nothing was launched" not in capsys.readouterr().err


def test_sacct_start_time_is_local_wall_clock_with_the_skew_backoff(
    tmp_path: Path, scheduler: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from datetime import datetime

    import multidriver_swg.workflow.attempt as attempt_module

    monkeypatch.setenv("TZ", "America/New_York")
    time.tzset()
    try:
        argv_seen: list[list[str]] = []

        def record(argv: list[str]) -> str:
            argv_seen.append(list(argv))
            return ""

        monkeypatch.setattr(attempt_module, "_run_query", record)
        claim_time = attempt_module.now_utc()
        attempt_module.query_attempt_jobs("mswg111111111111", ("100",), start_time=claim_time)
        sacct = next(argv for argv in argv_seen if argv and argv[0] == "sacct")
        start = sacct[sacct.index("-S") + 1]
        parsed = datetime.strptime(start, "%Y-%m-%dT%H:%M:%S")
        assert parsed <= datetime.now()
    finally:
        monkeypatch.delenv("TZ", raising=False)
        time.tzset()


def test_an_unrelated_job_with_an_unreadable_state_does_not_make_the_attempt_unknown(
    tmp_path: Path, scheduler: Path
) -> None:
    root = tmp_path / "out"
    prepared = _submitted(root, "100")
    attempt.write_ended(prepared.attempt_directory, exit_code=0, outcome="completed")
    (tmp_path / "jobs").write_text(
        f"100|COMPLETED|{prepared.claim.identity}|0\n200|NOT_A_SLURM_STATE|someone-else|1\n",
        encoding="utf-8",
    )

    assert condition.condition(root) == "completed"
