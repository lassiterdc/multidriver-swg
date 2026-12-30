"""The lifecycle of a cluster run's attempts: claims, fences, records, submission and stopping.

A cluster run outlives the login session that starts it, so the run output keeps one numbered attempt record
under `claims/` for each start and one private folder under `attempts/{identity}/` for that attempt's script,
log, submission answer and end record. The highest claim number is the current attempt; claims are created
exclusively and are never moved or deleted.

Two fences guard one attempt. The starting command wins `claims/{n}.submit` just before it calls `sbatch`;
the engine job wins `claims/{n}.run` as its first act, carrying its scheduler job number. `stop` may close
either fence before its owner takes it, in which case the owner stands down: the starting command submits
nothing, and an engine job that starts late ends at once without touching a shared file. Whatever wins a
fence is never overwritten.

The starting command writes only into the attempt's own folder and the claims directory. After the engine
job has won the run fence, it puts the prepared run-start record in place, updates the rebuild list, clears a
stale engine lock and runs the engine; after the engine ends it writes `ended.json` with the exit and the
outcome. Every query of the scheduler records the job numbers it finds by the attempt's job name under
`attempts/{identity}/jobs/`, so a job whose number was never written can still be found and cancelled.
"""

from __future__ import annotations

import argparse
import contextlib
import json
import os
import secrets
import shutil
import socket
import subprocess
import sys
import time
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path

from multidriver_swg.run_configuration.main_configuration import MainConfiguration
from multidriver_swg.workflow.missing_computation import read_rebuild_pending, update_rebuild_pending
from multidriver_swg.workflow.modes import (
    ModeError,
    attempt_batch_script,
    cluster_engine_command,
    engine_placement,
)
from multidriver_swg.workflow.pre_run import PreRunError, prepare_run
from multidriver_swg.workflow.run_graph import run_graph
from multidriver_swg.workflow.run_start import RUN_START_FILE, read_run_start

CLAIMS_DIRECTORY = "claims"
ATTEMPTS_DIRECTORY = "attempts"
JOBS_DIRECTORY = "jobs"
CLAIM_SUFFIX = ".json"
SUBMIT_FENCE_SUFFIX = ".submit"
RUN_FENCE_SUFFIX = ".run"
SUBMISSION_FILE = "submission.json"
ENDED_FILE = "ended.json"
STOP_MARK_FILE = "stop.json"
RESOLVED_FILE = "resolved.json"
LOG_FILE = "engine.log"
CLAIM_FORMAT = "attempt-claim:1"
SUBMISSION_FORMAT = "attempt-submission:1"
ENDED_FORMAT = "attempt-end:1"
STOP_FORMAT = "attempt-stop:1"
RESOLVED_FORMAT = "attempt-resolved:1"
JOB_FORMAT = "attempt-job:1"
SUBMIT_SUBMITTING = "submitting"
FENCE_CLOSED = "closed"
IDENTITY_PREFIX = "mswg"
IDENTITY_HEX_CHARACTERS = 12
SUBMIT_TIMEOUT_SECONDS = 300.0
CANCEL_TIMEOUT_SECONDS = 60.0
CANCEL_POLL_SECONDS = 0.1
QUERY_TIMEOUT_SECONDS = 60.0

RUNNING_JOB_STATES = frozenset({"RUNNING", "COMPLETING", "STAGE_OUT", "SIGNALING", "RESIZING", "CONFIGURING"})
QUEUED_JOB_STATES = frozenset(
    {"PENDING", "REQUEUED", "REQUEUE_HOLD", "REQUEUE_FED", "RESV_DEL_HOLD", "HELD", "SUSPENDED", "STOPPED"}
)
FINISHED_JOB_STATES = frozenset(
    {
        "COMPLETED",
        "FAILED",
        "CANCELLED",
        "TIMEOUT",
        "OUT_OF_MEMORY",
        "NODE_FAIL",
        "PREEMPTED",
        "BOOT_FAIL",
        "DEADLINE",
        "REVOKED",
        "SPECIAL_EXIT",
    }
)
ALL_JOB_STATES = RUNNING_JOB_STATES | QUEUED_JOB_STATES | FINISHED_JOB_STATES

ADMITS_NEW_START = frozenset({"completed", "ended at a judgement", "stopped", "failed"})


class AttemptError(Exception):
    """An attempt record or operation could not be carried out."""


class AttemptRefusedError(AttemptError):
    """The command refused to start a cluster attempt, naming what blocks or failed."""


class SlurmQueryError(AttemptError):
    """The scheduler could not be asked, or answered a row this module cannot read."""


@dataclass(frozen=True)
class Claim:
    """One numbered attempt claim: who started it, where and when."""

    number: int
    identity: str
    mode: str
    time: str
    host: str
    pid: int
    process_start_time: int | None

    def to_document(self) -> dict[str, object]:
        return {
            "format": CLAIM_FORMAT,
            "number": self.number,
            "identity": self.identity,
            "mode": self.mode,
            "time": self.time,
            "host": self.host,
            "pid": self.pid,
            "process_start_time": self.process_start_time,
        }

    @classmethod
    def from_document(cls, document: object, path: Path) -> Claim:
        if not isinstance(document, Mapping):
            raise AttemptError(f"the claim {path} is not a JSON object")
        identity = document.get("identity")
        number = document.get("number")
        if not isinstance(identity, str) or not identity.strip():
            raise AttemptError(f"the claim {path} carries no attempt identity")
        if isinstance(number, bool) or not isinstance(number, int) or number < 1:
            raise AttemptError(f"the claim {path} carries no positive attempt number")
        host = document.get("host")
        pid = document.get("pid")
        start = document.get("process_start_time", document.get("process_start"))
        if not isinstance(host, str) or not host.strip():
            raise AttemptError(f"the claim {path} carries no host")
        if isinstance(pid, bool) or not isinstance(pid, int):
            raise AttemptError(f"the claim {path} carries no process number")
        if start is not None and (isinstance(start, bool) or not isinstance(start, int)):
            raise AttemptError(f"the claim {path} carries an invalid process start time")
        return cls(
            number=number,
            identity=identity,
            mode=str(document.get("mode", "")),
            time=str(document.get("time", "")),
            host=host,
            pid=pid,
            process_start_time=start,
        )


@dataclass(frozen=True)
class SubmissionRecord:
    """What `sbatch` answered, written into the attempt's own folder: a job number, a refusal or no answer."""

    answer: str
    job_id: str | None = None
    returncode: int | None = None
    stdout: str | None = None
    stderr: str | None = None


@dataclass(frozen=True)
class EndedRecord:
    """How the engine job ended: its exit status and the attempt's outcome."""

    outcome: str
    exit_code: int | None


@dataclass(frozen=True)
class Job:
    """One scheduler job row: its number, state and name."""

    job_id: str
    state: str
    name: str | None = None

    @property
    def running(self) -> bool:
        return self.state in RUNNING_JOB_STATES

    @property
    def queued(self) -> bool:
        return self.state in QUEUED_JOB_STATES


@dataclass(frozen=True)
class PreparedAttempt:
    """A claimed attempt whose checks passed and whose private files are written, ready to submit."""

    claim: Claim
    attempt_directory: Path
    log_path: Path
    script_path: Path
    record_path: Path

    @property
    def submit_fence(self) -> Path:
        return self.claim_path.parent / f"{self.claim.number}{SUBMIT_FENCE_SUFFIX}"

    @property
    def run_fence(self) -> Path:
        return self.claim_path.parent / f"{self.claim.number}{RUN_FENCE_SUFFIX}"

    @property
    def claim_path(self) -> Path:
        return self.attempt_directory.parents[1] / CLAIMS_DIRECTORY / f"{self.claim.number}{CLAIM_SUFFIX}"


@dataclass(frozen=True)
class SubmissionOutcome:
    """The command's answer to a submission: the answer written, the job number if any, and the input text."""

    answer: str
    job_id: str | None = None
    returncode: int | None = None
    stdout: str | None = None
    stderr: str | None = None


def current_host() -> str:
    """Return this login node's name, the value a claim records and stop compares."""
    return socket.gethostname()


def now_utc() -> str:
    """Return the current UTC time as an offset-aware ISO string."""
    return datetime.now(UTC).isoformat()


def new_identity() -> str:
    """Return a fresh attempt identity: the fixed prefix and twelve hexadecimal characters."""
    return f"{IDENTITY_PREFIX}{secrets.token_hex(IDENTITY_HEX_CHARACTERS // 2)}"


def process_start_time(pid: int) -> int | None:
    """Return the kernel start time of process `pid` from `/proc`, or None when it cannot be read."""
    try:
        text = Path(f"/proc/{pid}/stat").read_text(encoding="utf-8")
    except OSError:
        return None
    rest = text.rsplit(") ", 1)[-1].split()
    try:
        return int(rest[19])
    except (IndexError, ValueError):
        return None


def _host_boot_time() -> float | None:
    """Return this host's boot time in seconds since the epoch, or None when `/proc/stat` cannot be read."""
    try:
        for line in Path("/proc/stat").read_text(encoding="utf-8").splitlines():
            if line.startswith("btime "):
                return float(line.split()[1])
    except (OSError, ValueError, IndexError):
        return None
    return None


def _parse_claim_time(claim: Claim) -> float | None:
    try:
        return datetime.fromisoformat(claim.time).timestamp()
    except (TypeError, ValueError):
        return None


def _create_exclusive(path: Path, text: str) -> bool:
    """Create `path` with its full content only if it does not exist; return whether this call created it.

    The content is written to a temporary file first and hard-linked into place, so a failed or interrupted
    write never leaves an empty claim or fence at `path`.
    """
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(f".{path.name}.{secrets.token_hex(6)}.tmp")
    descriptor = os.open(temporary, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o644)
    try:
        try:
            data = text.encode("utf-8")
            while data:
                written = os.write(descriptor, data)
                data = data[written:]
        finally:
            os.close(descriptor)
        try:
            os.link(temporary, path)
        except FileExistsError:
            return False
        return True
    finally:
        with contextlib.suppress(FileNotFoundError):
            os.unlink(temporary)


def _read_json(path: Path) -> object:
    """Read a JSON file, retrying briefly while an exclusively created file is still being written."""
    last: Exception | None = None
    for attempt in range(20):
        try:
            return json.loads(path.read_text(encoding="utf-8"))
        except (json.JSONDecodeError, UnicodeDecodeError) as error:
            last = error
            if attempt == 19:
                break
            time.sleep(0.005)
        except OSError:
            raise
    raise AttemptError(f"the file {path} is not readable JSON: {last}")


def _write_json(path: Path, document: Mapping[str, object]) -> None:
    """Write `document` as one JSON object to `path`, replacing it atomically within its directory."""
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(f".{path.name}.{secrets.token_hex(4)}.tmp")
    temporary.write_text(json.dumps(document, indent=2) + "\n", encoding="utf-8")
    os.replace(temporary, path)


def claim_directory(run_output: str | Path) -> Path:
    """Return the run output's claims directory."""
    return Path(run_output) / CLAIMS_DIRECTORY


def attempt_directory(run_output: str | Path, identity: str) -> Path:
    """Return one attempt's private directory under the run output."""
    return Path(run_output) / ATTEMPTS_DIRECTORY / identity


def claim_path(run_output: str | Path, number: int) -> Path:
    """Return the path of attempt `number`'s claim file."""
    return claim_directory(run_output) / f"{number}{CLAIM_SUFFIX}"


def submit_fence_path(run_output: str | Path, number: int) -> Path:
    """Return the path of attempt `number`'s submit fence."""
    return claim_directory(run_output) / f"{number}{SUBMIT_FENCE_SUFFIX}"


def run_fence_path(run_output: str | Path, number: int) -> Path:
    """Return the path of attempt `number`'s run fence."""
    return claim_directory(run_output) / f"{number}{RUN_FENCE_SUFFIX}"


def _claim_numbers(directory: Path) -> tuple[int, ...]:
    if not directory.is_dir():
        return ()
    numbers = []
    for path in directory.iterdir():
        if path.is_file() and path.name.endswith(CLAIM_SUFFIX):
            stem = path.name[: -len(CLAIM_SUFFIX)]
            if stem.isdigit() and int(stem) > 0:
                numbers.append(int(stem))
    return tuple(sorted(numbers))


def current_claim(run_output: str | Path) -> Claim | None:
    """Return the highest numbered claim in `run_output`, or None when no attempt exists."""
    directory = claim_directory(run_output)
    numbers = _claim_numbers(directory)
    if not numbers:
        return None
    number = numbers[-1]
    path = claim_path(run_output, number)
    return Claim.from_document(_read_json(path), path)


def read_fence(path: str | Path) -> str | None:
    """Return the trimmed text of a fence, or None when the fence does not exist."""
    try:
        text = Path(path).read_text(encoding="utf-8").strip()
    except FileNotFoundError:
        return None
    except OSError as error:
        raise AttemptError(f"the fence {path} cannot be read: {error}") from error
    return text or None


def read_submission(attempt_dir: str | Path) -> SubmissionRecord | None:
    """Return the attempt's recorded submission answer, or None when none is on record."""
    path = Path(attempt_dir) / SUBMISSION_FILE
    if not path.exists():
        return None
    try:
        document = _read_json(path)
    except AttemptError:
        return None
    if not isinstance(document, Mapping):
        return None
    answer = document.get("answer")
    job = document.get("job_id", document.get("job_number", document.get("number")))
    if isinstance(job, int) and not isinstance(job, bool):
        job = str(job)
    if isinstance(job, str) and job.strip():
        return SubmissionRecord(
            answer="job",
            job_id=job.strip(),
            returncode=_optional_int(document.get("returncode")),
            stdout=_optional_text(document.get("stdout")),
            stderr=_optional_text(document.get("stderr")),
        )
    if answer in ("refused", "refusal") or document.get("refused") is True or document.get("refusal"):
        return SubmissionRecord(
            answer="refused",
            returncode=_optional_int(document.get("returncode")),
            stdout=_optional_text(document.get("stdout")),
            stderr=_optional_text(document.get("stderr")),
        )
    return SubmissionRecord(answer="no_answer")


def _optional_int(value: object) -> int | None:
    if isinstance(value, bool) or not isinstance(value, int):
        return None
    return value


def _optional_text(value: object) -> str | None:
    return value if isinstance(value, str) else None


def write_submission(attempt_dir: str | Path, outcome: SubmissionOutcome) -> Path:
    """Write the submission answer into the attempt's own folder and return the file written."""
    path = Path(attempt_dir) / SUBMISSION_FILE
    document: dict[str, object] = {"format": SUBMISSION_FORMAT, "answer": outcome.answer}
    if outcome.job_id is not None:
        document["job_id"] = outcome.job_id
    if outcome.returncode is not None:
        document["returncode"] = outcome.returncode
    if outcome.stdout is not None:
        document["stdout"] = outcome.stdout
    if outcome.stderr is not None:
        document["stderr"] = outcome.stderr
    _write_json(path, document)
    return path


def read_ended(attempt_dir: str | Path) -> EndedRecord | None:
    """Return the attempt's recorded engine ending, or None when `ended.json` is absent or unreadable."""
    path = Path(attempt_dir) / ENDED_FILE
    if not path.exists():
        return None
    try:
        document = _read_json(path)
    except AttemptError:
        return None
    if not isinstance(document, Mapping):
        return None
    outcome = document.get("outcome")
    if not isinstance(outcome, str) or not outcome.strip():
        return None
    exit_code = document.get("exit", document.get("engine_exit", document.get("returncode")))
    if isinstance(exit_code, bool) or not isinstance(exit_code, int):
        exit_code = None
    return EndedRecord(outcome=outcome.strip(), exit_code=exit_code)


def write_ended(attempt_dir: str | Path, *, exit_code: int, outcome: str) -> Path:
    """Write the attempt's engine ending into its own folder and return the file written."""
    path = Path(attempt_dir) / ENDED_FILE
    _write_json(path, {"format": ENDED_FORMAT, "exit": exit_code, "outcome": outcome})
    return path


def stop_mark_path(attempt_dir: str | Path) -> Path:
    return Path(attempt_dir) / STOP_MARK_FILE


def resolved_path(attempt_dir: str | Path) -> Path:
    return Path(attempt_dir) / RESOLVED_FILE


def write_stop_mark(attempt_dir: str | Path, host: str) -> Path | None:
    """Write the attempt's stop mark if none exists; return the path when this call wrote it."""
    path = stop_mark_path(attempt_dir)
    created = _create_exclusive(
        path, json.dumps({"format": STOP_FORMAT, "host": host, "time": now_utc()}, indent=2) + "\n"
    )
    return path if created else None


def write_resolved(attempt_dir: str | Path, host: str) -> Path | None:
    """Write the attempt's resolution record if none exists; return the path when this call wrote it."""
    path = resolved_path(attempt_dir)
    created = _create_exclusive(
        path, json.dumps({"format": RESOLVED_FORMAT, "host": host, "time": now_utc()}, indent=2) + "\n"
    )
    return path if created else None


def jobs_directory(attempt_dir: str | Path) -> Path:
    return Path(attempt_dir) / JOBS_DIRECTORY


def record_job_number(attempt_dir: str | Path, job_id: str, name: str | None = None) -> None:
    """Leave `job_id` in the attempt's jobs directory, once, with the job name that was read."""
    directory = jobs_directory(attempt_dir)
    path = directory / f"{job_id}.json"
    if path.exists():
        return
    document = {"format": JOB_FORMAT, "job_id": job_id}
    if name:
        document["name"] = name
    _create_exclusive(path, json.dumps(document, indent=2) + "\n")


def read_job_numbers(attempt_dir: str | Path) -> tuple[str, ...]:
    """Return the job numbers recorded under the attempt's jobs directory."""
    directory = jobs_directory(attempt_dir)
    if not directory.is_dir():
        return ()
    found: set[str] = set()
    for path in directory.iterdir():
        if not path.is_file():
            continue
        stem = path.name[: -len(CLAIM_SUFFIX)] if path.name.endswith(CLAIM_SUFFIX) else path.name
        if stem.isdigit():
            found.add(stem)
            continue
        if path.name.endswith(CLAIM_SUFFIX):
            with contextlib.suppress(AttemptError):
                document = _read_json(path)
                if isinstance(document, Mapping):
                    job = document.get("job_id", document.get("job_number", document.get("number")))
                    if isinstance(job, int) and not isinstance(job, bool):
                        job = str(job)
                    if isinstance(job, str) and job.strip():
                        found.add(job.strip())
    return tuple(sorted(found))


def claim_attempt(
    run_output: str | Path,
    mode: str,
    *,
    number: int | None = None,
    host: str | None = None,
) -> Claim:
    """Create the next numbered claim exclusively; raise when another start took that number first.

    A caller that read the current attempt before calling passes `number` as the next one it saw, so two
    starts that saw the same ended attempt both try the same number and exactly one creates it. With no
    `number` the claim is the number after the highest claim present when the call runs.
    """
    directory = claim_directory(run_output)
    directory.mkdir(parents=True, exist_ok=True)
    if number is None:
        numbers = _claim_numbers(directory)
        number = (numbers[-1] + 1) if numbers else 1
    claim = Claim(
        number=number,
        identity=new_identity(),
        mode=mode,
        time=now_utc(),
        host=current_host() if host is None else host,
        pid=os.getpid(),
        process_start_time=process_start_time(os.getpid()),
    )
    path = claim_path(run_output, number)
    if not _create_exclusive(path, json.dumps(claim.to_document(), indent=2) + "\n"):
        raise AttemptRefusedError(
            f"another start of this run output has already claimed attempt {number}; "
            "only one start of a run output may claim an attempt"
        )
    return claim


def _seam(name: str) -> None:
    """A point a test may pause or replace to observe the start between its writes; production does nothing."""
    return None


def _close_fences(run_output: str | Path, claim: Claim) -> None:
    """Try to close both fences of the attempt; whichever exists already is left untouched."""
    _create_exclusive(submit_fence_path(run_output, claim.number), f"{FENCE_CLOSED}\n")
    _create_exclusive(run_fence_path(run_output, claim.number), f"{FENCE_CLOSED}\n")


def prepare_cluster_attempt(
    configuration: MainConfiguration,
    configuration_path: str | Path,
    *,
    snakefile: str | Path,
    run_output: str | Path,
    prepare: Callable[..., object] | None = None,
) -> PreparedAttempt:
    """Claim the output and prepare one cluster attempt's private files without writing shared output files."""
    prepare_step = prepare_run if prepare is None else prepare
    if engine_placement(configuration) != "own_job":
        raise AttemptRefusedError(
            f"mode {configuration.mode!r} does not run the engine in its own job, so it claims no attempt"
        )
    from multidriver_swg.workflow.condition import condition  # local import avoids a module cycle

    root = Path(run_output)
    existing = current_claim(root)
    if existing is not None:
        state = condition(root)
        if state not in ADMITS_NEW_START:
            raise AttemptRefusedError(
                f"the run output {root} already has attempt {existing.number} in condition {state!r}, "
                "which does not admit a new start"
            )
    _seam("before_claim")
    expected_number = 1 if existing is None else existing.number + 1
    try:
        claim = claim_attempt(root, configuration.mode, number=expected_number)
    except AttemptRefusedError:
        raise
    directory = attempt_directory(root, claim.identity)
    directory.mkdir(parents=True, exist_ok=True)
    record_path = directory / RUN_START_FILE
    script_path = directory / "engine_batch.sh"
    log_path = directory / LOG_FILE
    try:
        _seam("before_run_start_record")
        prepare_step(
            configuration,
            configuration_path,
            record_path=record_path,
            update_pending=False,
        )
        _seam("before_batch_script")
        script = attempt_batch_script(
            configuration,
            identity=claim.identity,
            number=claim.number,
            snakefile=snakefile,
            run_output=root,
            log_path=log_path,
        )
        script_path.write_text(script, encoding="utf-8")
    except (PreRunError, ModeError, OSError, UnicodeDecodeError) as error:
        _close_fences(root, claim)
        raise AttemptRefusedError(str(error)) from error
    return PreparedAttempt(
        claim=claim,
        attempt_directory=directory,
        log_path=log_path,
        script_path=script_path,
        record_path=record_path,
    )


def _parse_submission_stdout(stdout: str | None) -> str | None:
    for line in (stdout or "").splitlines():
        for field in line.strip().split(";"):
            candidate = field.strip()
            if candidate:
                return candidate
    return None


def _die_with_parent() -> None:
    """Ask the kernel to kill the calling child if its parent process dies."""
    try:
        import ctypes
        import signal as signal_module

        libc = ctypes.CDLL("libc.so.6", use_errno=True)
        libc.prctl(1, signal_module.SIGKILL)
    except (OSError, AttributeError):
        return None


def submit_attempt(
    prepared: PreparedAttempt,
    run_output: str | Path,
    *,
    timeout: float = SUBMIT_TIMEOUT_SECONDS,
) -> SubmissionOutcome:
    """Take the submit fence, call `sbatch --parsable` under the time limit, and record what came back."""
    root = Path(run_output)
    _seam("before_submit_fence")
    if not _create_exclusive(prepared.submit_fence, f"{SUBMIT_SUBMITTING}\n"):
        return SubmissionOutcome(answer="closed")
    _seam("before_sbatch")
    process: subprocess.Popen[str] | None = None
    try:
        process = subprocess.Popen(
            ["sbatch", "--parsable", str(prepared.script_path)],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            preexec_fn=_die_with_parent,
        )
        stdout, stderr = process.communicate(timeout=timeout)
    except subprocess.TimeoutExpired:
        if process is not None:
            process.kill()
            out, err = process.communicate()
        else:
            out, err = None, None
        outcome = SubmissionOutcome(
            answer="no_answer",
            stdout=out if isinstance(out, str) else None,
            stderr=err if isinstance(err, str) else None,
        )
        _seam("before_submission_record")
        write_submission(prepared.attempt_directory, outcome)
        return outcome
    except KeyboardInterrupt:
        if process is not None:
            with contextlib.suppress(OSError):
                process.kill()
            with contextlib.suppress(OSError, KeyboardInterrupt, subprocess.TimeoutExpired):
                process.communicate(timeout=5)
        outcome = SubmissionOutcome(answer="no_answer", stderr="interrupted during submission")
        _seam("before_submission_record")
        write_submission(prepared.attempt_directory, outcome)
        return outcome
    except OSError as error:
        outcome = SubmissionOutcome(answer="no_answer", stderr=str(error))
        _seam("before_submission_record")
        write_submission(prepared.attempt_directory, outcome)
        _close_fences(root, prepared.claim)
        return outcome
    returncode = process.returncode if process is not None else -1
    job_id = _parse_submission_stdout(stdout)
    if job_id is not None:
        outcome = SubmissionOutcome(
            answer="job",
            job_id=job_id,
            returncode=returncode,
            stdout=stdout,
            stderr=stderr,
        )
    elif returncode != 0:
        _create_exclusive(prepared.run_fence, f"{FENCE_CLOSED}\n")
        outcome = SubmissionOutcome(
            answer="refused",
            returncode=returncode,
            stdout=stdout,
            stderr=stderr,
        )
    else:
        outcome = SubmissionOutcome(
            answer="no_answer",
            returncode=returncode,
            stdout=stdout,
            stderr=stderr,
        )
    _seam("before_submission_record")
    write_submission(prepared.attempt_directory, outcome)
    return outcome


def _job_state(token: str) -> str:
    state = token.strip().split()[0].rstrip("+").upper() if token.strip() else ""
    if state not in ALL_JOB_STATES:
        raise SlurmQueryError(f"the scheduler returned the unreadable job state {token!r}")
    return state


def _run_query(argv: Sequence[str]) -> str:
    try:
        completed = subprocess.run(
            list(argv),
            capture_output=True,
            text=True,
            check=False,
            timeout=QUERY_TIMEOUT_SECONDS,
        )
    except (OSError, subprocess.TimeoutExpired) as error:
        raise SlurmQueryError(f"the scheduler query {list(argv)} could not be run: {error}") from error
    if completed.returncode != 0:
        detail = completed.stderr.strip() or completed.stdout.strip() or f"exit {completed.returncode}"
        raise SlurmQueryError(f"the scheduler query {list(argv)} failed: {detail}")
    return completed.stdout


def _merge_jobs(rows: list[Job]) -> tuple[Job, ...]:
    merged: dict[str, Job] = {}
    rank = {"running": 0, "queued": 1, "finished": 2}

    def order(job: Job) -> int:
        if job.running:
            return rank["running"]
        if job.queued:
            return rank["queued"]
        return rank["finished"]

    for job in rows:
        previous = merged.get(job.job_id)
        if previous is None or order(job) < order(previous):
            name = job.name or (previous.name if previous else None)
            merged[job.job_id] = Job(job_id=job.job_id, state=job.state, name=name)
        elif previous.name is None and job.name:
            merged[job.job_id] = Job(job_id=previous.job_id, state=previous.state, name=job.name)
    return tuple(merged[key] for key in sorted(merged, key=lambda value: (len(value), value)))


def _start_text(claim_time: str | None) -> str | None:
    """Return the claim time as a local wall-clock sacct start, backed off five minutes for clock skew."""
    if not claim_time:
        return None
    try:
        return (datetime.fromisoformat(claim_time) - timedelta(minutes=5)).astimezone().strftime("%Y-%m-%dT%H:%M:%S")
    except (TypeError, ValueError):
        return None


def query_attempt_jobs(
    identity: str,
    job_ids: Sequence[str],
    *,
    attempt_dir: str | Path | None = None,
    start_time: str | None = None,
) -> tuple[Job, ...]:
    """List this user's jobs and keep those recorded for the attempt or named by its identity."""
    recorded = {value for value in job_ids if value and value != FENCE_CLOSED}
    commands: list[Sequence[str]] = [
        ["squeue", "--me", "--all", "--format=%i|%T|%j", "--states=all", "--noheader"],
    ]
    sacct_command = ["sacct", "-X", "--parsable2", "--noheader", "--format=JobIdRaw,State,JobName"]
    start = _start_text(start_time)
    if start is not None:
        sacct_command.extend(["-S", start])
    commands.append(sacct_command)
    rows: list[Job] = []
    failures: list[SlurmQueryError] = []
    for argv in commands:
        try:
            text = _run_query(argv)
        except SlurmQueryError as error:
            failures.append(error)
            continue
        try:
            selected: list[Job] = []
            for line in text.splitlines():
                if not line.strip():
                    continue
                fields = line.split("|")
                if len(fields) < 2:
                    raise SlurmQueryError(f"the scheduler row {line!r} is not '<job id>|<state>'")
                job_id = fields[0].strip()
                name = fields[2].strip() if len(fields) > 2 else ""
                named = bool(name) and (name == identity or name.startswith(f"{identity}_"))
                if not named and job_id not in recorded:
                    continue
                if not job_id:
                    raise SlurmQueryError(f"the scheduler row {line!r} carries no job number")
                selected.append(Job(job_id=job_id, state=_job_state(fields[1]), name=name or None))
        except SlurmQueryError as error:
            failures.append(error)
            continue
        for job in selected:
            named = job.name is not None and (job.name == identity or job.name.startswith(f"{identity}_"))
            if named and attempt_dir is not None:
                record_job_number(attempt_dir, job.job_id, job.name)
            rows.append(job)
    if failures:
        raise failures[0]
    return _merge_jobs(rows)


def recorded_job_numbers(run_output: str | Path, claim: Claim, attempt_dir: str | Path) -> tuple[str, ...]:
    """Return every job number on record for the attempt: submission, run fence and jobs directory."""
    ids: set[str] = set()
    submission = read_submission(attempt_dir)
    if submission is not None and submission.job_id:
        ids.add(submission.job_id)
    run_word = read_fence(run_fence_path(run_output, claim.number))
    if run_word and run_word != FENCE_CLOSED:
        ids.add(run_word)
    ids.update(read_job_numbers(attempt_dir))
    return tuple(sorted(ids))


def _starter_has_ended(claim: Claim) -> bool:
    """Whether the starting command that wrote `claim` is no longer running on this host."""
    claim_time = _parse_claim_time(claim)
    boot = _host_boot_time()
    if boot is not None and claim_time is not None and boot > claim_time + 1.0:
        return True
    current = process_start_time(claim.pid)
    if claim.process_start_time is None:
        return current is None
    return current != claim.process_start_time


def _cancel_jobs(job_ids: Sequence[str]) -> None:
    if not job_ids:
        return
    try:
        subprocess.run(
            ["scancel", *job_ids],
            capture_output=True,
            text=True,
            check=False,
            timeout=QUERY_TIMEOUT_SECONDS,
        )
    except (OSError, subprocess.TimeoutExpired):
        return


def _live_jobs(root: Path, claim: Claim, attempt_dir: Path) -> tuple[tuple[Job, ...], bool]:
    """Return live jobs and whether the queries succeeded."""
    try:
        jobs = query_attempt_jobs(
            claim.identity,
            recorded_job_numbers(root, claim, attempt_dir),
            attempt_dir=attempt_dir,
            start_time=claim.time,
        )
    except SlurmQueryError:
        return (), False
    return tuple(job for job in jobs if job.running or job.queued), True


def _wait_until_no_live(
    root: Path,
    claim: Claim,
    attempt_dir: Path,
    *,
    previous_ids: set[str] | None = None,
    timeout: float = CANCEL_TIMEOUT_SECONDS,
) -> tuple[tuple[Job, ...], bool]:
    deadline = time.monotonic() + timeout
    while True:
        live, ok = _live_jobs(root, claim, attempt_dir)
        if not ok:
            return live, False
        relevant = live if previous_ids is None else tuple(job for job in live if job.job_id in previous_ids)
        if not relevant:
            return live, True
        if time.monotonic() >= deadline:
            return live, True
        _cancel_jobs([job.job_id for job in relevant])
        time.sleep(CANCEL_POLL_SECONDS)


def _engine_job_ids(root: Path, claim: Claim, attempt_dir: Path, live: Sequence[Job]) -> set[str]:
    ids: set[str] = set()
    submission = read_submission(attempt_dir)
    if submission is not None and submission.job_id:
        ids.add(submission.job_id)
    run_word = read_fence(run_fence_path(root, claim.number))
    if run_word and run_word != FENCE_CLOSED:
        ids.add(run_word)
    for job in live:
        if job.name == claim.identity:
            ids.add(job.job_id)
    return ids


def _cancel_attempt_jobs(root: Path, claim: Claim, attempt_dir: Path) -> None:
    live, ok = _live_jobs(root, claim, attempt_dir)
    if not ok:
        return
    engine_ids = _engine_job_ids(root, claim, attempt_dir, live)
    engine_jobs = tuple(job for job in live if job.job_id in engine_ids)
    if engine_jobs:
        _cancel_jobs([job.job_id for job in engine_jobs])
        live, ok = _wait_until_no_live(root, claim, attempt_dir, previous_ids={job.job_id for job in engine_jobs})
        if not ok:
            return
    remaining = tuple(job for job in live if job.running or job.queued)
    if remaining:
        _cancel_jobs([job.job_id for job in remaining])
    _wait_until_no_live(root, claim, attempt_dir)


def _unanswered(
    submit_word: str | None, submission: SubmissionRecord | None, job_numbers: Sequence[str], resolved: bool
) -> bool:
    if submit_word != SUBMIT_SUBMITTING:
        return False
    if submission is not None and submission.answer in ("job", "refused"):
        return False
    return not (job_numbers or resolved)


def stop_attempt(run_output: str | Path, host: str) -> str:
    """Close an attempt's fences, cancel its jobs, resolve an unanswered submission on its host, and return its condition."""
    from multidriver_swg.workflow.condition import condition

    root = Path(run_output)
    claim = current_claim(root)
    if claim is None:
        return condition(root)
    directory = attempt_directory(root, claim.identity)
    directory.mkdir(parents=True, exist_ok=True)
    _close_fences(root, claim)
    write_stop_mark(directory, host)
    _cancel_attempt_jobs(root, claim, directory)
    submit_word = read_fence(submit_fence_path(root, claim.number))
    numbers = list(read_job_numbers(directory))
    run_word = read_fence(run_fence_path(root, claim.number))
    if run_word and run_word != FENCE_CLOSED:
        numbers.append(run_word)
    unresolved = _unanswered(
        submit_word,
        read_submission(directory),
        tuple(numbers),
        resolved_path(directory).exists(),
    )
    if unresolved and host == claim.host and _starter_has_ended(claim):
        run_word = read_fence(run_fence_path(root, claim.number))
        if run_word == FENCE_CLOSED:
            fresh_live, queries_ok = _live_jobs(root, claim, directory)
            if queries_ok and not fresh_live:
                write_resolved(directory, host)
    return condition(root)


def _publish_run_start(root: Path, attempt_dir: Path) -> tuple:
    record_path = attempt_dir / RUN_START_FILE
    record = read_run_start(record_path)
    data = record_path.read_text(encoding="utf-8")
    temporary = root / f".{RUN_START_FILE}.{secrets.token_hex(4)}.tmp"
    temporary.write_text(data, encoding="utf-8")
    os.replace(temporary, root / RUN_START_FILE)
    return record


def _clear_engine_lock(root: Path) -> None:
    shutil.rmtree(root / ".snakemake" / "locks", ignore_errors=True)


def run_engine_job(
    *,
    run_output: str | Path,
    number: int,
    identity: str,
    snakefile: str | Path,
) -> int:
    """The batch script's work: win the run fence, publish shared files, run the engine and record its end."""
    root = Path(run_output)
    fence = run_fence_path(root, number)
    job_id = os.environ.get("SLURM_JOB_ID", "").strip() or "unknown"
    if not _create_exclusive(fence, f"{job_id}\n"):
        return 0
    directory = attempt_directory(root, identity)
    record = _publish_run_start(root, directory)
    graph = run_graph(record)
    update_rebuild_pending(root, record.targets, graph)
    _clear_engine_lock(root)
    configuration = MainConfiguration.load(record.main_configuration)
    pending = tuple(read_rebuild_pending(root))
    from multidriver_swg.workflow.cli import engine_environment  # local import avoids a module cycle

    command = cluster_engine_command(
        configuration,
        identity=identity,
        snakefile=snakefile,
        run_output=root,
        pending=pending,
    )
    completed = subprocess.run(
        command,
        cwd=str(root),
        env=engine_environment(os.environ),
        check=False,
    )
    if completed.returncode == 0:
        complete = all((root / target).exists() for target in record.targets)
        outcome = "completed" if complete else "judgement"
    else:
        outcome = "failed"
    write_ended(directory, exit_code=completed.returncode, outcome=outcome)
    return completed.returncode


def _engine_main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="multidriver_swg.workflow.attempt")
    subparsers = parser.add_subparsers(dest="operation", required=True)
    engine = subparsers.add_parser("run-engine")
    engine.add_argument("--run-output", type=Path, required=True)
    engine.add_argument("--number", type=int, required=True)
    engine.add_argument("--identity", required=True)
    engine.add_argument("--snakefile", type=Path, required=True)
    arguments = parser.parse_args(argv)
    if arguments.operation == "run-engine":
        return run_engine_job(
            run_output=arguments.run_output,
            number=arguments.number,
            identity=arguments.identity,
            snakefile=arguments.snakefile,
        )
    parser.error(f"unknown operation {arguments.operation!r}")
    return 2


if __name__ == "__main__":
    sys.exit(_engine_main())
