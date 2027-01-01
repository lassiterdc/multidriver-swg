"""The CPU, memory and time request each row runs under, and the grant its runner records.

The machine file states one default request and, for a named row, a request that overrides any of
the three fields; this module turns that table into the run's per-row requests, refuses a table the
run's rule table cannot satisfy, and composes the engine options that make each request the row's
`threads`, `mem_mb` and `runtime`. It owns the `{row}/granted.json` record the row runner writes in
every mode and the small watcher process that ends a row which passes its time inside the
one-allocation job.

The refusals are one class, `RequestError`, because every one is repaired by editing one field of
the machine file: a row name the graph does not hold, several CPUs for a row whose `multi_cpu` is
false, and a request larger than the one-allocation job leaves after the engine's share.

The watcher is a child process of the row it watches. It is started only in the one-allocation mode,
where SLURM bounds the allocation's whole wall time and nothing else bounds one row's. When the
row's time passes, the watcher stops the row's process so it spawns no worker, ends the row and
every descendant it finds, and exits; the engine sees the failed job, removes its declared outputs
and marks them incomplete. A row that ends first stops its watcher, and a watcher whose row died
without stopping it exits on its own rather than signalling a recycled process number.
"""

from __future__ import annotations

import contextlib
import json
import os
import signal
import subprocess
import sys
import time
from collections.abc import Generator, Mapping, Sequence
from contextvars import ContextVar
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from multidriver_swg.run_configuration.main_configuration import MainConfiguration, SlurmConfiguration
    from multidriver_swg.workflow.graph import RuleSpec

GRANTED_FILE = "granted.json"
"""The file the row runner writes beside the row's identity: what the engine granted the row."""

ALLOCATION_MODE = "1_job_many_srun_tasks"
"""The one mode whose rows are watched: the whole allocation has one time limit and no per-row one."""

SECONDS_PER_MINUTE = 60
"""How many seconds one request minute is; the watcher's deadline is `time_minutes` times this."""

_POLL_SECONDS = 0.2

_GRANTED_FIELDS = ("cpus", "memory_mb", "time_minutes")


class RequestError(Exception):
    """The machine file's requests are outside what the run's rule table and allocation admit.

    One class for every refusal, because the command maps all of them to one band — the run did not
    start — and the message names the field the operator edits.
    """


@dataclass(frozen=True)
class RowRequest:
    """One row's resolved CPU, memory and time request, all three a positive integer."""

    cpus: int
    """The CPUs the row asks for, as a positive integer."""

    memory_mb: int
    """The memory the row asks for, in megabytes, as a positive integer."""

    time_minutes: int
    """The wall time the row allows, in minutes, as a positive integer."""


@dataclass(frozen=True)
class GrantedResources:
    """What the engine granted one row: its CPUs, and its memory and time when the row stated them."""

    cpus: int
    """The CPUs the engine granted the row, as a positive integer."""

    memory_mb: int | None = None
    """The memory the engine granted the row, in megabytes, or `None` when the row stated none."""

    time_minutes: int | None = None
    """The wall time the engine granted the row, in minutes, or `None` when the row stated none."""

    def to_document(self) -> dict[str, object]:
        """Return the grant as the one JSON object `granted.json` carries."""
        return {
            "cpus": self.cpus,
            "memory_mb": self.memory_mb,
            "time_minutes": self.time_minutes,
        }

    @classmethod
    def from_document(cls, document: object, where: str) -> GrantedResources:
        """Return `document` read as this form, refusing a missing or invalid field under `where`."""
        if not isinstance(document, Mapping):
            raise RequestError(f"{where} is {document!r}: it is one JSON object carrying {', '.join(_GRANTED_FIELDS)}")
        unknown = sorted(set(document) - set(_GRANTED_FIELDS))
        if unknown:
            raise RequestError(
                f"{where} carries the key {unknown[0]!r}: the form is exactly {', '.join(_GRANTED_FIELDS)}"
            )
        for field_name in _GRANTED_FIELDS:
            if field_name not in document:
                raise RequestError(f"{where} omits the field {field_name!r}: the grant states all three fields")
        cpus = _positive_whole(document["cpus"], f"{where} field 'cpus'")
        memory_mb = _optional_positive_whole(document["memory_mb"], f"{where} field 'memory_mb'")
        time_minutes = _optional_positive_whole(document["time_minutes"], f"{where} field 'time_minutes'")
        return cls(cpus=cpus, memory_mb=memory_mb, time_minutes=time_minutes)


@dataclass(frozen=True)
class RuleGrant:
    """The grant a rule job's scope carries: what the engine gave the row, and the launch mode it runs in."""

    resources: GrantedResources
    mode: str


_ACTIVE_GRANT: ContextVar[RuleGrant | None] = ContextVar("multidriver_swg.rule_grant", default=None)


def resolve_requests(configuration: MainConfiguration, rows: Sequence[RuleSpec]) -> dict[str, RowRequest]:
    """Return each row's request from `configuration`'s machine table, refusing an unsatisfiable one.

    Every row name of `[slurm.rows]` must be a row of `rows`; a row whose `multi_cpu` is false gets one
    CPU under the default, and a per-row request of several CPUs for it is refused; and in the
    one-allocation mode a row's request may not be larger than the allocation less the engine's share
    (nor longer than the allocation's own time). An empty mapping means the configuration states no
    table entry to read — a local run with no `[slurm]` table.
    """
    slurm = configuration.slurm
    if slurm is None or slurm.default is None:
        return {}
    by_name = {rule.name: rule for rule in rows}
    for row_name in slurm.rows:
        if row_name not in by_name:
            raise RequestError(
                f"field 'slurm.rows.{row_name}' names no row of the run's rule table: a request names a row "
                "of the graph; remove the table or correct the row name"
            )
    requests = {rule.name: _request_for(slurm, rule, strict=True) for rule in rows}
    if configuration.mode == ALLOCATION_MODE and slurm.allocation is not None:
        _refuse_requests_larger_than_allocation(slurm, requests)
    return requests


def request_arguments(configuration: MainConfiguration, rows: Sequence[RuleSpec]) -> tuple[str, ...]:
    """Return the engine options that make each row's request its `threads`, `mem_mb` and `runtime`.

    Empty when the configuration states no request — a local run with no `[slurm]` table — so no mode
    adds an option for a value the machine file never stated. The values come from the same resolution
    as `resolve_requests`, which is where an unsatisfiable table is refused; this projection raises
    nothing, so composing a launch plan before the pre-run step cannot fail with an uncaught refusal.
    """
    slurm = configuration.slurm
    if slurm is None or slurm.default is None:
        return ()
    requests = {rule.name: _request_for(slurm, rule, strict=False) for rule in rows}
    threads = tuple(f"{name}={request.cpus}" for name, request in requests.items())
    resources = tuple(
        pair
        for name, request in requests.items()
        for pair in (f"{name}:mem_mb={request.memory_mb}", f"{name}:runtime={request.time_minutes}")
    )
    return ("--set-threads", *threads, "--set-resources", *resources)


def _request_for(slurm: SlurmConfiguration, rule: RuleSpec, *, strict: bool) -> RowRequest:
    """Return the effective request of `rule`, refusing an explicit multi-CPU row request when `strict`."""
    assert slurm.default is not None
    override = slurm.rows.get(rule.name)
    cpus = _override_value(override, "cpus", slurm.default.cpus)
    memory_mb = _override_value(override, "memory_mb", slurm.default.memory_mb)
    time_minutes = _override_value(override, "time_minutes", slurm.default.time_minutes)
    if not rule.multi_cpu:
        if strict and override is not None and override.cpus is not None and override.cpus > 1:
            raise RequestError(
                f"field 'slurm.rows.{rule.name}.cpus' is {override.cpus!r}: row {rule.name!r} cannot use "
                "several CPUs, so its request states one CPU at most; remove the field or set it to 1"
            )
        cpus = 1
    return RowRequest(cpus=cpus, memory_mb=memory_mb, time_minutes=time_minutes)


def _override_value(override: object, field_name: str, default: int) -> int:
    """Return the row's override value for `field_name`, or `default` when the row states none."""
    if override is None:
        return default
    value = getattr(override, field_name)
    return default if value is None else value


def _refuse_requests_larger_than_allocation(slurm: SlurmConfiguration, requests: Mapping[str, RowRequest]) -> None:
    """Refuse a row whose request the one-allocation job cannot fit after the engine's share."""
    assert slurm.allocation is not None
    allocation = slurm.allocation
    remaining_cpus = allocation.cpus - allocation.engine_cpus
    remaining_memory_mb = allocation.memory_mb - allocation.engine_memory_mb
    for name, request in requests.items():
        override = slurm.rows.get(name)
        if request.cpus > remaining_cpus:
            source = (
                f"slurm.rows.{name}.cpus"
                if override is not None and override.cpus is not None
                else "slurm.default.cpus"
            )
            raise RequestError(
                f"field '{source}' gives row {name!r} {request.cpus!r} CPUs, more than the one-allocation job "
                f"leaves after the engine's share ({remaining_cpus}); the row can never start, so raise "
                "slurm.allocation.cpus or lower the request"
            )
        if request.memory_mb > remaining_memory_mb:
            source = (
                f"slurm.rows.{name}.memory_mb"
                if override is not None and override.memory_mb is not None
                else "slurm.default.memory_mb"
            )
            raise RequestError(
                f"field '{source}' gives row {name!r} {request.memory_mb!r} MB, more than the one-allocation "
                f"job leaves after the engine's share ({remaining_memory_mb}); the row can never start, so "
                "raise slurm.allocation.memory_mb or lower the request"
            )
        if request.time_minutes > allocation.time_minutes:
            source = (
                f"slurm.rows.{name}.time_minutes"
                if override is not None and override.time_minutes is not None
                else "slurm.default.time_minutes"
            )
            raise RequestError(
                f"field '{source}' gives row {name!r} {request.time_minutes!r} minutes, longer than the "
                f"one-allocation job's own time limit ({allocation.time_minutes}); the row can never finish, "
                "so raise slurm.allocation.time_minutes or lower the request"
            )


def write_granted(directory: str | Path, granted: GrantedResources) -> Path:
    """Write `granted` into `directory/granted.json` and return the path it wrote.

    The row runner calls this before the body runs, so the grant is on record even for a row that
    fails or is ended by its watcher; the file is not a declared output and no target names it.
    """
    target = Path(directory) / GRANTED_FILE
    target.write_text(json.dumps(granted.to_document(), indent=2) + "\n", encoding="utf-8")
    return target


def read_granted(row_directory: str | Path) -> GrantedResources:
    """Read and validate `row_directory/granted.json`, naming the file in every refusal."""
    path = Path(row_directory) / GRANTED_FILE
    try:
        document = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError, json.JSONDecodeError) as error:
        raise RequestError(f"the row grant {path} cannot be read as a JSON object: {error}") from error
    return GrantedResources.from_document(document, f"the row grant {path}")


def _positive_whole(value: object, where: str) -> int:
    """Return `value` as a whole number at least one, refusing anything else under `where`."""
    if isinstance(value, bool) or not isinstance(value, int) or value < 1:
        raise RequestError(f"{where} is {value!r}: it is a positive integer")
    return value


def _optional_positive_whole(value: object, where: str) -> int | None:
    """Return `value` as a positive whole number, or `None`, refusing anything else under `where`."""
    if value is None:
        return None
    return _positive_whole(value, where)


@contextlib.contextmanager
def granted_scope(*, threads: Any, resources: Any, mode: str) -> Generator[GrantedResources]:
    """Record what the engine granted the rule job for the length of one row's run.

    `threads` and `resources` are the engine's own granted values as the workflow file's run block
    sees them: `threads` is the granted CPU count, `resources` is mapped for `mem_mb` and `runtime`.
    A resource the job did not declare is `None`, never an invented request.
    """
    mapping: Mapping[str, Any] = resources if isinstance(resources, Mapping) else dict(resources)
    memory_mb = mapping.get("mem_mb")
    time_minutes = mapping.get("runtime")
    granted = GrantedResources(
        cpus=int(threads),
        memory_mb=None if memory_mb is None else int(memory_mb),
        time_minutes=None if time_minutes is None else int(time_minutes),
    )
    token = _ACTIVE_GRANT.set(RuleGrant(resources=granted, mode=mode))
    try:
        yield granted
    finally:
        _ACTIVE_GRANT.reset(token)


def current_grant() -> RuleGrant | None:
    """Return the active rule grant, or `None` when the runner was called outside a job scope."""
    return _ACTIVE_GRANT.get()


def time_limit_seconds(time_minutes: int) -> float:
    """Return the watcher's deadline in seconds for a request of `time_minutes` minutes."""
    return time_minutes * SECONDS_PER_MINUTE


def start_time_watch(time_minutes: int) -> subprocess.Popen[bytes]:
    """Start the watcher process that ends this row and its workers when its time passes."""
    seconds = time_limit_seconds(time_minutes)
    environment = dict(os.environ)
    source_root = str(Path(__file__).resolve().parents[2])
    existing = environment.get("PYTHONPATH")
    environment["PYTHONPATH"] = source_root if not existing else source_root + os.pathsep + existing
    return subprocess.Popen(
        [sys.executable, "-m", "multidriver_swg.workflow.requests", str(os.getpid()), repr(seconds)],
        stdin=subprocess.DEVNULL,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
        env=environment,
    )


def stop_time_watch(process: subprocess.Popen[bytes]) -> None:
    """Stop a watcher a row no longer needs, killing it if it does not exit promptly."""
    if process.poll() is not None:
        return
    process.terminate()
    try:
        process.wait(timeout=5)
    except subprocess.TimeoutExpired:
        process.kill()
        process.wait()


def watch_row(pid: int, seconds: float) -> None:
    """Wait `seconds`, then end process `pid` and every descendant unless the row ended first."""
    deadline = time.monotonic() + seconds
    while True:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            break
        if os.getppid() != pid or not _alive(pid):
            return
        time.sleep(min(remaining, _POLL_SECONDS))
    if os.getppid() != pid or not _alive(pid):
        return
    _end_process_tree(pid)


def _alive(pid: int) -> bool:
    """Whether `pid` names a process that has not exited, read from the kernel's process table."""
    state = _process_state(pid)
    if state is None:
        return False
    return state != "Z"


def _process_state(pid: int) -> str | None:
    """Return the single-letter state of `pid` from `/proc`, or `None` when it is gone."""
    try:
        text = Path(f"/proc/{pid}/stat").read_text(encoding="utf-8")
    except OSError:
        return None
    rest = text.rsplit(")", 1)[-1].split()
    return rest[0] if rest else None


def _process_parent(pid: int) -> int | None:
    """Return `pid`'s parent process number from `/proc`, or `None` when it is gone."""
    try:
        text = Path(f"/proc/{pid}/stat").read_text(encoding="utf-8")
    except OSError:
        return None
    rest = text.rsplit(")", 1)[-1].split()
    if len(rest) < 2:
        return None
    return int(rest[1])


def _descendants(pid: int) -> set[int]:
    """Return every process whose ancestry reaches `pid`, read once from the kernel's process table."""
    children: dict[int, list[int]] = {}
    try:
        entries = os.listdir("/proc")
    except OSError:
        return set()
    for entry in entries:
        if not entry.isdigit():
            continue
        child = int(entry)
        parent = _process_parent(child)
        if parent is None:
            continue
        children.setdefault(parent, []).append(child)
    found: set[int] = set()
    stack = list(children.get(pid, ()))
    while stack:
        current = stack.pop()
        if current in found:
            continue
        found.add(current)
        stack.extend(children.get(current, ()))
    return found


def _end_process_tree(pid: int) -> None:
    """Stop `pid`, end every descendant it holds, and then end it.

    Stopping the row first keeps it from starting another worker between the snapshot of its
    descendants and their end signal; the snapshot excludes this watcher process itself.
    """
    with contextlib.suppress(ProcessLookupError, PermissionError):
        os.kill(pid, signal.SIGSTOP)
    descendants = _descendants(pid)
    descendants.discard(os.getpid())
    for child in sorted(descendants, reverse=True):
        _kill(child)
    _kill(pid)


def _kill(pid: int) -> None:
    """Send SIGKILL to `pid`, ignoring a process that is already gone or not ours."""
    with contextlib.suppress(ProcessLookupError, PermissionError):
        os.kill(pid, signal.SIGKILL)


def _watcher_main(argv: Sequence[str]) -> int:
    """Run the watcher entry point with `(pid, seconds)` arguments."""
    if len(argv) != 2:
        raise SystemExit("usage: python -m multidriver_swg.workflow.requests WATCH_PID SECONDS")
    watch_row(int(argv[0]), float(argv[1]))
    return 0


if __name__ == "__main__":
    raise SystemExit(_watcher_main(sys.argv[1:]))
