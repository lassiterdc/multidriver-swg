"""Check the cluster attempt lifecycle: one claim, private writes, submission, restart, stop and late jobs.

The cluster command returns after submission, so the tests drive the real start path over the SLURM stand-in
and a small fake engine module that writes the run's targets and records its arguments. The scenarios cover
simultaneous starts, a start paused before each of its writes, an unanswered submission resolved only on its
starting host, a killed engine restarted over a stale lock, and an engine job of a closed attempt starting
after a newer attempt has won the output.
"""

from __future__ import annotations

import json
import os
import signal
import subprocess
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import pytest

import multidriver_swg.workflow.attempt as attempt
import multidriver_swg.workflow.cli as cli
import multidriver_swg.workflow.condition as condition
import multidriver_swg.workflow.pre_run as pre_run
from tests.workflow.conftest import (
    PROJECT,
    REPO_ROOT,
    Estate,
    ToolkitCopy,
    assembly_binding_lines,
    configuration_text,
)

SHIM = Path(__file__).resolve().parent / "slurm_shim"

_FAKE_ENGINE = """\
import json
import os
import sys
import time
from pathlib import Path

state = Path(os.environ["FAKE_ENGINE_STATE"])
state.mkdir(parents=True, exist_ok=True)
with (state / "calls.jsonl").open("a", encoding="utf-8") as handle:
    handle.write(json.dumps({"argv": sys.argv, "cwd": str(Path.cwd())}) + "\\n")
(state / "pid").write_text(str(os.getpid()), encoding="utf-8")
cwd = Path.cwd()
lock = cwd / ".snakemake" / "locks"
(state / "saw_lock").write_text("1" if lock.exists() else "0", encoding="utf-8")
counter = state / "count"
count = int(counter.read_text()) + 1 if counter.exists() else 1
counter.write_text(str(count), encoding="utf-8")
if count == 1 and os.environ.get("FAKE_ENGINE_FIRST_LOCK") == "1":
    lock.mkdir(parents=True, exist_ok=True)
    (lock / "0.output.lock").write_text("row/output.txt\\n", encoding="utf-8")
finished = os.environ.get("FAKE_ENGINE_FIRST_FINISHED")
if count == 1 and finished:
    target = cwd / finished
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text("finished\\n", encoding="utf-8")
ready = os.environ.get("FAKE_ENGINE_READY")
if ready:
    Path(ready).write_text(str(os.getpid()), encoding="utf-8")
wait_for = os.environ.get("FAKE_ENGINE_WAIT_FOR")
if wait_for:
    deadline = time.monotonic() + 30
    while not Path(wait_for).exists() and time.monotonic() < deadline:
        time.sleep(0.02)
    if not Path(wait_for).exists():
        sys.exit(3)
first_sleep = float(os.environ.get("FAKE_ENGINE_FIRST_SLEEP", "0") or 0)
if count == 1 and first_sleep:
    time.sleep(first_sleep)
forced = int(os.environ.get("FAKE_ENGINE_FORCE_EXIT", "0") or 0)
if forced:
    sys.exit(forced)
record = cwd / "run_start.json"
if record.exists():
    for target in json.loads(record.read_text(encoding="utf-8"))["targets"]:
        path = cwd / target
        if target.endswith("/record") or path.suffix == "":
            path.mkdir(parents=True, exist_ok=True)
        else:
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text("built\\n", encoding="utf-8")
(cwd / "report.html").write_text("<html></html>\\n", encoding="utf-8")
"""


def _cluster_table(mode: str) -> str:
    if mode == "batch_job":
        return (
            '[slurm]\npartition = "standard"\naccount = "allocation"\njobs = 4\n\n'
            "[slurm.default]\ncpus = 1\nmemory_mb = 1000\ntime_minutes = 10\n\n"
            "[slurm.engine]\ncpus = 1\nmemory_mb = 1000\ntime_minutes = 5\n"
        )
    return (
        '[slurm]\npartition = "standard"\naccount = "allocation"\n\n'
        "[slurm.default]\ncpus = 1\nmemory_mb = 1000\ntime_minutes = 10\n\n"
        "[slurm.allocation]\ncpus = 2\nmemory_mb = 4000\ntime_minutes = 10\n"
        "engine_cpus = 1\nengine_memory_mb = 1000\n"
    )


def _estate(
    tmp_path: Path,
    toolkit: ToolkitCopy,
    *,
    mode: str = "1_job_many_srun_tasks",
    name: str = "estate",
) -> Estate:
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
        f'"{PROJECT}.selection" = "{project_directory / "selection.toml"}"\n'
        + assembly_binding_lines(project_directory),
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
            overlay={"local": None, "slurm": _cluster_table(mode)},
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


def _write_fake_engine(root: Path) -> Path:
    package = root / "snakemake"
    package.mkdir(parents=True)
    (package / "__init__.py").write_text("", encoding="utf-8")
    (package / "exceptions.py").write_text("class WorkflowError(Exception):\n    pass\n", encoding="utf-8")
    (package / "__main__.py").write_text(_FAKE_ENGINE, encoding="utf-8")
    return root


def _set_cluster_environment(
    monkeypatch: pytest.MonkeyPatch,
    toolkit: ToolkitCopy,
    fake_root: Path,
    state_directory: Path,
    **extra: str,
) -> None:
    monkeypatch.setattr(pre_run, "running_package_directory", lambda: toolkit.package)
    current = os.environ.get("PYTHONPATH", "")
    parts = [str(fake_root), str(REPO_ROOT / "src")]
    if current:
        parts.append(current)
    monkeypatch.setenv("PYTHONPATH", os.pathsep.join(parts))
    monkeypatch.setenv("PATH", str(SHIM) + os.pathsep + os.environ.get("PATH", ""))
    monkeypatch.setenv("SHIM_STATE_DIR", str(state_directory))
    monkeypatch.setenv("SHIM_JOB_OUTPUT", str(state_directory / "job_output.log"))
    monkeypatch.setenv("XDG_CACHE_HOME", str(state_directory / "cache"))
    monkeypatch.setenv("FAKE_ENGINE_STATE", str(state_directory / "engine"))
    for key, value in extra.items():
        monkeypatch.setenv(key, value)


def _wait_for(path: Path, timeout: float = 120.0) -> None:
    deadline = time.monotonic() + timeout
    while not path.exists() and time.monotonic() < deadline:
        time.sleep(0.02)
    assert path.exists(), f"timed out waiting for {path}"


def _wait_for_json(path: Path, predicate, timeout: float = 120.0) -> dict[str, object]:
    deadline = time.monotonic() + timeout
    document: object = None
    while time.monotonic() < deadline:
        try:
            document = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            document = None
        if isinstance(document, dict) and predicate(document):
            return document
        time.sleep(0.02)
    raise AssertionError(f"timed out waiting for {path}; last value {document!r}")


def _wait_condition(root: Path, expected: str, timeout: float = 120.0) -> None:
    deadline = time.monotonic() + timeout
    last = None
    while time.monotonic() < deadline:
        last = condition.condition(root)
        if last == expected:
            return
        time.sleep(0.02)
    raise AssertionError(f"timed out waiting for condition {expected!r}; last {last!r}")


def _seed_completed_attempt(root: Path) -> None:
    first = root / "claims" / "1.json"
    identity = "mswg000000000000"
    claim = attempt.Claim(
        number=1,
        identity=identity,
        mode="1_job_many_srun_tasks",
        time=attempt.now_utc(),
        host=attempt.current_host(),
        pid=os.getpid(),
        process_start_time=attempt.process_start_time(os.getpid()),
    )
    first.parent.mkdir(parents=True, exist_ok=True)
    first.write_text(json.dumps(claim.to_document(), indent=2) + "\n", encoding="utf-8")
    (root / "claims" / "1.submit").write_text("submitting\n", encoding="utf-8")
    (root / "claims" / "1.run").write_text("100\n", encoding="utf-8")
    directory = root / "attempts" / identity
    directory.mkdir(parents=True, exist_ok=True)
    (directory / "submission.json").write_text(
        json.dumps({"format": attempt.SUBMISSION_FORMAT, "answer": "job", "job_id": "100"}) + "\n",
        encoding="utf-8",
    )
    (directory / "ended.json").write_text(
        json.dumps({"format": attempt.ENDED_FORMAT, "exit": 0, "outcome": "completed"}) + "\n",
        encoding="utf-8",
    )


def _shared_files(root: Path) -> dict[str, tuple[bytes, int]]:
    shared = {}
    for path in root.rglob("*"):
        if not path.is_file():
            continue
        relative = path.relative_to(root)
        if relative.parts and relative.parts[0] in ("attempts", "claims"):
            continue
        if relative.parts and relative.parts[0] in (".snakemake",):
            continue
        shared[str(relative)] = (path.read_bytes(), path.stat().st_mtime_ns)
    return shared


def test_twenty_pairs_of_simultaneous_starts_submit_exactly_one_each(
    tmp_path: Path, toolkit_copy: ToolkitCopy, monkeypatch: pytest.MonkeyPatch
) -> None:
    fake_bin = tmp_path / "fake_bin"
    fake_bin.mkdir()
    sbatch = fake_bin / "sbatch"
    sbatch.write_text("#!/bin/bash\nprintf '%s\\n' \"$$\"\nexit 0\n", encoding="utf-8")
    sbatch.chmod(0o755)
    record = tmp_path / "calls.txt"
    monkeypatch.setattr(pre_run, "running_package_directory", lambda: toolkit_copy.package)
    monkeypatch.setenv("PATH", os.pathsep.join([str(fake_bin), str(SHIM), os.environ.get("PATH", "")]))
    monkeypatch.setenv("SHIM_STATE_DIR", str(tmp_path / "slurm_state"))
    monkeypatch.setenv("XDG_CACHE_HOME", str(tmp_path / "cache"))
    monkeypatch.setenv("SBATCH_RECORD", str(record))

    for index in range(20):
        estate = _estate(tmp_path, toolkit_copy, name=f"pair-{index}")
        if index >= 10:
            _seed_completed_attempt(estate.run_output)
        barrier = threading.Barrier(2)

        def start(_: int, barrier: threading.Barrier = barrier, estate=estate) -> int:
            barrier.wait()
            return cli.main([str(estate.configuration)])

        with ThreadPoolExecutor(max_workers=2) as pool:
            results = list(pool.map(start, (0, 1)))
        assert sorted(results) == [cli.EXIT_REFUSED, cli.EXIT_SUBMITTED], (index, results)
        submissions = [
            path
            for path in (estate.run_output / "attempts").glob("*/submission.json")
            if path.parent.name != "mswg000000000000"
        ]
        assert len(submissions) == 1, (index, submissions)
        assert json.loads(submissions[0].read_text(encoding="utf-8"))["answer"] == "job"
        claims = list((estate.run_output / "claims").glob("*.json"))
        assert len(claims) == (2 if index >= 10 else 1), (index, claims)


def test_a_start_held_before_claiming_is_refused_when_another_claims_and_runs(
    tmp_path: Path, toolkit_copy: ToolkitCopy, monkeypatch: pytest.MonkeyPatch
) -> None:
    estate = _estate(tmp_path, toolkit_copy, name="held")
    _seed_completed_attempt(estate.run_output)
    fake_root = _write_fake_engine(tmp_path / "fake_engine")
    state = tmp_path / "state"
    _set_cluster_environment(monkeypatch, toolkit_copy, fake_root, state)

    paused = threading.Event()
    release = threading.Event()
    original = attempt._seam

    def seam(name: str) -> None:
        if name == "before_claim" and threading.current_thread().name == "held-start":
            paused.set()
            assert release.wait(300)
        return original(name)

    monkeypatch.setattr(attempt, "_seam", seam)
    outcome: list[int] = []

    def held() -> None:
        outcome.append(cli.main([str(estate.configuration)]))

    worker = threading.Thread(target=held, name="held-start")
    worker.start()
    assert paused.wait(300)
    other = cli.main([str(estate.configuration)])
    assert other == cli.EXIT_SUBMITTED
    _wait_for_json(
        estate.run_output / "attempts" / attempt.current_claim(estate.run_output).identity / "ended.json",
        lambda d: d["outcome"] == "completed",
    )
    release.set()
    worker.join(timeout=300)
    assert outcome == [cli.EXIT_REFUSED]
    assert len(list((estate.run_output / "claims").glob("*.json"))) == 2
    submissions = [
        path
        for path in (estate.run_output / "attempts").glob("*/submission.json")
        if path.parent.name != "mswg000000000000"
    ]
    assert len(submissions) == 1


@pytest.mark.parametrize("seam_name", ["before_run_start_record", "before_batch_script", "before_submit_fence"])
def test_a_start_paused_before_each_write_is_closed_and_changes_no_shared_file(
    seam_name: str, tmp_path: Path, toolkit_copy: ToolkitCopy, monkeypatch: pytest.MonkeyPatch
) -> None:
    estate = _estate(tmp_path, toolkit_copy, name=f"paused-{seam_name}")
    fake_root = _write_fake_engine(tmp_path / "fake_engine")
    state = tmp_path / "state"
    _set_cluster_environment(monkeypatch, toolkit_copy, fake_root, state)
    calls = state / "sbatch_calls.txt"
    monkeypatch.setenv("SHIM_CALL_RECORD", str(calls))
    paused = threading.Event()
    release = threading.Event()
    original = attempt._seam

    def seam(name: str) -> None:
        if name == seam_name and threading.current_thread().name == "first-start":
            paused.set()
            assert release.wait(300)
        return original(name)

    monkeypatch.setattr(attempt, "_seam", seam)
    result: list[int] = []

    def first() -> None:
        result.append(cli.main([str(estate.configuration)]))

    worker = threading.Thread(target=first, name="first-start")
    worker.start()
    assert paused.wait(300)
    first_claim = attempt.current_claim(estate.run_output)
    assert first_claim is not None
    stopped = attempt.stop_attempt(estate.run_output, attempt.current_host())
    assert stopped == condition.STOPPED
    assert cli.main([str(estate.configuration)]) == cli.EXIT_SUBMITTED
    _wait_for_json(
        estate.run_output / "attempts" / attempt.current_claim(estate.run_output).identity / "ended.json",
        lambda document: document["outcome"] == "completed",
    )
    before = _shared_files(estate.run_output)
    calls_before = len(calls.read_text(encoding="utf-8").splitlines()) if calls.exists() else 0
    release.set()
    worker.join(timeout=300)
    assert result == [cli.EXIT_REFUSED]
    assert _shared_files(estate.run_output) == before
    calls_after = len(calls.read_text(encoding="utf-8").splitlines()) if calls.exists() else 0
    assert calls_after == calls_before
    assert (estate.run_output / "attempts" / first_claim.identity).is_dir()
    assert len(list((estate.run_output / "attempts").glob("*/ended.json"))) == 1


@pytest.mark.parametrize("mode", ["batch_job", "1_job_many_srun_tasks"])
def test_the_command_returns_submitted_and_the_run_completes_after_the_starting_process_is_gone(
    mode: str, tmp_path: Path, toolkit_copy: ToolkitCopy
) -> None:
    estate = _estate(tmp_path, toolkit_copy, mode=mode, name=f"command-{mode}")
    fake_root = _write_fake_engine(tmp_path / "fake_engine")
    state = tmp_path / "state"
    environment = {
        **os.environ,
        "PYTHONPATH": os.pathsep.join([str(fake_root), str(toolkit_copy.root / "src")]),
        "PATH": os.pathsep.join([str(SHIM), os.environ.get("PATH", "")]),
        "SHIM_STATE_DIR": str(state / "slurm"),
        "SHIM_JOB_OUTPUT": str(state / "job.log"),
        "XDG_CACHE_HOME": str(state / "cache"),
        "FAKE_ENGINE_STATE": str(state / "engine"),
    }
    environment.pop("SNAKEMAKE_PROFILE", None)
    completed = subprocess.run(
        [sys.executable, "-m", "multidriver_swg.workflow", str(estate.configuration)],
        env=environment,
        capture_output=True,
        text=True,
        timeout=60,
    )
    assert completed.returncode == cli.EXIT_SUBMITTED, completed.stderr + completed.stdout
    claim = attempt.current_claim(estate.run_output)
    assert claim is not None
    assert claim.identity in completed.stdout
    assert str(estate.run_output / "attempts" / claim.identity / "engine.log") in completed.stdout
    assert f"multidriver-swg status {estate.configuration}" in completed.stdout
    ended_path = estate.run_output / "attempts" / claim.identity / "ended.json"
    ended = _wait_for_json(ended_path, lambda document: document["outcome"] == "completed")
    assert ended["exit"] == 0
    assert (estate.run_output / "run_start.json").is_file()
    names = [path.read_text(encoding="utf-8").strip() for path in (state / "slurm" / "names").iterdir()]
    assert names and all(name == claim.identity for name in names), names
    calls = [json.loads(line) for line in (state / "engine" / "calls.jsonl").read_text(encoding="utf-8").splitlines()]
    argv = calls[0]["argv"]
    if mode == "batch_job":
        assert "--slurm-jobname-prefix" in argv
        assert argv[argv.index("--slurm-jobname-prefix") + 1] == claim.identity
    else:
        assert "--cores" in argv
    monkeypatch_env = {"PATH": environment["PATH"], "SHIM_STATE_DIR": environment["SHIM_STATE_DIR"]}
    old_path, old_state = os.environ.get("PATH"), os.environ.get("SHIM_STATE_DIR")
    try:
        os.environ["PATH"] = monkeypatch_env["PATH"]
        os.environ["SHIM_STATE_DIR"] = monkeypatch_env["SHIM_STATE_DIR"]
        _wait_condition(estate.run_output, condition.COMPLETED)
    finally:
        if old_path is None:
            os.environ.pop("PATH", None)
        else:
            os.environ["PATH"] = old_path
        if old_state is None:
            os.environ.pop("SHIM_STATE_DIR", None)
        else:
            os.environ["SHIM_STATE_DIR"] = old_state


def test_restart_after_a_killed_engine_refuses_while_a_row_lives_then_clears_the_lock_and_keeps_finished_files(
    tmp_path: Path, toolkit_copy: ToolkitCopy, monkeypatch: pytest.MonkeyPatch
) -> None:
    estate = _estate(tmp_path, toolkit_copy, name="restart")
    fake_root = _write_fake_engine(tmp_path / "fake_engine")
    state = tmp_path / "state"
    ready = state / "ready"
    finished = Path("row_finished") / "output.txt"
    _set_cluster_environment(
        monkeypatch,
        toolkit_copy,
        fake_root,
        state,
        FAKE_ENGINE_FIRST_LOCK="1",
        FAKE_ENGINE_FIRST_FINISHED=str(finished),
        FAKE_ENGINE_FIRST_SLEEP="60",
        FAKE_ENGINE_READY=str(ready),
    )
    assert cli.main([str(estate.configuration)]) == cli.EXIT_SUBMITTED
    _wait_for(ready)
    claim = attempt.current_claim(estate.run_output)
    assert claim is not None
    engine_pid = int(ready.read_text(encoding="utf-8"))
    lock = estate.run_output / ".snakemake" / "locks" / "0.output.lock"
    assert lock.is_file()
    finished_file = estate.run_output / finished
    finished_stat = (finished_file.read_bytes(), finished_file.stat().st_mtime_ns)
    row = subprocess.run(
        ["sbatch", "--parsable", "--job-name", f"{claim.identity}_row", "--wrap", "sleep 30"],
        env={
            **os.environ,
            "SHIM_STATE_DIR": str(state),
            "SHIM_CALL_RECORD": str(state / "row_calls.txt"),
        },
        capture_output=True,
        text=True,
        check=False,
    )
    assert row.returncode == 0, row.stderr
    row_id = row.stdout.strip()
    os.kill(engine_pid, signal.SIGKILL)
    deadline = time.monotonic() + 10
    while time.monotonic() < deadline:
        ended = estate.run_output / "attempts" / claim.identity / "ended.json"
        if ended.exists() and condition.condition(estate.run_output) == condition.RUNNING:
            break
        time.sleep(0.05)
    assert condition.condition(estate.run_output) == condition.RUNNING
    assert cli.main([str(estate.configuration)]) == cli.EXIT_REFUSED
    assert len(list((estate.run_output / "claims").glob("*.json"))) == 1
    subprocess.run(
        ["scancel", row_id],
        env={**os.environ, "SHIM_STATE_DIR": str(state)},
        check=False,
    )
    deadline = time.monotonic() + 10
    while time.monotonic() < deadline and condition.condition(estate.run_output) != condition.FAILED:
        time.sleep(0.05)
    assert condition.condition(estate.run_output) == condition.FAILED
    assert cli.main([str(estate.configuration)]) == cli.EXIT_SUBMITTED
    _wait_for_json(
        estate.run_output / "attempts" / attempt.current_claim(estate.run_output).identity / "ended.json",
        lambda document: document["outcome"] == "completed",
    )
    assert not lock.exists()
    assert (state / "engine" / "saw_lock").read_text(encoding="utf-8") == "0"
    assert (finished_file.read_bytes(), finished_file.stat().st_mtime_ns) == finished_stat
    _wait_condition(estate.run_output, condition.COMPLETED)


def _child_pause_script(path: Path, toolkit: ToolkitCopy, configuration: Path, marker: Path, seam_name: str) -> None:
    path.write_text(
        "import sys\n"
        "import time\n"
        "from pathlib import Path\n"
        f"sys.path.insert(0, {str(REPO_ROOT / 'src')!r})\n"
        "import multidriver_swg.workflow.attempt as attempt\n"
        "import multidriver_swg.workflow.cli as cli\n"
        "import multidriver_swg.workflow.pre_run as pre_run\n"
        f"pre_run.running_package_directory = lambda: Path({str(toolkit.package)!r})\n"
        f"MARKER = Path({str(marker)!r})\n"
        "original = attempt._seam\n"
        "def seam(name):\n"
        f"    if name == {seam_name!r}:\n"
        "        MARKER.write_text('paused', encoding='utf-8')\n"
        "        while True:\n"
        "            time.sleep(0.1)\n"
        "    return original(name)\n"
        "attempt._seam = seam\n"
        f"raise SystemExit(cli.main([{str(configuration)!r}]))\n",
        encoding="utf-8",
    )


def test_unanswered_submission_stays_unknown_until_resolved_on_its_host_and_a_late_closed_job_touches_nothing(
    tmp_path: Path, toolkit_copy: ToolkitCopy, monkeypatch: pytest.MonkeyPatch
) -> None:
    estate = _estate(tmp_path, toolkit_copy, name="unanswered")
    fake_root = _write_fake_engine(tmp_path / "fake_engine")
    state = tmp_path / "state"
    _set_cluster_environment(monkeypatch, toolkit_copy, fake_root, state)
    marker = state / "paused.txt"
    script = tmp_path / "paused_start.py"
    _child_pause_script(script, toolkit_copy, estate.configuration, marker, "before_sbatch")
    child = subprocess.Popen(
        [sys.executable, str(script)],
        env={**os.environ},
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    try:
        _wait_for(marker)
        claim = attempt.current_claim(estate.run_output)
        assert claim is not None
        assert condition.condition(estate.run_output) == condition.UNKNOWN
        assert cli.main([str(estate.configuration)]) == cli.EXIT_REFUSED
        assert attempt.stop_attempt(estate.run_output, "another-login-node") == condition.UNKNOWN
        assert (estate.run_output / "claims" / "1.run").read_text(encoding="utf-8").strip() == "closed"
        assert (estate.run_output / "claims" / "1.submit").read_text(encoding="utf-8").strip() == "submitting"
        assert not (estate.run_output / "attempts" / claim.identity / "resolved.json").exists()
        assert condition.condition(estate.run_output) == condition.UNKNOWN
        assert attempt.stop_attempt(estate.run_output, "another-login-node") == condition.UNKNOWN
        assert cli.main([str(estate.configuration)]) == cli.EXIT_REFUSED
        assert attempt.stop_attempt(estate.run_output, claim.host) == condition.UNKNOWN
        assert not (estate.run_output / "attempts" / claim.identity / "resolved.json").exists()
    finally:
        child.kill()
        child.wait(timeout=10)
    assert attempt.stop_attempt(estate.run_output, claim.host) == condition.STOPPED
    assert (estate.run_output / "attempts" / claim.identity / "resolved.json").is_file()
    assert condition.condition(estate.run_output) == condition.STOPPED

    release = state / "release.txt"
    ready = state / "second_ready.txt"
    monkeypatch.setenv("FAKE_ENGINE_WAIT_FOR", str(release))
    monkeypatch.setenv("FAKE_ENGINE_READY", str(ready))
    assert cli.main([str(estate.configuration)]) == cli.EXIT_SUBMITTED
    _wait_for(ready)
    second = attempt.current_claim(estate.run_output)
    assert second is not None and second.number == 2
    calls_before = len((state / "engine" / "calls.jsonl").read_text(encoding="utf-8").splitlines())
    shared_before = _shared_files(estate.run_output)
    late_script = estate.run_output / "attempts" / claim.identity / "engine_batch.sh"
    late = subprocess.run(
        ["bash", str(late_script)],
        env={**os.environ, "SLURM_JOB_ID": "999999"},
        capture_output=True,
        text=True,
        timeout=20,
    )
    assert late.returncode == 0
    assert len((state / "engine" / "calls.jsonl").read_text(encoding="utf-8").splitlines()) == calls_before
    assert _shared_files(estate.run_output) == shared_before
    assert condition.condition(estate.run_output) == condition.RUNNING
    release.write_text("go", encoding="utf-8")
    _wait_for_json(
        estate.run_output / "attempts" / second.identity / "ended.json",
        lambda document: document["outcome"] == "completed",
    )
    _wait_condition(estate.run_output, condition.COMPLETED)


def test_a_refusal_after_the_claim_closes_the_attempt_for_a_new_start(
    tmp_path: Path, toolkit_copy: ToolkitCopy, monkeypatch: pytest.MonkeyPatch
) -> None:
    estate = _estate(tmp_path, toolkit_copy, name="refused-after-claim")
    fake_root = _write_fake_engine(tmp_path / "fake_engine")
    state = tmp_path / "state"
    _set_cluster_environment(monkeypatch, toolkit_copy, fake_root, state)
    monkeypatch.setattr(
        cli,
        "prepare_run",
        lambda *args, **kwargs: (_ for _ in ()).throw(pre_run.PreRunError("refused after the claim")),
    )
    assert cli.main([str(estate.configuration)]) == cli.EXIT_REFUSED
    claim = attempt.current_claim(estate.run_output)
    assert claim is not None
    assert (estate.run_output / "claims" / "1.submit").read_text(encoding="utf-8").strip() == "closed"
    assert condition.condition(estate.run_output) == condition.STOPPED
    monkeypatch.undo()
    _set_cluster_environment(monkeypatch, toolkit_copy, fake_root, state)
    assert cli.main([str(estate.configuration)]) == cli.EXIT_SUBMITTED
    _wait_for_json(
        estate.run_output / "attempts" / attempt.current_claim(estate.run_output).identity / "ended.json",
        lambda document: document["outcome"] == "completed",
    )
