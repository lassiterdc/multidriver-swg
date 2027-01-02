"""Check the row worker helper: unit order, equal values across CPU counts, one library thread per worker, and errors.

The helper is driven directly for its return-order and worker-thread contracts, and through the rule runner
for the row contract of the row-worker acceptance criterion: a failing unit ends the row with its error
and leaves no output.
"""

from __future__ import annotations

import os
import random
import threading
import time
from dataclasses import dataclass
from pathlib import Path

import pytest

from multidriver_swg.workers import map_forked, map_units
from multidriver_swg.workflow import rule_bodies
from multidriver_swg.workflow.graph import ENTRY_FILE, IDENTITY_FILE
from multidriver_swg.workflow.requests import granted_scope
from multidriver_swg.workflow.rule_bodies import RuleBody, RuleContext
from multidriver_swg.workflow.rule_runner import run_rule


@dataclass
class _DrawingUnit:
    """One unit whose drawing state is its own generator, so no two units share or order a draw stream."""

    index: int
    delay: float
    generator: random.Random


def _draw_from_unit(unit: _DrawingUnit) -> float:
    """Sleep `unit.delay` and draw one value from the unit's own generator.

    The delays are given in reverse order, so a parallel run finishes the later units first and the
    returned order still has to match the unit order.
    """
    if unit.delay:
        time.sleep(unit.delay)
    return unit.generator.random()


def _units() -> list[_DrawingUnit]:
    seeds = (11, 22, 33, 44)
    delays = (0.4, 0.3, 0.2, 0.0)
    return [
        _DrawingUnit(index, delay, random.Random(seed))
        for index, (seed, delay) in enumerate(zip(seeds, delays, strict=True))
    ]


_THREAD_VARS = (
    "OMP_NUM_THREADS",
    "OPENBLAS_NUM_THREADS",
    "MKL_NUM_THREADS",
    "BLIS_NUM_THREADS",
    "VECLIB_MAXIMUM_THREADS",
    "NUMBA_NUM_THREADS",
    "NUMEXPR_NUM_THREADS",
)


@dataclass(frozen=True)
class _WorkerReport:
    """What one worker reports about itself: its process, its library thread counts and its thread-limit variables."""

    unit: int
    pid: int
    library_threads: tuple[int, ...]
    environment: tuple[tuple[str, str | None], ...]


def _report_one_library_thread(unit: int) -> _WorkerReport:
    """Report the worker's process, the thread counts of its loaded library pools and its thread-limit variables.

    A matrix product initialises the BLAS thread pool before the counts are read, so the report is the
    limit the library really holds rather than a pool that was never created. A short sleep keeps the
    workers alive together, so a pool of workers is observed rather than one reused process.
    """
    import numpy as np
    from threadpoolctl import threadpool_info

    matrix = np.ones((200, 200))
    np.dot(matrix, matrix)
    time.sleep(0.3)
    return _WorkerReport(
        unit=unit,
        pid=os.getpid(),
        library_threads=tuple(entry["num_threads"] for entry in threadpool_info()),
        environment=tuple((name, os.environ.get(name)) for name in _THREAD_VARS),
    )


def _pid_of(_: int) -> int:
    """Return the process the caller runs in."""
    return os.getpid()


def test_one_and_four_cpus_give_equal_results_in_unit_order_when_units_finish_in_reverse() -> None:
    """Property: one and four CPUs return the same values in unit order, even when later units finish first.

    Class: four units whose own generator fixes each value and whose decreasing delays finish in reverse order.
    Why it is required: the row-worker acceptance criterion; a result list that follows completion order, or a shared draw stream, gives
    another order or other values on four CPUs than on one.
    What kills it: `return_as="generator_unordered"`, a global generator, or a one-CPU path that differs.
    Second correct implementation: any ordered map over per-unit generators.
    """
    expected = [random.Random(seed).random() for seed in (11, 22, 33, 44)]

    assert map_units(_draw_from_unit, _units(), 1) == expected
    assert map_units(_draw_from_unit, _units(), 4) == expected


def test_one_cpu_runs_in_the_rows_process_and_several_cpus_run_workers() -> None:
    """Property: one CPU calls the function in the row's own process, and several CPUs run it in worker processes."""
    assert map_units(_pid_of, [0, 1, 2], 1) == [os.getpid(), os.getpid(), os.getpid()]

    worker_pids = map_units(_pid_of, [0, 1, 2], 3)

    assert all(pid != os.getpid() for pid in worker_pids)


def test_each_worker_reports_one_library_thread() -> None:
    """Property: every worker process of a several-CPU map holds its numerical libraries to one thread.

    Class: four concurrent workers that initialise BLAS and report the thread counts and limit variables.
    Why it is required: the row-worker acceptance criterion; a worker spreading over the host's cores oversubscribes a row granted few CPUs.
    What kills it: omitting `inner_max_num_threads=1`, or setting it only in the parent process.
    Second correct implementation: an initializer that sets the thread-limit variables in each worker.
    """
    reports = map_units(_report_one_library_thread, [0, 1, 2, 3], 4)

    assert len({report.pid for report in reports}) >= 2
    for report in reports:
        assert report.pid != os.getpid()
        assert report.library_threads, "no library thread pool was loaded in the worker"
        assert all(count == 1 for count in report.library_threads), report
        assert all(value == "1" for _, value in report.environment), report


class _UnitError(RuntimeError):
    """The error one failing unit raises."""


def _fail_on_second(unit: int) -> int:
    """Return `unit`, unless it is 1, which raises `_UnitError`."""
    if unit == 1:
        raise _UnitError("the unit 1 worker failed")
    return unit


def _body_using_units(context: RuleContext) -> None:
    """Run the row's units through the helper and write the row's output only after all units are done."""
    from multidriver_swg.workers import map_units as row_map_units

    results = row_map_units(_fail_on_second, [0, 1, 2], context.cpus)
    output = Path(context.outputs[0])
    output.parent.mkdir(parents=True, exist_ok=True)
    output.write_text(repr(results), encoding="utf-8")


def test_a_failing_unit_raises_its_error() -> None:
    """Property: the failing unit's own error reaches the caller on one CPU and on several."""
    with pytest.raises(_UnitError, match="unit 1 worker failed"):
        map_units(_fail_on_second, [0, 1, 2], 1)
    with pytest.raises(_UnitError, match="unit 1 worker failed"):
        map_units(_fail_on_second, [0, 1, 2], 3)


@pytest.mark.parametrize("cpus", [1, 3])
def test_a_failing_unit_ends_the_row_with_its_error_and_no_output(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, cpus: int
) -> None:
    """Property: a body whose unit fails ends the row with that error, writes no output and leaves no record.

    Class: a body that maps three units through the helper before writing its output, run over one and three CPUs.
    Why it is required: the row-worker acceptance criterion and DR-18; a helper that swallowed a worker error, or a body that wrote
    before the units finished, would leave an artifact of a failed row.
    What kills it: catching the worker error inside the helper, or writing output before the map returns.
    Second correct implementation: any ordered map whose exception aborts the call and whose caller writes after it.
    """
    seen: list[int] = []

    def recording_body(context: RuleContext) -> None:
        seen.append(context.cpus)
        _body_using_units(context)

    monkeypatch.chdir(tmp_path)
    monkeypatch.setitem(rule_bodies.RULE_BODIES, "worker_row", RuleBody("worker-row", recording_body))

    with (
        granted_scope(threads=cpus, resources={"mem_mb": 1000, "runtime": 5}, mode="local"),
        pytest.raises(_UnitError, match="unit 1 worker failed"),
    ):
        run_rule("worker_row", "probe-system", [], ["worker_row/artifact.txt"])

    assert seen == [cpus]
    directory = tmp_path / "worker_row"
    assert not (directory / "artifact.txt").exists()
    assert not (directory / ENTRY_FILE).exists()
    assert not (directory / IDENTITY_FILE).exists()


def test_rule_context_carries_the_cpus_the_row_was_given(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Property: the context a body receives carries the CPU count of the active grant, and defaults to one."""
    seen: list[int] = []

    def body(context: RuleContext) -> None:
        seen.append(context.cpus)

    monkeypatch.chdir(tmp_path)
    monkeypatch.setitem(rule_bodies.RULE_BODIES, "cpus_row", RuleBody("cpus-row", body))

    run_rule("cpus_row", "probe-system", [], [])
    with granted_scope(threads=3, resources={"mem_mb": 1000, "runtime": 5}, mode="local"):
        run_rule("cpus_row", "probe-system", [], [])

    assert seen == [1, 3]
    assert RuleContext("name", "system", (), (), None).cpus == 1  # type: ignore[arg-type]


def test_forked_units_return_in_order_from_a_closure_that_cannot_pickle_and_raise_their_own_error() -> None:
    """Property: workers inherit the function, so it need not pickle, and a unit's error reaches the caller with its type."""
    held = threading.Lock()  # a lock cannot be pickled

    def unit(index: int) -> int:
        with held:
            if index == 5:
                raise KeyError(index)
            return index * index

    assert map_forked(unit, 5, 3) == [0, 1, 4, 9, 16]
    with pytest.raises(KeyError, match="5"):
        map_forked(unit, 8, 3)
