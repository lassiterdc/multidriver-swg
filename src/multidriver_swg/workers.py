"""Run the units of one row in worker processes and return their results in unit order.

`map_forked(function, count, cpus)` is the same contract for a row whose units all read a large object the row's
process already holds (the observed record): the workers are forked from that process and share its memory, so
neither the function nor what it reads is pickled; only unit numbers go out and results come back.

A row that a measured timing says benefits from splitting gets one call to `map_units(function, units,
cpus)`: one function over the row's units of work (table T-units), using the CPUs the row was given. This
module owns that one helper and nothing else, so every split row starts and limits its workers the same way.

The four commitments the helper carries, each stated here so a later reader can check the code against
them rather than against a paraphrase:

    Results come back in the order of `units`, and with one CPU the same function runs in the row's own
    process and gives the same values, so splitting a row changes where work runs and never what it
    computes.

    Worker processes hold their numerical libraries to one library thread each, so a row granted four
    CPUs runs four single-threaded workers rather than four workers each spreading over the host. The
    one-CPU path holds the row's own process to one library thread while it runs the same way, so a
    threaded BLAS reduction in the row process cannot return a value with different last bits than the
    one-thread worker of the same unit.

    A unit's arrays are passed to its worker as they are, never as the read-only memory map `joblib`
    would substitute for a large array, so a unit that writes its own array succeeds whatever the grant.

    The first worker error ends the row: `joblib` propagates that worker's exception to this call, and a
    body that writes its files after this call returns writes none when it raises.

    Each unit draws from the generator of its own object. The helper passes each unit unchanged to its
    worker and imposes no shared generator or draw order; a body whose unit carries its own generator
    therefore gives equal values whatever order the workers finish in and whatever number of CPUs ran them.

    A tagged method called inside a unit reaches the row's recording scope whatever number of CPUs ran
    the unit: a worker process opens its own scope for its unit and hands the identifiers back, and the
    row's process records them into its open scope, so the entry file a body writes names the same
    methods on one CPU and on several.

Not established: how many CPUs a row should be given (the machine file states that, DR-12), or which rows
gain from splitting (a measurement decides that, DR-18).
"""

from __future__ import annotations

import gc
import multiprocessing
from collections.abc import Callable, Iterable
from concurrent.futures import ProcessPoolExecutor
from typing import Any, cast

from joblib import Parallel, delayed, parallel_config
from threadpoolctl import threadpool_limits

from multidriver_swg.method_attribution.tag import forget_inherited_scope, record_identifiers, recording_scope


def _run_recorded[T, R](function: Callable[[T], R], unit: T) -> tuple[R, tuple[str, ...]]:
    """Run one unit in its own recording scope in a worker process; return its result and identifiers."""
    with recording_scope() as scope:
        result = function(unit)
    return result, scope.identifiers()


def map_units[T, R](function: Callable[[T], R], units: Iterable[T], cpus: int) -> list[R]:
    """Return `function(unit)` for every unit in `units`, in the order of `units`.

    With one CPU the function runs in the row's own process, one unit after another, with the process's
    numerical libraries held to one thread. With several CPUs it runs in `joblib` process workers, one
    library thread each, handing each worker its unit's arrays as they are rather than as a read-only
    memory map. The results are returned in the order the units were given whatever order the workers
    finished in. The first worker error is raised here and ends the row. Each worker process runs its
    unit inside its own recording scope, and the identifiers it returns are recorded into the row's
    open scope so a split row's entry file matches a one-CPU row's.
    """
    if isinstance(cpus, bool) or not isinstance(cpus, int) or cpus < 1:
        raise ValueError(f"cpus is {cpus!r}: the CPUs of a row are a positive integer")
    ordered = list(units)
    if cpus == 1:
        with threadpool_limits(limits=1):
            return [function(unit) for unit in ordered]
    with parallel_config(backend="loky", inner_max_num_threads=1):
        recorded = Parallel(n_jobs=cpus, max_nbytes=None)(delayed(_run_recorded)(function, unit) for unit in ordered)
    for _, identifiers in recorded:
        record_identifiers(identifiers)
    return cast("list[R]", [result for result, _ in recorded])


#: The function the forked workers of the open `map_forked` call run; they inherit it with the parent's memory.
_FORKED: Callable[[int], Any] | None = None


def _run_forked(index: int) -> tuple[bool, Any, tuple[str, ...]]:
    """Run unit `index` of the inherited function; a failure is reported as a flag, since not every error pickles."""
    assert _FORKED is not None
    try:
        with recording_scope() as scope:
            result = _FORKED(index)
    except Exception:
        return False, None, ()
    return True, result, scope.identifiers()


def map_forked[R](function: Callable[[int], R], count: int, cpus: int) -> list[R]:
    """Return `function(index)` for every index below `count`, in index order, over `cpus` forked workers.

    With one CPU, or where the platform cannot fork, the function runs in the row's own process. `function` may be a
    closure over anything: forked workers inherit it, and only its results must pickle. It must not change state the
    caller reads afterwards, because a worker's changes stay in the worker. A unit that raised in a worker is run again
    in the row's process, which raises the unit's own error there; the first such unit in index order ends the row.
    """
    global _FORKED
    if isinstance(cpus, bool) or not isinstance(cpus, int) or cpus < 1:
        raise ValueError(f"cpus is {cpus!r}: the CPUs of a row are a positive integer")
    with threadpool_limits(limits=1):
        if cpus == 1 or count < 2 or "fork" not in multiprocessing.get_all_start_methods():
            return [function(index) for index in range(count)]
        _FORKED = function
        # Keep the collector from writing to, and so copying, every page a worker shares with this process.
        gc.freeze()
        try:
            with ProcessPoolExecutor(
                max_workers=min(cpus, count),
                mp_context=multiprocessing.get_context("fork"),
                initializer=forget_inherited_scope,
            ) as pool:
                results: list[R] = []
                for index, (completed, result, identifiers) in enumerate(pool.map(_run_forked, range(count))):
                    if not completed:
                        pool.shutdown(cancel_futures=True)
                        function(index)
                        raise RuntimeError(f"unit {index} failed in a worker and not in the row's process")
                    record_identifiers(identifiers)
                    results.append(result)
        finally:
            gc.unfreeze()
            _FORKED = None
    return results
