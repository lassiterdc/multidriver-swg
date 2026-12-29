"""Run the units of one row in worker processes and return their results in unit order.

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

from collections.abc import Callable, Iterable
from typing import cast

from joblib import Parallel, delayed, parallel_config
from threadpoolctl import threadpool_limits

from multidriver_swg.method_attribution.tag import record_identifiers, recording_scope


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
