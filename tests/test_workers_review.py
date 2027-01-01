"""Check the row worker helper on the inputs its one-CPU and many-CPU paths treat differently."""

from __future__ import annotations

import dataclasses

import numpy as np
from threadpoolctl import threadpool_limits

from multidriver_swg.method_attribution.tag import implements_method, recording_scope
from multidriver_swg.workers import map_units
from multidriver_swg.workflow.rule_bodies import RuleContext


def _inner_product(seed: int) -> float:
    """Return an inner product long enough for the BLAS to split it over its threads."""
    generator = np.random.default_rng(seed)
    return float(generator.random(5_000_000) @ generator.random(5_000_000))


def _add_one_in_place(values: np.ndarray) -> float:
    """Change the unit's own array and return its sum."""
    values += 1.0
    return float(values.sum())


@implements_method("probe-entry")
def _tagged_unit(unit: int) -> int:
    """Stand for a unit that calls a method-tagged function."""
    return unit


def test_one_and_four_cpus_record_the_same_method_identifiers() -> None:
    """Property: a tagged call inside a unit reaches the row's recording scope on any CPU count.

    The rule runner writes the row's entry file from this scope, and a worker process has no scope open.
    """
    recorded = []
    for cpus in (1, 4):
        with recording_scope() as scope:
            map_units(_tagged_unit, [1, 2, 3, 4], cpus)
        recorded.append(scope.identifiers())

    assert recorded == [("probe-entry",), ("probe-entry",)]


def test_one_and_four_cpus_give_equal_linear_algebra_results_when_the_row_process_has_several_threads() -> None:
    """Property: one and four CPUs give equal values, also for BLAS work in a process with several BLAS threads.

    A local run does not limit the BLAS threads of the row's process, and a threaded reduction rounds
    differently from a one-thread one. The outer limit sets the thread count, so the result does not depend
    on the host's core count.
    """
    with threadpool_limits(limits=4):
        one = map_units(_inner_product, [1, 2, 3, 4], 1)
        four = map_units(_inner_product, [1, 2, 3, 4], 4)

    assert one == four


def test_a_unit_that_writes_its_own_large_array_runs_on_four_cpus_as_on_one() -> None:
    """Property: a function that works on one CPU works on four, whatever the size of the unit's array."""

    def units() -> list[np.ndarray]:
        return [np.zeros(1_000_000), np.zeros(1_000_000)]

    assert map_units(_add_one_in_place, units(), 4) == map_units(_add_one_in_place, units(), 1)


def test_a_replaced_context_keeps_the_cpus_of_the_row() -> None:
    """Property: a copy of the context made with `dataclasses.replace` states the same CPUs for the row."""
    context = RuleContext("name", "system", (), (), None, cpus=4)  # type: ignore[arg-type]

    assert dataclasses.replace(context, display={"decision": "called"}).cpus == 4
