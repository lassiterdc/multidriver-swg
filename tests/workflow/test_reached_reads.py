"""Check the graph's reached reads: a row reads an artifact only when the run's configuration reaches it.

The one reached read of the graph is the `timeseries_synthesis` row's read of `lag_supports.json`. A fixed read is
rendered as an input of every run, so a `configured_lag`-only run would wait on a lag-support file no run of it reads.
Each check here is red under the wrong table it names.
"""

from __future__ import annotations

import dataclasses

import pytest

from multidriver_swg.run_configuration.main_configuration import (
    ComputeSystemTables,
    EventOccurrenceModellingConfiguration,
    MarginalDistributionFittingConfiguration,
    TimeseriesSynthesisConfiguration,
    TimeseriesSynthesisDecisionConfiguration,
)
from multidriver_swg.timeseries_synthesis.timing import (
    LAG_TRUNCATION_DECISION,
    OBSERVED_SUPPORT_TRUNCATION,
    lag_supports_reached,
)
from multidriver_swg.workflow.graph import GRAPH, GraphLookupError, ReachedRead, RuleSpec, reached_artifacts
from multidriver_swg.workflow.ruling_stop import resolve_reader

CONFIGURED_LAG = "configured_lag"
EMPIRICAL_LAG_DRAW = "empirical_lag_draw"
FITTED_LAG_DRAW = "fitted_lag_draw"
NO_TRUNCATION = "no_truncation"
LAG_SUPPORTS = "lag_supports.json"


def _tables(
    methods: tuple[str, ...] | None, truncation: str | None = NO_TRUNCATION, *, with_table: bool = True
) -> ComputeSystemTables:
    """The compute-system tables of a run whose `timeseries_synthesis` table names `methods` and a truncation route."""
    decisions = (
        ()
        if truncation is None
        else (TimeseriesSynthesisDecisionConfiguration(LAG_TRUNCATION_DECISION, truncation, {}),)
    )
    return ComputeSystemTables(
        marginal_distribution_fitting=MarginalDistributionFittingConfiguration(
            fit_metric_set="real-space-likelihood",
            gof_pvalue_calibration="parametric-bootstrap",
            pvalue_thresholds=(0.01, 0.25),
            bootstrap_replicates=250,
            calibration_finalists=7,
        ),
        event_occurrence_modelling=EventOccurrenceModellingConfiguration(
            year_start="01-01", missing_day_limit=10, synthetic_years=1000, reserve=0.5, draw_limit=1000000
        ),
        timeseries_synthesis=(
            TimeseriesSynthesisConfiguration(decisions=decisions, lag_supply_methods=methods) if with_table else None
        ),
    )


def _synthesis_row() -> RuleSpec:
    (row,) = (rule for rule in GRAPH if rule.reached_reads)
    return row


def test_the_graph_declares_the_lag_support_read_as_reached_and_not_fixed() -> None:
    """Property: the lag-support file is an output of the acceptance row and a reached, not fixed, read of the synthesis row.

    What kills it: listing the file in `reads` (every run would wait on it), or dropping the reached read (no run
    would read it).
    """
    row = _synthesis_row()
    producer = next(rule for rule in GRAPH if LAG_SUPPORTS in rule.outputs)

    assert row.name == "timeseries_synthesis" and producer.name == "marginal_acceptance"
    assert [read.artifact for read in row.reached_reads] == [LAG_SUPPORTS]
    assert LAG_SUPPORTS not in row.reads
    assert GRAPH.index(producer) < GRAPH.index(row)


@pytest.mark.parametrize(
    ("methods", "truncation", "expected"),
    [
        ((CONFIGURED_LAG,), NO_TRUNCATION, False),
        ((CONFIGURED_LAG,), OBSERVED_SUPPORT_TRUNCATION, False),
        ((EMPIRICAL_LAG_DRAW,), NO_TRUNCATION, True),
        ((FITTED_LAG_DRAW,), NO_TRUNCATION, True),
        ((FITTED_LAG_DRAW,), OBSERVED_SUPPORT_TRUNCATION, True),
        ((CONFIGURED_LAG, FITTED_LAG_DRAW), None, True),
        (None, OBSERVED_SUPPORT_TRUNCATION, False),
    ],
)
def test_the_predicate_holds_exactly_when_a_drawing_method_is_named(
    methods: tuple[str, ...] | None, truncation: str | None, expected: bool
) -> None:
    """Property: the predicate is true when a drawing lag method is in `lag_supply` and false for `configured_lag` alone or no `lag_supply`.

    What kills it: a predicate that is true whenever the table exists, or one that reads only the truncation route.
    """
    assert lag_supports_reached(_tables(methods, truncation)) is expected


def test_a_run_without_a_timeseries_synthesis_table_reaches_no_lag_support() -> None:
    """Property: a run prepared without the `timeseries_synthesis` table reaches no lag-support file.

    What kills it: dereferencing the absent table.
    """
    assert lag_supports_reached(_tables((EMPIRICAL_LAG_DRAW,), with_table=False)) is False


def test_the_rendered_inputs_carry_the_file_only_for_a_run_that_reaches_it() -> None:
    """Property: `reached_artifacts` resolves the row's own predicate path and names the file for a drawing run only.

    Class: the graph's real row and the real predicate, resolved by the workflow file's own resolver.
    What kills it: a path that does not resolve, or an answer that ignores the configuration.
    """
    row = _synthesis_row()

    assert reached_artifacts(row, _tables((CONFIGURED_LAG,)), resolve_reader) == ()
    assert reached_artifacts(row, _tables((EMPIRICAL_LAG_DRAW,)), resolve_reader) == (LAG_SUPPORTS,)


def test_the_artifacts_follow_the_rows_order_and_skip_a_predicate_that_fails() -> None:
    """Property: with three reached reads the names come back in the row's order, each only if its own predicate holds.

    What kills it: sorting the names, or testing one predicate for all of them.
    """
    row = dataclasses.replace(
        _synthesis_row(),
        reached_reads=(
            ReachedRead("b.json", "pkg.mod:yes"),
            ReachedRead("a.json", "pkg.mod:no"),
            ReachedRead("c.json", "pkg.mod:yes"),
        ),
    )
    answers = {"pkg.mod:yes": True, "pkg.mod:no": False}

    assert reached_artifacts(row, object(), lambda path: lambda _configuration: answers[path]) == ("b.json", "c.json")


@pytest.mark.parametrize(
    "build",
    [
        lambda: ReachedRead("", "pkg.mod:fn"),
        lambda: ReachedRead("x.json", "not a path"),
        lambda: ReachedRead("x.json", "pkg.mod:a:b"),
        lambda: dataclasses.replace(_synthesis_row(), reached_reads=(ReachedRead("joint_model.json", "pkg.mod:fn"),)),
        lambda: dataclasses.replace(
            _synthesis_row(), reached_reads=(ReachedRead("x.json", "pkg.mod:fn"), ReachedRead("x.json", "pkg.mod:fn"))
        ),
        lambda: dataclasses.replace(_synthesis_row(), reached_reads=("x.json",)),
        lambda: dataclasses.replace(
            _synthesis_row(), reached_reads=(ReachedRead("synthetic_forcing.json", "pkg.mod:fn"),)
        ),
    ],
    ids=["blank-name", "bad-path", "two-colons", "also-fixed", "repeated", "not-a-read", "own-output"],
)
def test_a_malformed_reached_read_is_refused(build) -> None:
    """Property: a blank name, a predicate outside the import-path form, a name already fixed in `reads`, a repeat, a non-read entry and the row's own output are each refused.

    What kills it: a row that accepts a predicate it can never resolve, or one name as two edges.
    """
    with pytest.raises(GraphLookupError):
        build()
