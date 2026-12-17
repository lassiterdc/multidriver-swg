"""Workflow: the run's rule table, and the workflow file that renders it.

This package holds what a run's engine executes. Its first component is the graph, re-exported from
`graph`: `GRAPH` states the run's step order and data dependencies in one place, each row naming the
compute system that owns it, the outputs it reads, the artifacts it declares and how much of the run's
selection it needs (`SELECTION_STAGES` orders the three answers), a row's conditional reads (`ReachedRead`, resolved
for a run by `reached_artifacts`), and four pure functions
answer the questions a renderer and a target-list calculation ask of it. `RuleSpec` is the row's type,
and `IDENTITY_FILE` and `ENTRY_FILE` name the two files every rule writes beside its outputs; the constants are
deliberately not re-exported, matching how the other run-configuration constants stay in the modules that
own them.

The package will grow the workflow file that renders the table, the graph-start refusals, the run-start
record and the command; each of those is a later change's surface and none of it is implied here.
"""

from __future__ import annotations

from multidriver_swg.workflow.graph import (
    GRAPH,
    SELECTION_STAGES,
    GraphLookupError,
    ReachedRead,
    RuleSpec,
    downstream_of,
    judgement_rules,
    output_classes,
    reached_artifacts,
    rule_named,
)

__all__ = [
    "GRAPH",
    "GraphLookupError",
    "ReachedRead",
    "RuleSpec",
    "SELECTION_STAGES",
    "downstream_of",
    "judgement_rules",
    "output_classes",
    "reached_artifacts",
    "rule_named",
]
