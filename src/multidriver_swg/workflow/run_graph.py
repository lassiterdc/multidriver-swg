"""The rule table of one run: the fixed rows and the design-storm branch built from the run's own configured design.

`design_graph.build_graph` takes a `SamplingConfig` and states the sampler's and publisher's edges from
`resolve_target_reads`; this module is the seam that gives it the run's design. The design is the one the `[monte_carlo_design_storms]` table of the run
configuration selects through the design-source registry (`monte_carlo_design_storms.design_source`), so the pre-run step and
the workflow file ask this module and a run's graph is stated once, from the same resolution the sampler row runs. A run whose configuration
holds no such table gets the design-less graph, `graph.GRAPH`.

The sampler and publisher rows of a configured run carry the resolved design (`RuleSpec.resolved_settings`): the targets
as the sampler reads them, a design file's content included, and the configured coordinates, so a changed design is a
changed row fingerprint and the engine rebuilds them.
"""

from __future__ import annotations

import json
from collections.abc import Mapping
from dataclasses import replace
from pathlib import Path

from multidriver_swg.run_configuration.main_configuration import ComputeSystemTables
from multidriver_swg.workflow.design_graph import DESIGN_PUBLISHER_ROW, DESIGN_SAMPLER_ROW, build_graph
from multidriver_swg.workflow.graph import GRAPH, RuleSpec
from multidriver_swg.workflow.run_start import RunStart


def graph_for_tables(tables: ComputeSystemTables, *, base: Path, seed: int) -> tuple[RuleSpec, ...]:
    """The rule table of a run prepared with `tables`; `base` is the directory of its configuration file."""
    table: Mapping[str, object] | None = tables.monte_carlo_design_storms
    if table is None:
        return GRAPH
    from multidriver_swg.monte_carlo_design_storms.design_source import COORDINATES_KEY, resolve_design
    from multidriver_swg.monte_carlo_design_storms.row import targets_document

    design = resolve_design(table, base=base, seed=seed)
    resolved = json.dumps(
        {"design": targets_document(design).decode("utf-8"), COORDINATES_KEY: table.get(COORDINATES_KEY)},
        sort_keys=True,
        separators=(",", ":"),
    )
    return tuple(
        replace(rule, resolved_settings=resolved) if rule.name in (DESIGN_SAMPLER_ROW, DESIGN_PUBLISHER_ROW) else rule
        for rule in build_graph(design)
    )


def run_graph(run: RunStart) -> tuple[RuleSpec, ...]:
    """The rule table of the run `run` records."""
    return graph_for_tables(run.compute_system_tables, base=Path(run.main_configuration).parent, seed=run.seed)


__all__ = ["graph_for_tables", "run_graph"]
