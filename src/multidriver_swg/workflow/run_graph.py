"""The rule table of one run: the fixed rows and the design-storm branch built from the run's own configured design.

`design_graph.build_graph` takes a `SamplingConfig` and states the sampler's and publisher's edges from
`resolve_target_reads`; this module is the seam that gives it the run's design. The design is the one the `[monte_carlo_design_storms]` table of the run
configuration selects through the design-source registry (`monte_carlo_design_storms.design_source`), so the pre-run step and
the workflow file ask this module and a run's graph is stated once, from the same resolution the sampler row runs. A run whose configuration
holds no such table gets the design-less graph, `graph.GRAPH`.

The sampler and publisher rows of a configured run carry the resolved design (`RuleSpec.resolved_settings`): the targets
as the sampler reads them, a design file's content included, and the configured coordinates, so a changed design is a
changed row fingerprint and the engine rebuilds them. The synthesis row carries these and the digest of the storm list and
of each file it names, so a changed pattern file rebuilds it and what reads it, and not the sampler.

`check_composition_of` is the start's refusal of a storm list and targets that cannot make storms.
"""

from __future__ import annotations

import json
from collections.abc import Mapping
from dataclasses import replace
from pathlib import Path

from multidriver_swg.run_configuration.main_configuration import ComputeSystemTables
from multidriver_swg.workflow.design_graph import (
    DESIGN_PUBLISHER_ROW,
    DESIGN_SAMPLER_ROW,
    DESIGN_SYNTHESIS_ROW,
    build_graph,
)
from multidriver_swg.workflow.graph import GRAPH, RuleSpec
from multidriver_swg.workflow.run_start import RunStart


def check_composition_of(tables: ComputeSystemTables, *, base: Path, seed: int) -> None:
    """Refuse, all together, what the storm list and the targets' `synthesis` tables get wrong for synthesis."""
    table = tables.monte_carlo_design_storms
    if table is None:
        return
    from multidriver_swg.monte_carlo_design_storms.design_source import (
        ENTRY_KEY,
        DesignSourceError,
        composition_of,
        resolve_design,
        synthesis_targets,
    )
    from multidriver_swg.timeseries_synthesis.design_run_inputs import check_composition

    design = resolve_design(table, base=base, seed=seed)
    assert design is not None
    problems = []
    catalog = None
    unreadable = False
    try:
        catalog = composition_of(table, base=base)
    except DesignSourceError as error:
        problems.append(str(error))
        unreadable = True
    try:
        try:
            targets = synthesis_targets(design, table)
        except DesignSourceError as error:
            problems.append(str(error))
            # The other keys are dropped, the identifiers kept, so the rest of each target is still checked.
            entry_only = tuple(
                replace(target, synthesis=tuple(pair for pair in target.synthesis if pair[0] == ENTRY_KEY))
                for target in design.targets
            )
            targets = synthesis_targets(replace(design, targets=entry_only), table)
        check_composition(targets, catalog, list_unreadable=unreadable)
    except ValueError as error:
        if str(error) not in problems:
            problems.append(str(error))
    if problems:
        raise DesignSourceError("; ".join(problems))


def graph_for_tables(tables: ComputeSystemTables, *, base: Path, seed: int) -> tuple[RuleSpec, ...]:
    """The rule table of a run prepared with `tables`; `base` is the directory of its configuration file."""
    table: Mapping[str, object] | None = tables.monte_carlo_design_storms
    if table is None:
        return GRAPH
    from multidriver_swg.monte_carlo_design_storms.design_source import (
        COORDINATES_KEY,
        composition_of,
        resolve_design,
    )
    from multidriver_swg.monte_carlo_design_storms.row import targets_document
    from multidriver_swg.timeseries_synthesis.design_storms import catalog_digests

    design = resolve_design(table, base=base, seed=seed)
    stated = {"design": targets_document(design).decode("utf-8"), COORDINATES_KEY: table.get(COORDINATES_KEY)}
    catalog = composition_of(table, base=base)
    composed = {**stated, "composition": None if catalog is None else catalog_digests(catalog)}
    resolved, synthesis = (json.dumps(item, sort_keys=True, separators=(",", ":")) for item in (stated, composed))
    settings = {DESIGN_SAMPLER_ROW: resolved, DESIGN_SYNTHESIS_ROW: synthesis, DESIGN_PUBLISHER_ROW: resolved}
    return tuple(
        replace(rule, resolved_settings=settings[rule.name]) if rule.name in settings else rule
        for rule in build_graph(design)
    )


def run_graph(run: RunStart) -> tuple[RuleSpec, ...]:
    """The rule table of the run `run` records."""
    return graph_for_tables(run.compute_system_tables, base=Path(run.main_configuration).parent, seed=run.seed)


__all__ = ["check_composition_of", "graph_for_tables", "run_graph"]
