"""The design branch's synthesis and publisher row bodies: they read the files the engine hands them, call and write.

The synthesis row resolves the run's design and storm list, builds the return-level run inputs from the sampler's vectors
and synthesizes them; with no vector handed on it writes empty series and statistics. The publisher row assembles the
design-storm set from the run's files and publishes the catalog through the gate. Each row finds its files by name,
because `design_graph.build_graph` states a configured design's edges and the rows of `graph.GRAPH` state none of them.

A run that configures no design, or a zero-byte input that an upstream stub left, writes the declared outputs empty.
"""

from __future__ import annotations

from collections.abc import Iterable
from pathlib import Path
from typing import TYPE_CHECKING

from multidriver_swg.boundary_condition_output.catalog import publish_design_storm_catalog
from multidriver_swg.boundary_condition_output.container import NetCDF4Container
from multidriver_swg.monte_carlo_design_storms.catalog_set import SERIES_FILE, STATISTICS_FILE, design_storm_set
from multidriver_swg.monte_carlo_design_storms.design_source import composition_of, resolve_design, synthesis_targets
from multidriver_swg.monte_carlo_design_storms.ledger import ATTEMPTS_FILE, MODAL_FILE
from multidriver_swg.monte_carlo_design_storms.row import DONOR_INDEX_ARTIFACT, FITS_ARTIFACT, TARGETS_FILE
from multidriver_swg.pairs import CURRENT
from multidriver_swg.run_configuration.seed_propagation import SeedOrigin, seed_keyring
from multidriver_swg.timeseries_synthesis.candidate_table import StatisticsTable
from multidriver_swg.timeseries_synthesis.design_run_inputs import build_design_run_inputs
from multidriver_swg.timeseries_synthesis.orchestrator import synthesize
from multidriver_swg.timeseries_synthesis.output_files import write_diagnostic, write_series, write_statistics
from multidriver_swg.timeseries_synthesis.publisher import publish
from multidriver_swg.workflow.bodies.settings import declared_settings
from multidriver_swg.workflow.bodies.timeseries_synthesis import DIAGNOSTIC_FILE
from multidriver_swg.workflow.run_start import RUN_START_FILE, RunStart, read_run_start
from multidriver_swg.workflow.stubs import run_stub_body

if TYPE_CHECKING:
    from multidriver_swg.workflow.rule_bodies import RuleContext

CATALOG_FILE = "design_storm_catalog.nc"


class DesignStormRowError(ValueError):
    """A design-branch row whose settings it cannot honour."""


def _run_of(context: RuleContext) -> tuple[RunStart, Path]:
    """The run-start record above the row's own directory, and the directory of the run's configuration."""
    run = read_run_start(context.outputs[0].parent.parent / RUN_START_FILE)
    return run, Path(run.main_configuration).parent


def _any_empty(paths: Iterable[Path]) -> bool:
    return any(path.stat().st_size == 0 for path in paths)


def timeseries_synthesis_design_body(context: RuleContext) -> SeedOrigin | None:
    """Compose a storm for every vector the sampler handed on, and write the design series and statistics."""
    settings = declared_settings(context)
    inputs = {path.name: path for path in context.inputs}
    outputs = {path.name: path for path in context.outputs}
    run, base = _run_of(context)
    table = run.compute_system_tables.monte_carlo_design_storms
    design = resolve_design(table, base=base, seed=run.seed)
    if design is None or _any_empty(inputs.values()):
        run_stub_body(context)
        return None
    assert table is not None
    selected_side = settings.pair_side  # bound first: pair_scan reads a `pair_side(...)` call as a registration
    for pair in settings.rule.side_pairs:
        if selected_side(pair) != CURRENT:
            raise DesignStormRowError(
                f"pair {pair!r}: the run selects its pre_refactor side, which cannot run here: the legacy cell reads "
                "the legacy record and frames, not the published donor files"
            )
    configuration = run.compute_system_tables.timeseries_synthesis
    if configuration is None:
        raise DesignStormRowError(
            f"the run-start record carries no [timeseries_synthesis] table for the {context.rule_name} row"
        )
    keyring = seed_keyring(settings.seed, context.rule_name, {})
    run_inputs = build_design_run_inputs(
        synthesis_targets(design, table), inputs, composition_of(table, base=base), configuration, keyring
    )
    result = publish((), (), {}) if run_inputs is None else synthesize(run_inputs, configuration, keyring)
    for path in outputs.values():
        path.parent.mkdir(parents=True, exist_ok=True)
    write_series(result.series, outputs[SERIES_FILE])
    write_statistics(StatisticsTable(result.statistics, result.statistics_column_attrs), outputs[STATISTICS_FILE])
    diagnostic = outputs[SERIES_FILE].parent / DIAGNOSTIC_FILE
    if result.diagnostic is not None:
        write_diagnostic(result.diagnostic, diagnostic)
    elif diagnostic.exists():
        diagnostic.unlink()
    origin = keyring.origin()
    return origin if origin.extensions else None


def boundary_condition_output_design_body(context: RuleContext) -> None:
    """Assemble the design-storm set from the run's files and publish `design_storm_catalog.nc` through the gate."""
    files = {path.name: path for path in context.inputs}
    outputs = {path.name: path for path in context.outputs}
    run, base = _run_of(context)
    table = run.compute_system_tables.monte_carlo_design_storms
    design = resolve_design(table, base=base, seed=run.seed)
    # A copula file of the read union is empty while dependence modelling computes none, so only the files the set
    # is assembled from tell whether an upstream stub ran.
    read = (TARGETS_FILE, ATTEMPTS_FILE, MODAL_FILE, SERIES_FILE, STATISTICS_FILE, FITS_ARTIFACT, DONOR_INDEX_ARTIFACT)
    if design is None or _any_empty(files[name] for name in read if name in files):
        run_stub_body(context)
        return
    assert table is not None
    publish_design_storm_catalog(design_storm_set(design, table, files), outputs[CATALOG_FILE], NetCDF4Container())


__all__ = [
    "CATALOG_FILE",
    "DesignStormRowError",
    "boundary_condition_output_design_body",
    "timeseries_synthesis_design_body",
]
