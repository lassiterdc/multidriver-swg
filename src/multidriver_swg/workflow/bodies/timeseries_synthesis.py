"""The `timeseries_synthesis` row body: build the run inputs, synthesize, and write the row's files."""

from __future__ import annotations

from pathlib import Path
from typing import TYPE_CHECKING

from multidriver_swg.event_occurrence_modelling.slot_files import read_candidate_pools
from multidriver_swg.pairs import CURRENT
from multidriver_swg.run_configuration.seed_propagation import SeedOrigin, seed_keyring
from multidriver_swg.timeseries_synthesis import timing
from multidriver_swg.timeseries_synthesis.candidate_table import StatisticsTable
from multidriver_swg.timeseries_synthesis.orchestrator import synthesize
from multidriver_swg.timeseries_synthesis.output_files import (
    write_diagnostic,
    write_series,
    write_statistics,
)
from multidriver_swg.timeseries_synthesis.run_inputs import build_run_inputs
from multidriver_swg.workflow.bodies.settings import declared_settings
from multidriver_swg.workflow.run_start import RUN_START_FILE, read_run_start
from multidriver_swg.workflow.stubs import write_stub_outputs

if TYPE_CHECKING:
    from multidriver_swg.workflow.rule_bodies import RuleContext

SYNTHETIC_FORCING_FILE = "synthetic_forcing.nc"
SYNTHESIS_STATISTICS_FILE = "synthesis_statistics.nc"
DIAGNOSTIC_FILE = "synthesis_diagnostic.nc"
LAG_SUPPORTS_FILE = "lag_supports.json"


class TimeseriesSynthesisRowError(ValueError):
    """A synthesis row whose files or settings it cannot honour."""


def _upstream_is_stub(inputs: dict[str, Path]) -> bool:
    return any(Path(path).stat().st_size == 0 for path in inputs.values())


def timeseries_synthesis_body(context: RuleContext) -> SeedOrigin | None:
    """Run synthesis over the row's published files and write the series, statistics and optional diagnostic file."""
    settings = declared_settings(context)
    rule = settings.rule
    inputs = dict(zip(rule.reads, context.inputs, strict=False))
    outputs = dict(zip(rule.outputs, context.outputs, strict=True))
    if len(context.inputs) > len(rule.reads):
        inputs[LAG_SUPPORTS_FILE] = context.inputs[len(rule.reads)]
    if _upstream_is_stub({name: inputs[name] for name in rule.reads}):
        write_stub_outputs(context)
        return None
    selected_side = settings.pair_side  # bound first: pair_scan reads a `pair_side(...)` call as a registration
    for pair in rule.side_pairs:
        if selected_side(pair) != CURRENT:
            raise TimeseriesSynthesisRowError(
                f"pair {pair!r}: the run selects its pre_refactor side, which cannot run here: the legacy cell reads "
                "the legacy record and frames, not the published donor files"
            )
    run = read_run_start(outputs[SYNTHETIC_FORCING_FILE].parent.parent / RUN_START_FILE)
    configuration = run.compute_system_tables.timeseries_synthesis
    if configuration is None:
        raise TimeseriesSynthesisRowError(
            "the run-start record carries no [timeseries_synthesis] table for the timeseries_synthesis row"
        )
    if not timing.lag_supports_reached(run.compute_system_tables) and LAG_SUPPORTS_FILE in inputs:
        inputs.pop(LAG_SUPPORTS_FILE)
    if not read_candidate_pools(inputs["candidate_pools.json"]):
        # A joint model of no event type draws no candidate: there is nothing for this row or a later one to compute.
        write_stub_outputs(context)
        return None
    keyring = seed_keyring(settings.seed, context.rule_name, {})
    result = synthesize(build_run_inputs(inputs, configuration, keyring), configuration, keyring)
    for path in outputs.values():
        path.parent.mkdir(parents=True, exist_ok=True)
    write_series(result.series, outputs[SYNTHETIC_FORCING_FILE])
    write_statistics(
        StatisticsTable(result.statistics, result.statistics_column_attrs),
        outputs[SYNTHESIS_STATISTICS_FILE],
    )
    diagnostic = outputs[SYNTHETIC_FORCING_FILE].parent / DIAGNOSTIC_FILE
    if result.diagnostic is not None:
        write_diagnostic(result.diagnostic, diagnostic)
    elif diagnostic.exists():
        diagnostic.unlink()
    origin = keyring.origin()
    return origin if origin.extensions else None


__all__ = [
    "DIAGNOSTIC_FILE",
    "LAG_SUPPORTS_FILE",
    "SYNTHETIC_FORCING_FILE",
    "SYNTHESIS_STATISTICS_FILE",
    "TimeseriesSynthesisRowError",
    "timeseries_synthesis_body",
]
