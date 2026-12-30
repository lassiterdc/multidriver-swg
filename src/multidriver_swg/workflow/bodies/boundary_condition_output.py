"""The `boundary_condition_output` row's body: lay the synthesis publication out and publish it through the gate.

The row reads its five files through their one readers (DR-4): the synthesis series and statistics, the two occurrence
records and the slot table. It adapts the synthesis outputs with `publication_from_synthesis`, adds the occurrence table
the two records make, lays the publication out by event and time step with `lay_out_events`, and publishes it through
`gate.publish`. The row declares the `[reconciliation]` table and the `boundary_condition_output.feet_to_metres` pair,
so the tolerances and the route side it hands the gate come from `declared_settings`; a selected side that cannot run
is refused naming the pair and the reason before any file is written.

An upstream stub writes a zero-byte input file. The body treats a zero-byte declared input as an upstream row that
computed nothing, writes its declared output empty and returns no `SeedOrigin`, so a stub-graph run does not stop at
this row. The row draws nothing, so a run with real inputs returns `None`.
"""

from __future__ import annotations

from collections.abc import Mapping
from pathlib import Path
from typing import TYPE_CHECKING

from multidriver_swg.boundary_condition_output.assembly import CONVERSION_PAIR
from multidriver_swg.boundary_condition_output.container import NetCDF4Container
from multidriver_swg.boundary_condition_output.event_layout import (
    OCCURRENCE_TABLE,
    lay_out_events,
    occurrence_table,
)
from multidriver_swg.boundary_condition_output.gate import publish
from multidriver_swg.boundary_condition_output.synthesis import publication_from_synthesis
from multidriver_swg.boundary_condition_output.writer import GateInputs
from multidriver_swg.event_occurrence_modelling.occurrence_record import read_occurrence_record
from multidriver_swg.event_occurrence_modelling.slot_files import read_slot_table
from multidriver_swg.timeseries_synthesis.output_files import read_series, read_statistics
from multidriver_swg.timeseries_synthesis.publisher import SynthesisOutputs
from multidriver_swg.workflow.bodies.settings import declared_settings
from multidriver_swg.workflow.stubs import write_stub_outputs

if TYPE_CHECKING:
    from multidriver_swg.run_configuration.seed_propagation import SeedOrigin
    from multidriver_swg.workflow.rule_bodies import RuleContext

RECONCILIATION_TABLE = "reconciliation"
PUBLISHED_FILE = "boundary_conditions.nc"
SYNTHETIC_YEARS = "n_synthetic_years"


def _upstream_is_stub(inputs: Mapping[str, Path]) -> bool:
    """Whether any declared input is a zero-byte file an upstream stub left."""
    return any(Path(path).stat().st_size == 0 for path in inputs.values())


def boundary_condition_output_body(context: RuleContext) -> SeedOrigin | None:
    """Lay the synthesis files out by event and time step and publish `boundary_conditions.nc` through the gate."""
    settings = declared_settings(context)
    rule = settings.rule
    inputs = dict(zip(rule.reads, context.inputs, strict=True))
    outputs = dict(zip(rule.outputs, context.outputs, strict=True))
    if _upstream_is_stub(inputs):
        write_stub_outputs(context)
        return None
    # `tests/correspondence/pair_scan.py` reads any call written `pair_side(...)` as a decorator registration, so the
    # declared-settings method is bound here before it is called.
    selected_side = settings.pair_side
    conversion_side = selected_side(CONVERSION_PAIR)
    settings.function(CONVERSION_PAIR)
    tolerances = settings.table(RECONCILIATION_TABLE)
    if tolerances is None:
        raise ValueError(f"rule {rule.name!r} reads its table {RECONCILIATION_TABLE!r}, which the run does not carry")
    series = read_series(inputs["synthetic_forcing.nc"])
    statistics = read_statistics(inputs["synthesis_statistics.nc"])
    observed = read_occurrence_record(inputs["observed_occurrence.json"])
    simulated = read_occurrence_record(inputs["simulated_occurrence.json"])
    slots = read_slot_table(inputs["event_slots.json"])
    synthesis = SynthesisOutputs(series, statistics.frame, statistics.column_attrs, diagnostic=None)
    gate_inputs = GateInputs(
        occurrence_record={SYNTHETIC_YEARS: simulated.year_count},
        route_side=conversion_side,
        reconciliation_tolerances=tolerances,
    )
    publication = publication_from_synthesis(
        synthesis,
        gate_inputs,
        tables={OCCURRENCE_TABLE: occurrence_table(observed, simulated)},
    )
    laid = lay_out_events(publication, slots)
    publish(laid, outputs[PUBLISHED_FILE], NetCDF4Container())
    return None


__all__ = ["PUBLISHED_FILE", "boundary_condition_output_body"]
