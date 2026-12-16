"""The assembly that binds a run's inputs to a publication: the one place a run configuration reaches the gate.

`gate_inputs` reads the route side and the reconciliation tolerances from the run's `MainConfiguration` and returns the
`GateInputs` every route (the series publication, the catalog builder, the Zarr commit) hands to the gate, so the run
inputs are bound through one function. `series_publication` wraps it and returns the `Publication` of kind
`generated_series` that `gate.publish` checks and writes. The inputs travel inside the publication and are never written
to the file.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

from multidriver_swg.boundary_condition_output.writer import GateInputs, Publication
from multidriver_swg.dispatch import side_for

if TYPE_CHECKING:
    from collections.abc import Collection, Mapping

    import pandas as pd
    import xarray as xr

    from multidriver_swg.boundary_condition_output.tables import Table
    from multidriver_swg.run_configuration.main_configuration import MainConfiguration

# The registered pair whose side the run's route selection states for a publication: the source-to-metres conversion.
CONVERSION_PAIR = "boundary_condition_output.feet_to_metres"
GENERATED_SERIES = "generated_series"


def gate_inputs(configuration: MainConfiguration, occurrence_record: Any) -> GateInputs:
    """The `GateInputs` of the run `configuration` states: its occurrence record, route side and reconciliation tolerances.

    The side is the one the configuration's own route-to-side derivation (`side_selection`) gives the pair, so a run that
    asks for no legacy code publishes on the current side. The tolerances are the run's `[reconciliation]` table, one
    relative and one absolute tolerance per registered pair; a run that states none carries none, and the gate's
    reconciliation check then refuses a generated-series publication.
    """
    reconciliation = configuration.reconciliation
    return GateInputs(
        occurrence_record=occurrence_record,
        route_side=side_for(CONVERSION_PAIR, configuration.side_selection()),
        reconciliation_tolerances={} if reconciliation is None else reconciliation.tolerances,
    )


def series_publication(
    dataset: xr.Dataset,
    tables: Mapping[str, Table | pd.DataFrame],
    configuration: MainConfiguration,
    occurrence_record: Any,
    *,
    nullable: Collection[str] = (),
) -> Publication:
    """The generated-series `Publication` of `dataset` and `tables`, carrying the run's `gate_inputs`."""
    return Publication(
        dataset,
        tables,
        nullable,
        kind=GENERATED_SERIES,
        inputs=gate_inputs(configuration, occurrence_record),
    )
