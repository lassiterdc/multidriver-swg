"""The design-storm catalog under the series contract.

A design-storm catalog is a publication of this system under the generated series' contract: the container, the attribute
registry, the binding identifier, the year-count carrier and the gate's refusal on a failed check. Its columns are defined
by the design that produces it, and this module defines none. `catalog_publication` wraps a catalog the producer built
as a `Publication` of kind `design_storm_catalog` carrying the run's `GateInputs` (which `assembly.gate_inputs` returns),
and the caller hands it to `gate.publish`, which runs the kind's required checks from `checks.toml`.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

from multidriver_swg.boundary_condition_output.writer import Publication

if TYPE_CHECKING:
    from collections.abc import Collection, Mapping

    import pandas as pd
    import xarray as xr

    from multidriver_swg.boundary_condition_output.tables import Table
    from multidriver_swg.boundary_condition_output.writer import GateInputs

DESIGN_STORM_CATALOG = "design_storm_catalog"


def catalog_publication(
    catalog: xr.Dataset,
    inputs: GateInputs,
    *,
    tables: Mapping[str, Table | pd.DataFrame] | None = None,
    nullable: Collection[str] = (),
) -> Publication:
    """The `Publication` of kind `design_storm_catalog` whose root dataset is `catalog`, carrying `inputs`.

    The catalog's variables and attributes are the producer's; nothing is added or checked here, so every refusal comes
    from the gate's checks.
    """
    return Publication(catalog, {} if tables is None else tables, nullable, kind=DESIGN_STORM_CATALOG, inputs=inputs)


__all__ = ["DESIGN_STORM_CATALOG", "catalog_publication"]
