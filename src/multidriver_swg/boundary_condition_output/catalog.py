"""The design-storm catalog under the series contract, and the publisher of the design-storm tables.

A design-storm catalog is a publication of this system under the generated series' contract: the container, the attribute
registry, the binding identifier, the year-count carrier and the gate's refusal on a failed check. `catalog_publication`
wraps a catalog the producer built as a `Publication` of kind `design_storm_catalog` carrying the run's `GateInputs` (which
`assembly.gate_inputs` returns), and the caller hands it to `gate.publish`, which runs the kind's required checks from
`checks.toml`. It adds nothing to the catalog and checks nothing itself.

THE DESIGN-STORM PUBLISHER. The content of a Monte Carlo design-storm set is defined by `monte_carlo_design_storms`
(`catalog_contract`): the target table, the attempt table and, when a target selects the most likely design storm, the
`modal_products` table. `design_storm_publication` builds those tables from a `DesignStormSet` (the ledger rows, the
synthesis outcomes, each target's resolved read set and re-read records) and wraps them as a catalog whose gate inputs are
`DesignStormInputs`, the run's `GateInputs` carrying the set. `publish_design_storm_catalog` then hands the publication to
`gate.publish`.

THE CHECKS. The design checks of `checks.toml` read the published tables and the set the publication carries, and each
re-derives its facts from the ledger and the joined synthesis outcomes: `design_keys` (key uniqueness, foreign keys and
typed values), `design_counts` (the four counts, completeness, the attempt and modal links and the labelled projection),
`design_parentage` (the observed dataset of every record a target's resolved read set names), `design_donor_provenance`
(the donor index the publisher re-reads, against what synthesis recorded) and `design_policy` (the synthesis waiver, the
typed synthetic-year value and the interval scope). A publication that carries none of the three tables is a plain
catalog and these checks pass it; one that carries any of them and no `DesignStormInputs` is refused.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass, field, replace
from pathlib import Path
from typing import TYPE_CHECKING, Any

import numpy as np
import pandas as pd
import xarray as xr

from multidriver_swg.boundary_condition_output.assembly import gate_inputs
from multidriver_swg.boundary_condition_output.gate import publish
from multidriver_swg.boundary_condition_output.identity import identify
from multidriver_swg.boundary_condition_output.tables import Table
from multidriver_swg.boundary_condition_output.writer import GateInputs, Publication, PublicationRefusal
from multidriver_swg.combined_event_identification.event_set import EventSetError, read_donor_index
from multidriver_swg.monte_carlo_design_storms import catalog_contract as contract

if TYPE_CHECKING:
    from collections.abc import Collection

    from multidriver_swg.boundary_condition_output.container import Container
    from multidriver_swg.run_configuration.main_configuration import MainConfiguration

DESIGN_STORM_CATALOG = "design_storm_catalog"
DESIGN_TABLES = (contract.TARGETS_TABLE, contract.ATTEMPTS_TABLE, contract.MODAL_TABLE)


class DesignStormCatalogRefusal(PublicationRefusal):
    """A design-storm catalog that breaks its contract; `name` states which contract and the message what was found."""

    def __init__(self, name: str, detail: str) -> None:
        self.name = name
        super().__init__(f"{name}: {detail}")


@dataclass(frozen=True)
class DesignStormInputs(GateInputs):
    """The run's `GateInputs` carrying the design-storm set the design checks reconcile the published tables against."""

    design: contract.DesignStormSet | None = field(default=None, kw_only=True)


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


def table_frame(name: str, rows: list[dict[str, Any]]) -> pd.DataFrame:
    """The data frame of the design table `name`: counts and numbers as floats (missing as NaN), the rest as text."""
    data: dict[str, np.ndarray] = {}
    for column in contract.COLUMNS[name]:
        values = [row[column] for row in rows]
        if column in contract.FLOAT_COLUMNS:
            data[column] = np.array([np.nan if value is None else value for value in values], dtype="float64")
        elif column in contract.INTEGER_COLUMNS:
            data[column] = np.array(values, dtype="int64")
        else:
            column_values = np.empty(len(values), dtype=object)
            column_values[:] = values
            data[column] = column_values
    return pd.DataFrame(data, columns=list(contract.COLUMNS[name]))


def design_storm_publication(
    design: contract.DesignStormSet,
    configuration: MainConfiguration,
    occurrence_record: Any,
    *,
    scenario_id: str,
) -> Publication:
    """The design-storm catalog of `design`: its joined tables under the series contract, carrying the set for the gate.

    The root dataset holds the scenario and the binding identifier of the published content, and the synthetic-year field
    of every target row holds the typed value `not applicable`. `occurrence_record` is the series contract's record the
    year-count check reads; the catalog states no synthetic-year count of its own.
    """
    rows = contract.build_tables(design)
    base = gate_inputs(configuration, occurrence_record)
    inputs = DesignStormInputs(base.occurrence_record, base.route_side, base.reconciliation_tolerances, design=design)
    publication = catalog_publication(
        xr.Dataset(attrs={"scenario_id": scenario_id}),
        inputs,
        tables={name: table_frame(name, table) for name, table in rows.items()},
        nullable=contract.NULLABLE_COLUMNS,
    )
    dataset = publication.dataset.copy(deep=False)
    dataset.attrs = {**dataset.attrs, "id": identify(publication)}
    return replace(publication, dataset=dataset)


def publish_design_storm_catalog(
    design: contract.DesignStormSet,
    configuration: MainConfiguration,
    occurrence_record: Any,
    destination: Path,
    container: Container,
    *,
    scenario_id: str,
) -> None:
    """Build the design-storm catalog of `design` and commit it to `destination` through the gate."""
    publish(
        design_storm_publication(design, configuration, occurrence_record, scenario_id=scenario_id),
        Path(destination),
        container,
    )


def _plain(value: object) -> object:
    """A frame value as the contract reads it: `None` for a missing value, a Python scalar for a numpy one."""
    if value is None or value is pd.NA or (isinstance(value, float) and value != value):
        return None
    return value.item() if isinstance(value, np.generic) else value


def _rows(table: Table | pd.DataFrame) -> list[dict[str, Any]]:
    """The rows of a published table as plain dicts."""
    frame = table.frame if isinstance(table, Table) else table
    return [{str(column): _plain(value) for column, value in record.items()} for record in frame.to_dict("records")]


def _context(publication: Publication) -> tuple[contract.DesignStormSet, dict[str, list[dict[str, Any]]]] | None:
    """The set a design publication carries and its published rows, or `None` for a catalog with no design table."""
    tables = {name: _rows(publication.tables[name]) for name in DESIGN_TABLES if name in publication.tables}
    if not tables:
        return None
    design = getattr(publication.inputs, "design", None)
    if design is None:
        raise DesignStormCatalogRefusal(
            contract.MISSING_TARGET_ROW,
            "the catalog carries design-storm tables and its inputs carry no design-storm set to reconcile them against",
        )
    return design, tables


def _refuse(error: contract.CatalogContractError) -> DesignStormCatalogRefusal:
    return DesignStormCatalogRefusal(error.name, error.detail)


def check_design_keys(publication: Publication, inputs: GateInputs) -> None:
    """Refuse repeated keys, a dangling `target_id` and a typed value read as a number."""
    del inputs
    context = _context(publication)
    if context is not None:
        try:
            contract.check_keys(context[1])
        except contract.CatalogContractError as error:
            raise _refuse(error) from error


def check_design_counts(publication: Publication, inputs: GateInputs) -> None:
    """Refuse counts, completeness, attempt outcomes, modal links or a labelled projection the ledger does not give."""
    del inputs
    context = _context(publication)
    if context is not None:
        try:
            contract.check_counts(*context)
        except contract.CatalogContractError as error:
            raise _refuse(error) from error


def check_design_parentage(publication: Publication, inputs: GateInputs) -> None:
    """Refuse a target whose resolved read set names an observed dataset other than its row's, or a record never re-read."""
    del inputs
    context = _context(publication)
    if context is not None:
        try:
            contract.check_parentage(*context)
        except contract.CatalogContractError as error:
            raise _refuse(error) from error


def check_design_donor_provenance(publication: Publication, inputs: GateInputs) -> None:
    """Re-read the donor index and check synthesis's donor records under `observed_event_rescaling` against it."""
    del inputs
    context = _context(publication)
    if context is None:
        return
    design = context[0]
    index = None
    if design.donor_index is not None:
        try:
            document = read_donor_index(design.donor_index)
        except EventSetError as error:
            raise DesignStormCatalogRefusal(contract.DONOR_INDEX_NOT_READ, str(error)) from error
        index = contract.DonorIndexView(
            document.observed_event_dataset_id,
            document.event_set_digest,
            {event.identifier: event.roles for event in document.events},
        )
    try:
        contract.check_donor_provenance(design, index)
    except contract.CatalogContractError as error:
        raise _refuse(error) from error


def check_design_policy(publication: Publication, inputs: GateInputs) -> None:
    """Refuse an emitted event carrying the synthesis waiver, a synthetic-year count and an interval naming no scope."""
    del inputs
    context = _context(publication)
    if context is not None:
        try:
            contract.check_policy(*context, publication.dataset.attrs)
        except contract.CatalogContractError as error:
            raise _refuse(error) from error


__all__ = [
    "DESIGN_STORM_CATALOG",
    "DESIGN_TABLES",
    "DesignStormCatalogRefusal",
    "DesignStormInputs",
    "catalog_publication",
    "check_design_counts",
    "check_design_donor_provenance",
    "check_design_keys",
    "check_design_parentage",
    "check_design_policy",
    "design_storm_publication",
    "publish_design_storm_catalog",
    "table_frame",
]
