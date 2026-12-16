"""The design-storm catalog under the series contract: built from the run's inputs and checked by the gate.

Class: NEW CAPABILITY. `catalog` does not exist on the pre-change tree, so a pre-change run is a collection error; each
test names the plausible wrong implementation it is red under.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path

import numpy as np
import pandas as pd
import pytest
import xarray as xr

from multidriver_swg.boundary_condition_output.assembly import gate_inputs
from multidriver_swg.boundary_condition_output.catalog import DESIGN_STORM_CATALOG, catalog_publication
from multidriver_swg.boundary_condition_output.citations import embed_citations
from multidriver_swg.boundary_condition_output.container import NetCDF4Container
from multidriver_swg.boundary_condition_output.gate import load_check_table, publish
from multidriver_swg.boundary_condition_output.identity import IdentityRefusal, identify
from multidriver_swg.boundary_condition_output.registry import AttributeRefusal
from multidriver_swg.boundary_condition_output.writer import Publication
from multidriver_swg.boundary_condition_output.year_count import YearCountRefusal
from multidriver_swg.dispatch import SideSelection

CONTAINER = NetCDF4Container()
RECORD = {"schema": "method-citations:1.0", "entries": [{"identifier": "alpha-2001"}, {"identifier": "beta-2010"}]}


@dataclass
class Configuration:
    """The members of `MainConfiguration` that `gate_inputs` reads."""

    selection: SideSelection = field(default_factory=SideSelection)
    reconciliation: object | None = None

    def side_selection(self) -> SideSelection:
        return self.selection


def catalog(**attrs: object) -> xr.Dataset:
    """A design-storm catalog of three storms with the year count and scenario the gate's checks read."""
    return xr.Dataset(
        {"depth": (("storm",), np.arange(3, dtype="float64"), {"units": "mm"})},
        attrs={"scenario_id": "s1", "n_synthetic_years": np.int64(2), **attrs},
    )


def identified(dataset: xr.Dataset) -> xr.Dataset:
    """`dataset` carrying the identifier of its own content as `id`."""
    inputs = gate_inputs(Configuration(), {"n_synthetic_years": 2})
    dataset = dataset.copy(deep=False)
    dataset.attrs = {**dataset.attrs, "id": identify(catalog_publication(dataset, inputs))}
    return dataset


def build(dataset: xr.Dataset | None = None) -> Publication:
    inputs = gate_inputs(Configuration(), {"n_synthetic_years": 2})
    return catalog_publication(identified(catalog()) if dataset is None else dataset, inputs)


def test_a_catalog_built_from_the_run_inputs_passes_the_gate_and_is_written(tmp_path: Path) -> None:
    """A catalog publication from `gate_inputs` is checked under the series contract and committed to its destination.

    Killed by: a publication kind the check table does not list (the gate refuses it), or one that does not carry the
    run's inputs (the year-count check cannot read the occurrence record).
    """
    destination = tmp_path / "catalog.nc"

    publish(build(), destination, CONTAINER)

    with xr.open_dataset(destination) as stored:
        assert stored.attrs["id"].startswith("sha256:")
        assert int(stored.attrs["n_synthetic_years"]) == 2
        assert stored["depth"].values.tolist() == [0.0, 1.0, 2.0]
    assert sorted(path.name for path in tmp_path.iterdir()) == ["catalog.nc"]


def test_the_catalog_carries_the_inputs_the_caller_passed_and_its_own_kind() -> None:
    """The publication is of kind `design_storm_catalog`, holds the caller's inputs object and tables unchanged.

    Killed by: rebuilding the inputs, dropping the tables, or defaulting the kind to the generated series.
    """
    inputs = gate_inputs(Configuration(SideSelection(default_side="pre_refactor")), {"n_synthetic_years": 2})
    frame = pd.DataFrame({"storm": [1, 2]})

    publication = catalog_publication(catalog(), inputs, tables={"extra": frame}, nullable=("note",))

    assert publication.kind == DESIGN_STORM_CATALOG == "design_storm_catalog"
    assert publication.inputs is inputs
    assert publication.inputs.route_side == "pre_refactor"
    assert publication.tables["extra"] is frame
    assert tuple(publication.nullable) == ("note",)


def test_the_shipped_table_requires_the_series_contract_checks_of_a_catalog_but_not_the_slot_count() -> None:
    """The catalog kind requires year count, identity and attributes, and not the series-only count check.

    Killed by: a catalog row that omits one of the three (so a bad catalog is published) or requires `count`, which
    needs the slot and statistics tables a catalog does not carry.
    """
    required = set(load_check_table().required[DESIGN_STORM_CATALOG])

    assert {"year_count", "identity", "attributes"} <= required
    assert "count" not in required


def test_a_catalog_whose_year_count_differs_from_the_occurrence_record_is_refused(tmp_path: Path) -> None:
    """The year count a catalog carries is checked against the run's occurrence record by the gate.

    Killed by: a catalog kind that does not run the year-count check.
    """
    inputs = gate_inputs(Configuration(), {"n_synthetic_years": 3})
    destination = tmp_path / "catalog.nc"

    with pytest.raises(YearCountRefusal):
        publish(catalog_publication(identified(catalog()), inputs), destination, CONTAINER)

    assert list(tmp_path.iterdir()) == []


def test_a_catalog_with_a_stale_identifier_is_refused(tmp_path: Path) -> None:
    """A catalog whose `id` is not the identifier of its content is refused and nothing is written.

    Killed by: a catalog kind that does not run the identity check.
    """
    stale = identified(catalog())
    stale.attrs["id"] = "sha256:" + "0" * 64
    destination = tmp_path / "catalog.nc"

    with pytest.raises(IdentityRefusal):
        publish(build(stale), destination, CONTAINER)

    assert list(tmp_path.iterdir()) == []


def test_a_catalog_with_an_undeclared_attribute_is_refused(tmp_path: Path) -> None:
    """A root attribute the registry does not declare for the catalog is refused by the gate.

    Killed by: a catalog kind that does not run the attribute check.
    """
    destination = tmp_path / "catalog.nc"

    with pytest.raises(AttributeRefusal, match="undeclared_attr"):
        publish(build(identified(catalog(undeclared_attr="x"))), destination, CONTAINER)

    assert list(tmp_path.iterdir()) == []


def test_a_catalog_with_embedded_citations_publishes_under_the_identifier_it_had_before_embedding(
    tmp_path: Path,
) -> None:
    """Embedding the citation record after identifying the catalog leaves the identity check satisfied; the record is stored.

    Killed by: an identifier that serializes `method_citation_record` or `references`, so the embedded catalog's `id`
    is stale and the gate refuses it.
    """
    destination = tmp_path / "catalog.nc"

    publish(embed_citations(build(), RECORD), destination, CONTAINER)

    with xr.open_dataset(destination) as stored:
        assert stored.attrs["references"] == "alpha-2001,beta-2010"
        assert stored.attrs["method_citation_record"].startswith('{"entries":')
