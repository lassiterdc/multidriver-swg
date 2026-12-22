"""The design-storm publisher: the three keyed tables, published through the gate and reconciled against the ledger.

Class: NEW CAPABILITY. `design_storm_publication` and the design checks of `checks.toml` do not exist on the pre-change
tree, so a pre-change run is a collection error; each test names the plausible wrong implementation it is red under.
The sets are the sampler's own configurations (`config`, `target`) joined to hand-built ledger rows and synthesis outcomes.
"""

from __future__ import annotations

from dataclasses import dataclass, field, replace
from pathlib import Path

import numpy as np
import pandas as pd
import pytest
import xarray as xr

from multidriver_swg.boundary_condition_output.assembly import gate_inputs
from multidriver_swg.boundary_condition_output.catalog import (
    DESIGN_STORM_CATALOG,
    DesignStormCatalogRefusal,
    catalog_publication,
    design_storm_publication,
    publish_design_storm_catalog,
)
from multidriver_swg.boundary_condition_output.container import NetCDF4Container
from multidriver_swg.boundary_condition_output.gate import load_check_table, publish
from multidriver_swg.boundary_condition_output.tables import read_table
from multidriver_swg.combined_event_identification.event_set import DonorEvent, DonorIndex, write_donor_index
from multidriver_swg.dispatch import SideSelection
from multidriver_swg.monte_carlo_design_storms import catalog_contract as contract
from multidriver_swg.monte_carlo_design_storms import routes
from multidriver_swg.monte_carlo_design_storms.vectors import (
    ATTAINABILITY_VIOLATED,
    CONDITIONAL_DRAW_REFUSED,
    REFUSED,
)
from tests.monte_carlo_design_storms import DONOR_INDEX, config, target
from tests.monte_carlo_design_storms.test_catalog_contract import (
    OBSERVED,
    companion_target,
    delivered,
    design_of,
    facts_of,
    ledger_row,
    three_attempts,
)

CONTAINER = NetCDF4Container()
RECORD = {"n_synthetic_years": 2}


@dataclass
class Configuration:
    """The members of `MainConfiguration` that `gate_inputs` reads."""

    selection: SideSelection = field(default_factory=SideSelection)
    reconciliation: object | None = None

    def side_selection(self) -> SideSelection:
        return self.selection


def build(design: contract.DesignStormSet):
    return design_storm_publication(design, Configuration(), RECORD, scenario_id="s1")


def incomplete_design() -> contract.DesignStormSet:
    """T-9's target: attempted 3, refused 2, rejected 0, delivered 1."""
    parsed = config([companion_target()])
    rows, outcomes = three_attempts(parsed)
    return design_of(parsed, rows, outcomes)


def tampered(publication, name: str, *, row: int = 0, **columns: object):
    """`publication` with the table `name` holding `columns` in row `row`."""
    frame = publication.tables[name].copy()
    for column, value in columns.items():
        frame[column] = frame[column].astype(object)
        frame.loc[row, column] = value
    return replace(publication, tables={**publication.tables, name: frame})


def refuse(publication, tmp_path: Path, name: str) -> None:
    destination = tmp_path / "catalog.nc"
    with pytest.raises(DesignStormCatalogRefusal, match=name):
        publish(publication, destination, CONTAINER)
    assert list(tmp_path.iterdir()) == []


def test_the_incomplete_target_publishes_three_two_zero_one_and_incomplete_through_the_gate(tmp_path: Path) -> None:
    """T-9 (count half) and T-10: the published target row carries the four counts and the typed year-count state.

    Killed by: a publisher that counts handed-on attempts only, drops the target row, or states a numeric year count.
    """
    destination = tmp_path / "catalog.nc"

    publish_design_storm_catalog(incomplete_design(), Configuration(), RECORD, destination, CONTAINER, scenario_id="s1")

    targets = read_table(destination, contract.TARGETS_TABLE)
    attempts = read_table(destination, contract.ATTEMPTS_TABLE)
    row = targets.iloc[0]
    assert [row[column] for column in contract.COUNT_COLUMNS] == [3, 2, 0, 1]
    assert row["completeness"] == contract.INCOMPLETE
    assert row["synthetic_years"] == contract.SYNTHETIC_YEARS_NOT_APPLICABLE
    assert attempts["outcome"].tolist() == [contract.DELIVERED, REFUSED, REFUSED]
    assert attempts["reason"].tolist() == [None, ATTAINABILITY_VIOLATED, CONDITIONAL_DRAW_REFUSED]
    assert attempts["target_id"].eq(row["target_id"]).all()
    with xr.open_dataset(destination) as stored:
        assert "n_synthetic_years" not in stored.attrs and stored.attrs["id"].startswith("sha256:")
    assert sorted(path.name for path in tmp_path.iterdir()) == ["catalog.nc"]


def test_the_modal_table_is_published_beside_the_attempt_table_with_its_forcing_reference(tmp_path: Path) -> None:
    """T-13 (publication half): a modal-only target has not-applicable counts, no attempt row and one delivered modal row.

    Killed by: dropping the modal table, publishing the modal product as an attempt, or counting it in the four counts.
    """
    parsed = config([target(design_products=[routes.MOST_LIKELY_DESIGN_STORM], realizations=0)])
    entry = {
        "design_event_id": "de_modal",
        "target_id": parsed.targets[0].target_id,
        "product_kind": routes.MOST_LIKELY_DESIGN_STORM,
        "outcome": "handed_on",
        "reason": None,
        "vector": {"values": {"rain": 40.0}},
    }
    design = design_of(parsed, (), {"de_modal": delivered("de_modal")}, modal=(entry,))
    destination = tmp_path / "catalog.nc"

    publish_design_storm_catalog(design, Configuration(), RECORD, destination, CONTAINER, scenario_id="s1")

    targets = read_table(destination, contract.TARGETS_TABLE)
    modal = read_table(destination, contract.MODAL_TABLE)
    assert targets.loc[0, "completeness"] == contract.NOT_APPLICABLE
    assert targets.loc[0, list(contract.COUNT_COLUMNS)].isna().all()
    assert len(read_table(destination, contract.ATTEMPTS_TABLE)) == 0
    assert modal.loc[0, ["design_event_id", "outcome", "forcing_ref"]].tolist() == [
        "de_modal",
        "delivered",
        "forcing-de_modal",
    ]


def test_a_complete_target_is_published_with_its_labelled_projection_and_no_year_count(tmp_path: Path) -> None:
    """Three delivered attempts publish a complete target whose labelled projection holds all three.

    Killed by: a completeness flag the publisher never sets to complete.
    """
    parsed = config([target()])
    rows = tuple(ledger_row(parsed.targets[0], index) for index in range(3))
    design = design_of(parsed, rows, {row["design_event_id"]: delivered(row["design_event_id"]) for row in rows})
    destination = tmp_path / "catalog.nc"

    publish_design_storm_catalog(design, Configuration(), RECORD, destination, CONTAINER, scenario_id="s1")

    published = {
        name: read_table(destination, name).to_dict("records")
        for name in (contract.TARGETS_TABLE, contract.ATTEMPTS_TABLE)
    }
    assert published[contract.TARGETS_TABLE][0]["completeness"] == contract.COMPLETE
    assert len(contract.labelled_projection(published)) == 3


def test_the_shipped_table_runs_the_design_checks_before_the_series_contract_checks() -> None:
    """The kind requires each design check, ahead of identity so a stale identifier never masks a contract refusal.

    Killed by: a check row that is declared but not required by the kind, or required after the identity check.
    """
    required = load_check_table().required[DESIGN_STORM_CATALOG]
    design = [name for name in required if name.startswith("design_")]

    assert len(design) == 5 and {"year_count", "identity", "attributes"} <= set(required)
    assert max(required.index(name) for name in design) < required.index("identity")


def test_design_tables_with_no_design_inputs_are_refused_and_a_plain_catalog_is_not(tmp_path: Path) -> None:
    """A catalog carrying a design table with the run's plain inputs has nothing to reconcile against and is refused.

    Killed by: design checks that pass when the publication carries no design-storm set.
    """
    publication = build(incomplete_design())
    plain = catalog_publication(
        publication.dataset,
        gate_inputs(Configuration(), RECORD),
        tables=publication.tables,
        nullable=publication.nullable,
    )
    refuse(plain, tmp_path, contract.MISSING_TARGET_ROW)
    bare = xr.Dataset({"depth": (("storm",), np.arange(2.0), {"units": "mm"})}, attrs={"scenario_id": "s1"})
    assert catalog_publication(bare, gate_inputs(Configuration(), RECORD)).tables == {}


def test_a_published_count_that_the_ledger_does_not_give_is_refused(tmp_path: Path) -> None:
    """The publisher rebuilds the counts: a target row claiming delivered 3, or complete, is refused with nothing written.

    Killed by: trusting the counts the target table states.
    """
    publication = build(incomplete_design())

    refuse(tampered(publication, contract.TARGETS_TABLE, delivered=3.0), tmp_path, contract.COUNT_MISMATCH)
    refuse(
        tampered(publication, contract.TARGETS_TABLE, completeness=contract.COMPLETE),
        tmp_path,
        contract.COMPLETENESS_MISMATCH,
    )
    refuse(
        tampered(publication, contract.ATTEMPTS_TABLE, row=1, outcome=contract.DELIVERED),
        tmp_path,
        contract.COUNT_MISMATCH,
    )


def test_a_synthetic_year_field_holding_a_number_is_refused_at_the_gate(tmp_path: Path) -> None:
    """The set publishes no synthetic-year count: a number in the field, or a root count, is refused by name.

    Killed by: a gate that checks the root attribute only, or accepts any value in the field.
    """
    publication = build(incomplete_design())
    refuse(
        tampered(publication, contract.TARGETS_TABLE, synthetic_years=400),
        tmp_path,
        contract.SYNTHETIC_YEAR_COUNT_PUBLISHED,
    )
    refuse(
        tampered(publication, contract.TARGETS_TABLE, synthetic_years=0),
        tmp_path,
        contract.SYNTHETIC_YEAR_COUNT_PUBLISHED,
    )

    dataset = publication.dataset.copy(deep=False)
    dataset.attrs = {**dataset.attrs, "n_synthetic_years": np.int64(2)}
    refuse(replace(publication, dataset=dataset), tmp_path, contract.SYNTHETIC_YEAR_COUNT_PUBLISHED)


def test_an_emitted_event_carrying_the_waiver_is_refused_at_the_gate(tmp_path: Path) -> None:
    """An emitted event whose target took the apply_unscaled waiver fails the publication by name.

    Killed by: counting the waived event delivered and publishing it into the labelled projection.
    """
    parsed = config([target(realizations=1)])
    row = ledger_row(parsed.targets[0], 0)
    outcomes = {row["design_event_id"]: delivered(row["design_event_id"], waiver_applied=True)}

    refuse(build(design_of(parsed, (row,), outcomes)), tmp_path, contract.SYNTHESIS_WAIVER)


def test_a_target_read_set_record_naming_another_observed_dataset_is_refused_at_the_gate(tmp_path: Path) -> None:
    """Observed-dataset parentage is checked over the records the target read, not over its key columns.

    Killed by: a parentage check that compares the target row with the configuration.
    """
    design = incomplete_design()
    facts = design.targets[0]
    records = (replace(facts.records[0], observed_dataset_id="observed-B"), *facts.records[1:])

    refuse(
        build(replace(design, targets=(replace(facts, records=records),))), tmp_path, contract.OBSERVED_DATASET_MISMATCH
    )


def _rescaled_design(donor: contract.DonorProvenance | None, index_path: Path | None):
    parsed = config([target(temporal_structure=routes.OBSERVED_EVENT_RESCALING, donor_index=DONOR_INDEX)])
    configured = parsed.targets[0]
    rows = tuple(ledger_row(configured, index) for index in range(3))
    outcomes = {row["design_event_id"]: delivered(row["design_event_id"], donor=donor) for row in rows}
    return replace(design_of(parsed, rows, outcomes), donor_index=index_path)


def _index_file(tmp_path: Path) -> Path:
    path = tmp_path / "observed_donor_index.json"
    write_donor_index(
        path,
        DonorIndex(OBSERVED, "digest-1", (DonorEvent("ev-rain", ("rain",)), DonorEvent("ev-both", ("rain", "surge")))),
    )
    return path


GOOD_DONOR = contract.DonorProvenance(
    OBSERVED,
    "digest-1",
    (contract.DonorTrace("rain", "ev-rain", OBSERVED), contract.DonorTrace("ntr", "ev-both", OBSERVED)),
)


def test_the_donor_record_that_matches_the_index_is_published(tmp_path: Path) -> None:
    """Under observed_event_rescaling the matching record passes: the index is re-read from its file and agrees.

    Killed by: a donor check that refuses every rescaled target, or never reads the index file.
    """
    index = _index_file(tmp_path)
    destination = tmp_path / "out" / "catalog.nc"
    destination.parent.mkdir()

    publish(build(_rescaled_design(GOOD_DONOR, index)), destination, CONTAINER)

    assert read_table(destination, contract.TARGETS_TABLE).loc[0, "donor_index_reference"] == DONOR_INDEX


@pytest.mark.parametrize(
    ("donor", "name"),
    [
        (replace(GOOD_DONOR, index_digest="digest-2"), contract.DONOR_INDEX_DIGEST_MISMATCH),
        (
            replace(GOOD_DONOR, traces=(contract.DonorTrace("rain", "ev-missing", OBSERVED),)),
            contract.DONOR_EVENT_NOT_IN_INDEX,
        ),
        (
            replace(GOOD_DONOR, traces=(contract.DonorTrace("ntr", "ev-rain", OBSERVED),)),
            contract.DONOR_ROLE_MISMATCH,
        ),
    ],
    ids=["digest", "event-absent", "ntr-from-rain-only-donor"],
)
def test_each_deviation_of_the_donor_record_from_the_index_is_refused_by_name(
    tmp_path: Path, donor: contract.DonorProvenance, name: str
) -> None:
    """A digest other than the index read, a donor absent from it and an NTR trace from a rain-only donor are refused.

    Killed by: checking the observed dataset identifier alone, which is correct in all three cases.
    """
    out = tmp_path / "out"
    out.mkdir()
    index = _index_file(tmp_path)

    refuse(build(_rescaled_design(donor, index)), out, name)


def test_a_rescaled_target_with_no_donor_index_to_re_read_is_refused(tmp_path: Path) -> None:
    """A target that rescales observed donors needs the index the publisher re-reads; none is refused by name.

    Killed by: skipping the donor check when no index path is carried.
    """
    refuse(build(_rescaled_design(GOOD_DONOR, None)), tmp_path, contract.DONOR_INDEX_NOT_READ)


def test_the_target_and_attempt_keys_are_checked_by_the_gate(tmp_path: Path) -> None:
    """A repeated attempt key and an attempt of no target are refused by name before anything is written.

    Killed by: a gate that runs the series contract only.
    """
    publication = build(incomplete_design())
    repeated = pd.concat([publication.tables[contract.ATTEMPTS_TABLE]] * 2, ignore_index=True)

    refuse(
        replace(publication, tables={**publication.tables, contract.ATTEMPTS_TABLE: repeated}),
        tmp_path,
        contract.DUPLICATE_KEY,
    )
    refuse(
        tampered(publication, contract.ATTEMPTS_TABLE, target_id="elsewhere"), tmp_path, contract.DANGLING_FOREIGN_KEY
    )


def test_a_design_target_row_of_every_target_is_published_when_one_has_no_delivered_attempt(tmp_path: Path) -> None:
    """A set of one incomplete and one all-refused target publishes both rows and every attempt row.

    Killed by: omitting the rows of a target with no delivered attempt.
    """
    parsed = config([companion_target(), target(return_period=100.0)])
    rows, outcomes = three_attempts(parsed)
    second = parsed.targets[1]
    refused = tuple(ledger_row(second, index, REFUSED, ATTAINABILITY_VIOLATED) for index in range(3))
    design = contract.DesignStormSet((facts_of(parsed, 0), facts_of(parsed, 1)), (*rows, *refused), outcomes=outcomes)
    destination = tmp_path / "catalog.nc"

    publish_design_storm_catalog(design, Configuration(), RECORD, destination, CONTAINER, scenario_id="s1")

    targets = read_table(destination, contract.TARGETS_TABLE)
    assert targets["delivered"].tolist() == [1, 0] and targets["attempted"].tolist() == [3, 3]
    assert len(read_table(destination, contract.ATTEMPTS_TABLE)) == 6
