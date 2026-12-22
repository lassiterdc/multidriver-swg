"""Tests of the design-storm catalog contract: the three keyed tables, the outcome join, the counts and the refusals.

Class: NEW CAPABILITY. Each test states the plausible wrong implementation it is red under. The sets are built from real
sampling configurations (`config`, `target`), so the read sets, identities and counts under test are the sampler's own.
"""

from __future__ import annotations

import copy
import json
from collections.abc import Mapping
from dataclasses import replace
from typing import Any

import pytest

from multidriver_swg.monte_carlo_design_storms import catalog_contract as contract
from multidriver_swg.monte_carlo_design_storms import routes
from multidriver_swg.monte_carlo_design_storms.sampling_config import design_event_id, resolve_target_reads
from multidriver_swg.monte_carlo_design_storms.uncertainty import INTERVAL_SCOPE
from multidriver_swg.monte_carlo_design_storms.vectors import (
    ATTAINABILITY_VIOLATED,
    CONDITIONAL_DRAW_REFUSED,
    HANDED_ON,
    PLACEMENT_REFUSED,
    REFUSED,
)
from tests.monte_carlo_design_storms import DESIGN_COPULA, DONOR_INDEX, NTR, RAIN, TIMING_COPULA, VOLUME, config, target

OBSERVED = "observed-A"


def facts_of(parsed, index: int = 0, *, dataset: str = OBSERVED, **fields: Any) -> contract.TargetFacts:
    """The facts of target `index` of `parsed`: its resolved read set and one record per read, bound to `dataset`."""
    configured = parsed.targets[index]
    reads = resolve_target_reads(parsed)[configured.target_id]
    records = tuple(contract.ReadRecord(read.kind, read.identifier, dataset) for read in reads.all())
    if any(read.kind == routes.OCCURRENCE_RECORD for read in reads.all()):
        fields.setdefault("event_rate", 4.0)
        fields.setdefault("occurrence_year_count", 40.0)
    return contract.TargetFacts(configured, reads, records, **fields)


def ledger_row(configured, index: int, outcome: str = HANDED_ON, reason: str | None = None) -> dict[str, Any]:
    """The terminal ledger row of attempt `index`: placed values, with the typed values of the refusal reason."""
    placed = reason != PLACEMENT_REFUSED
    drawn = reason not in (PLACEMENT_REFUSED, CONDITIONAL_DRAW_REFUSED)
    return {
        "design_event_id": design_event_id(configured, index),
        "target_id": configured.target_id,
        "attempt_index": index,
        "outcome": outcome,
        "reason": reason,
        "target_values": dict.fromkeys(configured.statistics, 10.0 + index if placed else contract.NOT_PLACED),
        "companion_values": dict.fromkeys(configured.companions, 1.0 if drawn else contract.NOT_DRAWN),
    }


def delivered(event_id: str, **fields: Any) -> contract.SynthesisOutcome:
    return contract.SynthesisOutcome(
        event_id, contract.DELIVERED, None, f"evaluation-{event_id}", f"forcing-{event_id}", **fields
    )


def rejected(event_id: str, reason: str = "peak_not_attained") -> contract.SynthesisOutcome:
    return contract.SynthesisOutcome(event_id, contract.REJECTED, reason, f"evaluation-{event_id}")


def three_attempts(parsed):
    """T-9's target: one delivered attempt, one refused `attainability_violated` and one `conditional_draw_refused`."""
    configured = parsed.targets[0]
    rows = (
        ledger_row(configured, 0),
        ledger_row(configured, 1, REFUSED, ATTAINABILITY_VIOLATED),
        ledger_row(configured, 2, REFUSED, CONDITIONAL_DRAW_REFUSED),
    )
    return rows, {rows[0]["design_event_id"]: delivered(rows[0]["design_event_id"])}


def companion_target(**fields: Any):
    return target(companions=[VOLUME], copula=DESIGN_COPULA, **fields)


def design_of(parsed, rows=(), outcomes=None, **fields: Any) -> contract.DesignStormSet:
    return contract.DesignStormSet(
        tuple(facts_of(parsed, index) for index in range(len(parsed.targets))),
        tuple(rows),
        outcomes=outcomes or {},
        **fields,
    )


def verify(design: contract.DesignStormSet, tables=None, attributes: Mapping[str, Any] | None = None) -> None:
    """Run every contract check that reads the tables, against `tables` (the joined ones when omitted)."""
    tables = contract.build_tables(design) if tables is None else tables
    contract.check_keys(tables)
    contract.check_counts(design, tables)
    contract.check_parentage(design, tables)
    contract.check_policy(design, tables, attributes or {})


def test_the_four_counts_of_one_delivered_and_two_refused_attempts_publish_three_two_zero_one_and_incomplete() -> None:
    """Attempted 3, refused 2, rejected 0 and delivered 1: the target is incomplete and projects no labelled attempt.

    Killed by: counting only handed-on attempts as attempted, or counting a refusal as rejected.
    """
    parsed = config([companion_target()])
    rows, outcomes = three_attempts(parsed)
    design = design_of(parsed, rows, outcomes)

    tables = contract.build_tables(design)

    row = tables[contract.TARGETS_TABLE][0]
    assert [row[column] for column in contract.COUNT_COLUMNS] == [3, 2, 0, 1]
    assert row["completeness"] == contract.INCOMPLETE
    assert [(a["outcome"], a["reason"]) for a in tables[contract.ATTEMPTS_TABLE]] == [
        (contract.DELIVERED, None),
        (REFUSED, ATTAINABILITY_VIOLATED),
        (REFUSED, CONDITIONAL_DRAW_REFUSED),
    ]
    assert contract.labelled_projection(tables) == []
    verify(design, tables)


def test_a_target_whose_three_attempts_are_all_delivered_is_complete_and_labelled_with_its_return_period() -> None:
    """Delivered equal to attempted makes the target complete, and only then do its attempts carry the return period.

    Killed by: a completeness flag that is true for any delivered attempt, or a projection that joins attempts to every target.
    """
    parsed = config([target()])
    configured = parsed.targets[0]
    rows = tuple(ledger_row(configured, index) for index in range(3))
    design = design_of(parsed, rows, {row["design_event_id"]: delivered(row["design_event_id"]) for row in rows})

    tables = contract.build_tables(design)
    projected = contract.labelled_projection(tables)

    assert tables[contract.TARGETS_TABLE][0]["completeness"] == contract.COMPLETE
    assert {row["design_event_id"] for row in projected} == {row["design_event_id"] for row in rows}
    assert {row["return_period"] for row in projected} == {50.0}
    verify(design, tables)


def test_a_rejected_attempt_makes_the_target_incomplete_and_counts_rejected_not_refused() -> None:
    """A handed-on attempt that synthesis rejects is counted rejected, so delivered stays below attempted.

    Killed by: treating a synthesis rejection as a sampler refusal, or as delivered.
    """
    parsed = config([target()])
    configured = parsed.targets[0]
    rows = tuple(ledger_row(configured, index) for index in range(3))
    ids = [row["design_event_id"] for row in rows]
    design = design_of(parsed, rows, {ids[0]: delivered(ids[0]), ids[1]: delivered(ids[1]), ids[2]: rejected(ids[2])})

    tables = contract.build_tables(design)

    row = tables[contract.TARGETS_TABLE][0]
    assert [row[column] for column in contract.COUNT_COLUMNS] == [3, 0, 1, 2]
    assert row["completeness"] == contract.INCOMPLETE
    assert contract.labelled_projection(tables) == []


def test_a_handed_on_attempt_without_an_outcome_and_a_refused_attempt_with_one_are_refused_links() -> None:
    """A missing or contradictory link is refused by name, never counted.

    Killed by: defaulting a handed-on attempt with no outcome to delivered or to rejected.
    """
    parsed = config([target()])
    configured = parsed.targets[0]
    handed = ledger_row(configured, 0)
    refused = ledger_row(configured, 1, REFUSED, ATTAINABILITY_VIOLATED)

    with pytest.raises(contract.CatalogContractError, match=contract.MISSING_SYNTHESIS_OUTCOME):
        contract.build_tables(design_of(parsed, (handed,), {}))
    outcomes = {refused["design_event_id"]: delivered(refused["design_event_id"])}
    with pytest.raises(contract.CatalogContractError, match=contract.CONTRADICTORY_LINK):
        contract.build_tables(design_of(parsed, (refused,), outcomes))


def test_two_configured_targets_sharing_a_target_id_are_refused_and_two_sharing_a_magnitude_key_keep_two_rows() -> None:
    """Targets that differ only in temporal structure share a magnitude key and have two rows; a repeated target id is refused.

    Killed by: keying the target table on `magnitude_key`.
    """
    parsed = config([target(), target(temporal_structure=routes.OBSERVED_EVENT_RESCALING, donor_index=DONOR_INDEX)])

    rows = contract.build_tables(design_of(parsed))[contract.TARGETS_TABLE]

    assert len(rows) == 2 and len({row["target_id"] for row in rows}) == 2
    assert len({row["magnitude_key"] for row in rows}) == 1
    duplicate = contract.DesignStormSet((facts_of(parsed, 0), facts_of(parsed, 0)), ())
    with pytest.raises(contract.CatalogContractError, match=contract.DUPLICATE_KEY):
        contract.build_tables(duplicate)


def test_key_uniqueness_and_foreign_keys_are_refused_by_name() -> None:
    """A repeated attempt key, an attempt row of no target and a null target id are each refused.

    Killed by: a key check that reads only the target table, or accepts a null foreign key.
    """
    parsed = config([companion_target()])
    rows, outcomes = three_attempts(parsed)
    tables = contract.build_tables(design_of(parsed, rows, outcomes))

    repeated = copy.deepcopy(tables)
    repeated[contract.ATTEMPTS_TABLE].append(dict(repeated[contract.ATTEMPTS_TABLE][0]))
    dangling = copy.deepcopy(tables)
    dangling[contract.ATTEMPTS_TABLE][1]["target_id"] = "no-such-target"
    null = copy.deepcopy(tables)
    null[contract.ATTEMPTS_TABLE][2]["target_id"] = None

    with pytest.raises(contract.CatalogContractError, match=contract.DUPLICATE_KEY):
        contract.check_keys(repeated)
    for broken in (dangling, null):
        with pytest.raises(contract.CatalogContractError, match=contract.DANGLING_FOREIGN_KEY):
            contract.check_keys(broken)


def test_a_published_count_or_outcome_that_differs_from_the_ledger_is_refused() -> None:
    """The counts are rebuilt from the ledger, so a table that states others, or drops an attempt row, is refused.

    Killed by: checks that compare the target table with the attempt table only.
    """
    parsed = config([companion_target()])
    rows, outcomes = three_attempts(parsed)
    design = design_of(parsed, rows, outcomes)
    tables = contract.build_tables(design)

    inflated = copy.deepcopy(tables)
    inflated[contract.TARGETS_TABLE][0]["delivered"] = 3
    flagged = copy.deepcopy(tables)
    flagged[contract.TARGETS_TABLE][0]["completeness"] = contract.COMPLETE
    relabelled = copy.deepcopy(tables)
    relabelled[contract.ATTEMPTS_TABLE][1]["outcome"] = contract.DELIVERED
    dropped = copy.deepcopy(tables)
    del dropped[contract.ATTEMPTS_TABLE][2]
    short = design_of(parsed, rows[:2], outcomes)

    with pytest.raises(contract.CatalogContractError, match=contract.COUNT_MISMATCH):
        contract.check_counts(design, inflated)
    with pytest.raises(contract.CatalogContractError, match=contract.COMPLETENESS_MISMATCH):
        contract.check_counts(design, flagged)
    with pytest.raises(contract.CatalogContractError, match=contract.COUNT_MISMATCH):
        contract.check_counts(design, relabelled)
    with pytest.raises(contract.CatalogContractError, match=contract.ATTEMPT_ROWS_DIFFER_FROM_LEDGER):
        contract.check_counts(design, dropped)
    with pytest.raises(contract.CatalogContractError, match=contract.COUNT_MISMATCH):
        contract.check_counts(short, contract.build_tables(short))


def test_a_target_with_no_delivered_attempt_keeps_its_row_and_every_attempt_row_and_is_never_labelled() -> None:
    """A target whose attempts are all refused is published, incomplete, and enters no labelled projection.

    Killed by: dropping a target row that has no delivered attempt.
    """
    parsed = config([target()])
    configured = parsed.targets[0]
    rows = tuple(ledger_row(configured, index, REFUSED, ATTAINABILITY_VIOLATED) for index in range(3))
    design = design_of(parsed, rows)

    tables = contract.build_tables(design)

    row = tables[contract.TARGETS_TABLE][0]
    assert [row[column] for column in contract.COUNT_COLUMNS] == [3, 3, 0, 0]
    assert len(tables[contract.ATTEMPTS_TABLE]) == 3
    assert contract.labelled_projection(tables) == []
    verify(design, tables)


def test_a_typed_value_is_never_a_number_and_a_number_is_never_typed() -> None:
    """`not_drawn` and `not_placed` mark only values a refused attempt never held, each only in its own role.

    Killed by: accepting `not_drawn` on a target coordinate, a typed value on a delivered attempt or a text number.
    """
    parsed = config([companion_target()])
    rows, outcomes = three_attempts(parsed)
    design = design_of(parsed, rows, outcomes)
    tables = contract.build_tables(design)
    verify(design, tables)

    def altered(position: int, role: str, value: object) -> dict[str, list[dict[str, Any]]]:
        broken = copy.deepcopy(tables)
        row = broken[contract.ATTEMPTS_TABLE][position]
        entries = json.loads(row["values"])
        next(entry for entry in entries if entry["role"] == role)["drawn"] = value
        row["values"] = json.dumps(entries)
        return broken

    for broken in (
        altered(2, "target", contract.NOT_DRAWN),
        altered(0, "companion", contract.NOT_DRAWN),
        altered(1, "target", "11.0"),
    ):
        with pytest.raises(contract.CatalogContractError, match=contract.TYPED_VALUE_MISUSED):
            contract.check_keys(broken)


def _modal_entry(configured, **fields: Any) -> dict[str, Any]:
    return {
        "design_event_id": "de_modal",
        "target_id": configured.target_id,
        "product_kind": routes.MOST_LIKELY_DESIGN_STORM,
        "outcome": HANDED_ON,
        "reason": None,
        "vector": {"values": {RAIN: 40.0, NTR: 0.5}},
        **fields,
    }


def test_a_target_that_selects_only_the_modal_product_has_not_applicable_counts_and_an_attempt_row_refuses_it() -> None:
    """With no Monte Carlo sample requested, the four counts, the request and completeness are `not_applicable`.

    Killed by: publishing zero counts (a complete-looking target of nothing) or accepting an attempt row for the target.
    """
    parsed = config([target(design_products=[routes.MOST_LIKELY_DESIGN_STORM], realizations=0)])
    configured = parsed.targets[0]
    entry = _modal_entry(configured)
    design = design_of(parsed, (), {"de_modal": delivered("de_modal")}, modal=(entry,))

    tables = contract.build_tables(design)

    row = tables[contract.TARGETS_TABLE][0]
    assert [row[column] for column in (*contract.COUNT_COLUMNS, "requested")] == [None] * 5
    assert row["completeness"] == contract.NOT_APPLICABLE
    assert tables[contract.ATTEMPTS_TABLE] == []
    assert tables[contract.MODAL_TABLE][0]["outcome"] == contract.DELIVERED
    assert tables[contract.MODAL_TABLE][0]["forcing_ref"] == "forcing-de_modal"
    verify(design, tables)

    stray = ledger_row(configured, 0, REFUSED, ATTAINABILITY_VIOLATED)
    with pytest.raises(contract.CatalogContractError, match=contract.ATTEMPT_ON_UNSAMPLED_TARGET):
        contract.check_counts(
            replace(design, attempts=(stray,)),
            {
                **tables,
                contract.ATTEMPTS_TABLE: [
                    {"design_event_id": stray["design_event_id"], "target_id": configured.target_id}
                ],
            },
        )


def test_a_refused_modal_product_has_no_outcome_and_a_handed_on_one_needs_exactly_one() -> None:
    """The modal table is checked against its hand-off entries independently of the four counts.

    Killed by: counting modal rows as attempts, or letting a refused vector resolve forcing.
    """
    parsed = config([target(design_products=[routes.MOST_LIKELY_DESIGN_STORM], realizations=0)])
    configured = parsed.targets[0]
    refused = _modal_entry(configured, outcome=REFUSED, reason="modal_point_refused", vector=None)
    design = design_of(parsed, modal=(refused,))
    tables = contract.build_tables(design)
    verify(design, tables)
    assert tables[contract.MODAL_TABLE][0]["forcing_ref"] is None

    with pytest.raises(contract.CatalogContractError, match=contract.CONTRADICTORY_LINK):
        contract.build_tables(design_of(parsed, outcomes={"de_modal": delivered("de_modal")}, modal=(refused,)))
    with pytest.raises(contract.CatalogContractError, match=contract.MISSING_SYNTHESIS_OUTCOME):
        contract.build_tables(design_of(parsed, modal=(_modal_entry(configured),)))
    unpublished = copy.deepcopy(tables)
    unpublished[contract.MODAL_TABLE] = []
    with pytest.raises(contract.CatalogContractError, match=contract.MODAL_HANDOFF_MISMATCH):
        contract.check_counts(design, unpublished)


def test_a_synthetic_year_field_holding_a_number_is_refused_and_the_typed_value_is_accepted() -> None:
    """The set publishes no synthetic-year count: a number (even zero) or a root count is refused by name.

    Killed by: a check that accepts any non-null value, or one that reads only the root attribute.
    """
    parsed = config([target()])
    design = design_of(parsed)
    tables = contract.build_tables(design)
    assert tables[contract.TARGETS_TABLE][0]["synthetic_years"] == contract.SYNTHETIC_YEARS_NOT_APPLICABLE
    contract.check_policy(design, tables, {})

    for value in (0, 400, "400", ""):
        broken = copy.deepcopy(tables)
        broken[contract.TARGETS_TABLE][0]["synthetic_years"] = value
        with pytest.raises(contract.CatalogContractError, match=contract.SYNTHETIC_YEAR_COUNT_PUBLISHED):
            contract.check_policy(design, broken, {})
    with pytest.raises(contract.CatalogContractError, match=contract.SYNTHETIC_YEAR_COUNT_PUBLISHED):
        contract.check_policy(design, tables, {"n_synthetic_years": 400})


def test_an_emitted_event_carrying_the_waiver_is_refused_and_a_rejection_before_emission_is_not() -> None:
    """An emitted event whose target took `apply_unscaled` fails the publication; a rejected one has no forcing and passes.

    Killed by: counting a waived event delivered, or refusing the rejection that the waiver ruling requires.
    """
    parsed = config([target()])
    row = ledger_row(parsed.targets[0], 0)
    event_id = row["design_event_id"]

    waived = design_of(parsed, (row,), {event_id: delivered(event_id, waiver_applied=True)})
    with pytest.raises(contract.CatalogContractError, match=contract.SYNTHESIS_WAIVER):
        contract.check_policy(waived, contract.build_tables(waived), {})
    before_emission = design_of(parsed, (row,), {event_id: rejected(event_id, "ntr_target_would_take_waiver")})
    contract.check_policy(before_emission, contract.build_tables(before_emission), {})


def test_an_interval_must_name_its_scope() -> None:
    """A row that states an interval whose scope is absent or another name is refused; the configured scope passes.

    Killed by: publishing the interval bounds without the scope the level interval is read under.
    """
    parsed = config([target()])
    interval = {"scope": INTERVAL_SCOPE, "state": "published", "low": [10.0], "high": [12.0]}
    design = contract.DesignStormSet((facts_of(parsed, 0, interval=interval),), ())
    tables = contract.build_tables(design)
    assert tables[contract.TARGETS_TABLE][0]["interval_scope"] == INTERVAL_SCOPE
    contract.check_policy(design, tables, {})

    for scope in (None, "return_period_of_vector"):
        broken = copy.deepcopy(tables)
        broken[contract.TARGETS_TABLE][0]["interval_scope"] = scope
        with pytest.raises(contract.CatalogContractError, match=contract.INTERVAL_SCOPE_MISSING):
            contract.check_policy(design, broken, {})


def test_a_target_read_set_record_bound_to_another_observed_dataset_is_refused_by_name() -> None:
    """Every record of the resolved read set must name the target row's observed dataset, the timing copula included.

    Killed by: checking only the marginal fits, or comparing against the configuration instead of the records read.
    """
    parsed = config([target(temporal_structure=routes.TIMING_COPULA, timing_copula_identifier=TIMING_COPULA)])
    good = facts_of(parsed)
    swapped = tuple(
        replace(record, observed_dataset_id="observed-B" if record.kind == routes.TIMING_COPULA_READ else OBSERVED)
        for record in good.records
    )
    unbound = tuple(replace(record, observed_dataset_id=None) for record in good.records)
    contract.check_parentage(
        contract.DesignStormSet((good,), ()), contract.build_tables(contract.DesignStormSet((good,), ()))
    )

    for records in (swapped, unbound):
        design = contract.DesignStormSet((replace(good, records=records),), ())
        with pytest.raises(contract.CatalogContractError, match=contract.OBSERVED_DATASET_MISMATCH):
            contract.check_parentage(design, contract.build_tables(design))


def test_a_read_the_publisher_never_re_read_is_refused_and_a_record_outside_the_read_set_is_ignored() -> None:
    """Each record in the resolved read set is required; one the target did not read is neither required nor checked.

    Killed by: requiring a copula of a no-companion univariate target, or skipping a read set record that was not re-read.
    """
    univariate = facts_of(config([target(routes.MCDS_U)]))
    stray = contract.ReadRecord(routes.DESIGN_STORM_COPULA, "some-copula", "observed-B")
    design = contract.DesignStormSet((replace(univariate, records=(*univariate.records, stray)),), ())
    tables = contract.build_tables(design)
    row = tables[contract.TARGETS_TABLE][0]
    assert (row["copula_reference"], row["occurrence_reference"]) == (None, None)
    contract.check_parentage(design, tables)

    first = contract.DesignStormSet((replace(univariate, records=(stray, *univariate.records)),), ())
    tables = contract.build_tables(first)
    assert tables[contract.TARGETS_TABLE][0]["observed_dataset"] == OBSERVED
    contract.check_parentage(first, tables)

    joint = facts_of(config([target()]))
    design = contract.DesignStormSet((replace(joint, records=joint.records[:-1]),), ())
    with pytest.raises(contract.CatalogContractError, match=contract.MISSING_READ_RECORD):
        contract.check_parentage(design, contract.build_tables(design))


def test_a_target_that_read_an_occurrence_record_must_publish_it_with_its_rate_and_year_count() -> None:
    """A fitted-level joint target publishes its occurrence reference; withholding it, or its rate, is refused.

    Killed by: a reference check that accepts null where the read set names a record.
    """
    design = design_of(config([target()]))
    tables = contract.build_tables(design)
    assert tables[contract.TARGETS_TABLE][0]["occurrence_reference"] == "occurrence-record"
    contract.check_parentage(design, tables)

    for column in ("occurrence_reference", "event_rate", "copula_reference"):
        broken = copy.deepcopy(tables)
        broken[contract.TARGETS_TABLE][0][column] = None
        with pytest.raises(contract.CatalogContractError, match=contract.REFERENCE_MISMATCH):
            contract.check_parentage(design, broken)


def _rescaled(parsed, donor: contract.DonorProvenance | None) -> contract.DesignStormSet:
    row = ledger_row(parsed.targets[0], 0)
    event_id = row["design_event_id"]
    return design_of(parsed, (row,), {event_id: delivered(event_id, donor=donor)})


INDEX = contract.DonorIndexView("observed-A", "digest-1", {"ev-rain": ("rain",), "ev-both": ("rain", "surge")})
GOOD_DONOR = contract.DonorProvenance(
    "observed-A",
    "digest-1",
    (contract.DonorTrace("rain", "ev-rain", "observed-A"), contract.DonorTrace("ntr", "ev-both", "observed-A")),
)


def test_donor_provenance_accepts_the_record_that_matches_the_index_and_refuses_each_deviation_by_name() -> None:
    """The index digest, the donor event identifier and the role an NTR trace is claimed for are each checked by name.

    Killed by: checking the dataset identifier alone, so an NTR trace from a rain-only donor passes.
    """
    parsed = config([target(temporal_structure=routes.OBSERVED_EVENT_RESCALING, donor_index=DONOR_INDEX)])
    contract.check_donor_provenance(_rescaled(parsed, GOOD_DONOR), INDEX)

    cases = {
        contract.DONOR_INDEX_DIGEST_MISMATCH: contract.DonorProvenance("observed-A", "digest-2", GOOD_DONOR.traces),
        contract.DONOR_INDEX_IDENTIFIER_MISMATCH: contract.DonorProvenance("observed-B", "digest-1", GOOD_DONOR.traces),
        contract.DONOR_EVENT_NOT_IN_INDEX: contract.DonorProvenance(
            "observed-A", "digest-1", (contract.DonorTrace("rain", "ev-unknown", "observed-A"),)
        ),
        contract.DONOR_ROLE_MISMATCH: contract.DonorProvenance(
            "observed-A", "digest-1", (contract.DonorTrace("ntr", "ev-rain", "observed-A"),)
        ),
        contract.DONOR_DATASET_MISMATCH: contract.DonorProvenance(
            "observed-A", "digest-1", (contract.DonorTrace("rain", "ev-rain", "observed-B"),)
        ),
        contract.DONOR_PROVENANCE_MISSING: None,
    }
    for name, donor in cases.items():
        with pytest.raises(contract.CatalogContractError, match=name):
            contract.check_donor_provenance(_rescaled(parsed, donor), INDEX)
    with pytest.raises(contract.CatalogContractError, match=contract.DONOR_INDEX_NOT_READ):
        contract.check_donor_provenance(_rescaled(parsed, GOOD_DONOR), None)


def test_donor_provenance_is_checked_only_under_observed_event_rescaling() -> None:
    """A target on another temporal structure needs no donor record and no index.

    Killed by: requiring a donor index of every design-storm target.
    """
    contract.check_donor_provenance(_rescaled(config([target()]), None), None)
