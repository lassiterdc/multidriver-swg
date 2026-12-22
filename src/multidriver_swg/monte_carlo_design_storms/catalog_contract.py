"""The design-storm catalog's three keyed tables, their keys, the outcome join and the reconciliation checks.

This system DEFINES the catalog's content and `boundary_condition_output` publishes it: the contract lives here
and the publisher's gate checks call it. The module holds plain rows (dicts) and no data-frame library, so it declares
no third-party import beyond the package's own.

THE THREE TABLES. `design_storm_targets` has one row per configured target, keyed by `target_id`, carrying the
target-wide facts once: the configured return period, the statistic identities, the fit, copula, occurrence, timing
copula and donor-index references, the event rate and occurrence year count, the observed dataset the target's read
records are bound to, the four counts and the completeness flag. `design_storm_attempts` has one row per drawn design
event, keyed by `design_event_id`, with a non-null `target_id`, the statistic values by identity (a number, the typed
value `not_placed` for a target coordinate never placed, or `not_drawn` for a companion never drawn), the outcome
(`refused`, `rejected` or `delivered`) and its reason. `modal_products` has one row per target that selects the most
likely design storm, keyed by `target_id`, carrying its own `design_event_id`, the modal vector and its outcome.

THE JOIN. `build_tables` joins the attempt ledger's terminal rows to the synthesis outcomes: a refused attempt keeps the
sampler's reason, a handed-on attempt takes its single synthesis outcome (`delivered` or `rejected`), and a handed-on
attempt with no outcome, or a refused attempt with one, is a refused link.

THE CHECKS. Each `check_*` function re-derives its facts from the ledger and the joined outcomes rather than from the
published tables, and compares: key uniqueness and foreign keys, the four counts and the completeness flag, the
observed-dataset parentage of every record a target's resolved read set names, the donor provenance under
`observed_event_rescaling`, and the waiver, synthetic-year and interval-scope refusals. A refusal is a
`CatalogContractError` whose `name` states which contract the publication broke.

THE LABELLED PROJECTION. `labelled_projection` is the one place a return period is attached to an attempt: it joins the
delivered attempts of COMPLETE targets to their target's return period, and a target with a refused, rejected or missing
attempt is incomplete and contributes none.
"""

from __future__ import annotations

import json
import math
from collections import Counter
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from typing import Any

from multidriver_swg.monte_carlo_design_storms import routes
from multidriver_swg.monte_carlo_design_storms.sampling_config import TargetConfig, TargetReads
from multidriver_swg.monte_carlo_design_storms.uncertainty import INTERVAL_SCOPE, JointLevelInterval, LevelInterval
from multidriver_swg.monte_carlo_design_storms.vectors import HANDED_ON, REFUSED

TARGETS_TABLE = "design_storm_targets"
ATTEMPTS_TABLE = "design_storm_attempts"
MODAL_TABLE = "modal_products"
TARGET_KEY = "target_id"
ATTEMPT_KEY = "design_event_id"
MODAL_KEY = "target_id"
TABLE_KEYS: Mapping[str, str] = {TARGETS_TABLE: TARGET_KEY, ATTEMPTS_TABLE: ATTEMPT_KEY, MODAL_TABLE: MODAL_KEY}
FOREIGN_KEYS: tuple[tuple[str, str, str], ...] = (
    (ATTEMPTS_TABLE, "target_id", TARGETS_TABLE),
    (MODAL_TABLE, "target_id", TARGETS_TABLE),
)

DELIVERED = "delivered"
REJECTED = "rejected"
OUTCOMES = (REFUSED, REJECTED, DELIVERED)
COMPLETE = "complete"
INCOMPLETE = "incomplete"
NOT_APPLICABLE = "not_applicable"
SYNTHETIC_YEARS_NOT_APPLICABLE = "not applicable"
NOT_PLACED = "not_placed"
NOT_DRAWN = "not_drawn"
TARGET_ROLE = "target"
COMPANION_ROLE = "companion"
COUNT_COLUMNS = ("attempted", "refused", "rejected", "delivered")

RAIN_TRACE = "rain"
NTR_TRACE = "ntr"
# The index role each trace role a synthesis record claims must find in the donor index.
TRACE_INDEX_ROLE: Mapping[str, str] = {RAIN_TRACE: "rain", NTR_TRACE: "surge"}

TARGET_COLUMNS = (
    "target_id",
    "magnitude_key",
    "formulation",
    "return_period",
    "return_period_scale",
    "target_definition",
    "placement_route",
    "coordinate_scope",
    "temporal_structure",
    "statistics",
    "companions",
    "fits",
    "copula_reference",
    "occurrence_reference",
    "timing_copula_reference",
    "donor_index_reference",
    "event_rate",
    "occurrence_year_count",
    "observed_dataset",
    "design_products",
    "requested",
    *COUNT_COLUMNS,
    "completeness",
    "synthetic_years",
    "interval",
    "interval_scope",
)
ATTEMPT_COLUMNS = (
    "design_event_id",
    "target_id",
    "attempt_index",
    "outcome",
    "reason",
    "values",
    "interval",
    "interval_scope",
    "evaluation_ref",
    "forcing_ref",
)
MODAL_COLUMNS = (
    "target_id",
    "design_event_id",
    "product_kind",
    "outcome",
    "reason",
    "vector",
    "evaluation_ref",
    "forcing_ref",
)
COLUMNS: Mapping[str, tuple[str, ...]] = {
    TARGETS_TABLE: TARGET_COLUMNS,
    ATTEMPTS_TABLE: ATTEMPT_COLUMNS,
    MODAL_TABLE: MODAL_COLUMNS,
}
FLOAT_COLUMNS = frozenset({"return_period", "event_rate", "occurrence_year_count", "requested", *COUNT_COLUMNS})
INTEGER_COLUMNS = frozenset({"attempt_index"})
# The text columns that may be missing: a reference the target did not read, an attempt with no reason or reference.
NULLABLE_COLUMNS = (
    "placement_route",
    "copula_reference",
    "occurrence_reference",
    "timing_copula_reference",
    "donor_index_reference",
    "interval",
    "interval_scope",
    "reason",
    "evaluation_ref",
    "forcing_ref",
    "vector",
)

# Refusal names: each states which contract a publication broke.
DUPLICATE_KEY = "duplicate_key"
DANGLING_FOREIGN_KEY = "dangling_foreign_key"
MISSING_TARGET_ROW = "missing_target_row"
TYPED_VALUE_MISUSED = "typed_value_misused"
COUNT_MISMATCH = "count_mismatch"
COMPLETENESS_MISMATCH = "completeness_mismatch"
ATTEMPT_ROWS_DIFFER_FROM_LEDGER = "attempt_rows_differ_from_ledger"
ATTEMPT_ON_UNSAMPLED_TARGET = "attempt_on_unsampled_target"
MISSING_SYNTHESIS_OUTCOME = "missing_synthesis_outcome"
CONTRADICTORY_LINK = "contradictory_link"
MODAL_HANDOFF_MISMATCH = "modal_handoff_mismatch"
REFERENCE_MISMATCH = "reference_mismatch"
MISSING_READ_RECORD = "missing_read_record"
OBSERVED_DATASET_MISMATCH = "observed_dataset_mismatch"
DONOR_INDEX_NOT_READ = "donor_index_not_read"
DONOR_PROVENANCE_MISSING = "donor_provenance_missing"
DONOR_INDEX_IDENTIFIER_MISMATCH = "donor_index_identifier_mismatch"
DONOR_INDEX_DIGEST_MISMATCH = "donor_index_digest_mismatch"
DONOR_EVENT_NOT_IN_INDEX = "donor_event_not_in_index"
DONOR_ROLE_MISMATCH = "donor_role_mismatch"
DONOR_DATASET_MISMATCH = "donor_dataset_mismatch"
SYNTHESIS_WAIVER = "synthesis_waiver"
SYNTHETIC_YEAR_COUNT_PUBLISHED = "synthetic_year_count_published"
INTERVAL_SCOPE_MISSING = "interval_scope_missing"
LABELLED_PROJECTION_MISMATCH = "labelled_projection_mismatch"


class CatalogContractError(ValueError):
    """A catalog that breaks its contract; `name` states which and `detail` what was found."""

    def __init__(self, name: str, detail: str) -> None:
        self.name = name
        self.detail = detail
        super().__init__(f"{name}: {detail}")


# ---------------------------------------------------------------------------------------------------------------
# The inputs the publisher holds beside the ledger: what each target read, and what synthesis did with each event.
# ---------------------------------------------------------------------------------------------------------------


@dataclass(frozen=True)
class ReadRecord:
    """One record a target read, as re-read by the publisher: its kind and identifier and the observed dataset it is bound to."""

    kind: str
    identifier: str
    observed_dataset_id: str | None


@dataclass(frozen=True)
class TargetFacts:
    """A configured target with its resolved read set, the records the publisher re-read for it and the facts it states.

    `records` are the records re-read for the target; those outside its resolved read set are neither required nor checked.
    `event_rate`, `occurrence_year_count` and `fit_record_years` are the facts of the records the target read, and
    `interval` is the level interval of a univariate target, as a mapping that names its `scope`.
    """

    target: TargetConfig
    reads: TargetReads
    records: tuple[ReadRecord, ...]
    event_rate: float | None = None
    occurrence_year_count: float | None = None
    fit_record_years: Mapping[str, int] = field(default_factory=dict)
    units: Mapping[str, str] = field(default_factory=dict)
    interval: Mapping[str, Any] | None = None


@dataclass(frozen=True)
class DonorTrace:
    """One trace of a synthesised event: the role it fills, the donor event it came from and that donor's observed dataset."""

    role: str
    donor_event_id: str
    observed_dataset_id: str


@dataclass(frozen=True)
class DonorProvenance:
    """What synthesis recorded under `observed_event_rescaling`: the index identifier and digest it read and each trace."""

    index_id: str
    index_digest: str
    traces: tuple[DonorTrace, ...]


@dataclass(frozen=True)
class SynthesisOutcome:
    """What synthesis did with one handed-on event: `delivered` or `rejected`, with its references and any waiver.

    `forcing_ref` is present only for an emitted (delivered) event and `waiver_applied` states that the emitted event's
    target took the `apply_unscaled` waiver. `realized` maps a statistic to its `(realized value, residual)`.
    """

    design_event_id: str
    outcome: str
    reason: str | None = None
    evaluation_ref: str | None = None
    forcing_ref: str | None = None
    waiver_applied: bool = False
    realized: Mapping[str, tuple[float, float]] = field(default_factory=dict)
    donor: DonorProvenance | None = None


@dataclass(frozen=True)
class DonorIndexView:
    """The observed donor index as the publisher re-read it: dataset identifier, digest and each event's roles."""

    identifier: str
    digest: str
    roles: Mapping[str, tuple[str, ...]]


@dataclass(frozen=True)
class DesignStormSet:
    """Everything the publisher joins: the targets, the two ledgers' rows and the synthesis outcomes by design event.

    `attempts` and `modal` are the rows of the attempt ledger and the modal ledger. `outcomes` holds one outcome per
    handed-on event, attempt or modal. `attempt_intervals` maps a design event to its level interval record.
    `donor_index` is the path of `observed_donor_index.json` the publisher re-reads.
    """

    targets: tuple[TargetFacts, ...]
    attempts: tuple[Mapping[str, Any], ...]
    modal: tuple[Mapping[str, Any], ...] = ()
    outcomes: Mapping[str, SynthesisOutcome] = field(default_factory=dict)
    attempt_intervals: Mapping[str, Mapping[str, Any]] = field(default_factory=dict)
    donor_index: Any = None

    def facts(self, target_id: str) -> TargetFacts:
        """The facts of the target `target_id`."""
        for facts in self.targets:
            if facts.target.target_id == target_id:
                return facts
        raise CatalogContractError(DANGLING_FOREIGN_KEY, f"no configured target has target_id {target_id!r}")


def interval_record(interval: LevelInterval | JointLevelInterval) -> dict[str, Any]:
    """A level interval as the plain record a table row carries; its `scope` is always named."""
    joint = interval if isinstance(interval, JointLevelInterval) else None
    level = joint.interval if joint is not None else interval
    record: dict[str, Any] = {
        "scope": level.scope,
        "statistics": list(level.statistics),
        "return_period": level.return_period,
        "state": level.state,
        "low": None if level.low is None else list(level.low),
        "high": None if level.high is None else list(level.high),
        "level": level.level,
        "valid": level.valid,
        "invalid": level.invalid,
        "min_valid_share": level.min_valid_share,
    }
    if joint is not None:
        record.update(
            kind=joint.kind,
            plan_version=joint.plan_version,
            plan_scope=joint.plan_scope,
            rate_label=joint.rate_label,
            point_p_star=joint.point_p_star,
        )
    return record


# ---------------------------------------------------------------------------------------------------------------
# The outcome join and the four counts.
# ---------------------------------------------------------------------------------------------------------------


@dataclass(frozen=True)
class JoinedOutcome:
    """An attempt's final outcome, its reason and the synthesis record it joined, if it reached synthesis."""

    outcome: str
    reason: str | None
    synthesis: SynthesisOutcome | None


@dataclass(frozen=True)
class TargetCounts:
    """The four counts of one target, rebuilt from the ledger and the joined outcomes, and the refusals by reason."""

    attempted: int
    refused: int
    rejected: int
    delivered: int
    refused_by_reason: Mapping[str, int]

    @property
    def complete(self) -> bool:
        """A target is complete only when it has at least one attempt and every attempt was delivered."""
        return self.attempted >= 1 and self.delivered == self.attempted


def join_outcome(row: Mapping[str, Any], outcomes: Mapping[str, SynthesisOutcome]) -> JoinedOutcome:
    """The final outcome of the ledger row `row`, joined to its synthesis outcome."""
    event_id = row[ATTEMPT_KEY]
    synthesis = outcomes.get(event_id)
    if row["outcome"] == REFUSED:
        if synthesis is not None:
            raise CatalogContractError(
                CONTRADICTORY_LINK,
                f"{event_id!r} was refused by the sampler ({row['reason']}) and has a synthesis outcome",
            )
        return JoinedOutcome(REFUSED, row["reason"], None)
    if row["outcome"] != HANDED_ON:
        raise CatalogContractError(CONTRADICTORY_LINK, f"{event_id!r} has the ledger outcome {row['outcome']!r}")
    return _joined_synthesis(event_id, synthesis)


def _joined_synthesis(event_id: str, synthesis: SynthesisOutcome | None) -> JoinedOutcome:
    if synthesis is None:
        raise CatalogContractError(
            MISSING_SYNTHESIS_OUTCOME, f"{event_id!r} was handed on and has no synthesis outcome"
        )
    if synthesis.outcome not in (DELIVERED, REJECTED):
        raise CatalogContractError(
            CONTRADICTORY_LINK,
            f"the synthesis outcome of {event_id!r} is {synthesis.outcome!r}, not delivered or rejected",
        )
    if synthesis.outcome == DELIVERED and (synthesis.evaluation_ref is None or synthesis.forcing_ref is None):
        raise CatalogContractError(
            CONTRADICTORY_LINK, f"{event_id!r} is delivered without an evaluation and a forcing reference"
        )
    if synthesis.outcome == REJECTED and (synthesis.forcing_ref is not None or not synthesis.reason):
        raise CatalogContractError(
            CONTRADICTORY_LINK, f"{event_id!r} is rejected with a forcing reference or no reason"
        )
    return JoinedOutcome(synthesis.outcome, synthesis.reason, synthesis)


def rebuild_counts(
    attempts: Iterable[Mapping[str, Any]], outcomes: Mapping[str, SynthesisOutcome]
) -> dict[str, TargetCounts]:
    """Each target's four counts, rebuilt from the ledger rows and the joined synthesis outcomes."""
    tally: dict[str, Counter[str]] = {}
    reasons: dict[str, Counter[str]] = {}
    for row in attempts:
        joined = join_outcome(row, outcomes)
        target_id = row["target_id"]
        tally.setdefault(target_id, Counter())[joined.outcome] += 1
        if joined.outcome == REFUSED:
            reasons.setdefault(target_id, Counter())[joined.reason] += 1
    return {
        target_id: TargetCounts(
            sum(counter.values()),
            counter[REFUSED],
            counter[REJECTED],
            counter[DELIVERED],
            dict(reasons.get(target_id, {})),
        )
        for target_id, counter in tally.items()
    }


_NO_COUNTS = TargetCounts(0, 0, 0, 0, {})


# ---------------------------------------------------------------------------------------------------------------
# The tables.
# ---------------------------------------------------------------------------------------------------------------


def _canonical(value: Any) -> str:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False)


def _reference(facts: TargetFacts, kind: str) -> str | None:
    identifiers = sorted({read.identifier for read in facts.reads.all() if read.kind == kind})
    return identifiers[0] if identifiers else None


def _fits_text(facts: TargetFacts) -> str:
    read = {read.identifier for read in facts.reads.all() if read.kind == routes.MARGINAL_FIT}
    return _canonical(
        [
            {"statistic": statistic, "fit": fit, "record_years": facts.fit_record_years.get(fit)}
            for statistic, fit in facts.target.fits
            if fit in read
        ]
    )


def _observed_dataset(facts: TargetFacts) -> str:
    """The observed dataset of the first record in the target's resolved read set; records outside it are ignored."""
    read = {(item.kind, item.identifier) for item in facts.reads.all()}
    return next((r.observed_dataset_id or "" for r in facts.records if (r.kind, r.identifier) in read), "")


def _target_row(facts: TargetFacts, counts: TargetCounts | None) -> dict[str, Any]:
    target = facts.target
    sampled = target.draws_attempts
    counted = counts if sampled and counts is not None else _NO_COUNTS if sampled else None
    return {
        "target_id": target.target_id,
        "magnitude_key": target.magnitude_key,
        "formulation": target.formulation,
        "return_period": float(target.return_period),
        "return_period_scale": target.return_period_scale.value,
        "target_definition": target.target_definition.value,
        "placement_route": None if target.placement is None else target.placement.value,
        "coordinate_scope": target.coordinate_scope.value,
        "temporal_structure": target.temporal_structure.value,
        "statistics": _canonical(list(target.statistics)),
        "companions": _canonical(list(target.companions)),
        "fits": _fits_text(facts),
        "copula_reference": _reference(facts, routes.DESIGN_STORM_COPULA),
        "occurrence_reference": _reference(facts, routes.OCCURRENCE_RECORD),
        "timing_copula_reference": _reference(facts, routes.TIMING_COPULA_READ),
        "donor_index_reference": _reference(facts, routes.OBSERVED_DONOR_INDEX),
        "event_rate": None if facts.event_rate is None else float(facts.event_rate),
        "occurrence_year_count": None if facts.occurrence_year_count is None else float(facts.occurrence_year_count),
        # Copied from the records the target actually read, never from the configuration; the parentage check re-reads them.
        "observed_dataset": _observed_dataset(facts),
        "design_products": _canonical(list(target.design_products)),
        "requested": float(target.realizations) if sampled else None,
        "attempted": None if counted is None else float(counted.attempted),
        "refused": None if counted is None else float(counted.refused),
        "rejected": None if counted is None else float(counted.rejected),
        "delivered": None if counted is None else float(counted.delivered),
        "completeness": NOT_APPLICABLE if counted is None else COMPLETE if counted.complete else INCOMPLETE,
        "synthetic_years": SYNTHETIC_YEARS_NOT_APPLICABLE,
        "interval": None if facts.interval is None else _canonical(dict(facts.interval)),
        "interval_scope": None if facts.interval is None else facts.interval.get("scope"),
    }


def _values_text(row: Mapping[str, Any], facts: TargetFacts, synthesis: SynthesisOutcome | None) -> str:
    realized = {} if synthesis is None else synthesis.realized
    entries = []
    for role, values in ((TARGET_ROLE, row["target_values"]), (COMPANION_ROLE, row["companion_values"])):
        for statistic, drawn in values.items():
            pair = realized.get(statistic)
            entries.append(
                {
                    "statistic": statistic,
                    "role": role,
                    "drawn": drawn,
                    "unit": facts.units.get(statistic),
                    "realized": None if pair is None else pair[0],
                    "residual": None if pair is None else pair[1],
                }
            )
    return _canonical(entries)


def _attempt_row(row: Mapping[str, Any], design: DesignStormSet) -> dict[str, Any]:
    joined = join_outcome(row, design.outcomes)
    facts = design.facts(row["target_id"])
    interval = design.attempt_intervals.get(row[ATTEMPT_KEY])
    synthesis = joined.synthesis
    return {
        "design_event_id": row[ATTEMPT_KEY],
        "target_id": row["target_id"],
        "attempt_index": int(row["attempt_index"]),
        "outcome": joined.outcome,
        "reason": joined.reason,
        "values": _values_text(row, facts, synthesis),
        "interval": None if interval is None else _canonical(dict(interval)),
        "interval_scope": None if interval is None else interval.get("scope"),
        "evaluation_ref": None if synthesis is None else synthesis.evaluation_ref,
        "forcing_ref": None if synthesis is None else synthesis.forcing_ref,
    }


def _modal_row(entry: Mapping[str, Any], design: DesignStormSet) -> dict[str, Any]:
    event_id = entry[ATTEMPT_KEY]
    vector = entry["vector"]
    if entry["outcome"] == REFUSED:
        if event_id in design.outcomes:
            raise CatalogContractError(
                CONTRADICTORY_LINK,
                f"the modal product {event_id!r} was refused by the sampler and has a synthesis outcome",
            )
        joined = JoinedOutcome(REFUSED, entry["reason"], None)
    else:
        joined = _joined_synthesis(event_id, design.outcomes.get(event_id))
    synthesis = joined.synthesis
    return {
        "target_id": entry["target_id"],
        "design_event_id": event_id,
        "product_kind": entry["product_kind"],
        "outcome": joined.outcome,
        "reason": joined.reason,
        "vector": None if vector is None else _canonical(vector),
        "evaluation_ref": None if synthesis is None else synthesis.evaluation_ref,
        "forcing_ref": None if synthesis is None else synthesis.forcing_ref,
    }


def build_tables(design: DesignStormSet) -> dict[str, list[dict[str, Any]]]:
    """The rows of the catalog's tables, joined from the ledger rows and the synthesis outcomes.

    The modal table is present only when at least one target selects the most likely design storm. A design whose two
    targets share a `target_id` is refused.
    """
    counts = rebuild_counts(design.attempts, design.outcomes)
    identifiers = Counter(facts.target.target_id for facts in design.targets)
    for target_id, seen in identifiers.items():
        if seen > 1:
            raise CatalogContractError(DUPLICATE_KEY, f"{seen} configured targets share target_id {target_id!r}")
    tables = {
        TARGETS_TABLE: [_target_row(facts, counts.get(facts.target.target_id)) for facts in design.targets],
        ATTEMPTS_TABLE: [_attempt_row(row, design) for row in design.attempts],
    }
    if any(facts.target.wants_modal_product for facts in design.targets) or design.modal:
        tables[MODAL_TABLE] = [_modal_row(entry, design) for entry in design.modal]
    return tables


def labelled_projection(tables: Mapping[str, Sequence[Mapping[str, Any]]]) -> list[dict[str, Any]]:
    """The declared projection: each delivered attempt of a complete target, labelled with its target's return period."""
    complete = {row[TARGET_KEY]: row for row in tables[TARGETS_TABLE] if row["completeness"] == COMPLETE}
    return [
        {
            "design_event_id": attempt[ATTEMPT_KEY],
            "target_id": attempt["target_id"],
            "return_period": complete[attempt["target_id"]]["return_period"],
            "return_period_scale": complete[attempt["target_id"]]["return_period_scale"],
            "formulation": complete[attempt["target_id"]]["formulation"],
            "values": attempt["values"],
        }
        for attempt in tables[ATTEMPTS_TABLE]
        if attempt["outcome"] == DELIVERED and attempt["target_id"] in complete
    ]


# ---------------------------------------------------------------------------------------------------------------
# The checks.
# ---------------------------------------------------------------------------------------------------------------


def _is_number(value: object) -> bool:
    return isinstance(value, int | float) and not isinstance(value, bool) and math.isfinite(value)


def _present(tables: Mapping[str, Sequence[Mapping[str, Any]]], name: str) -> Sequence[Mapping[str, Any]]:
    try:
        return tables[name]
    except KeyError:
        raise CatalogContractError(
            MISSING_TARGET_ROW if name == TARGETS_TABLE else ATTEMPT_ROWS_DIFFER_FROM_LEDGER,
            f"the catalog carries no {name!r} table: the target and attempt tables are written together",
        ) from None


def check_keys(tables: Mapping[str, Sequence[Mapping[str, Any]]]) -> None:
    """Refuse a repeated key, an attempt or modal row whose `target_id` is no target's, and a misused typed value."""
    targets, attempts = _present(tables, TARGETS_TABLE), _present(tables, ATTEMPTS_TABLE)
    for name in (TARGETS_TABLE, ATTEMPTS_TABLE, MODAL_TABLE):
        if name not in tables:
            continue
        key = TABLE_KEYS[name]
        repeated = sorted(k for k, seen in Counter(row[key] for row in tables[name]).items() if seen > 1)
        if repeated:
            raise CatalogContractError(DUPLICATE_KEY, f"{name} repeats {key} {repeated}")
    known = {row[TARGET_KEY] for row in targets}
    for table, column, parent in FOREIGN_KEYS:
        for row in tables.get(table, ()):
            if row[column] is None or row[column] not in known:
                raise CatalogContractError(
                    DANGLING_FOREIGN_KEY,
                    f"{table} row {row[TABLE_KEYS[table]]!r} has {column} {row[column]!r}, not a {parent} key",
                )
    modal_ids = {row[ATTEMPT_KEY] for row in tables.get(MODAL_TABLE, ())}
    attempt_ids = {row[ATTEMPT_KEY] for row in attempts}
    if modal_ids & attempt_ids:
        raise CatalogContractError(
            DUPLICATE_KEY,
            f"design events {sorted(modal_ids & attempt_ids)} are in both the attempt and the modal table",
        )
    for row in attempts:
        _check_typed_values(row)


def _check_typed_values(row: Mapping[str, Any]) -> None:
    """A target coordinate never placed is `not_placed`, a companion never drawn `not_drawn`; neither reads as a number."""
    event_id = row[ATTEMPT_KEY]
    for entry in json.loads(row["values"]):
        typed = NOT_PLACED if entry["role"] == TARGET_ROLE else NOT_DRAWN
        drawn = entry["drawn"]
        if drawn != typed and not _is_number(drawn):
            raise CatalogContractError(
                TYPED_VALUE_MISUSED,
                f"{event_id!r} {entry['role']} {entry['statistic']!r} holds {drawn!r}: a number, or {typed!r} when never drawn",
            )
        if drawn == typed and (row["outcome"] != REFUSED or entry["realized"] is not None):
            raise CatalogContractError(
                TYPED_VALUE_MISUSED,
                f"{event_id!r} {entry['statistic']!r} is {typed!r} on an attempt that reached synthesis",
            )


def check_counts(design: DesignStormSet, tables: Mapping[str, Sequence[Mapping[str, Any]]]) -> None:
    """Refuse counts, completeness, attempt outcomes and modal links that differ from the ledger and the joined outcomes."""
    targets, attempts = _present(tables, TARGETS_TABLE), _present(tables, ATTEMPTS_TABLE)
    expected = rebuild_counts(design.attempts, design.outcomes)
    rows = {row[TARGET_KEY]: row for row in targets}
    for facts in design.targets:
        _check_target_counts(facts, rows, expected, attempts)
    ledger_ids = {row[ATTEMPT_KEY] for row in design.attempts}
    published = {row[ATTEMPT_KEY]: row for row in attempts}
    if set(published) != ledger_ids or len(published) != len(attempts):
        raise CatalogContractError(
            ATTEMPT_ROWS_DIFFER_FROM_LEDGER,
            f"the attempt table holds {len(attempts)} rows and the ledger {len(ledger_ids)}; "
            f"missing {sorted(ledger_ids - set(published))}, extra {sorted(set(published) - ledger_ids)}",
        )
    for ledger_row in design.attempts:
        joined = join_outcome(ledger_row, design.outcomes)
        row = published[ledger_row[ATTEMPT_KEY]]
        if row["target_id"] != ledger_row["target_id"] or (row["outcome"], row["reason"]) != (
            joined.outcome,
            joined.reason,
        ):
            raise CatalogContractError(
                COUNT_MISMATCH,
                f"attempt {row[ATTEMPT_KEY]!r} is published {row['outcome']}/{row['reason']} for {row['target_id']!r}, "
                f"the ledger and the synthesis outcomes join to {joined.outcome}/{joined.reason} for {ledger_row['target_id']!r}",
            )
        has_synthesis = joined.synthesis is not None
        if (row["evaluation_ref"] is not None) != has_synthesis or (row["forcing_ref"] is not None) != (
            joined.outcome == DELIVERED
        ):
            raise CatalogContractError(
                CONTRADICTORY_LINK,
                f"attempt {row[ATTEMPT_KEY]!r} carries an evaluation reference only if it reached synthesis "
                "and a forcing reference only if it was delivered",
            )
    _check_modal(design, tables)
    _check_projection(tables, expected)


def _check_target_counts(
    facts: TargetFacts,
    rows: Mapping[str, Mapping[str, Any]],
    expected: Mapping[str, TargetCounts],
    attempts: Sequence[Mapping[str, Any]],
) -> None:
    target = facts.target
    row = rows.get(target.target_id)
    if row is None:
        raise CatalogContractError(MISSING_TARGET_ROW, f"no target row for {target.target_id!r}")
    published = tuple(row[column] for column in COUNT_COLUMNS)
    if not target.draws_attempts:
        if any(row["target_id"] == target.target_id for row in attempts):
            raise CatalogContractError(
                ATTEMPT_ON_UNSAMPLED_TARGET,
                f"target {target.target_id!r} does not select the Monte Carlo sample and has an attempt row",
            )
        if any(value is not None for value in (*published, row["requested"])) or row["completeness"] != NOT_APPLICABLE:
            raise CatalogContractError(
                COUNT_MISMATCH,
                f"target {target.target_id!r} selects no Monte Carlo sample: its counts and completeness are {NOT_APPLICABLE}",
            )
        return
    counts = expected.get(target.target_id, _NO_COUNTS)
    if counts.attempted != target.realizations or row["requested"] != target.realizations:
        raise CatalogContractError(
            COUNT_MISMATCH,
            f"target {target.target_id!r} requested {target.realizations} attempts and the ledger holds {counts.attempted}",
        )
    rebuilt = (counts.attempted, counts.refused, counts.rejected, counts.delivered)
    if published != rebuilt:
        raise CatalogContractError(
            COUNT_MISMATCH,
            f"target {target.target_id!r} publishes attempted/refused/rejected/delivered {published}, rebuilt {rebuilt}",
        )
    if row["completeness"] != (COMPLETE if counts.complete else INCOMPLETE):
        raise CatalogContractError(
            COMPLETENESS_MISMATCH,
            f"target {target.target_id!r} is published {row['completeness']} and its counts {rebuilt} make it "
            f"{COMPLETE if counts.complete else INCOMPLETE}",
        )


def _check_modal(design: DesignStormSet, tables: Mapping[str, Sequence[Mapping[str, Any]]]) -> None:
    """Every modal row has exactly one hand-off entry, a handed-on vector exactly one outcome, and only a delivered row forcing."""
    rows = tables.get(MODAL_TABLE, ())
    entries = {entry["target_id"]: entry for entry in design.modal}
    if len(entries) != len(design.modal):
        raise CatalogContractError(MODAL_HANDOFF_MISMATCH, "the modal ledger holds two entries for one target")
    if {row[MODAL_KEY] for row in rows} != set(entries):
        raise CatalogContractError(
            MODAL_HANDOFF_MISMATCH,
            f"the modal table rows {sorted(row[MODAL_KEY] for row in rows)} are not the hand-off entries {sorted(entries)}",
        )
    for row in rows:
        entry = entries[row[MODAL_KEY]]
        if not design.facts(row[MODAL_KEY]).target.wants_modal_product or row["design_event_id"] != entry[ATTEMPT_KEY]:
            raise CatalogContractError(
                MODAL_HANDOFF_MISMATCH,
                f"the modal row of {row[MODAL_KEY]!r} is not the one hand-off entry its target selects",
            )
        handed_on = entry["vector"] is not None
        if handed_on != (entry["outcome"] == HANDED_ON) or (
            not handed_on and row["design_event_id"] in design.outcomes
        ):
            raise CatalogContractError(
                CONTRADICTORY_LINK,
                f"the modal entry of {row[MODAL_KEY]!r} is handed on only when it carries a vector, and a refusal has no outcome",
            )
        expected = _modal_row(entry, design)
        if {column: row[column] for column in MODAL_COLUMNS} != expected:
            raise CatalogContractError(
                CONTRADICTORY_LINK,
                f"the modal row of {row[MODAL_KEY]!r} differs from its hand-off entry and synthesis outcome",
            )


def _check_projection(tables: Mapping[str, Sequence[Mapping[str, Any]]], expected: Mapping[str, TargetCounts]) -> None:
    """The labelled projection holds exactly the delivered attempts of complete targets, none of an incomplete one."""
    projected = Counter(row["target_id"] for row in labelled_projection(tables))
    for row in tables[TARGETS_TABLE]:
        counts = expected.get(row[TARGET_KEY], _NO_COUNTS)
        want = counts.delivered if counts.complete and row["completeness"] != NOT_APPLICABLE else 0
        if projected.get(row[TARGET_KEY], 0) != want:
            raise CatalogContractError(
                LABELLED_PROJECTION_MISMATCH,
                f"target {row[TARGET_KEY]!r} projects {projected.get(row[TARGET_KEY], 0)} labelled attempts, the ledger gives {want}",
            )


def check_parentage(design: DesignStormSet, tables: Mapping[str, Sequence[Mapping[str, Any]]]) -> None:
    """Refuse a target whose re-read records do not cover its read set or name an observed dataset other than its row's.

    The records a target reads are its resolved read set, each required. A record it did not read is neither required nor
    checked, and a reference column names exactly the record of its kind the target read, or is null when it read none.
    """
    rows = {row[TARGET_KEY]: row for row in _present(tables, TARGETS_TABLE)}
    for facts in design.targets:
        target_id = facts.target.target_id
        row = rows.get(target_id)
        if row is None:
            raise CatalogContractError(MISSING_TARGET_ROW, f"no target row for {target_id!r}")
        held = {(record.kind, record.identifier): record for record in facts.records}
        reads = facts.reads.all()
        if not reads:
            raise CatalogContractError(MISSING_READ_RECORD, f"target {target_id!r} resolves no read record")
        for read in reads:
            record = held.get((read.kind, read.identifier))
            if record is None:
                raise CatalogContractError(
                    MISSING_READ_RECORD,
                    f"target {target_id!r} reads the {read.kind} {read.identifier!r} and none was re-read",
                )
            if not record.observed_dataset_id or record.observed_dataset_id != row["observed_dataset"]:
                raise CatalogContractError(
                    OBSERVED_DATASET_MISMATCH,
                    f"target {target_id!r} is bound to observed dataset {row['observed_dataset']!r} and its {read.kind} "
                    f"{read.identifier!r} names {record.observed_dataset_id!r}",
                )
        for column, kind in (
            ("copula_reference", routes.DESIGN_STORM_COPULA),
            ("occurrence_reference", routes.OCCURRENCE_RECORD),
            ("timing_copula_reference", routes.TIMING_COPULA_READ),
            ("donor_index_reference", routes.OBSERVED_DONOR_INDEX),
        ):
            read_ids = {read.identifier for read in reads if read.kind == kind}
            if (row[column],) != (next(iter(read_ids)) if read_ids else None,):
                raise CatalogContractError(
                    REFERENCE_MISMATCH,
                    f"target {target_id!r} publishes {column} {row[column]!r}; it read {sorted(read_ids) or 'none'}",
                )
        if row["occurrence_reference"] is not None and (
            row["event_rate"] is None or row["occurrence_year_count"] is None
        ):
            raise CatalogContractError(
                REFERENCE_MISMATCH,
                f"target {target_id!r} names an occurrence record and states no event rate and year count",
            )


def check_donor_provenance(design: DesignStormSet, index: DonorIndexView | None) -> None:
    """Under `observed_event_rescaling`, check each delivered event's synthesis record against the index the publisher re-read.

    The index identifier and digest synthesis recorded must equal the index read, each donor event must be in the index,
    and each trace must find in the index the role synthesis claims for it: an NTR trace claimed from a rain-only donor
    is refused by name even when its observed dataset identifier is correct.
    """
    rescaled = {
        facts.target.target_id
        for facts in design.targets
        if facts.target.temporal_structure.value == routes.OBSERVED_EVENT_RESCALING
    }
    if not rescaled:
        return
    if index is None:
        raise CatalogContractError(
            DONOR_INDEX_NOT_READ, f"targets {sorted(rescaled)} rescale observed donors and no donor index was re-read"
        )
    for ledger_row in design.attempts:
        if ledger_row["target_id"] not in rescaled or ledger_row["outcome"] != HANDED_ON:
            continue
        synthesis = design.outcomes.get(ledger_row[ATTEMPT_KEY])
        if synthesis is None or synthesis.outcome != DELIVERED:
            continue
        _check_donor_record(ledger_row[ATTEMPT_KEY], synthesis.donor, index)


def _check_donor_record(event_id: str, donor: DonorProvenance | None, index: DonorIndexView) -> None:
    if donor is None or not donor.traces:
        raise CatalogContractError(
            DONOR_PROVENANCE_MISSING,
            f"{event_id!r} was synthesised under observed_event_rescaling and records no donor",
        )
    if donor.index_id != index.identifier:
        raise CatalogContractError(
            DONOR_INDEX_IDENTIFIER_MISMATCH,
            f"{event_id!r} records donor index {donor.index_id!r}, the index read is {index.identifier!r}",
        )
    if donor.index_digest != index.digest:
        raise CatalogContractError(
            DONOR_INDEX_DIGEST_MISMATCH,
            f"{event_id!r} records donor index digest {donor.index_digest!r}, the index read has {index.digest!r}",
        )
    for trace in donor.traces:
        roles = index.roles.get(trace.donor_event_id)
        if roles is None:
            raise CatalogContractError(
                DONOR_EVENT_NOT_IN_INDEX,
                f"{event_id!r} records donor event {trace.donor_event_id!r}, which the index does not hold",
            )
        wanted = TRACE_INDEX_ROLE.get(trace.role)
        if wanted is None or wanted not in roles:
            raise CatalogContractError(
                DONOR_ROLE_MISMATCH,
                f"{event_id!r} claims donor event {trace.donor_event_id!r} for the {trace.role!r} trace; the index gives it roles {list(roles)}",
            )
        if trace.observed_dataset_id != index.identifier:
            raise CatalogContractError(
                DONOR_DATASET_MISMATCH,
                f"{event_id!r} records the {trace.role!r} donor {trace.donor_event_id!r} from {trace.observed_dataset_id!r}, "
                f"the index is observed dataset {index.identifier!r}",
            )


def check_policy(
    design: DesignStormSet, tables: Mapping[str, Sequence[Mapping[str, Any]]], root_attributes: Mapping[str, Any]
) -> None:
    """Refuse an emitted event that took the synthesis waiver, a numeric synthetic-year count and an interval with no scope."""
    for event_id, synthesis in design.outcomes.items():
        if synthesis.waiver_applied and synthesis.forcing_ref is not None:
            raise CatalogContractError(
                SYNTHESIS_WAIVER,
                f"the emitted event {event_id!r} took the apply_unscaled waiver; it is counted neither delivered nor rejected",
            )
    for row in _present(tables, TARGETS_TABLE):
        if row["synthetic_years"] != SYNTHETIC_YEARS_NOT_APPLICABLE:
            raise CatalogContractError(
                SYNTHETIC_YEAR_COUNT_PUBLISHED,
                f"target {row[TARGET_KEY]!r} publishes synthetic_years {row['synthetic_years']!r}; the typed value is "
                f"{SYNTHETIC_YEARS_NOT_APPLICABLE!r}, never zero or a count",
            )
    if "n_synthetic_years" in root_attributes:
        raise CatalogContractError(
            SYNTHETIC_YEAR_COUNT_PUBLISHED,
            "a design-storm catalog carries no root n_synthetic_years: it states no synthetic-year count",
        )
    for name in (TARGETS_TABLE, ATTEMPTS_TABLE):
        for row in tables.get(name, ()):
            if row["interval"] is not None and row["interval_scope"] != INTERVAL_SCOPE:
                raise CatalogContractError(
                    INTERVAL_SCOPE_MISSING,
                    f"{name} row {row[TABLE_KEYS[name]]!r} publishes an interval whose scope is {row['interval_scope']!r}, "
                    f"not {INTERVAL_SCOPE!r}",
                )


__all__ = [
    "ATTEMPTS_TABLE",
    "ATTEMPT_COLUMNS",
    "ATTEMPT_KEY",
    "COLUMNS",
    "COMPLETE",
    "COUNT_COLUMNS",
    "DELIVERED",
    "FLOAT_COLUMNS",
    "FOREIGN_KEYS",
    "INCOMPLETE",
    "INTEGER_COLUMNS",
    "MODAL_COLUMNS",
    "MODAL_TABLE",
    "NOT_APPLICABLE",
    "NOT_DRAWN",
    "NOT_PLACED",
    "NTR_TRACE",
    "NULLABLE_COLUMNS",
    "OUTCOMES",
    "RAIN_TRACE",
    "REJECTED",
    "SYNTHETIC_YEARS_NOT_APPLICABLE",
    "TABLE_KEYS",
    "TARGETS_TABLE",
    "TARGET_COLUMNS",
    "TARGET_KEY",
    "CatalogContractError",
    "DesignStormSet",
    "DonorIndexView",
    "DonorProvenance",
    "DonorTrace",
    "JoinedOutcome",
    "ReadRecord",
    "SynthesisOutcome",
    "TargetCounts",
    "TargetFacts",
    "build_tables",
    "check_counts",
    "check_donor_provenance",
    "check_keys",
    "check_parentage",
    "check_policy",
    "interval_record",
    "join_outcome",
    "labelled_projection",
    "rebuild_counts",
]
