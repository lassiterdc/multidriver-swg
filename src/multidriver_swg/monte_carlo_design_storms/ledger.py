"""The attempt ledger and the modal entries: the two files the sampler row writes after completing each envelope.

`design_storm_attempts.json` holds exactly ONE TERMINAL ROW per attempt, keyed by `design_event_id`: the identity, the
placed and drawn values (each a number, or the typed `not_placed` / `not_drawn`), the routes the attempt resolved to, the
timing draw, the attainability check and its single outcome, `handed_on` or `refused`, with the reason one of the closed
set (`placement_refused`, `conditional_draw_refused`, `timing_draw_refused`, `attainability_violated`). An attempt
admitted at placement and companion draw and then refused at the timing draw keeps its identity, placed values and
companion values in that one row. Synthesis outcomes and interval fields are joined later and are part of no row here.
`AttemptLedger.record` refuses a second row for one design event, so a row is terminal and a design event has one.

`design_storm_modal_vectors.json` holds the modal entries: one per target that selects the most likely design storm,
keyed by `target_id`, carrying the `design_event_id`, the product kind and either the modal vector or a typed refusal
(`modal_point_refused`, `attainability_violated`). A modal entry is no attempt and enters no attempt row.

Both documents are canonical JSON (sorted keys, compact separators, one trailing newline), so two runs of one seed compare
byte for byte, and a recorded document is replayed by `from_bytes`, which reads back exactly the rows it holds.
"""

from __future__ import annotations

import json
from collections import Counter
from collections.abc import Iterable
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from multidriver_swg.monte_carlo_design_storms import routes
from multidriver_swg.monte_carlo_design_storms.vectors import (
    AUDIT_STATEMENT,
    HANDED_ON,
    REFUSED,
    CompletedAttempt,
    CompletedModal,
)

ATTEMPTS_FILE = "design_storm_attempts.json"
MODAL_FILE = "design_storm_modal_vectors.json"
SCHEMA = 1
ATTEMPTS_KIND = "design_storm_attempts"
MODAL_KIND = "design_storm_modal_vectors"


class LedgerError(ValueError):
    """A ledger that would hold two terminal rows for one key, or a recorded document that is not one."""


def _canonical(document: dict[str, Any]) -> bytes:
    return (json.dumps(document, sort_keys=True, separators=(",", ":"), allow_nan=False) + "\n").encode("utf-8")


def terminal_row(completed: CompletedAttempt) -> dict[str, Any]:
    """The one terminal row of an attempt, as plain data."""
    envelope = completed.envelope
    audit = list(completed.binding.audit)
    return {
        "design_event_id": envelope.design_event_id,
        "target_id": envelope.target_id,
        "attempt_index": envelope.attempt_index,
        "magnitude_key": envelope.magnitude_key,
        "formulation": envelope.formulation,
        "sampling_outcome": envelope.outcome,
        "outcome": completed.outcome,
        "reason": completed.reason,
        "detail": completed.detail,
        "target_values": envelope.target_values,
        "companion_values": envelope.companion_values,
        "coordinates": envelope.coordinates,
        "routes": envelope.routes,
        "return_period": envelope.return_period,
        "labels": envelope.labels,
        "solver": envelope.solver,
        "timing": {
            "temporal_structure": envelope.timing["temporal_structure"],
            **completed.timing.to_dict(),
            "substream_key": envelope.timing["substream_key"],
        },
        "coordinate_scope": completed.binding.scope,
        "audit_statistics": audit,
        "audit_statement": AUDIT_STATEMENT if audit else None,
        "attainability": completed.attainability.to_dict(),
        "vector": None if completed.vector is None else completed.vector.to_dict(),
    }


def modal_entry(completed: CompletedModal) -> dict[str, Any]:
    """The modal entry of a target, as plain data: its vector or its typed refusal, and never an attempt index."""
    product = completed.product
    audit = list(completed.binding.audit)
    return {
        "design_event_id": product.design_event_id,
        "target_id": product.target_id,
        "magnitude_key": product.magnitude_key,
        "product_kind": routes.MOST_LIKELY_DESIGN_STORM,
        "outcome": completed.outcome,
        "reason": completed.reason,
        "detail": completed.detail,
        "routes": product.routes,
        "probabilities": product.probabilities,
        "joint_density": product.joint_density,
        "coordinate_scope": completed.binding.scope,
        "audit_statistics": audit,
        "audit_statement": AUDIT_STATEMENT if audit else None,
        "attainability": completed.attainability.to_dict(),
        "vector": None if completed.vector is None else completed.vector.to_dict(),
    }


@dataclass(frozen=True)
class LedgerCounts:
    """The counts this system can state of a ledger: attempted, refused, handed on, and the refusals by reason.

    `rejected` and `delivered` are synthesis outcomes, joined later by the publisher, so no count here states them.
    """

    attempted: int
    refused: int
    handed_on: int
    refused_by_reason: dict[str, int]


class _Table:
    """Rows kept in arrival order under one key, at most one per key, and serialised as one canonical document."""

    kind: str
    key: str

    def __init__(self, rows: Iterable[dict[str, Any]] = ()) -> None:
        self._rows: dict[str, dict[str, Any]] = {}
        for row in rows:
            self._add(row)

    def _add(self, row: dict[str, Any]) -> dict[str, Any]:
        key = row[self.key]
        if key in self._rows:
            raise LedgerError(
                f"the {self.kind} already holds a terminal row for {self.key} {key!r}; a row is written once"
            )
        self._rows[key] = row
        return row

    @property
    def rows(self) -> tuple[dict[str, Any], ...]:
        """The rows, in the order they were recorded."""
        return tuple(self._rows.values())

    def __len__(self) -> int:
        return len(self._rows)

    def serialize(self) -> bytes:
        """The document as canonical JSON."""
        return _canonical({"kind": self.kind, "schema": SCHEMA, "rows": list(self._rows.values())})

    @classmethod
    def from_bytes(cls, data: bytes):
        """The table a recorded document holds, refused where it is not one of this kind or repeats a key."""
        try:
            document = json.loads(data)
        except ValueError as error:
            raise LedgerError(f"the recorded {cls.kind} is not JSON: {error}") from error
        if not isinstance(document, dict) or document.get("kind") != cls.kind or document.get("schema") != SCHEMA:
            raise LedgerError(f"the recorded document is not a {cls.kind} of schema {SCHEMA}")
        rows = document.get("rows")
        if not isinstance(rows, list) or not all(isinstance(row, dict) and cls.key in row for row in rows):
            raise LedgerError(f"the recorded {cls.kind} holds rows that are not keyed by {cls.key}")
        return cls(rows)


class AttemptLedger(_Table):
    """The terminal rows of the attempts, keyed by `design_event_id`."""

    kind = ATTEMPTS_KIND
    key = "design_event_id"

    def record(self, completed: CompletedAttempt) -> dict[str, Any]:
        """Add the terminal row of `completed`; a second row for one design event is refused."""
        return self._add(terminal_row(completed))

    def record_all(self, completed: Iterable[CompletedAttempt]) -> None:
        """Add the terminal row of each completed attempt, in order."""
        for item in completed:
            self.record(item)

    def counts(self) -> LedgerCounts:
        """The attempted, refused and handed-on counts and the refusals by reason."""
        outcomes = Counter(row["outcome"] for row in self._rows.values())
        reasons = Counter(row["reason"] for row in self._rows.values() if row["outcome"] == REFUSED)
        return LedgerCounts(len(self._rows), outcomes[REFUSED], outcomes[HANDED_ON], dict(reasons))


class ModalLedger(_Table):
    """The modal entries, keyed by `target_id`: one per target that selects the most likely design storm."""

    kind = MODAL_KIND
    key = "target_id"

    def record(self, completed: CompletedModal) -> dict[str, Any]:
        """Add the modal entry of `completed`; a second entry for one target is refused."""
        return self._add(modal_entry(completed))


def write_ledgers(directory: Path, attempts: AttemptLedger, modal: ModalLedger | None = None) -> tuple[Path, Path]:
    """Write `design_storm_attempts.json` and `design_storm_modal_vectors.json` into `directory`, together."""
    directory.mkdir(parents=True, exist_ok=True)
    attempts_path, modal_path = directory / ATTEMPTS_FILE, directory / MODAL_FILE
    attempts_path.write_bytes(attempts.serialize())
    modal_path.write_bytes((modal if modal is not None else ModalLedger()).serialize())
    return attempts_path, modal_path


__all__ = [
    "ATTEMPTS_FILE",
    "ATTEMPTS_KIND",
    "MODAL_FILE",
    "MODAL_KIND",
    "AttemptLedger",
    "LedgerCounts",
    "LedgerError",
    "ModalLedger",
    "modal_entry",
    "terminal_row",
    "write_ledgers",
]
