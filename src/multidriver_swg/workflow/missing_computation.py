"""Find rows whose computation is still the stub, and keep the list of rows a stub wrote rebuilds.

A row's body is the one registered for its name in `rule_bodies.RULE_BODIES` or the stub when the table holds none.
`missing_computations` answers, for a target list and a rule table, every row among the targets and all rows they
read from whose body is the stub. The pre-run step refuses such rows when no stop can cut them and prints the ones
that lie below a stop; the workflow file asks again after the last stop that could cut a row, so a row below a stop
is refused only if the run really reaches it.

`rebuild_pending.json` in the run output is the kept list of rows whose outputs were written by a stub, and every
targeted row made from them. Each entry holds a random token. A later start drops an entry only when the row's
`rebuilt.json` holds that entry's token, keeps the token of a row still listed, and adds new rows with fresh
tokens. The row runner writes the token as its last act after a real body succeeded and its identity record was
written. No time stamp is read, so touching a file clears nothing and equal times hide nothing.
"""

from __future__ import annotations

import json
import os
import uuid
from collections.abc import Iterable, Mapping, Sequence
from pathlib import Path

from multidriver_swg.run_configuration.provenance import read_identity
from multidriver_swg.workflow.exercised_set import STUB_IMPLEMENTATION
from multidriver_swg.workflow.graph import IDENTITY_FILE, RuleSpec, downstream_of
from multidriver_swg.workflow.rule_bodies import body_for

REBUILD_PENDING_FILE = "rebuild_pending.json"
REBUILT_FILE = "rebuilt.json"
REBUILD_PENDING_RULE = "rebuild-pending:1"


class MissingComputationError(Exception):
    """One or more rows a run reaches have no computation: their body is still the stub."""

    def __init__(self, rows: Sequence[str]) -> None:
        self.rows = tuple(rows)
        super().__init__(
            "no computation is registered for the row(s) "
            + ", ".join(self.rows)
            + ": their body is still the stub, so the run cannot build them"
        )


class RebuildPendingError(Exception):
    """The rebuild list in the run output cannot be read as the form this module writes."""


def _rows_of(targets: Iterable[str], table: Sequence[RuleSpec]) -> tuple[str, ...]:
    """Return the targeted rows and all rows they read from, in table order."""
    producers = {output: rule for rule in table for output in rule.outputs}
    by_name = {rule.name: rule for rule in table}
    found: set[str] = set()
    pending: list[str] = []
    for target in targets:
        name = target.split("/", 1)[0]
        if name in by_name and name not in found:
            found.add(name)
            pending.append(name)
    while pending:
        rule = by_name[pending.pop()]
        for read in rule.reads:
            producer = producers.get(read)
            if producer is not None and producer.name not in found:
                found.add(producer.name)
                pending.append(producer.name)
    return tuple(rule.name for rule in table if rule.name in found)


def missing_computations(targets: Iterable[str], table: Sequence[RuleSpec]) -> tuple[str, ...]:
    """Return the rows among `targets` and all rows they read from whose body is still the stub, in table order.

    `table` is the row table to walk. A target whose leading component is not a row of the table (the end-of-run
    record, for one) contributes no row. A row whose registered body is the stub, including a checkpoint row that
    falls back to the stub, is reported.
    """
    return tuple(name for name in _rows_of(targets, table) if body_for(name).implementation == STUB_IMPLEMENTATION)


def stop_cuttable_rows(table: Sequence[RuleSpec]) -> frozenset[str]:
    """Return the rows a stop can cut: every row downstream of any checkpoint row of `table`."""
    return frozenset(
        row.name for checkpoint in table if checkpoint.checkpoint for row in downstream_of(checkpoint.name, table=table)
    )


def targets_no_stop_can_cut(targets: Iterable[str], table: Sequence[RuleSpec]) -> tuple[str, ...]:
    """Return the targets whose row is not downstream of any checkpoint, in the order given."""
    cuttable = stop_cuttable_rows(table)
    return tuple(target for target in targets if target.split("/", 1)[0] not in cuttable)


def _identity_is_stub_or_missing(run_output: Path, rule: RuleSpec) -> bool:
    """Whether `rule` carries a stub identity, or has an output while its identity record is missing."""
    directory = run_output / rule.name
    identity_path = directory / IDENTITY_FILE
    if identity_path.exists():
        return read_identity(identity_path).identity.implementation == STUB_IMPLEMENTATION
    return any((directory / output).exists() for output in rule.outputs)


def collect_rebuild_rows(run_output: Path, targets: Iterable[str], table: Sequence[RuleSpec]) -> tuple[str, ...]:
    """Return the rows a start must rebuild: stub-written needed rows and targeted rows made from them.

    The needed rows are the targets' rows and every row they read from. A needed row is a seed when its identity
    record names the stub, or when its identity record is missing while one of its outputs exists. Every targeted
    row downstream of a seed, directly or through other rows and including rows below a stop, is added as well.
    """
    given = tuple(targets)
    needed = set(_rows_of(given, table))
    targeted = {target.split("/", 1)[0] for target in given}
    selected: set[str] = set()
    for rule in table:
        if rule.name in needed and _identity_is_stub_or_missing(run_output, rule):
            selected.add(rule.name)
    seeds = set(selected)
    for seed in seeds:
        for row in downstream_of(seed, table=table):
            if row.name in targeted:
                selected.add(row.name)
    return tuple(rule.name for rule in table if rule.name in selected)


def read_rebuild_pending(run_output: str | Path) -> dict[str, str]:
    """Read `rebuild_pending.json` from `run_output`, returning row name to token in stored order."""
    path = Path(run_output) / REBUILD_PENDING_FILE
    try:
        document = json.loads(path.read_text(encoding="utf-8"))
    except FileNotFoundError:
        return {}
    except (OSError, UnicodeDecodeError, json.JSONDecodeError) as error:
        raise RebuildPendingError(f"the rebuild list {path} cannot be read as JSON: {error}") from error
    if not isinstance(document, dict) or set(document) != {"format", "rows"}:
        raise RebuildPendingError(f"the rebuild list {path} is not one object carrying 'format' and 'rows'")
    if document["format"] != REBUILD_PENDING_RULE:
        raise RebuildPendingError(
            f"the rebuild list {path} declares format {document['format']!r}, not {REBUILD_PENDING_RULE!r}"
        )
    rows = document["rows"]
    if not isinstance(rows, Mapping):
        raise RebuildPendingError(f"the rebuild list {path}'s rows is {type(rows).__name__}, not an object of tokens")
    for row, token in rows.items():
        if not isinstance(row, str) or not row.strip() or not isinstance(token, str) or not token.strip():
            raise RebuildPendingError(
                f"the rebuild list {path} carries the entry {row!r}: {token!r}, not a row name and a non-empty token"
            )
    return dict(rows)


def _recorded_token(run_output: Path, row: str) -> str | None:
    """Return the token in `{row}/rebuilt.json`, or None when that file is missing or carries no token."""
    path = run_output / row / REBUILT_FILE
    try:
        document = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError, json.JSONDecodeError):
        return None
    if not isinstance(document, dict):
        return None
    token = document.get("token")
    return token if isinstance(token, str) and token.strip() else None


def _write_rebuild_pending(run_output: Path, rows: Mapping[str, str]) -> None:
    path = run_output / REBUILD_PENDING_FILE
    document = {"format": REBUILD_PENDING_RULE, "rows": dict(rows)}
    run_output.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(f".{path.name}.{uuid.uuid4().hex}.tmp")
    temporary.write_text(json.dumps(document, indent=2) + "\n", encoding="utf-8")
    os.replace(temporary, path)


def update_rebuild_pending(run_output: str | Path, targets: Iterable[str], table: Sequence[RuleSpec]) -> dict[str, str]:
    """Bring `rebuild_pending.json` up to date for this start and return the rows still pending.

    Listed rows whose `rebuilt.json` holds their entry's token leave the list. Every other listed row keeps its
    token. Needed rows that currently carry a stub identity, or an output with no identity record, and every
    targeted row downstream of them are added, keeping the token of a row already listed and taking a fresh random
    token otherwise.
    """
    output = Path(run_output)
    existing = read_rebuild_pending(output)
    kept = {row: token for row, token in existing.items() if _recorded_token(output, row) != token}
    for row in collect_rebuild_rows(output, targets, table):
        if row not in kept:
            kept[row] = uuid.uuid4().hex
    order = {rule.name: index for index, rule in enumerate(table)}
    rows = dict(sorted(kept.items(), key=lambda item: (order.get(item[0], len(order)), item[0])))
    _write_rebuild_pending(output, rows)
    return rows


def mark_rebuilt(rule_name: str, implementation: str, run_output: str | Path | None = None) -> None:
    """Write the listed token into `{rule_name}/rebuilt.json` after a real body has succeeded.

    A stub body never marks a row rebuilt. When the run output holds no rebuild list, or the row is not listed,
    nothing is written; a direct call to the runner outside an engine run therefore needs no list.
    """
    if implementation == STUB_IMPLEMENTATION:
        return
    output = Path.cwd() if run_output is None else Path(run_output)
    pending = read_rebuild_pending(output)
    token = pending.get(rule_name)
    if token is None:
        return
    directory = output / rule_name
    directory.mkdir(parents=True, exist_ok=True)
    (directory / REBUILT_FILE).write_text(json.dumps({"token": token}, indent=2) + "\n", encoding="utf-8")


__all__ = [
    "MissingComputationError",
    "REBUILT_FILE",
    "REBUILD_PENDING_FILE",
    "REBUILD_PENDING_RULE",
    "RebuildPendingError",
    "collect_rebuild_rows",
    "mark_rebuilt",
    "missing_computations",
    "read_rebuild_pending",
    "stop_cuttable_rows",
    "targets_no_stop_can_cut",
    "update_rebuild_pending",
]
