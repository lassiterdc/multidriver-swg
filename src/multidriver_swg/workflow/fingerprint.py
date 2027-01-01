"""The digest of the non-file settings a graph row reads, which the workflow file binds into its params.

A row's inputs are files, so the engine reruns the row when one of them changes. A row also reads
settings that are in no file it declares: the run's seed, the fields of the compute-system table that
owns the row, and the fields of OTHER systems' tables the row declares it reads. A row whose output
depends on one of those must rerun when it changes, and the engine's default rerun triggers make that
happen only through `params` — so `row_fingerprint` states the settings as one text, the workflow file
binds it into every rule's params (both branches of its rendering loop), and a changed setting is a
changed recipe the engine rebuilds (DR-10, G1 Q12).

WHAT THE DIGEST RANGES OVER is the row's own statement of it and never a list kept here: `spec.name` (so
two rows with equal settings stay two digests), the run's seed, `spec.configuration_table`'s fields, and
one value per name in `spec.configuration_reads`. The reads are resolved against the same one-level
document the configuration returns for the run-start record, so a read `"table.key"` is that table's
field — the document a row's settings are STORED in, not a second spelling of them.

A SETTING THAT ARRIVES INSIDE ONE OF THE ROW'S FILE INPUTS NEEDS NO READ HERE. The fit row is the case: DR-10
names the combined-event-identification candidate floors among its digest inputs, and each variable's floor
travels in the candidate group of `observed_record.json` — a file input the engine already tracks, so a floor
that moves reruns the row through the input trigger. A row therefore declares the settings that are in NO file
it reads, and a floor read declared here would state a value the configuration does not carry.

A SETTING RESOLVED FROM OUTSIDE THE TABLE IS THE ROW'S `resolved_settings`. The design-storm rows are the case: their
design may live in a file the table only names, so the graph builder states the resolved design on the row and the
digest covers it. A row without it carries no `resolved` entry, so its digest is unchanged.

THE CONFIGURATION IS EITHER VALUE THAT CARRIES THE RUN'S SETTINGS: `RunStart` (which a parse holds,
having read the record the preparing step wrote) states them as a field, and `MainConfiguration` (which
the command loads) states them behind its `compute_system_tables()` accessor, so one signature serves
both and the difference is read here rather than by every caller. The workflow file passes the record,
because a parse that reloaded the configuration would read a file the operator may have edited since
preparation, and the record is the run's own statement of what it was prepared with.

AN OPTIONAL FOREIGN TABLE IS DIGESTED WHOLE, AND ITS ABSENCE IS A VALUE. A row that reads another system's optional
table (`spec.optional_configuration_tables`) states the table's name rather than each key, because the system's own
reader is the one place its keys are checked and a key list kept here would be a second statement of them. A run
prepared without the table digests `None` for it, so adding the table later changes the digest; the row's output is
then rebuilt as the setting-change trigger requires. This is the one form of foreign read that is not refused when
the table is missing, because the table is optional in the configuration form; a `configuration_reads` name is
still refused. The payload carries the `optional` entry only for a row that declares such a table, so every other
row's digest is the one it always was.

A READ THE CONFIGURATION DOES NOT CARRY IS REFUSED, naming the row, the read and the names the document
does carry. The alternative — digesting a missing value as `None` — would make a renamed field a row that
never reruns again, silently, which is the failure the digest exists to prevent.

THE SELECTION'S CHOICES AND THE PAIRS' SIDES ARE DIGESTED TOO (DR-6). A row that declares
`selection_parts` digests the value of each named part of the run's selection document, read from the
absolute path the record states (`RunStart.selection`), with its notes, stamps and writers removed, so a
changed marginal or joint-model choice rebuilds the row while a changed note or writer rebuilds nothing.
A run with no recorded selection (or a configuration value that states no selection path) digests `None`
for each declared part. A row that declares `side_pairs` digests the side the run selected for each named
pair, resolved through the same selector the row's body reads (`side_selection` field or accessor), so a
run that switches one of the row's pairs rebuilds it. A row declaring neither carries neither entry, so
its digest is the one it always was.

Not established: that the row's body reads exactly the settings the row declares. The digest covers what
the table states; a body that read an undeclared setting would rerun on nothing, and the declaration is
the row's own to keep true.
"""

from __future__ import annotations

import hashlib
import json
import tomllib
from collections.abc import Mapping
from pathlib import Path
from typing import Protocol, runtime_checkable

from multidriver_swg.dispatch import SideSelection, side_for
from multidriver_swg.workflow.graph import RuleSpec
from multidriver_swg.workflow.run_start import PROCEDURE_OUTCOMES

DIGEST_NAME = "row-fingerprint:1"
"""The digest's own label: its form, stated once, and the version a later change to the payload moves."""


class FingerprintError(Exception):
    """A row's settings that cannot be digested: a read the configuration does not carry, or a seed no integer states."""


@runtime_checkable
class Tables(Protocol):
    """The compute-system tables as the one-level document a row's settings are resolved through."""

    def to_document(self) -> dict[str, object]:
        """Return the tables as one document mapping each table's name to its own fields."""
        ...


@runtime_checkable
class Recorded(Protocol):
    """The run's settings as the run-start record states them: the seed, the tables and the procedure outcomes, all fields."""

    seed: int
    compute_system_tables: Tables
    procedure_outcome: Mapping[str, str]


@runtime_checkable
class Loaded(Protocol):
    """The run's settings as the command's configuration states them: the seed, and the tables behind an accessor."""

    seed: int

    def compute_system_tables(self) -> Tables:
        """Return every compute-system table the run was prepared with."""
        ...


def row_fingerprint(spec: RuleSpec, configuration: Recorded | Loaded) -> str:
    """Return the digest of the settings `spec` declares it reads, as `"{DIGEST_NAME}:{sha256 hex}"`.

    `configuration` is the run's settings as one value: the loaded `MainConfiguration` of the command's
    invocation, or the `RunStart` record a parse holds. The payload is one canonical JSON object with
    sorted keys and no whitespace, so the same settings digest to the same text whatever order the row
    states its reads in, and the label carries the payload's version.
    """
    tables = _tables(configuration).to_document()
    payload = {
        "digest": DIGEST_NAME,
        "rule": spec.name,
        "seed": _seed(configuration.seed, spec.name),
        "table": _own_table(tables, spec),
        "reads": {name: _read(tables, name, spec.name) for name in spec.configuration_reads},
        **(
            {"optional": {name: _optional_table(tables, name) for name in spec.optional_configuration_tables}}
            if spec.optional_configuration_tables
            else {}
        ),
        **({"display": _display_outcomes(configuration, spec)} if spec.display_inputs else {}),
        **({"selection": _selection_values(configuration, spec)} if spec.selection_parts else {}),
        **({"sides": _pair_sides(configuration, spec)} if spec.side_pairs else {}),
        **({"resolved": spec.resolved_settings} if spec.resolved_settings is not None else {}),
    }
    text = json.dumps(payload, sort_keys=True, separators=(",", ":"))
    return f"{DIGEST_NAME}:{hashlib.sha256(text.encode('utf-8')).hexdigest()}"


# The keys of a selection-document value that are provenance rather than choice: a ruling's writer, its
# note, a justification's note, and a nested stamp. They are dropped wherever they occur so a changed
# note, stamp or writer rebuilds no row (DR-6).
_PROVENANCE_KEYS = frozenset({"stamp", "writer", "justification", "note", "notes"})


def _selection_values(configuration: Recorded | Loaded, spec: RuleSpec) -> dict[str, object]:
    """Return each selection part `spec` declares, with its notes, stamps and writers removed, or `None` per part when the run records none."""
    path = getattr(configuration, "selection", None)
    if path is None:
        return dict.fromkeys(spec.selection_parts)
    document = _selection_document(path, spec.name)
    return {part: _without_provenance(document.get(part)) for part in spec.selection_parts}


def _selection_document(path: Path | str, rule: str) -> dict[str, object]:
    """Read the selection document at `path` as its TOML table, refusing one that cannot be read or parsed."""
    target = Path(path)
    try:
        return tomllib.loads(target.read_text(encoding="utf-8"))
    except (OSError, tomllib.TOMLDecodeError) as error:
        raise FingerprintError(
            f"rule {rule!r} reads the selection document {str(target)!r}, which cannot be read as TOML: {error}"
        ) from error


def _without_provenance(value: object) -> object:
    """Return `value` with each mapping entry keyed by a provenance key removed, at every depth."""
    if isinstance(value, Mapping):
        return {key: _without_provenance(item) for key, item in value.items() if key not in _PROVENANCE_KEYS}
    if isinstance(value, list | tuple):
        return [_without_provenance(item) for item in value]
    return value


def _pair_sides(configuration: Recorded | Loaded, spec: RuleSpec) -> dict[str, str]:
    """Return the side the run selected for each pair `spec` declares, resolved through the run's own selector.

    A configuration value that carries no selector (a test stand-in, or a loaded configuration that names
    none) resolves on the selector's default: every pair on its current side.
    """
    selection = _side_selection(configuration)
    return {pair: side_for(pair, selection) for pair in spec.side_pairs}


def _side_selection(configuration: Recorded | Loaded) -> SideSelection:
    """Return the run's side selector from the record's field or the loaded configuration's accessor, or the empty selector."""
    stated = getattr(configuration, "side_selection", None)
    selection = stated() if callable(stated) else stated
    return selection if isinstance(selection, SideSelection) else SideSelection()


def _display_outcomes(configuration: Recorded | Loaded, spec: RuleSpec) -> dict[str, str]:
    """Return each display decision of `spec` mapped to its procedure outcome, defaulting an absent one to interactive."""
    stated = getattr(configuration, "procedure_outcome", None)
    outcomes = stated if isinstance(stated, Mapping) else {}
    return {entry.decision: outcomes.get(entry.decision, PROCEDURE_OUTCOMES[0]) for entry in spec.display_inputs}


def _tables(configuration: Recorded | Loaded) -> Tables:
    """Return the run's tables, from the record's field or from the loaded configuration's accessor."""
    stated = configuration.compute_system_tables
    return stated() if callable(stated) else stated


def _seed(value: object, rule: str) -> int:
    """Return the run's seed, refusing a value no non-negative whole number states.

    The seed is the run's one source of randomness and a drawing row's output depends on it, so a value
    that is not a whole number is refused rather than digested: two configurations whose seeds digest
    alike would be one recipe.
    """
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        raise FingerprintError(
            f"rule {rule!r} reads the run's seed, and the configuration states {value!r}: a seed is a non-negative "
            "whole number"
        )
    return value


def _own_table(tables: dict[str, object], spec: RuleSpec) -> dict[str, object] | None:
    """Return the fields of `spec`'s own table, or `None` when it names none or the run carries none of it.

    An OPTIONAL table the run was prepared without is digested as its absence rather than refused: a run
    with no `[event_frequency_assessment]` table is a run whose rules read that table's absence, and a
    refusal would make every such run unbuildable. The row's own table is the one place absence is a value,
    because it is the row's own declaration of what it reads; a FOREIGN read (`_read`) is refused instead,
    since a row that names another system's field is a row whose output depends on a value nothing stated.
    """
    if spec.configuration_table is None:
        return None
    declared = tables.get(spec.configuration_table)
    return declared if isinstance(declared, dict) else None


def _optional_table(tables: dict[str, object], name: str) -> dict[str, object] | None:
    """Return the fields of the optional table `name`, or `None` when the run was prepared without it."""
    declared = tables.get(name)
    return declared if isinstance(declared, dict) else None


def _field(tables: dict[str, object], table: str, rule: str) -> dict[str, object]:
    """Return the table `table` of the configuration's document, refusing a table the run does not carry."""
    declared = tables.get(table)
    if not isinstance(declared, dict):
        raise FingerprintError(
            f"rule {rule!r} reads the configuration table {table!r}, which the run does not carry: the run was "
            f"prepared with {', '.join(repr(name) for name in sorted(tables)) or 'no table'}"
        )
    return declared


def _read(tables: dict[str, object], name: str, rule: str) -> object:
    """Return the value `name` reads, refusing a table the run does not carry and a key the table does not hold."""
    table, _, key = name.partition(".")
    declared = _field(tables, table, rule)
    if key not in declared:
        raise FingerprintError(
            f"rule {rule!r} reads {name!r}, and the configuration's {table!r} table holds no {key!r}: it holds "
            f"{', '.join(repr(field) for field in sorted(declared))}, so a read naming another field is a setting "
            "the row claims to read and nothing states"
        )
    return declared[key]
