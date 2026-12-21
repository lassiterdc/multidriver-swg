"""Change a selection document in one validated write, keeping every byte outside what the change touches.

The selection document is written by people, by the apply command and by a delegated procedure. Each of the three
changes some part of it and leaves the rest, and the rest includes the comments and layout a person wrote. This module
is the one writer. It edits the document's text with `tomlkit`, which keeps comments, key order and spacing, and it
never replaces a document it has not first read back.

`update_selection(path, replacements)` is the general act. A key path is a tuple of TOML keys, never a dotted string,
so the justification key `"thresholds.rain"` is one segment. Each key path is set to its value, and a value of `None`
deletes the key path. The edited text is written to `{name}.partial` beside the file and checked twice: it must read
back, through `tomllib`, to exactly the values the replacements hold, and `load_selection` must accept the staged
file. Only then is it renamed over the original. A refusal removes the staged file, leaves the original bytes
unchanged, and raises `SelectionArtifactError` naming the key paths of the update.

`update_address(path, *, address, entry, evidence, writer, justification)` is the act the apply command makes. An
address is the one field an entry replaces, and every address has an AFFECTED SET: the address, the addresses that
depend on it, and the `stamp.inputs` and `justifications` records of each. The set is replaced or removed together;
nothing outside it changes. The addresses are the document's own tables:

    ("pooling", statistic)                    a `PoolingRuling`'s fields; the justification is the entry's own field
    ("statistics", event_class)               the list of statistic identifiers
    ("selection", event_class, statistic)     the one fit identifier of that class and statistic
    ("lag_supports", event_class, statistic)  the one lag-support entry of that class and statistic
    ("dependence", event_class)               the event class's dependence entry
    ("frequency", statistic, duration)        a family and optional assessment method

For `("statistics", class)` the dependent addresses are the class's `selection` identifiers and `lag_supports`
entries of each statistic the new set drops, so applying `{x}` over `{x, y}` removes the `y` ones with their records
and leaves `x` and every other class as they were. An address whose first segment is none of these tables names a
row of another target, such as the thresholds row of the main configuration: only its justification is written, in
the `justifications` table keyed by the address joined with dots, because the document holds nothing else of it.

A justification is written at the address and replaced or cleared by every write: non-blank text replaces it, and
`None` or blank text removes it. The `choice` field records `canonical_choice(entry)`, the one spelling of a choice
that a reader compares with the choice in force.

Both operations are built on `stage_selection(path, replacements) -> StagedWrite` and `stage_address(...)`, which
write and validate the `.partial` file and return a handle whose `commit()` renames it and whose `discard()` removes
it, so a caller that owes two writes can validate both before it commits either. `StagedWrite` is the one handle type
every owner of a staged write returns.

Not established: that the document's content is right, which `load_selection` judges and only for form; that two
processes do not write the same path at once, which no rename can arbitrate; and that a power failure between the
write and the rename leaves nothing behind, because the staged file is not synced.
"""

from __future__ import annotations

import difflib
import json
import os
import shutil
import tomllib
from collections.abc import Iterable, Mapping, MutableMapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import tomlkit
from tomlkit.container import Container
from tomlkit.exceptions import TOMLKitError
from tomlkit.items import AoT, Array, Item

from multidriver_swg.run_configuration.selection_artifact import (
    FitIdentifier,
    SelectionArtifactError,
    load_selection,
)

KeyPath = tuple[str, ...]

JUSTIFICATIONS = "justifications"
STAMP_INPUTS = ("stamp", "inputs")

# The selection document's tables an address can name, each with the number of segments its address holds.
_ADDRESS_LENGTH = {"pooling": 2, "statistics": 2, "selection": 3, "lag_supports": 3, "dependence": 2, "frequency": 3}


@dataclass(frozen=True)
class StagedWrite:
    """A validated proposed file beside its target: `commit()` renames it over the target, `discard()` removes it.

    `removed` lists the key paths an address update removed, so a caller can report each one.
    """

    target: Path
    staged: Path
    removed: tuple[KeyPath, ...] = ()

    def commit(self) -> None:
        """Replace the target with the staged file; a rename, so the target holds the old or the new bytes whole."""
        os.replace(self.staged, self.target)

    def discard(self) -> None:
        """Remove the staged file and leave the target as it is."""
        self.staged.unlink(missing_ok=True)


def canonical_choice(entry: object) -> str:
    """The text a justification's `choice` holds for `entry`: a string as it is, any other value as sorted JSON."""
    if isinstance(entry, str):
        return entry
    return json.dumps(_plain(entry), ensure_ascii=False, sort_keys=True)


def update_selection(path: str | Path, replacements: Mapping[KeyPath, object | None]) -> None:
    """Set each key path of `replacements` in the document at `path` and write the result, or write nothing.

    See the module docstring for the form of a key path, the checks that precede the rename and the refusal.
    """
    stage_selection(path, replacements).commit()


def stage_selection(path: str | Path, replacements: Mapping[KeyPath, object | None]) -> StagedWrite:
    """Write and validate the `.partial` file for `replacements` and return its handle; the target is unchanged."""
    target = Path(path)
    original = _read(target)
    return _stage(target, original, replacements, removed=())


def update_address(
    path: str | Path,
    *,
    address: KeyPath,
    entry: object,
    evidence: Iterable[tuple[str, str]],
    writer: str,
    justification: str | None,
) -> tuple[KeyPath, ...]:
    """Replace `address` and its affected set in one write, and return the key paths the write removed."""
    staged = stage_address(
        path, address=address, entry=entry, evidence=evidence, writer=writer, justification=justification
    )
    staged.commit()
    return staged.removed


def stage_address(
    path: str | Path,
    *,
    address: KeyPath,
    entry: object,
    evidence: Iterable[tuple[str, str]],
    writer: str,
    justification: str | None,
) -> StagedWrite:
    """The staged form of `update_address`: the validated `.partial` file and its handle; the target is unchanged.

    `entry` is the value written at the address (see the module docstring), `evidence` is each evidence record's
    run-relative path and sha256, recorded in `stamp.inputs` under the address, `writer` names who wrote the entry,
    and `justification` is the typed text. A `selection` address on a document with no `copula_input` table is
    refused before anything is staged.
    """
    target = Path(path)
    original = _read(target)
    key_path = _address(address)
    row = key_path[0]
    held = tomllib.loads(original)
    replacements: dict[KeyPath, object | None] = {}
    removed: list[KeyPath] = []
    spelling = ".".join(key_path)
    text = justification if isinstance(justification, str) and justification.strip() else None

    if row in _ADDRESS_LENGTH:
        if len(key_path) != _ADDRESS_LENGTH[row]:
            raise SelectionArtifactError(
                f"the address {key_path!r} has {len(key_path)} segments, and a {row!r} address has "
                f"{_ADDRESS_LENGTH[row]}"
            )
        if row == "selection" and not isinstance(held.get("copula_input"), dict):
            raise SelectionArtifactError(
                f"the address {key_path!r} cannot be written: the document {target} holds no copula_input table, "
                "and a selection needs copula_input.copula_input_values beside it; add that field first"
            )
        if row == "pooling":
            replacements[key_path] = _pooling_entry(key_path, entry, writer, text)
        elif row == "statistics":
            identifiers = _identifier_list(key_path, entry)
            replacements[key_path] = identifiers
            removed.extend(_drop_statistics(held, key_path[1], identifiers, replacements))
        elif row == "selection":
            replacements[("selection",)] = _replace_identifier(held, key_path, entry)
        elif row == "lag_supports":
            replacements[("lag_supports",)] = _replace_entry(held, key_path, entry, "lag_supports", _lag_matches)
        elif row == "dependence":
            replacements[("dependence",)] = _replace_entry(held, key_path, entry, "dependence", _dependence_matches)
        else:
            replacements[key_path] = _mapping_entry(key_path, entry)
    # Every address records its evidence under itself. An address of another target holds nothing but its note, and
    # the record exists to tie the note to the evidence it was written against, so it goes with the note.
    records = [{"path": record_path, "sha256": digest} for record_path, digest in evidence]
    keeps_record = bool(records) and (row in _ADDRESS_LENGTH or text is not None)
    replacements[(*STAMP_INPUTS, spelling)] = _record_array(records) if keeps_record else None

    if row != "pooling":
        replacements[(JUSTIFICATIONS, spelling)] = (
            {"writer": writer, "text": text, "choice": canonical_choice(entry)} if text is not None else None
        )
    return _stage(target, original, replacements, removed=tuple(removed))


def _address(address: object) -> KeyPath:
    if not isinstance(address, tuple) or not address or not all(isinstance(part, str) and part for part in address):
        raise SelectionArtifactError(f"the address {address!r} is not a non-empty tuple of non-empty keys")
    return address


def _pooling_entry(address: KeyPath, entry: object, writer: str, text: str | None) -> dict[str, object]:
    if not isinstance(entry, Mapping):
        raise SelectionArtifactError(f"the entry for {address!r} is {entry!r}: a pooling ruling is a table")
    ruling = {key: value for key, value in entry.items() if key not in ("writer", "justification")}
    ruling["writer"] = writer
    if text is not None:
        ruling["justification"] = text
    return ruling


def _mapping_entry(address: KeyPath, entry: object) -> dict[str, object]:
    if not isinstance(entry, Mapping):
        raise SelectionArtifactError(f"the entry for {address!r} is {entry!r}: it is a table")
    return dict(entry)


def _identifier_list(address: KeyPath, entry: object) -> list[str]:
    if isinstance(entry, str) or not isinstance(entry, Sequence) or not all(isinstance(item, str) for item in entry):
        raise SelectionArtifactError(f"the entry for {address!r} is {entry!r}: it is a list of identifiers")
    return list(entry)


def _drop_statistics(
    held: Mapping[str, Any],
    event_class: str,
    identifiers: Sequence[str],
    replacements: dict[KeyPath, object | None],
) -> list[KeyPath]:
    """Add the removals for each statistic the new set of `event_class` drops; return the removed key paths."""
    new = set(identifiers)
    old = held.get("statistics", {}).get(event_class)
    removed: list[KeyPath] = []
    if not isinstance(old, list):
        return removed
    dropped = [statistic for statistic in old if statistic not in new]
    if not dropped:
        return removed
    selection = held.get("selection", [])
    kept_selection = [item for item in selection if not _fit_of(item, event_class, dropped)]
    lag_supports = held.get("lag_supports", [])
    kept_lags = [item for item in lag_supports if not _lag_of(item, event_class, dropped)]
    if len(kept_selection) != len(selection):
        replacements[("selection",)] = kept_selection
    if len(kept_lags) != len(lag_supports):
        replacements[("lag_supports",)] = kept_lags
    for statistic in dropped:
        for row, items, belongs in (
            ("selection", selection, _fit_of),
            ("lag_supports", lag_supports, _lag_of),
        ):
            if any(belongs(item, event_class, [statistic]) for item in items):
                removed.append((row, event_class, statistic))
        spelling_suffix = f"{event_class}.{statistic}"
        for row in ("selection", "lag_supports"):
            spelling = f"{row}.{spelling_suffix}"
            replacements[(*STAMP_INPUTS, spelling)] = None
            replacements[(JUSTIFICATIONS, spelling)] = None
            if spelling in held.get("stamp", {}).get("inputs", {}):
                removed.append((*STAMP_INPUTS, spelling))
            if spelling in held.get(JUSTIFICATIONS, {}):
                removed.append((JUSTIFICATIONS, spelling))
    return removed


def _fit_of(spelling: object, event_class: str, statistics: Sequence[str]) -> bool:
    fit = FitIdentifier.parse(str(spelling))
    return fit.event_class == event_class and fit.statistic in statistics


def _lag_of(item: object, event_class: str, statistics: Sequence[str]) -> bool:
    return isinstance(item, Mapping) and item.get("class") == event_class and item.get("statistic") in statistics


def _lag_matches(item: object, address: KeyPath) -> bool:
    return _lag_of(item, address[1], [address[2]])


def _dependence_matches(item: object, address: KeyPath) -> bool:
    return isinstance(item, Mapping) and item.get("event_class") == address[1]


def _replace_identifier(held: Mapping[str, Any], address: KeyPath, entry: object) -> list[str]:
    """The `selection` list with the identifier of the address's class and statistic replaced by `entry`."""
    if not isinstance(entry, str):
        raise SelectionArtifactError(f"the entry for {address!r} is {entry!r}: it is a fit identifier spelling")
    fit = FitIdentifier.parse(entry)
    if (fit.event_class, fit.statistic) != (address[1], address[2]):
        raise SelectionArtifactError(
            f"the entry {entry!r} for {address!r} names the class {fit.event_class!r} and the statistic "
            f"{fit.statistic!r}: an address takes an identifier of its own class and statistic"
        )
    return _replace_first(list(held.get("selection", [])), entry, lambda item: _fit_of(item, address[1], [address[2]]))


def _replace_entry(held: Mapping[str, Any], address: KeyPath, entry: object, table: str, matches: Any) -> list:
    """The `table` array with the entry of the address replaced by `entry`, appended when none matches."""
    if not isinstance(entry, Mapping):
        raise SelectionArtifactError(f"the entry for {address!r} is {entry!r}: it is a table")
    if not matches(entry, address):
        raise SelectionArtifactError(
            f"the entry for {address!r} names another class or statistic than its address: write the entry of "
            "the address's own"
        )
    return _replace_first(list(held.get(table, [])), dict(entry), lambda item: matches(item, address))


def _replace_first(items: list, new: object, matches: Any) -> list:
    """`items` with the first match replaced by `new`, later matches removed, and `new` appended when none matched."""
    result: list = []
    placed = False
    for item in items:
        if matches(item):
            if not placed:
                result.append(new)
                placed = True
            continue
        result.append(item)
    if not placed:
        result.append(new)
    return result


def _record_array(records: list[dict[str, str]]) -> Array:
    """The `stamp.inputs` record of an address: an array of `{path, sha256}` inline tables."""
    array = tomlkit.array()
    for record in records:
        table = tomlkit.inline_table()
        table.update(record)
        array.append(table)
    return array


def _read(target: Path) -> str:
    """The document's text with its line endings as they are."""
    return target.read_bytes().decode("utf-8")


def _plain(value: object) -> object:
    """`value` as plain Python values, whatever `tomlkit` wrapped it in."""
    if isinstance(value, Item | Container):
        return value.unwrap()
    if isinstance(value, Mapping):
        return {key: _plain(item) for key, item in value.items()}
    if isinstance(value, list | tuple):
        return [_plain(item) for item in value]
    return value


def _same(left: object, right: object) -> bool:
    """Whether two values are equal, a mapping's key order and a NaN's identity aside."""
    if isinstance(left, Mapping) and isinstance(right, Mapping):
        return left.keys() == right.keys() and all(_same(left[key], right[key]) for key in left)
    if isinstance(left, list) and isinstance(right, list):
        return len(left) == len(right) and all(_same(a, b) for a, b in zip(left, right, strict=True))
    if isinstance(left, float) and isinstance(right, float) and left != left and right != right:
        return True
    return type(left) is type(right) and left == right


def _lookup(document: Mapping[str, Any], key_path: KeyPath) -> tuple[bool, object]:
    value: Any = document
    for key in key_path:
        if not isinstance(value, Mapping) or key not in value:
            return False, None
        value = value[key]
    return True, value


def _describe(replacements: Mapping[KeyPath, object | None]) -> str:
    return ", ".join(".".join(repr(part) for part in key_path) for key_path in replacements) or "no key path"


def _stage(
    target: Path,
    original: str,
    replacements: Mapping[KeyPath, object | None],
    *,
    removed: tuple[KeyPath, ...],
) -> StagedWrite:
    where = _describe(replacements)
    staged = target.with_name(target.name + ".partial")
    try:
        document = tomlkit.parse(original)
        for key_path, value in replacements.items():
            _apply(document, _address(key_path), value)
        text = _tidy(original, document.as_string())
    except (TOMLKitError, TypeError, ValueError) as error:
        raise SelectionArtifactError(
            f"the update of {where} cannot be written into {target}, which is left as it was: {error}"
        ) from error
    try:
        data = text.encode("utf-8")
    except UnicodeEncodeError as error:
        raise SelectionArtifactError(
            f"the update of {where} holds a lone surrogate, which no TOML file can carry, so {target} is left as it was"
        ) from error
    try:
        read_back = tomllib.loads(text)
    except tomllib.TOMLDecodeError as error:
        raise SelectionArtifactError(
            f"the update of {where} does not read back as TOML, so {target} is left as it was: {error}"
        ) from error
    for key_path, value in replacements.items():
        found, present = _lookup(read_back, key_path)
        if (value is None and found) or (value is not None and not (found and _same(present, _plain(value)))):
            raise SelectionArtifactError(
                f"the update of {where} reads back as other values than it holds at {'.'.join(key_path)!r}, "
                f"so {target} is left as it was"
            )
    try:
        staged.write_bytes(data)
        shutil.copymode(target, staged)
        load_selection(staged)
    except SelectionArtifactError as error:
        staged.unlink(missing_ok=True)
        raise SelectionArtifactError(
            f"the update of {where} leaves a document the selection reader refuses, so {target} is left as it "
            f"was: {error}"
        ) from error
    except BaseException:
        staged.unlink(missing_ok=True)
        raise
    return StagedWrite(target, staged, removed)


def _tidy(original: str, text: str) -> str:
    """`text` with the table separator an earlier insertion left removed, and in the document's own line ending.

    When the update removed the `justifications` table, the blank line that separated it from what came before is
    trailing trivia, and it goes with the table. When the original uses CRLF on most of its lines, the lines the
    update inserted (which `tomlkit` writes with a bare LF) are given CRLF too.
    """
    if "[justifications" in original and "[justifications" not in text:
        text = text.rstrip("\r\n") + ("\r\n" if text.endswith("\r\n") else "\n")
    crlf = original.count("\r\n")
    if crlf > original.count("\n") - crlf:
        text = text.replace("\r\n", "\n").replace("\n", "\r\n")
    return text


def _apply(document: MutableMapping[str, Any], key_path: KeyPath, value: object | None) -> None:
    """Set `key_path` of `document` to `value`, or delete it when `value` is None; arrays are edited in place."""
    container: Any = document
    for segment in key_path[:-1]:
        if segment not in container:
            if value is None:
                return
            container[segment] = tomlkit.table(is_super_table=True)
        container = container[segment]
        if not isinstance(container, MutableMapping):
            raise SelectionArtifactError(
                f"the key path {'.'.join(key_path)!r} cannot be set: {segment!r} holds {_plain(container)!r}, not a table"
            )
    key = key_path[-1]
    if value is None:
        container.pop(key, None)
        if key_path[0] == JUSTIFICATIONS and len(key_path) == 2 and not document.get(JUSTIFICATIONS, True):
            del document[JUSTIFICATIONS]
        return
    existing = container.get(key)
    if isinstance(value, list) and isinstance(existing, Array | AoT):
        if _sync(existing, value):
            return
        if not value and isinstance(existing, AoT):
            del container[key]
            return
    container[key] = value


def _sync(existing: Array | AoT, new: list) -> bool:
    """Make `existing` hold `new` by deleting and inserting items, so the items that stay keep their own text.

    Returns False when the kinds differ (an array of values given tables, or the reverse), which the caller then
    replaces whole.
    """
    old = [_plain(item) for item in existing]
    wants_tables = isinstance(existing, AoT)
    if any(isinstance(item, Mapping) != wants_tables for item in (*old, *new)):
        return False
    keys = lambda items: [json.dumps(item, sort_keys=True, ensure_ascii=False, default=str) for item in items]  # noqa: E731
    matcher = difflib.SequenceMatcher(a=keys(old), b=keys(new), autojunk=False)
    for tag, old_start, old_end, new_start, new_end in reversed(matcher.get_opcodes()):
        if tag == "equal":
            continue
        for index in reversed(range(old_start, old_end)):
            del existing[index]
        for offset, item in enumerate(new[new_start:new_end]):
            existing.insert(old_start + offset, tomlkit.item(item) if wants_tables else item)
    return True


__all__ = [
    "JUSTIFICATIONS",
    "STAMP_INPUTS",
    "KeyPath",
    "StagedWrite",
    "canonical_choice",
    "stage_address",
    "stage_selection",
    "update_address",
    "update_selection",
]
