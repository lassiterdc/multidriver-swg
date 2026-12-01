"""Write and read the entry file: the identifiers one rule's job recorded, as one small JSON document.

A job records the published methods its body used in a process-wide scope, and the record has to survive
the job: another rule's body reads every producer's file after the run, so the file is the one place a
rule's use of a method is stated. The form is one JSON object with two keys — `format`, whose value is
`method-entries:1`, and `entries`, a list of register identifiers — written whole with sorted keys, sorted
and duplicate-free entries, an indent of two and a trailing newline, so two runs' files diff line by line
and a job that recorded nothing still writes a well-formed document (`"entries": []`).

`read_entries` is the only reader. It refuses a file that is absent, one whose bytes are not UTF-8 text at
all, one that is not JSON, one that is not one object, one whose `format` is another version, one carrying a
key this form does not name, and an `entries` value that is not a list of strings — every refusal naming the
file, because the reader's recovery is to find the producer that wrote it.

This module imports only the standard library and nothing from its own package, so the file's form can be
read wherever the package's dependencies are absent.

Not established here: that an identifier names a register entry, that the entries are sorted in the file
it reads, and that a writer wrote the file at all. A hand-edited file with its entries in another order
reads back in that order: only the writer sorts, and a reader that re-sorted would hide the edit rather
than report it.
"""

from __future__ import annotations

import json
from collections.abc import Iterable
from pathlib import Path

ENTRY_RULE = "method-entries:1"
FORMAT_KEY = "format"
ENTRIES_KEY = "entries"
KEYS = (FORMAT_KEY, ENTRIES_KEY)


class EntryFileError(Exception):
    """An entry file that is not the document this form states, refused by `read_entries` naming the file.

    One class rather than a leaf per defect: every one of them is repaired the same way, by finding the
    producer that wrote the file, and a caller routing them separately would be enumerating a list that
    grows whenever this form gains a clause.
    """


def write_entries(path: str | Path, identifiers: Iterable[str]) -> None:
    """Write `identifiers` to `path` as the entry file, sorted and without duplicates.

    The parent directory is not created: a rule's body runs after the runner created the rule's
    directory, so a missing one is a caller's mistake rather than a condition this writer repairs.
    """
    document = {FORMAT_KEY: ENTRY_RULE, ENTRIES_KEY: sorted(set(identifiers))}
    Path(path).write_text(json.dumps(document, sort_keys=True, indent=2) + "\n", encoding="utf-8")


def read_entries(path: str | Path) -> tuple[str, ...]:
    """Read the entry file at `path` as its identifiers, refusing a document that is not this form."""
    file = Path(path)
    try:
        text = file.read_text(encoding="utf-8")
    except FileNotFoundError:
        raise EntryFileError(
            f"{file}: no entry file, so the job this file belongs to either did not run or did not write one"
        ) from None
    except UnicodeDecodeError as error:
        raise EntryFileError(
            f"{file}: is not UTF-8 text ({error}), so it is not a document this form can parse"
        ) from None
    try:
        document = json.loads(text)
    except json.JSONDecodeError as error:
        raise EntryFileError(f"{file}: is not JSON ({error})") from None
    if not isinstance(document, dict):
        raise EntryFileError(f"{file}: is not one JSON object, so it names no key this form holds")
    unknown = sorted(set(document) - set(KEYS))
    if unknown:
        raise EntryFileError(
            f"{file}: carries {', '.join(repr(key) for key in unknown)}, and the form's keys are "
            f"{', '.join(repr(key) for key in KEYS)}: a key it does not name is a value no reader holds"
        )
    missing = [key for key in KEYS if key not in document]
    if missing:
        raise EntryFileError(
            f"{file}: carries no {', '.join(repr(key) for key in missing)}, and the form requires both keys"
        )
    if document[FORMAT_KEY] != ENTRY_RULE:
        raise EntryFileError(
            f"{file}: declares format {document[FORMAT_KEY]!r}, and this code reads {ENTRY_RULE!r}: the format is "
            "compared as an exact string, so a later version's file is refused rather than misread"
        )
    entries = document[ENTRIES_KEY]
    if not isinstance(entries, list) or not all(isinstance(entry, str) for entry in entries):
        raise EntryFileError(
            f"{file}: carries entries {entries!r}, and the form's entries are a list of register identifiers"
        )
    return tuple(entries)
