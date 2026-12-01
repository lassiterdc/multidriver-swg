"""Tests of the entry file's writer and reader: the document's exact bytes, the round trip, and each refusal.

The file is the one place a rule's job states which published methods its body used, and another rule's body
reads it after the run. So the writer's bytes are asserted exactly — sorted keys, sorted duplicate-free
entries, an indent of two, a trailing newline — because a reader that diffed two runs' files line by line is
what the form buys, and every refusal names the file it read.
"""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from multidriver_swg.method_attribution import EntryFileError, read_entries, write_entries
from multidriver_swg.method_attribution import entries as entries_module


def _written(tmp_path: Path, identifiers: tuple[str, ...]) -> Path:
    """Write `identifiers` as an entry file under `tmp_path` and return its path."""
    path = tmp_path / "method_entries.json"
    write_entries(path, identifiers)
    return path


def test_a_round_trip_returns_a_sorted_duplicate_free_tuple(tmp_path: Path):
    """Property: the identifiers read back sorted and without duplicates, whatever order the writer was given.

    Class: a body that recorded the same method twice, and one that recorded several out of order. Why: the
    set semantics are the scope's, the file's order is the writer's, and a reader that returned the argument
    order would make the file's bytes depend on the order calls happened to run. Killed by: a writer that
    serialises its argument unchanged. Second correct implementation: sorting at read rather than at write,
    which this arm cannot tell apart — the byte arm below can.
    """
    path = _written(tmp_path, ("b-work", "a-work", "b-work"))

    assert read_entries(path) == ("a-work", "b-work")


def test_the_file_is_one_object_with_sorted_keys_two_space_indent_and_a_trailing_newline(tmp_path: Path):
    """Property: the bytes are `{"entries": [...], "format": "method-entries:1"}` indented by two, sorted, and newline-terminated.

    Class: the form every reader and every hand edit meets. Why: the file is read by a person as often as by
    code, and a form whose keys or indentation moved between runs would make two runs' files read as a
    difference in what they recorded. Killed by: `json.dumps` without `sort_keys` or `indent`, or a write
    that omits the trailing newline. Second correct implementation: any serialisation producing these bytes.
    """
    path = _written(tmp_path, ("a-work",))

    assert (
        path.read_text(encoding="utf-8") == '{\n  "entries": [\n    "a-work"\n  ],\n  "format": "method-entries:1"\n}\n'
    )


def test_a_job_that_recorded_nothing_writes_the_empty_entry_file(tmp_path: Path):
    """Property: no identifiers writes a well-formed document whose entries are an empty list, and it reads back empty.

    Class: a rule whose body called no tagged function, which is every row of the shipped graph. Why: the
    file's EXISTENCE is what says the job ran and recorded nothing, so an absent file would be
    indistinguishable from a job that never ran. Killed by: a writer that skips the write for an empty
    collection.
    """
    path = _written(tmp_path, ())

    assert json.loads(path.read_text(encoding="utf-8")) == {"format": "method-entries:1", "entries": []}
    assert read_entries(path) == ()


def test_an_absent_file_is_refused_naming_it(tmp_path: Path):
    """Property: reading a path with no file raises `EntryFileError` whose message carries the path."""
    path = tmp_path / "absent.json"

    with pytest.raises(EntryFileError) as raised:
        read_entries(path)

    assert str(path) in str(raised.value)


@pytest.mark.parametrize(
    ("body", "expected"),
    [
        ('{"format": "method-entries:2", "entries": []}', "method-entries:2"),
        ('{"format": "method-entries:1", "entries": [], "note": "x"}', "note"),
        ('{"format": "method-entries:1", "entries": ["a-work", 5]}', "5"),
        ('{"format": "method-entries:1", "entries": "a-work"}', "a-work"),
        ('{"format": "method-entries:1"}', "entries"),
        ('{"entries": []}', "format"),
        ("[1, 2]", "one JSON object"),
        ("{not json", "not JSON"),
    ],
)
def test_an_absent_key_a_wrong_format_an_extra_key_and_a_non_string_entry_are_each_refused(
    tmp_path: Path, body: str, expected: str
):
    """Property: each malformed document raises `EntryFileError` naming the file and the defect, and nothing is returned.

    Class: every clause the form states, broken one at a time, plus the two documents that are not objects.
    Why: a reader that returned what it could would hand a run a partial set of methods as if it were the
    whole one, and the run would publish a citation section missing a method it used. Killed by: a reader
    that checks only the format, or that returns the entries it could parse.
    """
    path = tmp_path / "method_entries.json"
    path.write_text(body, encoding="utf-8")

    with pytest.raises(EntryFileError) as raised:
        read_entries(path)

    assert str(path) in str(raised.value)
    assert expected in str(raised.value)


def test_a_hand_edited_order_is_read_as_written(tmp_path: Path):
    """Property: a file whose entries are not sorted reads back in the order it states.

    Class: a hand edit, which is the one way a file leaves the writer. Why: the writer sorts and the reader
    does not, so a reader that re-sorted would hide an edit rather than report it — the reader's contract is
    the form, and the order is the writer's discipline. Killed by: a reader that sorts or de-duplicates.
    """
    path = tmp_path / "method_entries.json"
    path.write_text('{"format": "method-entries:1", "entries": ["b-work", "a-work", "b-work"]}\n', encoding="utf-8")

    assert read_entries(path) == ("b-work", "a-work", "b-work")


def test_the_rule_literal_and_the_key_names_are_the_form_it_states(tmp_path: Path):
    """Property: the module's rule literal and key names are the ones a written document carries.

    Class: the constants a hand-written file and a later version's reader both depend on. Why: the rule
    string is compared as an exact string rather than parsed, so a literal that disagreed with the document
    would make every file this writer produces unreadable to this reader. Killed by: a rule literal or a key
    name that disagrees with the bytes written.
    """
    document = json.loads(_written(tmp_path, ("a-work",)).read_text(encoding="utf-8"))

    assert entries_module.ENTRY_RULE == "method-entries:1"
    assert entries_module.KEYS == ("format", "entries")
    assert document[entries_module.FORMAT_KEY] == entries_module.ENTRY_RULE
    assert set(document) == set(entries_module.KEYS)
