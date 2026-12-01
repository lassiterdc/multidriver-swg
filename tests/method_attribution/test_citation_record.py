"""Tests of the citation record: the document a run writes, and the reader that accepts a later MINOR of its form.

The record is what the section is rendered from, so its keys are asserted as a set and its values against the
inputs one arm hands it. The reader's arms are about the two things it decides: whether a document is a record
at all, and whether its MAJOR is the one this code reads.
"""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from multidriver_swg.method_attribution import (
    Author,
    CitationRecordError,
    Disposition,
    Entry,
    build_record,
    read_record,
    write_record,
)
from multidriver_swg.method_attribution import citation_record as record_module

ENTRY = Entry(
    id="gumbel-19-58",
    type="article-journal",
    title="Statistics of Extremes",
    author=(Author("Gumbel", "E. J."),),
    issued=(1958,),
    policy="unconditional",
    equations=("E-01",),
    DOI="10.1214/aoms/1177705677",
    container_title="The Annals of Mathematical Statistics",
)
OTHER = Entry(
    id="a-work",
    type="book",
    title="Another Work",
    author=(Author("Author"),),
    issued=(1900,),
    policy="on-exercise",
    equations=(),
    relation="derived-from",
    basis="the fit is theirs",
)
BIBLIOGRAPHIC = {
    "gumbel-19-58": {"type": "article-journal", "title": "Statistics of Extremes", "issued": {"date-parts": [[1958]]}},
}


def _disposition(entry: Entry, grounds: tuple[str, ...] = ()) -> Disposition:
    """One disposition of `entry`, its counts following from its grounds as the resolution's do."""
    return Disposition(
        entry=entry,
        producers=("a_rule",),
        grounds=grounds,
        bound=len(entry.equations),
        conforming=len(entry.equations) - len(grounds),
    )


def _record(dispositions: tuple[Disposition, ...] = (_disposition(ENTRY),)) -> dict[str, object]:
    """A record over `dispositions`, its header and counts fixed for the whole file."""
    return build_record(
        register_schema="1.0",
        register_content_revision=1,
        toolkit_version="0.2.0.dev0",
        code_version="0" * 40,
        tag_count=7,
        modules_scanned=41,
        status_table="absent",
        dispositions=dispositions,
        bibliographic=BIBLIOGRAPHIC,
    )


def test_the_record_carries_every_key_the_form_states_and_no_time_host_or_job_value():
    """Property: the record's keys are exactly the form's, and no value names a time, a host or a job.

    Class: one run's record over one entry. Why: the record is what the section renders and what a reader takes
    the values from, so a key the form does not name is a value nobody reads, and a time or a host in it would
    make two runs of one copy write different bytes. Killed by: adding a value read from the clock or the
    environment, or omitting a key the form states.
    """
    record = _record()

    assert set(record) == {
        "rule",
        "register_schema",
        "register_content_revision",
        "toolkit_version",
        "code_version",
        "relation_mapping",
        "tag_count",
        "modules_scanned",
        "unmeasured",
        "status_table",
        "entries",
    }
    assert record["rule"] == "method-citations:1.0"
    assert record["register_schema"] == "1.0"
    assert record["register_content_revision"] == 1
    assert record["tag_count"] == 7
    assert record["modules_scanned"] == 41
    assert record["status_table"] == "absent"
    assert record["unmeasured"] == list(record_module.UNMEASURED)
    assert len(record_module.UNMEASURED) == 3
    assert "usesMethodIn" in str(record["relation_mapping"])


def test_an_entry_carries_its_register_fields_its_disposition_its_counts_and_its_producers():
    """Property: each entry object holds the form's thirteen keys, the disposition's grounds, the counts and the bibliographic object.

    Class: one blocked entry. Why: the section renders a row from this object alone, so a field the row shows and
    the object omits would have to be read from the register a second time. Killed by: dropping the grounds or
    the bibliographic object.
    """
    record = _record((_disposition(ENTRY, ("blocking set: E-01 DIVERGENT BOUND",)),))

    (entry,) = record["entries"]  # type: ignore[misc]

    assert set(entry) == {
        "id",
        "disposition",
        "grounds",
        "policy",
        "relation",
        "basis",
        "first_implemented",
        "first_implementation",
        "equations",
        "bound",
        "conforming",
        "producers",
        "bibliographic",
    }
    assert entry["id"] == "gumbel-19-58"
    assert entry["disposition"] == "EXERCISED-BUT-BLOCKED"
    assert entry["grounds"] == ["blocking set: E-01 DIVERGENT BOUND"]
    assert entry["bound"] == 1 and entry["conforming"] == 0
    assert entry["producers"] == ["a_rule"]
    assert entry["bibliographic"] == BIBLIOGRAPHIC["gumbel-19-58"]


def test_the_entries_are_ordered_by_identifier_whatever_order_they_arrive_in():
    """Property: `build_record` orders its entries by identifier, so two runs of the same set write the same bytes.

    Class: two entries handed over in reverse order. Why: the dispositions carry the register's order, and the
    record is compared byte for byte between runs. Killed by: keeping the caller's order.
    """
    record = _record((_disposition(OTHER), _disposition(ENTRY)))

    assert [entry["id"] for entry in record["entries"]] == ["a-work", "gumbel-19-58"]  # type: ignore[union-attr]


def test_the_written_file_is_sorted_indented_and_newline_terminated(tmp_path: Path):
    """Property: the bytes are one JSON object, sorted by key, indented by two, ending in a newline.

    Class: the persisted form every reader meets. Why: a reader diffs two runs' records line by line, and a form
    whose key order moved between runs would read as a difference in what the run recorded. Killed by:
    `json.dumps` without `sort_keys` or `indent`.
    """
    path = tmp_path / "method_citations.json"

    write_record(path, _record())

    text = path.read_text(encoding="utf-8")
    assert text.endswith("}\n")
    assert text.splitlines()[1].startswith('  "code_version"')
    assert json.loads(text)["rule"] == "method-citations:1.0"


def test_a_record_round_trips_and_a_later_minor_key_travels_back(tmp_path: Path):
    """Property: `read_record` returns the document it read, including a key this version does not know.

    Class: a 1.1 record carrying one field this code has never seen. Why: the MAJOR is what a reader refuses, so
    a MINOR's addition is data a reader carries rather than data it drops. Killed by: rebuilding a record from
    the keys this version knows.
    """
    path = tmp_path / "method_citations.json"
    document = {**_record(), "rule": "method-citations:1.1", "future_note": "added by a later minor"}
    path.write_text(json.dumps(document), encoding="utf-8")

    assert read_record(path) == document


@pytest.mark.parametrize(
    ("document", "expected"),
    [
        ({"entries": []}, "no rule"),
        ({"rule": "method-citations:2.0", "entries": []}, "2.0"),
        ({"rule": "something-else:1.0", "entries": []}, "something-else"),
        ({"rule": "", "entries": []}, "no rule"),
        ([1, 2], "one JSON object"),
    ],
)
def test_a_record_with_no_rule_with_another_major_or_another_name_is_refused(
    tmp_path: Path, document: object, expected: str
):
    """Property: each document that is not this form raises `CitationRecordError` naming the file and the defect.

    Class: a document with no rule, one a MAJOR ahead, one naming another form, an empty rule, and one that is
    not an object. Why: a reader that accepted them would render a section from values it does not understand.
    Killed by: reading `rule` and comparing nothing. Second correct implementation: parsing the rule with a
    regular expression.
    """
    path = tmp_path / "method_citations.json"
    path.write_text(json.dumps(document), encoding="utf-8")

    with pytest.raises(CitationRecordError) as raised:
        read_record(path)

    assert str(path) in str(raised.value)
    assert expected in str(raised.value)


def test_a_record_that_is_not_text_or_not_json_is_refused_naming_the_file(tmp_path: Path):
    """Property: bytes that are not UTF-8, and text that is not JSON, each raise naming the file.

    Class: the two ways a written file is unreadable. Why: the reader's recovery is the file, and a bare decode
    or parse error names a codec or a position instead.
    """
    binary = tmp_path / "binary.json"
    binary.write_bytes(b"\xff\xfe\x00{")
    text = tmp_path / "text.json"
    text.write_text("{not json", encoding="utf-8")

    for path in (binary, text):
        with pytest.raises(CitationRecordError) as raised:
            read_record(path)
        assert str(path) in str(raised.value)


def test_the_rule_literals_are_the_form_the_reader_compares():
    """Property: `RECORD_RULE` is `method-citations:1.0`, its name and MAJOR are derived from it, and the status values are `read` and `absent`.

    Class: the constants a later version's reader compares against. Killed by: a literal that disagrees with the
    name and MAJOR derived from it.
    """
    assert record_module.RECORD_RULE == "method-citations:1.0"
    assert (record_module.RECORD_NAME, record_module.RECORD_MAJOR) == ("method-citations", "1")
    assert (record_module.STATUS_READ, record_module.STATUS_ABSENT) == ("read", "absent")
