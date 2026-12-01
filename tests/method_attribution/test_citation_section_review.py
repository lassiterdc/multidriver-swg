"""Independent tests of the citation record, its section and the attribution body, written against DR-16.

The arms ask what the record's and the section's own tests leave open: the date comparison behind the word
"independently", the escaping of every printed value, a record's entry order on the way to disk, the reader's
refusals at the edges of the rule string, and the attribution body run over real producer directories — what
it reads, what it refuses, what it writes, and that two runs write the same bytes.
"""

from __future__ import annotations

import json
from html.parser import HTMLParser
from pathlib import Path

import pytest

import multidriver_swg
from multidriver_swg.method_attribution import (
    AttributionError,
    load,
    scan,
    write_entries,
)
from multidriver_swg.method_attribution import resolution as resolution_module
from multidriver_swg.method_attribution.citation_record import (
    RECORD_RULE,
    CitationRecordError,
    read_record,
    write_record,
)
from multidriver_swg.method_attribution.citation_section import render
from multidriver_swg.workflow import graph

ENTRY_FILE = "method_entries.json"
PACKAGE_DIRECTORY = Path(multidriver_swg.__file__).resolve().parent
HEADER = 'rule = "method-register"\nschema = "1.0"\ncontent_revision = 4\n'


def _converging(first: str, issued: list[int]) -> dict[str, object]:
    """One `converges-with` row of a record: first implemented on `first`, the work issued on `issued`."""
    return {
        "id": "a-work",
        "disposition": "CITED",
        "grounds": [],
        "policy": "unconditional",
        "relation": "converges-with",
        "first_implemented": first,
        "first_implementation": "the 1950 note",
        "equations": [],
        "bound": 0,
        "conforming": 0,
        "producers": [],
        "bibliographic": {"title": "T", "author": [{"family": "A"}], "issued": {"date-parts": [issued]}},
    }


@pytest.mark.parametrize(
    ("first", "issued", "earned"),
    [
        ("1950-01-31", [1958], True),
        ("1957-12-31", [1958], True),
        ("1958-01-31", [1958, 6], True),
        ("1958-05-31", [1958, 6, 15], True),
        ("1958-06-14", [1958, 6, 15], True),
        ("1958-06-15", [1958, 6, 15], False),
        ("1958-06-16", [1958, 6, 15], False),
        ("1958-07-01", [1958, 6], False),
        ("1958-01-31", [1958], False),
        ("1960-01-31", [1958], False),
    ],
)
def test_independently_is_earned_when_the_first_implementation_precedes_the_issued_date(
    first: str, issued: list[int], earned: bool
):
    """Property: the word appears exactly when `first_implemented` precedes the work's `issued` date, to the precision the date states.

    Class: the comparison DR-16 states: the first implementation "precedes its `issued` date". Why: a work
    issued in June of a year and a first implementation in January of that year are in one year and are
    still in the order the word names; a comparison of years alone withholds the word from a row that earned
    it, and the register states months and days precisely so that the order can be read. Killed by: a
    comparison of the first four characters only.
    """
    page = render({"entries": [_converging(first, issued)]})

    assert ("independently, first implemented" in page) is earned, (first, issued)


@pytest.mark.parametrize("first", ["²", "1950-0²", "¹⁹⁵⁰-01-31", "١٩٤٠-01-01"])
def test_a_first_implemented_that_is_not_an_ascii_iso_date_neither_raises_nor_earns_the_word(first: str):
    """Property: the renderer never raises on a text that merely looks numeric, and such a text earns nothing.

    Class: a `first_implemented` value that `str.isdigit` admits but that is not an ISO date (a superscript
    digit, a digit of another script). Why: `render` is a function of the record alone and its own contract
    is that a date the entry does not state earns nothing; `"²".isdigit()` is true and `int("²")` raises, so
    a record read from disk takes the whole section down. Killed by: a digit test that is `isdigit` rather
    than ASCII-only.
    """
    page = render({"entries": [_converging(first, [2000])]})

    assert "independently, first implemented" not in page


@pytest.mark.parametrize("issued", [[2020, None], [2020, 6.0], [2020, "x"]])
def test_a_year_is_still_printed_when_a_later_part_of_the_issued_date_is_unreadable(issued: list[object]):
    """Property: an `issued` date whose year is readable prints the year whatever its month or day holds.

    Class: a CSL date-parts list with a later part that is not a whole number. Why: the reference's year
    segment depends only on the first part; discarding the whole date for a bad month drops a stated year
    from the reference and withholds the word from a row that earned it at the precision the year states.
    Killed by: a date reader that returns nothing when any part is unreadable.
    """
    entry = {**_converging("1950-01-31", issued), "id": "x-work"}
    entry["bibliographic"] = {**entry.get("bibliographic", {}), "title": "A title"}
    page = render({"entries": [entry]})

    assert "(2020)" in page
    assert "independently, first implemented 1950-01-31" in page


def test_a_date_part_of_thousands_of_digits_neither_raises_nor_earns_the_word():
    """Property: `render` never raises on an ASCII digit string too long for `int`, and the date earns nothing.

    Class: an ASCII-digit date piece beyond the interpreter's integer-string limit (4300 digits). Why: the
    renderer's contract is that a date it cannot read earns nothing; `int` of such a string raises
    `ValueError`, so a record with one such value takes the whole section down. Killed by: a `_whole_number`
    that converts every ASCII digit string without bounding its length.
    """
    long_digits = "1" * 5000

    assert "independently, first implemented" not in render({"entries": [_converging(long_digits, [2000])]})
    assert "independently, first implemented" not in render(
        {
            "entries": [
                {**_converging("1950-01-01", [2000]), "bibliographic": {"issued": {"date-parts": [[long_digits]]}}}
            ]
        }
    )


def test_the_word_appears_beside_the_date_and_the_artifact_and_nowhere_else():
    """Property: an earning row prints the date and the artifact next to the word, and the page names it once."""
    page = render({"entries": [_converging("1950-01-31", [1958])]})

    assert page.count("independently, first implemented") == 1
    assert "independently, first implemented 1950-01-31 in the 1950 note" in page


@pytest.mark.parametrize("field", ["disposition", "policy", "id"])
def test_every_value_printed_in_a_row_is_escaped(field: str):
    """Property: a markup character in any row value is printed as text, whether or not the row has grounds.

    Class: a record read from a file, which a reader of the page does not control. Why: the page is rendered
    from the record alone, and a value the record carries is not this module's own; one unescaped field is
    enough to put markup in the page. Killed by: escaping the grounds and the reference but printing the
    disposition's own text as it stands.
    """
    row = _converging("1950-01-31", [1958])
    row[field] = "<script>alert(1)</script>"
    for grounds in ([], ["status not readable"]):
        page = render({"entries": [{**row, "grounds": grounds}]})

        assert "<script>" not in page, (field, grounds)
        assert "&lt;script&gt;" in page


def test_every_other_printed_value_of_the_record_is_escaped():
    """Property: the counts, the statements, the legend, a producer, a ground and a reference field print as text."""
    row = _converging("1950-01-31", [1958])
    row["producers"] = ["<i>rule</i>"]
    row["grounds"] = ["<b>ground</b>"]
    row["bound"] = "<u>1</u>"
    row["bibliographic"] = {
        "title": "<em>t</em>",
        "author": [{"family": "<a>", "given": "<g>"}],
        "issued": {"date-parts": [[1958]]},
        "DOI": "<d>",
    }
    page = render(
        {
            "entries": [row],
            "tag_count": "<t>",
            "modules_scanned": "<m>",
            "unmeasured": ["<x>"],
            "relation_mapping": "<legend>",
        }
    )

    for marker in ("<i>", "<b>", "<u>", "<em>", "<a>", "<g>", "<d>", "<t>", "<m>", "<x>", "<legend>"):
        assert marker not in page, marker


class _Balanced(HTMLParser):
    """Records whether every tag the page opens is closed."""

    VOID = {"meta", "br", "hr", "img", "link", "input"}

    def __init__(self) -> None:
        super().__init__()
        self.stack: list[str] = []
        self.unbalanced = False

    def handle_starttag(self, tag, attrs):
        if tag not in self.VOID:
            self.stack.append(tag)

    def handle_endtag(self, tag):
        if not self.stack or self.stack.pop() != tag:
            self.unbalanced = True


def test_the_page_is_balanced_and_an_empty_record_still_renders_three_headings():
    """Property: a record with no entry and no other key renders a balanced page holding the three headings."""
    page = render({})
    parser = _Balanced()
    parser.feed(page)

    assert not parser.unbalanced and parser.stack == []
    for heading in (
        "Methods taken from these works",
        "Methods that match these works and were not taken from them",
        "Works whose relation to the code is not recorded",
    ):
        assert heading in page
    assert page.startswith("<!DOCTYPE html>") and page.endswith("\n")


def test_a_row_with_every_key_missing_renders_and_a_non_mapping_entry_is_skipped():
    """Property: the renderer never raises on an entry with no keys, and drops what is not an object."""
    page = render({"entries": [{}, "x", 3, None]})

    assert page.count("<tr>") == 4  # three header rows and the one entry


def test_a_page_is_a_function_of_the_record_alone():
    """Property: two renders of one record are one string, and the row order follows the record's order."""
    first, second = _converging("1950-01-31", [1958]), {**_converging("1950-01-31", [1958]), "id": "b-work"}
    record = {"entries": [first, second]}

    assert render(record) == render(json.loads(json.dumps(record)))
    page = render(record)
    assert page.index("a-work") < page.index("b-work")


def test_a_record_written_with_entries_out_of_order_is_stored_in_identifier_order(tmp_path: Path):
    """Property: `write_record` stores the entries ordered by identifier, as DR-16 states for the writer.

    Class: the writer's own contract, apart from the builder's. Why: the design lists "entries ordered by
    identifier" among what `write_record` does, so a caller that hands it a record built another way still
    writes the stable form that two runs diff. Killed by: a writer that serialises what it is given.
    """
    path = tmp_path / "record.json"
    ordered = {"rule": RECORD_RULE, "entries": [{"id": "a-work"}, {"id": "b-work"}]}
    reversed_ = {"rule": RECORD_RULE, "entries": [{"id": "b-work"}, {"id": "a-work"}]}

    write_record(path, reversed_)
    assert [entry["id"] for entry in json.loads(path.read_text(encoding="utf-8"))["entries"]] == ["a-work", "b-work"]
    write_record(path, ordered)
    assert [entry["id"] for entry in json.loads(path.read_text(encoding="utf-8"))["entries"]] == ["a-work", "b-work"]


@pytest.mark.parametrize(
    "rule",
    [
        "",
        "method-citations",
        "method-citations:",
        "method-citations:2.0",
        "method-citations:10.0",
        "method-citations:one.0",
        "method-citations:0.9",
        "method-citation:1.0",
        "METHOD-CITATIONS:1.0",
        " ",
        None,
        1,
        ["method-citations:1.0"],
    ],
)
def test_the_reader_refuses_every_rule_that_is_not_the_form_with_its_major(tmp_path: Path, rule: object):
    """Property: any rule string other than the name with MAJOR 1 is refused as `CitationRecordError` naming the file."""
    path = tmp_path / "named_record.json"
    path.write_text(json.dumps({"rule": rule, "entries": []}), encoding="utf-8")

    with pytest.raises(CitationRecordError, match="named_record.json"):
        read_record(path)


@pytest.mark.parametrize("rule", ["method-citations:1.0", "method-citations:1.1", "method-citations:1.12"])
def test_the_reader_admits_every_minor_of_major_one_and_returns_an_unknown_key(tmp_path: Path, rule: str):
    """Property: a 1.x record reads, and a key this version does not know comes back with the ones it does."""
    path = tmp_path / "record.json"
    path.write_text(json.dumps({"rule": rule, "entries": [], "later_key": {"a": 1}}), encoding="utf-8")

    assert read_record(path)["later_key"] == {"a": 1}


def test_the_row_declares_both_outputs_and_only_the_section_is_a_report_item():
    """Property: the attribution row's outputs are the record then the section, and its one report item is the section."""
    row = next(spec for spec in graph.GRAPH if spec.name == "method_attribution")

    assert row.outputs == ("method_citations.json", "citation_section.html")
    assert [item.output for item in row.report_items] == ["citation_section.html"]


class _Identity:
    """The one field of the runner's identity that the body reads."""

    code_version = "abc1234"


class _Context:
    """The context the attribution body reads: inputs, outputs and identity."""

    def __init__(self, inputs, outputs):
        self.inputs = tuple(Path(item) for item in inputs)
        self.outputs = tuple(Path(item) for item in outputs)
        self.identity = _Identity()


def _register_file(tmp_path: Path, *identifiers: str) -> Path:
    """A register file holding one unconditional entry per identifier, in the order given."""
    tables = "".join(
        "\n[[entry]]\n"
        f'id = "{name}"\ntype = "book"\ntitle = "Title of {name}"\nauthor = [{{ family = "A", given = "B" }}]\n'
        'issued = { date-parts = [[1958]] }\nURL = "https://example.org/x"\n'
        'policy = "on-exercise"\nequations = []\nrelation = "derived-from"\nbasis = "the fit is his"\n'
        for name in identifiers
    )
    path = tmp_path / "method_register.toml"
    path.write_text(HEADER + tables, encoding="utf-8")
    return path


def _run(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, register: Path, producers: dict[str, list[str] | None]):
    """Run the attribution body over `producers`, a name mapped to its recorded identifiers or None for no file."""
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(resolution_module, "load", lambda path=register: load(path))
    inputs = []
    for name, identifiers in producers.items():
        (tmp_path / name).mkdir(exist_ok=True)
        inputs.append(f"{name}/artifact.bin")
        if identifiers is not None:
            write_entries(tmp_path / name / ENTRY_FILE, identifiers)
    (tmp_path / "method_attribution").mkdir(exist_ok=True)
    outputs = ["method_attribution/method_citations.json", "method_attribution/citation_section.html"]
    resolution_module.attribute_run(_Context(inputs, outputs), entry_file=ENTRY_FILE, toolkit_version="9.9.9")
    return tmp_path / outputs[0], tmp_path / outputs[1]


def test_the_body_reads_every_producers_entry_file_and_writes_the_record_then_the_section(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    """Property: the union of every producer's entry file is in the record, with the producers named, and the section shows it."""
    register = _register_file(tmp_path, "a-work", "b-work", "c-work")

    record_path, section_path = _run(
        tmp_path, monkeypatch, register, {"rule_one": ["a-work"], "rule_two": ["a-work", "c-work"], "rule_three": []}
    )
    record = read_record(record_path)

    assert record["rule"] == RECORD_RULE
    assert [(entry["id"], entry["producers"]) for entry in record["entries"]] == [
        ("a-work", ["rule_one", "rule_two"]),
        ("c-work", ["rule_two"]),
    ]
    assert record["register_schema"] == "1.0" and record["register_content_revision"] == 4
    assert record["toolkit_version"] == "9.9.9" and record["code_version"] == "abc1234"
    assert record["status_table"] == "absent"
    assert "rule_one, rule_two" in section_path.read_text(encoding="utf-8")
    assert "b-work" not in section_path.read_text(encoding="utf-8")


def test_the_body_counts_the_packages_tags_and_modules(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    """Property: `tag_count` and `modules_scanned` are the scan's two figures over the imported package's own directory."""
    register = _register_file(tmp_path)

    record_path, _ = _run(tmp_path, monkeypatch, register, {"rule_one": []})
    record = read_record(record_path)
    scanned = scan(PACKAGE_DIRECTORY)

    assert record["tag_count"] == len(scanned.tags)
    assert record["modules_scanned"] == scanned.modules_parsed > 0
    assert record["entries"] == []


def test_a_producer_with_no_entry_file_refuses_the_run_naming_it_and_writes_nothing(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    """Property: an absent entry file is refused naming its producer, before either output is written."""
    register = _register_file(tmp_path, "a-work")

    with pytest.raises(AttributionError, match="silent_rule"):
        _run(tmp_path, monkeypatch, register, {"rule_one": ["a-work"], "silent_rule": None})

    assert not (tmp_path / "method_attribution" / "method_citations.json").exists()
    assert not (tmp_path / "method_attribution" / "citation_section.html").exists()


@pytest.mark.parametrize(
    "text",
    [
        "",
        "not json",
        '{"format": "method-entries:2", "entries": []}',
        '{"format": "method-entries:1", "entries": [], "extra": 1}',
        '{"format": "method-entries:1", "entries": [1]}',
        '{"entries": ["a-work"]}',
    ],
)
def test_an_entry_file_that_is_not_the_form_refuses_the_run_naming_the_producer(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, text: str
):
    """Property: an unreadable or another-version entry file refuses the run, naming the producer, and writes no output."""
    register = _register_file(tmp_path, "a-work")
    (tmp_path / "stale_rule").mkdir()
    (tmp_path / "stale_rule" / ENTRY_FILE).write_text(text, encoding="utf-8")

    with pytest.raises(AttributionError, match="stale_rule"):
        _run(tmp_path, monkeypatch, register, {"fine_rule": ["a-work"], "stale_rule": None})

    assert not (tmp_path / "method_attribution" / "method_citations.json").exists()


def test_an_identifier_the_register_lacks_refuses_the_run_and_writes_nothing(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    """Property: a recorded identifier with no register entry is refused naming it and its producer, with no output."""
    register = _register_file(tmp_path, "a-work")

    with pytest.raises(AttributionError, match="ghost-work"):
        _run(tmp_path, monkeypatch, register, {"rule_one": ["ghost-work"]})

    assert not (tmp_path / "method_attribution" / "method_citations.json").exists()


def test_a_register_with_a_finding_refuses_the_run_before_any_producer_is_read(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    """Property: an out-of-order register refuses with its finding, even when a producer's file is also absent."""
    path = tmp_path / "method_register.toml"
    path.write_text(
        HEADER + _register_file(tmp_path, "b-work", "a-work").read_text(encoding="utf-8").replace(HEADER, ""),
        encoding="utf-8",
    )

    with pytest.raises(AttributionError, match="sorted"):
        _run(tmp_path, monkeypatch, path, {"silent_rule": None})


def test_two_runs_over_the_same_inputs_write_the_same_bytes(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    """Property: the record and the section of a second run are byte-identical to the first's."""
    register = _register_file(tmp_path, "a-work", "b-work")
    producers = {"rule_one": ["b-work"], "rule_two": ["a-work"]}

    first = [path.read_bytes() for path in _run(tmp_path, monkeypatch, register, producers)]
    second = [path.read_bytes() for path in _run(tmp_path, monkeypatch, register, producers)]

    assert first == second
    text = first[0].decode("utf-8")
    assert text.endswith("}\n") and "\r" not in text


def test_the_word_appears_only_on_an_earning_row_and_not_in_the_legend_or_anywhere_else():
    """Property: a page with no earning row does not contain the word at all, the legend included.

    Class: DR-16's sentence that the word "independently" appears only on a `converges-with` row whose first
    implementation precedes its `issued` date. Why: a reader who searches the page for the word, or a check
    that counts it, must find it only where it is earned; a legend that states the relation mapping with the
    word in it prints the word on every page. Killed by: a legend or a count line carrying the word.
    """
    assert "independently" not in render({})
    assert "independently" not in render({"entries": [_converging("1960-01-31", [1958])]})
    assert "independently" not in render(
        {"entries": [{**_converging("1950-01-31", [1958]), "relation": "derived-from"}]}
    )
