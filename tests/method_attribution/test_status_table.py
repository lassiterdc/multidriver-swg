"""Tests of the published status table's reader: what it returns, and every value it refuses.

The table is produced by another system and read here, so the reader's whole job is to be exact about the two
things it can know: whether a document is the table's form, and whether a value the published vocabulary
accepts is the value the BLOCKING SET decision is made from. Every refusal names the file and, for a value,
the equation and the value itself, because the producer that wrote it is what the reader's recovery is.
"""

from __future__ import annotations

import json
from pathlib import Path

import pytest

import multidriver_swg.conformance as conformance
from multidriver_swg.conformance.status import Status, is_blocking
from multidriver_swg.conformance.taxonomy import Binding, DivergenceClass, Verdict
from multidriver_swg.method_attribution import AttributionError, read_status_table
from multidriver_swg.method_attribution import status_table as status_module

BOUND_CONFORMING = {"verdict": "CONFORMING", "binding": "BOUND", "defect_list": []}
CROSS_REPO_CONFORMING = {"verdict": "CONFORMING", "binding": "CROSS-REPO", "defect_list": []}


def _table(tmp_path: Path, document: object) -> Path:
    """Write `document` as JSON under `tmp_path` and return its path."""
    path = tmp_path / "equation_status.json"
    path.write_text(json.dumps(document), encoding="utf-8")
    return path


def test_an_absent_table_reads_as_none_rather_than_failing(tmp_path: Path):
    """Property: a path with no file returns `None`, and the shipped path holds no table at this chunk.

    Class: a checkout where the conformance check has not run, which is every run before that check does.
    Why: the run must still finish, and it says what it could not read in its own record rather than failing
    at the read; a reader that raised here would stop a run over a file another system produces. Killed by: a
    reader that returns an empty mapping, which would read as a table that holds no equation.
    """
    assert read_status_table(tmp_path / "absent.json") is None
    assert read_status_table() is None


def test_the_path_is_beside_the_conformance_package():
    """Property: `STATUS_TABLE_PATH` is `equation_status.json` in the directory holding `conformance`'s module.

    Class: the one path the reader is given by default. Why: the table is the conformance system's published
    file, so a path taken from the working directory would name whichever tree the engine started in and read
    another checkout's table. Killed by: a path built from `Path.cwd()`.
    """
    assert Path(conformance.__file__).resolve().parent / "equation_status.json" == status_module.STATUS_TABLE_PATH


def test_a_present_table_builds_one_status_per_equation(tmp_path: Path):
    """Property: each key is an equation identifier and each value a `Status` carrying that value's three fields.

    Class: a well-formed table holding two equations. Why: the reader is the only builder of the values the
    block decision reads, so a field read under another name would decide a run's section from the wrong field.
    Killed by: building the status from positionally-misordered fields, or dropping the defect list.
    """
    path = _table(
        tmp_path,
        {
            "E-01": BOUND_CONFORMING,
            "E-02": {"verdict": "DIVERGENT", "binding": "BOUND", "defect_list": ["D3"]},
        },
    )

    table = read_status_table(path)

    assert table is not None
    assert list(table) == ["E-01", "E-02"]
    assert table["E-01"] == Status("E-01", Verdict.CONFORMING, Binding.BOUND)
    assert table["E-02"] == Status("E-02", Verdict.DIVERGENT, Binding.BOUND, (DivergenceClass.D3,))


def test_an_empty_object_is_an_empty_table_and_not_an_absent_one(tmp_path: Path):
    """Property: `{}` reads as a table holding no equation, which is not the same answer as no table.

    Class: a present table whose producer recorded nothing. Why: the two answers mean different things — one
    says every equation is unreadable, the other says the table holds none of them — and a reader that folded
    them together would make a run's grounds say the wrong fact. Killed by: a falsy check on the mapping.
    """
    path = _table(tmp_path, {})

    table = read_status_table(path)

    assert table == {}
    assert table is not None


def test_a_conforming_cross_repo_value_is_blocking_and_a_conforming_bound_one_is_not(tmp_path: Path):
    """Property: the reader hands back values whose blocking decision is the vocabulary's, not the reader's.

    Class: two conforming verdicts that differ only in their binding. Why: the binding is what puts a
    conforming equation in the BLOCKING SET, so a reader that flattened the two fields would make every
    conforming equation conforming. Killed by: constructing `Status` with the binding defaulted.
    """
    path = _table(tmp_path, {"E-01": BOUND_CONFORMING, "E-02": CROSS_REPO_CONFORMING})

    table = read_status_table(path)

    assert table is not None
    assert is_blocking(table["E-01"]) is False
    assert is_blocking(table["E-02"]) is True


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        ({"verdict": "PASSING", "binding": "BOUND", "defect_list": []}, "PASSING"),
        ({"verdict": "CONFORMING", "binding": "BOUND", "defect_list": [], "note": "x"}, "note"),
        ({"verdict": "CONFORMING", "binding": "BOUND"}, "defect_list"),
        ({"verdict": "CONFORMING", "binding": "BOUND", "defect_list": ["D3"]}, "D3"),
        ({"verdict": "DIVERGENT", "binding": "BOUND", "defect_list": None}, "None"),
        ({"verdict": "UNREACHABLE", "binding": "BOUND", "defect_list": ["D8"]}, "D8"),
        ("a string", "a string"),
        ({"verdict": "CONFORMING", "binding": "ELSEWHERE", "defect_list": []}, "ELSEWHERE"),
    ],
)
def test_a_value_the_form_or_the_vocabulary_refuses_names_the_equation_and_the_value(
    tmp_path: Path, value: object, expected: str
):
    """Property: each malformed value raises `AttributionError` naming the equation and what it carried.

    Class: every clause the published vocabulary states, broken one at a time, plus two values that are not
    objects at all. Why: a value this reader could not build is a value the block decision cannot be made
    from, and passing it over would publish a section that omits a blocking equation without saying so.
    Killed by: a reader that catches the vocabulary's refusals and drops the value. Second correct
    implementation: validating each field against its enumeration before constructing `Status`.
    """
    path = _table(tmp_path, {"E-07": value})

    with pytest.raises(AttributionError) as raised:
        read_status_table(path)

    assert "'E-07'" in str(raised.value)
    assert expected in str(raised.value)


def test_a_file_that_is_not_json_refuses_naming_the_file(tmp_path: Path):
    """Property: bytes that do not parse raise `AttributionError` whose message carries the path."""
    path = tmp_path / "equation_status.json"
    path.write_text("{not json", encoding="utf-8")

    with pytest.raises(AttributionError) as raised:
        read_status_table(path)

    assert str(path) in str(raised.value)
    assert "not JSON" in str(raised.value)


def test_a_document_that_is_not_one_object_refuses_naming_the_file(tmp_path: Path):
    """Property: a JSON array is refused as a table, naming the file.

    Class: a document that parses and is not the table's shape. Why: the table is keyed by equation, and a
    list gives the reader positions where it needs identifiers. Killed by: iterating whatever `json.loads`
    returned.
    """
    path = _table(tmp_path, [BOUND_CONFORMING])

    with pytest.raises(AttributionError) as raised:
        read_status_table(path)

    assert str(path) in str(raised.value)
    assert "one JSON object" in str(raised.value)


def test_a_file_whose_bytes_are_not_text_refuses_naming_the_file(tmp_path: Path):
    """Property: bytes that are not UTF-8 raise `AttributionError` naming the file rather than a bare decode error.

    Class: a file written by a producer that failed mid-write. Why: the refusal names what the reader's
    recovery is — the file — and a `UnicodeDecodeError` names a codec and a position instead.
    """
    path = tmp_path / "equation_status.json"
    path.write_bytes(b"\xff\xfe\x00{")

    with pytest.raises(AttributionError) as raised:
        read_status_table(path)

    assert str(path) in str(raised.value)
