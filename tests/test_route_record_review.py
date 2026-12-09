"""Review checks of the shared route record: what the primary checks cannot see from inside one process and one set of entries.

The checks cross three boundaries the primary file does not: the order in which warnings and report rows
follow the order the caller selected, the interpreter a fresh `import` runs in (the import closure of the
module, read from `sys.modules` and not from the module's own source text), and the JSON text a record
file holds (the document form is only a record if it survives `json.dumps` and `json.loads`).
"""

from __future__ import annotations

import json
import subprocess
import sys
import warnings
from pathlib import Path

import pytest

from multidriver_swg.run_configuration.routes import (
    KnownIssueReport,
    RouteEntry,
    RouteKnownIssueWarning,
    known_issue_report,
)

_SRC = Path(__file__).resolve().parents[1] / "src"


def _run(**_: object) -> None:
    """A stand-in route function."""


def _entry(name: str, *issues: str, decision: str = "route-choice") -> RouteEntry:
    return RouteEntry(decision=decision, name=name, function=_run, known_issues=issues)


def _issued(selected: list[RouteEntry]) -> tuple[list[warnings.WarningMessage], KnownIssueReport]:
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        report = known_issue_report(selected)
    return [w for w in caught if issubclass(w.category, RouteKnownIssueWarning)], report


def test_warnings_and_report_rows_follow_the_order_the_caller_selected() -> None:
    """Property: warnings come in entry order then issue order, and report rows in entry order, whatever the names sort as.

    Class: three entries whose names sort opposite to the order selected, the first holding two issues.
    What kills it: a report or a warning pass that sorts by name, groups issues by text, or reverses a tuple.
    """
    selected = [_entry("zeta", "z first", "z second"), _entry("alpha"), _entry("mid", "m only")]

    issued, report = _issued(selected)

    assert [str(w.message).rsplit(": ", 1)[1] for w in issued] == ["z first", "z second", "m only"]
    assert [route.name for route in report.routes] == ["zeta", "alpha", "mid"]
    assert [route.known_issues for route in report.routes] == [("z first", "z second"), (), ("m only",)]


def test_an_empty_selection_warns_nothing_and_reports_no_route() -> None:
    """Property: nothing selected is a report of no routes and no warning, and the document round-trips.

    Class: the empty selection.
    What kills it: a report that invents a default row, or a reader that refuses an empty route list.
    """
    issued, report = _issued([])

    assert issued == []
    assert report.routes == ()
    assert KnownIssueReport.from_document(report.to_document(), "r") == report


def test_the_warning_is_attributed_to_the_caller_and_names_decision_route_and_issue() -> None:
    """Property: the warning names the route, the decision and the issue, and points at the line that selected the route.

    Class: one flawed entry reported from this file.
    What kills it: a stack level that points inside the library, which hides which run step selected the
    route, and a message that omits the decision an operator searches the design by.
    """
    issued, _ = _issued([_entry("independent", "loses dependence", decision="DR-99")])

    assert len(issued) == 1
    message = str(issued[0].message)
    assert "independent" in message and "DR-99" in message and "loses dependence" in message
    assert Path(issued[0].filename) == Path(__file__)


def test_the_document_is_plain_json_and_reads_back_equal_after_a_text_round_trip() -> None:
    """Property: the document survives `json.dumps` and `json.loads` and reads back into an equal report.

    Class: a report with a flawed and a clean entry, passed through JSON text, which turns tuples into lists
    and would expose a document that holds a tuple or a callable.
    What kills it: a `to_document` that leaves `known_issues` a tuple the reader accepts but a record file
    cannot hold, or one that carries the function.
    """
    _, report = _issued([_entry("a", "one", "two"), _entry("b")])

    document = json.loads(json.dumps(report.to_document()))

    assert KnownIssueReport.from_document(document, "record") == report
    assert set(document) == {"routes"}
    assert all(set(row) == {"decision", "name", "known_issues"} for row in document["routes"])


def test_the_reports_of_two_different_selections_are_unequal() -> None:
    """Property: reports compare by their content, so a changed issue or a changed order is a different report.

    Class: the same two entries in the opposite order, and one issue reworded.
    What kills it: an equality that compares only names or only the count of routes.
    """
    _, forward = _issued([_entry("a", "x"), _entry("b")])
    _, backward = _issued([_entry("b"), _entry("a", "x")])
    _, reworded = _issued([_entry("a", "y"), _entry("b")])

    assert forward != backward
    assert forward != reworded


def test_a_known_issue_list_is_stored_as_a_tuple_so_a_later_edit_cannot_change_the_entry() -> None:
    """Property: a list of issues handed to an entry is copied into a tuple the caller cannot reach.

    Class: an entry built from a list that the caller then appends to.
    What kills it: a frozen entry that keeps the caller's list, which lets one run's later edit change the
    warning another selection of the same entry emits.
    """
    issues = ["first"]
    entry = RouteEntry(decision="d", name="n", function=_run, known_issues=issues)  # type: ignore[arg-type]
    issues.append("second")

    assert entry.known_issues == ("first",)
    issued, report = _issued([entry])
    assert len(issued) == 1 and report.routes[0].known_issues == ("first",)


@pytest.mark.parametrize("field", ["decision", "name"])
@pytest.mark.parametrize("value", ["", "   ", None, 3])
def test_an_entry_refuses_a_decision_or_name_that_is_not_non_empty_text(field: str, value: object) -> None:
    """Property: a blank or non-text decision or name is refused when the entry is built, naming the field.

    Class: blank, whitespace-only, absent and numeric values for each of the two identifying fields.
    What kills it: a check on `name` alone, or one that tests truthiness and so admits whitespace.
    """
    values: dict[str, object] = {"decision": "d", "name": "n", "function": _run}
    values[field] = value
    with pytest.raises(ValueError, match=field):
        RouteEntry(**values)  # type: ignore[arg-type]


@pytest.mark.parametrize("issue", ["", "  ", None, 7])
def test_an_entry_refuses_a_known_issue_that_is_not_non_empty_text(issue: object) -> None:
    """Property: an issue that would print as an empty warning is refused when the entry is built.

    Class: blank, whitespace-only, absent and numeric statements inside an otherwise conforming tuple.
    What kills it: a check of the container type that does not look at its members.
    """
    with pytest.raises(ValueError, match="known issue"):
        RouteEntry(decision="d", name="n", function=_run, known_issues=("fine", issue))  # type: ignore[arg-type]


@pytest.mark.parametrize(
    "document",
    [
        {"routes": "text"},
        {"routes": None},
        {"routes": [], "extra": 1},
        {"routes": ["name"]},
        {"routes": [{"decision": "d", "name": "n"}]},
        {"routes": [{"decision": "d", "name": "n", "known_issues": [], "extra": 1}]},
        {"routes": [{"decision": "d", "name": "n", "known_issues": "one"}]},
        {"routes": [{"decision": "d", "name": "n", "known_issues": [3]}]},
        {"routes": [{"decision": "", "name": "n", "known_issues": []}]},
        {"routes": [{"decision": "d", "name": 4, "known_issues": []}]},
    ],
)
def test_a_document_that_is_not_the_report_shape_is_refused_naming_where_it_was_read(
    document: dict[str, object],
) -> None:
    """Property: each malformed record is refused with the file named, and none is read as a different report.

    Class: a text list, a null list, an extra key, a bare name, a row missing a key, a row with an extra key,
    a text where the issue list belongs, a non-text issue, and a blank or non-text decision and name.
    What kills it: a reader that iterates a string as a list of rows, that ignores an extra key, or that
    accepts a text for the issue list and so reads its characters as issues.
    """
    with pytest.raises(ValueError, match="WHERE-TEXT"):
        KnownIssueReport.from_document(document, "WHERE-TEXT")


def test_importing_the_module_loads_no_compute_system() -> None:
    """Property: a fresh interpreter that imports the module holds no compute-system package afterwards.

    Class: the import closure read from `sys.modules` in a subprocess, which a source scan of the module's
    own import lines cannot see, because a compute system can enter through a package the module imports.
    What kills it: an import, direct or through the package's `__init__`, that pulls a compute system in.
    """
    code = (
        "import sys, multidriver_swg.run_configuration.routes\n"
        "systems = ('combined_event_identification', 'dependence_modelling', 'event_occurrence_modelling', "
        "'method_attribution', 'observed_record_assembly', 'generator_validation')\n"
        "held = sorted(m for m in sys.modules if any(m == f'multidriver_swg.{s}' or "
        "m.startswith(f'multidriver_swg.{s}.') for s in systems))\n"
        "print(','.join(held))\n"
    )
    done = subprocess.run(
        [sys.executable, "-c", code],
        capture_output=True,
        text=True,
        check=True,
        env={"PYTHONPATH": str(_SRC), "PATH": ""},
    )

    assert done.stdout.strip() == ""
