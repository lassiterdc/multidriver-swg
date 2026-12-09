"""Check the shared route record: the warning and the report come from one set of entries, and the report round-trips.

A compute system registers its methodological routes as `RouteEntry` values and a run reports the known
issues of the routes it selected. Each check names the cheaper implementation it is red under: a warning
emitted per entry rather than per known issue, a report that omits an entry with no issue, a warning and a
report built from two passes over a one-shot iterator, a document form that drops a field, and a module
that imports a compute system and so reverses the import direction the systems rely on.
"""

from __future__ import annotations

import ast
import warnings
from pathlib import Path

import pytest

import multidriver_swg.run_configuration.routes as routes
from multidriver_swg.run_configuration.routes import (
    KnownIssueReport,
    RouteEntry,
    RouteKnownIssueWarning,
    known_issue_report,
)

_SOURCE = Path(routes.__file__)


def _run(**_: object) -> None:
    """A stand-in route function."""


def _flawed() -> RouteEntry:
    return RouteEntry(
        decision="count-route-choice",
        name="independent_poisson",
        function=_run,
        known_issues=("it loses the dependence between types",),
    )


def _clean() -> RouteEntry:
    return RouteEntry(decision="count-route-choice", name="resample_record_years", function=_run)


def test_one_warning_per_known_issue_and_a_report_naming_every_selected_entry() -> None:
    """Property: an entry holding one known issue and one holding none give exactly one warning and a report naming both.

    Class: two selected entries, one flawed and one clean.
    What kills it: warning once per entry, warning for the clean entry, or reporting only flawed entries.
    """
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        report = known_issue_report([_flawed(), _clean()])

    issued = [w for w in caught if issubclass(w.category, RouteKnownIssueWarning)]
    assert len(issued) == 1
    assert "independent_poisson" in str(issued[0].message)
    assert "it loses the dependence between types" in str(issued[0].message)
    assert [route.name for route in report.routes] == ["independent_poisson", "resample_record_years"]
    assert report.routes[0].known_issues == ("it loses the dependence between types",)
    assert report.routes[1].known_issues == ()


def test_each_known_issue_of_one_entry_is_its_own_warning() -> None:
    """Property: an entry with two known issues emits two warnings, in the order stated.

    What kills it: joining the issues into one message.
    """
    entry = RouteEntry(decision="other-choice", name="r", function=_run, known_issues=("first", "second"))

    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        known_issue_report([entry])

    messages = [str(w.message) for w in caught if issubclass(w.category, RouteKnownIssueWarning)]
    assert len(messages) == 2
    assert messages[0].endswith("first")
    assert messages[1].endswith("second")


def test_the_warning_and_the_report_are_built_from_one_set_even_for_a_one_shot_iterator() -> None:
    """Property: a generator of entries is warned about and reported in full.

    Class: a generator, which a second pass over would find exhausted.
    What kills it: iterating the argument once for the warnings and again for the report.
    """
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        report = known_issue_report(entry for entry in (_flawed(), _clean()))

    assert len([w for w in caught if issubclass(w.category, RouteKnownIssueWarning)]) == 1
    assert len(report.routes) == 2


def test_the_report_round_trips_through_its_document_form() -> None:
    """Property: `from_document(to_document(report))` is the report, and the document names decision, name and issues.

    What kills it: a document form that drops the decision or the issues, or a reader that reorders the routes.
    """
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        report = known_issue_report([_flawed(), _clean()])

    document = report.to_document()

    assert document == {
        "routes": [
            {
                "decision": "count-route-choice",
                "name": "independent_poisson",
                "known_issues": ["it loses the dependence between types"],
            },
            {"decision": "count-route-choice", "name": "resample_record_years", "known_issues": []},
        ]
    }
    assert KnownIssueReport.from_document(document, "the run-start record") == report


@pytest.mark.parametrize(
    "document",
    [
        {},
        {"routes": "x"},
        {"routes": [{"name": "r"}]},
        {"routes": [{"decision": "d", "name": "r", "known_issues": "text"}]},
        {"routes": [{"decision": "d", "name": "", "known_issues": []}]},
        {"routes": [], "extra": 1},
    ],
)
def test_a_malformed_document_is_refused_naming_where_it_was_read(document: dict[str, object]) -> None:
    """Property: a document of another shape is refused, and the refusal names the record it was read from."""
    with pytest.raises(ValueError, match="the run-start record"):
        KnownIssueReport.from_document(document, "the run-start record")


def test_an_entry_refuses_an_empty_name_an_uncallable_function_and_a_text_known_issues() -> None:
    """Property: the entry's own construction refuses the values a registry cannot dispatch from."""
    with pytest.raises(ValueError, match="non-empty text"):
        RouteEntry(decision="d", name="", function=_run)
    with pytest.raises(ValueError, match="callable"):
        RouteEntry(decision="d", name="r", function="not callable")  # type: ignore[arg-type]
    with pytest.raises(ValueError, match="known_issues"):
        RouteEntry(decision="d", name="r", function=_run, known_issues="one issue")  # type: ignore[arg-type]


def test_the_module_imports_no_compute_system() -> None:
    """Property: `routes.py` imports only the standard library, so a compute system may import it without a cycle.

    What kills it: an import of any `multidriver_swg` module, which every compute system's package would
    then reach in the other direction.
    """
    tree = ast.parse(_SOURCE.read_text(encoding="utf-8"))
    imported: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            imported.update(alias.name.split(".")[0] for alias in node.names)
        elif isinstance(node, ast.ImportFrom) and node.module is not None and node.level == 0:
            imported.add(node.module.split(".")[0])

    assert not [name for name in imported if name.startswith("multidriver")]
