"""The shared route record, and the known-issue report of the routes a run selected.

A compute system that offers more than one methodological route keeps its own registry, mapping each
route's name to the function that runs it, and its own dispatch. What the systems share is the SHAPE of
a registry entry and the one place a run's known issues are stated: `RouteEntry` is the entry, and
`known_issue_report` takes the entries a run selected and does two things from that one set — it emits
one `RouteKnownIssueWarning` for each known issue of each entry, and it returns the consolidated
`KnownIssueReport` of the same entries, so the warning an operator sees and the report the run-start
record carries cannot come from different sets.

This module imports no compute system. A registry holding every route's dispatch here would import every
compute system, reversing the import direction those systems' modules rely on, so each system's registry
imports this module and not the other way round.

Not established: that a route's function does what its entry's decision says, or that a known issue
listed here is the only one the route has. The entry states what its owning system declared.
"""

from __future__ import annotations

import warnings
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass


@dataclass(frozen=True)
class RouteEntry:
    """One methodological route of a compute system: the decision that admits it, its name, its function and its known issues.

    `decision` names the design decision that admits the route, `name` is the spelling a configuration
    selects it by, `function` is what the owning system's dispatch calls, and `known_issues` is the
    ordered tuple of statements of what the route gets wrong, empty when it has none. Each statement is
    one sentence an operator can read as the warning of a run that selected the route.
    """

    decision: str
    name: str
    function: Callable[..., object]
    known_issues: tuple[str, ...] = ()

    def __post_init__(self) -> None:
        """Refuse a decision or name that is not non-empty text, a function that cannot be called, and a known issue that is not non-empty text."""
        _text(self.decision, "decision")
        _text(self.name, "name")
        if not callable(self.function):
            raise ValueError(f"route {self.name!r} carries function {self.function!r}: a route's function is callable")
        if isinstance(self.known_issues, str) or not isinstance(self.known_issues, list | tuple):
            raise ValueError(
                f"route {self.name!r} carries known_issues {self.known_issues!r}: it is a tuple of statements, "
                "one per known issue"
            )
        object.__setattr__(self, "known_issues", tuple(_text(issue, "known issue") for issue in self.known_issues))


class RouteKnownIssueWarning(UserWarning):
    """The warning a run prepared with a route that has a known issue emits, one per known issue."""


@dataclass(frozen=True)
class _ReportedRoute:
    """One selected route as the report states it: no function, because a record holds no callable."""

    decision: str
    name: str
    known_issues: tuple[str, ...]


@dataclass(frozen=True)
class KnownIssueReport:
    """The consolidated report of the routes a run selected, each with its decision, name and known issues.

    Every selected entry is named, whether or not it has a known issue, so a reader of the run-start
    record learns which routes the run used and not only which of them were flawed. `to_document` and
    `from_document` are inverses: the document is one list of tables, so a record reads back into the
    value the run was prepared with.
    """

    routes: tuple[_ReportedRoute, ...]

    def to_document(self) -> dict[str, object]:
        """Return the report as the document a record carries: one table per selected route, in the order selected."""
        return {
            "routes": [
                {"decision": route.decision, "name": route.name, "known_issues": list(route.known_issues)}
                for route in self.routes
            ]
        }

    @classmethod
    def from_document(cls, document: Mapping[str, object], where: str) -> KnownIssueReport:
        """Return the report `document` carries, refusing a shape the form does not name; `where` names the record read."""
        if not isinstance(document, Mapping) or set(document) != {"routes"}:
            raise ValueError(
                f"{where} carries the known-issue report {document!r}: it is a table with the one key 'routes'"
            )
        entries = document["routes"]
        if isinstance(entries, str) or not isinstance(entries, list | tuple):
            raise ValueError(f"{where} carries 'routes' as {entries!r}: it is a list of one table per selected route")
        routes: list[_ReportedRoute] = []
        for index, entry in enumerate(entries):
            if not isinstance(entry, Mapping) or set(entry) != {"decision", "name", "known_issues"}:
                raise ValueError(
                    f"{where} carries routes entry {index} as {entry!r}: it is a table of exactly 'decision', "
                    "'name' and 'known_issues'"
                )
            issues = entry["known_issues"]
            if isinstance(issues, str) or not isinstance(issues, list | tuple):
                raise ValueError(
                    f"{where} carries routes entry {index} known_issues as {issues!r}: it is a list of statements"
                )
            routes.append(
                _ReportedRoute(
                    decision=_text(entry["decision"], f"{where} routes entry {index} decision"),
                    name=_text(entry["name"], f"{where} routes entry {index} name"),
                    known_issues=tuple(_text(issue, f"{where} routes entry {index} known issue") for issue in issues),
                )
            )
        return cls(routes=tuple(routes))


def known_issue_report(selected: Iterable[RouteEntry]) -> KnownIssueReport:
    """Warn once per known issue of each selected entry, and return the consolidated report of the same entries.

    The warning and the report are built in one pass over one materialised set, so the two cannot name
    different routes. An entry with no known issue emits nothing and is still named in the report.
    """
    entries = tuple(selected)
    for entry in entries:
        for issue in entry.known_issues:
            warnings.warn(
                f"route {entry.name!r} ({entry.decision}) has a known issue: {issue}",
                RouteKnownIssueWarning,
                stacklevel=2,
            )
    return KnownIssueReport(
        routes=tuple(_ReportedRoute(entry.decision, entry.name, entry.known_issues) for entry in entries)
    )


def _text(value: object, label: str) -> str:
    """Return `value` as non-empty text, refusing anything else under `label`."""
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f"{label} is {value!r}: it is non-empty text")
    return value
