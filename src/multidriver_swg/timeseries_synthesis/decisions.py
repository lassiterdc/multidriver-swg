"""The decision record of the timeseries-synthesis system and the route mechanism its decisions register with.

Every methodological decision of the system is declared once as a `Decision`: its name, its selection policy and its
routes. Each route is a `RouteDeclaration`: the shared `RouteEntry` (decision, name, function, known issues) together
with what the route's decision needs beyond that entry — the role signature or the applicability, the outcome type and
the declared parameters with their types, none of which has a default. A `DecisionRegistry` holds the declarations,
enumerates them and checks a configuration's selection against them.

The route entry, the known-issue warning and the consolidated known-issue report are not defined here. They come from
`multidriver_swg.run_configuration.routes`, which owns them (`RouteEntry`, `RouteKnownIssueWarning`, `KnownIssueReport`
and `known_issue_report`), so a run's known-issue report covers the entries of every system and is built by one
function. `DecisionRegistry.report` hands the entries of the selected routes to that function and adds nothing to it.

`DECISIONS` is the registry a run uses. The module of each decision (donors, rainfall, NTR, timing, tide, scenario)
registers its decision with it when it is imported, so the registry holds exactly the decisions whose modules the run
has loaded, in the order they were loaded. A test builds its own `DecisionRegistry` and never touches this one.

Not established: that a declared function accepts the parameters its declaration lists, or that its outcome is of the
declared outcome type. The registry checks what a configuration selects against what was declared, and calls no route.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field
from enum import Enum
from types import MappingProxyType

from multidriver_swg.run_configuration.routes import KnownIssueReport, RouteEntry, known_issue_report

__all__ = [
    "DECISIONS",
    "Decision",
    "DecisionRegistry",
    "RouteDeclaration",
    "RouteSelection",
    "RouteSelectionError",
    "SelectionPolicy",
]


class SelectionPolicy(Enum):
    """How a decision treats a configuration that selects no route.

    `EXPLICIT` refuses the omission. `NAMED_DEFAULT` resolves it to the decision's one named default, and only a registry
    built for a test fixture accepts such a decision.
    """

    EXPLICIT = "explicit"
    NAMED_DEFAULT = "named_default"


class RouteSelectionError(ValueError):
    """A declaration or a selection the mechanism refuses; `decision` and `field` name what was refused."""

    def __init__(self, decision: str, field: str, message: str) -> None:
        super().__init__(f"decision {decision!r}, field {field!r}: {message}")
        self.decision = decision
        self.field = field


@dataclass(frozen=True)
class RouteDeclaration:
    """One route of a decision: its entry, how it is told apart from the others, its outcome type and its parameters.

    `role_signature` is the ordered roles the route's function takes, for a decision whose routes differ by signature;
    `applicability` is the statement of the cases the route applies to, for a decision whose routes differ by case.
    At least one is stated. `parameters` maps each declared parameter name to its type; a parameter has no default, so
    a selection supplies every one of them.
    """

    entry: RouteEntry
    outcome_type: type
    parameters: Mapping[str, type] = field(default_factory=dict)
    role_signature: tuple[str, ...] | None = None
    applicability: str | None = None

    def __post_init__(self) -> None:
        """Refuse an outcome type that is not a type, a parameter without a type, and a route that states neither signature nor applicability."""
        where = self.entry.decision
        if not isinstance(self.outcome_type, type):
            raise RouteSelectionError(
                where, "outcome_type", f"route {self.entry.name!r} carries {self.outcome_type!r}: it is a type"
            )
        for name, kind in self.parameters.items():
            if not isinstance(name, str) or not name.strip() or not isinstance(kind, type):
                raise RouteSelectionError(
                    where,
                    "parameters",
                    f"route {self.entry.name!r} declares parameter {name!r} with type {kind!r}: a parameter is a non-empty name and a type",
                )
        if self.applicability is not None and (
            not isinstance(self.applicability, str) or not self.applicability.strip()
        ):
            raise RouteSelectionError(
                where,
                "applicability",
                f"route {self.entry.name!r} carries applicability {self.applicability!r}: it is non-blank text",
            )
        if self.role_signature is not None:
            roles = self.role_signature
            if isinstance(roles, str) or not all(isinstance(role, str) and role.strip() for role in roles):
                raise RouteSelectionError(
                    where,
                    "role_signature",
                    f"route {self.entry.name!r} carries role signature {roles!r}: it is a tuple of non-blank role names",
                )
            object.__setattr__(self, "role_signature", tuple(roles))
        if self.role_signature is None and self.applicability is None:
            raise RouteSelectionError(
                where,
                "role_signature",
                f"route {self.entry.name!r} states neither a role signature nor an applicability",
            )
        object.__setattr__(self, "parameters", MappingProxyType(dict(self.parameters)))

    @property
    def name(self) -> str:
        """The spelling a configuration selects the route by."""
        return self.entry.name


@dataclass(frozen=True)
class Decision:
    """A methodological decision: its name, its selection policy, its routes and, for `NAMED_DEFAULT`, the default route's name."""

    name: str
    routes: tuple[RouteDeclaration, ...]
    policy: SelectionPolicy = SelectionPolicy.EXPLICIT
    default: str | None = None

    def __post_init__(self) -> None:
        """Refuse an unnamed decision, a route filed under another decision, a duplicate route name, and a default that the policy does not match."""
        if not isinstance(self.name, str) or not self.name.strip():
            raise RouteSelectionError(str(self.name), "name", f"decision name {self.name!r} is non-empty text")
        routes = tuple(self.routes)
        if not routes:
            raise RouteSelectionError(self.name, "routes", "a decision declares at least one route")
        seen: set[str] = set()
        for route in routes:
            if route.entry.decision != self.name:
                raise RouteSelectionError(
                    self.name, "decision", f"route {route.name!r} belongs to decision {route.entry.decision!r}"
                )
            if route.name in seen:
                raise RouteSelectionError(self.name, "name", f"route name {route.name!r} is declared twice")
            seen.add(route.name)
        object.__setattr__(self, "routes", routes)
        if not isinstance(self.policy, SelectionPolicy):
            raise RouteSelectionError(
                self.name,
                "policy",
                f"policy {self.policy!r} is not a SelectionPolicy: it is one of {list(SelectionPolicy)}",
            )
        if self.policy is SelectionPolicy.EXPLICIT and self.default is not None:
            raise RouteSelectionError(
                self.name, "default", f"policy 'explicit' carries default {self.default!r}: it has none"
            )
        if self.policy is SelectionPolicy.NAMED_DEFAULT and self.default not in seen:
            raise RouteSelectionError(
                self.name,
                "default",
                f"policy 'named_default' carries default {self.default!r}, which is not one of {sorted(seen)}",
            )

    def route(self, name: str) -> RouteDeclaration:
        """Return the declaration named `name`, refusing a name the decision does not register and naming the value received."""
        for route in self.routes:
            if route.name == name:
                return route
        raise RouteSelectionError(
            self.name,
            "route",
            f"{name!r} is not a registered route; the registered routes are {[r.name for r in self.routes]}",
        )


@dataclass(frozen=True)
class RouteSelection:
    """One decision's resolved selection: the declaration chosen and the parameters the configuration supplied for it."""

    decision: str
    declaration: RouteDeclaration
    parameters: Mapping[str, object]

    @property
    def entry(self) -> RouteEntry:
        """The shared route entry of the selected route."""
        return self.declaration.entry


class DecisionRegistry:
    """The decisions of a run, registered once each, enumerated, and checked against a configuration's selection.

    `allow_named_default` is False for the registry a run uses and True only for a registry a test builds, so a
    `NAMED_DEFAULT` decision is refused at registration everywhere else.
    """

    def __init__(self, *, allow_named_default: bool = False) -> None:
        self._allow_named_default = allow_named_default
        self._decisions: dict[str, Decision] = {}

    def register(self, decision: Decision) -> Decision:
        """Register `decision`, refusing a decision name registered before and a `named_default` policy outside a test fixture."""
        if decision.name in self._decisions:
            raise RouteSelectionError(decision.name, "name", "decision is registered twice")
        if decision.policy is SelectionPolicy.NAMED_DEFAULT and not self._allow_named_default:
            raise RouteSelectionError(
                decision.name, "policy", "'named_default' is offered to a test fixture only; a run selects explicitly"
            )
        self._decisions[decision.name] = decision
        return decision

    def decisions(self) -> tuple[Decision, ...]:
        """Return every registered decision in registration order."""
        return tuple(self._decisions.values())

    def decision(self, name: str) -> Decision:
        """Return the decision named `name`, refusing a name not registered."""
        try:
            return self._decisions[name]
        except KeyError:
            raise RouteSelectionError(
                name,
                "decision",
                f"{name!r} is not a registered decision; the registered decisions are {list(self._decisions)}",
            ) from None

    def routes(self, decision: str) -> tuple[RouteDeclaration, ...]:
        """Enumerate the routes of `decision` in declaration order."""
        return self.decision(decision).routes

    def select(
        self, decision: str, route: str | None, parameters: Mapping[str, object] | None = None
    ) -> RouteSelection:
        """Resolve a configuration's choice of route and parameters for `decision`.

        An omitted `route` is refused under `EXPLICIT` and resolves to the named default under `NAMED_DEFAULT`. An
        unregistered name, a declared parameter left out, a parameter the route does not declare and a parameter of
        the wrong type are each refused naming the decision and the field.
        """
        declared = self.decision(decision)
        if route is None:
            if declared.policy is SelectionPolicy.EXPLICIT or declared.default is None:
                raise RouteSelectionError(decision, "route", "no route is selected and the policy is 'explicit'")
            route = declared.default
        chosen = declared.route(route)
        supplied = dict(parameters or {})
        for name, kind in chosen.parameters.items():
            if name not in supplied:
                raise RouteSelectionError(
                    decision, name, f"route {route!r} declares parameter {name!r} and the selection omits it"
                )
            if not _is_instance(supplied[name], kind):
                raise RouteSelectionError(
                    decision,
                    name,
                    f"route {route!r} declares {name!r} as {kind.__name__} and the selection supplies {supplied[name]!r}",
                )
        for name in supplied:
            if name not in chosen.parameters:
                raise RouteSelectionError(decision, name, f"route {route!r} declares no parameter {name!r}")
        return RouteSelection(decision, chosen, MappingProxyType(supplied))

    def report(self, selected: Iterable[RouteSelection]) -> KnownIssueReport:
        """Return the consolidated known-issue report of `selected`, warning once per known issue; `known_issue_report` does both."""
        return known_issue_report(selection.entry for selection in selected)


def _is_instance(value: object, kind: type) -> bool:
    """Whether `value` is of `kind`; a bool is never a number, and an int stands for a float."""
    if isinstance(value, bool):
        return kind is bool or kind is object
    if kind is float:
        return isinstance(value, int | float)
    return isinstance(value, kind)


DECISIONS = DecisionRegistry()
