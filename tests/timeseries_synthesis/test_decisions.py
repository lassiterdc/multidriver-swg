"""Tests of the decision record and the route mechanism: declaration, enumeration, selection refusals and the known-issue report.

Every decision, route and function below is invented; the expected messages come from the refusals the design states
(each names the decision and the field), not from the module's own strings.
"""

from __future__ import annotations

import warnings

import pytest

from multidriver_swg.run_configuration.routes import KnownIssueReport, RouteEntry, RouteKnownIssueWarning
from multidriver_swg.timeseries_synthesis.decisions import (
    Decision,
    DecisionRegistry,
    RouteDeclaration,
    RouteSelectionError,
    SelectionPolicy,
)


def _route(
    decision: str, name: str, *, issues: tuple[str, ...] = (), parameters: dict | None = None
) -> RouteDeclaration:
    return RouteDeclaration(
        entry=RouteEntry(decision, name, lambda: None, issues),
        outcome_type=float,
        parameters=parameters or {},
        applicability="every case",
    )


def _registry() -> DecisionRegistry:
    registry = DecisionRegistry()
    registry.register(
        Decision(
            "rain_scaling",
            (
                _route("rain_scaling", "ratio", parameters={"factor": float}),
                _route("rain_scaling", "legacy", issues=("it ignores duration",)),
            ),
        )
    )
    return registry


def test_enumeration_lists_routes_in_declaration_order():
    registry = _registry()
    assert [r.name for r in registry.routes("rain_scaling")] == ["ratio", "legacy"]
    assert [d.name for d in registry.decisions()] == ["rain_scaling"]


def test_duplicate_route_name_is_refused_naming_decision_and_field():
    with pytest.raises(RouteSelectionError) as caught:
        Decision("d", (_route("d", "a"), _route("d", "a")))
    assert (caught.value.decision, caught.value.field) == ("d", "name")


def test_duplicate_decision_is_refused():
    registry = _registry()
    with pytest.raises(RouteSelectionError, match="rain_scaling"):
        registry.register(Decision("rain_scaling", (_route("rain_scaling", "x"),)))


def test_omitted_selection_under_explicit_is_refused():
    with pytest.raises(RouteSelectionError) as caught:
        _registry().select("rain_scaling", None)
    assert (caught.value.decision, caught.value.field) == ("rain_scaling", "route")


def test_unregistered_route_names_decision_and_value_received():
    with pytest.raises(RouteSelectionError) as caught:
        _registry().select("rain_scaling", "bogus")
    assert caught.value.decision == "rain_scaling"
    assert "'bogus'" in str(caught.value)


def test_omitted_parameter_names_decision_and_field():
    with pytest.raises(RouteSelectionError) as caught:
        _registry().select("rain_scaling", "ratio", {})
    assert (caught.value.decision, caught.value.field) == ("rain_scaling", "factor")


def test_extra_parameter_names_decision_and_field():
    with pytest.raises(RouteSelectionError) as caught:
        _registry().select("rain_scaling", "ratio", {"factor": 1.0, "extra": 2})
    assert (caught.value.decision, caught.value.field) == ("rain_scaling", "extra")


def test_wrongly_typed_parameter_is_refused_and_a_bool_is_not_a_number():
    for bad in ("1.0", True):
        with pytest.raises(RouteSelectionError) as caught:
            _registry().select("rain_scaling", "ratio", {"factor": bad})
        assert caught.value.field == "factor"
    assert _registry().select("rain_scaling", "ratio", {"factor": 2}).parameters["factor"] == 2


def test_known_issue_of_selected_route_warns_once_and_is_reported_once():
    registry = _registry()
    selection = registry.select("rain_scaling", "legacy")
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        report = registry.report([selection])
    assert [w.category for w in caught] == [RouteKnownIssueWarning]
    assert "it ignores duration" in str(caught[0].message)
    assert isinstance(report, KnownIssueReport)
    assert [(r.decision, r.name, r.known_issues) for r in report.routes] == [
        ("rain_scaling", "legacy", ("it ignores duration",))
    ]


def test_route_without_known_issue_is_reported_and_does_not_warn():
    registry = _registry()
    with warnings.catch_warnings():
        warnings.simplefilter("error")
        report = registry.report([registry.select("rain_scaling", "ratio", {"factor": 1.0})])
    assert [r.name for r in report.routes] == ["ratio"]


def _fixture_decision() -> Decision:
    return Decision("fx", (_route("fx", "a"), _route("fx", "b")), policy=SelectionPolicy.NAMED_DEFAULT, default="b")


def test_named_default_resolves_in_a_fixture_registry_and_still_refuses_unregistered_names():
    registry = DecisionRegistry(allow_named_default=True)
    registry.register(_fixture_decision())
    assert registry.select("fx", None).declaration.name == "b"
    assert registry.select("fx", "a").declaration.name == "a"
    with pytest.raises(RouteSelectionError, match="'zzz'"):
        registry.select("fx", "zzz")


def test_named_default_is_refused_by_a_run_registry():
    with pytest.raises(RouteSelectionError) as caught:
        DecisionRegistry().register(_fixture_decision())
    assert caught.value.field == "policy"


def test_named_default_must_name_a_registered_route():
    with pytest.raises(RouteSelectionError) as caught:
        Decision("fx", (_route("fx", "a"),), policy=SelectionPolicy.NAMED_DEFAULT, default="nope")
    assert caught.value.field == "default"


def test_route_filed_under_another_decision_is_refused():
    with pytest.raises(RouteSelectionError):
        Decision("d", (_route("other", "a"),))


def test_blank_applicability_and_empty_decision_are_refused_naming_decision_and_field():
    with pytest.raises(RouteSelectionError) as blank:
        RouteDeclaration(entry=RouteEntry("d", "a", lambda: None), outcome_type=float, applicability=" ")
    assert (blank.value.decision, blank.value.field) == ("d", "applicability")
    with pytest.raises(RouteSelectionError) as empty:
        Decision("d", ())
    assert (empty.value.decision, empty.value.field) == ("d", "routes")


@pytest.mark.parametrize("roles", [("x", ""), ("x", "  "), "xy"])
def test_role_signature_naming_a_blank_role_or_given_as_text_is_refused(roles):
    with pytest.raises(RouteSelectionError) as caught:
        RouteDeclaration(entry=RouteEntry("d", "a", lambda: None), outcome_type=float, role_signature=roles)
    assert (caught.value.decision, caught.value.field) == ("d", "role_signature")
