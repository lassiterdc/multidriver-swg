"""Further tests of the decision record and route mechanism: each states a refusal or a copy the mechanism owes its callers."""

from __future__ import annotations

import warnings

import pytest

from multidriver_swg.run_configuration.routes import RouteEntry, RouteKnownIssueWarning
from multidriver_swg.timeseries_synthesis.decisions import (
    Decision,
    DecisionRegistry,
    RouteDeclaration,
    RouteSelectionError,
)


def _decl(decision: str, name: str, *, issues: tuple[str, ...] = (), **kwargs) -> RouteDeclaration:
    kwargs.setdefault("applicability", "every case")
    return RouteDeclaration(entry=RouteEntry(decision, name, lambda: None, issues), outcome_type=float, **kwargs)


@pytest.mark.parametrize("blank", ["", "   "])
def test_blank_applicability_is_not_an_applicability(blank):
    """A route declares a role signature or an applicability; an empty statement states neither."""
    with pytest.raises(RouteSelectionError):
        _decl("d", "a", applicability=blank)


def test_decision_without_routes_is_refused():
    """A decision with no route can never be selected under `explicit`; a declaration of it is a defect."""
    with pytest.raises(RouteSelectionError) as caught:
        Decision("d", ())
    assert caught.value.decision == "d"


def test_selection_does_not_alias_the_callers_parameter_mapping():
    registry = DecisionRegistry()
    registry.register(Decision("d", (_decl("d", "a", parameters={"x": float}),)))
    supplied = {"x": 1.0}
    selection = registry.select("d", "a", supplied)
    supplied["x"] = 9.0
    assert selection.parameters["x"] == 1.0


def test_unregistered_decision_is_refused_naming_decision_and_value():
    with pytest.raises(RouteSelectionError) as caught:
        DecisionRegistry().select("nope", "a")
    assert caught.value.decision == "nope"


def test_one_warning_per_known_issue_two_issues_two_warnings():
    registry = DecisionRegistry()
    registry.register(Decision("d", (_decl("d", "a", issues=("one", "two")),)))
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        report = registry.report([registry.select("d", "a")])
    assert [w.category for w in caught] == [RouteKnownIssueWarning, RouteKnownIssueWarning]
    assert report.routes[0].known_issues == ("one", "two")


def test_route_with_only_a_role_signature_or_only_an_applicability_is_accepted():
    RouteDeclaration(entry=RouteEntry("d", "a", lambda: None), outcome_type=float, role_signature=("x", "y"))
    _decl("d", "b", applicability="when x")
    Decision("d", (_decl("d", "a", applicability=None, role_signature=("x",)), _decl("d", "b")))


def test_role_signature_with_blank_role_is_refused():
    """A role signature names roles; a blank role name states none."""
    with pytest.raises(RouteSelectionError):
        _decl("d", "a", applicability=None, role_signature=("x", " "))


def test_two_routes_with_the_same_name_are_refused_naming_decision_and_field():
    with pytest.raises(RouteSelectionError) as caught:
        Decision("d", (_decl("d", "a"), _decl("d", "b"), _decl("d", "a")))
    assert (caught.value.decision, caught.value.field) == ("d", "name")


# --- every declared argument: invalid input is refused, and mutable input is copied ---------------------------------


@pytest.mark.parametrize("policy", ["named_default", "explicit", 7])
def test_policy_that_is_not_a_selection_policy_is_refused(policy):
    """`policy` is a SelectionPolicy; a string spelling must not slip past the fixture-only guard of `register`."""
    with pytest.raises(RouteSelectionError) as caught:
        Decision("d", (_decl("d", "a"),), policy=policy, default="a" if policy == "named_default" else None)
    assert (caught.value.decision, caught.value.field) == ("d", "policy")


def test_string_policy_cannot_register_a_named_default_in_a_run_registry():
    registry = DecisionRegistry()
    try:
        decision = Decision("d", (_decl("d", "a"),), policy="named_default", default="a")  # type: ignore[arg-type]
    except RouteSelectionError:
        return
    with pytest.raises(RouteSelectionError):
        registry.register(decision)
        registry.select("d", None)


@pytest.mark.parametrize("applicability", [5, ["x"]])
def test_non_text_applicability_is_refused_naming_field(applicability):
    with pytest.raises(RouteSelectionError) as caught:
        _decl("d", "a", applicability=applicability)
    assert caught.value.field == "applicability"


def test_role_signature_is_stored_immutably():
    roles = ["x", "y"]
    declaration = _decl("d", "a", applicability=None, role_signature=roles)
    roles.append("z")
    assert declaration.role_signature == ("x", "y")


@pytest.mark.parametrize("bad", [{"": float}, {" ": float}, {"x": "float"}, {"x": 1.0}, {5: float}])
def test_malformed_parameter_declaration_is_refused_naming_field(bad):
    with pytest.raises(RouteSelectionError) as caught:
        _decl("d", "a", parameters=bad)
    assert caught.value.field == "parameters"


def test_declared_parameters_do_not_alias_the_callers_mapping():
    declared = {"x": float}
    declaration = _decl("d", "a", parameters=declared)
    declared["y"] = int
    assert dict(declaration.parameters) == {"x": float}


def test_non_type_outcome_is_refused_naming_field():
    with pytest.raises(RouteSelectionError) as caught:
        RouteDeclaration(entry=RouteEntry("d", "a", lambda: None), outcome_type="float", applicability="x")  # type: ignore[arg-type]
    assert caught.value.field == "outcome_type"


def test_default_under_explicit_and_unregistered_default_are_refused():
    from multidriver_swg.timeseries_synthesis.decisions import SelectionPolicy

    with pytest.raises(RouteSelectionError) as caught:
        Decision("d", (_decl("d", "a"),), default="a")
    assert caught.value.field == "default"
    with pytest.raises(RouteSelectionError) as caught:
        Decision("d", (_decl("d", "a"),), policy=SelectionPolicy.NAMED_DEFAULT, default=None)
    assert caught.value.field == "default"


def test_decision_routes_do_not_alias_the_callers_list():
    routes = [_decl("d", "a")]
    decision = Decision("d", routes)  # type: ignore[arg-type]
    routes.append(_decl("d", "b"))
    assert [r.name for r in decision.routes] == ["a"]


def test_registry_refuses_a_second_decision_of_the_same_name_and_an_unknown_one_on_routes():
    registry = DecisionRegistry()
    registry.register(Decision("d", (_decl("d", "a"),)))
    with pytest.raises(RouteSelectionError):
        registry.register(Decision("d", (_decl("d", "b"),)))
    with pytest.raises(RouteSelectionError) as caught:
        registry.routes("zzz")
    assert caught.value.decision == "zzz"


@pytest.mark.parametrize("route", ["", " ", 5, None])
def test_select_refuses_blank_nonstring_and_omitted_route_under_explicit(route):
    registry = DecisionRegistry()
    registry.register(Decision("d", (_decl("d", "a"),)))
    with pytest.raises(RouteSelectionError) as caught:
        registry.select("d", route)
    assert caught.value.decision == "d"


def test_select_refuses_extra_parameter_on_a_route_with_none_declared():
    registry = DecisionRegistry()
    registry.register(Decision("d", (_decl("d", "a"),)))
    with pytest.raises(RouteSelectionError) as caught:
        registry.select("d", "a", {"x": 1})
    assert (caught.value.decision, caught.value.field) == ("d", "x")


def test_replace_and_subclass_copies_rerun_the_policy_validation():
    import dataclasses

    decision = Decision("d", (_decl("d", "a"),))
    with pytest.raises(RouteSelectionError) as caught:
        dataclasses.replace(decision, policy="named_default", default="a")
    assert caught.value.field == "policy"

    class Sub(Decision):
        pass

    with pytest.raises(RouteSelectionError):
        Sub("d", (_decl("d", "a"),), policy="named_default", default="a")  # type: ignore[arg-type]
