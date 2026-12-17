"""The `acceptance_policy` decision: its two routes, their parameters with no default, and the refusals the selection makes."""

from __future__ import annotations

import pytest

from multidriver_swg.run_configuration.main_configuration import (
    TIMESERIES_SYNTHESIS_LEGACY_ROUTES,
    TIMESERIES_SYNTHESIS_ROUTE_DECISIONS,
)
from multidriver_swg.timeseries_synthesis.acceptance import (
    ACCEPTANCE_POLICY_DECISION,
    CURRENT_THREE_CHECKS,
    LEGACY_ATTAINMENT_ONLY,
    AcceptanceError,
)
from multidriver_swg.timeseries_synthesis.decisions import DECISIONS, RouteSelectionError

CORE = {"attempt_limit": 5, "rtol": 0.01, "atol": 0.02, "max_length_hours": 96.0}
CURRENT = {**CORE, "outside_event_type": True, "lag_out_of_bound": False, "lag_bound_hours": 12.0}


def _policy(route: str, parameters: dict[str, object]):
    selection = DECISIONS.select(ACCEPTANCE_POLICY_DECISION, route, parameters)
    return selection.entry.function(selection.parameters)


def test_each_route_with_every_parameter_passes_the_selection_and_yields_the_stated_numbers():
    current = _policy(CURRENT_THREE_CHECKS, CURRENT)
    legacy = _policy(LEGACY_ATTAINMENT_ONLY, CORE)

    assert (current.attempt_limit, current.rtol, current.atol, current.max_length_hours) == (5, 0.01, 0.02, 96.0)
    assert (current.outside_event_type, current.lag_out_of_bound, current.lag_bound_hours) == (True, False, 12.0)
    assert (legacy.attempt_limit, legacy.max_length_hours) == (5, 96.0)
    assert (legacy.outside_event_type, legacy.lag_out_of_bound, legacy.lag_bound_hours) == (None, None, None)


@pytest.mark.parametrize("omitted", sorted(CURRENT))
def test_a_selection_omitting_any_declared_parameter_of_current_three_checks_is_refused_naming_the_field(omitted):
    parameters = {name: value for name, value in CURRENT.items() if name != omitted}

    with pytest.raises(RouteSelectionError) as refusal:
        DECISIONS.select(ACCEPTANCE_POLICY_DECISION, CURRENT_THREE_CHECKS, parameters)

    assert refusal.value.decision == ACCEPTANCE_POLICY_DECISION
    assert refusal.value.field == omitted


def test_legacy_attainment_only_declares_no_optional_check_setting():
    with pytest.raises(RouteSelectionError) as refusal:
        DECISIONS.select(ACCEPTANCE_POLICY_DECISION, LEGACY_ATTAINMENT_ONLY, {**CORE, "lag_bound_hours": 12.0})

    assert refusal.value.field == "lag_bound_hours"


def test_omitting_the_route_and_an_unregistered_route_are_each_refused():
    with pytest.raises(RouteSelectionError) as omitted:
        DECISIONS.select(ACCEPTANCE_POLICY_DECISION, None, CORE)
    with pytest.raises(RouteSelectionError) as unknown:
        DECISIONS.select(ACCEPTANCE_POLICY_DECISION, "three_checks", CORE)

    assert omitted.value.field == "route"
    assert "'three_checks'" in str(unknown.value)


def test_a_bool_is_not_accepted_for_the_attempt_limit():
    with pytest.raises(RouteSelectionError) as refusal:
        DECISIONS.select(ACCEPTANCE_POLICY_DECISION, LEGACY_ATTAINMENT_ONLY, {**CORE, "attempt_limit": True})

    assert refusal.value.field == "attempt_limit"


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("attempt_limit", 0),
        ("rtol", -0.1),
        ("atol", float("nan")),
        ("max_length_hours", 0.0),
        ("max_length_hours", float("inf")),
    ],
)
def test_a_value_outside_a_parameters_support_is_refused_naming_the_field(field, value):
    with pytest.raises(AcceptanceError) as refusal:
        _policy(LEGACY_ATTAINMENT_ONLY, {**CORE, field: value})

    assert refusal.value.field == field


def test_the_window_and_acceptance_decisions_are_configurable_and_the_legacy_routes_name_their_pairs():
    assert {"acceptance_policy", "window"} <= set(TIMESERIES_SYNTHESIS_ROUTE_DECISIONS)
    assert TIMESERIES_SYNTHESIS_LEGACY_ROUTES["acceptance_policy"] == (
        LEGACY_ATTAINMENT_ONLY,
        "timeseries-synthesis.legacy_attainment_only",
    )
    assert TIMESERIES_SYNTHESIS_LEGACY_ROUTES["window"] == ("legacy_per_type", "timeseries-synthesis.legacy_per_type")
