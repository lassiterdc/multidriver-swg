"""Review probes of the preflight, admission, form rows and outcome types: invalid inputs the package must refuse and valid ones it must accept."""

from __future__ import annotations

import numpy as np
import pytest

from multidriver_swg.run_configuration.main_configuration import (
    TimeseriesSynthesisConfiguration as Configuration,
)
from multidriver_swg.run_configuration.main_configuration import (
    TimeseriesSynthesisDecisionConfiguration as DecisionConfiguration,
)
from multidriver_swg.run_configuration.routes import RouteEntry
from multidriver_swg.timeseries_synthesis.admission import (
    Admitted,
    PreflightError,
    PreflightInputs,
    PreflightMode,
    Refusal,
    SynthesisInput,
    admit,
    preflight,
)
from multidriver_swg.timeseries_synthesis.decisions import Decision, DecisionRegistry, RouteDeclaration
from multidriver_swg.timeseries_synthesis.forms import FormError, FormRow
from multidriver_swg.timeseries_synthesis.outcomes import DonorUnitOutcome, TideOffset

MODES = [PreflightMode.STOCHASTIC, PreflightMode.INJECTED_OUTCOMES]


def _route(decision, name, *, parameters=None, roles=None):
    return RouteDeclaration(
        entry=RouteEntry(decision, name, lambda *a, **k: None, ()),
        outcome_type=float,
        parameters=parameters or {},
        role_signature=roles,
        applicability=None if roles else "every case",
    )


def _registry() -> DecisionRegistry:
    registry = DecisionRegistry()
    registry.register(Decision("donor", (_route("donor", "two_search"),)))
    registry.register(Decision("rainfall", (_route("rainfall", "stretch", roles=("total", "peak")),)))
    registry.register(
        Decision(
            "ntr",
            (
                _route("ntr", "peak_ratio", parameters={"nonpositive_target_handling": str}),
                _route("ntr", "additive_offset"),
            ),
        )
    )
    registry.register(Decision("sea_level_scenario", (_route("sea_level_scenario", "observed_epoch"),)))
    registry.register(Decision("tide", (_route("tide", "month_matched_any_year", parameters={"step_count": int}),)))
    return registry


def _entry(decision, route, **parameters):
    return DecisionConfiguration(decision, route, parameters)


def _complete(**replaced) -> list[DecisionConfiguration]:
    entries = {
        "donor": _entry("donor", "two_search"),
        "rainfall": _entry("rainfall", "stretch"),
        "ntr": _entry("ntr", "peak_ratio", nonpositive_target_handling="apply_unscaled"),
        "sea_level_scenario": _entry("sea_level_scenario", "observed_epoch"),
        "tide": _entry("tide", "month_matched_any_year", step_count=4),
    }
    entries.update(replaced)
    return [entry for entry in entries.values() if entry is not None]


def _refusals(entries, form, arm, mode=PreflightMode.STOCHASTIC):
    configuration = Configuration(decisions=tuple(entries))
    inputs = PreflightInputs(form=form, arm=arm)
    try:
        preflight(configuration, inputs, mode, decisions=_registry())
    except PreflightError as error:
        return error.refusals
    return ()


def _row(**overrides) -> FormRow:
    fields = {
        "name": "fixture_form",
        "window_kind": "rain_anchored",
        "gate_checks": ("integrity",),
        "published_variables": {"only": ("rainfall",)},
        "not_applicable": {"only": ()},
        "reached_inputs": {"only": ()},
        "observed_parent": "bound",
        "ntr_basis": "not_applicable",
    }
    fields.update(overrides)
    return FormRow(**fields)


@pytest.mark.parametrize("mode", MODES)
def test_a_scenario_named_for_a_form_that_applies_none_is_still_checked_against_the_registered_routes(mode):
    """The scenario is a run-level selection: a form that does not consume it does not excuse an unregistered route."""
    entries = _complete(sea_level_scenario=_entry("sea_level_scenario", "no_such_scenario"))
    refusals = _refusals(entries, "rainfall_constant_boundary", "absolute", mode)
    assert [(r.decision, r.field, r.value) for r in refusals] == [("sea_level_scenario", "route", "no_such_scenario")]


@pytest.mark.parametrize(
    ("form", "arm", "unreached"),
    [
        ("coastal_only_constant", "absolute", ("donor", "rainfall", "ntr", "tide")),
        ("coastal_only_constant", "scenario_relative", ("donor", "rainfall", "ntr", "tide")),
        ("rainfall_constant_boundary", "absolute", ("ntr", "tide")),
        ("rainfall_constant_boundary", "scenario_relative", ("ntr", "tide")),
    ],
)
def test_a_form_that_publishes_no_tide_ntr_or_rainfall_is_not_made_to_select_their_routes(form, arm, unreached):
    """Nothing a form does not list is requested: a constant boundary run states no route for a decision it never reaches."""
    entries = [entry for entry in _complete() if entry.decision not in unreached]
    assert _refusals(entries, form, arm) == ()


@pytest.mark.parametrize("mode", MODES)
@pytest.mark.parametrize("setting", ["clip", "Refuse", ""])
def test_a_nonpositive_target_setting_outside_the_closed_set_is_refused_before_any_draw(mode, setting):
    entries = _complete(ntr=_entry("ntr", "peak_ratio", nonpositive_target_handling=setting))
    refusals = _refusals(entries, "sampled_components", "stochastic", mode)
    assert [(r.decision, r.field, r.value) for r in refusals] == [("ntr", "nonpositive_target_handling", setting)]


@pytest.mark.parametrize("target", [float("nan"), float("-inf")])
def test_a_target_that_is_not_a_finite_number_is_never_admitted_for_scaling(target):
    selections = {"ntr": _registry().select("ntr", "peak_ratio", {"nonpositive_target_handling": "refuse"})}
    try:
        vector = SynthesisInput("v", ntr_peak_target=target)
    except ValueError:
        return
    assert isinstance(admit(vector, "sampled_components", selections), Refusal)
    assert not isinstance(admit(vector, "sampled_components", selections), Admitted)


def test_a_row_cannot_list_the_same_variable_twice():
    with pytest.raises(FormError):
        _row(published_variables={"only": ("rainfall", "rainfall")})


def test_a_row_cannot_publish_a_variable_it_also_records_as_not_applicable():
    with pytest.raises(FormError):
        _row(published_variables={"only": ("rainfall",)}, not_applicable={"only": ("rainfall",)})


def test_outcomes_accept_the_integer_types_a_generator_returns():
    """Every draw uses a numpy generator, so an offset, a unit and an attempt index arrive as numpy integers."""
    assert TideOffset(np.int64(3)) == TideOffset(3)
    assert DonorUnitOutcome(np.int64(4), np.int64(1)) == DonorUnitOutcome(4, 1)


@pytest.mark.parametrize("mode", MODES)
@pytest.mark.parametrize(
    ("form", "arm", "required"),
    [
        ("sampled_components", "stochastic", ("donor", "rainfall", "ntr", "sea_level_scenario", "tide")),
        ("sampled_components", "conventional_rainfall_target", ("rainfall", "sea_level_scenario", "tide")),
        ("legacy_components", "legacy", ("donor", "rainfall", "ntr", "tide")),
        ("rainfall_constant_boundary", "absolute", ("rainfall",)),
        ("rainfall_constant_boundary", "scenario_relative", ("rainfall", "sea_level_scenario")),
        ("coastal_only_constant", "scenario_relative", ("sea_level_scenario",)),
    ],
)
def test_every_decision_a_form_reaches_is_still_demanded_when_omitted(mode, form, arm, required):
    for decision in required:
        entries = _complete(**{decision: None})
        refusals = _refusals(entries, form, arm, mode)
        assert (decision, "route") in [(r.decision, r.field) for r in refusals], (form, arm, decision)
