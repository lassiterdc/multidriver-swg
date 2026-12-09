"""Tests of the whole-run preflight: refusal before any draw, the union of contributions, the one admission function and the form-driven checks.

The decisions, routes and parameters below are invented fixtures; each route's function records a call, and a
generator spy stands in for the seeded generator, so a refusal that came after a computation or a draw is visible.
"""

from __future__ import annotations

import ast
from pathlib import Path

import pytest

import multidriver_swg.timeseries_synthesis as package
import multidriver_swg.timeseries_synthesis.admission as admission_module
from multidriver_swg.run_configuration import seed_propagation
from multidriver_swg.run_configuration.main_configuration import (
    TimeseriesSynthesisConfiguration as Configuration,
)
from multidriver_swg.run_configuration.main_configuration import (
    TimeseriesSynthesisDecisionConfiguration as DecisionConfiguration,
)
from multidriver_swg.run_configuration.routes import RouteEntry
from multidriver_swg.timeseries_synthesis.admission import (
    UNSUPPORTED_ROLES,
    Admitted,
    ContributionRegistry,
    NtrArtifact,
    PreflightError,
    PreflightInputs,
    PreflightMode,
    PreflightRefusal,
    Refusal,
    SynthesisInput,
    admit,
    preflight,
    system_contributions,
)
from multidriver_swg.timeseries_synthesis.decisions import (
    Decision,
    DecisionRegistry,
    RouteDeclaration,
    RouteSelectionError,
    SelectionPolicy,
)

MODES = [PreflightMode.STOCHASTIC, PreflightMode.INJECTED_OUTCOMES]


class Observer:
    """Records every route function call and every generator construction of a test."""

    def __init__(self) -> None:
        self.computations: list[str] = []
        self.generators = 0

    def function(self, label: str):
        def route(*args, **kwargs):
            self.computations.append(label)

        return route


@pytest.fixture
def observer(monkeypatch) -> Observer:
    seen = Observer()

    def spy(*args, **kwargs):
        seen.generators += 1
        raise AssertionError("a preflight draws nothing")

    monkeypatch.setattr(seed_propagation, "seeded_generator", spy)
    return seen


def _route(observer, decision, name, *, parameters=None, roles=None, issues=()):
    return RouteDeclaration(
        entry=RouteEntry(decision, name, observer.function(f"{decision}.{name}"), issues),
        outcome_type=float,
        parameters=parameters or {},
        role_signature=roles,
        applicability=None if roles else "every case",
    )


def _registry(observer) -> DecisionRegistry:
    registry = DecisionRegistry()
    registry.register(
        Decision("donor", (_route(observer, "donor", "two_search"), _route(observer, "donor", "one_event")))
    )
    registry.register(
        Decision(
            "rainfall",
            (
                _route(observer, "rainfall", "stretch", roles=("total", "peak")),
                _route(observer, "rainfall", "single", roles=("total",)),
            ),
        )
    )
    registry.register(
        Decision(
            "ntr",
            (
                _route(observer, "ntr", "peak_ratio", parameters={"nonpositive_target_handling": str}),
                _route(observer, "ntr", "additive_offset"),
            ),
        )
    )
    registry.register(Decision("sea_level_scenario", (_route(observer, "sea_level_scenario", "observed_epoch"),)))
    registry.register(
        Decision(
            "tide",
            (
                _route(observer, "tide", "month_matched_any_year", parameters={"step_count": int}),
                _route(observer, "tide", "legacy_recent_years", parameters={"year_count": int}),
            ),
        )
    )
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


def _configuration(entries) -> Configuration:
    return Configuration(decisions=tuple(entries))


def _inputs(**overrides) -> PreflightInputs:
    fields = {"form": "sampled_components", "arm": "stochastic"}
    fields.update(overrides)
    return PreflightInputs(**fields)


def _refusals(configuration, inputs, mode, registry, **kwargs) -> tuple[PreflightRefusal, ...]:
    with pytest.raises(PreflightError) as caught:
        preflight(configuration, inputs, mode, decisions=registry, **kwargs)
    return caught.value.refusals


@pytest.mark.parametrize("mode", MODES)
def test_a_complete_configuration_passes_in_both_modes(observer, mode):
    preflight(_configuration(_complete()), _inputs(), mode, decisions=_registry(observer))
    assert observer.computations == [] and observer.generators == 0


@pytest.mark.parametrize("mode", MODES)
@pytest.mark.parametrize(
    ("tide_entry", "field", "value"),
    [
        (None, "route", None),
        (_entry("tide", "month_matched_every_year", step_count=4), "route", "month_matched_every_year"),
        (_entry("tide", "month_matched_any_year"), "step_count", "<omitted>"),
        (_entry("tide", "month_matched_any_year", step_count=4, extra=1), "extra", 1),
        (_entry("tide", "month_matched_any_year", step_count="four"), "step_count", "four"),
    ],
    ids=["omitted_route", "unregistered_route", "omitted_parameter", "extra_parameter", "mistyped_parameter"],
)
def test_the_tide_decision_refused_late_in_the_run_is_refused_before_any_draw(observer, mode, tide_entry, field, value):
    registry = _registry(observer)
    refusals = _refusals(_configuration(_complete(tide=tide_entry)), _inputs(), mode, registry)
    assert [(r.decision, r.field, r.value) for r in refusals] == [("tide", field, value)]
    assert observer.computations == [] and observer.generators == 0


def test_every_refusal_of_every_decision_is_listed_in_one_error(observer):
    entries = _complete(donor=None, rainfall=_entry("rainfall", "triple"), tide=_entry("tide", "legacy_recent_years"))
    refusals = _refusals(_configuration(entries), _inputs(), PreflightMode.STOCHASTIC, _registry(observer))
    assert [(r.decision, r.field) for r in refusals] == [
        ("donor", "route"),
        ("rainfall", "route"),
        ("tide", "year_count"),
        ("tide", "route"),
    ]
    message = str(PreflightError(refusals))
    for token in ("donor", "rainfall", "tide", "triple"):
        assert token in message


def test_a_run_that_exercises_the_system_must_state_its_table(observer):
    refusals = _refusals(None, _inputs(), PreflightMode.STOCHASTIC, _registry(observer))
    assert [(r.decision, r.field) for r in refusals] == [("timeseries_synthesis", "timeseries_synthesis")]


def test_a_configured_decision_no_module_registers_is_refused(observer):
    registry = DecisionRegistry()
    registry.register(Decision("donor", (_route(observer, "donor", "two_search"),)))
    entries = [_entry("donor", "two_search"), _entry("tide", "month_matched_any_year", step_count=4)]
    refusals = _refusals(_configuration(entries), _inputs(), PreflightMode.STOCHASTIC, registry)
    assert [(r.decision, r.field) for r in refusals] == [("tide", "decision")]


def test_the_lag_supply_decision_reads_the_ordered_method_list(observer):
    registry = DecisionRegistry()
    registry.register(
        Decision("lag_supply", (_route(observer, "lag_supply", "ordered_lag_methods", parameters={"methods": tuple}),))
    )
    configuration = Configuration(decisions=(), lag_supply_methods=("configured_lag", "paired_pattern_offset"))
    preflight(configuration, _inputs(), PreflightMode.STOCHASTIC, decisions=registry)
    refusals = _refusals(Configuration(decisions=()), _inputs(), PreflightMode.STOCHASTIC, registry)
    assert [(r.decision, r.field) for r in refusals] == [("lag_supply", "route")]


def test_a_named_default_fixture_resolves_its_default_and_still_refuses_an_unregistered_name(observer):
    registry = DecisionRegistry(allow_named_default=True)
    registry.register(
        Decision(
            "donor",
            (_route(observer, "donor", "two_search"), _route(observer, "donor", "one_event")),
            policy=SelectionPolicy.NAMED_DEFAULT,
            default="one_event",
        )
    )
    preflight(_configuration([]), _inputs(), PreflightMode.STOCHASTIC, decisions=registry)
    refusals = _refusals(_configuration([_entry("donor", "nearest")]), _inputs(), PreflightMode.STOCHASTIC, registry)
    assert [(r.decision, r.field, r.value) for r in refusals] == [("donor", "route", "nearest")]


def test_a_production_registry_cannot_register_a_named_default_decision(observer):
    with pytest.raises(RouteSelectionError, match="test fixture"):
        DecisionRegistry().register(
            Decision(
                "donor",
                (_route(observer, "donor", "two_search"),),
                policy=SelectionPolicy.NAMED_DEFAULT,
                default="two_search",
            )
        )


def test_a_fresh_registry_holds_no_decision_until_a_module_registers_one():
    assert DecisionRegistry().decisions() == ()


@pytest.mark.parametrize("mode", MODES)
def test_a_registered_plan_refusal_makes_the_preflight_refuse_and_removing_it_passes(observer, mode):
    registry = _registry(observer)
    configuration = _configuration(_complete())

    def fixture_check(context):
        assert context.mode is mode
        return [PreflightRefusal("fixture_decision", "fixture_field", 3, "the fixture forbids 3")]

    with_plan = system_contributions()
    with_plan.register("fixture_plan", fixture_check)
    refusals = _refusals(configuration, _inputs(), mode, registry, contributions=with_plan)
    assert [(r.plan, r.decision, r.field, r.value) for r in refusals] == [
        ("fixture_plan", "fixture_decision", "fixture_field", 3)
    ]
    preflight(configuration, _inputs(), mode, decisions=registry, contributions=system_contributions())
    assert observer.computations == [] and observer.generators == 0


def test_contributions_run_in_registration_order_and_each_runs_once_even_after_a_refusal(observer):
    order: list[str] = []
    registry = ContributionRegistry()
    for name in ("first", "second", "third"):
        registry.register(
            name, lambda context, name=name: order.append(name) or [PreflightRefusal("d", "f", name, "r")]
        )
    refusals = _refusals(
        _configuration(_complete()), _inputs(), PreflightMode.STOCHASTIC, _registry(observer), contributions=registry
    )
    assert order == ["first", "second", "third"]
    assert [r.plan for r in refusals] == ["first", "second", "third"]


def test_a_blank_plan_or_a_check_that_is_not_callable_is_not_registered():
    registry = ContributionRegistry()
    with pytest.raises(ValueError):
        registry.register(" ", lambda context: [])
    with pytest.raises(ValueError):
        registry.register("plan", "not callable")


def test_a_mode_that_is_not_a_preflight_mode_is_refused(observer):
    with pytest.raises(TypeError):
        preflight(_configuration(_complete()), _inputs(), "stochastic", decisions=_registry(observer))


def _selections(observer, **entries):
    registry = _registry(observer)
    configuration = _configuration(_complete(**entries))
    return {
        entry.decision: registry.select(entry.decision, entry.route, entry.parameters)
        for entry in configuration.decisions
    }


def test_admit_refuses_a_rain_role_the_selected_route_does_not_take(observer):
    selections = _selections(observer, rainfall=_entry("rainfall", "single"))
    result = admit(SynthesisInput("v1", rain_roles=("total", "peak")), "sampled_components", selections)
    assert isinstance(result, Refusal)
    assert (result.reason, result.decision, result.field) == (UNSUPPORTED_ROLES, "rainfall", "roles")
    assert "peak" in result.detail
    assert admit(SynthesisInput("v2", rain_roles=("total",)), "sampled_components", selections) == Admitted(
        "sampled_components"
    )


@pytest.mark.parametrize("target", [0.0, -0.04])
def test_admit_refuses_a_nonpositive_ntr_target_under_peak_ratio_that_refuses(observer, target):
    selections = _selections(observer, ntr=_entry("ntr", "peak_ratio", nonpositive_target_handling="refuse"))
    result = admit(SynthesisInput("v1", ntr_peak_target=target), "sampled_components", selections)
    assert isinstance(result, Refusal) and result.reason == UNSUPPORTED_ROLES and result.field == "ntr_peak_target"


def test_admit_admits_a_nonpositive_target_when_the_setting_applies_it_unscaled_or_the_route_is_another(observer):
    unscaled = _selections(observer)
    other = _selections(observer, ntr=_entry("ntr", "additive_offset"))
    for selections in (unscaled, other):
        assert admit(SynthesisInput("v", ntr_peak_target=0.0), "sampled_components", selections) == Admitted(
            "sampled_components"
        )


def test_admit_ignores_an_ntr_target_for_a_form_that_reads_no_ntr(observer):
    selections = _selections(observer, ntr=_entry("ntr", "peak_ratio", nonpositive_target_handling="refuse"))
    assert isinstance(admit(SynthesisInput("v", ntr_peak_target=0.0), "coastal_only_constant", selections), Admitted)


def test_the_preflight_and_a_direct_caller_reach_the_one_admit_function(observer, monkeypatch):
    calls: list[str] = []
    real = admission_module.admit

    def spy(input, form, selections):
        calls.append(input.identity)
        return real(input, form, selections)

    monkeypatch.setattr(admission_module, "admit", spy)
    configuration = _configuration(_complete(ntr=_entry("ntr", "peak_ratio", nonpositive_target_handling="refuse")))
    vectors = (SynthesisInput("zero-peak", ntr_peak_target=0.0), SynthesisInput("fine", ntr_peak_target=1.0))
    refusals = _refusals(configuration, _inputs(vectors=vectors), PreflightMode.STOCHASTIC, _registry(observer))
    assert calls == ["zero-peak", "fine"]
    assert [(r.plan, r.decision, r.value) for r in refusals] == [("admission", "ntr", "zero-peak")]
    assert refusals[0].reason.startswith(UNSUPPORTED_ROLES)
    calls.clear()
    admission_module.admit(vectors[0], "sampled_components", _selections(observer))
    assert calls == ["zero-peak"]


def test_no_second_admission_implementation_exists_in_the_package():
    package_dir = Path(package.__file__).parent
    constructors = []
    for path in sorted(package_dir.glob("*.py")):
        tree = ast.parse(path.read_text())
        for function in [n for n in ast.walk(tree) if isinstance(n, ast.FunctionDef)]:
            for node in ast.walk(function):
                if isinstance(node, ast.Call) and getattr(node.func, "id", None) == "Refusal":
                    constructors.append((path.name, function.name))
    assert set(constructors) == {("admission.py", "admit")}


@pytest.mark.parametrize(
    ("form", "arm", "basis", "refused"),
    [
        ("sampled_components", "stochastic", "raw", True),
        ("sampled_components", "stochastic", None, True),
        ("sampled_components", "stochastic", "separated", False),
        ("legacy_components", "legacy", "raw", False),
        ("legacy_components", "legacy", "separated", True),
        ("sampled_components", "conventional_rainfall_target", "raw", False),
        ("coastal_only_constant", "absolute", "raw", False),
    ],
)
def test_an_ntr_artifact_must_declare_the_basis_the_reaching_form_reads(observer, form, arm, basis, refused):
    entries = _complete(sea_level_scenario=None) if form != "sampled_components" else _complete()
    inputs = _inputs(form=form, arm=arm, ntr_artifacts=(NtrArtifact("statistics-file", "modelled_statistic", basis),))
    if not refused:
        preflight(_configuration(entries), inputs, PreflightMode.STOCHASTIC, decisions=_registry(observer))
        return
    refusals = _refusals(_configuration(entries), inputs, PreflightMode.STOCHASTIC, _registry(observer))
    assert [(r.plan, r.decision, r.field, r.value) for r in refusals] == [("ntr_basis", "ntr", "ntr_basis", basis)]
    assert "statistics-file" in refusals[0].reason
    assert observer.computations == [] and observer.generators == 0


def test_a_form_or_arm_the_registry_does_not_declare_is_refused(observer):
    registry = _registry(observer)
    configuration = _configuration(_complete())
    refusals = _refusals(configuration, _inputs(form="component_sum"), PreflightMode.STOCHASTIC, registry)
    assert [(r.decision, r.field, r.value) for r in refusals] == [("event_form", "form", "component_sum")]
    refusals = _refusals(configuration, _inputs(arm="absolute"), PreflightMode.STOCHASTIC, registry)
    assert [(r.decision, r.field, r.value) for r in refusals] == [("event_form", "arm", "absolute")]


def test_a_form_that_applies_no_scenario_needs_none_but_the_legacy_tide_route_with_one_is_refused(observer):
    registry = _registry(observer)
    legacy_tide = _entry("tide", "legacy_recent_years", year_count=4)
    legacy = _inputs(form="legacy_components", arm="legacy")
    without = _configuration(_complete(tide=legacy_tide, sea_level_scenario=None))
    preflight(without, legacy, PreflightMode.STOCHASTIC, decisions=registry)
    with_scenario = _configuration(_complete(tide=legacy_tide))
    refusals = _refusals(with_scenario, legacy, PreflightMode.STOCHASTIC, registry)
    assert [(r.plan, r.decision, r.field, r.value) for r in refusals] == [
        ("tide_scenario", "tide", "route", "legacy_recent_years")
    ]
    assert "sea_level_scenario" in refusals[0].reason


def test_a_form_that_applies_the_scenario_refuses_its_omission(observer):
    configuration = _configuration(_complete(sea_level_scenario=None))
    refusals = _refusals(configuration, _inputs(), PreflightMode.STOCHASTIC, _registry(observer))
    assert [(r.decision, r.field) for r in refusals] == [("sea_level_scenario", "route")]
