"""Tests of the route registries (T-15, DR-12): every registered route draws, and an extension touches its registry alone.

Each registry is tested the way DR-12 states: its default route first, then every registered route, then a test route
registered through the contract. A fixture run per registered route of each decision completes and publishes the route
name on every attempt. The CENSUS compares the state of every module of the package outside `routes` before and after a
test route of each registry is registered, selected, run and removed, and scans the source of every such module for a
route name written as text: a route name is written in `routes` only, so adding a route names it nowhere else.
"""

from __future__ import annotations

import ast
import types
from dataclasses import replace
from pathlib import Path

import pytest

from multidriver_swg.monte_carlo_design_storms import routes, target_level
from multidriver_swg.monte_carlo_design_storms.companions import sample_target
from multidriver_swg.monte_carlo_design_storms.placement import PlacedPoint
from multidriver_swg.monte_carlo_design_storms.routes import (
    CoordinateScope,
    Formulation,
    PlacementLaw,
    Registry,
    RouteError,
    TargetDefinition,
    TemporalStructure,
)
from tests.monte_carlo_design_storms import (
    DONOR_INDEX,
    NTR,
    RAIN,
    SEED,
    TIMING_COPULA,
    admitted,
    config,
    target,
)

PACKAGE = Path(routes.__file__).parent
MODULES = sorted(path for path in PACKAGE.glob("*.py") if path.name != "routes.py")


def _joint(**fields):
    return target(routes.MCDS_OR, realizations=2, **fields)


def _componentwise(**fields):
    fields.setdefault("copula", None)
    fields.setdefault("target_definition", routes.COMPONENTWISE_MARGINAL_LEVELS)
    return target(routes.MCDS_AND, occurrence_record=None, realizations=2, **fields)


def _run(raw, inputs=None):
    envelopes = sample_target(admitted(raw, inputs=inputs), SEED)
    assert envelopes and {envelope.outcome for envelope in envelopes} == {"admitted"}
    return envelopes


@pytest.mark.parametrize("name", routes.FORMULATIONS.names())
def test_every_registered_formulation_runs_and_publishes_its_name(name):
    """T-15: a fixture target of each formulation completes and names it on every attempt."""
    entry = routes.FORMULATIONS.get(name)
    fixtures = {routes.UNIVARIATE: target(routes.MCDS_U, realizations=2), routes.JOINT: _joint()}
    raw = {**fixtures[entry.level_read], "formulation": name}
    assert {envelope.routes[routes.FORMULATION] for envelope in _run(raw)} == {name}


@pytest.mark.parametrize("name", routes.TARGET_DEFINITIONS.names())
def test_every_registered_target_definition_runs_and_publishes_its_name(name):
    """T-15: each definition's fixture target completes and the route name is published on every attempt."""
    raw = _joint() if name == routes.TARGET_DEFINITIONS.default else _componentwise()
    assert {envelope.routes[routes.TARGET_DEFINITION] for envelope in _run({**raw, "target_definition": name})} == {
        name
    }


@pytest.mark.parametrize("name", routes.PLACEMENT_LAWS.names())
def test_every_registered_placement_law_runs_and_publishes_its_name(name):
    """T-15: a joint fixture target under each placement law completes and publishes the law's name."""
    envelopes = _run(_joint(placement=name))
    assert {envelope.routes[routes.PLACEMENT_LAW] for envelope in envelopes} == {name}
    assert all(abs(envelope.solver["residual"]) <= 1e-10 for envelope in envelopes)


@pytest.mark.parametrize("name", routes.COORDINATE_SCOPES.names())
def test_every_registered_coordinate_scope_runs_and_publishes_its_name(name):
    """T-15: the coordinate scope is read from the configuration and published on every attempt."""
    assert {envelope.routes[routes.COORDINATE_SCOPE] for envelope in _run(_joint(coordinate_scope=name))} == {name}


@pytest.mark.parametrize("name", routes.TEMPORAL_STRUCTURES.names())
def test_every_registered_temporal_structure_runs_and_publishes_its_name(name):
    """T-15: each temporal structure the sampler passes on is run with the input it reads, and published."""
    entry = routes.TEMPORAL_STRUCTURES.get(name)
    reads = {
        routes.TIMING_COPULA_READ: {"timing_copula_identifier": TIMING_COPULA},
        routes.OBSERVED_DONOR_INDEX: {"donor_index": DONOR_INDEX},
    }
    fields = {key: value for kind in entry.inputs for key, value in reads[kind].items()}
    envelopes = _run(_joint(temporal_structure=name, **fields))
    assert {envelope.routes[routes.TEMPORAL_STRUCTURE] for envelope in envelopes} == {name}
    assert {envelope.timing["temporal_structure"] for envelope in envelopes} == {name}


def test_each_registry_declares_the_default_the_design_names_for_it():
    """T3: the defaults of the sampling design, and no default for the formulation."""
    assert routes.FORMULATIONS.default is None
    assert routes.TARGET_DEFINITIONS.default == routes.FITTED_LEVEL
    assert routes.PLACEMENT_LAWS.default == routes.CONDITIONAL_THIN_BAND
    assert routes.COORDINATE_SCOPES.default == routes.ATTAINED_ROLES
    assert routes.TEMPORAL_STRUCTURES.default == routes.CONVENTIONAL_SHAPES
    for registry in routes.REGISTRIES.values():
        assert registry.default is None or registry.default in registry


def test_the_routes_built_in_this_run_are_the_routes_of_table_t3():
    """The shipped routes of each registry are the ones T3 lists as built."""
    assert set(routes.FORMULATIONS.names()) == {routes.MCDS_U, routes.MCDS_AND, routes.MCDS_OR}
    assert set(routes.TARGET_DEFINITIONS.names()) == {routes.FITTED_LEVEL, routes.COMPONENTWISE_MARGINAL_LEVELS}
    assert set(routes.PLACEMENT_LAWS.names()) == {
        routes.CONDITIONAL_THIN_BAND,
        routes.DENSITY_ARC_LENGTH,
        routes.MOST_LIKELY_POINT,
    }
    assert set(routes.COORDINATE_SCOPES.names()) == {routes.ATTAINED_ROLES, routes.AUDIT_COORDINATES}
    assert set(routes.TEMPORAL_STRUCTURES.names()) == {
        routes.CONVENTIONAL_SHAPES,
        routes.PATTERN_DRAW,
        routes.OBSERVED_EVENT_RESCALING,
        routes.TIMING_COPULA,
    }


def test_every_shipped_entry_states_its_whole_contract():
    """Each shipped entry passes its own contract check, and a joint formulation names a kind."""
    for registry in routes.REGISTRIES.values():
        for name in registry.names():
            assert registry.get(name).contract_problems() == []
    assert routes.FORMULATIONS.get(routes.MCDS_AND).kind != routes.FORMULATIONS.get(routes.MCDS_OR).kind


def _entry(kind, name):
    inputs = {routes.UNIVARIATE: (routes.MARGINAL_FIT,)}
    return {
        "formulation": Formulation(name, 1, routes.UNIVARIATE),
        "definition": TargetDefinition(name, inputs, (routes.MCDS_U,), "a label", lambda *a: None, lambda *a: None),
        "law": PlacementLaw(name, "a law", ("a sampler",), "a benchmark", lambda *a: None),
        "scope": CoordinateScope(name, "a rule"),
        "temporal": TemporalStructure(name, (), "a law", ("a field",)),
    }[kind]


@pytest.mark.parametrize(
    ("registry", "kind", "broken", "field"),
    [
        (routes.FORMULATIONS, "formulation", {"statistic_count": 0}, "statistic_count"),
        (routes.FORMULATIONS, "formulation", {"level_read": "bivariate"}, "level_read"),
        (routes.FORMULATIONS, "formulation", {"level_read": routes.JOINT, "kind": None}, "kind"),
        (routes.TARGET_DEFINITIONS, "definition", {"inputs": {}}, "inputs"),
        (routes.TARGET_DEFINITIONS, "definition", {"formulations": ()}, "formulations"),
        (routes.TARGET_DEFINITIONS, "definition", {"label": ""}, "label"),
        (routes.TARGET_DEFINITIONS, "definition", {"check": None}, "check"),
        (routes.PLACEMENT_LAWS, "law", {"law": ""}, "law"),
        (routes.PLACEMENT_LAWS, "law", {"samplers": ()}, "samplers"),
        (routes.PLACEMENT_LAWS, "law", {"benchmark": ""}, "benchmark"),
        (routes.PLACEMENT_LAWS, "law", {"place": None}, "place"),
        (routes.COORDINATE_SCOPES, "scope", {"binding_rule": ""}, "binding_rule"),
        (routes.TEMPORAL_STRUCTURES, "temporal", {"draw_law": ""}, "draw_law"),
        (routes.TEMPORAL_STRUCTURES, "temporal", {"provenance_fields": ()}, "provenance_fields"),
    ],
)
def test_a_registration_that_leaves_a_contract_field_empty_is_refused_naming_the_field(registry, kind, broken, field):
    """The contract is checked at registration: an entry that declares less than its contract is refused."""
    before = registry.names()
    with pytest.raises(RouteError, match=field):
        registry.register(replace(_entry(kind, "incomplete_route"), **broken))
    assert registry.names() == before


def test_a_registration_with_a_held_name_or_another_entry_type_is_refused_and_a_shipped_route_cannot_be_removed():
    """No route is silently replaced, an entry of the wrong type is refused, and the shipped routes stay."""
    with pytest.raises(RouteError, match="already registered"):
        routes.PLACEMENT_LAWS.register(_entry("law", routes.CONDITIONAL_THIN_BAND))
    with pytest.raises(RouteError, match="register takes"):
        routes.PLACEMENT_LAWS.register(_entry("scope", "wrong_type"))
    with pytest.raises(RouteError, match="shipped route"):
        routes.PLACEMENT_LAWS.unregister(routes.CONDITIONAL_THIN_BAND)
    with pytest.raises(RouteError, match="no route named"):
        routes.PLACEMENT_LAWS.unregister("never_registered")
    with pytest.raises(RouteError, match="not registered; the registered names are"):
        routes.PLACEMENT_LAWS.get("never_registered")


def test_an_extension_point_is_refused_by_name_with_its_contract_until_a_route_is_registered_for_it():
    """T3: the two extension points are named, with the contract that enabling each states, and refuse until enabled."""
    for (decision, name), contract in routes.EXTENSION_POINTS.items():
        registry = routes.REGISTRIES[decision]
        assert name not in registry
        with pytest.raises(RouteError, match="extension point") as refused:
            registry.get(name)
        assert contract in str(refused.value)
    assert {decision for decision, _ in routes.EXTENSION_POINTS} == {routes.TARGET_DEFINITION, routes.COORDINATE_SCOPE}


def _state(module: types.ModuleType):
    """A module's namespace: each public name with the identity of its value, which a registration must not change."""
    return {name: id(value) for name, value in vars(module).items() if not name.startswith("__")}


def _package_state():
    import importlib

    names = [path.stem for path in MODULES if path.stem != "__init__"]
    modules = [importlib.import_module(f"{routes.__package__}.{name}") for name in names]
    return {module.__name__: _state(module) for module in modules}


def _registry_names():
    return {decision: registry.names() for decision, registry in routes.REGISTRIES.items()}


def _route_names_in(path: Path, names: set[str]) -> set[str]:
    tree = ast.parse(path.read_text(encoding="utf-8"))
    return {node.value for node in ast.walk(tree) if isinstance(node, ast.Constant) and node.value in names}


def test_no_module_outside_the_registry_names_a_route_as_text():
    """The census of source: every route name of every registry is written in `routes` only, so a route is added there alone."""
    names = {name for registry in routes.REGISTRIES.values() for name in registry.names()}
    names |= {name for _, name in routes.EXTENSION_POINTS}
    assert len(names) > 10
    for path in MODULES:
        assert _route_names_in(path, names) == set(), path.name


def test_a_test_route_of_every_registry_is_selectable_runs_and_touches_no_module_outside_routes():
    """T-15: register a test route per registry through its contract, run a target on each, and diff the package."""
    before_state, before_names = _package_state(), _registry_names()

    def scaled_level(prepared):
        level = target_level._resolve_fitted_level(prepared)
        return replace(level, values={name: 2.0 * value for name, value in level.values.items()})

    def midpoint(level_set, generator):
        point = level_set.point(0.0)
        return PlacedPoint(point.u, point.residual, point.iterations)

    test_formulation = Formulation("MCDS-U-TEST", 1, routes.UNIVARIATE)
    test_definition = TargetDefinition(
        "test_doubled_level",
        {routes.UNIVARIATE: (routes.MARGINAL_FIT,)},
        ("MCDS-U-TEST",),
        "twice the fitted level",
        lambda level, prepared: None,
        scaled_level,
    )
    test_law = PlacementLaw("test_midpoint", "the anti-diagonal midpoint", ("none",), "its own point", midpoint)
    test_scope = CoordinateScope("test_scope", "binds nothing")
    test_temporal = TemporalStructure("test_temporal", (), "no draw", ("temporal_structure",))
    registered = []
    try:
        for registry, entry in (
            (routes.FORMULATIONS, test_formulation),
            (routes.TARGET_DEFINITIONS, test_definition),
            (routes.PLACEMENT_LAWS, test_law),
            (routes.COORDINATE_SCOPES, test_scope),
            (routes.TEMPORAL_STRUCTURES, test_temporal),
        ):
            registry.register(entry)
            registered.append((registry, entry.name))
        assert all(name in registry for registry, name in registered)
        names = {name for registry in routes.REGISTRIES.values() for name in registry.names()}
        assert all(_route_names_in(path, names) == set() for path in MODULES)

        placed = _run(
            _joint(placement="test_midpoint", coordinate_scope="test_scope", temporal_structure="test_temporal")
        )
        assert {tuple(e.coordinates.items()) for e in placed} != set()
        assert all(e.coordinates[RAIN] - e.coordinates[NTR] == pytest.approx(0.0, abs=1e-9) for e in placed)
        assert {e.routes[routes.PLACEMENT_LAW] for e in placed} == {"test_midpoint"}
        assert {e.routes[routes.COORDINATE_SCOPE] for e in placed} == {"test_scope"}
        assert {e.routes[routes.TEMPORAL_STRUCTURE] for e in placed} == {"test_temporal"}

        doubled = _run(
            {
                **target(routes.MCDS_U, realizations=2),
                "formulation": "MCDS-U-TEST",
                "target_definition": "test_doubled_level",
            }
        )
        plain = _run(target(routes.MCDS_U, realizations=2))
        assert {e.target_values[RAIN] for e in doubled} == {2.0 * e.target_values[RAIN] for e in plain}
        assert {e.routes[routes.FORMULATION] for e in doubled} == {"MCDS-U-TEST"}
        assert {e.routes[routes.TARGET_DEFINITION] for e in doubled} == {"test_doubled_level"}
    finally:
        for registry, name in reversed(registered):
            registry.unregister(name)
    assert _registry_names() == before_names
    assert _package_state() == before_state


def test_an_extension_point_is_enabled_by_registering_a_route_under_its_name():
    """T3: `ensemble_empirical_nearest` and `extended_attainment` register through their contracts and are then selectable."""
    resolver = TargetDefinition(
        "ensemble_empirical_nearest",
        {routes.JOINT: (routes.MARGINAL_FIT,)},
        (routes.MCDS_AND,),
        "the nearest return period of a generated ensemble",
        lambda level, prepared: None,
        lambda prepared: None,
    )
    scope = CoordinateScope("extended_attainment", "binds the roles a synthesis declaration adds")
    try:
        routes.TARGET_DEFINITIONS.register(resolver)
        routes.COORDINATE_SCOPES.register(scope)
        parsed = config(
            [_componentwise(target_definition="ensemble_empirical_nearest", coordinate_scope="extended_attainment")]
        ).targets[0]
        assert parsed.target_definition.value == "ensemble_empirical_nearest"
        assert parsed.coordinate_scope.value == "extended_attainment"
    finally:
        routes.TARGET_DEFINITIONS.unregister("ensemble_empirical_nearest")
        routes.COORDINATE_SCOPES.unregister("extended_attainment")
    with pytest.raises(RouteError, match="extension point"):
        routes.TARGET_DEFINITIONS.get("ensemble_empirical_nearest")


def test_a_registry_holds_its_own_entries_only():
    """Two registries of one entry type keep separate entries, so a route of one decision is not one of another."""
    first: Registry = Registry("first", None, CoordinateScope)
    second: Registry = Registry("second", None, CoordinateScope)
    first.register(CoordinateScope("only_here", "a rule"))
    assert "only_here" in first and "only_here" not in second
