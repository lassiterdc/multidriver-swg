"""Witnesses of the temporal-structure registry and of the `pattern_draw` and `observed_event_rescaling` routes in return-level mode.

The registry is tested as follows: its default, every registered route, then a test route registered through the
contract, with a census showing that registering it changed no module outside the registry. The routes compose invented
fixtures whose depths and donors are decidable by hand.
"""

from __future__ import annotations

import ast
import importlib
import json
import types
from dataclasses import replace
from pathlib import Path

import numpy
import pandas
import pytest

from multidriver_swg.monte_carlo_design_storms import routes as sampler_routes
from multidriver_swg.monte_carlo_design_storms.vectors import VectorEntry
from multidriver_swg.timeseries_synthesis import design_inputs, forms
from multidriver_swg.timeseries_synthesis.acceptance import legacy_attainment_only
from multidriver_swg.timeseries_synthesis.attempt import AttemptResult, DesignStormComposition
from multidriver_swg.timeseries_synthesis.design_inputs import (
    CONVENTIONAL_SHAPES,
    OBSERVED_EVENT_RESCALING,
    PATTERN_DRAW,
    TEMPORAL_STRUCTURES,
    TIMING_COPULA,
    DesignInputError,
    TemporalStructureRoute,
    draw_pattern_entry,
    gate_input,
    read_design_vectors,
    rescaling_candidate,
    vector_candidate,
)
from multidriver_swg.timeseries_synthesis.donors import (
    DonorSearchError,
    ObservedDonorIndex,
    observed_rescaling_units,
    read_observed_donor_index,
)
from multidriver_swg.timeseries_synthesis.gate import NTR, RAIN, Pass, StatisticTarget
from multidriver_swg.timeseries_synthesis.orchestrator import _evaluate
from tests.timeseries_synthesis.test_design_inputs import _files, _row
from tests.timeseries_synthesis.test_design_storm_composition import (
    DEPTH,
    _catalog,
    _depth,
    _sampled,
    _selections,
)

PACKAGE = Path(design_inputs.__file__).parent
ROUTE_NAMES = (CONVENTIONAL_SHAPES, PATTERN_DRAW, OBSERVED_EVENT_RESCALING, TIMING_COPULA)


# ---- the registry ----


def test_the_registry_holds_the_four_routes_of_table_t3_with_conventional_shapes_as_default():
    """Property: the routes built are the four the sampler names, each states its whole contract, and the default is `conventional_shapes`.

    Class: a registry missing a route the sampler names, or holding one whose contract field is empty.
    Why it is required: the sampler's registry is built from this one, so a route absent here is absent there.
    What kills it: omitting a route, or registering one with an empty draw law.
    Second correct implementation: registering each route from a table of contracts.
    """
    assert set(TEMPORAL_STRUCTURES.names()) == set(ROUTE_NAMES)
    assert TEMPORAL_STRUCTURES.default == CONVENTIONAL_SHAPES and CONVENTIONAL_SHAPES in TEMPORAL_STRUCTURES
    for route in TEMPORAL_STRUCTURES.routes():
        assert route.contract_problems() == []


def test_the_sampler_reads_its_four_route_names_and_contracts_from_this_registry():
    """Property: the sampler's temporal-structure registry holds exactly these routes with these draw laws and provenance fields, and its default is this default.

    Class: a second statement of the names or contracts that drifts from the one in synthesis.
    Why it is required: each route is stated once, in synthesis.
    What kills it: the sampler restating a name or a draw law as text.
    Second correct implementation: the sampler importing the registry's entries whole.
    """
    assert sampler_routes.TEMPORAL_STRUCTURES.names() == TEMPORAL_STRUCTURES.names()
    assert sampler_routes.TEMPORAL_STRUCTURES.default == TEMPORAL_STRUCTURES.default
    for route in TEMPORAL_STRUCTURES.routes():
        held = sampler_routes.TEMPORAL_STRUCTURES.get(route.name)
        assert (held.draw_law, held.provenance_fields) == (route.draw_law, route.provenance_fields)


@pytest.mark.parametrize(
    ("broken", "field"),
    [({"draw_law": ""}, "draw_law"), ({"provenance_fields": ()}, "provenance_fields"), ({"name": ""}, "name")],
)
def test_a_route_that_leaves_a_contract_field_empty_is_refused_naming_the_field(broken, field):
    """Property: registration refuses an entry that declares less than the contract, naming the field, and leaves the registry unchanged.

    Class: a registry that accepts an incomplete route and fails when a vector selects it.
    Why it is required: the contract is the registry's only check on a route it cannot run.
    What kills it: registering without calling `contract_problems`.
    Second correct implementation: validating in the route's constructor.
    """
    before = TEMPORAL_STRUCTURES.names()
    route = replace(TemporalStructureRoute("incomplete", "a law", ("a field",)), **broken)
    with pytest.raises(DesignInputError, match=field):
        TEMPORAL_STRUCTURES.register(route)
    assert TEMPORAL_STRUCTURES.names() == before


def test_a_held_name_a_foreign_entry_and_a_shipped_removal_are_refused():
    """Property: no route is silently replaced, another entry type is refused, and a shipped route stays.

    Class: a registration that overwrites `pattern_draw`, or an unregister that removes the default.
    Why it is required: the shipped routes are what a configuration names.
    What kills it: a dict assignment without the name check.
    Second correct implementation: a registry that is frozen after import.
    """
    with pytest.raises(DesignInputError, match="already registered"):
        TEMPORAL_STRUCTURES.register(TemporalStructureRoute(PATTERN_DRAW, "a law", ("a field",)))
    with pytest.raises(DesignInputError, match="register takes"):
        TEMPORAL_STRUCTURES.register("pattern_draw")  # type: ignore[arg-type]
    with pytest.raises(DesignInputError, match="shipped route"):
        TEMPORAL_STRUCTURES.unregister(CONVENTIONAL_SHAPES)
    with pytest.raises(DesignInputError, match="not registered; the registered names are"):
        TEMPORAL_STRUCTURES.get("never_registered")


def _state(module: types.ModuleType):
    return {name: id(value) for name, value in vars(module).items() if not name.startswith("__")}


def _modules_outside_the_registry():
    names = sorted(path.stem for path in PACKAGE.glob("*.py") if path.stem not in ("design_inputs", "__init__"))
    return [importlib.import_module(f"multidriver_swg.timeseries_synthesis.{name}") for name in names]


def _text_names(path: Path, names: set[str]) -> set[str]:
    tree = ast.parse(path.read_text(encoding="utf-8"))
    return {node.value for node in ast.walk(tree) if isinstance(node, ast.Constant) and node.value in names}


def test_a_test_route_is_selectable_through_the_contract_and_touches_no_module_outside_the_registry(tmp_path):
    """A route registered through the contract is read from a vector file and is removed again, and no other module changed.

    Class: a registry whose routes are named in a dispatch elsewhere, so that adding one edits more than the registry.
    Why it is required: adding a route is a change to the registry alone.
    What kills it: a module holding a route name as text, or a reader that checks a fixed list of names.
    Second correct implementation: reading the registered names from the registry in every module that needs them.
    """
    modules = _modules_outside_the_registry()
    before = {module.__name__: _state(module) for module in modules}
    before_names = TEMPORAL_STRUCTURES.names()
    entry = VectorEntry("event-1", "t1", {DEPTH: 12.0}, None, None, None, {})
    document = [_row(entry, "test_temporal")]
    attempts, _ = _files(tmp_path, document)
    with pytest.raises(DesignInputError, match="not registered"):
        read_design_vectors(attempts)
    TEMPORAL_STRUCTURES.register(TemporalStructureRoute("test_temporal", "no draw", ("temporal_structure",)))
    try:
        assert [v.temporal_structure for v in read_design_vectors(attempts).vectors] == ["test_temporal"]
        names = set(TEMPORAL_STRUCTURES.names())
        for path in sorted(PACKAGE.glob("*.py")):
            if path.stem != "design_inputs":
                assert _text_names(path, names) == set(), path.name
    finally:
        TEMPORAL_STRUCTURES.unregister("test_temporal")
    assert TEMPORAL_STRUCTURES.names() == before_names
    assert {module.__name__: _state(module) for module in modules} == before


def test_the_sampler_package_states_none_of_the_four_names_as_text():
    """Property: no module of the sampler package holds one of the four route names as text, so each is written once, in synthesis.

    Class: a name copied into the sampler beside the import, which can then drift.
    Why it is required: the four names are stated once.
    What kills it: restating `timing_copula` as the read kind's text.
    Second correct implementation: scanning the whole `src` tree for the four literals outside `design_inputs`.
    """
    sampler = Path(sampler_routes.__file__).parent
    for path in sorted(sampler.glob("*.py")):
        assert _text_names(path, set(ROUTE_NAMES)) == set(), path.name


# ---- pattern_draw ----


def _rain_vector(tmp_path: Path, identity: str, structure: str):
    entry = VectorEntry(identity, "t1", {DEPTH: 12.0}, None, None, None, {})
    attempts, _ = _files(tmp_path, [_row(entry, structure)])
    return read_design_vectors(attempts).vectors[0]


def test_pattern_draw_draws_one_catalog_pattern_by_a_stream_keyed_on_the_event_and_composes_it(tmp_path):
    """Property: the drawn pattern is a catalog pattern, the same stream draws it again, different streams reach both patterns, and the composed fixture event records it and attains its depth.

    Class: a draw from a fixed pool of names, from the wrong stream, or a placed pattern other than the drawn one.
    Why it is required: the route's provenance field `pattern_identifier` is what a replay and a reader rely on.
    What kills it: drawing from the shipped patterns, placing the template's own pattern, or drawing again on a recorded name.
    Second correct implementation: drawing an index into the catalog's pattern table and resolving it afterwards.
    """
    catalog = _catalog(tmp_path, [_sampled("template", "burst", 6)])
    template = catalog.entry("template")
    vector = _rain_vector(tmp_path, "event-1", PATTERN_DRAW)
    drawn = {}
    for seed in range(24):
        _, name = draw_pattern_entry(vector, template, catalog, numpy.random.default_rng(seed))
        drawn[seed] = name
    assert set(drawn.values()) == set(catalog.patterns)
    entry, name = draw_pattern_entry(vector, template, catalog, numpy.random.default_rng(3))
    assert name == drawn[3] and [p.pattern for p in entry.placements] == [name]
    assert entry.design_event_id == "event-1"

    class Spy:
        draws = 0

        def integers(self, *args, **kwargs):
            self.draws += 1
            raise AssertionError("a replay draws nothing")

    replayed, again = draw_pattern_entry(vector, template, catalog, Spy(), recorded=name)  # type: ignore[arg-type]
    assert again == name and replayed == entry
    candidate = vector_candidate(
        vector,
        template,
        gate_input(vector, (_depth(),)),
        _selections(catalog),
        provenance_record_id="vectors",
        provenance_record_sha256="ab" * 32,
        entry=entry,
        attributes={"pattern_identifier": name},
    )
    result = candidate.compose(candidate.units[0])
    assert result.passed and [record.name for record in result.composition.patterns] == [name]
    assert candidate.attributes == {"temporal_structure": PATTERN_DRAW, "pattern_identifier": name}
    assert float(result.composition.forcing["rainfall"].sum()) == pytest.approx(12.0)


def test_pattern_draw_refuses_a_vector_of_another_structure(tmp_path):
    """Property: a vector whose structure is not `pattern_draw` is not given a drawn pattern.

    Class: a draw applied to every vector, silently replacing a catalog entry's own placements.
    Why it is required: conventional shapes keep the entry's placements.
    What kills it: dropping the structure check.
    Second correct implementation: dispatching on the structure before calling the draw.
    """
    catalog = _catalog(tmp_path, [_sampled("template", "burst", 6)])
    vector = _rain_vector(tmp_path, "event-1", CONVENTIONAL_SHAPES)
    with pytest.raises(DesignInputError, match="not 'pattern_draw'"):
        draw_pattern_entry(vector, catalog.entry("template"), catalog, numpy.random.default_rng(0))


# ---- observed_event_rescaling ----

DONOR_RAIN = {"e1": numpy.array([0.0, 2.0, 4.0, 2.0]), "e2": numpy.array([1.0, 1.0, 6.0, 0.0])}
DONOR_SURGE = {"e1": numpy.array([0.0, 0.5, 1.0, 0.5]), "e3": numpy.array([0.2, 0.4, 0.8, 0.2])}
INDEX = ObservedDonorIndex("observed-set", "d" * 64, {"e1": ("rain", "surge"), "e2": ("rain",), "e3": ("surge",)})
LEGACY = legacy_attainment_only({"attempt_limit": 3, "rtol": 0.1, "atol": 0.1, "max_length_hours": 100.0})


def _compose_donor_unit(vector):
    """Compose a donor unit by rescaling each trace's donor to the vector's target, as the run's routes would."""
    hours = pandas.TimedeltaIndex([pandas.Timedelta(hours=i) for i in range(4)], name="time")

    def compose(unit):
        rain = DONOR_RAIN[unit.donor("rain")]
        surge = DONOR_SURGE[unit.donor("surge")]
        frame = pandas.DataFrame(
            {
                "rainfall": rain * vector.rain_values[DEPTH] / rain.sum(),
                "separated_ntr": surge * vector.ntr_peak_target / surge.max(),
            },
            index=hours,
        )
        composition = DesignStormComposition(
            vector.identity,
            forms.SAMPLED_COMPONENTS,
            "stochastic",
            None,
            frame,
            (),
            (),
            "0" * 64,
            DEPTH,
            vector.rain_values[DEPTH],
            None,
            None,
            None,
            None,
            None,
            None,
            None,
        )
        return AttemptResult(composition, Pass())

    return compose


def _donor_vector(tmp_path: Path):
    entry = VectorEntry("event-1", "t1", {DEPTH: 12.0}, "ntr_peak", 1.5, None, {})
    attempts, _ = _files(tmp_path, [_row(entry, OBSERVED_EVENT_RESCALING)])
    return read_design_vectors(attempts).vectors[0]


def test_observed_event_rescaling_composes_a_fixture_event_and_records_the_index_and_each_trace_donor(tmp_path):
    """Property: a donor drawn from the index fills each trace, the event is composed attaining its targets, and the attempt records the index identifier and digest and, per trace, the donor event and role.

    Class: a donor that fills a role it does not have, a record that omits the digest or a trace's role, or targets not attained.
    Why it is required: the publisher checks these fields against the index .
    What kills it: drawing from every event regardless of role, or recording the index identifier alone.
    Second correct implementation: building each unit from a stored donor order rather than a permutation.
    """
    vector = _donor_vector(tmp_path)
    statistics = (
        StatisticTarget(DEPTH, RAIN, 12.0, lambda f: float(f["rainfall"].sum())),
        StatisticTarget("ntr_peak", NTR, 1.5, lambda f: float(f["separated_ntr"].max())),
    )
    candidate = rescaling_candidate(
        vector,
        INDEX,
        numpy.random.default_rng(5),
        _compose_donor_unit(vector),
        gate_input(vector, statistics),
        form=forms.SAMPLED_COMPONENTS,
        arm="stochastic",
        provenance_record_id="vectors",
        provenance_record_sha256="ab" * 32,
        attempt_limit=3,
    )
    for unit in candidate.units:
        assert INDEX.events[unit.donor("rain")].count("rain") == 1 and "surge" in INDEX.events[unit.donor("surge")]
        assert (unit.donor_index_identifier, unit.donor_index_digest) == ("observed-set", "d" * 64)
        assert [trace.role for trace in unit.traces] == ["rain", "surge"]
    assert len({unit.donor("rain") for unit in candidate.units}) == len(candidate.units)  # without replacement
    evaluation = _evaluate(candidate, {"design_event_id": "event-1"}, {}, LEGACY, None)
    assert evaluation.admissible and evaluation.forcing is not None
    assert float(evaluation.forcing["rainfall"].sum()) == pytest.approx(12.0)
    assert float(evaluation.forcing["separated_ntr"].max()) == pytest.approx(1.5)
    unit = json.loads(json.dumps(evaluation.token.body["unit"]))
    assert unit["donor_index_identifier"] == "observed-set" and unit["donor_index_digest"] == "d" * 64
    assert {(t["role"], t["event_identifier"]) for t in unit["traces"]} == {
        ("rain", candidate.units[0].donor("rain")),
        ("surge", candidate.units[0].donor("surge")),
    }
    assert candidate.attributes["donor_index_identifier"] == "observed-set"
    assert candidate.observed_event_dataset_id == "observed-set"


def test_the_donor_draw_is_keyed_on_its_stream_and_a_recorded_order_replays_with_no_draw():
    """Property: one stream gives one order, a recorded order is validated against the index and returned with no draw, and a donor that lacks a role is refused.

    Class: a draw that depends on call order across events, a replay that draws, or a recorded donor accepted for a role it cannot fill.
    Why it is required: the donor of an event may not move when another event is added, and a replay may not draw.
    What kills it: sharing one generator across events, or skipping the role check on a recorded donor.
    Second correct implementation: ranking the donors by a hash of the identifier and the seed.
    """
    one = observed_rescaling_units(INDEX, ("rain", "surge"), numpy.random.default_rng(11), 5)
    again = observed_rescaling_units(INDEX, ("rain", "surge"), numpy.random.default_rng(11), 5)
    assert one == again and len(one) == 2  # the surge role has two donors
    recorded = [{"rain": u.donor("rain"), "surge": u.donor("surge")} for u in one]

    class Spy:
        def permutation(self, *args):
            raise AssertionError("a replay draws nothing")

    assert observed_rescaling_units(INDEX, ("rain", "surge"), Spy(), 5, recorded=recorded) == one  # type: ignore[arg-type]
    with pytest.raises(DonorSearchError, match="does not fill role 'surge'"):
        observed_rescaling_units(INDEX, ("surge",), Spy(), 1, recorded=[{"surge": "e2"}])  # type: ignore[arg-type]
    with pytest.raises(DonorSearchError, match="holds no event that fills role"):
        observed_rescaling_units(
            ObservedDonorIndex("i", "d", {"e2": ("rain",)}), ("surge",), numpy.random.default_rng(0), 1
        )


def test_the_donor_index_file_is_read_with_its_identifier_digest_and_roles(tmp_path):
    """Property: `observed_donor_index.json` of schema 1 is read into the index the route draws from, and a file of another schema is refused.

    Class: a reader that drops the digest, reads roles as a string, or accepts any schema.
    Why it is required: the digest and identifier are what each attempt records.
    What kills it: reading `event_set_digest` as the identifier.
    Second correct implementation: reading through the identification system's own reader.
    """
    path = tmp_path / "observed_donor_index.json"
    path.write_text(
        json.dumps(
            {
                "schema": 1,
                "observed_event_dataset_id": "observed-set",
                "event_set_digest": "d" * 64,
                "events": [{"id": "e1", "roles": ["rain", "surge"]}, {"id": "e2", "roles": ["rain"]}],
            }
        )
    )
    index = read_observed_donor_index(path)
    assert (index.identifier, index.digest) == ("observed-set", "d" * 64)
    assert index.eligible("rain") == ("e1", "e2") and index.eligible("surge") == ("e1",)
    path.write_text(json.dumps({"schema": 2, "events": []}))
    with pytest.raises(DonorSearchError, match="schema 1"):
        read_observed_donor_index(path)
