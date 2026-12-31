"""Independent witnesses of the shared attempt (`attempt.attempt`), written from the stated behaviour of the composition.

Every fixture is invented and written to a temporary directory. The expected values are decided by hand from the pattern
curves below (all depth falls in known steps), never read back from the module under test.
"""

from __future__ import annotations

import ast
import json
from pathlib import Path

import numpy
import pandas
import pytest

import multidriver_swg.timeseries_synthesis as package
from multidriver_swg.timeseries_synthesis import attempt as attempt_module
from multidriver_swg.timeseries_synthesis import design_storms, forms, replay
from multidriver_swg.timeseries_synthesis.acceptance import CURRENT_THREE_CHECKS, AcceptancePolicy
from multidriver_swg.timeseries_synthesis.attempt import CompositionSelections, attempt
from multidriver_swg.timeseries_synthesis.decisions import DECISIONS, DecisionRegistry
from multidriver_swg.timeseries_synthesis.design_storms import read_design_storm_catalog
from multidriver_swg.timeseries_synthesis.gate import (
    ATTAINMENT_MISSED,
    NTR,
    RAIN,
    UNATTRIBUTED,
    GateInput,
    StatisticTarget,
)
from multidriver_swg.timeseries_synthesis.rain import RainRoles, register_rainfall_decision
from multidriver_swg.timeseries_synthesis.scenario import ObservedBaseline, SeaLevelScenario
from multidriver_swg.timeseries_synthesis.tide import TideRecord, TideRoute, tide_generator
from multidriver_swg.timeseries_synthesis.timing import LagSequence
from multidriver_swg.timeseries_synthesis.window import CONFIGURED_SINGLE_RULE, WINDOW_DECISION

DEPTH, INTENSITY = "event_depth_mm", "max_intensity_mm_hr"
ROLES = RainRoles(DEPTH, INTENSITY, 1)
DATUM, EPOCH, UNITS = "NAVD88", "1983-2001", "ft"
MSL_LEVEL = 0.2
HOUR = pandas.Timedelta(1, unit="h")
POLICY = AcceptancePolicy(
    CURRENT_THREE_CHECKS, 3, 1e-6, 1e-6, 48.0, outside_event_type=False, lag_out_of_bound=False, lag_bound_hours=12.0
)
BUFFERS = {
    "pre_rain_buffer_hours": 1.0,
    "post_rain_buffer_hours": 1.0,
    "peak_buffer_hours": 1.0,
    "significant_pulse_fraction": 0.5,
}
# All depth falls in the step from hour 2 to hour 3 of a 6 h pattern: the rain peak is at 2 h.
_BURST = "hours,value\n0,0\n2,0\n3,1\n6,1\n"
# Depth fractions per 1 h step of a 3 h pattern: 0, 0.4, 0.6.
_RAMP = "hours,value\n0,0\n1,0\n2,0.4\n3,1\n"
_SHAPE = "hours,value\n-2,0.2\n0,1.0\n2,0.4\n"
_PATTERNS = {"burst": _BURST, "ramp": _RAMP}


class CountingGenerator:
    """A seeded generator that counts every draw it makes."""

    def __init__(self, seed: int = 0) -> None:
        self.inner, _ = tide_generator(seed, {})
        self.draws = 0

    def uniform(self, *args, **kwargs):
        self.draws += 1
        return self.inner.uniform(*args, **kwargs)

    def integers(self, *args, **kwargs):
        self.draws += 1
        return self.inner.integers(*args, **kwargs)


def _tide_record() -> TideRecord:
    index = pandas.date_range("2018-01-01", "2019-12-31 23:00", freq="1h", name="date_time")
    values = numpy.sin(numpy.arange(len(index)) * 2 * numpy.pi / 12.42)
    return TideRecord(pandas.Series(values, index=index, name="tide_ft"))


def _pattern_block(name: str) -> dict:
    return {
        "name": name,
        "source_kind": "supplied",
        "path": f"{name}.csv",
        "form": "cumulative",
        "axis": "hours",
        "source": "fixture",
        "licence": "public domain",
    }


def _rain_entry(identifier: str, pattern: str, duration: float, **fields) -> dict:
    entry = {
        "design_event_id": identifier,
        "target_family": "rainfall_target",
        "coastal_method": "component_sum",
        "arm": "conventional_rainfall_target",
        "month": 9,
        "duration_hours": duration,
        "step_hours": 1,
        "placements": [{"pattern": pattern, "weight": 1, "offset_hours": 0}],
    }
    entry.update(fields)
    return entry


def _combined_entry(identifier: str = "combined", lag: float = 3) -> dict:
    return _rain_entry(
        identifier,
        "burst",
        6,
        target_family="combined_target",
        arm="conventional_combined_target",
        configured_lag_hours=lag,
    )


def _constant_rain_entry(identifier: str = "rain_const") -> dict:
    entry = _rain_entry(
        identifier,
        "ramp",
        3,
        coastal_method="constant_boundary",
        arm="absolute",
        elevation_meaning="absolute",
        value=2.0,
        value_units=UNITS,
        static_datum=DATUM,
        value_source="fixture",
    )
    del entry["month"]
    return entry


def _catalog(tmp_path: Path, entries: list[dict]):
    for name, text in _PATTERNS.items():
        (tmp_path / f"{name}.csv").write_text(text)
    (tmp_path / "shape.csv").write_text(_SHAPE)
    document = {
        "entries": entries,
        "patterns": [_pattern_block(name) for name in _PATTERNS],
        "supplied_ntr_shape": {"path": "shape.csv", "basis": forms.NTR_SEPARATED},
    }
    path = tmp_path / "catalog.json"
    path.write_text(json.dumps(document))
    return read_design_storm_catalog(path)


def _selections(catalog, generator: CountingGenerator | None = None, **given) -> CompositionSelections:
    registry = DecisionRegistry()
    register_rainfall_decision(ROLES, DEPTH, registry)
    baseline = ObservedBaseline(MSL_LEVEL, DATUM, EPOCH, UNITS, "baseline-a", "bytes-a")
    fields = {
        "rainfall": registry.select("rainfall", "single_multiplier"),
        "rain_roles": ROLES,
        "rain_role": DEPTH,
        "rain_target": 12.0,
        "surge_source": DECISIONS.select("surge_source", "supplied_ntr_pattern"),
        "lag_sequence": LagSequence(("configured_lag",), "instantaneous_peak", "no_truncation"),
        "tide_route": TideRoute("month_matched_any_year", _tide_record(), {}, generator or CountingGenerator()),
        "scenario": SeaLevelScenario("observed_epoch", DATUM, EPOCH, UNITS, baseline=baseline),
        "reference_time": 2050,
        "window": DECISIONS.select(WINDOW_DECISION, CONFIGURED_SINGLE_RULE, BUFFERS),
        "policy": POLICY,
    }
    fields.update(given)
    return CompositionSelections(catalog, **fields)


def _depth(target: float) -> StatisticTarget:
    return StatisticTarget(DEPTH, RAIN, target, lambda frame: float(frame["rainfall"].sum()))


def _ntr_peak(target: float) -> StatisticTarget:
    return StatisticTarget("ntr_peak", NTR, target, lambda frame: float(frame["separated_ntr"].max()))


def _gate_input(identifier: str, *statistics: StatisticTarget, ntr_peak_target: float | None = None) -> GateInput:
    return GateInput(identifier, (DEPTH,), ntr_peak_target, statistics=statistics)


def _buffers(**overrides):
    return DECISIONS.select(WINDOW_DECISION, CONFIGURED_SINGLE_RULE, {**BUFFERS, **overrides})


# ---- behaviour witnesses ----


def test_a_miss_the_window_step_caused_is_not_blamed_on_the_rain_driver(tmp_path: Path) -> None:
    """Property: when the window rule's padding changes the value a statistic reads, the resulting attainment miss is not attributed to the rain driver.

    Class: an attempt that gates the windowed series with no evidence that the window changed what was read, so a miss the window caused is blamed on the rain route and the retry controller redraws the wrong driver.
    Why it is required: the private attribution is the retry controller's only input, and a window-caused miss is not a rain miss.
    What kills it: passing an empty evidence mapping to the gate, or computing evidence from the final series only.
    Second correct implementation: the gate called with the composed series and the window evidence the orchestrator measured.
    """
    # The combined arm composes on the entry grid (7 points, 12 mm in one step, mean rate 12/7) and the window rule then
    # reindexes it onto the rain and NTR-peak extent (5 points, mean 12/5): a statistic fixed at the unwindowed mean is
    # missed by the window alone, while the depth and the NTR peak are kept.
    mean_rate = StatisticTarget("mean_rate", RAIN, 12 / 7, lambda frame: float(frame["rainfall"].mean()))
    catalog = _catalog(tmp_path, [_combined_entry(lag=2)])
    gate_input = _gate_input("combined", _depth(12.0), _ntr_peak(1.5), mean_rate, ntr_peak_target=1.5)
    outcome = attempt(catalog.entry("combined"), gate_input, _selections(catalog))
    assert outcome.composition.forcing is not None and len(outcome.composition.forcing) == 5
    assert not outcome.passed and outcome.reason == ATTAINMENT_MISSED
    assert outcome.attribution == UNATTRIBUTED


def test_a_combined_target_attains_its_ntr_peak_when_the_window_keeps_the_peak_and_its_buffers(tmp_path: Path) -> None:
    """Property: a combined target passes the gate with both statistics attained, and a peak buffer neither loses the NTR peak nor reads past the resolved tide.

    Class: a window that crops the NTR peak, or an extent that reaches past the tide window and leaves unfilled steps.
    Why it is required: the combined arm's attainment is read off the windowed series, and a missing tide step fails integrity.
    What kills it: windowing the series before the NTR is placed, or ignoring the peak buffer.
    Second correct implementation: widening the tide window by the peak buffer before composing.
    """
    catalog = _catalog(tmp_path, [_combined_entry(lag=2)])
    gate_input = _gate_input("combined", _depth(12.0), _ntr_peak(1.5), ntr_peak_target=1.5)
    outcome = attempt(catalog.entry("combined"), gate_input, _selections(catalog, window=_buffers(peak_buffer_hours=1)))
    forcing = outcome.composition.forcing
    assert outcome.passed, (outcome.reason, outcome.attribution)
    assert forcing is not None
    assert forcing["separated_ntr"].max() == pytest.approx(1.5)
    assert forcing["rainfall"].sum() == pytest.approx(12.0)
    assert not forcing.isna().any().any()


def test_the_zero_ntr_arm_pads_before_the_first_sample_when_the_buffer_reaches_before_it(tmp_path: Path) -> None:
    """Property: a pre-rain buffer that reaches before the entry's first sample pads the rain with zeros ahead of the first step and keeps the single rain step in its place.

    Class: an extent whose negative start is clamped to the grid, shifting the rain, or a tide window shorter than the extent.
    Why it is required: the extent is in steps from the first sample and is never shortened.
    What kills it: slicing the rain with a negative start, or resolving the tide on the entry's duration instead of the extent.
    Second correct implementation: building the frame on the extent and writing the rain into it by offset.
    """
    catalog = _catalog(tmp_path, [_rain_entry("rain_only", "burst", 6)])
    selections = _selections(catalog, window=_buffers(pre_rain_buffer_hours=4.0))
    outcome = attempt(catalog.entry("rain_only"), _gate_input("rain_only", _depth(12.0)), selections)
    forcing, extent = outcome.composition.forcing, outcome.composition.window_extent
    # The rain sits in the step that starts at 2 h, so p0 = p1 = 2: the extent starts at 2 - 4 = -2 and ends one post buffer later.
    assert outcome.passed, (outcome.reason, outcome.attribution)
    assert extent is not None and (extent.start_step, extent.end_step) == (-2, 3)
    assert forcing is not None and len(forcing) == 6
    assert forcing["rainfall"].to_numpy() == pytest.approx([0, 0, 0, 0, 12, 0])
    assert (forcing[forms.MEAN_SEA_LEVEL_TERM] == MSL_LEVEL).all()


def test_two_attempts_from_one_seed_agree_and_a_different_seed_changes_only_the_tide(tmp_path: Path) -> None:
    """Property: the composition is a pure function of the entry, selections and the generator's stream: one seed gives one forcing, and another seed leaves the rainfall unchanged.

    Class: an attempt that draws from a global stream, or whose rainfall depends on a draw.
    Why it is required: replay and the retry loop assume the draws are the generator's alone and the pattern is deterministic.
    What kills it: a module-level random call, or sampling the rain after the tide draw.
    Second correct implementation: the same, with a spawned child generator.
    """
    catalog = _catalog(tmp_path, [_rain_entry("rain_only", "burst", 6)])
    gate_input = _gate_input("rain_only", _depth(12.0))

    def run(seed: int):
        return attempt(
            catalog.entry("rain_only"), gate_input, _selections(catalog, CountingGenerator(seed))
        ).composition

    first, again, other = run(5), run(5), run(6)
    pandas.testing.assert_frame_equal(first.forcing, again.forcing)
    assert first.tide_resolution.outcome == again.tide_resolution.outcome
    assert first.forcing["rainfall"].to_numpy() == pytest.approx(other.forcing["rainfall"].to_numpy())


def test_an_input_that_is_not_a_gate_input_is_refused_before_any_draw(tmp_path: Path) -> None:
    """Property: an input other than the gate's input vector is refused naming the entry, with nothing drawn.

    Class: an attempt that duck-types the input and fails later with an attribute error deep in the gate, after a tide was drawn.
    Why it is required: the orchestrator supplies the input and a wrong one is a contract error that must be loud and early.
    What kills it: dropping the type check, or moving it after composition.
    Second correct implementation: a structural protocol check.
    """
    catalog = _catalog(tmp_path, [_rain_entry("rain_only", "burst", 6)])
    generator = CountingGenerator()
    with pytest.raises(design_storms.DesignStormError, match="rain_only"):
        attempt(catalog.entry("rain_only"), object(), _selections(catalog, generator))  # type: ignore[arg-type]
    assert generator.draws == 0


# ---- the cutover from the old composition entry point ----


def _tree(module) -> ast.Module:
    return ast.parse(Path(module.__file__).read_text())


def test_no_compose_and_no_rebuild_function_remains_and_no_registration_is_keyed_by_form_alone() -> None:
    """Property: the package exposes no `compose`, `design_storms` defines no function named `compose` or `_rebuild`, and every `register_rebuild` call in the package names a form and an arm.

    Class: a cutover that leaves the deleted symbol's name or a one-key registration behind.
    Why it is required: the criterion states that none of `compose`, `_rebuild` or a form-keyed `register_rebuild` call remains.
    What kills it: renaming a function and keeping it, or registering a handler under a form with no arm.
    Second correct implementation: handlers defined per pair under new names, registered with form and arm.
    """
    assert not hasattr(package, "compose")
    defined = {node.name for node in ast.walk(_tree(design_storms)) if isinstance(node, ast.FunctionDef)}
    assert not defined & {"compose", "_rebuild"}, sorted(defined & {"compose", "_rebuild"})
    for path in Path(package.__file__).parent.glob("*.py"):
        if path.name == "replay.py":
            continue
        for node in ast.walk(ast.parse(path.read_text())):
            if (
                isinstance(node, ast.Call)
                and getattr(node.func, "id", getattr(node.func, "attr", None)) == "register_rebuild"
            ):
                assert len(node.args) + len(node.keywords) == 3, (path.name, node.lineno)


def test_the_composition_types_live_in_the_attempt_module_and_the_package_reexports_the_same_objects() -> None:
    """Property: the composition types are defined in `attempt.py`, `design_storms.py` defines none of them, and the package exports those same objects.

    Class: a duplicate definition left behind, so isinstance checks across the two modules disagree.
    Why it is required: the cutover moves the types, and the replay dispatcher and the orchestrator import them from one place.
    What kills it: leaving a copy in `design_storms.py`.
    Second correct implementation: the types in a third module that both import.
    """
    for name in ("CompositionOutcomes", "DesignStormComposition", "CompositionSelections", "AttemptResult"):
        assert getattr(package, name) is getattr(attempt_module, name)
        assert getattr(attempt_module, name).__module__ == attempt_module.__name__
    classes = {node.name for node in ast.walk(_tree(design_storms)) if isinstance(node, ast.ClassDef)}
    assert not classes & {"CompositionOutcomes", "DesignStormComposition", "CompositionSelections"}


def test_the_six_entry_pairs_are_registered_and_no_stochastic_pair_is_registered_by_this_cutover() -> None:
    """Property: handlers exist for the six `(form, arm)` pairs a catalog entry composes, and none for the stochastic arm.

    Class: a registration loop that skips an arm or claims the stochastic pair.
    Why it is required: table T1 gives these six pairs to `design_storms.py` and the stochastic pair to the donor plan.
    What kills it: registering by form alone, or looping over every arm of every form.
    Second correct implementation: six explicit registrations.
    """
    expected = {
        (forms.SAMPLED_COMPONENTS, "conventional_rainfall_target"),
        (forms.SAMPLED_COMPONENTS, "conventional_combined_target"),
        (forms.RAINFALL_CONSTANT_BOUNDARY, "absolute"),
        (forms.RAINFALL_CONSTANT_BOUNDARY, "scenario_relative"),
        (forms.COASTAL_ONLY_CONSTANT, "absolute"),
        (forms.COASTAL_ONLY_CONSTANT, "scenario_relative"),
    }
    assert expected <= set(replay._HANDLERS)
    donor_handlers = {pair: handler for pair, handler in replay._HANDLERS.items() if pair[1] == "stochastic"}
    assert all(handler.__module__ != design_storms.__name__ for handler in donor_handlers.values())
    assert all(handler.__module__.endswith("replay_driver") for handler in donor_handlers.values())
