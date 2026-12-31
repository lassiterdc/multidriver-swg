"""Witnesses of the design-storm composition through the shared attempt: `attempt.attempt` for each arm of an entry, and the rebuild handlers registered for its `(form, arm)` pairs.

The catalogs are invented fixtures written to a temporary directory. Each pattern is a tiny curve whose depth falls in
known steps, so the rainfall, the NTR and the storm tide of a composition are decidable by hand. A counting generator
stands in for the run's seeded generator wherever a test asserts that a rebuild drew nothing.
"""

from __future__ import annotations

import ast
import json
from pathlib import Path

import numpy
import pandas
import pytest

from multidriver_swg.timeseries_synthesis import attempt as attempt_module
from multidriver_swg.timeseries_synthesis import design_storms, forms, replay
from multidriver_swg.timeseries_synthesis.acceptance import CURRENT_THREE_CHECKS, AcceptancePolicy
from multidriver_swg.timeseries_synthesis.attempt import (
    CompositionOutcomes,
    CompositionSelections,
    attempt,
)
from multidriver_swg.timeseries_synthesis.decisions import DECISIONS, DecisionRegistry
from multidriver_swg.timeseries_synthesis.design_storms import DesignStormError, read_design_storm_catalog
from multidriver_swg.timeseries_synthesis.gate import (
    ATTAINMENT_MISSED,
    NTR,
    RAIN,
    GateInput,
    StatisticTarget,
)
from multidriver_swg.timeseries_synthesis.outcomes import TideFailure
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
WINDOW = {
    "pre_rain_buffer_hours": 1.0,
    "post_rain_buffer_hours": 1.0,
    "peak_buffer_hours": 1.0,
    "significant_pulse_fraction": 0.5,
}

# All depth falls in the step from hour 2 to hour 3 of a 6 h pattern: the rain peak is at 2 h.
_BURST = "hours,value\n0,0\n2,0\n3,1\n6,1\n"
# Depth fractions per 1 h step of a 3 h pattern: 0, 0.4, 0.6.
_RAMP = "hours,value\n0,0\n1,0\n2,0.4\n3,1\n"
# A surge shape peaking at hour 0 of its own axis, 2 h of rise before and 2 h of fall after.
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


def _record(start: str = "2018-01-01", end: str = "2019-12-31 23:00") -> TideRecord:
    index = pandas.date_range(start, end, freq="1h", name="date_time")
    values = numpy.sin(numpy.arange(len(index)) * 2 * numpy.pi / 12.42)
    return TideRecord(pandas.Series(values, index=index, name="tide_ft"))


def _route(generator: CountingGenerator, record: TideRecord | None = None) -> TideRoute:
    return TideRoute("month_matched_any_year", record or _record(), {}, generator)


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


def _sampled(identifier: str, pattern: str, duration: float, **fields) -> dict:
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


def _combined(identifier: str = "combined", *, lag: float = 3, **fields) -> dict:
    return _sampled(
        identifier,
        "burst",
        6,
        target_family="combined_target",
        arm="conventional_combined_target",
        configured_lag_hours=lag,
        **fields,
    )


def _rain_constant(identifier: str = "rain_const", **fields) -> dict:
    entry = _sampled(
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
    entry.update(fields)
    return entry


def _coastal(identifier: str = "coastal", **fields) -> dict:
    entry = {
        "design_event_id": identifier,
        "target_family": "coastal_only",
        "coastal_method": "constant_boundary",
        "arm": "absolute",
        "elevation_meaning": "absolute",
        "value": 3.2,
        "value_units": UNITS,
        "static_datum": DATUM,
        "value_source": "fixture",
        "step_hours": 1,
        "event_length_hours": 12,
    }
    entry.update(fields)
    return entry


def _catalog(tmp_path: Path, entries: list[dict], **top):
    for name, text in _PATTERNS.items():
        (tmp_path / f"{name}.csv").write_text(text)
    (tmp_path / "shape.csv").write_text(_SHAPE)
    document = {"entries": entries, "patterns": [_pattern_block(name) for name in _PATTERNS], **top}
    path = tmp_path / "catalog.json"
    path.write_text(json.dumps(document))
    return read_design_storm_catalog(path)


def _supplied_shape(basis: str = forms.NTR_SEPARATED) -> dict:
    return {"supplied_ntr_shape": {"path": "shape.csv", "basis": basis}}


def _scenario() -> SeaLevelScenario:
    baseline = ObservedBaseline(MSL_LEVEL, DATUM, EPOCH, UNITS, "baseline-a", "bytes-a")
    return SeaLevelScenario("observed_epoch", DATUM, EPOCH, UNITS, baseline=baseline)


def _rainfall_selection():
    registry = DecisionRegistry()
    register_rainfall_decision(ROLES, DEPTH, registry)
    return registry.select("rainfall", "single_multiplier")


def _selections(catalog, generator: CountingGenerator | None = None, **given) -> CompositionSelections:
    fields = {
        "rainfall": _rainfall_selection(),
        "rain_roles": ROLES,
        "rain_role": DEPTH,
        "rain_target": 12.0,
        "surge_source": DECISIONS.select("surge_source", "supplied_ntr_pattern"),
        "lag_sequence": LagSequence(("configured_lag",), "instantaneous_peak", "no_truncation"),
        "tide_route": _route(generator or CountingGenerator()),
        "scenario": _scenario(),
        "reference_time": 2050,
        "window": DECISIONS.select(WINDOW_DECISION, CONFIGURED_SINGLE_RULE, WINDOW),
        "policy": POLICY,
    }
    fields.update(given)
    return CompositionSelections(catalog, **fields)


def _depth(target: float = 12.0) -> StatisticTarget:
    return StatisticTarget(DEPTH, RAIN, target, lambda frame: float(frame["rainfall"].sum()))


def _ntr_peak(target: float = 1.5) -> StatisticTarget:
    return StatisticTarget("ntr_peak", NTR, target, lambda frame: float(frame["separated_ntr"].max()))


def _input(identifier: str, *statistics: StatisticTarget, ntr_peak_target: float | None = None) -> GateInput:
    return GateInput(identifier, (DEPTH,), ntr_peak_target, statistics=statistics)


def _storm_tide(forcing: pandas.DataFrame) -> numpy.ndarray:
    return (forcing["predicted_tide"] + forcing["separated_ntr"] + forcing[forms.MEAN_SEA_LEVEL_TERM]).to_numpy()


# ---- a rainfall-target entry ----


def test_a_rainfall_target_entry_attains_its_depth_with_no_surge_and_no_lag(tmp_path: Path) -> None:
    """Property: the rainfall-target arm attains the configured depth, carries a zero NTR and no lag, and its storm tide is tide plus term, on the window rule's extent.

    Class: a composition that scales rain to the wrong statistic, lets an NTR or a lag leak into an arm that has none, or drops the term from the storm tide.
    Why it is required: the emitted row and forcing of the arm are read off these values.
    What kills it: scaling by the peak instead of the depth, placing a lag, summing tide alone, or reading the month from the draw instead of the entry.
    Second correct implementation: composing the tide first and the rain second, or storing the term as a column built once and broadcast.
    """
    catalog = _catalog(tmp_path, [_sampled("rain_only", "burst", 6)])
    entry = catalog.entry("rain_only")
    outcome = attempt(entry, _input("rain_only", _depth()), _selections(catalog))
    result, forcing = outcome.composition, outcome.composition.forcing
    assert outcome.passed and outcome.reason is None and outcome.attribution is None
    assert forcing is not None and result.failure is None
    assert result.form == forms.SAMPLED_COMPONENTS and result.arm == "conventional_rainfall_target"
    assert list(forcing.columns) == list(forms.form(forms.SAMPLED_COMPONENTS).published_variables[entry.arm])
    assert forcing.index.name == "time" and forcing.index[0] == pandas.Timedelta(0)
    # The rain peak is the step at 2 h; one pre and one post buffer step give the extent 1 h to 3 h of the entry's grid.
    assert forcing.index[-1] == 2 * HOUR and len(forcing) == 3
    assert forcing["rainfall"].to_numpy() == pytest.approx([0, 12, 0])
    assert (forcing["separated_ntr"] == 0).all()
    assert result.lag is None and result.lag_token is None and "lag" in result.not_applicable
    assert result.surge_source_route is None and result.surge_shape_digest is None
    assert (forcing[forms.MEAN_SEA_LEVEL_TERM] == MSL_LEVEL).all()
    assert result.scenario_term is not None and result.scenario_term.value == MSL_LEVEL
    assert _storm_tide(forcing) == pytest.approx(forcing["storm_tide"].to_numpy())
    assert (forcing["storm_tide"] - forcing["predicted_tide"]).to_numpy() == pytest.approx(MSL_LEVEL)
    assert result.month == 9
    window = result.tide_resolution.window
    assert window is not None and window.start.month == 9
    assert [record.name for record in result.patterns] == ["burst"]
    assert result.catalog_sha256 == catalog.sha256


def test_the_zero_ntr_arm_resolves_the_tide_on_the_window_rules_extent_and_never_shortens_it(tmp_path: Path) -> None:
    """Property: the tide of the zero-NTR arm is resolved for the extent the window rule requires, which may reach past the entry's grid; the rain is zero outside the entry's grid and the trim keeps the whole extent.

    Class: an extent applied to the rainfall grid, ignored by the tide, or cropped back to the entry's duration.
    Why it is required: the window rule's extent for the zero-NTR arm is what the tide must cover, and the gate refuses a missing step.
    What kills it: dropping the requested extent, or trimming the extent to the entry's grid.
    Second correct implementation: returning one long frame with the rainfall zero-padded, as the window rule's reindexing does.
    """
    long_post = DECISIONS.select(WINDOW_DECISION, CONFIGURED_SINGLE_RULE, {**WINDOW, "post_rain_buffer_hours": 5.0})
    catalog = _catalog(tmp_path, [_sampled("rain_only", "burst", 6)])
    outcome = attempt(catalog.entry("rain_only"), _input("rain_only", _depth()), _selections(catalog, window=long_post))
    result, forcing = outcome.composition, outcome.composition.forcing
    extent = result.window_extent
    # The extent runs from 1 h to 7 h of a grid that ends at 6 h.
    assert extent is not None and (extent.start_step, extent.end_step) == (1, 7)
    assert outcome.passed and forcing is not None and len(forcing) == 7
    assert result.tide_resolution.window.length == extent.requested_extent == 6 * HOUR
    assert forcing["rainfall"].to_numpy() == pytest.approx([0, 12, 0, 0, 0, 0, 0])
    assert _storm_tide(forcing) == pytest.approx(forcing["storm_tide"].to_numpy())


def test_a_statistic_the_series_misses_is_a_gate_failure_with_its_driver_and_no_pass(tmp_path: Path) -> None:
    """Property: the attempt gates the windowed series: a target the composition cannot reach returns the gate's primary reason, attributed to the driver that read it.

    Class: an attempt that composes and returns without gating, or loses the private attribution.
    Why it is required: the orchestrator retries on the reason and the attribution the attempt returns.
    What kills it: omitting the gate call, or building the evidence so that a rain-only miss reads as joint.
    Second correct implementation: the gate called by the orchestrator on the composition the attempt returned.
    """
    catalog = _catalog(tmp_path, [_sampled("rain_only", "burst", 6)])
    outcome = attempt(catalog.entry("rain_only"), _input("rain_only", _depth(99.0)), _selections(catalog))
    assert not outcome.passed and outcome.reason == ATTAINMENT_MISSED and outcome.attribution == RAIN
    assert outcome.composition.failure is None and outcome.composition.forcing is not None


def test_a_rain_statistic_the_route_cannot_scale_is_a_failed_composition_that_draws_nothing(tmp_path: Path) -> None:
    """Property: a nonpositive rain target returns `rescaling_not_converged` with no series, no gate verdict and no draw.

    Class: an attempt that raises on a target the route cannot attain, or draws a tide before scaling.
    Why it is required: a failed rescaling is an attempt outcome the retry loop counts, not an error.
    What kills it: letting the route's error escape, or resolving the tide before the rainfall is scaled.
    Second correct implementation: validating the target in the caller and never reaching the route.
    """
    catalog = _catalog(tmp_path, [_sampled("rain_only", "burst", 6)])
    generator = CountingGenerator()
    outcome = attempt(
        catalog.entry("rain_only"), _input("rain_only", _depth()), _selections(catalog, generator, rain_target=0.0)
    )
    assert outcome.reason == "rescaling_not_converged" and outcome.gate is None
    assert outcome.composition.forcing is None and outcome.composition.tide_resolution is None
    assert generator.draws == 0


# ---- a combined-target entry ----


def test_a_combined_target_places_its_surge_peak_at_the_rain_peak_plus_the_configured_lag(tmp_path: Path) -> None:
    """Property: the NTR is the target times the unit shape with its peak at rain peak plus lag, zero beyond the shape, and the lag is recorded with its method.

    Class: an NTR peaked at the rain peak (lag dropped), at the wrong hour (shape not recentred on its peak), unscaled, or interpolated past the shape's ends.
    Why it is required: the combined target's attainment and timing are read off the NTR's peak and the recorded lag.
    What kills it: adding the lag twice, ignoring it, taking the target as a fraction of the shape, or extrapolating the end values.
    Second correct implementation: building the NTR on a fine grid and sampling at the steps, when every shape knot falls on a step.
    """
    catalog = _catalog(tmp_path, [_combined(lag=3)], **_supplied_shape())
    outcome = attempt(
        catalog.entry("combined"),
        _input("combined", _depth(), _ntr_peak(), ntr_peak_target=1.5),
        _selections(catalog),
    )
    result, forcing = outcome.composition, outcome.composition.forcing
    assert outcome.passed and forcing is not None
    # Rain peak 2 h, lag 3 h: the NTR peak is at 5 h of the entry's grid. The shape holds 0.2 at -2 h and 0.4 at +2 h of
    # its own axis. The window starts 1 h in (one pre buffer step) and keeps one buffer step past the NTR peak.
    assert forcing["separated_ntr"].to_numpy() == pytest.approx([0, 0, 0.3, 0.9, 1.5, 1.05])
    assert forcing["separated_ntr"].idxmax() == 4 * HOUR
    assert result.lag is not None and result.lag.lag == 3 and result.lag.method == "configured_lag"
    assert result.lag_token is not None and result.lag_token.lag == 3
    assert result.surge_source_route == "supplied_ntr_pattern" and result.surge_shape_digest
    assert result.not_applicable == ("ntr_donor",)
    assert _storm_tide(forcing) == pytest.approx(forcing["storm_tide"].to_numpy())


def test_a_combined_target_whose_lag_puts_the_surge_peak_outside_the_event_is_refused_by_entry(tmp_path: Path) -> None:
    """Property: a rain peak plus lag beyond the entry's duration is refused naming the entry and its lag field, before any tide is drawn.

    Class: a seam that clips the NTR to the grid and emits a combined target with no surge peak in it.
    Why it is required: a combined target whose peak does not lie in the event cannot attain its target.
    What kills it: dropping the bounds check or checking it after the tide is drawn.
    Second correct implementation: the same check made against the grid's last step instead of the duration.
    """
    catalog = _catalog(tmp_path, [_combined("late", lag=5)], **_supplied_shape())
    generator = CountingGenerator()
    with pytest.raises(DesignStormError, match=r"late.*configured_lag_hours"):
        attempt(catalog.entry("late"), _input("late", _depth(), ntr_peak_target=1.5), _selections(catalog, generator))
    assert generator.draws == 0


def test_a_combined_target_with_a_raw_basis_surge_shape_is_refused(tmp_path: Path) -> None:
    """Property: a surge shape that does not declare the separated basis is refused naming the entry and the basis.

    Class: a composition that sums a raw NTR with the term, double counting the mean sea level.
    Why it is required: the combined arm's storm tide is tide plus separated NTR plus term.
    What kills it: dropping the basis check from the attempt.
    Second correct implementation: the preflight alone, if no caller could skip it.
    """
    catalog = _catalog(tmp_path, [_combined()], **_supplied_shape(forms.NTR_RAW))
    with pytest.raises(DesignStormError, match=r"combined.*basis"):
        attempt(catalog.entry("combined"), _input("combined", _depth(), ntr_peak_target=1.5), _selections(catalog))


# ---- the constant forms ----


def test_a_rainfall_entry_over_a_constant_boundary_holds_the_level_at_every_step_beside_its_rainfall(
    tmp_path: Path,
) -> None:
    """Property: the absolute constant arm publishes rainfall and one boundary equal to the configured level at every step, with no tide drawn.

    Class: a boundary that varies with a tide draw, a rainfall grid of another length, or a tide drawn for a form that has none.
    Why it is required: the constant form's gate checks constancy and the boundary equation on exactly these columns.
    What kills it: composing a tide for the constant form, or reading the level from the scenario.
    Second correct implementation: a frame built from a broadcast scalar and the rain column.
    """
    catalog = _catalog(tmp_path, [_rain_constant()])
    generator = CountingGenerator()
    outcome = attempt(
        catalog.entry("rain_const"),
        _input("rain_const", _depth(10.0)),
        _selections(catalog, generator, rain_target=10.0),
    )
    result, forcing = outcome.composition, outcome.composition.forcing
    assert outcome.passed
    assert result.form == forms.RAINFALL_CONSTANT_BOUNDARY and result.arm == "absolute"
    assert forcing is not None and list(forcing.columns) == ["rainfall", "boundary"]
    # 10 mm over steps holding fractions 0, 0.4, 0.6 of the depth on a 1 h step; the last grid point carries no step.
    assert forcing["rainfall"].to_numpy() == pytest.approx([0, 4, 6, 0])
    assert (forcing["boundary"] == 2.0).all()
    assert result.tide_resolution is None and result.scenario_term is None and generator.draws == 0
    assert result.static_datum == DATUM


def test_a_coastal_only_entry_holds_its_level_for_the_event_length_and_composes_no_rainfall(tmp_path: Path) -> None:
    """Property: a coastal-only entry publishes one constant boundary for its configured event length and no rainfall, patterns or rain statistic, with no window selection.

    Class: a coastal-only event that borrows a rainfall grid, a rain statistic or a placement it does not have.
    Why it is required: its window is the configured event length and its form has no rain.
    What kills it: sizing the grid from a duration or scaling a rain series for it.
    Second correct implementation: building the boundary on the event length grid alone.
    """
    catalog = _catalog(tmp_path, [_coastal()])
    entry = catalog.entry("coastal")
    outcome = attempt(entry, _input("coastal"), _selections(catalog, rainfall=None, rain_roles=None, window=None))
    result, forcing = outcome.composition, outcome.composition.forcing
    assert outcome.passed and result.form == forms.COASTAL_ONLY_CONSTANT
    assert forcing is not None and list(forcing.columns) == ["boundary"]
    assert forcing.index[-1] == entry.event_length_hours * HOUR
    assert len(forcing) == entry.event_length_hours / entry.step_hours + 1
    assert (forcing["boundary"] == 3.2).all()
    assert "rainfall" in result.not_applicable
    assert result.patterns == () and result.rain_role is None and result.rain_target is None


def test_a_scenario_relative_constant_entry_adds_the_term_formed_once_at_its_reference_time(tmp_path: Path) -> None:
    """Property: the boundary is the base plus the scenario's term at every step, with base, term and boundary published; a datum the scenario does not share is refused.

    Class: a boundary that omits the term, forms a term per step, or accepts a base on another datum.
    Why it is required: the arm's equation check is boundary = base + term.
    What kills it: publishing the base as the boundary, or dropping the datum comparison.
    Second correct implementation: one term object broadcast across the grid.
    """
    relative = {"arm": "scenario_relative", "elevation_meaning": "scenario_relative", "value": 1.0}
    catalog = _catalog(
        tmp_path,
        [
            _coastal("relative", **relative, reference_time=2050, epoch=EPOCH, scenario="fixture"),
            _coastal("other_datum", **relative, static_datum="MSL", reference_time=2050),
        ],
    )
    selections = _selections(catalog, rainfall=None, window=None)
    outcome = attempt(catalog.entry("relative"), _input("relative"), selections)
    forcing = outcome.composition.forcing
    assert outcome.passed and forcing is not None
    assert list(forcing.columns) == ["base", forms.MEAN_SEA_LEVEL_TERM, "boundary"]
    assert (forcing["base"] == 1.0).all() and (forcing[forms.MEAN_SEA_LEVEL_TERM] == MSL_LEVEL).all()
    assert forcing["boundary"].to_numpy() == pytest.approx(1.0 + MSL_LEVEL)
    with pytest.raises(DesignStormError, match=r"other_datum.*static_datum"):
        attempt(catalog.entry("other_datum"), _input("other_datum"), selections)


def test_a_combined_target_under_a_constant_boundary_is_refused_as_a_surge_target(tmp_path: Path) -> None:
    """Property: a combined target configured under a constant boundary has no form and is refused naming the decision and the entry.

    Class: an attempt that quietly composes a constant boundary for an entry that asked for a surge.
    Why it is required: a constant boundary has no surge to attain, so the entry would publish something it never targeted.
    What kills it: falling through to the constant composition for any entry with a boundary.
    Second correct implementation: the preflight alone, if no caller could skip it.
    """
    entry = _rain_constant("surge_const", target_family="combined_target", configured_lag_hours=1, arm="absolute")
    catalog = _catalog(tmp_path, [entry])
    with pytest.raises(DesignStormError, match=r"surge_const.*surge_target_under_constant_boundary"):
        attempt(catalog.entry("surge_const"), _input("surge_const", _depth()), _selections(catalog))


# ---- the route-call census ----

_ROUTE_CALLS = ("resolve_window", "supply_lag", "lag_outcome", "compose_tide", "msl_term", "replay_term")


def _call_sites(module) -> dict[str, int]:
    """Count each route call in a module's source: the named functions, and a selection's `.entry.function`."""
    counts = dict.fromkeys((*_ROUTE_CALLS, "entry.function"), 0)
    for node in ast.walk(ast.parse(Path(module.__file__).read_text())):
        if not isinstance(node, ast.Call):
            continue
        func = node.func
        name = func.id if isinstance(func, ast.Name) else func.attr if isinstance(func, ast.Attribute) else None
        if name in _ROUTE_CALLS:
            counts[name] += 1
        elif (
            isinstance(func, ast.Attribute)
            and func.attr == "function"
            and isinstance(func.value, ast.Attribute)
            and func.value.attr == "entry"
        ):
            counts["entry.function"] += 1
    return counts


def test_the_design_storm_module_calls_no_route_and_the_attempt_calls_each_once() -> None:
    """Property: `design_storms.py` holds no call to a tide, lag, term or selected route function; `attempt.py` holds each of them at one site.

    Class: a route call left behind in the deterministic pattern construction, so a second caller of routes survives the cutover.
    Why it is required: the shared attempt is the only caller of route functions in a run.
    What kills it: a surviving `resolve_window`, `supply_lag`, term or `.entry.function` call in `design_storms.py`.
    Second correct implementation: a census over imports of the route modules, which would also forbid their types.
    """
    assert not any(_call_sites(design_storms).values()), _call_sites(design_storms)
    sites = _call_sites(attempt_module)
    for name in _ROUTE_CALLS:
        assert sites[name] == 1, (name, sites)
    assert sites["entry.function"] > 0


# ---- the rebuild handlers ----


def _all_forms_catalog(tmp_path: Path):
    relative = {"arm": "scenario_relative", "elevation_meaning": "scenario_relative", "value": 1.0}
    return _catalog(
        tmp_path,
        [
            _sampled("rain_only", "burst", 6),
            _combined(),
            _rain_constant("rain_const_relative", **relative, reference_time=2050),
            _coastal("coastal_relative", **relative, reference_time=2050),
        ],
        **_supplied_shape(),
    )


def _entry_input(identifier: str) -> GateInput:
    if identifier == "combined":
        return _input(identifier, _depth(), _ntr_peak(), ntr_peak_target=1.5)
    if identifier == "coastal_relative":
        return _input(identifier)
    return _input(identifier, _depth())


@pytest.mark.parametrize("identifier", ["rain_only", "combined", "rain_const_relative", "coastal_relative"])
def test_a_rebuild_recomposes_the_recorded_outcomes_and_draws_nothing(tmp_path: Path, identifier: str) -> None:
    """Property: the handler registered for an entry's `(form, arm)` recomposes it through the attempt from the outcomes its first composition recorded, to the same frames, with no draw.

    Class: a rebuild that draws a fresh tide, lag or term, or that returns a composition other than the one the token recorded.
    Why it is required: a replayed token must reproduce the emitted series exactly and may not consume the run's stream.
    What kills it: dropping the injected outcomes, or registering a handler that calls the attempt with none.
    Second correct implementation: a handler that caches the first composition's frames, if the token carried them.
    """
    catalog = _all_forms_catalog(tmp_path)
    entry = catalog.entry(identifier)
    gate_input = _entry_input(identifier)
    first = attempt(entry, gate_input, _selections(catalog))
    assert first.composition.forcing is not None
    spy = CountingGenerator(seed=99)
    rebuilt = replay.rebuild_handler(entry.form_name, entry.arm)(
        entry, gate_input, _selections(catalog, tide_route=_route(spy)), first.composition.outcomes
    )
    assert spy.draws == 0
    assert rebuilt.passed == first.passed and rebuilt.reason == first.reason
    pandas.testing.assert_frame_equal(rebuilt.composition.forcing, first.composition.forcing)
    assert rebuilt.composition.patterns == first.composition.patterns
    assert rebuilt.composition.lag_token == first.composition.lag_token
    assert rebuilt.composition.scenario_term == first.composition.scenario_term
    assert rebuilt.composition.surge_shape_digest == first.composition.surge_shape_digest
    if first.composition.tide_resolution is not None:
        assert rebuilt.composition.tide_resolution.outcome == first.composition.tide_resolution.outcome


def test_every_pair_an_entry_composes_has_a_registered_rebuild_handler_and_a_donor_pair_does_not() -> None:
    """Property: each `(form, arm)` pair a catalog entry composes resolves to a handler, and the stochastic pair is left to its own registration.

    Class: a pair whose replay is silently unregistered, found only when a token of it is replayed, or a registration that claims a donor pair.
    Why it is required: the replay dispatcher looks a handler up by form and arm and refuses an unregistered pair by name.
    What kills it: omitting an arm from the registration loop, or registering a form for every arm.
    Second correct implementation: registering a handler per pair by hand.
    """
    pairs = [
        (forms.SAMPLED_COMPONENTS, "conventional_rainfall_target"),
        (forms.SAMPLED_COMPONENTS, "conventional_combined_target"),
        (forms.RAINFALL_CONSTANT_BOUNDARY, "absolute"),
        (forms.RAINFALL_CONSTANT_BOUNDARY, "scenario_relative"),
        (forms.COASTAL_ONLY_CONSTANT, "absolute"),
        (forms.COASTAL_ONLY_CONSTANT, "scenario_relative"),
    ]
    for form, arm in pairs:
        assert callable(replay.rebuild_handler(form, arm))
    try:
        donor_handler = replay.rebuild_handler(forms.SAMPLED_COMPONENTS, "stochastic")
    except replay.ReplayError as refusal:
        assert "sampled_components" in str(refusal)
        assert "stochastic" in str(refusal)
    else:
        assert donor_handler.__module__ != design_storms.__name__
        assert donor_handler.__module__.endswith("replay_driver")


def test_a_rebuild_with_a_missing_recorded_outcome_is_refused_before_anything_is_drawn(tmp_path: Path) -> None:
    """Property: a rebuild whose token lacks the tide, lag or term outcome its form needs is refused naming the field, and draws nothing.

    Class: a rebuild that falls back to drawing when an outcome is absent, so a replay is not a replay.
    Why it is required: absence of an outcome must never be read as a request to draw.
    What kills it: delegating an absent outcome to the attempt, whose draw path would fill it.
    Second correct implementation: a handler that required every outcome field regardless of form.
    """
    catalog = _all_forms_catalog(tmp_path)
    combined = _entry_input("combined")
    first = attempt(catalog.entry("combined"), combined, _selections(catalog))
    recorded = first.composition.outcomes
    handler = replay.rebuild_handler(forms.SAMPLED_COMPONENTS, "conventional_combined_target")
    for missing, field in (
        (CompositionOutcomes(None, recorded.lag, recorded.msl_term), "tide"),
        (CompositionOutcomes(recorded.tide, None, recorded.msl_term), "lag"),
        (CompositionOutcomes(recorded.tide, recorded.lag, None), "msl_term"),
    ):
        spy = CountingGenerator()
        with pytest.raises(DesignStormError, match=field):
            handler(catalog.entry("combined"), combined, _selections(catalog, tide_route=_route(spy)), missing)
        assert spy.draws == 0
    handler = replay.rebuild_handler(forms.COASTAL_ONLY_CONSTANT, "scenario_relative")
    with pytest.raises(DesignStormError, match="msl_term"):
        handler(
            catalog.entry("coastal_relative"),
            _input("coastal_relative"),
            _selections(catalog),
            CompositionOutcomes(),
        )


def test_a_rebuild_whose_surge_source_no_longer_yields_the_recorded_shape_is_refused(tmp_path: Path) -> None:
    """Property: a recorded surge-shape digest that the surge source no longer reproduces is refused naming the digest.

    Class: a replay that silently adopts a changed shape file.
    Why it is required: the replay token's shape digest is what makes the NTR reproducible.
    What kills it: ignoring the digest on a rebuild.
    Second correct implementation: comparing the shape's values rather than its digest.
    """
    catalog = _all_forms_catalog(tmp_path)
    combined = _entry_input("combined")
    recorded = attempt(catalog.entry("combined"), combined, _selections(catalog)).composition.outcomes
    tampered = CompositionOutcomes(recorded.tide, recorded.lag, recorded.msl_term, surge_shape_digest="0" * 64)
    handler = replay.rebuild_handler(forms.SAMPLED_COMPONENTS, "conventional_combined_target")
    with pytest.raises(DesignStormError, match="surge_shape_digest"):
        handler(catalog.entry("combined"), combined, _selections(catalog), tampered)


def test_a_tide_pool_failure_is_returned_as_a_failed_composition_and_replays_to_the_same_failure(
    tmp_path: Path,
) -> None:
    """Property: a record with no step in the entry's month gives a composition with `failure` set to `tide_pool_empty`, no frame, no gate verdict and the typed failure outcome; replaying that outcome reproduces the failure without a draw.

    Class: an attempt that raises on a tide pool it cannot fill, loses the failure outcome, or redraws on replay.
    Why it is required: a failed attempt is a recorded outcome the attempt loop retries on, and its token replays.
    What kills it: raising instead of returning, or requiring a mean-sea-level term outcome that a failed attempt never formed.
    Second correct implementation: returning the failure through a separate failure type.
    """
    catalog = _catalog(tmp_path, [_sampled("rain_only", "burst", 6)])
    january = _record("2018-01-01", "2018-01-31 23:00")
    entry, gate_input = catalog.entry("rain_only"), _input("rain_only", _depth())
    first = attempt(entry, gate_input, _selections(catalog, tide_route=_route(CountingGenerator(), january)))
    assert first.composition.forcing is None and first.gate is None and first.reason == "tide_pool_empty"
    assert isinstance(first.composition.tide_resolution.outcome, TideFailure)
    assert first.composition.scenario_term is None
    spy = CountingGenerator()
    handler = replay.rebuild_handler(forms.SAMPLED_COMPONENTS, "conventional_rainfall_target")
    replayed = handler(
        entry, gate_input, _selections(catalog, tide_route=_route(spy, january)), first.composition.outcomes
    )
    assert replayed.reason == first.reason and replayed.composition.forcing is None and spy.draws == 0
