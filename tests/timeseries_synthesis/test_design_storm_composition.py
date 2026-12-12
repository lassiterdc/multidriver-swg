"""Witnesses of the composition seam: `compose` for each arm of a design-storm entry, and the rebuild handlers registered for its forms.

The catalogs are invented fixtures written to a temporary directory. Each pattern is a tiny curve whose depth falls in
known steps, so the rainfall, the NTR and the storm tide of a composition are decidable by hand. A counting generator
stands in for the run's seeded generator wherever a test asserts that a rebuild drew nothing.
"""

from __future__ import annotations

import json
from pathlib import Path

import numpy
import pandas
import pytest

from multidriver_swg.timeseries_synthesis import forms, replay
from multidriver_swg.timeseries_synthesis.decisions import DECISIONS, DecisionRegistry
from multidriver_swg.timeseries_synthesis.design_storms import (
    TIDE_SIDE_VARIABLES,
    CompositionOutcomes,
    CompositionSelections,
    DesignStormError,
    compose,
    read_design_storm_catalog,
)
from multidriver_swg.timeseries_synthesis.outcomes import TideFailure
from multidriver_swg.timeseries_synthesis.rain import RainRoles, register_rainfall_decision
from multidriver_swg.timeseries_synthesis.scenario import ObservedBaseline, SeaLevelScenario
from multidriver_swg.timeseries_synthesis.tide import TideRecord, TideRoute, tide_generator
from multidriver_swg.timeseries_synthesis.timing import LagSequence

DEPTH, INTENSITY = "event_depth_mm", "max_intensity_mm_hr"
ROLES = RainRoles(DEPTH, INTENSITY, 1)
DATUM, EPOCH, UNITS = "NAVD88", "1983-2001", "ft"
MSL_LEVEL = 0.2
HOUR = pandas.Timedelta(1, unit="h")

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
        "ntr_peak_target": 1.5,
        "lag_sequence": LagSequence(("configured_lag",), "instantaneous_peak", "no_truncation"),
        "tide_route": _route(generator or CountingGenerator()),
        "scenario": _scenario(),
        "reference_time": 2050,
    }
    fields.update(given)
    return CompositionSelections(catalog, **fields)


def _storm_tide(forcing: pandas.DataFrame) -> numpy.ndarray:
    return (forcing["predicted_tide"] + forcing["separated_ntr"] + forcing[forms.MEAN_SEA_LEVEL_TERM]).to_numpy()


# ---- a rainfall-target entry ----


def test_a_rainfall_target_entry_attains_its_depth_with_no_surge_and_no_lag(tmp_path: Path) -> None:
    """Property: the rainfall-target arm attains the configured depth, carries a zero NTR and no lag, and its storm tide is tide plus term.

    Class: a composition that scales rain to the wrong statistic, lets an NTR or a lag leak into an arm that has none, or drops the term from the storm tide.
    Why it is required: the emitted row and forcing of the arm are read off these values, and the zero-NTR arm is the only one that takes the window rule's extent.
    What kills it: scaling by the peak instead of the depth, placing a lag, summing tide alone, or reading the month from the draw instead of the entry.
    Second correct implementation: composing the tide first and the rain second, or storing the term as a column built once and broadcast.
    """
    catalog = _catalog(tmp_path, [_sampled("rain_only", "burst", 6)])
    entry = catalog.entry("rain_only")
    result = compose(entry, _selections(catalog))
    forcing = result.forcing
    assert forcing is not None and result.extent_forcing is None and result.failure is None
    assert result.form == forms.SAMPLED_COMPONENTS and result.arm == "conventional_rainfall_target"
    assert list(forcing.columns) == list(forms.form(forms.SAMPLED_COMPONENTS).published_variables[entry.arm])
    assert forcing.index.name == "time" and forcing.index[0] == pandas.Timedelta(0)
    assert forcing.index[-1] == 6 * HOUR and len(forcing) == 7
    # The 12 mm all falls in the step from 2 h to 3 h.
    assert forcing["rainfall"].to_numpy() == pytest.approx([0, 0, 12, 0, 0, 0, 0])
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


def test_the_zero_ntr_arm_passes_the_requested_extent_to_the_tide_and_keeps_its_own_rainfall_grid(
    tmp_path: Path,
) -> None:
    """Property: a requested extent lengthens the tide-side variables only; the rainfall stays on the entry's grid and nothing but the zero-NTR arm accepts an extent.

    Class: an extent applied to the rainfall grid, ignored by the tide, or accepted by an arm the window rule does not govern.
    Why it is required: the window rule's extent for the zero-NTR arm is what the attempt hands the seam.
    What kills it: dropping the extent argument, joining the longer tide frame onto the rainfall grid, or taking the extent on a combined target.
    Second correct implementation: returning one long frame with the rainfall zero-padded, if every consumer read it that way.
    """
    catalog = _catalog(tmp_path, [_sampled("rain_only", "burst", 6), _combined()], **_supplied_shape())
    extent = 10 * HOUR
    result = compose(catalog.entry("rain_only"), _selections(catalog), requested_extent=extent)
    assert result.forcing is not None and result.extent_forcing is not None
    assert list(result.forcing.columns) == ["rainfall"] and len(result.forcing) == 7
    assert result.extent_forcing.index[-1] == extent and len(result.extent_forcing) == 11
    assert list(result.extent_forcing.columns) == list(TIDE_SIDE_VARIABLES)
    assert _storm_tide(result.extent_forcing) == pytest.approx(result.extent_forcing["storm_tide"].to_numpy())
    assert result.tide_resolution.window.length == extent
    with pytest.raises(DesignStormError, match="requested_extent"):
        compose(catalog.entry("combined"), _selections(catalog), requested_extent=extent)


# ---- a combined-target entry ----


def test_a_combined_target_places_its_surge_peak_at_the_rain_peak_plus_the_configured_lag(tmp_path: Path) -> None:
    """Property: the NTR is the target times the unit shape with its peak at rain peak plus lag, zero beyond the shape, and the lag is recorded with its method.

    Class: an NTR peaked at the rain peak (lag dropped), at the wrong hour (shape not recentred on its peak), unscaled, or interpolated past the shape's ends.
    Why it is required: the combined target's attainment and timing are read off the NTR's peak and the recorded lag.
    What kills it: adding the lag twice, ignoring it, taking the target as a fraction of the shape, or extrapolating the end values.
    Second correct implementation: building the NTR on a fine grid and sampling at the steps, when every shape knot falls on a step.
    """
    catalog = _catalog(tmp_path, [_combined(lag=3)], **_supplied_shape())
    result = compose(catalog.entry("combined"), _selections(catalog))
    forcing = result.forcing
    assert forcing is not None
    # Rain peak 2 h, lag 3 h: the NTR peak is at 5 h. The shape holds 0.2 at -2 h and 0.4 at +2 h of its own axis.
    assert forcing["separated_ntr"].to_numpy() == pytest.approx([0, 0, 0, 0.3, 0.9, 1.5, 1.05])
    assert forcing["separated_ntr"].idxmax() == 5 * HOUR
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
        compose(catalog.entry("late"), _selections(catalog, generator))
    assert generator.draws == 0


def test_a_combined_target_with_a_raw_basis_surge_shape_is_refused(tmp_path: Path) -> None:
    """Property: a surge shape that does not declare the separated basis is refused naming the entry and the basis.

    Class: a composition that sums a raw NTR with the term, double counting the mean sea level.
    Why it is required: the combined arm's storm tide is tide plus separated NTR plus term.
    What kills it: dropping the basis check from the seam.
    Second correct implementation: the preflight alone, if no caller could skip it.
    """
    catalog = _catalog(tmp_path, [_combined()], **_supplied_shape(forms.NTR_RAW))
    with pytest.raises(DesignStormError, match=r"combined.*basis"):
        compose(catalog.entry("combined"), _selections(catalog))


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
    result = compose(catalog.entry("rain_const"), _selections(catalog, generator, rain_target=10.0))
    assert result.form == forms.RAINFALL_CONSTANT_BOUNDARY and result.arm == "absolute"
    forcing = result.forcing
    assert forcing is not None and list(forcing.columns) == ["rainfall", "boundary"]
    # 10 mm over steps holding fractions 0, 0.4, 0.6 of the depth on a 1 h step; the last grid point carries no step.
    assert forcing["rainfall"].to_numpy() == pytest.approx([0, 4, 6, 0])
    assert (forcing["boundary"] == 2.0).all()
    assert result.tide_resolution is None and result.scenario_term is None and generator.draws == 0
    assert result.static_datum == DATUM


def test_a_coastal_only_entry_holds_its_level_for_the_event_length_and_composes_no_rainfall(tmp_path: Path) -> None:
    """Property: a coastal-only entry publishes one constant boundary for its configured event length and no rainfall, patterns or rain statistic.

    Class: a coastal-only event that borrows a rainfall grid, a rain statistic or a placement it does not have.
    Why it is required: its window is the configured event length and its form has no rain.
    What kills it: sizing the grid from a duration or scaling a rain series for it.
    Second correct implementation: building the boundary on the event length grid alone.
    """
    catalog = _catalog(tmp_path, [_coastal()])
    entry = catalog.entry("coastal")
    result = compose(entry, _selections(catalog, rainfall=None, rain_roles=None))
    assert result.form == forms.COASTAL_ONLY_CONSTANT
    forcing = result.forcing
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
    forcing = compose(catalog.entry("relative"), _selections(catalog, rainfall=None)).forcing
    assert forcing is not None and list(forcing.columns) == ["base", forms.MEAN_SEA_LEVEL_TERM, "boundary"]
    assert (forcing["base"] == 1.0).all() and (forcing[forms.MEAN_SEA_LEVEL_TERM] == MSL_LEVEL).all()
    assert forcing["boundary"].to_numpy() == pytest.approx(1.0 + MSL_LEVEL)
    with pytest.raises(DesignStormError, match=r"other_datum.*static_datum"):
        compose(catalog.entry("other_datum"), _selections(catalog, rainfall=None))


def test_a_combined_target_under_a_constant_boundary_is_refused_as_a_surge_target(tmp_path: Path) -> None:
    """Property: a combined target configured under a constant boundary has no form and is refused naming the decision and the entry.

    Class: a seam that quietly composes a constant boundary for an entry that asked for a surge.
    Why it is required: a constant boundary has no surge to attain, so the entry would publish something it never targeted.
    What kills it: falling through to the constant composition for any entry with a boundary.
    Second correct implementation: the preflight alone, if no caller could skip it.
    """
    entry = _rain_constant("surge_const", target_family="combined_target", configured_lag_hours=1, arm="absolute")
    catalog = _catalog(tmp_path, [entry])
    with pytest.raises(DesignStormError, match=r"surge_const.*surge_target_under_constant_boundary"):
        compose(catalog.entry("surge_const"), _selections(catalog))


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


@pytest.mark.parametrize("identifier", ["rain_only", "combined", "rain_const_relative", "coastal_relative"])
def test_a_rebuild_recomposes_the_recorded_outcomes_and_draws_nothing(tmp_path: Path, identifier: str) -> None:
    """Property: the handler registered for an entry's form recomposes it from the outcomes its first composition recorded, to the same frames, with no draw.

    Class: a rebuild that draws a fresh tide, lag or term, or that returns a composition other than the one the token recorded.
    Why it is required: a replayed token must reproduce the emitted series exactly and may not consume the run's stream.
    What kills it: dropping the injected outcomes, or registering a handler that calls `compose` with none.
    Second correct implementation: a handler that caches the first composition's frames, if the token carried them.
    """
    catalog = _all_forms_catalog(tmp_path)
    entry = catalog.entry(identifier)
    first = compose(entry, _selections(catalog))
    assert first.forcing is not None
    spy = CountingGenerator(seed=99)
    rebuilt = replay.rebuild_handler(entry.form_name)(
        entry, _selections(catalog, tide_route=_route(spy)), first.outcomes
    )
    assert spy.draws == 0
    pandas.testing.assert_frame_equal(rebuilt.forcing, first.forcing)
    assert rebuilt.patterns == first.patterns and rebuilt.lag_token == first.lag_token
    assert rebuilt.scenario_term == first.scenario_term and rebuilt.surge_shape_digest == first.surge_shape_digest
    if first.tide_resolution is not None:
        assert rebuilt.tide_resolution.outcome == first.tide_resolution.outcome


def test_every_form_an_entry_composes_has_a_registered_rebuild_handler() -> None:
    """Property: each of the three forms a catalog entry composes resolves to a handler through the replay table.

    Class: a form whose replay is silently unregistered, found only when a token of it is replayed.
    Why it is required: the replay dispatcher looks a handler up by form name and refuses an unregistered one.
    What kills it: omitting a form from the registration loop.
    Second correct implementation: registering a handler per form by hand.
    """
    for form in (forms.SAMPLED_COMPONENTS, forms.RAINFALL_CONSTANT_BOUNDARY, forms.COASTAL_ONLY_CONSTANT):
        assert callable(replay.rebuild_handler(form))


def test_a_rebuild_with_a_missing_recorded_outcome_is_refused_before_anything_is_drawn(tmp_path: Path) -> None:
    """Property: a rebuild whose token lacks the tide, lag or term outcome its form needs is refused naming the field, and draws nothing.

    Class: a rebuild that falls back to drawing when an outcome is absent, so a replay is not a replay.
    Why it is required: absence of an outcome must never be read as a request to draw.
    What kills it: delegating an absent outcome to `compose`, whose draw path would fill it.
    Second correct implementation: a handler that required every outcome field regardless of form.
    """
    catalog = _all_forms_catalog(tmp_path)
    first = compose(catalog.entry("combined"), _selections(catalog))
    recorded = first.outcomes
    for missing, field in (
        (CompositionOutcomes(None, recorded.lag, recorded.msl_term), "tide"),
        (CompositionOutcomes(recorded.tide, None, recorded.msl_term), "lag"),
        (CompositionOutcomes(recorded.tide, recorded.lag, None), "msl_term"),
    ):
        spy = CountingGenerator()
        handler = replay.rebuild_handler(forms.SAMPLED_COMPONENTS)
        with pytest.raises(DesignStormError, match=field):
            handler(catalog.entry("combined"), _selections(catalog, tide_route=_route(spy)), missing)
        assert spy.draws == 0
    handler = replay.rebuild_handler(forms.COASTAL_ONLY_CONSTANT)
    with pytest.raises(DesignStormError, match="msl_term"):
        handler(catalog.entry("coastal_relative"), _selections(catalog), CompositionOutcomes())


def test_a_rebuild_whose_surge_source_no_longer_yields_the_recorded_shape_is_refused(tmp_path: Path) -> None:
    """Property: a recorded surge-shape digest that the surge source no longer reproduces is refused naming the digest.

    Class: a replay that silently adopts a changed shape file.
    Why it is required: the replay token's shape digest is what makes the NTR reproducible.
    What kills it: ignoring the digest on a rebuild.
    Second correct implementation: comparing the shape's values rather than its digest.
    """
    catalog = _all_forms_catalog(tmp_path)
    recorded = compose(catalog.entry("combined"), _selections(catalog)).outcomes
    tampered = CompositionOutcomes(recorded.tide, recorded.lag, recorded.msl_term, surge_shape_digest="0" * 64)
    handler = replay.rebuild_handler(forms.SAMPLED_COMPONENTS)
    with pytest.raises(DesignStormError, match="surge_shape_digest"):
        handler(catalog.entry("combined"), _selections(catalog), tampered)


def test_a_tide_pool_failure_is_returned_as_a_failed_composition_and_replays_to_the_same_failure(
    tmp_path: Path,
) -> None:
    """Property: a record with no step in the entry's month gives a composition with `failure` set, no frames and the typed failure outcome; replaying that outcome reproduces the failure without a draw.

    Class: a seam that raises on a tide pool it cannot fill, loses the failure outcome, or redraws on replay.
    Why it is required: a failed attempt is a recorded outcome the attempt loop retries on, and its token replays.
    What kills it: raising instead of returning, or requiring a mean-sea-level term outcome that a failed attempt never formed.
    Second correct implementation: returning the failure through the attempt's own type.
    """
    catalog = _catalog(tmp_path, [_sampled("rain_only", "burst", 6)])
    january = _record("2018-01-01", "2018-01-31 23:00")
    first = compose(catalog.entry("rain_only"), _selections(catalog, tide_route=_route(CountingGenerator(), january)))
    assert first.forcing is None and first.extent_forcing is None and first.failure
    assert isinstance(first.tide_resolution.outcome, TideFailure) and first.scenario_term is None
    spy = CountingGenerator()
    handler = replay.rebuild_handler(forms.SAMPLED_COMPONENTS)
    replayed = handler(
        catalog.entry("rain_only"), _selections(catalog, tide_route=_route(spy, january)), first.outcomes
    )
    assert replayed.failure == first.failure and replayed.forcing is None and spy.draws == 0
