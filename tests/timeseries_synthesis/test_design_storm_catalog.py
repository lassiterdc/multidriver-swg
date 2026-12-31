"""Tests of the design-storm catalog reader, the `surge_source` decision and the catalog's preflight contribution.

The catalogs below are invented fixtures written to a temporary directory; the pattern CSVs are tiny hand-made curves
whose rain peak is known, so a lag that leaves the event is decidable by hand.
"""

from __future__ import annotations

import hashlib
import json
from decimal import Decimal
from pathlib import Path

import pytest

from multidriver_swg.run_configuration.main_configuration import (
    TimeseriesSynthesisConfiguration as Configuration,
)
from multidriver_swg.run_configuration.main_configuration import (
    TimeseriesSynthesisDecisionConfiguration as DecisionConfiguration,
)
from multidriver_swg.timeseries_synthesis.admission import (
    CONTRIBUTIONS,
    CatalogView,
    ContributionRegistry,
    PreflightError,
    PreflightInputs,
    PreflightMode,
    SynthesisInput,
    preflight,
)
from multidriver_swg.timeseries_synthesis.decisions import DECISIONS
from multidriver_swg.timeseries_synthesis.design_storms import (
    DESIGN_STORM_PLAN,
    DesignStormCatalog,
    DesignStormError,
    build_pattern,
    derived_ntr_pattern,
    read_design_storm_catalog,
    read_supplied_ntr_shape,
    supplied_ntr_pattern,
)
from multidriver_swg.timeseries_synthesis.patterns import PatternError

# A 24 h cumulative curve whose whole depth falls in the step from hour 10 to hour 11: the rain peak is at 10 h.
_PEAKED = "hours,value\n0,0\n10,0\n11,1\n24,1\n"
_EVEN = "hours,value\n0,0\n24,1\n"
_NORMALIZED = "fraction,value\n0,0\n0.5,0.25\n1,1\n"
_SHAPE = "hours,value\n-2,0.2\n0,1.0\n2,0.4\n"

_SUPPLIED = {
    "peaked": ("hours", _PEAKED),
    "even": ("hours", _EVEN),
    "normalized": ("normalized", _NORMALIZED),
}


def _pattern_block(name: str) -> dict:
    axis, _ = _SUPPLIED[name]
    return {
        "name": name,
        "source_kind": "supplied",
        "path": f"{name}.csv",
        "form": "cumulative",
        "axis": axis,
        "source": "fixture",
        "licence": "public domain",
    }


def _rain_entry(identifier: str = "r1", *, placements=None, **fields) -> dict:
    entry = {
        "design_event_id": identifier,
        "target_family": "rainfall_target",
        "coastal_method": "component_sum",
        "arm": "conventional_rainfall_target",
        "month": 9,
        "duration_hours": 24,
        "step_hours": 1,
        "placements": placements if placements is not None else [{"pattern": "even", "weight": 1, "offset_hours": 0}],
    }
    entry.update(fields)
    return entry


def _combined_entry(identifier: str = "c1", *, lag=3, **fields) -> dict:
    entry = _rain_entry(
        identifier,
        placements=[{"pattern": "peaked", "weight": 1, "offset_hours": 0}],
        target_family="combined_target",
        arm="conventional_combined_target",
        configured_lag_hours=lag,
    )
    entry.update(fields)
    return entry


def _constant(**fields) -> dict:
    block = {
        "coastal_method": "constant_boundary",
        "arm": "absolute",
        "elevation_meaning": "absolute",
        "value": 2.0,
        "value_units": "ft",
        "static_datum": "NAVD88",
        "value_source": "fixture",
    }
    block.update(fields)
    return block


def _coastal_entry(identifier: str = "co", **fields) -> dict:
    return {
        "design_event_id": identifier,
        "target_family": "coastal_only",
        "step_hours": 1,
        "event_length_hours": 12,
        **_constant(**fields),
    }


def _write(tmp_path: Path, entries: list, *, patterns=None, **top) -> Path:
    for name, (_, text) in _SUPPLIED.items():
        (tmp_path / f"{name}.csv").write_text(text)
    (tmp_path / "shape.csv").write_text(_SHAPE)
    (tmp_path / "events.csv").write_text("event_id,hours,separated_ntr\ne1,0,0\ne1,1,1\ne1,2,0\n")
    document = {
        "entries": entries,
        "patterns": patterns if patterns is not None else [_pattern_block(name) for name in _SUPPLIED],
        **top,
    }
    path = tmp_path / "catalog.json"
    path.write_text(json.dumps(document))
    return path


def _read(tmp_path: Path, entries: list, **kwargs) -> DesignStormCatalog:
    return read_design_storm_catalog(_write(tmp_path, entries, **kwargs))


def _configuration(*selections: tuple[str, str]) -> Configuration:
    return Configuration(decisions=tuple(DecisionConfiguration(decision, route) for decision, route in selections))


def _refusals(
    catalog, configuration=None, *, form="sampled_components", arm="conventional_rainfall_target", vectors=()
):
    """Run only this plan's contribution and return the refusals it raised."""
    registry = ContributionRegistry()
    for plan, check in CONTRIBUTIONS.contributions():
        if plan == DESIGN_STORM_PLAN:
            registry.register(plan, check)
    inputs = PreflightInputs(form, arm, tuple(vectors), design_storm_catalog=catalog)
    try:
        preflight(configuration, inputs, PreflightMode.STOCHASTIC, contributions=registry)
    except PreflightError as error:
        return list(error.refusals)
    return []


def _text(refusals) -> str:
    return "\n".join(str(refusal) for refusal in refusals)


# ---- the reader ----


def test_a_valid_catalog_is_read_with_exact_decimal_weights_and_its_digest(tmp_path: Path) -> None:
    """Property: weights are the decimals written, and the catalog's own digest and relative paths are kept.

    Class: a reader that parses weights as binary floats or loses the file digest.
    Why it is required: the exact-sum rule and the provenance digest read these values.
    What kills it: dropping `parse_float=Decimal` or hashing something other than the file bytes.
    Second correct implementation: a reader that keeps weights as the source text.
    """
    entry = _rain_entry(
        placements=[
            {"pattern": "even", "weight": 0.362, "offset_hours": 0},
            {"pattern": "peaked", "weight": 0.565, "offset_hours": 0},
            {"pattern": "normalized", "weight": 0.073, "offset_hours": 0, "duration_hours": 24},
        ]
    )
    path = _write(tmp_path, [entry])
    catalog = read_design_storm_catalog(path)
    assert [item.weight for item in catalog.entry("r1").placements] == [
        Decimal("0.362"),
        Decimal("0.565"),
        Decimal("0.073"),
    ]
    assert catalog.sha256 == hashlib.sha256(path.read_bytes()).hexdigest()
    assert catalog.patterns["even"].path == tmp_path / "even.csv"
    assert catalog.pattern_source_kinds == {"supplied"}


def test_the_catalog_satisfies_the_preflights_catalog_view(tmp_path: Path) -> None:
    """Property: a read catalog is a `CatalogView` and reports the basis of each declared NTR source.

    Class: a catalog missing one of the protocol's attributes.
    Why it is required: the admission preflight reads only that protocol and imports nothing of this module.
    What kills it: renaming a basis property or deriving it from the wrong source.
    Second correct implementation: a catalog class with stored basis fields.
    """
    catalog = _read(
        tmp_path,
        [_rain_entry()],
        surge_event_set={"path": "events.csv", "basis": "separated"},
        supplied_ntr_shape={"path": "shape.csv", "basis": "raw"},
    )
    assert isinstance(catalog, CatalogView)
    assert catalog.surge_event_set_basis == "separated"
    assert catalog.supplied_ntr_shape_basis == "raw"
    assert _read(tmp_path, [_rain_entry()]).surge_event_set_basis is None


def test_a_duplicate_design_event_identifier_is_refused(tmp_path: Path) -> None:
    """Property: two entries with one design-event identifier are refused naming it.

    Class: an identifier reused across entries.
    Why it is required: the identifier keys the emitted row and the replay token.
    What kills it: dropping the uniqueness pass after the entries are read.
    Second correct implementation: a dictionary keyed by identifier that raises on a second insert.
    """
    with pytest.raises(DesignStormError) as caught:
        _read(tmp_path, [_rain_entry("same"), _rain_entry("same")])
    assert caught.value.entry == "same"
    assert caught.value.field == "design_event_id"


def test_a_component_sum_entry_without_a_month_is_refused(tmp_path: Path) -> None:
    """Property: a component-sum entry that states no month is refused rather than given one, and a month outside 1 to 12 is refused.

    Class: a defaulted month.
    Why it is required: the tide component of a component-sum storm is read for the stated month; no default is assumed.
    What kills it: a default month in the reader.
    Second correct implementation: a required field in a schema.
    """
    entry = _rain_entry("nomonth")
    del entry["month"]
    with pytest.raises(DesignStormError) as caught:
        _read(tmp_path, [entry])
    assert (caught.value.entry, caught.value.field) == ("nomonth", "month")
    with pytest.raises(DesignStormError):
        _read(tmp_path, [_rain_entry(month=13)])


@pytest.mark.parametrize(
    ("weights", "accepted"),
    [
        ([0.362, 0.565, 0.073], True),
        ([0.362, 0.565, 0.074], False),
        ([0.1, 0.2, 0.7], True),
        ([0.5, 0.5, 0.0], False),
        ([1.5, -0.5], False),
    ],
)
def test_weights_must_be_positive_and_sum_to_exactly_one(tmp_path: Path, weights, accepted: bool) -> None:
    """Property: positive weights summing to exactly one as decimals pass; any other sum, or a non-positive weight, is refused.

    Class: a float tolerance that admits a sum of 1.001 or rejects 0.1 + 0.2 + 0.7.
    Why it is required: ruling G2 Q3 reads weights as exact decimals with no tolerance setting.
    What kills it: summing as binary floats, or comparing with a tolerance.
    Second correct implementation: `Fraction` or `Decimal` arithmetic.
    """
    placements = [{"pattern": "even", "weight": weight, "offset_hours": 0} for weight in weights]
    if accepted:
        assert len(_read(tmp_path, [_rain_entry(placements=placements)]).entry("r1").placements) == len(weights)
    else:
        with pytest.raises(DesignStormError) as caught:
            _read(tmp_path, [_rain_entry(placements=placements)])
        assert caught.value.entry == "r1"
        assert caught.value.field == "weight"


def test_an_unknown_source_kind_is_refused(tmp_path: Path) -> None:
    """Property: a pattern whose `source_kind` is outside the closed set is refused naming the field.

    Class: an open set of pattern sources.
    Why it is required: only the four declared sources have a loader.
    What kills it: falling through to the Chicago branch for an unrecognised kind.
    Second correct implementation: an enum-typed field.
    """
    block = {"name": "odd", "source_kind": "atlas14", "path": "even.csv"}
    with pytest.raises(DesignStormError) as caught:
        _read(tmp_path, [_rain_entry()], patterns=[block, _pattern_block("even")])
    assert caught.value.field == "source_kind"
    assert "atlas14" in str(caught.value)


def test_a_placement_of_an_undeclared_pattern_is_refused_naming_the_entry(tmp_path: Path) -> None:
    """Property: a placement naming a pattern the catalog does not declare is refused naming the entry and the pattern.

    Class: a dangling pattern reference.
    Why it is required: the composite cannot be built from a pattern that does not exist.
    What kills it: looking the pattern up only when the composite is built.
    Second correct implementation: resolving names while reading placements.
    """
    entry = _rain_entry("dangling", placements=[{"pattern": "missing", "weight": 1, "offset_hours": 0}])
    with pytest.raises(DesignStormError) as caught:
        _read(tmp_path, [entry])
    assert caught.value.entry == "dangling"
    assert "missing" in str(caught.value)


def test_a_combined_target_states_its_lag_and_other_families_carry_none(tmp_path: Path) -> None:
    """Property: a combined target without `configured_lag_hours` and a rainfall target with one are both refused.

    Class: a lag defaulted to zero, or carried by an entry that has no NTR.
    Why it is required: the lag places the NTR peak against the rain peak and is configuration with no default.
    What kills it: defaulting the lag or ignoring it on a rainfall target.
    Second correct implementation: separate entry schemas by family.
    """
    entry = _combined_entry()
    del entry["configured_lag_hours"]
    with pytest.raises(DesignStormError) as caught:
        _read(tmp_path, [entry])
    assert caught.value.field == "configured_lag_hours"
    with pytest.raises(DesignStormError):
        _read(tmp_path, [_rain_entry(configured_lag_hours=2)])


def test_a_coastal_only_entry_composes_no_rainfall(tmp_path: Path) -> None:
    """Property: a coastal-only entry states an event length and no placements, and is read with none; one that states placements or components is refused.

    Class: a coastal-only entry that carries a rainfall composite or components.
    Why it is required: the family has no rain to place; its length is the grid the boundary is held over.
    What kills it: requiring placements of every family.
    Second correct implementation: family-specific dataclasses.
    """
    entry = _coastal_entry(value=3.2)
    catalog = _read(tmp_path, [entry])
    assert catalog.entry("co").placements == ()
    assert catalog.entry("co").has_rainfall is False
    assert catalog.entry("co").form_name == "coastal_only_constant"
    with pytest.raises(DesignStormError):
        _read(tmp_path, [{**entry, "placements": []}])
    with pytest.raises(DesignStormError):
        _read(tmp_path, [{**entry, "coastal_method": "component_sum", "month": 1}])


def test_constant_fields_belong_only_to_a_constant_boundary_entry(tmp_path: Path) -> None:
    """Property: a component-sum entry carrying a constant-boundary field, and a constant-boundary entry missing its value, are refused.

    Class: a stray or missing constant-boundary field.
    Why it is required: the datum, meaning and source of the constant are what the boundary level is judged by.
    What kills it: ignoring unknown or missing fields of the method.
    Second correct implementation: separate schemas per coastal method.
    """
    with pytest.raises(DesignStormError):
        _read(tmp_path, [_rain_entry(value=2.0)])
    entry = _coastal_entry()
    del entry["value"]
    with pytest.raises(DesignStormError) as caught:
        _read(tmp_path, [entry])
    assert caught.value.field == "value"


# ---- patterns from declarations, and the surge shapes ----


def test_a_supplied_pattern_is_built_from_its_csv_beside_the_catalog(tmp_path: Path) -> None:
    """Property: a `supplied` declaration builds the pattern its CSV holds, under the declaration's name and axis.

    Class: a pattern read from the working directory, or under the wrong axis column.
    Why it is required: catalog paths are relative to the catalog.
    What kills it: resolving the path against the current directory.
    Second correct implementation: resolving every path to absolute at read time.
    """
    catalog = _read(tmp_path, [_rain_entry()])
    pattern = build_pattern(catalog.patterns["normalized"], "r1")
    assert (pattern.name, pattern.axis, pattern.form) == ("normalized", "normalized", "cumulative")
    assert pattern.times[-1] == Decimal("1")


def test_a_supplied_ntr_shape_is_normalized_to_its_peak(tmp_path: Path) -> None:
    """Property: the supplied shape's hours are relative to its peak, its values divided by the peak, and the basis is kept.

    Class: a shape not normalized to one at its peak, or one that drops the declared basis.
    Why it is required: the NTR series is the target peak times the shape, placed with its peak at the rain peak plus the lag.
    What kills it: not dividing by the maximum, or leaving hours on the file's clock.
    Second correct implementation: storing the peak index and the file's own values.
    """
    catalog = _read(tmp_path, [_rain_entry()], supplied_ntr_shape={"path": "shape.csv", "basis": "separated"})
    shape = supplied_ntr_pattern(catalog)
    assert shape.times_hours == (-2.0, 0.0, 2.0)
    assert shape.values == (0.2, 1.0, 0.4)
    assert shape.peak_index == 1
    assert shape.basis == "separated"
    assert len(shape.provenance.input_sha256) == 64


def test_a_supplied_ntr_shape_with_a_negative_or_flat_profile_is_refused(tmp_path: Path) -> None:
    """Property: a shape holding a negative value, a zero peak or non-increasing hours is refused.

    Class: a shape that cannot be normalized to a positive peak.
    Why it is required: dividing by a zero or negative peak yields a meaningless unit shape.
    What kills it: skipping the check before the division.
    Second correct implementation: a refusal at the preflight.
    """
    for name, text in {
        "negative": "hours,value\n0,-1\n1,2\n",
        "flat": "hours,value\n0,0\n1,0\n",
        "unordered": "hours,value\n1,1\n0,2\n",
    }.items():
        (tmp_path / f"{name}.csv").write_text(text)
        with pytest.raises(PatternError):
            read_supplied_ntr_shape(tmp_path / f"{name}.csv", "separated")


def test_a_shape_route_with_no_declared_source_is_refused(tmp_path: Path) -> None:
    """Property: each surge route called on a catalog that does not declare its source is refused, not defaulted.

    Class: a route that fabricates a shape when its source is absent.
    Why it is required: the catalog is the one source of the shape's data and basis.
    What kills it: returning an empty or default shape.
    Second correct implementation: the preflight refusing first.
    """
    catalog = _read(tmp_path, [_rain_entry()])
    with pytest.raises(PatternError):
        supplied_ntr_pattern(catalog)
    with pytest.raises(PatternError):
        derived_ntr_pattern(catalog, None)  # type: ignore[arg-type]


def test_the_surge_source_decision_has_its_two_routes_and_none_with_parameters() -> None:
    """Property: `surge_source` is registered with `derived_ntr_pattern` and `supplied_ntr_pattern`, each without parameters.

    Class: a decision registered under another name, or a route carrying a parameter nothing configures.
    Why it is required: the run configuration selects these route names and states no parameters for them.
    What kills it: renaming a route or adding a parameter.
    Second correct implementation: a registry built from the module's declarations.
    """
    decision = next(item for item in DECISIONS.decisions() if item.name == "surge_source")
    assert {route.entry.name for route in decision.routes} == {"derived_ntr_pattern", "supplied_ntr_pattern"}
    assert all(not route.parameters for route in decision.routes)


# ---- the preflight contribution ----


def test_a_run_with_no_catalog_is_not_judged_by_this_contribution() -> None:
    """Property: the contribution raises nothing when the inputs carry no catalog.

    Class: a contribution that refuses runs that use no design storm.
    Why it is required: a stochastic run reaches none of this plan's decisions.
    What kills it: treating an absent catalog as an empty one that violates a rule.
    Second correct implementation: registering only when a catalog is given.
    """
    assert _refusals(None, _configuration()) == []


def test_a_valid_catalog_passes_the_preflight(tmp_path: Path) -> None:
    """Property: a catalog whose patterns fit, with a lag that stays in the event, is not refused.

    Class: a contribution that refuses every catalog.
    Why it is required: the refusals below must discriminate, so one passing case must exist.
    What kills it: an over-broad refusal.
    Second correct implementation: any independently written check of the same rules.
    """
    catalog = _read(
        tmp_path,
        [_rain_entry(), _combined_entry(lag=3)],
        supplied_ntr_shape={"path": "shape.csv", "basis": "separated"},
    )
    assert _refusals(catalog, _configuration(("surge_source", "supplied_ntr_pattern"))) == []


def test_multiplier_time_stretch_is_refused_for_a_conventional_catalog(tmp_path: Path) -> None:
    """Property: selecting `multiplier_time_stretch` as the rainfall route is refused when the catalog holds a conventional entry, naming the `rainfall` decision.

    Class: a donor-stretching route scaling a composite that has no donor time axis.
    Why it is required: ruling G2 Q11 scales a conventional entry in place by one multiplier.
    What kills it: omitting the route check, or applying it to a catalog with only coastal-only entries.
    Second correct implementation: refusing at admission of each entry.
    """
    stretch = _configuration(("rainfall", "multiplier_time_stretch"))
    refusals = _refusals(_read(tmp_path, [_rain_entry()]), stretch)
    assert [(item.decision, item.field) for item in refusals] == [("rainfall", "route")]
    assert "r1" in refusals[0].reason
    assert _refusals(_read(tmp_path, [_coastal_entry()]), stretch) == []
    assert _refusals(_read(tmp_path, [_rain_entry()]), _configuration(("rainfall", "single_multiplier"))) == []


def test_a_combined_target_under_a_constant_boundary_is_refused(tmp_path: Path) -> None:
    """Property: a combined-target entry under `constant_boundary` is refused as `surge_target_under_constant_boundary`, naming the entry and family.

    Class: an NTR target carried into a form that publishes no NTR.
    Why it is required: the constant-boundary rule refuses a surge target under a constant boundary.
    What kills it: dropping the family check, or reading only vectors.
    Second correct implementation: refusing in the reader.
    """
    entry = _combined_entry("cc", **_constant())
    del entry["month"]
    text = _text(_refusals(_read(tmp_path, [entry])))
    assert "surge_target_under_constant_boundary" in text
    assert "'cc'" in text
    assert "combined_target" in text


def test_a_vector_with_an_ntr_target_under_a_constant_form_is_refused(tmp_path: Path) -> None:
    """Property: an input vector carrying an NTR peak target is refused under a constant-boundary form, and not under a sampled-components form.

    Class: a vector's NTR role silently dropped by a constant form.
    Why it is required: the constant-boundary rule refuses the NTR role under a constant boundary.
    What kills it: checking entries but not vectors, or refusing under every form.
    Second correct implementation: the admission function refusing the vector.
    """
    catalog = _read(tmp_path, [_rain_entry()])
    vector = SynthesisInput("v1", ntr_peak_target=1.2)
    refusals = _refusals(catalog, form="coastal_only_constant", arm="absolute", vectors=[vector])
    assert "surge_target_under_constant_boundary" in _text(refusals)
    assert "'v1'" in _text(refusals)
    assert not _refusals(catalog, form="sampled_components", arm="conventional_rainfall_target", vectors=[vector])
    assert not _refusals(
        catalog, form="coastal_only_constant", arm="absolute", vectors=[SynthesisInput("v2", rain_roles=("rain",))]
    )


def test_a_scenario_relative_boundary_needs_an_above_msl_base_a_scenario_and_a_reference_time(tmp_path: Path) -> None:
    """Property: a `scenario_relative` constant is refused unless its base is declared above mean sea level and it includes a scenario and reference time, naming the entry.

    Class: a scenario-relative level read against a base that already includes the mean-sea-level term.
    Why it is required: the sea-level term is added once, to a base above mean sea level.
    What kills it: accepting a relative entry without the base flag or scenario.
    Second correct implementation: refusing at the scenario decision.
    """

    def relative(identifier: str, **fields) -> dict:
        entry = _rain_entry(
            identifier,
            **_constant(arm="scenario_relative", elevation_meaning="scenario_relative", **fields),
        )
        del entry["month"]
        return entry

    good = relative("ok", base_above_mean_sea_level=True, scenario="ssp245", reference_time=0)
    assert _refusals(_read(tmp_path, [good])) == []
    for name, fields in {
        "noflag": {"scenario": "ssp245", "reference_time": 0},
        "falseflag": {"base_above_mean_sea_level": False, "scenario": "ssp245", "reference_time": 0},
        "noscenario": {"base_above_mean_sea_level": True, "reference_time": 0},
        "notime": {"base_above_mean_sea_level": True, "scenario": "ssp245"},
    }.items():
        refusals = _refusals(_read(tmp_path, [relative(name, **fields)]))
        assert len(refusals) == 1, name
        assert refusals[0].decision == "sea_level_scenario"
        assert repr(name) in refusals[0].reason


@pytest.mark.parametrize(
    ("offset", "duration", "fragment"),
    [(-2, None, "before hour 0"), (20, None, "after the entry's duration"), (0, 3, "conflicts")],
)
def test_a_hours_axis_pattern_that_does_not_fit_is_refused_naming_entry_and_pattern(
    tmp_path: Path, offset, duration, fragment: str
) -> None:
    """Property: an hours-axis placement starting before hour 0, ending after the duration, or carrying a duration is refused naming the entry and pattern.

    Class: a pattern silently cut, shifted or stretched to fit.
    Why it is required: ruling G2 Q1 (this run) refuses it; nothing is cut and the duration is never stretched.
    What kills it: clipping the composite to the grid.
    Second correct implementation: refusing in the reader.
    """
    placement = {"pattern": "even", "weight": 1, "offset_hours": offset}
    if duration is not None:
        placement["duration_hours"] = duration
    refusals = _refusals(_read(tmp_path, [_rain_entry("fit", placements=[placement])]))
    assert len(refusals) == 1
    assert "'fit'" in refusals[0].reason
    assert "'even'" in refusals[0].reason
    assert fragment in refusals[0].reason


def test_a_hours_axis_pattern_that_ends_exactly_at_the_duration_is_admitted(tmp_path: Path) -> None:
    """Property: a 24 h pattern at offset 0 in a 24 h storm is admitted, and so is one that ends exactly at the storm's end.

    Class: an off-by-one that refuses the boundary case.
    Why it is required: the extent rule is `o + d <= T`, not `<`.
    What kills it: a strict comparison.
    Second correct implementation: comparing in whole steps.
    """
    assert _refusals(_read(tmp_path, [_rain_entry()])) == []
    later = _rain_entry("later", duration_hours=48, placements=[{"pattern": "even", "weight": 1, "offset_hours": 24}])
    assert _refusals(_read(tmp_path, [later])) == []


def test_a_normalized_axis_placement_states_its_duration(tmp_path: Path) -> None:
    """Property: a normalized-axis placement without `duration_hours` is refused naming entry and pattern; with one it is admitted.

    Class: a normalized pattern stretched to a duration nobody stated.
    Why it is required: a normalized pattern has no duration of its own.
    What kills it: defaulting to the entry's duration.
    Second correct implementation: a required field in the reader.
    """
    missing = [{"pattern": "normalized", "weight": 1, "offset_hours": 0}]
    refusals = _refusals(_read(tmp_path, [_rain_entry("norm", placements=missing)]))
    assert len(refusals) == 1
    assert "'norm'" in refusals[0].reason and "'normalized'" in refusals[0].reason
    stated = [{"pattern": "normalized", "weight": 1, "offset_hours": 0, "duration_hours": 12}]
    assert _refusals(_read(tmp_path, [_rain_entry("norm", placements=stated)])) == []


def test_an_offset_off_the_step_is_refused(tmp_path: Path) -> None:
    """Property: an offset that is not a whole multiple of the entry's step is refused naming the entry.

    Class: a placement that falls between grid steps.
    Why it is required: the composite is placed on the entry grid without interpolation of the offset.
    What kills it: rounding the offset to a step.
    Second correct implementation: refusing in the reader.
    """
    entry = _rain_entry("off", placements=[{"pattern": "even", "weight": 1, "offset_hours": 0.5}])
    refusals = _refusals(_read(tmp_path, [entry]))
    assert len(refusals) == 1 and "'off'" in refusals[0].reason


def _chicago(**fields) -> dict:
    block = {
        "name": "storm",
        "source_kind": "chicago",
        "a": 1000,
        "b": 10,
        "c": 0.8,
        "r": 0.375,
        "duration_hours": 24,
        "step_hours": 1,
        "idf_time_unit": "minutes",
        "source": "fixture",
    }
    block.update(fields)
    return block


@pytest.mark.parametrize(
    "fields",
    [{"b": -3}, {"a": 0}, {"r": 1.5}, {"c": 1.3, "b": 0}, {"idf_time_unit": "days"}],
)
def test_a_chicago_pattern_with_an_invalid_coefficient_is_refused_naming_the_entry(tmp_path: Path, fields) -> None:
    """Property: a Chicago storm with a negative b, a non-positive a, r outside [0, 1], a decreasing curve or an unknown time unit is refused naming the entry.

    Class: an invalid IDF coefficient reaching the generator.
    Why it is required: ruling G2 Q2 (this run) refuses a negative b and a curve with a decrease before any computation.
    What kills it: leaving the generator's refusal uncaught by the preflight.
    Second correct implementation: validating coefficients in the reader.
    """
    entry = _rain_entry("chi", placements=[{"pattern": "storm", "weight": 1, "offset_hours": 0}])
    refusals = _refusals(_read(tmp_path, [entry], patterns=[_chicago(**fields)]))
    assert len(refusals) == 1
    assert "'chi'" in refusals[0].reason


def test_a_chicago_pattern_with_valid_coefficients_is_admitted_including_b_zero(tmp_path: Path) -> None:
    """Property: Chicago storms with valid coefficients, including b = 0 and a peak at either end, are admitted.

    Class: a generator guard that refuses the finite b = 0 curve or the r = 0 and r = 1 ends.
    Why it is required: ruling G2 Q2 (this run) accepts b >= 0.
    What kills it: a strict b > 0 comparison.
    Second correct implementation: any generator that is finite at b = 0.
    """
    for fields in ({"b": 0, "c": 0.8}, {"r": 0}, {"r": 1}):
        entry = _rain_entry("chi", placements=[{"pattern": "storm", "weight": 1, "offset_hours": 0}])
        assert _refusals(_read(tmp_path, [entry], patterns=[_chicago(**fields)])) == []


@pytest.mark.parametrize(
    ("lag", "refused"),
    [(3, False), (-10, False), (-11, True), (14, False), (15, True), (30, True)],
)
def test_a_rain_peak_plus_lag_outside_the_event_is_refused_naming_the_entry(tmp_path: Path, lag, refused: bool) -> None:
    """Property: with the rain peak at 10 h in a 24 h event, a configured lag leaving [0, 24] h is refused naming the entry.

    Class: an NTR peak placed off the grid.
    Why it is required: DR-11 refuses an entry whose rain peak plus configured lag lies outside [0, T].
    What kills it: omitting the check, or measuring the rain peak from the wrong step.
    Second correct implementation: checking at composition.
    """
    refusals = _refusals(_read(tmp_path, [_combined_entry("lagged", lag=lag)]))
    if refused:
        assert [item.field for item in refusals] == ["configured_lag_hours"]
        assert "'lagged'" in refusals[0].reason
    else:
        assert refusals == []


def test_a_catalog_names_every_failing_entry(tmp_path: Path) -> None:
    """Property: two failing entries are both named, and a passing one is not.

    Class: a contribution that stops at the first refusal.
    Why it is required: the preflight lists every refusal so one run corrects them all.
    What kills it: raising on the first failing entry.
    Second correct implementation: collecting per entry.
    """
    bad = [{"pattern": "even", "weight": 1, "offset_hours": 20}]
    entries = [_rain_entry("bad1", placements=bad), _rain_entry("fine"), _rain_entry("bad2", placements=bad)]
    text = _text(_refusals(_read(tmp_path, entries)))
    assert "'bad1'" in text and "'bad2'" in text and "'fine'" not in text


# ---- the catalog's NTR shape sources against the selected route ----


@pytest.mark.parametrize(
    ("route", "field"),
    [("derived_ntr_pattern", "surge_event_set"), ("supplied_ntr_pattern", "supplied_ntr_shape")],
)
def test_a_selected_surge_route_needs_its_catalog_source(tmp_path: Path, route: str, field: str) -> None:
    """Property: a route whose catalog source is absent is refused naming the source, and the route's own source passes.

    Class: a selected route with nothing to read.
    Why it is required: the catalog holds the shape's data and declared basis.
    What kills it: leaving the absence for the derivation to fail on after the run started.
    Second correct implementation: the reader refusing it.
    """
    configuration = _configuration(("surge_source", route))
    refusals = _refusals(_read(tmp_path, [_rain_entry()]), configuration)
    assert [(item.decision, item.field) for item in refusals] == [("surge_source", field)]
    declared = _read(tmp_path, [_rain_entry()], **{field: {"path": "shape.csv", "basis": "separated"}})
    assert _refusals(declared, configuration) == []


def test_an_unused_surge_source_is_refused(tmp_path: Path) -> None:
    """Property: a catalog declaring a `supplied_ntr_shape` while `derived_ntr_pattern` is selected, or while no surge route is selected, is refused as unused.

    Class: a declared source nothing reads.
    Why it is required: an unused source suggests a configuration that does not do what its author thinks.
    What kills it: tolerating a source of the unselected route.
    Second correct implementation: the reader refusing it given the configuration.
    """
    shape = {"path": "shape.csv", "basis": "separated"}
    unused = _read(tmp_path, [_rain_entry()], supplied_ntr_shape=shape)
    text = _text(_refusals(unused, _configuration(("surge_source", "derived_ntr_pattern"))))
    assert "supplied_ntr_shape" in text and "does not use" in text
    assert "does not use" in _text(_refusals(unused, _configuration()))
    assert "does not use" in _text(_refusals(unused, None))


def test_a_declared_surge_source_whose_file_is_missing_is_refused(tmp_path: Path) -> None:
    """Property: a declared NTR source whose CSV does not exist is refused naming the path.

    Class: a missing file discovered mid-run.
    Why it is required: the preflight judges before any computation.
    What kills it: not checking the file's existence.
    Second correct implementation: opening the file in the reader.
    """
    catalog = _read(tmp_path, [_rain_entry()], supplied_ntr_shape={"path": "absent.csv", "basis": "separated"})
    refusals = _refusals(catalog, _configuration(("surge_source", "supplied_ntr_pattern")))
    assert len(refusals) == 1 and "absent.csv" in refusals[0].reason


@pytest.mark.parametrize(
    ("route", "field"),
    [("derived_ntr_pattern", "surge_event_set"), ("supplied_ntr_pattern", "supplied_ntr_shape")],
)
def test_a_raw_basis_surge_source_is_refused_by_ntr_basis(tmp_path: Path, route: str, field: str) -> None:
    """Property: with the full preflight, a combined-target arm whose selected surge source declares the raw basis is refused by `ntr_basis`, and a separated basis is not.

    Class: a raw-basis NTR shape reaching a form that reads separated NTR.
    Why it is required: no artifact is converted at run time.
    What kills it: reading the basis from the wrong catalog field.
    Second correct implementation: a basis check in the catalog reader.
    """
    configuration = _configuration(("surge_source", route))

    def basis_refusals(basis: str):
        catalog = _read(tmp_path, [_combined_entry()], **{field: {"path": "shape.csv", "basis": basis}})
        inputs = PreflightInputs("sampled_components", "conventional_combined_target", design_storm_catalog=catalog)
        try:
            preflight(configuration, inputs, PreflightMode.STOCHASTIC)
        except PreflightError as error:
            return [item for item in error.refusals if item.field == "ntr_basis"]
        return []

    raw = basis_refusals("raw")
    assert len(raw) == 1 and raw[0].value == "raw" and field in raw[0].reason
    assert basis_refusals("separated") == []
