"""Tests of the sea-level scenario decision: the term each source gives, the refusals before any draw, and the replay of a term.

Every figure is on one example datum, in feet, with a declared observed baseline of 0.2.
"""

from __future__ import annotations

import warnings

import numpy
import pandas
import pytest

from multidriver_swg.run_configuration import seed_propagation
from multidriver_swg.timeseries_synthesis import tide
from multidriver_swg.timeseries_synthesis.decisions import DECISIONS, DecisionRegistry, RouteSelectionError
from multidriver_swg.timeseries_synthesis.scenario import (
    SCENARIO_DECISION_RECORD,
    MeanSeaLevelTerm,
    ObservedBaseline,
    ScenarioError,
    ScenarioEvent,
    SeaLevelProjection,
    SeaLevelScenario,
    msl_term,
    replay_term,
)
from multidriver_swg.timeseries_synthesis.tide import TideRecord, TideRoute, TideUnit, compose_tide, resolve_window

DATUM, EPOCH, UNITS = "NAVD88", "1983-2001", "ft"
HOUR = pandas.Timedelta(1, unit="h")


def _baseline(**changes) -> ObservedBaseline:
    fields = {
        "level": 0.2,
        "datum": DATUM,
        "epoch": EPOCH,
        "units": UNITS,
        "identity": "baseline-a",
        "digest": "bytes-a",
    }
    return ObservedBaseline(**{**fields, **changes})


def _projection(kind="relative", values=None, **changes) -> SeaLevelProjection:
    fields = {
        "kind": kind,
        "values": values or ({2050: 0.3, 2100: 0.8} if kind == "relative" else {2050: 0.5, 2100: 1.0}),
        "datum": DATUM,
        "epoch": EPOCH,
        "units": UNITS,
        "digest": "projection-a",
        "baseline_identity": "baseline-a" if kind == "relative" else None,
    }
    return SeaLevelProjection(**{**fields, **changes})


def _scenario(route, **inputs) -> SeaLevelScenario:
    return SeaLevelScenario(route=route, datum=DATUM, epoch=EPOCH, units=UNITS, **inputs)


def _terms(route_scenario: SeaLevelScenario) -> list[float]:
    return [msl_term(route_scenario, ScenarioEvent(time)).value for time in (2050, 2100)]


# ---- the term each source gives ----


def test_the_observed_epoch_term_is_the_baseline_level_at_every_reference_time():
    assert _terms(_scenario("observed_epoch", baseline=_baseline())) == [0.2, 0.2]


def test_a_configured_rise_is_added_to_the_baseline_and_is_the_same_for_every_reference_time():
    assert _terms(_scenario("configured_rise", baseline=_baseline(), settings={"rise": 0.5})) == [
        pytest.approx(0.7),
        pytest.approx(0.7),
    ]


def test_a_projection_declared_as_a_rise_is_added_to_the_baseline_once():
    assert _terms(_scenario("supplied_projection", baseline=_baseline(), projection=_projection("relative"))) == [
        pytest.approx(0.5),
        pytest.approx(1.0),
    ]


def test_a_projection_declared_as_an_absolute_elevation_is_used_as_the_term_and_adds_no_baseline():
    with_baseline = _scenario("supplied_projection", baseline=_baseline(), projection=_projection("absolute"))
    without = _scenario("supplied_projection", projection=_projection("absolute"))
    assert _terms(with_baseline) == _terms(without) == [0.5, 1.0]
    assert with_baseline.source_digest == without.source_digest


def test_two_events_of_one_projection_carry_their_own_reference_times_and_share_its_digest():
    projection_scenario = _scenario("supplied_projection", baseline=_baseline(), projection=_projection("relative"))
    early, late = (msl_term(projection_scenario, ScenarioEvent(time)) for time in (2050, 2100))
    assert (early.reference_time, late.reference_time) == (2050, 2100)
    assert (early.value, late.value) == (pytest.approx(0.5), pytest.approx(1.0))
    assert early.source_digest == late.source_digest


# ---- refusals before any term is formed ----


@pytest.mark.parametrize(
    ("route", "inputs", "field"),
    [
        ("observed_epoch", {}, "baseline"),
        ("configured_rise", {"baseline": None, "settings": {"rise": 0.5}}, "baseline"),
        ("supplied_projection", {}, "projection"),
        ("supplied_projection", {"projection": _projection("relative")}, "baseline"),
        ("observed_epoch", {"baseline": _baseline(), "projection": _projection("absolute")}, "projection"),
        ("observed_epoch", {"baseline": _baseline(datum="MSL")}, "baseline.datum"),
        ("observed_epoch", {"baseline": _baseline(epoch="2002-2020")}, "baseline.epoch"),
        ("observed_epoch", {"baseline": _baseline(units="m")}, "baseline.units"),
        (
            "supplied_projection",
            {"baseline": _baseline(), "projection": _projection("relative", datum="MSL")},
            "projection.datum",
        ),
        (
            "supplied_projection",
            {"baseline": _baseline(), "projection": _projection("relative", epoch="2002-2020")},
            "projection.epoch",
        ),
        (
            "supplied_projection",
            {"baseline": _baseline(), "projection": _projection("relative", baseline_identity="baseline-b")},
            "projection.baseline_identity",
        ),
    ],
    ids=[
        "baseline_missing",
        "baseline_none",
        "projection_missing",
        "relative_without_baseline",
        "projection_the_route_does_not_read",
        "baseline_datum",
        "baseline_epoch",
        "baseline_units",
        "projection_datum",
        "projection_epoch",
        "rise_relative_to_another_baseline",
    ],
)
def test_a_scenario_whose_inputs_do_not_match_its_declaration_is_refused_naming_the_field(route, inputs, field):
    with pytest.raises(ScenarioError) as caught:
        _scenario(route, **inputs)
    assert caught.value.field == field and caught.value.decision == "sea_level_scenario"


@pytest.mark.parametrize(
    "build",
    [
        lambda: _baseline(level=float("nan")),
        lambda: _baseline(level=float("inf")),
        lambda: _projection("relative", values={2050: float("nan")}),
        lambda: _projection("absolute", values={2050: float("inf")}),
        lambda: _scenario("configured_rise", baseline=_baseline(), settings={"rise": float("nan")}),
    ],
    ids=["nan_baseline", "infinite_baseline", "nan_projection", "infinite_projection", "nan_rise"],
)
def test_a_value_that_is_not_finite_is_refused(build):
    with pytest.raises(ScenarioError):
        build()


def test_a_projection_with_no_value_at_the_declared_reference_time_is_refused_when_the_term_is_formed():
    relative = _scenario("supplied_projection", baseline=_baseline(), projection=_projection("relative"))
    with pytest.raises(ScenarioError) as caught:
        msl_term(relative, ScenarioEvent(2075))
    assert caught.value.field == "reference_time"


@pytest.mark.parametrize("time", [None, float("nan"), True])
def test_an_event_that_declares_no_usable_reference_time_is_refused(time):
    with pytest.raises(ScenarioError) as caught:
        ScenarioEvent(time)
    assert caught.value.field == "reference_time"


def test_a_projection_binds_a_baseline_only_when_it_is_relative():
    with pytest.raises(ScenarioError) as caught:
        _projection("absolute", baseline_identity="baseline-a")
    assert caught.value.field == "projection.baseline_identity"
    with pytest.raises(ScenarioError) as caught:
        _projection("relative", baseline_identity=None)
    assert caught.value.field == "projection.baseline_identity"
    with pytest.raises(ScenarioError):
        _projection("cumulative")


def test_the_decision_registers_three_routes_with_explicit_selection_and_names_the_rise_it_needs():
    registry = DecisionRegistry()
    registry.register(SCENARIO_DECISION_RECORD)
    assert DECISIONS.decision("sea_level_scenario") is SCENARIO_DECISION_RECORD
    assert [route.name for route in SCENARIO_DECISION_RECORD.routes] == [
        "observed_epoch",
        "configured_rise",
        "supplied_projection",
    ]
    with pytest.raises(RouteSelectionError) as caught:
        registry.select("sea_level_scenario", None)
    assert caught.value.field == "route"
    with pytest.raises(RouteSelectionError) as caught:
        registry.select("sea_level_scenario", "configured_rise")
    assert caught.value.field == "rise"
    with pytest.raises(RouteSelectionError, match="observed_year"):
        registry.select("sea_level_scenario", "observed_year")
    with pytest.raises(RouteSelectionError):
        _scenario("observed_year", baseline=_baseline())


def test_no_scenario_route_has_a_known_issue_to_warn_of():
    registry = DecisionRegistry()
    registry.register(SCENARIO_DECISION_RECORD)
    selected = [
        registry.select("sea_level_scenario", "observed_epoch"),
        registry.select("sea_level_scenario", "configured_rise", {"rise": 0.5}),
        registry.select("sea_level_scenario", "supplied_projection"),
    ]
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        registry.report(selected)
    assert caught == []


# ---- replay recomputes the term and draws nothing ----


@pytest.fixture
def no_generator(monkeypatch):
    def spy(*args, **kwargs):
        raise AssertionError("replaying a term draws nothing")

    monkeypatch.setattr(seed_propagation, "seeded_generator", spy)


def test_a_recorded_term_replays_from_its_own_route_settings_and_reference_time(no_generator):
    rise = _scenario("configured_rise", baseline=_baseline(), settings={"rise": 0.5})
    recorded = msl_term(rise, ScenarioEvent(2100))
    assert replay_term(rise, recorded) == recorded
    projection = _scenario("supplied_projection", baseline=_baseline(), projection=_projection("relative"))
    for time, value in ((2050, 0.5), (2100, 1.0)):
        recorded = msl_term(projection, ScenarioEvent(time))
        assert replay_term(projection, recorded).value == pytest.approx(value)


def test_the_payload_of_one_study_time_replays_unchanged_in_a_run_whose_events_declare_another(no_generator):
    projection = _scenario("supplied_projection", baseline=_baseline(), projection=_projection("relative"))
    recorded_2050 = msl_term(projection, ScenarioEvent(2050))
    run_event = msl_term(projection, ScenarioEvent(2100))
    replayed = replay_term(projection, recorded_2050)
    assert replayed.value == pytest.approx(0.5) and replayed.reference_time == 2050
    assert run_event.value == pytest.approx(1.0)


def test_a_rise_projection_token_is_refused_after_the_baseline_bytes_changed(no_generator):
    original = _scenario("supplied_projection", baseline=_baseline(), projection=_projection("relative"))
    recorded = msl_term(original, ScenarioEvent(2050))
    changed = _scenario("supplied_projection", baseline=_baseline(digest="bytes-b"), projection=_projection("relative"))
    with pytest.raises(ScenarioError) as caught:
        replay_term(changed, recorded)
    assert caught.value.field == "source_digest"


@pytest.mark.parametrize(
    ("replaying", "field"),
    [
        (_scenario("observed_epoch", baseline=_baseline()), "route"),
        (_scenario("configured_rise", baseline=_baseline(), settings={"rise": 0.6}), "settings"),
        (
            SeaLevelScenario(
                route="configured_rise",
                datum="MSL",
                epoch=EPOCH,
                units=UNITS,
                baseline=_baseline(datum="MSL"),
                settings={"rise": 0.5},
            ),
            "datum",
        ),
    ],
    ids=["another_route", "another_rise", "another_datum"],
)
def test_a_term_is_not_replayed_against_a_scenario_that_differs_from_the_one_it_recorded(
    replaying, field, no_generator
):
    recorded = msl_term(_scenario("configured_rise", baseline=_baseline(), settings={"rise": 0.5}), ScenarioEvent(2050))
    with pytest.raises(ScenarioError) as caught:
        replay_term(replaying, recorded)
    assert caught.value.field == field


def test_a_recorded_term_whose_value_its_inputs_no_longer_give_is_refused(no_generator):
    rise = _scenario("configured_rise", baseline=_baseline(), settings={"rise": 0.5})
    real = msl_term(rise, ScenarioEvent(2050))
    forged = MeanSeaLevelTerm(**{**real.__dict__, "value": 9.0})
    with pytest.raises(ScenarioError) as caught:
        replay_term(rise, forged)
    assert caught.value.field == "msl_term"


# ---- the scenario changes only the term ----


def test_two_scenarios_leave_the_window_the_tide_and_the_ntr_as_drawn_and_move_only_the_term():
    index = pandas.date_range("2018-01-01", "2020-12-31 23:00", freq="1h")
    record = TideRecord(pandas.Series(numpy.sin(numpy.arange(len(index)) / 3.0), index=index, name="tide_ft"))
    unit = TideUnit(length=6 * HOUR, step=HOUR, start=pandas.Timestamp("2020-06-15 03:00"))
    ntr = pandas.Series(numpy.linspace(0, 1, 7), index=pandas.to_timedelta(numpy.arange(7), unit="h"))

    def storm_tide(route_scenario, time):
        generator, _ = tide.tide_generator(11, {})
        route = TideRoute("month_matched_any_year", record, {}, generator)
        window = resolve_window(unit, route).window
        return window, compose_tide(window, ntr, msl_term(route_scenario, ScenarioEvent(time)).value).series

    base = _scenario("observed_epoch", baseline=_baseline())
    rising = _scenario("configured_rise", baseline=_baseline(), settings={"rise": 1.0})
    window_base, series_base = storm_tide(base, 2050)
    window_rising, series_rising = storm_tide(rising, 2050)
    assert window_base.start == window_rising.start
    numpy.testing.assert_array_equal(window_base.tide.to_numpy(), window_rising.tide.to_numpy())
    numpy.testing.assert_allclose(series_rising.to_numpy() - series_base.to_numpy(), 1.0)
