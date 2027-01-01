"""Tests of the rainfall decision: its role signatures, the refusal of a role a route lacks, the typed result of a unit that does not converge, and the routes' own arithmetic."""

import numpy as np
import pandas as pd
import pytest

from multidriver_swg.run_configuration.routes import RouteEntry
from multidriver_swg.timeseries_synthesis import rain
from multidriver_swg.timeseries_synthesis.admission import Refusal, SynthesisInput, admit
from multidriver_swg.timeseries_synthesis.decisions import DecisionRegistry, RouteSelectionError
from multidriver_swg.timeseries_synthesis.rain import (
    MULTIPLIER_TIME_STRETCH,
    RESCALING_NOT_CONVERGED,
    SINGLE_MULTIPLIER,
    RainRescalingError,
    RainRoles,
    Rescaled,
    RescalingNotConverged,
    attempt_read,
    legacy_attempt_read,
    legacy_max_mean_rain_intensity,
    legacy_rescale_to_target_depth,
    max_mean_rain_intensity,
    rainfall_decision,
    rescale_to_target_depth,
    rescale_unit,
    single_multiplier,
)

DEPTH = "depth_mm"
INTENSITY = "max_4hr_mean_mm_per_hr"
ROLES = RainRoles(DEPTH, INTENSITY, 4)
FORM = "sampled_components"
PARAMETERS = {"n_cutoff": 100, "rtol": 0.01, "atol": 0.1}
LONGEST_STORM = pd.Timedelta(48, "hours")

BASIN_MM = (0.0, 2.0, 8.0, 20.0, 8.0, 2.0, 0.0, 0.0)
CELL_MM = (0.93, 1.86, 2.79, 3.72, 2.79, 1.86, 0.93, 0.93)


def _observed() -> pd.DataFrame:
    """One observed storm, hourly: the basin average and one grid cell that is a flatter storm than the average."""
    index = pd.date_range("2021-03-01", periods=len(BASIN_MM), freq="1h", name="date_time")
    return pd.DataFrame({"mm_per_hr": BASIN_MM, "cell_1": CELL_MM}, index=index)


def _registry() -> DecisionRegistry:
    """A registry holding the rainfall decision built for the roles above, whose one-statistic route takes the depth."""
    registry = DecisionRegistry()
    rain.register_rainfall_decision(ROLES, DEPTH, registry)
    return registry


def _selection(route: str, parameters=None):
    """The selection of `route` with the parameters a run states for it."""
    registry = _registry()
    declared = registry.decision(rain.DECISION).route(route).parameters
    return registry.select(rain.DECISION, route, {name: PARAMETERS[name] for name in declared} | (parameters or {}))


def test_the_decision_declares_each_routes_signature_and_parameters_with_no_default():
    decision = rainfall_decision(ROLES, INTENSITY)
    stretch, single = decision.route(MULTIPLIER_TIME_STRETCH), decision.route(SINGLE_MULTIPLIER)
    assert stretch.role_signature == (DEPTH, INTENSITY)
    assert dict(stretch.parameters) == {"n_cutoff": int, "rtol": float, "atol": float}
    assert single.role_signature == (INTENSITY,)
    assert dict(single.parameters) == {}
    with pytest.raises(RouteSelectionError) as omitted:
        _registry().select(rain.DECISION, MULTIPLIER_TIME_STRETCH, {"n_cutoff": 3, "rtol": 0.01})
    assert omitted.value.field == "atol"
    with pytest.raises(RouteSelectionError, match="route"):
        _registry().select(rain.DECISION, None, PARAMETERS)


def test_a_single_role_that_is_not_one_of_the_roles_is_refused():
    with pytest.raises(RouteSelectionError, match="other_stat"):
        rainfall_decision(ROLES, "other_stat")


def test_a_vector_whose_role_the_signature_lacks_is_refused_before_any_attempt(monkeypatch):
    attempts = []
    monkeypatch.setattr(rain, "multiplier_time_stretch", lambda *args, **kwargs: attempts.append(args))
    registry = DecisionRegistry()
    registry.register(rainfall_decision(ROLES, DEPTH))
    selection = registry.select(rain.DECISION, MULTIPLIER_TIME_STRETCH, PARAMETERS)
    vector = SynthesisInput("event-1", rain_roles=(DEPTH, "max_16hr_mean_mm_per_hr"))
    result = admit(vector, FORM, {rain.DECISION: selection})
    assert isinstance(result, Refusal)
    assert (result.reason, result.decision, result.field) == ("unsupported_roles", rain.DECISION, "roles")
    assert "max_16hr_mean_mm_per_hr" in result.detail
    assert attempts == []


def test_a_vector_carrying_the_signatures_roles_is_admitted_and_a_single_role_signature_refuses_the_other_role():
    both = admit(
        SynthesisInput("a", rain_roles=(DEPTH, INTENSITY)), FORM, {rain.DECISION: _selection(MULTIPLIER_TIME_STRETCH)}
    )
    assert not isinstance(both, Refusal)
    single = _selection(SINGLE_MULTIPLIER)
    assert not isinstance(admit(SynthesisInput("b", rain_roles=(DEPTH,)), FORM, {rain.DECISION: single}), Refusal)
    refused = admit(SynthesisInput("c", rain_roles=(DEPTH, INTENSITY)), FORM, {rain.DECISION: single})
    assert isinstance(refused, Refusal) and INTENSITY in refused.detail


def test_a_unit_whose_loop_reaches_its_attempt_cut_off_yields_the_typed_result_and_no_series():
    result = rescale_unit(
        _selection(MULTIPLIER_TIME_STRETCH, {"n_cutoff": 1}),
        targets={DEPTH: 20.0, INTENSITY: 12.0},
        observed=_observed(),
        max_observed_duration=LONGEST_STORM,
        roles=ROLES,
    )
    assert isinstance(result, RescalingNotConverged)
    assert result.reason == RESCALING_NOT_CONVERGED == "rescaling_not_converged"
    assert "Cutting off for loop after 1" in result.problems
    assert not hasattr(result, "series")


def test_a_unit_whose_series_would_outlast_the_longest_storm_yields_the_typed_result():
    result = rescale_unit(
        _selection(MULTIPLIER_TIME_STRETCH),
        targets={DEPTH: 26.04, INTENSITY: 5.58},
        observed=_observed(),
        max_observed_duration=pd.Timedelta(2, "hours"),
        roles=ROLES,
    )
    assert isinstance(result, RescalingNotConverged)
    assert "double the max observed storm length" in result.problems


def test_a_reachable_target_is_attained_within_the_tolerances_on_the_observed_time_step():
    result = rescale_unit(
        _selection(MULTIPLIER_TIME_STRETCH),
        targets={DEPTH: 26.04, INTENSITY: 5.58},
        observed=_observed(),
        max_observed_duration=LONGEST_STORM,
        roles=ROLES,
    )
    assert isinstance(result, Rescaled) and not result.zero_rainfall
    assert result.depth == pytest.approx(26.04, rel=0.01, abs=0.1)
    assert result.intensity == pytest.approx(5.58, rel=0.01, abs=0.1)
    assert (result.series.index.to_series().diff().dropna() == pd.Timedelta(1, "hour")).all()


def test_a_target_depth_below_one_step_of_rain_at_the_target_intensity_is_written_with_zero_rainfall():
    result = rescale_unit(
        _selection(MULTIPLIER_TIME_STRETCH),
        targets={DEPTH: 0.5, INTENSITY: 8.0},
        observed=_observed(),
        max_observed_duration=LONGEST_STORM,
        roles=ROLES,
    )
    assert isinstance(result, Rescaled) and result.zero_rainfall
    assert (result.series.to_numpy() == 0).all()
    assert result.series.index[0] == pd.Timedelta(0)
    assert result.depth == 0.0 and result.intensity == 0.0


def test_a_donor_with_no_rain_is_written_with_zero_rainfall():
    dry = _observed() * 0
    result = rescale_unit(
        _selection(MULTIPLIER_TIME_STRETCH),
        targets={DEPTH: 40.0, INTENSITY: 9.5},
        observed=dry,
        max_observed_duration=LONGEST_STORM,
        roles=ROLES,
    )
    assert isinstance(result, Rescaled) and result.zero_rainfall and len(result.series) == len(dry)


def test_a_unit_is_refused_under_a_decision_that_is_not_rainfall():
    registry = DecisionRegistry()
    other = rainfall_decision(ROLES, DEPTH)
    wrong = type(other)(
        "ntr",
        tuple(
            type(route)(
                entry=RouteEntry("ntr", route.name, route.entry.function),
                outcome_type=route.outcome_type,
                parameters=route.parameters,
                role_signature=route.role_signature,
            )
            for route in other.routes
        ),
    )
    registry.register(wrong)
    selection = registry.select("ntr", SINGLE_MULTIPLIER, {})
    with pytest.raises(RouteSelectionError, match="rainfall"):
        rescale_unit(
            selection, targets={DEPTH: 1.0}, observed=_observed(), max_observed_duration=LONGEST_STORM, roles=ROLES
        )


def test_the_one_statistic_route_scales_every_column_by_one_factor_to_the_depth_target():
    observed = _observed()
    scaled = single_multiplier(observed, 50.0, role=DEPTH, roles=ROLES)
    factor = 50.0 / observed["mm_per_hr"].sum()
    pd.testing.assert_frame_equal(scaled, observed * factor)
    assert scaled["mm_per_hr"].sum() == pytest.approx(50.0)
    assert observed["mm_per_hr"].sum() == pytest.approx(sum(BASIN_MM))
    assert scaled.index.equals(observed.index)


def test_the_one_statistic_route_attains_the_intensity_target_and_leaves_the_depth_in_proportion():
    observed = _observed()
    scaled = single_multiplier(observed, 6.0, role=INTENSITY, roles=ROLES)
    assert max_mean_rain_intensity(scaled["mm_per_hr"], 4, step_hours=1.0) == pytest.approx(6.0)
    ratio = scaled["mm_per_hr"].sum() / observed["mm_per_hr"].sum()
    assert ratio == pytest.approx(6.0 / max_mean_rain_intensity(observed["mm_per_hr"], 4, step_hours=1.0))


def test_the_one_statistic_route_refuses_a_zero_statistic_and_an_unknown_role():
    dry = _observed() * 0
    with pytest.raises(RainRescalingError, match=DEPTH):
        single_multiplier(dry, 5.0, role=DEPTH, roles=ROLES)
    with pytest.raises(RainRescalingError, match="unknown_stat"):
        single_multiplier(_observed(), 5.0, role="unknown_stat", roles=ROLES)


def test_a_donor_whose_statistic_cannot_be_scaled_is_reported_not_converged_under_the_one_statistic_route():
    result = rescale_unit(
        _selection(SINGLE_MULTIPLIER),
        targets={DEPTH: 40.0},
        observed=_observed() * 0,
        max_observed_duration=LONGEST_STORM,
        roles=ROLES,
    )
    assert isinstance(result, RescalingNotConverged)


def test_the_one_statistic_unit_returns_the_scaled_series_with_the_depth_and_intensity_it_holds():
    result = rescale_unit(
        _selection(SINGLE_MULTIPLIER),
        targets={DEPTH: 30.0},
        observed=_observed(),
        max_observed_duration=LONGEST_STORM,
        roles=ROLES,
    )
    assert isinstance(result, Rescaled)
    assert result.depth == pytest.approx(30.0)
    assert result.intensity == pytest.approx(max_mean_rain_intensity(result.series["mm_per_hr"], 4, step_hours=1.0))


def test_the_current_depth_rescaling_leaves_its_input_and_the_legacy_one_replaces_the_inputs_index():
    step = pd.Timedelta(1, "hour")
    for_legacy, for_current = _observed()[["mm_per_hr"]], _observed()[["mm_per_hr"]]
    original_index = for_current.index.copy()
    current = rescale_to_target_depth(for_current, 20.0, step)
    assert for_current.index.equals(original_index)
    legacy = legacy_rescale_to_target_depth(for_legacy, 20.0, step)
    assert not for_legacy.index.equals(original_index)
    np.testing.assert_allclose(current["mm_per_hr"].to_numpy(), legacy["mm_per_hr"].to_numpy())
    assert (current["mm_per_hr"] * 1.0).sum() == pytest.approx(20.0, rel=0.2)


def test_the_two_intensity_sides_differ_only_in_how_the_current_side_divides_the_first_windows():
    series = _observed()["mm_per_hr"]
    for hours in (1, 2, 4):
        legacy = legacy_max_mean_rain_intensity(series.to_frame(), f"max_{hours}hr_mean_mm_per_hr")
        assert max_mean_rain_intensity(series, hours, step_hours=1.0) == pytest.approx(legacy)
    assert max_mean_rain_intensity(series, 0.5, step_hours=1.0) == pytest.approx(series.max())
    early = pd.Series((24.0, 0.0, 0.0), index=series.index[:3])
    assert legacy_max_mean_rain_intensity(early.to_frame("mm_per_hr"), "max_4hr_mean_mm_per_hr") == 24.0
    assert max_mean_rain_intensity(early, 4, step_hours=1.0) == 6.0


def test_the_attempt_read_names_the_observed_event_in_the_attempts_position():
    events = pd.DataFrame(
        {
            "event_start": pd.to_datetime(["2021-03-01", "2021-03-02"]),
            "event_end": pd.to_datetime(["2021-03-01 07:00", "2021-03-02 07:00"]),
            "precip_depth_mm": [40.0, 30.0],
        },
        index=pd.Index([11, 12], name="event_id"),
    )
    simulated = pd.DataFrame({"precip_depth_mm": [40.0, 20.0]}, index=pd.Index([0, 1], name="sim_event_id"))
    neighbours = pd.DataFrame({"nbr_0": [11, 12], "nbr_1": [12, 11]}, index=simulated.index)
    read = attempt_read(["precip_depth_mm"], neighbours, 0, 1, events, simulated)
    assert (read.neighbour_id, read.event_id) == ("nbr_1", 12)
    assert read.event_start == pd.Timestamp("2021-03-02") and read.event_end == pd.Timestamp("2021-03-02 07:00")
    assert read.simulated_row["precip_depth_mm"] == 40.0
    legacy = legacy_attempt_read(["precip_depth_mm"], neighbours, 0, 1, events, simulated)
    assert tuple(read[:4]) == tuple(legacy[:4])
    assert read.event_row.equals(legacy[4]) and read.simulated_row.equals(legacy[5])


def test_the_legacy_cell_runs_no_event_type_that_is_skipped():
    runs = rain.legacy_storm_rescaling_cell(
        skip=["compound_events"],
        event_summaries={"compound_events": pd.DataFrame()},
        simulations={},
        all_events_summary=pd.DataFrame(),
        observed_rain=pd.DataFrame(),
        observed_surge=lambda start, end: pd.DataFrame(),
        observed_rain_depth=lambda start, end: pd.DataFrame(),
        modelled_statistics=lambda key: ["precip_depth_mm", INTENSITY, "surge_peak_ft"],
        neighbour_table=lambda *args: pd.DataFrame(),
        store=None,  # type: ignore[arg-type]
        non_event_data_cols=[],
        max_storm_length=LONGEST_STORM,
        buffer_hours=3,
        combined_window_multiplier=1.5,
        wlevel_source="surge",
        rain_source="mrms",
        resume=False,
        clear_outputs=True,
        n_neighbors=2,
        n_cutoff=10,
        rtol=0.01,
        atol=0.1,
    )
    assert runs == []


def _stretch(values, *, depth: float, intensity: float):
    """Rescale an hourly donor under the stretch route to a depth and a two-hour mean."""
    index = pd.date_range("2021-03-01", periods=len(values), freq="1h")
    registry = DecisionRegistry()
    roles = RainRoles(DEPTH, "mean_2h", 2)
    rain.register_rainfall_decision(roles, DEPTH, registry)
    return rescale_unit(
        registry.select(rain.DECISION, MULTIPLIER_TIME_STRETCH, PARAMETERS),
        targets={DEPTH: depth, "mean_2h": intensity},
        observed=pd.DataFrame({"mm_per_hr": values, "cell_1": values}, index=index),
        max_observed_duration=LONGEST_STORM,
        roles=roles,
    )


@pytest.mark.parametrize(
    ("values", "intensity"),
    [((1.0, 1.0, 1.0, 1.0), 1.0), ((2.0, 1.0, 0.0, 1.0), 1.5), ((1.0, 0.0, 1.0, 2.0), 1.5)],
)
def test_the_stretch_route_delivers_a_storm_that_already_meets_its_targets(values, intensity):
    result = _stretch(values, depth=4.0, intensity=intensity)
    assert isinstance(result, Rescaled)
    np.testing.assert_allclose(result.series["mm_per_hr"].to_numpy(), values)


def test_a_storm_stretched_to_one_step_gives_a_result():
    result = _stretch((4.0, 4.0), depth=4.0, intensity=4.0)
    assert isinstance(result, Rescaled | RescalingNotConverged)
