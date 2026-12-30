"""Witnesses of the donor attempt composition."""

from __future__ import annotations

import math

import numpy as np
import pandas as pd
import pytest

from multidriver_swg.combined_event_identification.independence import Event
from multidriver_swg.combined_event_identification.statistics import StatisticKey, event_statistics
from multidriver_swg.timeseries_synthesis import donors, forms, timing
from multidriver_swg.timeseries_synthesis.acceptance import current_three_checks
from multidriver_swg.timeseries_synthesis.decisions import DECISIONS, DecisionRegistry
from multidriver_swg.timeseries_synthesis.donor_attempt import DonorSelections, ObservedDonors, donor_attempt
from multidriver_swg.timeseries_synthesis.gate import NTR, RAIN, GateInput, StatisticTarget
from multidriver_swg.timeseries_synthesis.rain import RainRoles, register_rainfall_decision
from multidriver_swg.timeseries_synthesis.scenario import ObservedBaseline, SeaLevelScenario
from multidriver_swg.timeseries_synthesis.tide import TideRecord, TideRoute

HOUR = pd.Timedelta(hours=1)
DEPTH, MEAN, PEAK = "window_depth_2h", "window_mean_2h", "peak"
ROLES = RainRoles(DEPTH, MEAN, 2.0)
POLICY = current_three_checks(
    {
        "attempt_limit": 3,
        "rtol": 0.1,
        "atol": 0.1,
        "max_length_hours": 100.0,
        "outside_event_type": False,
        "lag_out_of_bound": False,
        "lag_bound_hours": 24.0,
    }
)
WINDOW = {
    "pre_rain_buffer_hours": 0.0,
    "post_rain_buffer_hours": 0.0,
    "peak_buffer_hours": 2.0,
    "significant_pulse_fraction": 0.1,
}


def _observed() -> ObservedDonors:
    index = pd.date_range("2000-12-20", periods=24 * 25, freq="1h")
    rain = np.zeros(len(index))
    residual = 0.1 * np.sin(np.arange(len(index)) / 50.0)
    spans = {}
    for position, start in enumerate((24, 72, 120)):
        rain[start : start + 12] = np.array([0, 1, 4, 8, 12, 8, 4, 1, 0, 0, 0, 0], dtype=float)
        residual[start : start + 12] += np.array([0, 0.2, 0.5, 1.0, 2.0, 1.0, 0.5, 0.2, 0, 0, 0, 0])
        spans[f"e{position}"] = (index[start], index[start + 11])
    tide_values = np.sin(np.arange(len(index)) * 2 * np.pi / 12.42)
    return ObservedDonors(
        pd.Series(rain, index=index, name="mm_per_hr"),
        pd.Series(residual, index=index, name="surge_ft"),
        pd.Series(tide_values, index=index, name="tide_ft"),
        spans,
    )


def _stats_targets(keys: tuple[str, ...], form: str) -> tuple[StatisticTarget, ...]:
    ntr_column = "raw_ntr" if form == forms.LEGACY_COMPONENTS else "separated_ntr"

    def recompute(stat: str):  # noqa: ANN202
        key = StatisticKey.from_segment(stat.replace("rain_", "").replace("surge_", ""))

        def call(frame: pd.DataFrame) -> float:
            variable = "rainfall" if stat.startswith(("window", "rain_")) else ntr_column
            series = frame[variable].astype(float)
            index = series.index
            if isinstance(index, pd.TimedeltaIndex):
                index = pd.Timestamp("2000-01-01") + index
            base = pd.Series(series.to_numpy(dtype=float), index=index)
            span = Event(base.index[0], base.index[-1])
            durations = [key.duration] if key.duration is not None else []
            ev = event_statistics(
                base, [span], durations, variable="rain" if variable == "rainfall" else "surge", aggregation="mean"
            )
            value = ev.value(span.start, key)
            return math.nan if value is None else float(value)

        return call

    return tuple(
        StatisticTarget(stat, RAIN if stat.startswith(("window", "rain_")) else NTR, 1.0, recompute(stat))
        for stat in keys
    )


def _selection(tide_name: str, ntr_name: str = "additive_offset") -> DonorSelections:
    registry = DecisionRegistry()
    register_rainfall_decision(ROLES, DEPTH, registry)
    rainfall = registry.select("rainfall", "multiplier_time_stretch", {"n_cutoff": 60, "rtol": 0.01, "atol": 0.01})
    ntr_route = DECISIONS.select(
        "ntr", ntr_name, {"nonpositive_target_handling": "refuse"} if ntr_name == "peak_ratio" else {}
    )
    observed = _observed()
    tide_route = TideRoute(
        tide_name,
        TideRecord(observed.tide),
        {"recent_years": 1, "shift_window_hours": 0.0} if tide_name == "legacy_recent_years" else {},
        np.random.default_rng(0),
    )
    scenario = (
        SeaLevelScenario(
            "observed_epoch", "NAVD88", "1983-2001", "ft", ObservedBaseline(0.2, "NAVD88", "1983-2001", "ft", "b", "d")
        )
        if tide_name != "legacy_recent_years"
        else None
    )
    window = DECISIONS.select("window", "configured_single_rule", WINDOW)
    return DonorSelections(
        rainfall,
        ROLES,
        ntr_route,
        timing.LagSequence(
            ("donor_event_peak_lag", "rain_donor_event_peak_lag"), "instantaneous_peak", "no_truncation"
        ),
        tide_route,
        window,
        POLICY,
        scenario=scenario,
        reference_time=2050.0,
    )


def _input(form: str, observed: ObservedDonors, keys: tuple[str, ...]) -> GateInput:
    rain = observed.rain.loc[observed.spans["e0"][0] : observed.spans["e0"][1]]
    residual = observed.residual.loc[observed.spans["e0"][0] : observed.spans["e0"][1]]
    key_depth, key_mean, _key_peak = (
        StatisticKey("window_depth", "2h"),
        StatisticKey("window_mean", "2h"),
        StatisticKey("peak"),
    )
    stats_rain = event_statistics(
        pd.Series(rain.to_numpy(), index=pd.date_range("2000-01-01", periods=len(rain), freq="1h")),
        [Event(pd.Timestamp("2000-01-01"), pd.Timestamp("2000-01-01") + HOUR * (len(rain) - 1))],
        ["2h"],
        variable="rain",
        aggregation="mean",
    )
    depth = float(stats_rain.value(pd.Timestamp("2000-01-01"), key_depth))
    mean = float(stats_rain.value(pd.Timestamp("2000-01-01"), key_mean))
    peak = float(residual.max())
    targets = {
        DEPTH: depth,
        MEAN: mean,
        PEAK: peak,
        "rain_window_depth_2h": depth,
        "rain_window_mean_2h": mean,
        "surge_peak": peak,
    }
    built = []
    for stat in _stats_targets(keys, form):
        built.append(StatisticTarget(stat.name, stat.driver, targets[stat.name], stat.recompute))
    return GateInput(
        "case",
        rain_roles=(DEPTH, MEAN),
        ntr_peak_target=peak,
        statistics=tuple(built),
    )


@pytest.mark.parametrize(
    "tide_name,form,keys",
    [
        ("legacy_recent_years", forms.LEGACY_COMPONENTS, (DEPTH, MEAN, PEAK)),
        ("month_matched_any_year", forms.SAMPLED_COMPONENTS, (DEPTH, MEAN, PEAK)),
    ],
)
@pytest.mark.parametrize("unit", [donors.DonorUnit("e0", "e0"), donors.DonorUnit("e0", "e1")])
def test_both_forms_and_both_driver_forms_compose_a_series_whose_parts_sum(tide_name, form, keys, unit):
    observed = _observed()
    selection = _selection(tide_name)
    gate_input = _input(form, observed, keys)
    result = donor_attempt(unit, gate_input, selection, observed)
    assert result.passed, result.reason
    forcing = result.composition.forcing
    tide_col = "tide" if form == forms.LEGACY_COMPONENTS else "predicted_tide"
    ntr_col = "raw_ntr" if form == forms.LEGACY_COMPONENTS else "separated_ntr"
    expected = forcing[tide_col] + forcing[ntr_col]
    if form == forms.SAMPLED_COMPONENTS:
        expected = expected + forcing[forms.MEAN_SEA_LEVEL_TERM]
    assert np.allclose(forcing["storm_tide"], expected)
    assert forcing.index[0] == pd.Timedelta(0)
    assert np.isfinite(forcing.to_numpy()).all()


def test_a_missing_step_skips_the_donor_unit():
    observed = _observed()
    rain = observed.rain.copy()
    rain.iloc[30] = np.nan
    broken = ObservedDonors(rain, observed.residual, observed.tide, observed.spans)
    selection = _selection("legacy_recent_years")
    result = donor_attempt(
        donors.DonorUnit("e0", "e0"), _input(forms.LEGACY_COMPONENTS, observed, (DEPTH, MEAN, PEAK)), selection, broken
    )
    assert isinstance(result, tuple) or hasattr(result, "drivers")
    assert "rain" in tuple(result.drivers)


def test_two_runs_with_one_seed_are_equal():
    observed = _observed()
    selection = _selection("legacy_recent_years")
    gate_input = _input(forms.LEGACY_COMPONENTS, observed, (DEPTH, MEAN, PEAK))
    first = donor_attempt(donors.DonorUnit("e0", "e1"), gate_input, selection, observed)
    second = donor_attempt(donors.DonorUnit("e0", "e1"), gate_input, selection, observed)
    pd.testing.assert_frame_equal(first.composition.forcing, second.composition.forcing)
