"""Witnesses of `build_run_inputs` and the synthesis row's published-file entry."""

from __future__ import annotations

import json
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

from multidriver_swg.combined_event_identification.configuration import RAIN, SURGE
from multidriver_swg.combined_event_identification.event_set import (
    EventSetDocument,
    EventSetEvent,
    build_donor_index,
    write_donor_index,
    write_event_set,
)
from multidriver_swg.combined_event_identification.source_documents import (
    OBSERVED_RECORD_SCHEMA_NAME,
    OBSERVED_RECORD_SCHEMA_VERSION,
    SeriesDocument,
)
from multidriver_swg.combined_event_identification.statistics import StatisticKey
from multidriver_swg.event_occurrence_modelling.candidate_supply import CandidatePool
from multidriver_swg.event_occurrence_modelling.slot_files import (
    read_candidate_pools,
    write_candidate_pools,
    write_slot_table,
)
from multidriver_swg.observed_record_assembly.observed_tide import write_observed_tide
from multidriver_swg.run_configuration.main_configuration import (
    TimeseriesSynthesisConfiguration,
    TimeseriesSynthesisDecisionConfiguration,
)
from multidriver_swg.run_configuration.seed_propagation import seed_keyring
from multidriver_swg.timeseries_synthesis.orchestrator import synthesize
from multidriver_swg.timeseries_synthesis.patterns import resample_pattern, shipped_pattern
from multidriver_swg.timeseries_synthesis.rain import RainRoles, max_mean_rain_intensity, single_multiplier
from multidriver_swg.timeseries_synthesis.run_inputs import RunInputsError, _recompute, build_run_inputs

START = pd.Timestamp("2000-12-20 00:00")
HOUR = pd.Timedelta(hours=1)
STEPS = 24 * 25
EVENT_START = 24  # 2000-12-21 00:00
EVENT_LENGTH = 12
POLICY = {
    "attempt_limit": 3,
    "rtol": 0.05,
    "atol": 0.05,
    "max_length_hours": 100.0,
    "outside_event_type": False,
    "lag_out_of_bound": False,
    "lag_bound_hours": 24.0,
}
WINDOW = {
    "pre_rain_buffer_hours": 0.0,
    "post_rain_buffer_hours": 0.0,
    "peak_buffer_hours": 1.0,
    "significant_pulse_fraction": 0.5,
}


def _configuration(**overrides) -> TimeseriesSynthesisConfiguration:
    routes = {
        "donor": ("one_event_both_drivers", {"n_neighbors": 1}),
        "rainfall": ("single_multiplier", {}),
        "ntr": ("additive_offset", {}),
        "lag_measurement": ("instantaneous_peak", {}),
        "lag_truncation": ("no_truncation", {}),
        "tide": ("legacy_recent_years", {"recent_years": 1, "shift_window_hours": 0.0}),
        "window": ("configured_single_rule", WINDOW),
        "acceptance_policy": ("current_three_checks", POLICY),
    }
    routes.update(overrides.pop("routes", {}))
    decisions = tuple(
        TimeseriesSynthesisDecisionConfiguration(name, route, params) for name, (route, params) in routes.items()
    )
    return TimeseriesSynthesisConfiguration(
        decisions=decisions,
        lag_supply_methods=("donor_event_peak_lag", "rain_donor_event_peak_lag"),
        diagnostic_record=overrides.pop("diagnostic_record", False),
        vertical_datum="NAVD88",
        tidal_epoch="1983-2001",
    )


def _series(start: pd.Timestamp, values: list[float], unit: str) -> dict:
    return {"start": start.isoformat(), "step": "1h", "unit": unit, "values": values}


def _write_published(root: Path, *, tide_route: str = "legacy_recent_years") -> dict[str, Path]:
    root.mkdir(parents=True, exist_ok=True)
    index = pd.date_range(START, periods=STEPS, freq="1h")
    rain = np.zeros(STEPS)
    residual = 0.1 * np.sin(np.arange(STEPS) / 40.0)
    rain[EVENT_START : EVENT_START + EVENT_LENGTH] = [0, 0, 0, 4, 8, 12, 8, 4, 2, 2, 0, 0]
    residual[EVENT_START : EVENT_START + EVENT_LENGTH] += [0, 0, 0, 0.2, 0.5, 1.0, 2.0, 1.0, 0.5, 0.2, 0, 0]
    combined_depth = 10.0
    peak = float(residual[EVENT_START : EVENT_START + EVENT_LENGTH].max())
    index[EVENT_START + EVENT_LENGTH - 1]
    spans = {
        "rain-1": (index[EVENT_START], index[EVENT_START + EVENT_LENGTH - 1]),
        "surge-1": (index[EVENT_START], index[EVENT_START + EVENT_LENGTH - 1]),
        "combined-1": (index[EVENT_START], index[EVENT_START + EVENT_LENGTH - 1]),
    }
    events = (
        EventSetEvent(
            "rain-1",
            "rain",
            {"window_mean_2h": combined_depth, "surge_peak": peak},
            start=spans["rain-1"][0].isoformat(),
            end=spans["rain-1"][1].isoformat(),
        ),
        EventSetEvent(
            "surge-1",
            "surge",
            {"rain_window_mean_2h": combined_depth, "peak": peak},
            start=spans["surge-1"][0].isoformat(),
            end=spans["surge-1"][1].isoformat(),
        ),
        EventSetEvent(
            "combined-1",
            "combined",
            {"rain_window_mean_2h": combined_depth, "surge_peak": peak},
            start=spans["combined-1"][0].isoformat(),
            end=spans["combined-1"][1].isoformat(),
        ),
    )
    event_set_path = root / "event_set.json"
    write_event_set(event_set_path, EventSetDocument(events=events, record="record-1"))
    write_donor_index(root / "observed_donor_index.json", build_donor_index(event_set_path))
    (root / "observed_record.json").write_text(
        json.dumps(
            {
                "schema": {"name": OBSERVED_RECORD_SCHEMA_NAME, "version": OBSERVED_RECORD_SCHEMA_VERSION},
                "rain_series": _series(START, rain.tolist(), "mm/h"),
                "surge_series": _series(START, residual.tolist(), "ft"),
                "selected_events": {},
            }
        ),
        encoding="utf-8",
    )
    write_observed_tide(
        root / "observed_tide.json",
        SeriesDocument(
            START, HOUR, "ft", tuple(float(value) for value in np.sin(np.arange(STEPS) * 2 * np.pi / 12.42))
        ),
    )
    (root / "joint_model.json").write_text("{}\n", encoding="utf-8")
    pools = {
        "rain": CandidatePool(
            "rain",
            pd.DataFrame({"window_mean_2h": [combined_depth, combined_depth], "surge_peak": [peak, peak]}),
            2,
            0,
            0,
        ),
        "surge": CandidatePool(
            "surge",
            pd.DataFrame({"rain_window_mean_2h": [combined_depth, combined_depth], "peak": [peak, peak]}),
            2,
            0,
            0,
        ),
        "combined": CandidatePool(
            "combined",
            pd.DataFrame({"rain_window_mean_2h": [combined_depth, combined_depth], "surge_peak": [peak, peak]}),
            2,
            0,
            0,
        ),
    }
    write_candidate_pools(pools, root / "candidate_pools.json")
    write_slot_table(
        pd.DataFrame({"event_type": ["rain", "surge", "combined"], "year": [0, 0, 0], "event_number": [1, 1, 1]}),
        root / "event_slots.json",
    )
    return {
        name: root / name
        for name in (
            "joint_model.json",
            "event_slots.json",
            "candidate_pools.json",
            "observed_record.json",
            "observed_tide.json",
            "observed_donor_index.json",
            "event_set.json",
        )
    }


def test_from_published_files_every_slot_gets_an_event_of_its_type(tmp_path: Path) -> None:
    paths = _write_published(tmp_path)
    configuration = _configuration()
    keyring = seed_keyring(7, "timeseries_synthesis", {})
    run_inputs = build_run_inputs(paths, configuration, keyring)
    result = synthesize(run_inputs, configuration, keyring)
    assigned = result.statistics[result.statistics["candidate_outcome"] == "assigned"]
    assert sorted(assigned["emission_identity"]) == ["combined_0_1", "rain_0_1", "surge_0_1"]
    for key in assigned["emission_identity"]:
        assert f"{key}__rainfall" in result.series.data_vars
        assert f"{key}__storm_tide" in result.series.data_vars


def test_a_surge_mean_over_one_step_of_the_record_is_attained_as_the_peak(tmp_path: Path) -> None:
    paths = _write_published(tmp_path)
    document = json.loads(paths["event_set.json"].read_text(encoding="utf-8"))
    for event in document["events"]:
        statistics = event["statistics"]
        name, value = next((n, v) for n, v in statistics.items() if n.endswith("peak"))
        statistics[name.removesuffix("peak") + "trailing_mean_1h"] = value
    paths["event_set.json"].write_text(json.dumps(document), encoding="utf-8")
    write_donor_index(paths["observed_donor_index.json"], build_donor_index(paths["event_set.json"]))
    vectors = read_candidate_pools(paths["candidate_pools.json"])["surge"].vectors
    pool = CandidatePool("surge", vectors.rename(columns={"peak": "trailing_mean_1h"}), 2, 0, 0)
    write_candidate_pools({"surge": pool}, paths["candidate_pools.json"])
    configuration = _configuration()
    keyring = seed_keyring(7, "timeseries_synthesis", {})

    result = synthesize(build_run_inputs(paths, configuration, keyring), configuration, keyring)

    assigned = result.statistics[result.statistics["candidate_outcome"] == "assigned"]
    assert sorted(assigned["emission_identity"]) == ["surge_0_1"]


def test_a_tide_route_needing_the_separated_series_is_refused_by_name(tmp_path: Path) -> None:
    paths = _write_published(tmp_path)
    configuration = _configuration(routes={"tide": ("month_matched_any_year", {})})
    with pytest.raises(RunInputsError, match="separated residual and mean-sea-level"):
        build_run_inputs(paths, configuration, seed_keyring(7, "timeseries_synthesis", {}))


def test_a_type_that_models_no_surge_peak_is_refused_by_name(tmp_path: Path) -> None:
    paths = _write_published(tmp_path)
    pools = {
        "rain": CandidatePool("rain", pd.DataFrame({"window_mean_2h": [20.0], "trailing_mean_2h": [1.0]}), 1, 0, 0)
    }
    write_candidate_pools(pools, paths["candidate_pools.json"])
    with pytest.raises(RunInputsError, match="rain") as caught:
        build_run_inputs(paths, _configuration(), seed_keyring(7, "timeseries_synthesis", {}))
    assert "surge" in str(caught.value)


def test_a_run_without_a_lag_draw_reads_no_lag_support_input(tmp_path: Path) -> None:
    paths = _write_published(tmp_path)
    paths["lag_supports.json"] = tmp_path / "missing-lag-supports.json"
    run_inputs = build_run_inputs(paths, _configuration(), seed_keyring(7, "timeseries_synthesis", {}))
    assert len(run_inputs.stochastic) == 3


def test_a_shortfall_fails_the_row_naming_the_type(tmp_path: Path) -> None:
    paths = _write_published(tmp_path)
    pools = {"rain": CandidatePool("rain", pd.DataFrame({"window_mean_2h": [20.0], "surge_peak": [2.0]}), 1, 0, 0)}
    write_candidate_pools(pools, paths["candidate_pools.json"])
    write_slot_table(
        pd.DataFrame({"event_type": ["rain", "rain"], "year": [0, 1], "event_number": [1, 1]}),
        paths["event_slots.json"],
    )
    configuration = _configuration()
    keyring = seed_keyring(7, "timeseries_synthesis", {})
    run_inputs = build_run_inputs(paths, configuration, keyring)
    with pytest.raises(Exception, match="rain"):
        synthesize(run_inputs, configuration, keyring)


def _gate_reading(name: str, values, driver: str = RAIN) -> float:
    """What the gate reads for statistic `name`, over 24 hours unless it is the peak, of an hourly delivered series."""
    key = StatisticKey(name) if name == "peak" else StatisticKey(name, "24h")
    variable = "rainfall" if driver == RAIN else "raw_ntr"
    frame = pd.DataFrame({variable: values}, index=pd.timedelta_range("0h", periods=len(values), freq="1h"))
    return _recompute(key.segment, driver, driver, key, "legacy_components")(frame)


@pytest.mark.parametrize(
    ("values", "depth", "mean", "peak"),
    [
        pytest.param([1.0] * 12, 12.0, 0.5, 1.0, id="shorter-than-the-window"),
        pytest.param([1.0] * 60, 24.0, 1.0, 1.0, id="longer-than-the-window"),
        pytest.param([0.0] * 59 + [24.0], 24.0, 1.0, 24.0, id="all-rain-in-the-last-step"),
        pytest.param([24.0] + [0.0] * 59, 24.0, 1.0, 24.0, id="all-rain-in-the-first-step"),
    ],
)
def test_a_window_holds_every_step_of_the_storm_and_no_rain_outside_it(values, depth, mean, peak) -> None:
    assert _gate_reading("window_depth", values) == pytest.approx(depth)
    assert _gate_reading("window_mean", values) == pytest.approx(mean)
    assert _gate_reading("trailing_mean", values) == pytest.approx(mean)
    assert _gate_reading("peak", values) == pytest.approx(peak)
    series = pd.Series(values, index=pd.timedelta_range("0h", periods=len(values), freq="1h"))
    assert max_mean_rain_intensity(series, 24, step_hours=1.0) == pytest.approx(mean)


def test_a_surge_peak_in_the_last_step_is_read_and_surge_gets_no_added_steps() -> None:
    assert _gate_reading("peak", [1.0, 2.0, 3.0], SURGE) == 3.0
    assert np.isnan(_gate_reading("trailing_mean", [1.0, 2.0, 3.0], SURGE))


@pytest.mark.parametrize("name", [f"nrcs_24h_type_{kind}" for kind in ("i", "ia", "ii", "iii")])
def test_a_scaled_standard_storm_reaches_its_24_hour_mean_target(name) -> None:
    fractions = resample_pattern(shipped_pattern(name), 1.0)
    series = pd.DataFrame({"mm_per_hr": fractions}, index=pd.timedelta_range("0h", periods=len(fractions), freq="1h"))
    roles = RainRoles("depth", "mean_24h", 24.0)
    scaled = single_multiplier(series, 3.048, role="mean_24h", roles=roles)
    assert _gate_reading("trailing_mean", scaled["mm_per_hr"].to_numpy()) == pytest.approx(3.048)
