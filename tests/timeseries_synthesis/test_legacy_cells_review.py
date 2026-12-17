"""Further tests of the two legacy units of the time-series synthesis: what each does on the inputs it must act on or refuse, and the records that name them."""

from __future__ import annotations

import numpy as np
import pandas as pd
import pytest
import xarray as xr

from multidriver_swg import divergence_ledger
from multidriver_swg.pairs import registered_pairs
from multidriver_swg.timeseries_synthesis import legacy_cells
from multidriver_swg.timeseries_synthesis.legacy_cells import (
    EventTypeFinalised,
    legacy_fill_and_extend,
    legacy_finalising_cell,
)

FILL_PAIR = "timeseries-synthesis.fill_and_extend"
FINALISING_PAIR = "timeseries-synthesis.finalising_cell"
SITE_771 = "_b7_generate_time_series_from_event_stats.py:381-890"
HOUR = pd.Timedelta(hours=1)
OBSERVED_START = pd.Timestamp("2021-03-01 00:00")
OBSERVED_SURGE = (0.0, 0.3, 0.9, 2.0, 1.1, 0.4, 0.1, 0.0, 0.0, 0.0)


def _observed() -> xr.Dataset:
    index = pd.date_range(OBSERVED_START, periods=len(OBSERVED_SURGE), freq="1h", name="date_time")
    return xr.Dataset({"surge_ft": ("date_time", np.asarray(OBSERVED_SURGE))}, coords={"date_time": index})


def _hours(count: int) -> pd.TimedeltaIndex:
    return pd.to_timedelta(np.arange(count), unit="h")


def _row(simulated_peak: float, observed_peak: float) -> pd.Series:
    return pd.Series({"surge_peak_ft": simulated_peak, "obs_surge_peak_ft": observed_peak})


def test_missing_rainfall_is_zero_and_a_complete_surge_is_returned_as_given():
    rain = pd.DataFrame({"mm_per_hr": [np.nan, 4.0, np.nan]}, index=_hours(3))
    surge = pd.Series([0.1, 0.8, 0.2], index=_hours(3), name="surge_ft")
    filled_surge, filled_rain, start, end = legacy_fill_and_extend(
        rain, surge, _observed(), obs_start_hardcode=OBSERVED_START
    )
    assert list(filled_rain["mm_per_hr"]) == [0.0, 4.0, 0.0]
    pd.testing.assert_series_equal(filled_surge, surge)
    assert filled_surge is not surge
    assert start == OBSERVED_START
    assert end == OBSERVED_START + 2 * HOUR
    assert rain["mm_per_hr"].isna().sum() == 2, "the input rainfall is not changed"


def test_a_surge_with_a_gap_is_replaced_by_the_observed_surge_shifted_to_the_simulated_peak():
    rain = pd.DataFrame({"mm_per_hr": [1.0] * 5}, index=_hours(5))
    surge = pd.Series([np.nan, 0.8, 1.4, 2.5, np.nan], index=_hours(5), name="surge_ft")
    filled, _, start, end = legacy_fill_and_extend(
        rain, surge, _observed(), row_surge_event=_row(2.5, 2.0), obs_start_hardcode=OBSERVED_START
    )
    assert list(filled.index) == list(surge.index)
    assert filled.name == "surge_ft"
    assert np.allclose(filled.to_numpy(), np.asarray(OBSERVED_SURGE[:5]) + 0.5)
    assert (start, end) == (OBSERVED_START, OBSERVED_START + 4 * HOUR)


def test_the_span_starts_at_the_previous_start_moved_back_by_the_gap_before_the_first_surge_step():
    rain = pd.DataFrame({"mm_per_hr": [1.0] * 4}, index=_hours(4))
    previous = OBSERVED_START + 3 * HOUR
    complete = pd.Series([0.0, 0.1, 0.2, 0.1], index=_hours(4), name="surge_ft")
    _, _, start, _ = legacy_fill_and_extend(rain, complete, _observed(), prev_obs_start=previous)
    assert start == previous, "a surge that starts at the first step needs no earlier record"
    late = pd.Series([np.nan, np.nan, 3.0, 2.1], index=_hours(4), name="surge_ft")
    _, _, start, end = legacy_fill_and_extend(
        rain, late, _observed(), prev_obs_start=previous, row_surge_event=_row(3.0, 2.0)
    )
    assert start == previous - 2 * HOUR
    assert end == start + 3 * HOUR


def test_a_call_that_gives_no_start_is_refused():
    rain = pd.DataFrame({"mm_per_hr": [1.0, 1.0]}, index=_hours(2))
    surge = pd.Series([0.0, 0.1], index=_hours(2), name="surge_ft")
    with pytest.raises(UnboundLocalError):
        legacy_fill_and_extend(rain, surge, _observed())


def test_a_simulated_surge_that_disagrees_with_the_observed_record_over_its_own_steps_stops_the_run():
    rain = pd.DataFrame({"mm_per_hr": [1.0] * 5}, index=_hours(5))
    surge = pd.Series([np.nan, 0.3, 5.0, 2.0, np.nan], index=_hours(5), name="surge_ft")
    with pytest.raises(SystemExit, match="does not align with the surge dataset"):
        legacy_fill_and_extend(
            rain, surge, _observed(), row_surge_event=_row(2.0, 2.0), obs_start_hardcode=OBSERVED_START
        )


def test_each_unit_is_the_pre_refactor_side_of_its_own_pair():
    pairs = registered_pairs()
    assert pairs[FILL_PAIR]["pre_refactor"] is legacy_fill_and_extend
    assert pairs[FINALISING_PAIR]["pre_refactor"] is legacy_finalising_cell
    assert set(legacy_cells.__all__) == {
        "EventTypeFinalised",
        "FinalisingStore",
        "legacy_fill_and_extend",
        "legacy_finalising_cell",
    }


class _RecordingStore:
    """A store that holds fixed rescaling summaries and records what the cell reads and writes."""

    def __init__(self, summaries: pd.DataFrame):
        self.summaries = summaries
        self.calls: list[str] = []

    def rescaled_summaries(self, event_type_key):
        self.calls.append("summaries")
        return self.summaries.copy()

    def read_series(self, event_type_key, sim_event_id):
        self.calls.append("series")
        raise AssertionError("no series is read before the events to finalise are known")

    def write_summaries(self, event_type_key, summaries):
        self.calls.append("write_summaries")

    def write_series(self, event_type_key, series):
        self.calls.append("write_series")


def _unused(*args, **kwargs):
    raise AssertionError("the cell calls no helper before it has the events to finalise")


def _cell_inputs(summaries: pd.DataFrame, per_year: list[int], skip=()):
    return {
        "event_summaries": {"rain_events": pd.DataFrame()},
        "simulations": {"rain_events": pd.DataFrame()},
        "modelled_statistics": lambda key: ["precip_depth_mm", "max_4hr_mean_mm_per_hr"],
        "event_counts": pd.DataFrame(
            {"rain_events": per_year}, index=pd.Index(range(1, len(per_year) + 1), name="year")
        ),
        "observed_record": _observed(),
        "store": _RecordingStore(summaries),
        "fill_and_extend": _unused,
        "random_tide": _unused,
        "buffer_frame": _unused,
        "event_statistics": _unused,
        "skip": list(skip),
        "arbirary_start_date": pd.Timestamp("2021-01-01"),
        "t_window_h_to_shift_tidal_tseries": 2,
        "timeseries_buffer_around_peaks_h": 3,
        "timeseries_buffer_before_first_rain_h": 2,
        "compound_event_time_window_multiplier": 1.5,
        "max_strm_len": pd.Timedelta(48, "hours"),
        "surge_threshold_to_determine_event_limits": 2.0,
        "rtol": 0.01,
        "atol": 0.1,
    }


def _rescaled() -> pd.DataFrame:
    index = pd.MultiIndex.from_tuples([(1, 1), (2, 1)], names=["sim_event_id", "rescaling_attempt"])
    return pd.DataFrame(
        {
            "rain_rescaling_problems": [None, None],
            "surge_rescaling_problems": [None, None],
            "precip_depth_mm": [10.0, 12.0],
            "surge_peak_ft": [1.0, 1.5],
        },
        index=index,
    )


def test_an_event_type_in_the_skip_list_is_neither_read_nor_written_and_returns_nothing():
    inputs = _cell_inputs(_rescaled(), [1, 1], skip=["rain_events"])
    assert legacy_finalising_cell(**inputs) == []
    assert inputs["store"].calls == []


def test_fewer_valid_rainfall_events_than_the_counts_ask_for_stops_the_run_before_any_series_is_read():
    summaries = _rescaled()
    summaries["rain_rescaling_problems"] = [None, "no convergence"]
    inputs = _cell_inputs(summaries, [1, 1])
    with pytest.raises(SystemExit, match="VALID RAINFALL EVENTS"):
        legacy_finalising_cell(**inputs)
    assert inputs["store"].calls == ["summaries"]


def test_a_missing_valid_surge_event_stops_the_run():
    summaries = _rescaled()
    summaries["surge_rescaling_problems"] = ["no convergence", None]
    inputs = _cell_inputs(summaries, [1, 1])
    with pytest.raises(SystemExit, match="VALID SURGE EVENTS"):
        legacy_finalising_cell(**inputs)


def test_the_finalised_record_holds_the_event_type_and_both_tables_and_cannot_be_changed():
    frame = pd.DataFrame({"a": [1]})
    record = EventTypeFinalised("rain_events", frame, frame)
    assert (record.event_type_key, record.summaries is frame, record.series is frame) == ("rain_events", True, True)
    with pytest.raises(AttributeError):
        record.event_type_key = "other"  # type: ignore[misc]


def test_the_licensed_departure_at_site_771_states_the_current_side_and_is_the_only_one_for_the_unit():
    ledger = divergence_ledger.load()
    entries = [entry for entry in ledger.departures if entry["unit"] == SITE_771]
    assert len(entries) == 1
    entry = entries[0]
    assert entry["site"] == 771
    assert entry["new_code"].strip().lower() != "not yet written"
    for needed in ("peak surge", "rain depth", "rain intensity", "target", "tolerances", "recomputed"):
        assert needed in entry["new_code"], needed
    assert entry["fingerprint"]["callable"] == "tests.registrations.timeseries_synthesis:finalising_cell_function"
    assert divergence_ledger.validate(ledger) == []
