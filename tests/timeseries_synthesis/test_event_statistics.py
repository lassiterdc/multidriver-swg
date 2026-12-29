"""Tests of the two recomputation functions a published event series is reconciled against.

The expected values come from two independent sources: the statistics tables of the committed synthetic fixtures, which
are derived from their series, and a transcription of the legacy statistics cell's own lines
(`_old_code_to_refactor/_utils.py:1862-1868` and `1879-1881`), run on series that hold missing steps and on empty ones.
"""

from __future__ import annotations

import math

import numpy as np
import pandas as pd
import pytest

from multidriver_swg.boundary_condition_output.output_sisters import LEGACY_EVENT_TYPE
from multidriver_swg.timeseries_synthesis.event_statistics import event_peak_surge, event_rain_depth
from tests.correspondence.fixtures import load

SYSTEM = "boundary_condition_output"
STEP_HOURS = 5 / 60


def _legacy_rain_depth(s_rainfall_mm_per_hr_subset: pd.Series) -> float:
    """The legacy cell's `tot_precip`, lines 1862-1868, with the step read from the index as that cell reads it."""
    tot_precip = np.nan
    if len(s_rainfall_mm_per_hr_subset) > 0:
        tstep = pd.Series(s_rainfall_mm_per_hr_subset.index.diff()).mode().iloc[0]
        tstep_min = tstep / np.timedelta64(1, "h") * 60
        s_rainfall_mm_subset = s_rainfall_mm_per_hr_subset * (tstep_min / 60)
        tot_precip = s_rainfall_mm_subset.sum()
    return tot_precip


def _legacy_peak_surge(s_surge_subset: pd.Series) -> float:
    """The legacy cell's `peak_surge`, lines 1879-1881."""
    peak_surge = np.nan
    if len(s_surge_subset) > 0:
        peak_surge = s_surge_subset.max()
    return peak_surge


def _timed(values: list[float]) -> pd.Series:
    """A series of the given values on a five-minute index, the step `STEP_HOURS` states."""
    index = pd.date_range("2020-01-01", periods=len(values), freq="5min", name="date_time")
    return pd.Series(values, index=index, dtype=float)


def _cells(event_type: str):
    """The occupied cells of a fixture event type as (key, intensity series, surge series, summary row)."""
    label = LEGACY_EVENT_TYPE.get(event_type, event_type)  # the fixture data keeps the legacy event-type label
    series = load(SYSTEM, f"series_{event_type}")
    summaries = load(SYSTEM, f"summaries_{event_type}")
    for key, row in summaries.iterrows():
        _, year, event_id = key
        cell = series.sel(event_type=label, year=year, event_id=event_id)
        yield key, pd.Series(cell["mm_per_hr"].to_numpy()), pd.Series(cell["surge_ft"].to_numpy()), row


@pytest.mark.parametrize("event_type", ["rain", "surge"])
def test_fixture_events_reproduce_their_table_rows(event_type):
    """Each fixture event's depth and peak equal the table's columns, which the fixture derives from the same series."""
    cells = list(_cells(event_type))
    assert cells
    for key, intensity, surge, row in cells:
        assert event_rain_depth(intensity, STEP_HOURS) == pytest.approx(row["precip_depth_mm"], rel=1e-12), key
        assert event_peak_surge(surge) == row["surge_peak_ft"], key


def test_a_series_that_is_not_the_one_the_row_describes_disagrees():
    """The last combined fixture row states a depth accumulated from rounded steps; the recomputation does not repeat it."""
    *_, (_, intensity, surge, row) = _cells("combined")
    assert event_peak_surge(surge) == row["surge_peak_ft"]
    assert event_rain_depth(intensity, STEP_HOURS) != pytest.approx(row["precip_depth_mm"], rel=1e-9)


def test_depth_is_intensity_times_step_in_hours_summed():
    assert event_rain_depth(pd.Series([6.0, 12.0, 0.0, 30.0]), 0.5) == pytest.approx(24.0)


@pytest.mark.parametrize(
    "values",
    [
        [3.0, np.nan, 9.0, 12.0],
        [np.nan, 3.0, 9.0, np.nan],
        [np.nan, np.nan, np.nan],
        [0.0, 0.0, 0.0],
    ],
)
def test_depth_matches_the_legacy_cell_with_missing_steps(values):
    series = _timed(values)
    assert event_rain_depth(series, STEP_HOURS) == pytest.approx(_legacy_rain_depth(series))


def test_depth_of_an_all_missing_series_is_zero_not_missing():
    """The legacy cell's sum skips missing steps, so an event whose every step is missing has depth 0.0."""
    result = event_rain_depth(_timed([np.nan, np.nan, np.nan]), STEP_HOURS)
    assert result == 0.0


@pytest.mark.parametrize(
    "values",
    [
        [1.0, np.nan, 3.5, 2.0],
        [np.nan, -0.5, np.nan],
        [np.nan, np.nan],
        [2.25],
        [-1.0, -3.0],
    ],
)
def test_peak_matches_the_legacy_cell_with_missing_steps(values):
    series = _timed(values)
    expected = _legacy_peak_surge(series)
    result = event_peak_surge(series)
    if math.isnan(expected):
        assert math.isnan(result)
    else:
        assert result == expected


def test_a_series_with_no_steps_has_no_depth_and_no_peak():
    empty = pd.Series([], dtype=float)
    assert math.isnan(_legacy_rain_depth(empty)) and math.isnan(_legacy_peak_surge(empty))
    assert math.isnan(event_rain_depth(empty, STEP_HOURS))
    assert math.isnan(event_peak_surge(empty))
