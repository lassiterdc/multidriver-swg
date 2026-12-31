"""The old study's layout, made from a published run file and read from an archive folder, both written here.

Both are made from the same four hourly events. Every expected statistic is worked by hand from the events below.
"""

from __future__ import annotations

from pathlib import Path

import numpy as np
import pandas as pd
import pytest
import xarray as xr

from multidriver_swg.archive_form import ArchiveFormError, read_archive_form, run_in_archive_form
from multidriver_swg.boundary_condition_output.container import NetCDF4Container
from multidriver_swg.boundary_condition_output.event_layout import lay_out_events, occurrence_table
from multidriver_swg.boundary_condition_output.gate import publish as gate_publish
from multidriver_swg.boundary_condition_output.synthesis import publication_from_synthesis
from multidriver_swg.boundary_condition_output.writer import GateInputs
from multidriver_swg.event_occurrence_modelling.occurrence_record import OccurrenceRecord
from multidriver_swg.timeseries_synthesis.publisher import publish
from tests.boundary_condition_output.test_event_layout import (
    DATASET_ATTRIBUTES,
    TOLERANCES,
    UNITS,
    _event,
    _row,
    _sampled_forcing,
)

pytestmark = pytest.mark.state_check

OLD_COMBINED = "com" + "pound"
METRES_PER_FOOT = 0.3048
STATISTICS = (
    "precip_depth_mm",
    "surge_peak_m",
    "max_2hr_mean_mm_per_hr",
    "max_mean_1hrsurge_peak_after_2hrrain_peak_h",
)
# (event_type, year, number) -> rain in mm/h and non-tidal residual in feet, one value per hour.
EVENTS = {
    ("rain", 0, 1): ([0.0, 4.0, 2.0, 0.0], [0.0, 0.0, 0.0, 1.0]),
    ("rain", 0, 2): ([6.0, 0.0], [2.0, 1.0]),
    ("surge", 1, 1): ([0.0, 0.0, 0.0], [1.0, 3.0, 2.0]),
    ("combined", 0, 1): ([1.0, 1.0, 8.0, 0.0, 0.0], [5.0, 1.0, 1.0, 1.0, 1.0]),
}
TIDE_FT = 0.5
MEAN_SEA_LEVEL_FT = 0.25
# Depth in mm, peak in m, largest 2 h trailing mean in mm/h, surge-maximum hour less rain-maximum hour.
EXPECTED = {
    ("rain", 0, 1): (6.0, 1.0 * METRES_PER_FOOT, 3.0, 1.0),
    ("rain", 0, 2): (6.0, 2.0 * METRES_PER_FOOT, 6.0, 0.0),
    ("surge", 1, 1): (0.0, 3.0 * METRES_PER_FOOT, 0.0, 1.0),
    ("combined", 0, 1): (10.0, 5.0 * METRES_PER_FOOT, 4.5, -2.0),
}
# Year -> any, rain, surge, combined.
COUNTS = {0: (3, 2, 0, 1), 1: (1, 0, 1, 0)}


def _write_run(path: Path) -> Path:
    keys = {(kind, year, number): f"{kind}_{year}_{number}" for kind, year, number in EVENTS}
    events = [
        _event(keys[slot], _sampled_forcing(rain, [TIDE_FT] * len(rain), ntr, [MEAN_SEA_LEVEL_FT] * len(rain)))
        for slot, (rain, ntr) in EVENTS.items()
    ]
    rows = [_row(position, keys[slot], slot[0]) for position, slot in enumerate(EVENTS)]
    any_, rain, surge, combined = (list(column) for column in zip(*COUNTS.values(), strict=True))
    simulated = OccurrenceRecord(
        "simulated",
        pd.DataFrame({"rain": rain, "surge": surge, "combined": combined, "any": any_, "source_year": [0, 0]}).astype(
            {"source_year": "Int64"}
        ),
        2,
        observed_year_count=1,
    )
    observed = OccurrenceRecord(
        "observed",
        pd.DataFrame(
            {
                "rain": [1],
                "surge": [0],
                "combined": [0],
                "any": [1],
                "first_day": pd.to_datetime(["1999-01-01"]),
                "uncovered_days": [0],
                "uncovered_rainfall_days": [0],
                "uncovered_water_level_days": [0],
            }
        ),
        1,
        year_start="01-01",
        missing_day_limit=10,
    )
    publication = publication_from_synthesis(
        publish(events, rows, UNITS, dataset_attributes=DATASET_ATTRIBUTES),
        GateInputs(
            occurrence_record={"n_synthetic_years": 2},
            route_side="current",
            reconciliation_tolerances=TOLERANCES,
        ),
        tables={"occurrence": occurrence_table(observed, simulated)},
    )
    slots = pd.DataFrame(list(EVENTS), columns=["event_type", "year", "event_number"])
    gate_publish(lay_out_events(publication, slots), path, NetCDF4Container())
    return path


def _write_archive(outputs: Path) -> Path:
    counts_folder = outputs / "b6_simulating_from_copula"
    series_folder = outputs / "b7_storm_rescaling"
    counts_folder.mkdir(parents=True)
    series_folder.mkdir()
    old = {"combined": OLD_COMBINED}

    pd.DataFrame(
        [(year, *counts) for year, counts in COUNTS.items()],
        columns=["year", "any", "rain", "surge", OLD_COMBINED],
    ).to_csv(counts_folder / "simulated_event_counts_1000yrs.csv", index=False)

    pd.DataFrame(
        [(old.get(kind, kind), year, number, *values) for (kind, year, number), values in EXPECTED.items()],
        columns=["event_type", "year", "event_id", *STATISTICS],
    ).to_csv(series_folder / "combined_simulation_summaries.csv", index=False)

    frames = []
    for (kind, year, number), (rain, ntr) in EVENTS.items():
        surge = np.array(ntr) * METRES_PER_FOOT
        tide = np.full(len(rain), TIDE_FT * METRES_PER_FOOT)
        frames.append(
            pd.DataFrame(
                {
                    "event_type": old.get(kind, kind),
                    "year": year,
                    "event_id": number,
                    "timestep": pd.date_range("2025-08-31", periods=len(rain), freq="h"),
                    "waterlevel_m": tide + surge + MEAN_SEA_LEVEL_FT * METRES_PER_FOOT,
                    "surge_m": surge,
                    "tide_m": tide,
                    "mm_per_hr": rain,
                }
            )
        )
    long = pd.concat(frames).set_index(["event_type", "year", "event_id", "timestep"])
    long.to_xarray().to_netcdf(series_folder / "combined_simulation_time_series.nc", engine="netcdf4")
    return outputs


def test_a_run_file_and_an_archive_of_the_same_events_give_equal_values(tmp_path: Path) -> None:
    run = run_in_archive_form(_write_run(tmp_path / "boundary_conditions.nc"), STATISTICS)
    archive = read_archive_form(_write_archive(tmp_path / "outputs"), STATISTICS)

    pd.testing.assert_frame_equal(run.counts, archive.counts)
    pd.testing.assert_frame_equal(run.summaries, archive.summaries)
    xr.testing.assert_allclose(run.series, archive.series, rtol=1e-12, atol=0.0)

    for side in (run, archive):
        assert side.counts.to_dict("index") == {
            year: dict(zip(("any", "rain", "surge", "combined"), counts, strict=True))
            for year, counts in COUNTS.items()
        }
        assert set(side.summaries.index) == set(EXPECTED)
        for event, values in EXPECTED.items():
            np.testing.assert_allclose(side.summaries.loc[event].to_numpy(), values, rtol=1e-12)
        assert side.series["surge_m"].dims == ("event_type", "year", "event_id", "timestep")
        two_hours = side.series["mm_per_hr"].sel(event_type="rain", year=0, event_id=2)
        assert two_hours.to_numpy()[:2].tolist() == [6.0, 0.0]
        assert np.isnan(two_hours.to_numpy()[2:]).all()


@pytest.mark.parametrize("convert", [run_in_archive_form, read_archive_form])
def test_a_statistic_name_the_converter_cannot_read_is_named(tmp_path: Path, convert) -> None:
    with pytest.raises(ArchiveFormError, match="max_gauge_depth_mm"):
        convert(tmp_path, ["precip_depth_mm", "max_gauge_depth_mm"])


def test_a_run_file_without_simulated_counts_is_named_with_the_column(tmp_path: Path) -> None:
    path = _write_run(tmp_path / "boundary_conditions.nc")
    with xr.open_dataset(path, group="tables/occurrence", engine="netcdf4") as opened:
        table = opened.load()
    records = table["record"].to_numpy().astype(object)
    records[:] = "observed"
    table["record"] = (table["record"].dims, records)
    stripped = tmp_path / "observed_only.nc"
    table.to_netcdf(stripped, group="tables/occurrence", engine="netcdf4")

    with pytest.raises(ArchiveFormError, match=r"observed_only\.nc.*column 'record'"):
        run_in_archive_form(stripped, STATISTICS)


def test_an_archive_file_without_a_requested_column_is_named_with_the_column(tmp_path: Path) -> None:
    outputs = _write_archive(tmp_path / "outputs")
    with pytest.raises(ArchiveFormError, match=r"combined_simulation_summaries\.csv.*'max_4hr_mean_mm_per_hr'"):
        read_archive_form(outputs, ["precip_depth_mm", "max_4hr_mean_mm_per_hr"])
