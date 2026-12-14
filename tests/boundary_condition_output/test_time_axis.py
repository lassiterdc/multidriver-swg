"""The timestep axis encode_time writes decodes to the source datetimes on the 2025-08-31 epoch."""

from __future__ import annotations

from typing import TYPE_CHECKING

import netCDF4
import numpy as np
import pandas as pd
import pytest
import xarray as xr

from multidriver_swg.boundary_condition_output.time_axis import encode_time

if TYPE_CHECKING:
    from pathlib import Path


def _dataset(times: pd.DatetimeIndex) -> xr.Dataset:
    return xr.Dataset(
        {"rain": ("timestep", np.arange(len(times), dtype="float64"))},
        coords={"timestep": times.values},
    )


@pytest.mark.parametrize(
    ("times", "unit"),
    [
        (pd.date_range("2031-06-14 03:00", periods=6, freq="5min"), "minutes"),
        (pd.date_range("2031-06-14 03:00", periods=6, freq="h"), "hours"),
        (pd.date_range("2031-06-14 03:00:10", periods=6, freq="10s"), "seconds"),
    ],
)
def test_the_axis_decodes_to_the_source_datetimes_in_the_coarsest_exact_unit(
    times: pd.DatetimeIndex, unit: str, tmp_path: Path
):
    source = _dataset(times)
    path = tmp_path / "t.nc"
    encode_time(source).to_netcdf(path, engine="netcdf4", format="NETCDF4")
    with xr.open_dataset(path, engine="netcdf4") as opened:
        decoded = opened.load()
    with netCDF4.Dataset(path) as raw:
        variable = raw.variables["timestep"]
        assert variable.dtype == np.int64
        units, reference = variable.units.split(" since ")
        assert units == unit
        assert pd.Timestamp(reference) == pd.Timestamp("2025-08-31T00:00:00")
        assert variable.calendar == "proleptic_gregorian"
        assert "arbitrary" in variable.comment
    np.testing.assert_array_equal(decoded["timestep"].values, source["timestep"].values)


def test_the_year_coordinate_carries_units_one():
    dataset = _dataset(pd.date_range("2031-06-14", periods=3, freq="h")).assign_coords(
        year=("year", np.arange(2, dtype="int64"))
    )
    assert encode_time(dataset)["year"].attrs["units"] == "1"


def test_encode_time_does_not_change_its_input():
    source = _dataset(pd.date_range("2031-06-14", periods=3, freq="h"))
    encode_time(source)
    assert source["timestep"].encoding == {}
    assert "comment" not in source["timestep"].attrs


def test_an_offset_finer_than_one_second_is_refused():
    times = pd.DatetimeIndex(["2031-06-14 00:00:00", "2031-06-14 00:00:00.5"])
    with pytest.raises(ValueError, match="finer than one second"):
        encode_time(_dataset(times))


def test_a_missing_datetime_is_refused():
    times = pd.DatetimeIndex(["2031-06-14 00:00:00", pd.NaT])
    with pytest.raises(ValueError, match="missing"):
        encode_time(_dataset(times))
