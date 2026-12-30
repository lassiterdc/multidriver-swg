"""Unit conversion and the registry dtype cast refuse what would move a value or invent precision."""

from __future__ import annotations

import numpy as np
import pytest
import xarray as xr

from multidriver_swg.boundary_condition_output.units import (
    DtypeRefusal,
    feet_to_metres_current,
    feet_to_metres_pre_refactor,
    to_published_units,
)

FACTOR = 0.3048
PRE_REFACTOR_FEET_PER_METRE = 3.28084


def _dataset(water_level_dtype: str = "float64") -> xr.Dataset:
    return xr.Dataset(
        {
            "water_level": ("timestep", np.array([1.0, 2.5, -3.25], dtype=water_level_dtype), {"units": "ft"}),
            "surge": ("timestep", np.array([0.5, 1.5, 2.0]), {"units": "ft"}),
            "tide": ("timestep", np.array([0.1, 0.2, 0.3]), {"units": "ft"}),
            "rain": ("timestep", np.array([0.0, 4.0, 8.0]), {"units": "mm h-1"}),
        },
        coords={"year": ("timestep", np.array([0, 0, 1], dtype="int32"))},
    )


def test_water_level_surge_and_tide_are_converted_to_metres_and_record_their_source():
    source = _dataset()
    published = to_published_units(source, feet_to_metres_current)
    for name in ("water_level", "surge", "tide"):
        np.testing.assert_array_equal(published[name].values, source[name].values * FACTOR)
        assert published[name].attrs["units"] == "m"
        assert published[name].attrs["source_units"] == "ft"
        assert published[name].attrs["source_units_factor"] == FACTOR


def test_rainfall_is_not_converted():
    published = to_published_units(_dataset(), feet_to_metres_current)
    np.testing.assert_array_equal(published["rain"].values, [0.0, 4.0, 8.0])
    assert published["rain"].attrs == {"units": "mm h-1"}


def test_a_float32_water_level_is_refused_naming_the_variable_and_both_dtypes():
    with pytest.raises(DtypeRefusal, match=r"water_level.*float32.*float64"):
        to_published_units(_dataset("float32"), feet_to_metres_current)


def test_a_float32_variable_that_is_not_converted_is_refused_too():
    source = _dataset().assign(rain=("timestep", np.array([0.0, 4.0, 8.0], dtype="float32")))
    with pytest.raises(DtypeRefusal, match=r"rain.*float32.*float64"):
        to_published_units(source, feet_to_metres_current)


def test_a_float64_variable_that_is_not_converted_passes_byte_identical():
    source = _dataset()
    published = to_published_units(source, feet_to_metres_current)
    assert published["rain"].values.tobytes() == source["rain"].values.tobytes()
    assert published["rain"].dtype == np.dtype("float64")


def test_an_integer_coordinate_is_widened_to_int64_when_every_value_round_trips():
    published = to_published_units(_dataset(), feet_to_metres_current)
    assert published["year"].dtype == np.dtype("int64")
    np.testing.assert_array_equal(published["year"].values, [0, 0, 1])


def test_an_integer_count_is_widened_to_int64():
    source = _dataset().assign(event_count=("timestep", np.array([1, 2, 3], dtype="int16")))
    assert to_published_units(source, feet_to_metres_current)["event_count"].dtype == np.dtype("int64")


def test_an_integer_physical_variable_is_widened_to_float64_when_values_round_trip():
    source = _dataset().assign(rain=("timestep", np.array([0, 4, 8], dtype="int32"), {"units": "mm h-1"}))
    published = to_published_units(source, feet_to_metres_current)
    assert published["rain"].dtype == np.dtype("float64")
    np.testing.assert_array_equal(published["rain"].values, [0.0, 4.0, 8.0])


def test_an_integer_that_float64_cannot_hold_is_refused():
    source = _dataset().assign(rain=("timestep", np.array([0, 4, 2**53 + 1], dtype="int64"), {"units": "mm h-1"}))
    with pytest.raises(DtypeRefusal, match="changes at least one value"):
        to_published_units(source, feet_to_metres_current)


def test_a_fractional_float_cannot_become_an_integer_count():
    source = _dataset().assign(event_count=("timestep", np.array([1.0, 2.5, 3.0])))
    with pytest.raises(DtypeRefusal, match=r"event_count.*float64.*int64"):
        to_published_units(source, feet_to_metres_current)


def test_a_missing_value_cannot_become_an_integer_count():
    source = _dataset().assign(event_count=("timestep", np.array([1.0, np.nan, 3.0])))
    with pytest.raises(DtypeRefusal, match="event_count"):
        to_published_units(source, feet_to_metres_current)


def test_a_missing_value_in_a_float64_variable_passes():
    source = _dataset().assign(rain=("timestep", np.array([0.0, np.nan, 8.0]), {"units": "mm h-1"}))
    assert np.isnan(to_published_units(source, feet_to_metres_current)["rain"].values[1])


def test_a_second_conversion_is_refused_not_applied_twice():
    once = to_published_units(_dataset(), feet_to_metres_current)
    with pytest.raises(ValueError, match="already carries source_units"):
        to_published_units(once, feet_to_metres_current)


def test_a_converted_variable_without_units_is_refused():
    source = _dataset()
    source["surge"].attrs.clear()
    with pytest.raises(ValueError, match="no units attribute"):
        to_published_units(source, feet_to_metres_current)


def test_the_input_dataset_is_not_changed():
    source = _dataset()
    to_published_units(source, feet_to_metres_current)
    assert source["water_level"].attrs == {"units": "ft"}
    assert source["year"].dtype == np.dtype("int32")
    np.testing.assert_array_equal(source["water_level"].values, [1.0, 2.5, -3.25])


def test_the_pre_refactor_side_divides_by_the_rounded_feet_per_metre_and_records_that_factor():
    source = _dataset()
    published = to_published_units(source, feet_to_metres_pre_refactor)
    for name in ("water_level", "surge", "tide"):
        np.testing.assert_array_equal(published[name].values, source[name].values / PRE_REFACTOR_FEET_PER_METRE)
        assert published[name].attrs["units"] == "m"
        assert published[name].attrs["source_units"] == "ft"
        assert published[name].attrs["source_units_factor"] == 1 / PRE_REFACTOR_FEET_PER_METRE
        assert isinstance(published[name].attrs["source_units_factor"], float)


def test_the_two_routes_publish_the_same_structure_and_differ_only_in_converted_values():
    source = _dataset()
    current = to_published_units(source, feet_to_metres_current)
    legacy = to_published_units(source, feet_to_metres_pre_refactor)
    assert set(current.variables) == set(legacy.variables)
    for name in current.variables:
        assert current[name].dims == legacy[name].dims
        assert current[name].dtype == legacy[name].dtype
        assert set(current[name].attrs) == set(legacy[name].attrs)
    np.testing.assert_array_equal(current["rain"].values, legacy["rain"].values)
    assert not np.array_equal(current["surge"].values, legacy["surge"].values)
    np.testing.assert_allclose(current["surge"].values, legacy["surge"].values, rtol=1e-6)


def test_the_pre_refactor_side_keeps_the_double_conversion_refusal():
    once = to_published_units(_dataset(), feet_to_metres_pre_refactor)
    with pytest.raises(ValueError, match="already carries source_units"):
        to_published_units(once, feet_to_metres_pre_refactor)


def test_the_mean_sea_level_term_is_converted_once_like_the_water_level_variables():
    source = xr.Dataset(
        {
            "mean_sea_level_term": ("timestep", np.array([0.5, 1.0], dtype="float64"), {"units": "ft"}),
        }
    )
    published = to_published_units(source, feet_to_metres_current)
    np.testing.assert_array_equal(
        published["mean_sea_level_term"].values, source["mean_sea_level_term"].values * FACTOR
    )
    assert published["mean_sea_level_term"].attrs["units"] == "m"
    assert published["mean_sea_level_term"].attrs["source_units"] == "ft"
    assert published["mean_sea_level_term"].attrs["source_units_factor"] == FACTOR


def test_the_event_number_key_is_published_as_int64():
    source = xr.Dataset(
        {"rain": (("event", "timestep"), np.zeros((2, 3)), {"units": "mm h-1"})},
        coords={"event_number": ("event", np.array([1, 2], dtype="int32"))},
    )
    published = to_published_units(source, feet_to_metres_current)
    assert published["event_number"].dtype == np.dtype("int64")
    np.testing.assert_array_equal(published["event_number"].values, [1, 2])
