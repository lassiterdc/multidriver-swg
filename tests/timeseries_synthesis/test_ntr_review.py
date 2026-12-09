"""Probes of the NTR routes: inputs a route must refuse by name and behaviour not pinned elsewhere.

A refusal is an `NtrError` that names the field it refuses, so a caller can tell a bad donor from a bad target; a
bare `ValueError`, `TypeError` or `OverflowError` from numpy or the standard library names nothing.
"""

from __future__ import annotations

import numpy as np
import pandas as pd
import pytest

from multidriver_swg.timeseries_synthesis.ntr import (
    NTR_TARGET_NOT_ATTAINED_UNSCALED,
    NtrDonorInapplicable,
    NtrError,
    additive_offset,
    donor_applicable,
    peak_ratio,
    rescale,
)


def _not_numeric_donors():
    return {
        "text": "abc",
        "list_of_text": ["a", "b"],
        "mapping": {"a": 1.0},
        "generator": (value for value in [1.0, 2.0]),
        "text_array": np.array(["a", "b"]),
        "text_series": pd.Series(["a", "b"]),
        "timestamp_series": pd.Series(pd.to_datetime(["2020-01-01", "2020-01-02"])),
    }


NOT_NUMERIC = list(_not_numeric_donors())


@pytest.mark.parametrize("name", NOT_NUMERIC)
def test_peak_ratio_refuses_a_donor_that_is_not_numeric_naming_the_donor_field(name):
    with pytest.raises(NtrError) as caught:
        peak_ratio(_not_numeric_donors()[name], 1.0, "refuse")
    assert caught.value.field == "donor"


@pytest.mark.parametrize("name", NOT_NUMERIC)
def test_additive_offset_refuses_a_donor_that_is_not_numeric_naming_the_donor_field(name):
    with pytest.raises(NtrError) as caught:
        additive_offset(_not_numeric_donors()[name], 1.0)
    assert caught.value.field == "donor"


@pytest.mark.parametrize("route", ["peak_ratio", "additive_offset"])
@pytest.mark.parametrize("name", ["text", "list_of_text", "mapping", "text_series"])
def test_donor_applicable_refuses_a_donor_that_is_not_numeric_naming_the_donor_field(route, name):
    with pytest.raises(NtrError) as caught:
        donor_applicable(route, _not_numeric_donors()[name])
    assert caught.value.field == "donor"


@pytest.mark.parametrize("name", ["text", "list_of_text", "mapping", "text_series"])
def test_rescale_refuses_a_donor_that_is_not_numeric_naming_the_donor_field(name):
    with pytest.raises(NtrError) as caught:
        rescale("peak_ratio", _not_numeric_donors()[name], 1.0, {"nonpositive_target_handling": "refuse"})
    assert caught.value.field == "donor"


@pytest.mark.parametrize("target", [10**400, -(10**400)])
def test_peak_ratio_refuses_a_target_too_large_to_be_a_float_naming_the_target_field(target):
    with pytest.raises(NtrError) as caught:
        peak_ratio([0.1, 0.5], target, "apply_unscaled")
    assert caught.value.field == "target_peak"


@pytest.mark.parametrize("target", [10**400, -(10**400)])
def test_additive_offset_refuses_a_target_too_large_to_be_a_float_naming_the_target_field(target):
    with pytest.raises(NtrError) as caught:
        additive_offset([0.1, 0.5], target)
    assert caught.value.field == "target_peak"


def test_peak_ratio_scales_an_integer_donor_to_a_float_series_peaking_at_the_target():
    result = peak_ratio(np.array([1, 2, 3]), 4.5, "refuse")
    assert not isinstance(result, NtrDonorInapplicable)
    np.testing.assert_allclose(np.asarray(result.series), [1.5, 3.0, 4.5])
    assert result.donor_peak == 3.0
    assert result.target_peak == 4.5


def test_apply_unscaled_keeps_a_pandas_donor_index_and_the_marker_and_does_not_alias_it():
    donor = pd.Series([0.1, 0.5], index=[7, 9])
    result = peak_ratio(donor, -1.0, "apply_unscaled")
    assert result.marker == NTR_TARGET_NOT_ATTAINED_UNSCALED
    assert list(result.series.index) == [7, 9]
    result.series.iloc[0] = 99.0
    assert donor.iloc[0] == 0.1
