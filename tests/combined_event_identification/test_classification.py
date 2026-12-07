"""Tests of the thresholds an event reaches to be a surge, a rain or a compound event, and of the labels they give."""

from __future__ import annotations

import numpy as np
import pandas as pd
import pytest

from multidriver_swg.combined_event_identification import (
    EventThresholds,
    event_thresholds,
    label_event_types,
    label_events,
)

SURGE = pd.DataFrame({"surge_peak_ft": [3.5, 2.5, 4.0]})
RAIN = pd.DataFrame({"precip_depth_mm": [40.0, 55.0, 61.0]})


def test_the_thresholds_are_the_smallest_observed_peak_and_depth_even_when_one_is_missing():
    assert event_thresholds(SURGE, RAIN) == EventThresholds(2.5, 40.0)
    gapped = pd.DataFrame({"surge_peak_ft": [np.nan, 3.0, 2.8]})
    assert event_thresholds(gapped, RAIN).surge_peak_ft == 2.8


@pytest.mark.parametrize("table", [pd.DataFrame({"surge_peak_ft": []}), pd.DataFrame({"surge_peak_ft": [np.nan]})])
def test_observed_events_that_state_no_value_are_refused_naming_the_role(table):
    with pytest.raises(ValueError, match="surge"):
        event_thresholds(table, RAIN)


def test_a_missing_column_is_refused_naming_it():
    with pytest.raises(KeyError, match="precip_depth_mm"):
        event_thresholds(SURGE, pd.DataFrame({"depth": [1.0]}))


def test_a_value_equal_to_its_threshold_reaches_it_and_a_compound_event_reaches_both():
    thresholds = EventThresholds(surge_peak_ft=2.5, rain_depth_mm=40.0)
    events = pd.DataFrame(
        {
            "surge_peak_ft": [2.5, 2.4, 3.0, 1.0],
            "precip_depth_mm": [39.9, 40.0, 41.0, 10.0],
            "duration_hr": [1.0, 2.0, 3.0, 4.0],
        }
    )
    labelled = label_events(events, thresholds)
    assert labelled["surge_event"].tolist() == [True, False, True, False]
    assert labelled["rain_event"].tolist() == [False, True, True, False]
    assert labelled["compound_event"].tolist() == [False, False, True, False]
    assert "duration_hr" in labelled.columns


def test_a_missing_value_reaches_nothing_and_the_given_table_is_not_changed():
    thresholds = EventThresholds(2.5, 40.0)
    events = pd.DataFrame({"surge_peak_ft": [np.nan, 3.0], "precip_depth_mm": [50.0, np.nan]})
    before = events.copy()
    labelled = label_events(events, thresholds)
    assert labelled["surge_event"].tolist() == [False, True]
    assert labelled["rain_event"].tolist() == [True, False]
    assert labelled["compound_event"].tolist() == [False, False]
    pd.testing.assert_frame_equal(events, before)


def test_each_event_type_is_labelled_against_the_same_thresholds_in_the_order_given():
    thresholds = EventThresholds(2.5, 40.0)
    tables = {
        "b": pd.DataFrame({"surge_peak_ft": [3.0], "precip_depth_mm": [41.0]}),
        "a": pd.DataFrame({"surge_peak_ft": [1.0], "precip_depth_mm": [41.0]}),
    }
    labelled = label_event_types(tables, thresholds)
    assert list(labelled) == ["b", "a"]
    assert labelled["b"]["compound_event"].tolist() == [True]
    assert labelled["a"]["compound_event"].tolist() == [False]
