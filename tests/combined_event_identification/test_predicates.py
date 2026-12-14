"""Tests of the simulated-type pair: the legacy thresholds and labels, and the typing by the resolved criteria.

The pre-refactor side is checked on tables of simulated events with the observed tables its thresholds are read from. The
current side is checked on the same kind of table read through column maps, and `simulated_typing` on bare statistic
vectors, so a case reads as the numbers it states.
"""

from __future__ import annotations

import inspect
import itertools
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

from multidriver_swg import dispatch, divergence_ledger, pairs
from multidriver_swg.combined_event_identification import (
    AllOf,
    AnyOf,
    EventThresholds,
    EventType,
    StatisticKey,
    TypingBasis,
    event_thresholds,
    event_type,
    label_events,
    legacy_simulated_type,
    simulated_type,
    simulated_typing,
)
from multidriver_swg.combined_event_identification.criterion import Pair

PAIR = "combined-event-identification.simulated-type"
PEAK = StatisticKey("peak")
DEPTH_1H = StatisticKey("window_depth", "1h")
DEPTH_4H = StatisticKey("window_depth", "4h")
PACKAGE = Path(pairs.__file__).resolve().parent / "combined_event_identification"

SURGE = pd.DataFrame({"surge_peak_ft": [3.5, 2.5, 4.0]})
RAIN = pd.DataFrame({"precip_depth_mm": [40.0, 55.0, 61.0]})


def _pair(key: StatisticKey, threshold: float) -> Pair:
    """One threshold test over `key`."""
    return Pair(key, threshold, "configured")


RAIN_CRITERION = AnyOf((_pair(DEPTH_1H, 10.0), _pair(DEPTH_4H, 20.0)))
SURGE_CRITERION = _pair(PEAK, 3.0)


# --- the pre-refactor side: thresholds and labels from the observed events -------------------------------------------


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


def test_a_value_equal_to_its_threshold_reaches_it_and_an_event_reaching_both_is_combined():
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
    assert labelled["compound_event"].tolist() == [False, False, True, False]  # legacy column name (G1Q1)
    assert "duration_hr" in labelled.columns


def test_a_missing_value_reaches_nothing_and_the_given_table_is_not_changed():
    thresholds = EventThresholds(2.5, 40.0)
    events = pd.DataFrame({"surge_peak_ft": [np.nan, 3.0], "precip_depth_mm": [50.0, np.nan]})
    before = events.copy()
    labelled = label_events(events, thresholds)
    assert labelled["surge_event"].tolist() == [False, True]
    assert labelled["rain_event"].tolist() == [True, False]
    assert labelled["compound_event"].tolist() == [False, False]  # legacy column name (G1Q1)
    pd.testing.assert_frame_equal(events, before)


def test_the_pre_refactor_side_labels_by_the_thresholds_the_basis_tables_state():
    basis = TypingBasis(observed_surge_events=SURGE, observed_rain_events=RAIN)
    events = pd.DataFrame({"surge_peak_ft": [3.0, 1.0], "precip_depth_mm": [41.0, 41.0]})
    labelled = legacy_simulated_type(events, basis)
    assert labelled["compound_event"].tolist() == [True, False]  # legacy column name (G1Q1)
    assert labelled["rain_event"].tolist() == [True, True]
    assert list(labelled.columns[-3:]) == ["rain_event", "surge_event", "compound_event"]  # legacy column name (G1Q1)
    assert "rain_event" not in events.columns


def test_the_pre_refactor_side_refuses_a_basis_without_the_observed_tables_naming_the_missing_one():
    events = pd.DataFrame({"surge_peak_ft": [3.0], "precip_depth_mm": [41.0]})
    with pytest.raises(ValueError, match="observed surge events"):
        legacy_simulated_type(events, TypingBasis(observed_rain_events=RAIN))
    with pytest.raises(ValueError, match="observed rain events"):
        legacy_simulated_type(events, TypingBasis(observed_surge_events=SURGE))


# --- the current side: typing by the resolved criteria ---------------------------------------------------------------


def test_a_vector_pair_is_typed_rain_surge_combined_or_none_by_which_criteria_it_reaches():
    rain_hit = {DEPTH_1H: 12.0, DEPTH_4H: 5.0}
    rain_miss = {DEPTH_1H: 1.0, DEPTH_4H: 5.0}
    surge_hit = {PEAK: 3.5}
    surge_miss = {PEAK: 2.0}
    expected = {
        (True, False): EventType.RAIN,
        (False, True): EventType.SURGE,
        (True, True): EventType.COMBINED,
        (False, False): None,
    }
    for (rain_reached, surge_reached), label in expected.items():
        typing = simulated_typing(
            rain_hit if rain_reached else rain_miss,
            surge_hit if surge_reached else surge_miss,
            rain_criterion=RAIN_CRITERION,
            surge_criterion=SURGE_CRITERION,
        )
        assert typing.label is label
        assert typing.rain.selected is rain_reached
        assert typing.surge.selected is surge_reached


def test_an_undefined_rain_pair_is_reported_unevaluated_while_a_reached_pair_still_types_the_event():
    typing = simulated_typing(
        {DEPTH_1H: 12.0, DEPTH_4H: None},
        {PEAK: 1.0},
        rain_criterion=RAIN_CRITERION,
        surge_criterion=SURGE_CRITERION,
    )
    assert typing.label is EventType.RAIN
    assert typing.rain.unevaluated == (_pair(DEPTH_4H, 20.0),)
    assert typing.surge.unevaluated == ()


def test_with_both_rain_pairs_evaluated_the_unevaluated_set_is_empty():
    typing = simulated_typing(
        {DEPTH_1H: 12.0, DEPTH_4H: 3.0},
        {PEAK: 1.0},
        rain_criterion=RAIN_CRITERION,
        surge_criterion=SURGE_CRITERION,
    )
    assert typing.rain.unevaluated == ()
    assert typing.label is EventType.RAIN


def test_simulated_typing_takes_no_observed_event_table_and_every_argument_is_a_vector_or_a_criterion():
    parameters = inspect.signature(simulated_typing).parameters
    assert list(parameters) == ["rain_vector", "surge_vector", "rain_criterion", "surge_criterion"]
    assert not any("observed" in name or "events" in name for name in parameters)


@pytest.mark.parametrize(("rain_reached", "surge_reached"), list(itertools.product([False, True], repeat=2)))
def test_an_observed_event_and_a_simulated_event_with_the_same_flags_receive_the_same_label(
    rain_reached, surge_reached
):
    """The typing reads the flags through the one mapping the observed labelling reads, so the two agree."""
    typing = simulated_typing(
        {DEPTH_1H: 12.0 if rain_reached else 1.0, DEPTH_4H: 0.0},
        {PEAK: 3.5 if surge_reached else 0.5},
        rain_criterion=RAIN_CRITERION,
        surge_criterion=SURGE_CRITERION,
    )
    assert typing.label is event_type(rain_reached, surge_reached)


def _simulated_events() -> pd.DataFrame:
    """Four simulated events: a rain one, a surge one, a combined one and one reaching neither criterion."""
    return pd.DataFrame(
        {
            "rain_1h": [12.0, 1.0, 15.0, 1.0],
            "rain_4h": [5.0, 5.0, np.nan, 5.0],
            "surge_peak": [1.0, 3.5, 4.0, 1.0],
            "other": [10, 11, 12, 13],
        },
        index=[7, 8, 9, 10],
    )


BASIS = TypingBasis(
    rain_criterion=RAIN_CRITERION,
    surge_criterion=SURGE_CRITERION,
    rain_columns={"rain_1h": DEPTH_1H, "rain_4h": DEPTH_4H},
    surge_columns={"surge_peak": PEAK},
)


def test_the_current_side_types_each_event_by_its_two_vectors_and_keeps_the_events_unchanged():
    events = _simulated_events()
    before = events.copy()
    typed = simulated_type(events, BASIS)
    assert typed["event_type"].tolist() == ["rain", "surge", "combined", None]
    assert typed["rain_event"].tolist() == [True, False, True, False]
    assert typed["surge_event"].tolist() == [False, True, True, False]
    assert typed["combined_event"].tolist() == [False, False, True, False]
    assert list(typed.index) == [7, 8, 9, 10]
    assert typed["other"].tolist() == [10, 11, 12, 13]
    pd.testing.assert_frame_equal(events, before)


def test_the_current_side_derives_no_threshold_from_the_events_it_types():
    """A table whose every value is below the criterion stays untyped whatever the table's own smallest values are."""
    events = pd.DataFrame({"rain_1h": [0.5, 0.6], "rain_4h": [0.1, 0.2], "surge_peak": [0.5, 0.9]})
    typed = simulated_type(events, BASIS)
    assert typed["event_type"].tolist() == [None, None]
    assert typed["rain_event"].tolist() == [False, False]


def test_a_missing_value_is_a_statistic_the_record_does_not_state_and_not_a_failed_comparison():
    events = pd.DataFrame({"rain_1h": [np.nan], "rain_4h": [25.0], "surge_peak": [np.nan]})
    typed = simulated_type(events, BASIS)
    assert typed["event_type"].tolist() == ["rain"]
    assert typed["surge_event"].tolist() == [False]


def test_the_current_side_names_a_missing_column_and_a_missing_criterion():
    with pytest.raises(KeyError, match="rain_4h"):
        simulated_type(_simulated_events().drop(columns="rain_4h"), BASIS)
    with pytest.raises(ValueError, match="rain criterion"):
        simulated_type(_simulated_events(), TypingBasis(surge_criterion=SURGE_CRITERION))
    with pytest.raises(ValueError, match="surge criterion"):
        simulated_type(_simulated_events(), TypingBasis(rain_criterion=RAIN_CRITERION))


def test_an_all_of_criterion_over_an_undefined_pair_selects_nothing():
    criterion = AllOf((_pair(DEPTH_1H, 10.0), _pair(DEPTH_4H, 20.0)))
    events = pd.DataFrame({"rain_1h": [30.0], "rain_4h": [np.nan], "surge_peak": [1.0]})
    basis = TypingBasis(
        rain_criterion=criterion,
        surge_criterion=SURGE_CRITERION,
        rain_columns={"rain_1h": DEPTH_1H, "rain_4h": DEPTH_4H},
        surge_columns={"surge_peak": PEAK},
    )
    assert simulated_type(events, basis)["event_type"].tolist() == [None]


# --- the pair and the end of classification.py ------------------------------------------------------------------------


def test_each_side_is_registered_under_the_one_pair_identifier():
    assert dispatch.function_for(PAIR, dispatch.SideSelection(default_side="pre_refactor")) is legacy_simulated_type
    assert dispatch.function_for(PAIR, dispatch.SideSelection(default_side="current")) is simulated_type
    assert list(inspect.signature(legacy_simulated_type).parameters) == list(
        inspect.signature(simulated_type).parameters
    )


def test_the_ledger_entry_states_the_departure_from_thresholds_read_off_the_observed_events():
    (entry,) = [pair for pair in divergence_ledger.load().pairs if pair["id"] == PAIR]
    assert entry["diverges"] is True
    assert "smallest" in entry["changed"]
    assert "criteri" in entry["changed"]
    assert entry["why"].strip()
    assert entry["judged_correct_when"].strip()


def test_classification_is_no_module_of_the_package_and_no_source_names_it_as_one():
    assert not (PACKAGE / "classification.py").exists()
    root = PACKAGE.parents[2]
    needles = ("combined_event_identification import classification", "combined_event_identification.classification")
    named = [
        path.relative_to(root).as_posix()
        for tree in ("src", "tests", "openwiki")
        for path in (root / tree).rglob("*")
        if path.suffix in {".py", ".md"}
        and path.name not in {Path(__file__).name, "test_predicates_review.py"}
        and any(needle in path.read_text(encoding="utf-8") for needle in needles)
    ]
    assert named == []
