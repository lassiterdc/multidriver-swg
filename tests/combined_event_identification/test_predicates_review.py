"""Contracts of the simulated-type pair that the unit tests do not pin: observed and simulated typing read one rule,
an event that reaches no criterion carries no type, the legacy side is the old threshold rule and nothing else, and
`classification` is gone from the package surface.
"""

from __future__ import annotations

import importlib
import random

import numpy as np
import pandas as pd
import pytest

import multidriver_swg.combined_event_identification as package
from multidriver_swg.combined_event_identification import (
    AllOf,
    AnyOf,
    StatisticKey,
    TypingBasis,
    legacy_simulated_type,
    pairing,
    predicates,
    simulated_type,
)
from multidriver_swg.combined_event_identification.criterion import Pair, evaluate

PEAK = StatisticKey("peak")
DEPTH_1H = StatisticKey("window_depth", "1h")
DEPTH_4H = StatisticKey("window_depth", "4h")
RAIN_CRITERION = AnyOf((Pair(DEPTH_1H, 10.0, "configured"), Pair(DEPTH_4H, 20.0, "configured")))
SURGE_CRITERION = Pair(PEAK, 3.0, "configured")
RAIN_COLUMNS = {"rain_1h": DEPTH_1H, "rain_4h": DEPTH_4H}
SURGE_COLUMNS = {"surge_peak": PEAK}
BASIS = TypingBasis(
    rain_criterion=RAIN_CRITERION,
    surge_criterion=SURGE_CRITERION,
    rain_columns=RAIN_COLUMNS,
    surge_columns=SURGE_COLUMNS,
)


def _random_events(seed: int, count: int) -> pd.DataFrame:
    """Events whose statistics straddle both criteria, with some values missing."""
    rng = random.Random(seed)

    def value(low: float, high: float) -> float:
        return float("nan") if rng.random() < 0.2 else rng.uniform(low, high)

    return pd.DataFrame(
        {
            "rain_1h": [value(0, 20) for _ in range(count)],
            "rain_4h": [value(0, 40) for _ in range(count)],
            "surge_peak": [value(0, 6) for _ in range(count)],
        }
    )


def _vector(row: pd.Series, columns: dict[str, StatisticKey]) -> dict[StatisticKey, float | None]:
    """The statistic vector one table row states for one variable."""
    return {key: (None if pd.isna(row[column]) else float(row[column])) for column, key in columns.items()}


@pytest.mark.parametrize("seed", range(5))
def test_the_typed_table_states_each_events_criterion_verdicts_and_the_precedence_stated_in_words(seed):
    """Each row's flags are the criteria's own verdicts and the label follows combined, then surge, then rain."""
    events = _random_events(seed, 60)
    typed = simulated_type(events, BASIS)
    for position in range(len(events)):
        row = events.iloc[position]
        rain = evaluate(RAIN_CRITERION, _vector(row, RAIN_COLUMNS)).selected
        surge = evaluate(SURGE_CRITERION, _vector(row, SURGE_COLUMNS)).selected
        expected = "combined" if rain and surge else "surge" if surge else "rain" if rain else None
        assert typed["rain_event"].iloc[position] == rain
        assert typed["surge_event"].iloc[position] == surge
        assert typed["event_type"].iloc[position] == expected


@pytest.mark.parametrize("seed", range(5))
def test_an_event_reaching_neither_criterion_carries_no_type_and_every_type_has_a_criterion_behind_it(seed):
    """No event is typed without a criterion selecting it, so a typed row always meets a threshold."""
    typed = simulated_type(_random_events(seed, 80), BASIS)
    untyped = typed["event_type"].isna()
    assert untyped.tolist() == (~(typed["rain_event"] | typed["surge_event"])).tolist()
    assert (typed.loc[~untyped, ["rain_event", "surge_event"]].any(axis=1)).all()
    assert (typed["combined_event"] == (typed["rain_event"] & typed["surge_event"])).all()
    assert (typed.loc[typed["combined_event"], "event_type"] == "combined").all()


def test_the_observed_side_predicate_the_module_publishes_is_the_one_in_pairing():
    assert predicates.event_type is pairing.event_type
    assert package.event_type is pairing.event_type


def test_a_criterion_statistic_the_column_map_does_not_state_is_refused_and_not_read_as_undefined():
    """A criterion pair with no column behind it can never be evaluated, so every event would silently miss it."""
    unmapped = TypingBasis(
        rain_criterion=RAIN_CRITERION,
        surge_criterion=SURGE_CRITERION,
        rain_columns={"rain_1h": DEPTH_1H},
        surge_columns=SURGE_COLUMNS,
    )
    events = pd.DataFrame({"rain_1h": [1.0], "rain_4h": [99.0], "surge_peak": [1.0]})
    with pytest.raises((KeyError, ValueError), match="4h"):
        simulated_type(events, unmapped)


def test_a_table_with_repeated_index_labels_is_typed_row_by_row_and_keeps_its_index():
    events = pd.DataFrame(
        {"rain_1h": [12.0, 1.0, 12.0], "rain_4h": [0.0, 0.0, 0.0], "surge_peak": [1.0, 4.0, 4.0]}, index=[5, 5, 6]
    )
    typed = simulated_type(events, BASIS)
    assert typed["event_type"].tolist() == ["rain", "surge", "combined"]
    assert typed.index.tolist() == [5, 5, 6]


def test_an_empty_table_is_typed_without_inventing_a_row_and_keeps_boolean_flags():
    typed = simulated_type(_random_events(0, 3).iloc[0:0], BASIS)
    assert len(typed) == 0
    assert typed["rain_event"].dtype == bool
    assert typed["surge_event"].dtype == bool
    assert typed["combined_event"].dtype == bool


def test_the_legacy_side_labels_by_the_smallest_observed_values_and_matches_an_independent_reading():
    rng = np.random.default_rng(7)
    surge_events = pd.DataFrame({"surge_peak_ft": np.where(rng.random(12) < 0.2, np.nan, rng.uniform(2, 5, 12))})
    rain_events = pd.DataFrame({"precip_depth_mm": np.where(rng.random(12) < 0.2, np.nan, rng.uniform(20, 60, 12))})
    events = pd.DataFrame(
        {
            "surge_peak_ft": np.where(rng.random(200) < 0.1, np.nan, rng.uniform(0, 6, 200)),
            "precip_depth_mm": np.where(rng.random(200) < 0.1, np.nan, rng.uniform(0, 80, 200)),
            "kept": np.arange(200),
        }
    )
    surge_before, rain_before, events_before = surge_events.copy(), rain_events.copy(), events.copy()
    labelled = legacy_simulated_type(
        events, TypingBasis(observed_surge_events=surge_events, observed_rain_events=rain_events)
    )
    surge_floor = np.nanmin(surge_events["surge_peak_ft"].to_numpy())
    rain_floor = np.nanmin(rain_events["precip_depth_mm"].to_numpy())
    surge = np.nan_to_num(events["surge_peak_ft"].to_numpy(), nan=-np.inf) >= surge_floor
    rain = np.nan_to_num(events["precip_depth_mm"].to_numpy(), nan=-np.inf) >= rain_floor
    assert labelled["surge_event"].tolist() == surge.tolist()
    assert labelled["rain_event"].tolist() == rain.tolist()
    assert labelled["compound_event"].tolist() == (surge & rain).tolist()  # legacy column name (G1Q1)
    assert labelled["kept"].tolist() == events["kept"].tolist()
    pd.testing.assert_frame_equal(surge_events, surge_before)
    pd.testing.assert_frame_equal(rain_events, rain_before)
    pd.testing.assert_frame_equal(events, events_before)


def test_the_two_sides_keep_their_own_label_columns():
    """The legacy column names stay on the pre-refactor side and the current side says `combined` and states a type."""
    assert predicates.LABEL_COLUMNS == ("rain_event", "surge_event", "compound_event")  # legacy column name (G1Q1)
    assert predicates.CURRENT_LABEL_COLUMNS == ("rain_event", "surge_event", "combined_event", "event_type")
    typed = simulated_type(_random_events(1, 5), BASIS)
    assert "compound_event" not in typed.columns  # legacy column name (G1Q1)
    legacy = legacy_simulated_type(
        pd.DataFrame({"surge_peak_ft": [3.0], "precip_depth_mm": [50.0]}),
        TypingBasis(
            observed_surge_events=pd.DataFrame({"surge_peak_ft": [2.0]}),
            observed_rain_events=pd.DataFrame({"precip_depth_mm": [40.0]}),
        ),
    )
    assert "combined_event" not in legacy.columns
    assert "event_type" not in legacy.columns


def test_the_package_surface_holds_no_classification_name_and_every_public_name_resolves():
    with pytest.raises(ModuleNotFoundError):
        importlib.import_module("multidriver_swg.combined_event_identification.classification")
    assert not hasattr(package, "classification")
    assert not hasattr(package, "label_event_types")
    assert [name for name in package.__all__ if not hasattr(package, name)] == []
    assert [name for name in predicates.__all__ if not hasattr(predicates, name)] == []
    assert len(set(package.__all__)) == len(package.__all__)


def test_an_all_of_criterion_reads_the_same_way_on_a_table_row_as_on_a_vector():
    criterion = AllOf((Pair(DEPTH_1H, 10.0, "configured"), Pair(DEPTH_4H, 20.0, "configured")))
    basis = TypingBasis(
        rain_criterion=criterion,
        surge_criterion=SURGE_CRITERION,
        rain_columns=RAIN_COLUMNS,
        surge_columns=SURGE_COLUMNS,
    )
    events = pd.DataFrame({"rain_1h": [10.0, 10.0], "rain_4h": [20.0, 19.9], "surge_peak": [0.0, 0.0]})
    assert simulated_type(events, basis)["event_type"].tolist() == ["rain", None]
