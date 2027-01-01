"""A threshold at which the pre-refactor rain selection cannot produce a count is left out for that source."""

from __future__ import annotations

import datetime

import pandas as pd
import pytest

from multidriver_swg import dispatch
from multidriver_swg.combined_event_identification import (
    RAIN_METHODS,
    SURGE_METHODS,
    EventDefinitionConfiguration,
    read_configuration,
)
from multidriver_swg.combined_event_identification.pairing import COMBINATION_RULES
from multidriver_swg.combined_event_identification.source_documents import PreSelectionDocument, SeriesDocument
from multidriver_swg.combined_event_identification.threshold_sweep import compose_threshold_sweep
from tests.combined_event_identification.test_configuration import COMMENSURABILITY_ROUTES, COMMENSURABILITY_TABLE

LEGACY = dispatch.SideSelection(default_side="pre_refactor")


def _configuration(rain_candidates: list[float], duration: str = "1h") -> EventDefinitionConfiguration:
    variable = {
        "separation": "6h",
        "inactive_level": 0.0,
        "long_event": {"treatment": "none"},
        "missing_step": "inactive",
    }
    document = {
        "rain": {
            **variable,
            "method": "single_duration",
            "methods": {"single_duration": {"threshold_duration": duration, "threshold": 45.0}},
        },
        "surge": {**variable, "method": "peak_threshold", "methods": {"peak_threshold": {"threshold": 2.4}}},
        "combination": {"rule": "time_step_overlap"},
        "commensurability": COMMENSURABILITY_TABLE,
        "threshold_sweep": {"rain": rain_candidates},
    }
    return read_configuration(
        document,
        rain_methods=RAIN_METHODS,
        surge_methods=SURGE_METHODS,
        combination_rules=COMBINATION_RULES,
        **COMMENSURABILITY_ROUTES,
    )


def _series(pulses: dict[int, float], unit: str, hours: int = 200) -> SeriesDocument:
    values = [0.0] * hours
    for hour, value in pulses.items():
        values[hour] = value
    return SeriesDocument(start=pd.Timestamp("2001-01-01"), step=pd.Timedelta("1h"), unit=unit, values=tuple(values))


def _pre_selection(rain: dict[str, dict[int, float]], hours: int = 200) -> PreSelectionDocument:
    days = (datetime.date(2001, 1, 1),)
    return PreSelectionDocument(
        rain={source: _series(pulses, "mm/hr", hours) for source, pulses in rain.items()},
        surge={"gauge": _series({100: 3.0}, "ft")},
        covered_day_calendar=days,
        rainfall_day_calendar=days,
        water_level_day_calendar=days,
    )


def test_a_source_with_no_rain_below_a_threshold_has_no_entry_at_it():
    pre_selection = _pre_selection({"bursts_only": {50: 50.0}, "with_drizzle": {50: 50.0, 150: 1.0}})

    record = compose_threshold_sweep(pre_selection, _configuration([-1.0, 0.0, 40.0, 60.0]), LEGACY)

    counted = {
        source: [(entry["threshold"], entry["events"]) for entry in entries]
        for source, entries in record["rain"].items()
    }
    # At 60 the one burst is itself below the threshold, so the loop ends on it and counts it.
    assert counted == {"bursts_only": [(60.0, 1)], "with_drizzle": [(40.0, 2), (45.0, 2), (60.0, 1)]}
    assert [entry["threshold"] for entry in record["surge"]["gauge"]] == [2.2, 2.4, 2.525, 2.85, 3.175, 3.5]


def test_a_record_that_opens_with_the_burst_the_loop_ends_on_has_no_entry_at_that_threshold():
    # The opening burst of 40 is under 45 and 60, so the loop ends on it, and it finds no start for it although
    # drizzle follows. At 30 the loop would never finish on it.
    rain = {"opens_wet": {0: 40.0, 150: 1.0}}

    assert _rain_counts(rain, [30.0, 60.0]) == []


def test_another_error_of_the_legacy_selection_is_raised():
    # A record shorter than the threshold duration holds no window for the legacy selection to read.
    pre_selection = _pre_selection({"short": {0: 50.0}}, hours=50)

    with pytest.raises(ValueError, match="empty sequence"):
        compose_threshold_sweep(pre_selection, _configuration([60.0], duration="96h"), LEGACY)


def _rain_counts(rain: dict[str, dict[int, float]], candidates: list[float]) -> list[tuple[float, int]]:
    record = compose_threshold_sweep(_pre_selection(rain), _configuration(candidates), LEGACY)
    (entries,) = record["rain"].values()
    return [(entry["threshold"], entry["events"]) for entry in entries]


def test_a_record_that_opens_wet_is_counted_only_above_its_opening_burst():
    # The legacy loop never finishes on the opening burst of 50 at a threshold of 50 or less. At 60 it ends on the
    # burst of 55 before it looks for the opening one.
    rain = {"opens_wet": {0: 50.0, 100: 55.0, 150: 1.0}}

    assert _rain_counts(rain, [40.0, 50.0, 60.0]) == [(60.0, 1)]


def test_an_opening_burst_reached_only_after_larger_ones_are_removed_is_left_out():
    # At 40 and 45 the loop removes the burst of 70 and then 55, and would then never finish on the opening 50.
    rain = {"opens_wet": {0: 50.0, 70: 70.0, 100: 55.0, 150: 1.0}}

    assert _rain_counts(rain, [40.0, 60.0, 80.0]) == [(60.0, 2), (80.0, 1)]
