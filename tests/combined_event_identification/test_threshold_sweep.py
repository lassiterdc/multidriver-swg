"""Tests of the threshold sweep: every count is the count a direct run of the selection makes at that threshold.

The series are invented hourly records short enough to read by hand. A direct run here reads its own configuration from a
mapping stating the threshold, so it does not share the sweep's way of replacing one.
"""

from __future__ import annotations

import json
from typing import Any

import pytest

from multidriver_swg import dispatch
from multidriver_swg.combined_event_identification import (
    RAIN_METHODS,
    SURGE_METHODS,
    EventDefinitionConfiguration,
    read_configuration,
)
from multidriver_swg.combined_event_identification.pairing import COMBINATION_RULES
from multidriver_swg.combined_event_identification.rain_selection import select_rain_events
from multidriver_swg.combined_event_identification.source_documents import PreSelectionDocument
from multidriver_swg.combined_event_identification.surge_selection import select_surge_events
from multidriver_swg.combined_event_identification.threshold_sweep import (
    compose_threshold_sweep,
    write_threshold_sweep,
)
from tests.combined_event_identification.test_configuration import COMMENSURABILITY_ROUTES, COMMENSURABILITY_TABLE
from tests.combined_event_identification.test_rules import (
    DAYS,
    _calendar_days,
    _document,
    _rain_values,
    _surge_values,
)

CURRENT = dispatch.SideSelection()
LEGACY = dispatch.SideSelection(default_side="pre_refactor")

RAIN_IN_FORCE = 4.5
SURGE_IN_FORCE = 2.4


def _method_table(method: str, table: dict[str, Any]) -> dict[str, Any]:
    return {
        "separation": "6h",
        "inactive_level": 0.0,
        "long_event": {"treatment": "none"},
        "missing_step": "inactive",
        "method": method,
        "methods": {method: table},
    }


def _configuration(
    *,
    rain: tuple[str, dict[str, Any]] | None = None,
    surge: tuple[str, dict[str, Any]] | None = None,
    **tables: Any,
) -> EventDefinitionConfiguration:
    document = {
        "rain": _method_table(*(rain or ("single_duration", {"threshold_duration": "6h", "threshold": RAIN_IN_FORCE}))),
        "surge": _method_table(*(surge or ("peak_threshold", {"threshold": SURGE_IN_FORCE}))),
        "combination": {"rule": "time_step_overlap"},
        "commensurability": COMMENSURABILITY_TABLE,
        **tables,
    }
    return read_configuration(
        document,
        rain_methods=RAIN_METHODS,
        surge_methods=SURGE_METHODS,
        combination_rules=COMBINATION_RULES,
        **COMMENSURABILITY_ROUTES,
    )


def _pre_selection() -> PreSelectionDocument:
    """Two rain sources, the second shifted and lacking its ninth day, and one surge source."""
    gapped = _rain_values(shift=3)
    gapped[8 * 24 : 9 * 24] = [None] * 24
    return PreSelectionDocument(
        rain={"radar": _document(_rain_values(), "mm/hr"), "gauge_rain": _document(gapped, "mm/hr")},
        surge={"gauge": _document(_surge_values(), "ft")},
        covered_day_calendar=_calendar_days(),
        rainfall_day_calendar=_calendar_days(),
        water_level_day_calendar=_calendar_days(),
    )


YEARS = {"radar": DAYS / 365.25, "gauge_rain": (DAYS - 1) / 365.25, "gauge": DAYS / 365.25}


def _direct_count(variable: str, source: str, threshold: float, side: dispatch.SideSelection) -> int:
    document = getattr(_pre_selection(), variable)[source]
    series = document.to_series()
    if variable == "rain":
        stated = _configuration(rain=("single_duration", {"threshold_duration": "6h", "threshold": threshold}))
        return len(select_rain_events(series, stated, source, side).result.events)
    # The legacy surge selection returns nothing to count, and raises, for a level the record never reaches.
    if series.max() < threshold:
        return 0
    stated = _configuration(surge=("peak_threshold", {"threshold": threshold}))
    return len(select_surge_events(series, stated, source, side).result.events)


@pytest.mark.parametrize("side", [CURRENT, LEGACY], ids=["current", "pre_refactor"])
def test_each_count_is_a_direct_run_at_every_candidate_and_at_the_threshold_in_force(side):
    # The legacy rain loop ends only on a burst under its threshold, so no rain candidate lies below every burst.
    configuration = _configuration(threshold_sweep={"rain": [9.0, 4.4, 100.0], "surge": [3.5, 1.0, 2.8]})

    record = compose_threshold_sweep(_pre_selection(), configuration, side)

    assert {variable: list(sources) for variable, sources in record.items()} == {
        "rain": ["radar", "gauge_rain"],
        "surge": ["gauge"],
    }
    expected = {"rain": [4.4, RAIN_IN_FORCE, 9.0, 100.0], "surge": [1.0, SURGE_IN_FORCE, 2.8, 3.5]}
    for variable, sources in record.items():
        for source, entries in sources.items():
            assert [entry["threshold"] for entry in entries] == expected[variable]
            for entry in entries:
                assert entry["events"] == _direct_count(variable, source, entry["threshold"], side), (source, entry)
                assert entry["events_per_year"] == pytest.approx(entry["events"] / YEARS[source])
    surge_counts = [entry["events"] for entry in record["surge"]["gauge"]]
    assert surge_counts[-1] == 0 < surge_counts[0]


def test_with_no_table_the_legacy_values_are_counted_beside_the_threshold_in_force():
    record = compose_threshold_sweep(_pre_selection(), _configuration(), CURRENT)

    assert [entry["threshold"] for entry in record["rain"]["radar"]] == [RAIN_IN_FORCE, 40.0, 45.0, 50.0, 55.0, 60.0]
    assert [entry["threshold"] for entry in record["surge"]["gauge"]] == [2.2, SURGE_IN_FORCE, 2.525, 2.85, 3.175, 3.5]


def test_a_threshold_in_force_that_is_also_a_candidate_is_listed_once():
    configuration = _configuration(threshold_sweep={"rain": [RAIN_IN_FORCE], "surge": [SURGE_IN_FORCE]})

    record = compose_threshold_sweep(_pre_selection(), configuration, CURRENT)

    assert [entry["threshold"] for entry in record["rain"]["radar"]] == [RAIN_IN_FORCE]
    assert [entry["threshold"] for entry in record["surge"]["gauge"]] == [SURGE_IN_FORCE]


def test_the_run_exclusions_change_no_count_and_a_listed_event_absent_at_another_threshold_is_not_refused():
    selection = select_rain_events(_pre_selection().rain["radar"].to_series(), _configuration(), "radar", CURRENT)
    listed = selection.result.events[0][0]
    tables: dict[str, Any] = {"threshold_sweep": {"rain": [100.0], "surge": [SURGE_IN_FORCE]}}

    excluding = compose_threshold_sweep(
        _pre_selection(), _configuration(exclusions={"events": [listed], "percent_missing": 0.0}, **tables), CURRENT
    )

    assert excluding == compose_threshold_sweep(_pre_selection(), _configuration(**tables), CURRENT)


@pytest.mark.parametrize(
    ("changes", "side", "left_out"),
    [
        ({"surge": ("annual_rate", {"events_per_year": 40.0})}, CURRENT, "surge"),
        ({"rain": ("single_duration", {"threshold_duration": "6h", "target_events_per_year": 40.0})}, LEGACY, "rain"),
        (
            {
                "rain": (
                    "multi_duration_return_period",
                    {
                        "durations": ["1h", "6h"],
                        "return_period": 2.0,
                        "candidate_floor": 1.0,
                        "threshold_sources": {"trailing_mean@1h": "fitted", "trailing_mean@6h": "fitted"},
                    },
                )
            },
            CURRENT,
            "rain",
        ),
    ],
    ids=["annual_rate", "target_count", "return_period"],
)
def test_a_variable_whose_method_states_no_threshold_is_left_out(changes, side, left_out):
    record = compose_threshold_sweep(_pre_selection(), _configuration(**changes), side)

    assert set(record) == {"rain", "surge"} - {left_out}


def test_the_record_is_written_as_the_document_it_was_composed_as_and_a_nan_is_refused(tmp_path):
    record = compose_threshold_sweep(_pre_selection(), _configuration(), CURRENT)
    path = tmp_path / "threshold_sweep.json"

    write_threshold_sweep(path, record)

    assert json.loads(path.read_text(encoding="utf-8")) == record
    with pytest.raises(ValueError):
        write_threshold_sweep(path, {"rain": {"radar": [{"threshold": 1.0, "events_per_year": float("nan")}]}})


@pytest.mark.parametrize("above_limit", [(0, 1), (198, 199)], ids=["opens_above", "ends_above"])
def test_a_surge_candidate_the_legacy_selection_cannot_count_does_not_stop_the_sweep(above_limit):
    """A record that opens or ends above the legacy 2.0 ft event limit has no boundary for an event there.

    At 2.2 ft, a candidate with no table stated, the legacy loop reaches that stretch and raises `IndexError`. At the
    threshold in force, 2.4 ft, it stops before it, so the run itself selects and only the sweep fails.
    """
    values = [0.0] * 200
    for hour in above_limit:
        values[hour] = 2.3
    values[100] = 3.0
    pre_selection = PreSelectionDocument(
        rain={"radar": _document(_rain_values(), "mm/hr")},
        surge={"gauge": _document(values, "ft")},
        covered_day_calendar=_calendar_days(),
        rainfall_day_calendar=_calendar_days(),
        water_level_day_calendar=_calendar_days(),
    )
    series = pre_selection.surge["gauge"].to_series()
    in_force = select_surge_events(series, _configuration(), "gauge", LEGACY).result.events

    record = compose_threshold_sweep(pre_selection, _configuration(), LEGACY)

    counted = {entry["threshold"]: entry["events"] for entry in record["surge"]["gauge"]}
    assert counted[SURGE_IN_FORCE] == len(in_force) == 1
    assert 2.2 not in counted
