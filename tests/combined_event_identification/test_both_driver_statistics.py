"""Check the event set's two-driver statistics and the published statistic name and unit readers."""

from __future__ import annotations

import dataclasses

import pandas as pd
import pytest

from multidriver_swg import dispatch
from multidriver_swg.combined_event_identification import rules
from multidriver_swg.combined_event_identification.configuration import RAIN, SURGE, ConfigurationError
from multidriver_swg.combined_event_identification.independence import Event
from multidriver_swg.combined_event_identification.source_documents import SelectedEntry
from multidriver_swg.combined_event_identification.statistics import (
    WINDOW_DEPTH,
    StatisticKey,
    event_statistics,
    parse_published_statistic,
    statistic_unit,
)
from tests.combined_event_identification import test_rules as fixture

HOUR = pd.Timedelta(hours=1)


def _event_set():
    """A per-source-selected event set holding a rain, a surge and combined events on one product pair."""
    pre_selection = fixture._pre_selection(rain_products=("radar",), surge_products=("gauge",))
    per_source = rules.compose_per_source_event_sets(
        pre_selection, fixture._configuration(fixture.SINGLE, fixture.PEAK_THRESHOLD), dispatch.SideSelection()
    )
    rain_entry = per_source.rain["radar"]
    assert isinstance(rain_entry, SelectedEntry)
    merged = tuple(dataclasses.replace(event, product="radar") for event in rain_entry.combined_events)
    selected = {"rain": fixture._payload(rain_entry), "surge": fixture._payload(per_source.surge["gauge"])}
    return fixture._assemble(fixture.SINGLE, fixture.PEAK_THRESHOLD, selected=selected, merged=merged)


def _expected_map(event, rain_series: pd.Series, surge_series: pd.Series) -> dict[str, float | None]:
    """The event's published statistics from the two raw series over the event's own span."""
    span = Event(pd.Timestamp(event.start), pd.Timestamp(event.end))
    rain = event_statistics(rain_series, [span], [HOUR], variable=RAIN, aggregation="mean")
    surge = event_statistics(surge_series, [span], [HOUR], variable=SURGE, aggregation="mean")
    rain_values = {key.segment: rain.value(span.start, key) for key in rain.keys}
    surge_values = {key.segment: surge.value(span.start, key) for key in surge.keys}
    if event.event_class == RAIN:
        return {**rain_values, **{f"{SURGE}_{name}": value for name, value in surge_values.items()}}
    if event.event_class == SURGE:
        return {**surge_values, **{f"{RAIN}_{name}": value for name, value in rain_values.items()}}
    return {
        **{f"{RAIN}_{name}": value for name, value in rain_values.items()},
        **{f"{SURGE}_{name}": value for name, value in surge_values.items()},
    }


def test_every_event_states_both_drivers_statistics_with_its_original_names_and_values() -> None:
    """A rain, surge and combined event each state both drivers, and each old name and value is unchanged."""
    event_set = _event_set()
    record = fixture._observed_record()
    rain_series = record.rain_series.to_series()
    surge_series = record.surge_series.to_series()

    assert {event.event_class for event in event_set.events} == {RAIN, SURGE, "combined"}
    for event in event_set.events:
        assert dict(event.statistics) == _expected_map(event, rain_series, surge_series), event.identifier
        drivers = set()
        for name in event.statistics:
            driver, key = parse_published_statistic(name, event.event_class)
            drivers.add(driver)
            series_unit = "mm/hr" if driver == RAIN else "ft"
            expected_unit = "mm" if key.name == WINDOW_DEPTH else series_unit
            assert statistic_unit(key, series_unit) == expected_unit, name
        assert drivers == {RAIN, SURGE}, event.identifier


@pytest.mark.parametrize(
    ("name", "event_class", "driver", "key"),
    [
        ("peak", RAIN, RAIN, StatisticKey("peak")),
        ("surge_peak", RAIN, SURGE, StatisticKey("peak")),
        ("window_depth_24h", RAIN, RAIN, StatisticKey("window_depth", "24h")),
        ("surge_window_mean_24h", RAIN, SURGE, StatisticKey("window_mean", "24h")),
        ("peak", SURGE, SURGE, StatisticKey("peak")),
        ("rain_peak", SURGE, RAIN, StatisticKey("peak")),
        ("rain_peak", "combined", RAIN, StatisticKey("peak")),
        ("surge_trailing_mean_2h", "combined", SURGE, StatisticKey("trailing_mean", "2h")),
    ],
)
def test_a_published_statistic_name_reads_back_to_its_driver_and_key(
    name: str, event_class: str, driver: str, key: StatisticKey
) -> None:
    """Each published name of a class resolves to the driver and `StatisticKey` it states."""
    assert parse_published_statistic(name, event_class) == (driver, key)


@pytest.mark.parametrize(
    ("name", "event_class"),
    [
        ("bogus", RAIN),
        ("rain_bogus", RAIN),
        ("surge_window_depth_bogus", SURGE),
        ("peak", "combined"),
        ("window_mean_24h", "combined"),
        ("rain_peak@24h", RAIN),
        ("peak", "compound"),
        ("", RAIN),
    ],
)
def test_an_unknown_published_statistic_name_is_refused(name: str, event_class: str) -> None:
    """An unknown name, an unprefixed combined name and an unknown class are each refused."""
    with pytest.raises(ConfigurationError):
        parse_published_statistic(name, event_class)


@pytest.mark.parametrize(
    ("key", "series_unit", "unit"),
    [
        (StatisticKey("window_depth", "24h"), "mm/h", "mm"),
        (StatisticKey("window_mean", "24h"), "mm/h", "mm/h"),
        (StatisticKey("trailing_mean", "2h"), "mm/h", "mm/h"),
        (StatisticKey("peak"), "ft", "ft"),
        (StatisticKey("window_mean", "2h"), "ft", "ft"),
    ],
)
def test_a_statistics_unit_is_mm_for_window_depth_and_the_series_unit_otherwise(
    key: StatisticKey, series_unit: str, unit: str
) -> None:
    """A window depth is in millimetres; every other statistic takes its driver series' unit."""
    assert statistic_unit(key, series_unit) == unit
