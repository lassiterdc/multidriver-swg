"""Tests of the two compositions of `rules.py`: the per-source event sets and the assembled event set.

Every document below is invented in the form the run's documents state one: hourly series in millimetres per hour and in
feet, a covered-day calendar, and exceedance fits whose levels are chosen so that the selection each run reaches is
countable by hand. The compositions take every input as an argument, so each case builds its documents and calls the
composition directly; nothing is read from a path.

A case that asserts what a selector was or was not handed wraps the selector the composition calls and records the call.
That is the only way to see that a variable was not selected twice, or that a method was handed no calendar it does not
declare, because the composition's return value alone would be the same either way.
"""

from __future__ import annotations

import dataclasses
import datetime
import math
from collections.abc import Callable
from typing import Any

import pandas as pd
import pytest

from multidriver_swg import dispatch
from multidriver_swg.combined_event_identification import (
    RAIN_METHODS,
    SURGE_METHODS,
    ConfigurationError,
    EventDefinitionConfiguration,
    StatisticKey,
    read_configuration,
    rules,
)
from multidriver_swg.combined_event_identification.criterion import (
    CALENDAR,
    LEVEL_MAPS,
    write_criterion,
)
from multidriver_swg.combined_event_identification.event_set import read_event_set, write_event_set
from multidriver_swg.combined_event_identification.pairing import COMBINATION_RULES
from multidriver_swg.combined_event_identification.source_documents import (
    CandidateEntry,
    CombinedEventEntry,
    ObservedRecordMerged,
    PreSelectionDocument,
    SelectedEntry,
    SelectedPayload,
    SeriesDocument,
)
from multidriver_swg.event_frequency_assessment.artifact import ExceedanceFits, FitRecord
from multidriver_swg.event_frequency_assessment.fit import AnnualMaximaFit
from multidriver_swg.marginal_distribution_fitting.candidate_fitting import ChainSpec
from multidriver_swg.marginal_distribution_fitting.vocabulary import FAMILY_VOCABULARY
from multidriver_swg.run_configuration.selection_artifact import FitIdentifier
from tests.combined_event_identification import test_surge_multi_duration as surge_fixture
from tests.combined_event_identification.test_configuration import COMMENSURABILITY_ROUTES, COMMENSURABILITY_TABLE

HOUR = pd.Timedelta(hours=1)
START = pd.Timestamp("2020-01-01 00:00")
DAYS = 10
STEPS = DAYS * 24
RECORD = "record-a"
SCALE = 0.01
GUMBEL_ONE_IN_TWO = -math.log(-math.log(0.5))

MULTI = "multi_duration_return_period"
SINGLE = "single_duration"
PEAK_THRESHOLD = "peak_threshold"
ANNUAL_RATE = "annual_rate"

RAIN_DURATIONS = ("1h", "6h")
SURGE_DURATIONS = ("2h", "12h")

CANDIDATE_FAMILY = next(iter(FAMILY_VOCABULARY))
CANDIDATE_CHAIN = ChainSpec().steps


def _trailing(duration: str) -> StatisticKey:
    """The trailing-mean statistic of `duration`."""
    return StatisticKey("trailing_mean", duration)


# --- documents ------------------------------------------------------------------------------------------------------


def _document(values: list[float | None], unit: str) -> SeriesDocument:
    """One hourly series document holding `values`."""
    return SeriesDocument(start=START, step=HOUR, unit=unit, values=tuple(values))


def _rain_values(shift: int = 0) -> list[float | None]:
    """Ten days of hourly rain holding five bursts, the last of them under the candidate floor.

    The first burst is two 2 mm/h steps on the hours the first surge also covers, the second a single 8 mm/h step, the
    third two 4 mm/h steps, the fourth six 0.8 mm/h steps and the fifth a single 0.5 mm/h step. `shift` moves every burst
    later by that many hours, so two rain products are two different series.
    """
    values: list[float | None] = [0.0] * STEPS
    for hour, value in ((10, 2.0), (11, 2.0), (60, 8.0), (120, 4.0), (121, 4.0), (200, 0.5)):
        values[hour + shift] = value
    for hour in range(170, 176):
        values[hour + shift] = 0.8
    return values


def _surge_values() -> list[float | None]:
    """Ten days of hourly surge holding peaks of 3.0, 0.8 (flat), 2.6 and 0.3 feet."""
    return surge_fixture._surge_values()


def _calendar_days() -> tuple[datetime.date, ...]:
    """The ten days the record covers."""
    return tuple((START + pd.Timedelta(days=day)).date() for day in range(DAYS))


def _pre_selection(
    *, rain_products: tuple[str, ...] = ("radar", "gauge_rain"), surge_products: tuple[str, ...] = ("gauge", "buoy")
) -> PreSelectionDocument:
    """Rain products on different series and water-level products on one shape each."""
    rain = {product: _document(_rain_values(shift=3 * index), "mm/hr") for index, product in enumerate(rain_products)}
    surge = {product: _document(_surge_values(), "ft") for product in surge_products}
    calendars = _calendar_days()
    return PreSelectionDocument(
        rain=rain,
        surge=surge,
        covered_day_calendar=calendars,
        rainfall_day_calendar=calendars,
        water_level_day_calendar=calendars,
    )


def _observed_record(
    selected: dict[str, SelectedPayload] | None = None,
    merged: tuple[CombinedEventEntry, ...] | None = None,
    rain_values: list[float | None] | None = None,
) -> ObservedRecordMerged:
    """The merged-field document of an observed record holding one rain series and the first surge series."""
    return ObservedRecordMerged(
        rain_series=_document(_rain_values() if rain_values is None else rain_values, "mm/hr"),
        surge_series=_document(_surge_values(), "ft"),
        selected_events=selected or {},
        merged_events=merged,
    )


# --- configurations -------------------------------------------------------------------------------------------------


def _sources(durations: tuple[str, ...]) -> dict[str, str]:
    """The threshold source of each duration statistic, which a multi-duration table states with no default."""
    return {f"trailing_mean@{duration}": "fitted" for duration in durations}


def _multi_table(durations: tuple[str, ...], floor: float) -> dict[str, Any]:
    """A `multi_duration_return_period` table over `durations`."""
    return {
        "durations": list(durations),
        "return_period": 2.0,
        "threshold_sources": _sources(durations),
        "candidate_floor": floor,
    }


RAIN_TABLES: dict[str, dict[str, Any]] = {
    MULTI: _multi_table(RAIN_DURATIONS, 1.0),
    SINGLE: {"threshold_duration": "1h", "threshold": 1.5},
}
SURGE_TABLES: dict[str, dict[str, Any]] = {
    MULTI: _multi_table(SURGE_DURATIONS, 0.5),
    PEAK_THRESHOLD: {"threshold": 2.5},
    ANNUAL_RATE: {"events_per_year": 2 * 365.25 / DAYS},
}


def _configuration(rain_method: str, surge_method: str) -> EventDefinitionConfiguration:
    """A complete configuration naming `rain_method` and `surge_method` with the tables above."""
    document: dict[str, Any] = {
        "rain": {
            "separation": "1h",
            "inactive_level": 0.0,
            "long_event": {"treatment": "none"},
            "missing_step": "legacy",
            "method": rain_method,
            "methods": {rain_method: RAIN_TABLES[rain_method]},
        },
        "surge": {
            "separation": "12h",
            "inactive_level": 0.0,
            "long_event": {"treatment": "none"},
            "missing_step": "inactive",
            "method": surge_method,
            "methods": {surge_method: SURGE_TABLES[surge_method]},
        },
    }
    return read_configuration(
        {"combination": {"rule": "time_step_overlap"}, "commensurability": COMMENSURABILITY_TABLE, **document},
        rain_methods=RAIN_METHODS,
        surge_methods=SURGE_METHODS,
        combination_rules=COMBINATION_RULES,
        **COMMENSURABILITY_ROUTES,
    )


# --- fits -----------------------------------------------------------------------------------------------------------


def _fit_record(key: StatisticKey, level: float) -> FitRecord:
    """An annual-maxima fit of `key` whose level at a two-year period is `level`, with no replicates."""
    fit = AnnualMaximaFit(
        family="genextreme",
        parameters=(0.0, level - GUMBEL_ONE_IN_TWO * SCALE, SCALE),
        c0=0.0,
        p0=0.0,
        year_rule="censored",
        years=40,
    )
    return FitRecord(
        key=key,
        method="annual_maxima",
        fit=fit,
        replicates=(),
        identifier=f"fit-{key}",
        estimator="mle",
        family="genextreme",
        min_valid_share=0.5,
    )


def _fits(levels: dict[StatisticKey, float], record: str = RECORD) -> ExceedanceFits:
    """The artifact of these statistics' fits, made on `record`."""
    return ExceedanceFits(
        record=record, fits={key: {"annual_maxima": _fit_record(key, level)} for key, level in levels.items()}
    )


RAIN_LEVELS = {_trailing("1h"): 1.5, _trailing("6h"): 0.7}
SURGE_LEVELS = {_trailing("2h"): 1.0, _trailing("12h"): 0.6}


# --- spies ----------------------------------------------------------------------------------------------------------


def _spy(monkeypatch: pytest.MonkeyPatch, name: str) -> list[tuple[tuple[Any, ...], dict[str, Any]]]:
    """Wrap `rules.<name>`, recording each call's arguments and still calling the real function."""
    real: Callable[..., Any] = getattr(rules, name)
    calls: list[tuple[tuple[Any, ...], dict[str, Any]]] = []

    def wrapped(*args: Any, **kwargs: Any) -> Any:
        calls.append((args, kwargs))
        return real(*args, **kwargs)

    monkeypatch.setattr(rules, name, wrapped)
    return calls


def _payload(entry: SelectedEntry) -> SelectedPayload:
    """The `{criterion, events}` payload the assembly merge carries into `selected_events` for a per-source entry."""
    return SelectedPayload(criterion=entry.criterion, events=entry.events)


def _combined_types(entry: SelectedEntry) -> list[str]:
    """The type of each combined event of a per-source entry."""
    return [event.event_type for event in entry.combined_events]


# --- per-source composition -----------------------------------------------------------------------------------------


def test_single_duration_per_source_publishes_paired_typed_events_per_rain_product_on_one_shared_surge_selection(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Each rain product gets its own paired, typed events, and each water-level product's surge is selected once.

    Class: NEW CAPABILITY — killed by a composition that selects surge once per rain product (four calls, not two), by
    one that hands a rain product another product's series, and by one that publishes selected events without pairing.
    """
    surge_calls = _spy(monkeypatch, "select_surge_events")
    rain_calls = _spy(monkeypatch, "select_rain_events")
    pre_selection = _pre_selection()

    document = rules.compose_per_source_event_sets(
        pre_selection, _configuration(SINGLE, PEAK_THRESHOLD), dispatch.SideSelection()
    )

    assert set(document.rain) == {"radar", "gauge_rain"}
    assert set(document.surge) == {"gauge", "buoy"}
    assert len(surge_calls) == 2
    assert sorted(call[0][2] for call in surge_calls) == ["buoy", "gauge"]
    assert len(rain_calls) == 2
    for args, _ in rain_calls:
        product = args[2]
        assert args[0].equals(pre_selection.rain[product].to_series())
    for product, entry in document.rain.items():
        assert isinstance(entry, SelectedEntry), product
        assert entry.combined_events, product
        assert set(_combined_types(entry)) == {"rain", "surge", "combined"}, product
        shared = {event.event_id for surge in document.surge.values() for event in surge.events}
        members = {member for event in entry.combined_events for member in event.surge_events}
        assert members and members <= shared
    for entry in document.surge.values():
        assert isinstance(entry, SelectedEntry)
        assert [event.start for event in entry.events] == [START + 10 * HOUR, START + 90 * HOUR]
        assert entry.combined_events == ()


def test_multi_duration_per_source_publishes_candidates_and_floors_only_with_no_fits_present() -> None:
    """Both variables of a multi-duration run publish a floor and floor-gated candidates, and nothing is paired.

    Class: NEW CAPABILITY — killed by a composition that selects, pairs or types a candidate-phase variable, and by one
    that publishes a floor other than the method's own.
    """
    document = rules.compose_per_source_event_sets(
        _pre_selection(), _configuration(MULTI, MULTI), dispatch.SideSelection()
    )

    for entry in document.rain.values():
        assert isinstance(entry, CandidateEntry)
        assert entry.floor == 1.0
        assert len(entry.events) == 4
    for entry in document.surge.values():
        assert isinstance(entry, CandidateEntry)
        assert entry.floor == 0.5
        assert [event.start for event in entry.events] == [START + 10 * HOUR, START + 50 * HOUR, START + 90 * HOUR]
    radar = document.rain["radar"]
    assert [event.start for event in radar.events] == [
        START + 10 * HOUR,
        START + 60 * HOUR,
        START + 120 * HOUR,
        START + 170 * HOUR,
    ]


def test_a_mixed_run_publishes_rain_candidates_beside_a_selected_surge_with_nothing_paired(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Multi-duration rain with a peak-threshold surge: rain publishes candidates, surge publishes its selection, no pairing.

    Class: NEW CAPABILITY — killed by a per-source rule that pairs a candidate-phase rain variable with a selected
    surge (its combined events would be built from candidates, not from a selection).
    """
    surge_calls = _spy(monkeypatch, "select_surge_events")
    document = rules.compose_per_source_event_sets(
        _pre_selection(), _configuration(MULTI, PEAK_THRESHOLD), dispatch.SideSelection()
    )

    assert all(isinstance(entry, CandidateEntry) for entry in document.rain.values())
    assert all(isinstance(entry, SelectedEntry) and not entry.combined_events for entry in document.surge.values())
    assert len(surge_calls) == 2
    for _, kwargs in surge_calls:
        assert LEVEL_MAPS not in kwargs and CALENDAR not in kwargs


# --- assembled composition ------------------------------------------------------------------------------------------


def _assemble(
    rain_method: str,
    surge_method: str,
    *,
    selected: dict[str, SelectedPayload] | None = None,
    merged: tuple[CombinedEventEntry, ...] | None = None,
    levels: dict[StatisticKey, float] | None = None,
    record: str = RECORD,
    fits_record: str = RECORD,
    rain_values: list[float | None] | None = None,
) -> Any:
    """`compose_event_set` over the observed record these arguments state and fits at `levels`."""
    return rules.compose_event_set(
        _observed_record(selected, merged, rain_values),
        record,
        _configuration(rain_method, surge_method),
        dispatch.SideSelection(),
        _fits(levels if levels is not None else RAIN_LEVELS, fits_record),
    )


def test_a_mixed_run_passes_level_maps_and_calendar_to_the_rain_method_alone_and_completes(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Multi-duration rain over fits and a peak-threshold surge read from the record's payload: only rain is selected.

    Class: BUG-FIX WITNESS — killed by an assembled composition that hands the surge method level maps or a
    calendar it does not declare (the selector refuses an input a method does not read) and by one that selects the
    surge again instead of reading the merged payload.
    """
    per_source = rules.compose_per_source_event_sets(
        _pre_selection(), _configuration(MULTI, PEAK_THRESHOLD), dispatch.SideSelection()
    )
    surge_payload = _payload(per_source.surge["gauge"])
    rain_calls = _spy(monkeypatch, "select_rain_events")
    surge_calls = _spy(monkeypatch, "select_surge_events")

    event_set = _assemble(MULTI, PEAK_THRESHOLD, selected={"surge": surge_payload})

    assert len(rain_calls) == 1
    assert {LEVEL_MAPS, CALENDAR} <= set(rain_calls[0][1])
    assert surge_calls == []
    assert [(event.event_class, event.start) for event in event_set.events] == [
        ("combined", "2020-01-01T10:00:00"),
        ("rain", "2020-01-03T12:00:00"),
        ("surge", "2020-01-04T18:00:00"),
        ("rain", "2020-01-06T00:00:00"),
        ("rain", "2020-01-08T02:00:00"),
    ]


def test_a_fitted_rain_run_with_an_annual_rate_surge_reads_the_surge_payload_pairs_and_types_with_both_criteria(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The per-source writer's surge payload, carried into the record's `selected_events`, is read and never re-selected.

    Class: NEW CAPABILITY — killed by an assembled composition that selects the surge again, by one that types
    each event with the rain criterion alone, and by one that publishes no event that holds both variables.
    """
    per_source = rules.compose_per_source_event_sets(
        _pre_selection(), _configuration(MULTI, ANNUAL_RATE), dispatch.SideSelection()
    )
    surge_entry = per_source.surge["gauge"]
    assert isinstance(surge_entry, SelectedEntry)
    surge_calls = _spy(monkeypatch, "select_surge_events")
    pair_calls = _spy(monkeypatch, "combine_events")
    type_calls = _spy(monkeypatch, "combined_event_statistics")

    event_set = _assemble(MULTI, ANNUAL_RATE, selected={"surge": _payload(surge_entry)})

    assert surge_calls == []
    assert len(pair_calls) == 1
    assert len(type_calls) == 1
    kwargs = type_calls[0][1]
    assert kwargs["surge_criterion"] == surge_entry.criterion
    assert kwargs["rain_criterion"] != kwargs["surge_criterion"]
    assert [(event.event_class, event.start) for event in event_set.events] == [
        ("combined", "2020-01-01T10:00:00"),
        ("rain", "2020-01-03T12:00:00"),
        ("surge", "2020-01-04T18:00:00"),
        ("rain", "2020-01-06T00:00:00"),
        ("rain", "2020-01-08T02:00:00"),
    ]
    combined = event_set.events[0]
    assert combined.statistics["rain_trailing_mean_1h"] == 2.0
    assert combined.statistics["surge_peak"] == 3.0
    assert event_set.criterion["surge"] == write_criterion(surge_entry.criterion)
    assert event_set.method["surge"]["name"] == ANNUAL_RATE
    assert set(event_set.rate) == {"rain"}
    assert set(event_set.fits) == {"fit-trailing_mean@1h", "fit-trailing_mean@6h"}


def test_a_single_duration_rain_run_with_fitted_surge_reads_the_rain_payload_and_selects_only_the_surge(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The symmetric mixed run: rain was selected per-source and is read, and only the fitted surge is selected here.

    Class: NEW CAPABILITY — killed by an assembled composition that handles only a surge read from its payload,
    which would select the rain again or refuse the run.
    """
    per_source = rules.compose_per_source_event_sets(
        _pre_selection(), _configuration(SINGLE, MULTI), dispatch.SideSelection()
    )
    rain_entry = per_source.rain["radar"]
    assert isinstance(rain_entry, SelectedEntry)
    assert not rain_entry.combined_events
    rain_calls = _spy(monkeypatch, "select_rain_events")
    surge_calls = _spy(monkeypatch, "select_surge_events")

    event_set = _assemble(SINGLE, MULTI, selected={"rain": _payload(rain_entry)}, levels=SURGE_LEVELS)

    assert rain_calls == []
    assert len(surge_calls) == 1
    assert {LEVEL_MAPS, CALENDAR} <= set(surge_calls[0][1])
    assert [(event.event_class, event.start) for event in event_set.events] == [
        ("combined", "2020-01-01T10:00:00"),
        ("rain", "2020-01-03T12:00:00"),
        ("surge", "2020-01-04T18:00:00"),
        ("rain", "2020-01-06T00:00:00"),
    ]
    assert set(event_set.rate) == {"surge"}
    assert set(event_set.fits) == {"fit-trailing_mean@2h", "fit-trailing_mean@12h"}


def test_a_run_selected_per_source_on_both_variables_reads_the_merged_events_and_selects_nothing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """With both variables selected per-source the merged paired, typed events are published as read.

    Class: NEW CAPABILITY — killed by an assembled composition that pairs again over the merged series, which would
    publish ids and classes the merge did not (and, with a single surge product, the same ones here, so the test also
    pins that no selector, level map or pairing runs).
    """
    pre_selection = _pre_selection(rain_products=("radar",), surge_products=("gauge",))
    per_source = rules.compose_per_source_event_sets(
        pre_selection, _configuration(SINGLE, PEAK_THRESHOLD), dispatch.SideSelection()
    )
    rain_entry = per_source.rain["radar"]
    assert isinstance(rain_entry, SelectedEntry)
    merged = tuple(dataclasses.replace(event, product="radar") for event in rain_entry.combined_events)
    selected = {"rain": _payload(rain_entry), "surge": _payload(per_source.surge["gauge"])}
    spies = [
        _spy(monkeypatch, name)
        for name in ("select_rain_events", "select_surge_events", "level_maps", "combine_events")
    ]

    event_set = _assemble(SINGLE, PEAK_THRESHOLD, selected=selected, merged=merged)

    assert all(calls == [] for calls in spies)
    assert [event.identifier for event in event_set.events] == [event.event_id for event in merged]
    assert [event.event_class for event in event_set.events] == [event.event_type for event in merged]
    combined = event_set.events[0]
    assert combined.statistics["rain_peak"] == 2.0 and combined.statistics["surge_peak"] == 3.0
    rain_only = next(event for event in event_set.events if event.event_class == "rain")
    assert "peak" in rain_only.statistics and not any(key.startswith("surge_") for key in rain_only.statistics)
    assert event_set.fits == ()
    assert event_set.rate == {}
    assert event_set.predicates["observed"] == {"surge_peak_ft": 2.6, "rain_depth_mm": 4.0}


def test_the_assembled_composition_refuses_fits_on_another_record_before_any_selection(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fits whose record id is not the observed record's are refused naming both ids, and nothing is selected first.

    Class: BUG-FIX WITNESS — killed by a composition that selects and then compares, which would name no mismatch
    until a level was already read off the wrong record's fits.
    """
    rain_calls = _spy(monkeypatch, "select_rain_events")
    level_calls = _spy(monkeypatch, "level_maps")

    with pytest.raises(ValueError, match=r"'record-other'.*'record-a'"):
        _assemble(MULTI, ANNUAL_RATE, fits_record="record-other")

    assert rain_calls == []
    assert level_calls == []


def test_the_assembled_composition_refuses_a_fitted_level_at_or_below_the_floor_naming_the_statistic() -> None:
    """A fitted 6 h level whose depth is under the rain candidate floor is refused naming `trailing_mean@6h`.

    Class: NEW CAPABILITY — killed by a composition that selects from levels no floor-gated candidate can fall below.
    """
    per_source = rules.compose_per_source_event_sets(
        _pre_selection(), _configuration(MULTI, PEAK_THRESHOLD), dispatch.SideSelection()
    )
    payload = _payload(per_source.surge["gauge"])
    low = {_trailing("1h"): 1.5, _trailing("6h"): 0.05}

    with pytest.raises(ConfigurationError, match=r"trailing_mean@6h"):
        _assemble(MULTI, PEAK_THRESHOLD, selected={"surge": payload}, levels=low)


def test_the_assembled_composition_writes_every_record_section_and_the_document_reads_back_equal(tmp_path: Any) -> None:
    """A run fitted on both variables publishes each section of the record, and the written file reads back equal.

    Class: NEW CAPABILITY — killed by a composition that leaves a section empty or names another record, and by one that
    publishes a value the one writer cannot write as JSON (the round trip is through `write_event_set`).
    """
    levels = {**RAIN_LEVELS, **SURGE_LEVELS}
    event_set = _assemble(MULTI, MULTI, levels=levels)

    assert event_set.record == RECORD
    assert set(event_set.fits) == {f"fit-{key}" for key in levels}
    assert event_set.method == {
        "rain": {"name": MULTI, "side": "current"},
        "surge": {"name": MULTI, "side": "current"},
    }
    assert event_set.criterion["rain"]["node"] == "any_of"
    assert {member["duration"] for member in event_set.criterion["rain"]["members"]} == set(RAIN_DURATIONS)
    assert {member["duration"] for member in event_set.criterion["surge"]["members"]} == set(SURGE_DURATIONS)
    assert event_set.separations == {
        "rain": {"separation": "1h", "inactive_level": 0.0},
        "surge": {"separation": "12h", "inactive_level": 0.0},
    }
    assert set(event_set.rate) == {"rain", "surge"}
    for variable in ("rain", "surge"):
        assert event_set.rate[variable]["realized_rate"] > 0
        assert event_set.rate[variable]["band_state"] in ("available", "unavailable")
    identifiers = {event.identifier for event in event_set.events}
    assert set(event_set.missing_data["events"]) == identifiers
    assert set(event_set.omitted_depth) == {
        event.identifier for event in event_set.events if event.event_class != "surge"
    }
    assert event_set.omitted_depth["combined:2020-01-01T10:00:00"] == {"6h": 0.0}
    assert event_set.predicates["observed"] == {"surge_peak_ft": 2.6, "rain_depth_mm": 4.0}
    assert set(event_set.predicates["simulated"]) == {"rain", "surge"}
    commensurability = event_set.commensurability
    assert commensurability["criterion_failure_fraction"] is None
    assert commensurability["criterion_failure_reason"] == rules.CRITERION_FAILURE_ABSENT_REASON

    path = tmp_path / "event_set.json"
    write_event_set(path, event_set)
    assert read_event_set(path) == event_set


def test_the_omitted_depth_of_a_rain_event_is_the_depth_its_window_reads_beyond_the_event() -> None:
    """A 0.5 mm step under the floor two hours before a 4 mm event enters that event's six-hour window and no other.

    Class: NEW CAPABILITY (T-15) — killed by an omitted depth that is zero for every event, one that reads the window
    depth without removing the event's own, and one that records a duration the event is not shorter than.
    """
    values = _rain_values()
    values[200] = 0.0
    values[201] = 0.5
    values[203] = 4.0
    event_set = _assemble(MULTI, PEAK_THRESHOLD, selected=_surge_payload(), rain_values=values)

    assert event_set.omitted_depth["rain:observed:2020-01-09T11:00:00"] == {"6h": pytest.approx(0.5)}
    assert event_set.omitted_depth["rain:observed:2020-01-03T12:00:00"] == {"6h": 0.0}


def _assert_published_segments(event_set: Any) -> None:
    """Every published statistic key is a segment `FitIdentifier` accepts, and none carries the configuration `@`."""
    for event in event_set.events:
        assert event.statistics, event.identifier
        for key in event.statistics:
            assert "@" not in key, key
            assert FitIdentifier(event.event_class, key, CANDIDATE_FAMILY, CANDIDATE_CHAIN).statistic == key


def test_the_newly_paired_route_publishes_every_statistic_key_as_a_segment_and_keeps_record_text() -> None:
    """A fitted rain run paired and typed its events here: every published statistic key is a segment, not `@` text.

    Class: NEW CAPABILITY — killed by a composition that publishes `_vector_statistics`' text keys unchanged, and by
    one that rewrites the record sections' `@` text to segments too.
    """
    per_source = rules.compose_per_source_event_sets(
        _pre_selection(), _configuration(MULTI, ANNUAL_RATE), dispatch.SideSelection()
    )
    surge_entry = per_source.surge["gauge"]
    assert isinstance(surge_entry, SelectedEntry)

    event_set = _assemble(MULTI, ANNUAL_RATE, selected={"surge": _payload(surge_entry)})

    _assert_published_segments(event_set)
    combined = event_set.events[0]
    assert combined.event_class == "combined"
    assert combined.statistics["rain_trailing_mean_1h"] == 2.0
    assert set(event_set.fits) == {"fit-trailing_mean@1h", "fit-trailing_mean@6h"}
    rate = event_set.rate["rain"]
    assert any("@" in statistic for statistic in rate["statistics"])
    assert any("@" in level for level in rate["levels"])


def test_the_merged_route_publishes_prefixed_segments_and_keeps_the_input_text() -> None:
    """A merged combined event's `@` statistics publish with the variable prefix as segments, values unchanged.

    Class: NEW CAPABILITY — killed by a composition that copies the merged entry's `@` text into event_set.json, and by
    one that prefixes before converting and so cannot parse its own key.
    """
    per_source = rules.compose_per_source_event_sets(
        _pre_selection(rain_products=("radar",), surge_products=("gauge",)),
        _configuration(SINGLE, PEAK_THRESHOLD),
        dispatch.SideSelection(),
    )
    rain_entry = per_source.rain["radar"]
    surge_entry = per_source.surge["gauge"]
    assert isinstance(rain_entry, SelectedEntry)
    assert isinstance(surge_entry, SelectedEntry)
    base = next(event for event in rain_entry.combined_events if event.event_type == "combined")
    merged_entry = dataclasses.replace(
        base,
        product="radar",
        rain_statistics={"window_depth@1h": 4.0, "window_depth@500ms": 1.25, "peak": 2.0},
        surge_statistics={"trailing_mean@2h": 1.0, "peak": 3.0},
    )
    selected = {"rain": _payload(rain_entry), "surge": _payload(surge_entry)}

    event_set = _assemble(SINGLE, PEAK_THRESHOLD, selected=selected, merged=(merged_entry,))

    _assert_published_segments(event_set)
    assert len(event_set.events) == 1
    assert event_set.events[0].statistics == {
        "rain_window_depth_1h": 4.0,
        "rain_window_depth_500ms": 1.25,
        "rain_peak": 2.0,
        "surge_trailing_mean_2h": 1.0,
        "surge_peak": 3.0,
    }
    assert "window_depth@500ms" in merged_entry.rain_statistics
    assert merged_entry.rain_statistics["window_depth@500ms"] == 1.25
    assert "trailing_mean@2h" in merged_entry.surge_statistics


def test_a_segment_or_text_key_with_a_trailing_newline_is_refused_naming_the_text() -> None:
    """A duration is canonical text exactly, so a trailing newline names no key and is refused by name."""
    segment = "trailing_mean_24h\n"
    with pytest.raises(ConfigurationError) as segment_refusal:
        StatisticKey.from_segment(segment)
    assert repr(segment) in str(segment_refusal.value)

    text = "trailing_mean@24h\n"
    with pytest.raises(ConfigurationError) as text_refusal:
        StatisticKey.parse(text)
    assert repr(text) in str(text_refusal.value)


def _surge_payload() -> dict[str, SelectedPayload]:
    """The surge payload a peak-threshold per-source run carries into `selected_events`."""
    per_source = rules.compose_per_source_event_sets(
        _pre_selection(), _configuration(MULTI, PEAK_THRESHOLD), dispatch.SideSelection()
    )
    return {"surge": _payload(per_source.surge["gauge"])}
