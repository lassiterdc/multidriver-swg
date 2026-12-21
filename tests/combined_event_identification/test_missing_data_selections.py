"""Tests of the measure of every selected event, from each selection route to `event_set.json`'s `missing_data.selections`.

A variable is selected on one of two routes. A method with no candidate phase selects per source, and its entry of
`per_source_event_sets.json` keeps the measure of every event the selection returned; a method with a candidate phase
selects while the event set is composed, where the selection's own report is in hand. Either way the event set publishes
the measure of every event returned, the ones an exclusion or the pairing dropped included.
"""

from __future__ import annotations

import dataclasses
from pathlib import Path
from typing import Any

import pytest

from multidriver_swg import dispatch
from multidriver_swg.combined_event_identification import MissingMeasure, rules
from multidriver_swg.combined_event_identification.event_set import read_event_set, write_event_set
from multidriver_swg.combined_event_identification.missing_data import Selection
from multidriver_swg.combined_event_identification.source_documents import (
    PerSourceEventSets,
    SelectedEntry,
    read_per_source_event_sets,
    write_per_source_event_sets,
)
from tests.combined_event_identification import test_rules as fixture


def _published(measures: Any) -> dict[str, dict[str, object]]:
    """`measures` in the form the event set publishes: steps, span and fraction by identifier."""
    return {
        identifier: {
            "missing_steps": measure.missing_steps,
            "span_steps": measure.span_steps,
            "fraction": measure.fraction,
        }
        for identifier, measure in measures.items()
    }


def _per_source(*identifiers: str) -> tuple[PerSourceEventSets, Any]:
    """The per-source sets of one radar and one buoy, with `identifiers` listed as exclusions."""
    pre_selection = fixture._pre_selection(rain_products=("radar",), surge_products=("buoy",))
    configuration = fixture._configuration(fixture.SINGLE, fixture.PEAK_THRESHOLD)
    configuration = dataclasses.replace(configuration, exclusion_identifiers=identifiers)
    return rules.compose_per_source_event_sets(pre_selection, configuration, dispatch.SideSelection()), configuration


def test_a_per_source_selection_keeps_the_measure_of_every_event_it_returned_and_the_file_reads_back_equal(
    tmp_path: Path,
) -> None:
    """The excluded event keeps its measure in the entry, and the entry's measures read back equal from the file."""
    baseline, _ = _per_source()
    radar = baseline.rain["radar"]
    assert isinstance(radar, SelectedEntry)
    listed = radar.events[0].event_id

    document, _ = _per_source(listed)

    entry = document.rain["radar"]
    assert isinstance(entry, SelectedEntry)
    assert listed not in [event.event_id for event in entry.events]
    assert set(entry.measures) == {event.event_id for event in radar.events}
    path = tmp_path / "per_source_event_sets.json"
    write_per_source_event_sets(path, document)
    assert read_per_source_event_sets(path) == document


def test_the_event_set_publishes_the_per_source_measures_of_each_variable_and_lists_the_excluded_identifier(
    tmp_path: Path,
) -> None:
    """With both variables selected per source, the section holds every returned event, the excluded one among them."""
    baseline, _ = _per_source()
    radar = baseline.rain["radar"]
    assert isinstance(radar, SelectedEntry)
    listed = radar.events[0].event_id
    document, configuration = _per_source(listed)
    rain_entry, surge_entry = document.rain["radar"], document.surge["buoy"]
    assert isinstance(rain_entry, SelectedEntry) and isinstance(surge_entry, SelectedEntry)
    merged = tuple(dataclasses.replace(event, product="radar") for event in rain_entry.combined_events)

    event_set = rules.compose_event_set(
        fixture._observed_record(
            {"rain": fixture._payload(rain_entry), "surge": fixture._payload(surge_entry)}, merged
        ),
        fixture.RECORD,
        configuration,
        dispatch.SideSelection(),
        fixture._fits({}),
        per_source_event_sets=document,
    )

    selections = event_set.missing_data["selections"]
    assert selections["rain"] == _published(rain_entry.measures)
    assert selections["surge"] == _published(surge_entry.measures)
    assert listed in selections["rain"]
    path = tmp_path / "event_set.json"
    write_event_set(path, event_set)
    assert read_event_set(path).missing_data["selections"] == selections


def test_a_candidate_phase_selection_publishes_every_event_it_returned_not_only_the_paired_ones(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The assembled rain selection's measures are its report's, and the surge read from per-source entries merges both products."""
    per_source = rules.compose_per_source_event_sets(
        fixture._pre_selection(),
        fixture._configuration(fixture.MULTI, fixture.PEAK_THRESHOLD),
        dispatch.SideSelection(),
    )
    selections: list[Selection] = []
    real = rules.select_rain_events

    def capture(*args: Any, **kwargs: Any) -> Selection:
        selection = real(*args, **kwargs)
        selections.append(selection)
        return selection

    monkeypatch.setattr(rules, "select_rain_events", capture)

    event_set = rules.compose_event_set(
        fixture._observed_record({"surge": fixture._payload(per_source.surge["gauge"])}),
        fixture.RECORD,
        fixture._configuration(fixture.MULTI, fixture.PEAK_THRESHOLD),
        dispatch.SideSelection(),
        fixture._fits(fixture.RAIN_LEVELS),
        per_source_event_sets=per_source,
    )

    (chosen,) = selections
    published = event_set.missing_data["selections"]
    assert published["rain"] == _published(chosen.report.measures)
    assert len(published["rain"]) == chosen.result.event_count
    surge_measures: dict[str, MissingMeasure] = {}
    for entry in per_source.surge.values():
        assert isinstance(entry, SelectedEntry)
        surge_measures.update(entry.measures)
    assert published["surge"] == _published(surge_measures)
    assert {identifier.split(":")[1] for identifier in published["surge"]} == {"gauge", "buoy"}
