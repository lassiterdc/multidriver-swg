"""Tests of the scope an exclusion identifier names: each selection reads its own, and no selection's refusal is another's.

An identifier is `{variable}:{product}:{start}`, so it names the one selection that ran on that variable and product. A run
with two rain products selects twice, and an identifier of one product must neither be refused by the other's selection nor
silently read by none. The compositions below are called directly over invented pre-selection documents.
"""

from __future__ import annotations

import dataclasses

import pytest

from multidriver_swg import dispatch
from multidriver_swg.combined_event_identification import (
    EventDefinitionConfiguration,
    UnmatchedExclusionError,
    check_exclusion_scopes,
    rules,
)
from multidriver_swg.combined_event_identification.source_documents import PreSelectionDocument, SelectedEntry
from tests.combined_event_identification import test_rules as fixture


def _two_radars() -> PreSelectionDocument:
    """Rain products `radar` and `gauge`, each holding the same series and so selecting the same events."""
    series = fixture._document(fixture._rain_values(), "mm/hr")
    days = fixture._calendar_days()
    return PreSelectionDocument(
        rain={"radar": series, "gauge": series},
        surge={"buoy": fixture._document(fixture._surge_values(), "ft")},
        covered_day_calendar=days,
        rainfall_day_calendar=days,
        water_level_day_calendar=days,
    )


def _listing(configuration: EventDefinitionConfiguration, *identifiers: str) -> EventDefinitionConfiguration:
    """`configuration` with the exclusion identifiers `identifiers` listed."""
    return dataclasses.replace(configuration, exclusion_identifiers=identifiers)


def _kept(entry: object) -> list[str]:
    """The identifiers of a selected entry's events."""
    assert isinstance(entry, SelectedEntry)
    return [event.event_id for event in entry.events]


def test_an_identifier_of_one_product_excludes_only_that_products_event_and_the_other_selection_raises_nothing() -> (
    None
):
    """The radar selection drops the listed event; the gauge selection keeps both days' events and completes."""
    configuration = fixture._configuration(fixture.SINGLE, fixture.PEAK_THRESHOLD)
    baseline = rules.compose_per_source_event_sets(_two_radars(), configuration, dispatch.SideSelection())
    radar_events = _kept(baseline.rain["radar"])
    gauge_events = _kept(baseline.rain["gauge"])
    assert len(radar_events) >= 2
    assert len(radar_events) == len(gauge_events)
    listed = radar_events[0]
    assert listed.startswith("rain:radar:")

    document = rules.compose_per_source_event_sets(
        _two_radars(), _listing(configuration, listed), dispatch.SideSelection()
    )

    assert _kept(document.rain["radar"]) == radar_events[1:]
    assert _kept(document.rain["gauge"]) == gauge_events
    radar = document.rain["radar"]
    assert isinstance(radar, SelectedEntry)
    assert listed in radar.measures


def test_an_identifier_of_a_selections_own_scope_that_names_none_of_its_events_is_refused_naming_it() -> None:
    """A radar identifier whose start no radar event holds is refused by the radar selection, which owns it."""
    configuration = fixture._configuration(fixture.SINGLE, fixture.PEAK_THRESHOLD)
    unknown = "rain:radar:2020-03-01T00:00:00"

    with pytest.raises(UnmatchedExclusionError, match=unknown):
        rules.compose_per_source_event_sets(_two_radars(), _listing(configuration, unknown), dispatch.SideSelection())


def test_an_identifier_of_a_product_no_selection_runs_on_is_refused_once_naming_it() -> None:
    """`rain:disdrometer:...` names no selection of the run, so the first row that reads the list refuses it."""
    configuration = fixture._configuration(fixture.SINGLE, fixture.PEAK_THRESHOLD)
    unknown = "rain:disdrometer:2020-01-01T00:00:00"

    with pytest.raises(UnmatchedExclusionError, match=unknown):
        rules.compose_per_source_event_sets(_two_radars(), _listing(configuration, unknown), dispatch.SideSelection())


def test_a_variable_with_a_candidate_phase_is_scoped_to_the_assembled_product() -> None:
    """A candidate-phase rain selects later on the merged record, so its scope is `rain:observed`, not a source product."""
    configuration = fixture._configuration(fixture.MULTI, fixture.PEAK_THRESHOLD)

    rules.compose_per_source_event_sets(
        _two_radars(),
        _listing(configuration, "rain:observed:2020-01-01T10:00:00"),
        dispatch.SideSelection(),
    )
    with pytest.raises(UnmatchedExclusionError, match="rain:radar:2020-01-01T10:00:00"):
        rules.compose_per_source_event_sets(
            _two_radars(),
            _listing(configuration, "rain:radar:2020-01-01T10:00:00"),
            dispatch.SideSelection(),
        )


def test_check_exclusion_scopes_compares_scopes_as_equal_pairs() -> None:
    """An identifier passes when its `(variable, product)` is held, and a held product under another variable is no scope."""
    scopes = {("rain", "radar"), ("surge", "buoy")}

    check_exclusion_scopes(["rain:radar:2020-01-01T00:00:00", "surge:buoy:2020-01-02T00:00:00"], scopes)
    with pytest.raises(UnmatchedExclusionError, match="surge:radar:2020-01-01T00:00:00"):
        check_exclusion_scopes(["rain:radar:2020-01-01T00:00:00", "surge:radar:2020-01-01T00:00:00"], scopes)
