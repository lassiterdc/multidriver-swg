"""Composition of the event set when the rain and surge records cover different periods."""

from __future__ import annotations

import dataclasses

import pandas as pd

from multidriver_swg import dispatch
from multidriver_swg.combined_event_identification import rules
from tests.combined_event_identification.test_rules import (
    HOUR,
    PEAK_THRESHOLD,
    RAIN_LEVELS,
    RECORD,
    SINGLE,
    START,
    _configuration,
    _document,
    _fits,
    _payload,
    _pre_selection,
    _rain_values,
)


def test_a_combined_event_running_past_the_end_of_the_rain_record_is_still_published():
    """A surge event outlasting the rain record makes a combined event the rain record only partly covers."""
    rain_hours = 12
    full = _pre_selection(rain_products=("radar",), surge_products=("gauge",))
    pre_selection = dataclasses.replace(full, rain={"radar": _document(_rain_values()[:rain_hours], "mm/hr")})
    configuration = _configuration(SINGLE, PEAK_THRESHOLD)
    per_source = rules.compose_per_source_event_sets(pre_selection, configuration, dispatch.SideSelection())
    rain_entry = per_source.rain["radar"]
    merged = tuple(dataclasses.replace(event, product="radar") for event in rain_entry.combined_events)
    (combined,) = [event for event in merged if event.event_type == "combined"]
    assert pd.Timestamp(combined.end) > START + rain_hours * HOUR
    observed = rules.ObservedRecordMerged(
        rain_series=pre_selection.rain["radar"],
        surge_series=pre_selection.surge["gauge"],
        selected_events={"rain": _payload(rain_entry), "surge": _payload(per_source.surge["gauge"])},
        merged_events=merged,
    )

    event_set = rules.compose_event_set(observed, RECORD, configuration, dispatch.SideSelection(), _fits(RAIN_LEVELS))

    assert [event.identifier for event in event_set.events] == [event.event_id for event in merged]
