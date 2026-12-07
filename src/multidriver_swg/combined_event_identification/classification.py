"""The thresholds that make an event a surge, a rain or a compound event, and the labels a table of simulated events gets.

A simulated event is a surge event when its surge peak reaches the smallest peak the observed surge events had, a rain
event when its rain depth reaches the smallest depth the observed rain events had, and a compound event when it is
both. The two thresholds are therefore read off the observed events and nothing else: `event_thresholds` takes the
surge events' peaks and the rain events' depths, and `label_events` takes the table to label and the thresholds.

A value that EQUALS its threshold reaches it, so the observed event with the smallest peak is itself a surge event. A
value that is missing reaches nothing: a comparison with a missing value is false, so an event whose peak or depth is
missing is not labelled by that variable, and the compound label needs both. An observed table with no event states no
threshold and is refused, because a minimum of nothing is not a number a label could be compared against.

`label_events` returns a copy with the three label columns added and changes nothing in the table it is given.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass

import pandas as pd

SURGE_COLUMN = "surge_peak_ft"
RAIN_COLUMN = "precip_depth_mm"
LABEL_COLUMNS = ("rain_event", "surge_event", "compound_event")


@dataclass(frozen=True)
class EventThresholds:
    """The two levels an event reaches to be a surge event and a rain event: the peak in feet and the depth in millimetres."""

    surge_peak_ft: float
    rain_depth_mm: float


def _smallest(values: pd.Series | Sequence[float], role: str) -> float:
    """The smallest value among those stated, refusing a series that states none."""
    stated = pd.Series(values, dtype=float).dropna()
    if stated.empty:
        raise ValueError(
            f"the observed {role} events state no value, so there is no smallest one to use as a threshold"
        )
    return float(stated.min())


def event_thresholds(surge_events: pd.DataFrame, rain_events: pd.DataFrame) -> EventThresholds:
    """The thresholds the observed events state: the smallest surge peak and the smallest rain depth.

    `surge_events` holds a `surge_peak_ft` column and `rain_events` a `precip_depth_mm` column, one row per observed event.
    """
    for table, column, role in ((surge_events, SURGE_COLUMN, "surge"), (rain_events, RAIN_COLUMN, "rain")):
        if column not in table.columns:
            raise KeyError(f"the observed {role} events hold no {column!r} column: they hold {list(table.columns)}")
    return EventThresholds(
        surge_peak_ft=_smallest(surge_events[SURGE_COLUMN], "surge"),
        rain_depth_mm=_smallest(rain_events[RAIN_COLUMN], "rain"),
    )


def label_events(events: pd.DataFrame, thresholds: EventThresholds) -> pd.DataFrame:
    """`events` with a boolean `rain_event`, `surge_event` and `compound_event` column added, against `thresholds`."""
    for column in (SURGE_COLUMN, RAIN_COLUMN):
        if column not in events.columns:
            raise KeyError(f"the events hold no {column!r} column: they hold {list(events.columns)}")
    labelled = events.copy()
    surge = labelled[SURGE_COLUMN] >= thresholds.surge_peak_ft
    rain = labelled[RAIN_COLUMN] >= thresholds.rain_depth_mm
    labelled["rain_event"] = rain
    labelled["surge_event"] = surge
    labelled["compound_event"] = surge & rain
    return labelled


def label_event_types(
    events_by_type: Mapping[str, pd.DataFrame], thresholds: EventThresholds
) -> dict[str, pd.DataFrame]:
    """Each event type's table labelled against the same thresholds, in the order given."""
    return {name: label_events(table, thresholds) for name, table in events_by_type.items()}


__all__ = [
    "LABEL_COLUMNS",
    "EventThresholds",
    "event_thresholds",
    "label_event_types",
    "label_events",
]
