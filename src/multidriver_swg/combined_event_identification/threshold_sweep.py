"""The threshold sweep: each variable's selection run on each source at every candidate threshold.

`compose_threshold_sweep` builds the record a threshold is judged on and `write_threshold_sweep` writes it as
`threshold_sweep.json`. The record is variable, then source, then one `{threshold, events, events_per_year}` entry per
candidate threshold in ascending order. An entry is the variable's configured method run on that source with only its
threshold replaced, so a count here is the count a run stating that threshold makes before its exclusions.

The candidates are the configuration's `threshold_sweep` values and the configured threshold. A variable whose method
states no threshold, a count or return-period method, is left out, because it has no threshold to choose.

On the pre-refactor side, a source has no entry at a threshold where the legacy selection cannot produce a count: where
the rain selection stops without finding a start for an event (its `start NaT` error) or the surge selection reads past
the end of its event boundaries (its `IndexError`, as on a record that opens or ends above the legacy event limit). Any
other error is raised. A rain source also has no entry at a threshold at or below a burst that opens its record with no
dry stretch before it, because the legacy rain selection does not finish once it picks that burst. It can end before it
picks the burst, as when it stops after cutting an event longer than its 48-hour event limit down to that limit, so this
leaves out some thresholds it would count.
"""

from __future__ import annotations

import json
from collections.abc import Mapping, Sequence
from dataclasses import replace
from pathlib import Path

import pandas as pd

from multidriver_swg.combined_event_identification.configuration import RAIN, SURGE, EventDefinitionConfiguration
from multidriver_swg.combined_event_identification.criterion import DAYS_PER_YEAR
from multidriver_swg.combined_event_identification.rain_selection import (
    LEGACY_RAIN,
    RAIN_METHODS,
    Threshold,
    select_rain_events,
)
from multidriver_swg.combined_event_identification.source_documents import PreSelectionDocument
from multidriver_swg.combined_event_identification.surge_selection import (
    SURGE_METHODS,
    PeakThreshold,
    select_surge_events,
)
from multidriver_swg.dispatch import SideSelection, side_for
from multidriver_swg.observed_record_assembly.calendar import product_calendar
from multidriver_swg.pairs import PRE_REFACTOR

__all__ = ["compose_threshold_sweep", "write_threshold_sweep"]

# Each variable's threshold stop rule, method registry and selection entry.
_VARIABLES = (
    (RAIN, Threshold, RAIN_METHODS, select_rain_events),
    (SURGE, PeakThreshold, SURGE_METHODS, select_surge_events),
)


def compose_threshold_sweep(
    pre_selection: PreSelectionDocument,
    configuration: EventDefinitionConfiguration,
    side_selection: SideSelection,
) -> dict[str, dict[str, list[dict[str, float]]]]:
    """Count each source's events at every candidate threshold of each variable whose method states a threshold.

    `events_per_year` divides `events` by the source's covered years: the days on which its series holds a reading,
    in years of 365.25 days.
    """
    # A count is of what the method returns. The exclusions are cleared because a listed identifier that names no event
    # at another threshold is refused by the selection.
    unexcluded = replace(configuration, exclusion_percent_missing=None, exclusion_identifiers=())
    record: dict[str, dict[str, list[dict[str, float]]]] = {}
    for variable, stop_rule_type, methods, select in _VARIABLES:
        method = getattr(configuration, f"{variable}_method")
        tables = getattr(configuration, f"{variable}_method_parameters")
        parameters = tables.get(method)
        stop_rule = getattr(parameters, "stop_rule", None)
        if not isinstance(stop_rule, stop_rule_type):
            continue
        legacy = side_for(methods.pair(method), side_selection) == PRE_REFACTOR
        legacy_rain = legacy and variable == RAIN
        legacy_surge = legacy and variable == SURGE
        trials = {
            value: replace(
                unexcluded,
                **{
                    f"{variable}_method_parameters": {
                        **tables,
                        method: replace(parameters, stop_rule=stop_rule_type(value)),
                    }
                },
            )
            for value in sorted({*getattr(configuration, f"{variable}_threshold_sweep"), stop_rule.value})
        }
        sources: dict[str, list[dict[str, float]]] = {}
        for source, document in getattr(pre_selection, variable).items():
            series = document.to_series()
            years = float(product_calendar(series.to_frame(variable), (variable,)).sum()) / DAYS_PER_YEAR
            opening = (
                _legacy_opening_depth(series, document.step, parameters.threshold_duration) if legacy_rain else None
            )
            entries: list[dict[str, float]] = []
            for value, trial in trials.items():
                # The legacy rain loop never ends at a level no rain total can be below. It also never ends once it
                # picks the record's opening burst at a level the burst reaches: it finds no start for it, removes
                # nothing and picks it again. It can end before that pick, and such a level is left out all the same.
                if legacy_rain and (value <= 0 or opening >= value):
                    continue
                # The legacy surge selection fails on a level the record never reaches, where the count is zero.
                if variable == SURGE and not series.max() >= value:
                    events = 0
                else:
                    try:
                        events = len(select(series, trial, source, side_selection).result.events)
                    except ValueError as error:
                        # The legacy rain loop states no start where it cannot take an event, so it has no count here.
                        if not (legacy_rain and str(error).startswith("start NaT ")):
                            raise
                        continue
                    except IndexError as error:
                        # The legacy surge loop finds no boundary on one side of a peak, so it has no count here.
                        if not (legacy_surge and str(error).endswith("is out of bounds for axis 0 with size 0")):
                            raise
                        continue
                entries.append({"threshold": value, "events": events, "events_per_year": events / years})
            sources[source] = entries
        record[variable] = sources
    return record


def _legacy_opening_depth(series: pd.Series, step: pd.Timedelta, duration: pd.Timedelta) -> float:
    """The largest window depth, in millimetres, the legacy rain loop reads before the record's first dry window.

    NaN where the record has a dry window before any rain. No event can be taken from the windows before the first dry
    one, so their depths stay as read here until the loop picks the largest of them. The window sums are the legacy
    selection's own.
    """
    depth = series * (step / pd.Timedelta("1h"))
    if LEGACY_RAIN.assign_zero_to_missing:
        depth = depth.fillna(0)
    hours = int(duration / pd.Timedelta("1h"))
    window = depth.rolling(f"{hours}h", min_periods=int(hours / (step / pd.Timedelta("1h"))), closed="left")
    sums = window.sum().dropna()
    return float(sums[(sums == 0).cumsum() == 0].max())


def write_threshold_sweep(path: str | Path, record: Mapping[str, Mapping[str, Sequence[Mapping[str, float]]]]) -> None:
    """Write `record` as `threshold_sweep.json`, refusing a NaN or an infinity."""
    Path(path).write_text(json.dumps(record, indent=2, allow_nan=False) + "\n", encoding="utf-8")
