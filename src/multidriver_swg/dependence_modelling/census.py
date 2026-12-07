"""The census of the events a joint-model fit leaves out: how many, and whether they look like the events it keeps.

A class's vine is fitted to its complete events, the events with every modelled statistic observed. The event set keeps
every event, with the statistics it observed and the ones it missed, so the events the fit leaves out are known. This
module counts them and compares them with the events kept. It reads the event set beside the copula input and changes
neither: no event is dropped, imputed or reweighted, and the table the vine is fitted to stays the copula input.

WHAT IT PUBLISHES, per class:
- the number of events, the number fitted, and their ratio, the variance-inflation factor: the factor by which the sample
  would grow if no event were left out;
- for each statistic, the number of incomplete events that lack it;
- for each statistic observed among both the incomplete and the complete events, the two-sample Kolmogorov-Smirnov
  distance and its exact p-value between the incomplete events' values and the complete events', with the number of
  incomplete events that observed it beside them, because a distance from two or three events says little.

WHAT IT DOES NOT SAY. Finding no difference between the two groups does not establish that the missing values are
ignorable, because a comparison can only see the values that were observed, and the record carries that sentence.

THE COUNT FITTED IS CHECKED, not read. The events a class's table was cut from are the complete events of the event
set in the event set's order, so the census compares the identifiers of those events with the identifiers of the table's
rows and refuses a table cut from other events or in another order. A record is written only when its count fitted is the
number of rows of the table the vine is fitted to.
"""

from __future__ import annotations

import json
import math
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import numpy as np
from scipy import stats

from multidriver_swg.dependence_modelling.fit_input import ClassFitInput

NON_IGNORABILITY_SENTENCE = (
    "A comparison that finds no difference between the incomplete and the complete events does not establish "
    "that the missing values are ignorable."
)


class CensusError(ValueError):
    """An event set that cannot be read, or a census that cannot be published, with the class and counts in its message."""


@dataclass(frozen=True)
class MissingnessComparison:
    """The incomplete events' values of one statistic against the complete events' values of it."""

    ks_distance: float
    p_value: float
    n_incomplete: int
    n_complete: int


@dataclass(frozen=True)
class ClassCensus:
    """The census of one class."""

    event_class: str
    n_events: int
    n_fitted: int
    incomplete_per_statistic: Mapping[str, int]
    comparisons: Mapping[str, MissingnessComparison]

    @property
    def variance_inflation_factor(self) -> float:
        """The number of events over the number fitted."""
        return self.n_events / self.n_fitted


@dataclass(frozen=True)
class _Event:
    identifier: str
    event_class: str
    values: Mapping[str, float | None]


def _observed(value: object, where: str) -> float | None:
    """The value of a statistic of an event, or None when the event missed it."""
    if value is None:
        return None
    if isinstance(value, bool) or not isinstance(value, int | float):
        raise CensusError(f"{where} is {value!r}, which is neither a number nor null")
    if math.isnan(value):
        return None
    if math.isinf(value):
        raise CensusError(f"{where} is {value!r}, which is not finite")
    return float(value)


def read_event_set(path: str | Path) -> tuple[_Event, ...]:
    """The events of `event_set.json` in file order, each with its class and the value or absence of every statistic it names.

    The file is `{"events": [{"id", "class", "statistics": {statistic: value or null}}]}`; a statistic the event does
    not list is missing, exactly as one listed as null is.
    """
    try:
        document = json.loads(Path(path).read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as error:
        raise CensusError(f"event_set {str(path)!r} cannot be read as JSON: {error}") from error
    raw = document.get("events") if isinstance(document, dict) else None
    if not isinstance(raw, list):
        raise CensusError(f"event_set {str(path)!r} holds no 'events' list")
    events, seen = [], set()
    for position, item in enumerate(raw):
        if not isinstance(item, dict) or not isinstance(item.get("statistics"), dict):
            raise CensusError(
                f"event_set event {position} is {item!r}: it is an object with 'id', 'class' and 'statistics'"
            )
        identifier, event_class = item.get("id"), item.get("class")
        if not isinstance(identifier, str) or not identifier or not isinstance(event_class, str) or not event_class:
            raise CensusError(f"event_set event {position} names no id and class: it is {item!r}")
        if identifier in seen:
            raise CensusError(f"event_set names the event {identifier!r} more than once")
        seen.add(identifier)
        values = {
            name: _observed(value, f"event {identifier!r} statistic {name!r}")
            for name, value in item["statistics"].items()
        }
        events.append(_Event(identifier, event_class, values))
    return tuple(events)


def _class_census(fit_input: ClassFitInput, events: tuple[_Event, ...]) -> ClassCensus:
    event_class, statistics = fit_input.event_class, fit_input.statistics
    own = [event for event in events if event.event_class == event_class]
    complete = [event for event in own if all(event.values.get(name) is not None for name in statistics)]
    incomplete = [event for event in own if event not in complete]
    if not complete:
        raise CensusError(
            f"class {event_class!r}: the event set holds {len(own)} events and none is complete, so nothing is fitted"
        )
    kept = tuple(event.identifier for event in complete)
    if kept != fit_input.events:
        raise CensusError(
            f"class {event_class!r}: the copula input's {fit_input.count} rows are not the {len(kept)} complete events of "
            "the event set in the event set's order; the table was cut from other events or in another order"
        )
    lacking = {name: sum(event.values.get(name) is None for event in incomplete) for name in statistics}
    comparisons = {}
    for name in statistics:
        outside = np.array([event.values[name] for event in incomplete if event.values.get(name) is not None])
        if outside.size == 0:
            continue
        inside = np.array([event.values[name] for event in complete])
        result = stats.ks_2samp(outside, inside, method="exact")
        comparisons[name] = MissingnessComparison(
            ks_distance=float(result.statistic),
            p_value=float(result.pvalue),
            n_incomplete=int(outside.size),
            n_complete=int(inside.size),
        )
    return ClassCensus(event_class, len(own), len(complete), lacking, comparisons)


def build_census(event_set: str | Path, fit_inputs: Mapping[str, ClassFitInput]) -> dict[str, ClassCensus]:
    """The census of every class of `fit_inputs`, read from the event set at `event_set`."""
    events = read_event_set(event_set)
    return {name: _class_census(fit_input, events) for name, fit_input in fit_inputs.items()}


def census_record(census: Mapping[str, ClassCensus]) -> dict[str, Any]:
    """The JSON-ready record of a census: one object per class, and the sentence a reader must not skip."""
    return {
        "non_ignorability": NON_IGNORABILITY_SENTENCE,
        "classes": {
            name: {
                "n_events": value.n_events,
                "n_fitted": value.n_fitted,
                "variance_inflation_factor": value.variance_inflation_factor,
                "incomplete_per_statistic": dict(value.incomplete_per_statistic),
                "comparisons": {
                    statistic: {
                        "ks_distance": comparison.ks_distance,
                        "p_value": comparison.p_value,
                        "n_incomplete": comparison.n_incomplete,
                        "n_complete": comparison.n_complete,
                    }
                    for statistic, comparison in value.comparisons.items()
                },
            }
            for name, value in census.items()
        },
    }


def write_census(path: str | Path, census: Mapping[str, ClassCensus], fit_inputs: Mapping[str, ClassFitInput]) -> None:
    """Write the census, refusing unless each class's count fitted is the number of rows of its fit table.

    The bytes are `json.dumps` with sorted keys and two-space indents, plus one trailing newline.
    """
    if set(census) != set(fit_inputs):
        raise CensusError(
            f"the census holds the classes {sorted(census)} and the fit inputs {sorted(fit_inputs)}: they are the same classes"
        )
    for name, value in census.items():
        rows = fit_inputs[name].table.shape[0]
        if value.n_fitted != rows:
            raise CensusError(
                f"class {name!r}: the census counts {value.n_fitted} events fitted and the table has {rows} rows"
            )
    Path(path).write_text(json.dumps(census_record(census), indent=2, sort_keys=True) + "\n", encoding="utf-8")
