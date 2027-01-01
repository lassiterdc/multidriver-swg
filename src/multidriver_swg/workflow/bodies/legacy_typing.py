"""Feed the pre-refactor side of `combined-event-identification.simulated-type` from the current event set.

The legacy re-classification reads a table carrying `precip_depth_mm` and `surge_peak_ft`, and two observed event
tables it takes its thresholds from: the smallest surge peak of the surge events and the smallest rain depth of the
rain events. A row carries the statistics of its class under their modelled names, so the rain depth is the statistic
the rain criterion reads and the surge peak the statistic the surge criterion reads. A criterion over several
statistics states no one depth or peak, and is refused.
"""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence

import pandas as pd

from multidriver_swg.combined_event_identification.criterion import AllOf, AnyOf, Pair
from multidriver_swg.combined_event_identification.event_set import EventSetEvent
from multidriver_swg.combined_event_identification.pairing import event_type
from multidriver_swg.combined_event_identification.predicates import RAIN_COLUMN, SURGE_COLUMN, TypingBasis
from multidriver_swg.combined_event_identification.statistics import StatisticKey

RAIN = "rain"
SURGE = "surge"

Criterion = Pair | AnyOf | AllOf
TypingFunction = Callable[[pd.DataFrame, TypingBasis], pd.DataFrame]
KeyReader = Callable[[str, str], "tuple[str | None, StatisticKey | None]"]


class LegacyTypingError(ValueError):
    """Events or criteria the legacy re-classification cannot be fed from."""


def _single_key(criterion: Criterion, variable: str) -> StatisticKey:
    keys: set[StatisticKey] = set()
    pending = [criterion]
    while pending:
        node = pending.pop()
        if isinstance(node, Pair):
            keys.add(node.statistic)
        else:
            pending.extend(node.members)
    if len(keys) != 1:
        raise LegacyTypingError(
            f"the {variable} criterion reads {sorted(map(str, keys))}: the pre-refactor side of the simulated-type pair "
            "types each event by one statistic of each variable"
        )
    return keys.pop()


def legacy_typing(
    typing_function: TypingFunction,
    events: Sequence[EventSetEvent],
    rain_criterion: Criterion,
    surge_criterion: Criterion,
    key_of: KeyReader,
) -> Callable[[pd.DataFrame, Mapping[str, StatisticKey], Mapping[str, StatisticKey]], pd.DataFrame]:
    """A typer of `(frame, rain_columns, surge_columns)` that runs the pre-refactor `typing_function` on `events`.

    `key_of(name, event_class)` gives the variable and statistic key an observed event's statistic name states. The
    result is the legacy side's table with its three label columns, and `event_type`, the label their two flags state.
    """
    keys = {RAIN: _single_key(rain_criterion, RAIN), SURGE: _single_key(surge_criterion, SURGE)}
    columns = {RAIN: RAIN_COLUMN, SURGE: SURGE_COLUMN}
    observed: dict[str, list[float]] = {RAIN: [], SURGE: []}
    for event in events:
        if event.event_class not in observed:
            continue
        for name, value in event.statistics.items():
            variable, key = key_of(name, event.event_class)
            if variable == event.event_class and key == keys[variable] and value is not None:
                observed[variable].append(float(value))
    basis = TypingBasis(
        observed_rain_events=pd.DataFrame({RAIN_COLUMN: observed[RAIN]}, dtype=float),
        observed_surge_events=pd.DataFrame({SURGE_COLUMN: observed[SURGE]}, dtype=float),
    )

    def typed(
        frame: pd.DataFrame,
        rain_columns: Mapping[str, StatisticKey],
        surge_columns: Mapping[str, StatisticKey],
    ) -> pd.DataFrame:
        table = pd.DataFrame(index=frame.index)
        for variable, mapping in ((RAIN, rain_columns), (SURGE, surge_columns)):
            name = next((column for column, key in mapping.items() if key == keys[variable]), None)
            table[columns[variable]] = frame[name].astype(float) if name in frame.columns else float("nan")
        labelled = typing_function(table, basis)
        labels = [
            event_type(bool(rain), bool(surge))
            for rain, surge in zip(labelled["rain_event"], labelled["surge_event"], strict=True)
        ]
        labelled["event_type"] = pd.Series(
            [None if label is None else label.value for label in labels], index=frame.index, dtype=object
        )
        return labelled

    return typed
