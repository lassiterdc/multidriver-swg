"""What type a simulated event is, by the criterion the observed events are typed with, and by the legacy thresholds.

An event is typed by two per-variable verdicts: the rain criterion and the surge criterion each select it or do not, and
`pairing.event_type` is the one site that maps the two verdicts to a type, so the observed events a fit is made on and the
events a generator draws are typed by one precedence and, on the current side, by one pair of criteria. The observed-side
predicate this module publishes is that labelling, `event_type`, imported from `pairing` and never restated here.

The pair `combined-event-identification.simulated-type` has two sides over one signature, `(events, basis)`, where
`events` is a table of simulated events and `basis` is a `TypingBasis`:

* The pre-refactor side, `legacy_simulated_type`, is the legacy re-classification. A simulated event is a surge event when
  its surge peak reaches the smallest peak the observed surge events had, a rain event when its rain depth reaches the
  smallest depth the observed rain events had, and a combined event when it is both. The two thresholds are read off the
  observed event tables of the basis and nothing else: `event_thresholds` takes the surge events' peaks and the rain
  events' depths, and `label_events` takes the table to label and the thresholds. A value that EQUALS its threshold
  reaches it, so the observed event with the smallest peak is itself a surge event. A value that is missing reaches
  nothing: a comparison with a missing value is false, so an event whose peak or depth is missing is not labelled by that
  variable, and the combined label needs both. An observed table with no event states no threshold and is refused,
  because a minimum of nothing is not a number a label could be compared against. It returns a copy of the events with
  the three legacy label columns added and changes nothing in the table it is given.
* The current side, `simulated_type`, derives no threshold from events. It reads each variable's resolved criterion, the
  one the observed events were selected with, over the statistic vector of each event, through `simulated_typing`, which
  is a function of two statistic vectors and the two criteria alone: it returns the rain verdict, the surge verdict and
  the label `event_type` gives their two flags, so an observed event and a simulated event with the same statistics
  receive the same label. The basis maps the columns of the events table to the statistics each criterion reads. The
  result is a copy of the events with a boolean column per variable, a boolean column for both, and the label.

The legacy column names, which an equivalence test compares, are kept on the pre-refactor side only.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field

import pandas as pd

from multidriver_swg.combined_event_identification.criterion import AllOf, AnyOf, Pair, Verdict, evaluate
from multidriver_swg.combined_event_identification.pairing import EventType, event_type
from multidriver_swg.combined_event_identification.statistics import StatisticKey
from multidriver_swg.pairs import pair_side

__all__ = [
    "CURRENT_LABEL_COLUMNS",
    "LABEL_COLUMNS",
    "EventThresholds",
    "SimulatedTyping",
    "TypingBasis",
    "event_thresholds",
    "event_type",
    "label_events",
    "legacy_simulated_type",
    "simulated_type",
    "simulated_typing",
]

PAIR = "combined-event-identification.simulated-type"

SURGE_COLUMN = "surge_peak_ft"
RAIN_COLUMN = "precip_depth_mm"
LABEL_COLUMNS = ("rain_event", "surge_event", "compound_event")  # legacy column name (G1Q1)
CURRENT_LABEL_COLUMNS = ("rain_event", "surge_event", "combined_event", "event_type")

Criterion = Pair | AnyOf | AllOf


@dataclass(frozen=True)
class EventThresholds:
    """The two levels an event reaches to be a surge event and a rain event: the peak in feet and the depth in millimetres."""

    surge_peak_ft: float
    rain_depth_mm: float


@dataclass(frozen=True, eq=False)
class TypingBasis:
    """What each side of the simulated-type pair reads besides the events it types.

    The pre-refactor side reads `observed_rain_events` and `observed_surge_events`, the observed event tables its two
    thresholds come from, and nothing else. The current side reads `rain_criterion` and `surge_criterion`, the resolved
    criteria the observed events were selected with, and `rain_columns` and `surge_columns`, which map a column of the
    events table to the `StatisticKey` it holds for that variable (a key carries no variable, so each variable has its
    own map), and nothing else. A side refuses a basis that does not hold what it reads, naming the missing field.
    """

    observed_rain_events: pd.DataFrame | None = None
    observed_surge_events: pd.DataFrame | None = None
    rain_criterion: Criterion | None = None
    surge_criterion: Criterion | None = None
    rain_columns: Mapping[str, StatisticKey] = field(default_factory=dict)
    surge_columns: Mapping[str, StatisticKey] = field(default_factory=dict)


@dataclass(frozen=True)
class SimulatedTyping:
    """The typing of one event by two criteria: each variable's verdict, and the type their two flags state.

    `label` is `None` when neither criterion selects the event. A verdict's `unevaluated` pairs are the statistics the
    event's vector stated no value for, so a caller counting events with an undefined entry reads them here.
    """

    rain: Verdict
    surge: Verdict
    label: EventType | None


def simulated_typing(
    rain_vector: Mapping[StatisticKey, float | None],
    surge_vector: Mapping[StatisticKey, float | None],
    *,
    rain_criterion: Criterion,
    surge_criterion: Criterion,
) -> SimulatedTyping:
    """Type an event from its rain and surge statistic vectors by the two resolved criteria alone.

    The rain criterion is evaluated over `rain_vector` and the surge criterion over `surge_vector`, each once, and the
    label is `event_type` of the two verdicts' `selected` flags: a vector that reaches only the rain criterion is typed
    rain, one that reaches only the surge criterion surge, one that reaches both combined and one that reaches neither
    none. The function takes no observed event table and derives no threshold from any event.
    """
    rain = evaluate(rain_criterion, rain_vector)
    surge = evaluate(surge_criterion, surge_vector)
    return SimulatedTyping(rain=rain, surge=surge, label=event_type(rain.selected, surge.selected))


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
    """`events` with a boolean `rain_event`, `surge_event` and legacy combined-event column added, against `thresholds`."""
    for column in (SURGE_COLUMN, RAIN_COLUMN):
        if column not in events.columns:
            raise KeyError(f"the events hold no {column!r} column: they hold {list(events.columns)}")
    labelled = events.copy()
    surge = labelled[SURGE_COLUMN] >= thresholds.surge_peak_ft
    rain = labelled[RAIN_COLUMN] >= thresholds.rain_depth_mm
    labelled["rain_event"] = rain
    labelled["surge_event"] = surge
    labelled["compound_event"] = surge & rain  # legacy column name (G1Q1)
    return labelled


def _required(value: object, name: str, side: str) -> None:
    """Refuse a basis that holds no `name`, which the `side` of the pair reads."""
    if value is None:
        raise ValueError(f"the typing basis holds no {name}, which the {side} side of the simulated-type pair reads")


@pair_side(pair="combined-event-identification.simulated-type", side="pre_refactor")
def legacy_simulated_type(events: pd.DataFrame, basis: TypingBasis) -> pd.DataFrame:
    """The legacy re-classification: `events` labelled against the smallest observed surge peak and rain depth.

    The thresholds are read from the basis's observed event tables, and the result is a copy of `events` with the three
    legacy label columns, in the order `LABEL_COLUMNS` states, added.
    """
    _required(basis.observed_surge_events, "observed surge events", "pre-refactor")
    _required(basis.observed_rain_events, "observed rain events", "pre-refactor")
    thresholds = event_thresholds(basis.observed_surge_events, basis.observed_rain_events)
    return label_events(events, thresholds)


def _criterion_keys(criterion: Criterion) -> list[StatisticKey]:
    """Every statistic key a criterion reads, in its own order and without repeats."""
    if isinstance(criterion, Pair):
        return [criterion.statistic]
    found: list[StatisticKey] = []
    for member in criterion.members:
        for key in _criterion_keys(member):
            if key not in found:
                found.append(key)
    return found


def _vectors(
    events: pd.DataFrame, columns: Mapping[str, StatisticKey], variable: str, criterion: Criterion
) -> list[dict[StatisticKey, float | None]]:
    """One statistic vector per event for `variable`, a missing value read as a statistic the record does not state.

    A key the criterion reads that no column of the map holds is refused by name, because an event typed without it
    would read as untyped and no longer as the observed events were typed.
    """
    unmapped = [key for key in _criterion_keys(criterion) if key not in columns.values()]
    if unmapped:
        raise ValueError(
            f"the {variable} criterion reads {[str(key) for key in unmapped]}, which no column of the typing basis maps"
        )
    missing = [column for column in columns if column not in events.columns]
    if missing:
        raise KeyError(
            f"the events hold no {missing} column for the {variable} criterion: they hold {list(events.columns)}"
        )
    values = {key: events[column].astype(float).tolist() for column, key in columns.items()}
    return [
        {key: (None if pd.isna(series[row]) else series[row]) for key, series in values.items()}
        for row in range(len(events))
    ]


@pair_side(pair="combined-event-identification.simulated-type", side="current")
def simulated_type(events: pd.DataFrame, basis: TypingBasis) -> pd.DataFrame:
    """`events` typed by the basis's two resolved criteria, each event read as a rain vector and a surge vector.

    The result is a copy of `events` with the columns of `CURRENT_LABEL_COLUMNS` added: `rain_event` and `surge_event`
    are the two verdicts' flags, `combined_event` is both, and `event_type` is the label's text, or a missing value when
    neither criterion selects the event. No threshold is derived from any event of the table.
    """
    _required(basis.rain_criterion, "rain criterion", "current")
    _required(basis.surge_criterion, "surge criterion", "current")
    rain_vectors = _vectors(events, basis.rain_columns, "rain", basis.rain_criterion)
    surge_vectors = _vectors(events, basis.surge_columns, "surge", basis.surge_criterion)
    typings = [
        simulated_typing(rain, surge, rain_criterion=basis.rain_criterion, surge_criterion=basis.surge_criterion)
        for rain, surge in zip(rain_vectors, surge_vectors, strict=True)
    ]
    typed = events.copy()
    typed["rain_event"] = pd.Series([typing.rain.selected for typing in typings], index=events.index, dtype=bool)
    typed["surge_event"] = pd.Series([typing.surge.selected for typing in typings], index=events.index, dtype=bool)
    typed["combined_event"] = typed["rain_event"] & typed["surge_event"]
    typed["event_type"] = pd.Series(
        [None if typing.label is None else typing.label.value for typing in typings], index=events.index, dtype=object
    )
    return typed
