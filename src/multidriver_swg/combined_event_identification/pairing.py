"""How a product's rain events and the surge events are joined into combined events, and what type an event is.

A combined event is an output event of a combination rule whose members include at least one rain event and one surge
event, or a single-driver event that the other variable's criterion promotes. Joining the two variables' events is a
decision a scientist may make in more than one defensible way, so it is a methodological route: `COMBINATION_RULES` is a
registry built with the same `register_method` decorator the selection registries use, and its selection policy is
SELECTION REQUIRED, so a configuration that names no rule, or one this registry does not hold, is refused by
`read_configuration` and no default is applied. Two rules ship:

* `time_step_overlap` joins a rain event and a surge event whose spans overlap or touch, chains the joins transitively,
  and states one combined event spanning the union of its members. The position of the surge peak is not read, so the
  result does not depend on where a surge event peaks.
* `surge_peak_within` joins a surge event to a rain event only when the surge event's peak step lies inside the rain
  event's span. The joined span is the union of its members. A rain event that overlaps a joined span is merged into it, so output events
  that include a combined event never share time steps.

Both rules take the `SelectionResult` of one product's rain events and the one surge `SelectionResult`, and return
`CombinedEvents`: one row per output event with its span, the identifiers of its member rain and surge events, and its
co-occurrence flags. A rain event no rule joined is a rain event and a surge event no rule joined is a surge event; the
type a row carries is read from its flags by `event_type`, which is the only site mapping two per-variable flags to a
type, so the observed labelling and the simulated labelling read one precedence: combined before surge before rain.

The pair `combined-event-identification.event-combination` has the legacy pairing function as its pre-refactor side,
`legacy_event_combination`, with the legacy DataFrame contract, and the configured combination rule as its current side,
`combine_events`. The legacy function's two column names for a multi-driver event are reproduced where the equivalence
test compares them, each such line carrying the comment `# legacy column name (G1Q1)`.
"""

from __future__ import annotations

import enum
import math
from collections.abc import Callable, Iterator, Mapping, Sequence
from dataclasses import dataclass

import numpy as np
import pandas as pd

from multidriver_swg.combined_event_identification.criterion import (
    AllOf,
    AnyOf,
    MethodRegistry,
    Pair,
    SelectionResult,
    Verdict,
    evaluate,
    register_method,
)
from multidriver_swg.combined_event_identification.independence import Event
from multidriver_swg.combined_event_identification.statistics import (
    PEAK,
    WINDOW_MEAN,
    EventStatistics,
    StatisticKey,
    event_statistics,
    legacy_event_statistics,
)
from multidriver_swg.pairs import pair_side

__all__ = [
    "COMBINATION_RULES",
    "SURGE_PEAK_WITHIN",
    "TIME_STEP_OVERLAP",
    "CombinedEvent",
    "CombinedEventRecord",
    "CombinedEventTable",
    "CombinedEvents",
    "EventType",
    "RuleParameters",
    "combine_events",
    "combined_event_statistics",
    "event_type",
    "legacy_combined_event_statistics",
    "legacy_event_combination",
]

PAIR = "combined-event-identification.event-combination"

TIME_STEP_OVERLAP = "time_step_overlap"
SURGE_PEAK_WITHIN = "surge_peak_within"

# The identifier prefix of an output event that joins members: a lone rain or surge event keeps its own identifier.
COMBINED_PREFIX = "combined"


class EventType(enum.Enum):
    """The type of an event: `RAIN` or `SURGE` when one variable's criterion is reached, `COMBINED` when both are."""

    RAIN = "rain"
    SURGE = "surge"
    COMBINED = "combined"


def event_type(rain_reached: bool, surge_reached: bool) -> EventType | None:
    """The type two per-variable flags state, or `None` when neither is reached.

    This is the only site that maps the two flags to a type. The precedence is combined before surge before rain, the
    order the legacy classification tested them in; with two flags the precedence decides nothing a table could not
    read, and it is stated here so that a third driver's flag has one place to be ordered.
    """
    if rain_reached and surge_reached:
        return EventType.COMBINED
    if surge_reached:
        return EventType.SURGE
    if rain_reached:
        return EventType.RAIN
    return None


@dataclass(frozen=True)
class RuleParameters:
    """The parameters of a combination rule, which no shipped rule states: a rule is selected by its name alone."""


@dataclass(frozen=True)
class CombinedEvent:
    """One output event of a combination rule: its span, its members and its co-occurrence flags.

    `rain_events` and `surge_events` are the identifiers of the member events the rule joined, in time order. The
    co-occurrence flags are read from them: `has_rain` when a rain event is a member, `has_surge` when a surge event is,
    and `combined` when both are. A row with no member of either variable is refused, as is a span that runs backwards.
    """

    identifier: str
    start: pd.Timestamp
    end: pd.Timestamp
    rain_events: tuple[str, ...]
    surge_events: tuple[str, ...]

    def __post_init__(self) -> None:
        """Refuse an event with no member and a span that runs backwards."""
        if not self.rain_events and not self.surge_events:
            raise ValueError(f"event {self.identifier!r} has no member: an output event joins at least one event")
        if self.end < self.start:
            raise ValueError(f"event {self.identifier!r} ends at {self.end}, before it starts at {self.start}")
        object.__setattr__(self, "rain_events", tuple(self.rain_events))
        object.__setattr__(self, "surge_events", tuple(self.surge_events))

    @property
    def has_rain(self) -> bool:
        """Whether a rain event is a member."""
        return bool(self.rain_events)

    @property
    def has_surge(self) -> bool:
        """Whether a surge event is a member."""
        return bool(self.surge_events)

    @property
    def combined(self) -> bool:
        """Whether both a rain event and a surge event are members."""
        return self.has_rain and self.has_surge

    @property
    def type(self) -> EventType:
        """The type the member flags state."""
        found = event_type(self.has_rain, self.has_surge)
        assert found is not None  # a row holds a member, so one flag is set
        return found


@dataclass(frozen=True)
class CombinedEvents:
    """The output events of one combination rule, in time order, and the rule that produced them."""

    rule: str
    events: tuple[CombinedEvent, ...]

    def __post_init__(self) -> None:
        """Refuse a repeated identifier, which would name two events one thing."""
        identifiers = [event.identifier for event in self.events]
        if len(set(identifiers)) != len(identifiers):
            repeated = sorted({name for name in identifiers if identifiers.count(name) > 1})
            raise ValueError(f"identifiers {repeated} are stated more than once: an event's identifier names one event")
        object.__setattr__(self, "events", tuple(self.events))

    def __len__(self) -> int:
        """How many output events there are."""
        return len(self.events)

    def __iter__(self) -> Iterator[CombinedEvent]:
        """The output events, in time order."""
        return iter(self.events)


COMBINATION_RULES = MethodRegistry()


def _no_statistics(parameters: object) -> tuple[StatisticKey, ...]:
    """A combination rule computes no statistic: it reads the spans of the events it is handed."""
    del parameters
    return ()


def _components(rain: SelectionResult, surge: SelectionResult, joined: Callable[[int, int], bool]) -> CombinedEvents:
    """The output events of the joins `joined(rain position, surge position)` states, chained transitively.

    A rain event and a surge event are linked when `joined` says so, and every set of events linked directly or through
    others is one output event spanning the union of its members. Rain events are linked to rain events only through a
    surge event, because the events of one product's selection are independent of each other.
    """
    rain_rows = rain.events
    surge_rows = surge.events
    parent = list(range(len(rain_rows) + len(surge_rows)))

    def find(index: int) -> int:
        """The root of `index`'s set, compressing the path walked."""
        while parent[index] != index:
            parent[index] = parent[parent[index]]
            index = parent[index]
        return index

    for r in range(len(rain_rows)):
        for s in range(len(surge_rows)):
            if joined(r, s):
                parent[find(r)] = find(len(rain_rows) + s)
    groups: dict[int, list[int]] = {}
    for index in range(len(parent)):
        groups.setdefault(find(index), []).append(index)
    events = []
    for members in groups.values():
        rows = [
            (rain_rows[i], True) if i < len(rain_rows) else (surge_rows[i - len(rain_rows)], False) for i in members
        ]
        rows.sort(key=lambda row: (row[0][1], row[0][2], row[0][0]))
        rain_ids = tuple(row[0][0] for row in rows if row[1])
        surge_ids = tuple(row[0][0] for row in rows if not row[1])
        start = min(row[0][1] for row in rows)
        end = max(row[0][2] for row in rows)
        identifier = rows[0][0][0] if len(rows) == 1 else f"{COMBINED_PREFIX}:{start.isoformat()}"
        events.append(CombinedEvent(identifier, start, end, rain_ids, surge_ids))
    events.sort(key=lambda event: (event.start, event.end, event.identifier))
    return CombinedEvents(rule="", events=_without_shared_steps(events, rain, surge))


def _without_shared_steps(
    events: list[CombinedEvent], rain: SelectionResult, surge: SelectionResult
) -> tuple[CombinedEvent, ...]:
    """`events` with every set that shares time steps merged into one event over the union of its members.

    A rule's joins can leave two output events that overlap or touch, such as a surge event joined to the rain event its
    peak lies in while it also spans a second rain event. Output events never overlap in time, so such events are merged
    by the same union rule, which is what the legacy merge loop did; the earliest-end departure is not kept. Two events of
    one driver each that share steps are not joined by a rule and stay apart, so only an overlap that involves a combined
    event is merged. `events` is in start order.
    """
    start_of = {identifier: start for identifier, start, _ in (*rain.events, *surge.events)}
    merged: list[CombinedEvent] = []
    for event in events:
        if merged and event.start <= merged[-1].end and (event.combined or merged[-1].combined):
            last = merged.pop()
            rain_ids = tuple(sorted({*last.rain_events, *event.rain_events}, key=lambda name: start_of[name]))
            surge_ids = tuple(sorted({*last.surge_events, *event.surge_events}, key=lambda name: start_of[name]))
            start = min(last.start, event.start)
            end = max(last.end, event.end)
            event = CombinedEvent(f"{COMBINED_PREFIX}:{start.isoformat()}", start, end, rain_ids, surge_ids)
        merged.append(event)
    return tuple(merged)


def _named(result: CombinedEvents, rule: str) -> CombinedEvents:
    """`result` stating the rule that produced it."""
    return CombinedEvents(rule=rule, events=result.events)


def _require_results(rain: object, surge: object) -> None:
    """Refuse a rain or a surge argument that is not the `SelectionResult` a rule reads."""
    for role, value in (("rain", rain), ("surge", surge)):
        if not isinstance(value, SelectionResult):
            raise ValueError(f"the {role} events are a {type(value).__name__}: a rule reads a SelectionResult")


@register_method(
    COMBINATION_RULES, name=TIME_STEP_OVERLAP, parameters=RuleParameters, statistics=_no_statistics, inputs=()
)
def time_step_overlap(rain: SelectionResult, surge: SelectionResult) -> CombinedEvents:
    """Join each rain event and surge event whose spans overlap or touch, chained transitively.

    A span runs from its start to its end instant, so two spans touch when one ends the instant the other starts. The
    position of a surge event's peak is not read.
    """
    _require_results(rain, surge)

    def joined(r: int, s: int) -> bool:
        """Whether rain event `r` and surge event `s` overlap or touch."""
        _, rain_start, rain_end = rain.events[r]
        _, surge_start, surge_end = surge.events[s]
        return rain_start <= surge_end and surge_start <= rain_end

    return _named(_components(rain, surge, joined), TIME_STEP_OVERLAP)


@register_method(
    COMBINATION_RULES, name=SURGE_PEAK_WITHIN, parameters=RuleParameters, statistics=_no_statistics, inputs=()
)
def surge_peak_within(rain: SelectionResult, surge: SelectionResult) -> CombinedEvents:
    """Join a surge event to a rain event only when the surge event's peak step lies inside the rain event's span.

    The peak step is the time step of the surge event's `peak` statistic in the surge result's statistics, which is the
    right edge of the step holding the peak, so the step lies inside a rain span `[start, end]` when its right edge is
    after the span's start and at or before its end. A surge event whose peak the record does not state has no peak step
    and joins no rain event. The joined span is the union of the members' spans, and a rain event it overlaps is merged in.
    """
    _require_results(rain, surge)
    key = StatisticKey(PEAK)
    peaks = [surge.statistics.step(start, key) for _, start, _ in surge.events]

    def joined(r: int, s: int) -> bool:
        """Whether surge event `s` peaks inside rain event `r`."""
        _, rain_start, rain_end = rain.events[r]
        peak = peaks[s]
        return peak is not None and rain_start < peak <= rain_end

    return _named(_components(rain, surge, joined), SURGE_PEAK_WITHIN)


@pair_side(pair="combined-event-identification.event-combination", side="current")
def combine_events(rain: SelectionResult, surge: SelectionResult, *, rule: str) -> CombinedEvents:
    """The combined events the configured combination `rule` makes of one product's rain events and the surge events.

    `rule` is a name `COMBINATION_RULES` holds; one it does not hold is refused with `UnknownMethodError` naming the rules
    it does. This side runs no rule of its own: the rule is the methodological route the configuration selected.
    """
    return COMBINATION_RULES.method(rule).function(rain, surge)


@pair_side(pair="combined-event-identification.event-combination", side="pre_refactor")
def legacy_event_combination(
    df_wlevel_event_tseries: pd.DataFrame,
    df_wlevel_event_summaries: pd.DataFrame,
    df_rainevent_tseries: pd.DataFrame,
    df_rainevent_summary: pd.DataFrame,
) -> pd.DataFrame:
    """The legacy pairing function, on the legacy frames, with the legacy result.

    For each rain event it finds the surge time steps inside the rain event's span, joins the rain event with each
    surge event holding one of them only when that surge event's peak step lies inside the rain event's span, and takes
    the span of the members as the union. Rain and surge events left unjoined are appended as events of one driver, and
    the table is then merged until no two events overlap. The merge keeps the earliest END of the overlapping events
    (`_utils.py:1765`), the result depends on where a surge event peaks when one surge event spans two rain events,
    an event table where events only touch raises (`_utils.py:1666`), and a table where every event overlaps another
    raises (`_utils.py:1782`): the pre-refactor side keeps all of this as the legacy text has it.

    The frames are the legacy ones: the surge series with its event and time index levels, the surge summaries indexed
    by event, the rain series and the rain summaries. The result has one row per event with `event_start`, `event_end`,
    the three flags and the two data-source columns; its flag column for an event of both drivers keeps the legacy name.
    """
    # define lists of the surge event IDs and rain event IDs that are being combined
    lst_surge_events_being_combined = []
    lst_rain_events_being_combined = []
    surge_event_datetimes = df_wlevel_event_tseries.reset_index().date_time
    rain_event_datetimes = df_rainevent_tseries.reset_index().date_time
    lst_combined_event_starts = []
    lst_combined_event_ends = []

    # for each rain event, determine the fraction of it that is contained within a surge event
    for _rain_event_id, rain_event in df_rainevent_summary.iterrows():
        # does this overlap at all with a surge event?
        rain_event_duration = rain_event.rain_event_end - rain_event.rain_event_start
        idx_overlap = (surge_event_datetimes >= rain_event.rain_event_start) & (
            surge_event_datetimes <= rain_event.rain_event_end
        )
        surge_event_datetimes_overlap = surge_event_datetimes[idx_overlap]
        if len(surge_event_datetimes_overlap) == 0:
            continue
        overlap_duration = surge_event_datetimes_overlap.iloc[-1] - surge_event_datetimes_overlap.iloc[0]
        frac_overlap = overlap_duration / rain_event_duration
        # if overlap is non-zero, combine them into a single event
        if frac_overlap > 0:
            # initialize event starts and ends
            combined_event_start = rain_event.rain_event_start
            combined_event_end = rain_event.rain_event_end
            # loop through each overlapping surge event and update event start and end times
            df_wlevel_event_tseries_subset = df_wlevel_event_tseries.loc[
                (slice(None), surge_event_datetimes_overlap), :
            ]
            # identify unique event IDs
            surge_event_ids_to_combine = df_wlevel_event_tseries_subset.reset_index().surge_event_id.unique()
            # see if there are any other rain events that these events span
            for surge_event_id in surge_event_ids_to_combine:
                surge_event = df_wlevel_event_summaries.loc[surge_event_id, :]
                # determine whether the peak surge event occurs during the rain event
                peak_surge_occurs_during_rain_event = (
                    surge_event["max_surge_tstep"] >= rain_event.rain_event_start
                ) and (surge_event["max_surge_tstep"] <= rain_event.rain_event_end)
                # if the peak surge does NOT occur during the rain event, do not combine them
                if not peak_surge_occurs_during_rain_event:
                    continue
                lst_surge_events_being_combined.append(surge_event_id)
                idx_overlap = (rain_event_datetimes >= surge_event.surge_event_start) & (
                    rain_event_datetimes <= surge_event.surge_event_end
                )
                rain_event_datetimes_overlap = rain_event_datetimes[idx_overlap]
                df_rainevent_tseries_subset = df_rainevent_tseries.loc[(slice(None), rain_event_datetimes_overlap), :]
                # identify unique event IDs
                rain_event_ids_with_overlap = df_rainevent_tseries_subset.reset_index().event_id.unique()
                for overlapping_rain_event_id in rain_event_ids_with_overlap:
                    overlapping_rain_event = df_rainevent_summary.loc[overlapping_rain_event_id]
                    lst_rain_events_being_combined.append(overlapping_rain_event_id)
                    combined_event_start = min(
                        [combined_event_start, surge_event.surge_event_start, overlapping_rain_event.rain_event_start]
                    )
                    combined_event_end = max(
                        [combined_event_end, surge_event.surge_event_end, overlapping_rain_event.rain_event_end]
                    )
        # the legacy crash on events that only touch: no overlap sets the start and end of this event (_utils.py:1666)
        lst_combined_event_starts.append(combined_event_start)
        lst_combined_event_ends.append(combined_event_end)

    df_combined_events = pd.DataFrame(
        {
            "combined_event_start": lst_combined_event_starts,
            "combined_event_end": lst_combined_event_ends,
            "surge_event": True,
            "rain_event": True,
        }
    )

    df_combined_events["compound"] = True  # legacy column name (G1Q1)
    df_combined_events["compound_event_duration"] = (  # legacy column name (G1Q1)
        df_combined_events.combined_event_end - df_combined_events.combined_event_start
    )

    # combine all event start and end times
    df_rainevent_summary_combined_events_removed = df_rainevent_summary[
        ~df_rainevent_summary.index.isin(lst_rain_events_being_combined)
    ].copy()
    df_wlevel_event_summaries_combined_events_removed = df_wlevel_event_summaries[
        ~df_wlevel_event_summaries.index.isin(lst_surge_events_being_combined)
    ].copy()

    df_rainevent_summary_combined_events_removed["compound"] = False  # legacy column name (G1Q1)
    df_rainevent_summary_combined_events_removed["rain_event"] = True
    df_rainevent_summary_combined_events_removed["surge_event"] = False

    df_wlevel_event_summaries_combined_events_removed["compound"] = False  # legacy column name (G1Q1)
    df_wlevel_event_summaries_combined_events_removed["rain_event"] = False
    df_wlevel_event_summaries_combined_events_removed["surge_event"] = True

    s_starts = pd.concat(
        [
            df_rainevent_summary_combined_events_removed.rain_event_start,
            df_wlevel_event_summaries_combined_events_removed.surge_event_start,
            df_combined_events.combined_event_start,
        ]
    ).reset_index(drop=True)
    s_starts.name = "event_start"

    s_ends = pd.concat(
        [
            df_rainevent_summary_combined_events_removed.rain_event_end,
            df_wlevel_event_summaries_combined_events_removed.surge_event_end,
            df_combined_events.combined_event_end,
        ]
    ).reset_index(drop=True)
    s_ends.name = "event_end"

    s_combined = pd.concat(
        [
            df_rainevent_summary_combined_events_removed["compound"],  # legacy column name (G1Q1)
            df_wlevel_event_summaries_combined_events_removed["compound"],  # legacy column name (G1Q1)
            df_combined_events["compound"],  # legacy column name (G1Q1)
        ]
    ).reset_index(drop=True)
    s_combined.name = "compound"  # legacy column name (G1Q1)

    s_rain_event = pd.concat(
        [
            df_rainevent_summary_combined_events_removed["rain_event"],
            df_wlevel_event_summaries_combined_events_removed["rain_event"],
            df_combined_events["rain_event"],
        ]
    ).reset_index(drop=True)
    s_rain_event.name = "rain_event"

    s_surge_event = pd.concat(
        [
            df_rainevent_summary_combined_events_removed["surge_event"],
            df_wlevel_event_summaries_combined_events_removed["surge_event"],
            df_combined_events["surge_event"],
        ]
    ).reset_index(drop=True)
    s_surge_event.name = "surge_event"

    df_combined_event_summaries = pd.concat([s_starts, s_ends, s_combined, s_rain_event, s_surge_event], axis=1)
    # define data sources from input datasets:
    rain_source = df_rainevent_summary["rain_data_source"].values[0]
    wlevel_source = df_wlevel_event_summaries["wlevel_data_source"].values[0]
    df_combined_event_summaries["rain_data_source"] = rain_source
    df_combined_event_summaries["wlevel_data_source"] = wlevel_source
    df_combined_event_summaries.reset_index(drop=True, inplace=True)
    df_combined_event_summaries.index.name = "event_id"

    overlapping_events_present = True
    while overlapping_events_present:
        count_overlapping = 0
        lst_s_new_events = []
        lst_s_events_to_keep = []
        for _e_id, row in df_combined_event_summaries.iterrows():
            strt = row.event_start
            end = row.event_end
            # events overlap if the end comes before the end and after the start of another event
            # OR if the start comes after the start and before the end of another event
            filter_end = (end <= df_combined_event_summaries["event_end"]) & (
                end >= df_combined_event_summaries["event_start"]
            )
            filter_start = (strt <= df_combined_event_summaries["event_end"]) & (
                strt >= df_combined_event_summaries["event_start"]
            )
            if (filter_end | filter_start).sum() > 1:
                s_new_event = pd.Series(index=df_combined_event_summaries.columns).astype(object)
                count_overlapping += 1
                idx_overlapping = list(df_combined_event_summaries[filter_end | filter_start].index)

                df_overlapping = df_combined_event_summaries.loc[idx_overlapping, :]
                s_new_event["event_start"] = df_overlapping["event_start"].min()
                # the legacy merge takes the earliest END of the overlapping events (_utils.py:1765)
                s_new_event["event_end"] = df_overlapping["event_end"].min()
                new_event_classification = df_overlapping.loc[:, ["rain_event", "surge_event"]].any()
                s_new_event["rain_event"] = new_event_classification["rain_event"]
                s_new_event["surge_event"] = new_event_classification["surge_event"]
                s_new_event["compound"] = new_event_classification.all()  # legacy column name (G1Q1)
                s_new_event["rain_data_source"] = rain_source
                s_new_event["wlevel_data_source"] = wlevel_source
                lst_s_new_events.append(s_new_event)
            else:
                lst_s_events_to_keep.append(row)
        if len(lst_s_new_events) == 0:
            break
        # create dataframe of unique combined events
        df_newly_combined_events = pd.concat(lst_s_new_events, axis=1).T.drop_duplicates().reset_index(drop=True)
        # the legacy crash when every event overlaps another: nothing is kept to concatenate (_utils.py:1782)
        df_non_overlapping_events = pd.concat(lst_s_events_to_keep, axis=1).T.reset_index(drop=True)
        df_combined_event_summaries = pd.concat(
            [df_newly_combined_events, df_non_overlapping_events], ignore_index=True
        )
        df_combined_event_summaries = df_combined_event_summaries.sort_values("event_start").reset_index(drop=True)
    return df_combined_event_summaries


COMBINED_STATISTICS_PAIR = "combined-event-identification.combined-statistics"

Criterion = Pair | AnyOf | AllOf


@dataclass(frozen=True)
class CombinedEventRecord:
    """One output event's row of the combined-statistics table: its members, statistics, summary figures and type.

    `rain_vector` and `surge_vector` are the statistics the event-statistics pair's current side reads over the event's
    span, as the vectors a criterion is evaluated over. The summary figures are the legacy ones: the rain depth over the
    span (the sum of the readings the rain record holds there), the largest rain reading and the step it ends at, the
    surge peak and its step, the hours by which the rain peak follows the surge peak (`peak_lag_hours`), and, for each
    pair of a rain duration and a surge duration, the hours by which the rain window's step follows the surge window's
    (`duration_lags`). A figure the record does not state is `None`. `rain_verdict` and `surge_verdict` are the two
    criteria read over the vectors, and `type` is the event's type.
    """

    event: CombinedEvent
    rain_vector: Mapping[StatisticKey, float | None]
    surge_vector: Mapping[StatisticKey, float | None]
    rain_depth: float | None
    rain_peak: float | None
    rain_peak_step: pd.Timestamp | None
    surge_peak: float | None
    surge_peak_step: pd.Timestamp | None
    peak_lag_hours: float | None
    duration_lags: Mapping[tuple[pd.Timedelta, pd.Timedelta], float | None]
    rain_verdict: Verdict
    surge_verdict: Verdict
    type: EventType


@dataclass(frozen=True)
class CombinedEventTable:
    """The combined events with their statistics and types, in time order, and the two statistics sets they were read from."""

    records: tuple[CombinedEventRecord, ...]
    rain_statistics: EventStatistics
    surge_statistics: EventStatistics

    def __post_init__(self) -> None:
        """Hold the records as a tuple."""
        object.__setattr__(self, "records", tuple(self.records))

    def __len__(self) -> int:
        """How many events the table holds."""
        return len(self.records)

    def __iter__(self) -> Iterator[CombinedEventRecord]:
        """The records, in time order."""
        return iter(self.records)

    def types(self) -> dict[str, EventType]:
        """Each event's type, by the event's identifier."""
        return {record.event.identifier: record.type for record in self.records}


@pair_side(pair="combined-event-identification.combined-statistics", side="current")
def combined_event_statistics(
    events: CombinedEvents,
    rain_series: pd.Series,
    surge_series: pd.Series,
    durations: Sequence[pd.Timedelta | str],
    *,
    rain_criterion: Criterion,
    surge_criterion: Criterion,
) -> CombinedEventTable:
    """The statistics, summary figures and type of each of `events`, read on the rain and surge records.

    The statistics of each event are the event-statistics pair's current side read over the event's own span on the
    rain record and on the surge record, for each of `durations`, so no buffer is added to the span. The type is
    `event_type` of two flags: the rain flag is set when a rain event is a member of the event or when `rain_criterion`
    selects the event's rain vector, and the surge flag likewise with `surge_criterion`. A rain-only or surge-only event
    is therefore promoted to combined by the OTHER variable's resolved criterion, read over the event's span, and not by
    the smallest depth or peak among the selected events as the pre-refactor side does. `durations` is an argument and
    no module-level list, and nothing here stops the run.
    """
    spans = [Event(event.start, event.end) for event in events]
    rain_statistics = event_statistics(rain_series, spans, durations, variable="rain", aggregation="mean")
    surge_statistics = event_statistics(surge_series, spans, durations, variable="surge", aggregation="mean")
    requested = tuple(pd.Timedelta(duration) for duration in durations)
    peak = StatisticKey(PEAK)
    hour = pd.Timedelta(hours=1)
    records = []
    for event, span in zip(events, spans, strict=True):
        label = span.start
        rain_vector = rain_statistics.vector(label)
        surge_vector = surge_statistics.vector(label)
        rain_peak_step = rain_statistics.step(label, peak)
        surge_peak_step = surge_statistics.step(label, peak)
        lags: dict[tuple[pd.Timedelta, pd.Timedelta], float | None] = {}
        for rain_duration in requested:
            rain_step = rain_statistics.step(label, StatisticKey(WINDOW_MEAN, rain_duration))
            for surge_duration in requested:
                surge_step = surge_statistics.step(label, StatisticKey(WINDOW_MEAN, surge_duration))
                lags[(rain_duration, surge_duration)] = (
                    None if rain_step is None or surge_step is None else (rain_step - surge_step) / hour
                )
        rain_verdict = evaluate(rain_criterion, rain_vector)
        surge_verdict = evaluate(surge_criterion, surge_vector)
        typed = event_type(event.has_rain or rain_verdict.selected, event.has_surge or surge_verdict.selected)
        assert typed is not None  # a row holds a member, so one of its flags is set
        records.append(
            CombinedEventRecord(
                event=event,
                rain_vector=rain_vector,
                surge_vector=surge_vector,
                rain_depth=_depth(rain_series, span),
                rain_peak=rain_statistics.value(label, peak),
                rain_peak_step=rain_peak_step,
                surge_peak=surge_statistics.value(label, peak),
                surge_peak_step=surge_peak_step,
                peak_lag_hours=(
                    None
                    if rain_peak_step is None or surge_peak_step is None
                    else (rain_peak_step - surge_peak_step) / hour
                ),
                duration_lags=lags,
                rain_verdict=rain_verdict,
                surge_verdict=surge_verdict,
                type=typed,
            )
        )
    return CombinedEventTable(tuple(records), rain_statistics, surge_statistics)


def _depth(series: pd.Series, span: Event) -> float | None:
    """The sum of the readings `series` holds over `span`, or `None` when it holds none there."""
    readings = series[(series.index >= span.start) & (series.index < span.end)].dropna()
    return math.fsum(readings.to_numpy()) if len(readings) else None


def _legacy_hours(durations: Sequence[pd.Timedelta | str]) -> list[float | int]:
    """The durations as the hour counts the legacy list stated, a whole number of hours as an integer."""
    hours = [pd.Timedelta(duration) / pd.Timedelta(hours=1) for duration in durations]
    return [int(count) if count % 1 == 0 else count for count in hours]


def _legacy_statistics_table(result: EventStatistics, name: str, index_name: str) -> pd.DataFrame:
    """The legacy statistics table a pre-refactor result states: a value column and a time-step column per duration.

    The columns are named `max_{hours}hr_mean_{name}` and `..._tstep`, as the legacy function named them, and every value
    column precedes every time-step column, which is the order the legacy function concatenated them in.
    """
    values = {}
    steps = {}
    for key in result.keys:
        hours = key.duration / pd.Timedelta(hours=1)
        stem = f"max_{int(hours) if hours % 1 == 0 else hours}hr_mean_{name}"
        values[stem] = [result.value(event, key) for event in result.events]
        steps[f"{stem}_tstep"] = [result.step(event, key) for event in result.events]
    table = pd.DataFrame({**values, **steps})
    table.index = pd.Index(list(result.events), name=index_name)
    return table


@pair_side(pair="combined-event-identification.combined-statistics", side="pre_refactor")
def legacy_combined_event_statistics(
    df_wlevel_event_tseries: pd.DataFrame,
    df_wlevel_event_summaries: pd.DataFrame,
    df_rainevent_tseries: pd.DataFrame,
    df_rainevent_summary: pd.DataFrame,
    df_water_levels_trgt_res: pd.DataFrame,
    s_rainfall_mm_per_hr: pd.Series,
    s_rainfall_mm: pd.Series,
    durations: Sequence[pd.Timedelta | str],
    *,
    timeseries_buffer_around_peaks_h: float,
    timeseries_buffer_before_first_rain_h: float,
    buffer_window_raindepth_fraction_to_trigger_tserties_extension: float,
) -> tuple[pd.DataFrame, pd.DataFrame]:
    """The legacy combined-event statistics function, on the legacy frames, with the legacy results.

    It runs the pre-refactor side of the pairing (`legacy_event_combination`), buffers each event's series with the legacy
    buffer (`legacy_event_buffer`), reads the peak rolling statistics through the pre-refactor side of the statistics
    pair, and reclassifies the single-type events whose depth or peak reaches the smallest selected value of the other
    driver. `durations` is the legacy duration list a pre-refactor run supplies, and the three buffer settings are the
    values the legacy text read as module-level names. The legacy text's unconditional stop on an out-of-order event
    identifier (`_utils.py:1909`) is removed, as is the text that only printed diagnostics.

    The result is the legacy pair: the summary table with its statistics, and the series table with the data sources.
    """
    from multidriver_swg.timeseries_synthesis.event_buffer import legacy_event_buffer

    lst_time_durations_h_to_analyze = _legacy_hours(durations)
    df_combined_event_summaries = legacy_event_combination(
        df_wlevel_event_tseries, df_wlevel_event_summaries, df_rainevent_tseries, df_rainevent_summary
    )

    lst_dfs_combined_tseries = []
    lst_total_precip = []
    lst_event_peak = []
    lst_max_intensities = []
    lst_max_precip_intensity_tsteps = []
    lst_event_max_surge_tstep = []
    lst_surge_peak_after_rain_peak = []
    wlevel_data_source = np.nan
    rain_data_source = np.nan

    for event_id, event in df_combined_event_summaries.iterrows():
        s_surge_subset = df_water_levels_trgt_res.surge_ft.loc[event.event_start : event.event_end]
        s_wlevel_subset = df_water_levels_trgt_res.waterlevel_ft.loc[event.event_start : event.event_end]
        s_rainfall_mm_per_hr_subset = s_rainfall_mm_per_hr.loc[event.event_start : event.event_end]
        s_rainfall_mm_subset = s_rainfall_mm.loc[event.event_start : event.event_end]

        # buffer surge and rainfall time series
        df_tseries = pd.concat(
            [s_surge_subset, s_wlevel_subset, s_rainfall_mm_per_hr_subset, s_rainfall_mm_subset], axis=1
        )
        og_dur = df_tseries.index.max() - df_tseries.index.min()
        df_tseries = legacy_event_buffer(
            df_tseries,
            None,
            timeseries_buffer_around_peaks_h=timeseries_buffer_around_peaks_h,
            timeseries_buffer_before_first_rain_h=timeseries_buffer_before_first_rain_h,
            buffer_window_raindepth_fraction_to_trigger_tserties_extension=buffer_window_raindepth_fraction_to_trigger_tserties_extension,
        )
        if og_dur != (df_tseries.index.max() - df_tseries.index.min()):
            # update the time series and the event summary information
            s_surge_subset = df_water_levels_trgt_res.surge_ft.loc[df_tseries.index.min() : df_tseries.index.max()]
            s_wlevel_subset = df_water_levels_trgt_res.waterlevel_ft.loc[
                df_tseries.index.min() : df_tseries.index.max()
            ]
            s_rainfall_mm_per_hr_subset = s_rainfall_mm_per_hr.loc[df_tseries.index.min() : df_tseries.index.max()]
            s_rainfall_mm_subset = s_rainfall_mm.loc[df_tseries.index.min() : df_tseries.index.max()]
            df_tseries = pd.concat(
                [s_surge_subset, s_wlevel_subset, s_rainfall_mm_per_hr_subset, s_rainfall_mm_subset], axis=1
            )

        df_tseries["event_id"] = event_id
        df_tseries = df_tseries.reset_index().set_index(["event_id", "date_time"])
        lst_dfs_combined_tseries.append(df_tseries)

        # compute summary statistics
        ## rainfall
        tot_precip = max_intensity = tstep_max_intensity = np.nan
        if len(s_rainfall_mm_per_hr_subset) > 0:
            tstep = pd.Series(s_rainfall_mm_per_hr_subset.index.diff()).mode().iloc[0]
            tstep_min = tstep / np.timedelta64(1, "h") * 60
            s_rainfall_mm_subset = s_rainfall_mm_per_hr_subset * (tstep_min / 60)
            tot_precip = s_rainfall_mm_subset.sum()
            max_intensity = s_rainfall_mm_per_hr_subset.max()
            if s_rainfall_mm_per_hr_subset.isna().all():
                tstep_max_intensity = np.nan
            else:
                tstep_max_intensity = s_rainfall_mm_per_hr_subset.idxmax()
            rain_data_source = df_combined_event_summaries["rain_data_source"].iloc[0]
        lst_total_precip.append(tot_precip)
        lst_max_intensities.append(max_intensity)
        lst_max_precip_intensity_tsteps.append(tstep_max_intensity)
        # surge
        peak_surge = tstep_peak_surge = np.nan
        if len(s_surge_subset) > 0:
            peak_surge = s_surge_subset.max()
            tstep_peak_surge = s_surge_subset.idxmax()
            wlevel_data_source = df_combined_event_summaries["wlevel_data_source"].iloc[0]
        lst_event_peak.append(peak_surge)
        lst_event_max_surge_tstep.append(tstep_peak_surge)

        surge_peak_after_rain_peak = np.nan
        if not pd.Series([tstep_max_intensity, tstep_peak_surge]).isna().any():
            surge_peak_after_rain_peak = (tstep_max_intensity - tstep_peak_surge) / np.timedelta64(1, "h")
        lst_surge_peak_after_rain_peak.append(surge_peak_after_rain_peak)

    df_combined_event_tseries = pd.concat(lst_dfs_combined_tseries)

    rain_name = s_rainfall_mm_per_hr_subset.name
    df_rain_summaries = _legacy_statistics_table(
        legacy_event_statistics(
            df_combined_event_tseries[rain_name], None, durations, variable="rain", aggregation="mean"
        ),
        rain_name,
        "event_id",
    )
    df_stats_surge = _legacy_statistics_table(
        legacy_event_statistics(
            df_combined_event_tseries.surge_ft, None, durations, variable="surge", aggregation="mean"
        ),
        "surge",
        "event_id",
    )
    # create event start and end datetimes (since these were derived from each datasets original timestep but are no consolidated to the same timestep)
    lst_event_starts = []
    lst_event_ends = []
    for _e_id, df_event_tseries in df_combined_event_tseries.groupby("event_id"):
        lst_event_starts.append(df_event_tseries.reset_index()["date_time"].min())
        lst_event_ends.append(df_event_tseries.reset_index()["date_time"].max())

    df_combined_event_summary_stats = pd.DataFrame(
        {
            "event_id": df_combined_event_summaries.index,
            "event_start": lst_event_starts,
            "event_end": lst_event_ends,
            "compound": df_combined_event_summaries["compound"],  # legacy column name (G1Q1)
            "rain_event": df_combined_event_summaries.rain_event,
            "surge_event": df_combined_event_summaries.surge_event,
            "rain_data_source": rain_data_source,
            "wlevel_data_source": wlevel_data_source,
            "surge_peak_ft": lst_event_peak,
            "precip_depth_mm": lst_total_precip,
            "precip_max_intensity": lst_max_intensities,
            "precip_max_intensity_tstep": lst_max_precip_intensity_tsteps,
            "surge_peak_tstep": lst_event_max_surge_tstep,
            "surge_peak_after_rain_peak_h": lst_surge_peak_after_rain_peak,
        }
    )

    df_combined_event_summary_stats.set_index(["event_id"], inplace=True)

    df_combined_event_summary_stats = df_combined_event_summary_stats.join(df_rain_summaries).join(df_stats_surge)

    # compute time differences between surge and rainfall aggregated statistics
    lst_stats_tdiffs = []
    for agg_stat_duration in lst_time_durations_h_to_analyze:
        # return the surge and rainfall column names associated with this stat
        duration_substring_surge = f"{agg_stat_duration}hr"
        colnames = df_combined_event_summary_stats.columns[
            df_combined_event_summary_stats.columns.str.contains(duration_substring_surge)
        ]
        colnames = colnames[colnames.str.contains("tstep")]
        surge_colname = colnames[colnames.str.contains("surge")][0]
        for agg_stat_duration in lst_time_durations_h_to_analyze:
            duration_substring_rain = f"{agg_stat_duration}hr"
            colnames = df_combined_event_summary_stats.columns[
                df_combined_event_summary_stats.columns.str.contains(duration_substring_rain)
            ]
            colnames = colnames[colnames.str.contains("tstep")]
            rain_colname = colnames[colnames.str.contains("mm_per_hr")][0]
            surge_peak_after_rain_peak = (
                df_combined_event_summary_stats[rain_colname] - df_combined_event_summary_stats[surge_colname]
            )
            surge_peak_after_rain_peak = surge_peak_after_rain_peak / np.timedelta64(1, "h")
            surge_peak_after_rain_peak.name = (
                f"max_mean_{duration_substring_surge}surge_peak_after_{duration_substring_rain}rain_peak_h"
            )
            lst_stats_tdiffs.append(surge_peak_after_rain_peak)

    df_stat_tdiffs = pd.concat(lst_stats_tdiffs, axis=1)
    df_combined_event_summary_stats = df_combined_event_summary_stats.join(df_stat_tdiffs)

    # properly classify combined events
    ## surge events that are combined
    filter_surge_evnts = df_combined_event_summary_stats["surge_event"].eq(True) & df_combined_event_summary_stats[
        "compound"  # legacy column name (G1Q1)
    ].eq(False)
    filter_precip_depth_meets_threshold = (
        df_combined_event_summary_stats["precip_depth_mm"] >= df_rainevent_summary["depth_mm"].min()
    )
    idx_surge_to_combine = df_combined_event_summary_stats[
        filter_surge_evnts & filter_precip_depth_meets_threshold
    ].index
    ## rain events that are combined
    filter_rain_evnts = df_combined_event_summary_stats["rain_event"].eq(True) & df_combined_event_summary_stats[
        "compound"  # legacy column name (G1Q1)
    ].eq(False)
    filter_surge_meets_threshold = (
        df_combined_event_summary_stats["surge_peak_ft"] >= df_wlevel_event_summaries["max_surge_ft"].min()
    )
    idx_rain_to_combine = df_combined_event_summary_stats[filter_rain_evnts & filter_surge_meets_threshold].index

    df_combined_event_summary_stats.loc[idx_surge_to_combine, "compound"] = True  # legacy column name (G1Q1)
    df_combined_event_summary_stats.loc[idx_surge_to_combine, "rain_event"] = True

    df_combined_event_summary_stats.loc[idx_rain_to_combine, "compound"] = True  # legacy column name (G1Q1)
    df_combined_event_summary_stats.loc[idx_rain_to_combine, "surge_event"] = True

    # add data source columns to time series
    df_combined_event_tseries["wlevel_data_source"] = wlevel_data_source
    df_combined_event_tseries["rain_data_source"] = rain_data_source
    return df_combined_event_summary_stats, df_combined_event_tseries
