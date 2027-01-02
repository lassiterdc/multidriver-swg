"""The per-event statistics of the combined-event identification, and the chart of the events selected per year.

An event is bounded by the independence rule of this package and summarised here: a statistic is a quantity read over a
window of a declared duration, every one of them is named by a `StatisticKey`, and the whole set a variable's events are
summarised by is an `EventStatistics`. The statistics pair's two sides are `event_statistics`, which reads the record, and
`legacy_event_statistics`, which reproduces the legacy statistics function with its unconditional stop removed.

The current side reads the record. For each event and each duration d it takes the d-long window that spans the event
and gives the largest total. An event longer than d keeps a full d-long window inside itself. An event shorter than d
keeps the whole event inside the window, and the window reaches outside the event on the record, so rain or surge beside
the event enters it when it raises the window's total and no reading of the record is ignored. The window's time step is
the right edge of the earliest of the windows that tie for the largest total, and its value is the window's mean.

A rain event shorter than a duration also records the depth the event definition omits: the window's total minus the
event's own total, which is zero when no rain outside the event enters the window. The record is kept per duration, so
the longest duration's value, which is the largest, is among them.

The trailing statistic is the other window a selection reads: the largest trailing mean over d whose window ends inside
the event, which is the legacy function's window placement without its partial windows at the event's start. The window
ends at one of the event's steps and reaches back over the record, so an event shorter than d states one where the record
before it holds the hours the window needs, and states none only where the record cannot place a full window ending inside
the event.

A candidate window holding a step the record holds no reading for has no total the windows beside it can be compared
with, since the reading that step would have contributed is unknown. So the statistic is undefined, and it is never
computed from the steps a window does hold or from values a fill would supply: a statistic is a statement about the
record, and a window whose total is unknown states none.

The one-step statistic `peak` is the event's largest reading, with the right edge of the earliest step holding it as its
time step. It is undefined only when the event holds no reading at all, because a reading beside a gap is still a
reading.

A duration is measured over the series' own step, which must divide it: `require_whole_steps` raises `DurationStepError`
naming the duration and the step, and both entry points call it before any window is read. The step is the greatest
common divisor of the gaps between consecutive stamps, which is the step the record is delivered at however many of its
instants an index gap skips; a series of fewer than two stamps states no step and is refused, because no duration is a
whole number of a step that does not exist.

The rain record and the surge record may cover different periods, so an event of one may reach outside the other.
`other_record_statistics` reads such an event: the steps outside the record are steps it holds no reading for.

The pre-refactor side is the legacy text. Its frame packs event identity into its own index levels, so it reads the
event labels and the time stamps from the frame rather than from `spans`, and `spans` is named in its argument list
because both sides of a pair take one argument list. Its duration unit is the hour the legacy function counted in, its
window is the rolling window of the aggregation it is asked for, and it keeps the legacy time step: the stamp of the
step that holds the maximum. It reports the same departures the ledger entry of the pair names, none of which it
introduces itself.

`annual_events_figure` draws what the legacy chart of the selected events per year draws: a bar per year of the count of
selected events that start in it, the label `N events` on the y axis, and one caption naming the event count, the years
of record, the arrival rate and the selection threshold. The figure is returned and not saved, so a caller that wants
the file saves it with the keywords the legacy cell saved with, and building it leaves no global plotting state behind.
"""

from __future__ import annotations

import math
import re
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from functools import reduce
from types import MappingProxyType

import numpy
import pandas as pd
from matplotlib.figure import Figure

from multidriver_swg.combined_event_identification.configuration import RAIN, SURGE, ConfigurationError
from multidriver_swg.combined_event_identification.independence import Event
from multidriver_swg.pairs import pair_side

__all__ = [
    "DurationStepError",
    "EventStatistics",
    "StatisticKey",
    "UnofferedAggregationError",
    "annual_events_figure",
    "event_statistics",
    "frequency_address",
    "legacy_event_statistics",
    "other_record_statistics",
    "parse_published_statistic",
    "require_whole_steps",
    "statistic_unit",
]

PAIR = "combined-event-identification.event-statistics"

# The closed set of statistic names. A name a selection reads is one of these, and the text form of a key states one of
# them before the `@` and a duration after it, or `peak` alone for the statistic measured over one step.
WINDOW_MEAN = "window_mean"
WINDOW_DEPTH = "window_depth"
TRAILING_MEAN = "trailing_mean"
PEAK = "peak"
NAMES = (PEAK, TRAILING_MEAN, WINDOW_DEPTH, WINDOW_MEAN)

# The closed set of statistic names one variable's window offers, which decides the keys an `EventStatistics` holds.
# Surge's window is a mean level, so its depth over a duration is no quantity a selection reads.
_VARIABLE_NAMES = {
    RAIN: (TRAILING_MEAN, WINDOW_DEPTH, WINDOW_MEAN),
    SURGE: (TRAILING_MEAN, WINDOW_MEAN),
}

MEAN = "mean"
MAX = "max"
AGGREGATIONS = (MEAN, MAX)
OFFERED_AGGREGATIONS = (MEAN,)

# The duration ladder: each unit's whole number of nanoseconds, largest first. A positive pandas.Timedelta is a whole
# number of nanoseconds, so every duration a key holds takes the first size its integer nanosecond count is a whole
# multiple of, computed in integers -- a half-second window states `500ms` -- and the canonical decoder reads that text
# back exactly, as an integer count times the unit's nanoseconds.
_DURATION_UNITS = (
    ("h", 3_600_000_000_000),
    ("min", 60_000_000_000),
    ("s", 1_000_000_000),
    ("ms", 1_000_000),
    ("us", 1_000),
    ("ns", 1),
)
_DURATION_NANOSECONDS = dict(_DURATION_UNITS)
_CANONICAL_DURATION = re.compile(r"([0-9]+)(h|min|s|ms|us|ns)")


class DurationStepError(ValueError):  # noqa: N818  (the name the statistics contract is written against)
    """A duration that is not a whole number of the series' steps, named beside the step it must be a multiple of."""


class UnofferedAggregationError(ValueError):
    """An aggregation one side of the statistics pair does not offer, named beside the aggregation it does."""


class StatisticKey:
    """One statistic: a name from the closed set, and the duration it is measured over.

    `duration` is the duration a window statistic or a trailing statistic is read over, and `None` for `peak`, whose
    window is one step of the series. The text form is `{name}@{duration}` in configuration keys and messages, with
    `peak` alone, and `parse` reads it back; the published segment form is `{name}_{duration}`, or `peak`, and
    `from_segment` reads that back. The duration renders in the largest unit it is a whole number of -- hours, then
    minutes, then seconds, then milliseconds, microseconds and nanoseconds -- so an hourly series states `24h`, a
    six-minute step states `6min` and a half-second window states `500ms`.
    """

    __slots__ = ("_duration", "_name")

    def __init__(self, name: str, duration: pd.Timedelta | str | None = None) -> None:
        """Read `name` and `duration` into a key, refusing a name outside the set and a duration its name disagrees with."""
        if name not in NAMES:
            closed = ", ".join(repr(candidate) for candidate in NAMES)
            raise ConfigurationError(f"statistic name {name!r} is not one of {closed}")
        if name == PEAK:
            if duration is not None:
                raise ConfigurationError(
                    f"statistic {name!r} is measured over one step of the series, so it takes no duration, and "
                    f"{duration!r} states one"
                )
            self._duration = None
        else:
            self._duration = _duration(duration, f"the duration of statistic {name!r}")
        self._name = name

    @property
    def name(self) -> str:
        """The statistic's name, one of the closed set."""
        return self._name

    @property
    def duration(self) -> pd.Timedelta | None:
        """The duration the statistic is measured over, or `None` for `peak`."""
        return self._duration

    @property
    def segment(self) -> str:
        """The published form the key parses back from: `{name}_{duration}`, or `peak`."""
        if self._duration is None:
            return self._name
        return f"{self._name}_{_duration_text(self._duration)}"

    @classmethod
    def from_segment(cls, text: str) -> StatisticKey:
        """Read the published segment `{name}_{duration}`, or `peak`, refusing any other text and naming it.

        The name is the closed name the segment states, and the duration after its `_` is the canonical text the
        decoder reads exactly. A segment naming no closed statistic, a name with no duration other than `peak`, and a
        duration past the longest a key holds are each refused naming the segment a reader has to repair.
        """
        if not isinstance(text, str):
            raise ConfigurationError(
                f"statistic segment {text!r} is a {type(text).__name__}: it is text such as 'peak' or "
                "'trailing_mean_24h'"
            )
        name = _segment_name(text)
        if name is None:
            closed = ", ".join(repr(candidate) for candidate in NAMES)
            raise ConfigurationError(
                f"statistic segment {text!r} names no statistic of {closed}: a segment is "
                "'{name}_{duration}' or 'peak'"
            )
        if name == PEAK:
            if text == PEAK:
                return cls(PEAK)
            raise ConfigurationError(
                f"statistic segment {text!r} states a duration for {PEAK!r}, which is measured over one step of the "
                "series and takes none"
            )
        if text == name:
            raise ConfigurationError(
                f"statistic segment {text!r} states no duration: a window or trailing statistic is read over a "
                "duration, and the segment states it after '_', as in 'trailing_mean_24h'"
            )
        duration_text = text[len(name) + 1 :]
        try:
            duration = _decode_duration(duration_text)
        except ValueError as error:
            raise ConfigurationError(f"statistic segment {text!r} states no duration it can read: {error}") from error
        if duration is None:
            raise ConfigurationError(
                f"statistic segment {text!r} states no duration it can read: {duration_text!r} is not a canonical "
                "duration such as '24h' or '500ms'"
            )
        try:
            return cls(name, duration)
        except ValueError as error:
            raise ConfigurationError(f"statistic segment {text!r} states no duration it can read: {error}") from error

    @classmethod
    def parse(cls, text: str) -> StatisticKey:
        """Read the text form `{name}@{duration}`, or `peak`, refusing any other text and naming it.

        The text is what a configuration key or a message states, so the refusal names the text a reader has to repair
        rather than only the part of it this constructor would have refused.
        """
        if not isinstance(text, str):
            raise ConfigurationError(f"statistic text {text!r} is a {type(text).__name__}: it is text such as 'peak'")
        name, separator, duration = text.partition("@")
        if name == PEAK:
            if separator:
                raise ConfigurationError(
                    f"statistic text {text!r} states a duration for {PEAK!r}, which is measured over one step of the "
                    "series and takes none"
                )
            return cls(PEAK)
        if name not in NAMES:
            closed = ", ".join(repr(candidate) for candidate in NAMES)
            raise ConfigurationError(f"statistic text {text!r} names {name!r}, which is not one of {closed}")
        if not separator:
            raise ConfigurationError(
                f"statistic text {text!r} states no duration: a window or trailing statistic is read over a duration, "
                "and the text states it after '@', as in 'trailing_mean@24h'"
            )
        try:
            return cls(name, duration)
        except ValueError as error:
            raise ConfigurationError(f"statistic text {text!r} states no duration it can read: {error}") from error

    def __str__(self) -> str:
        """The text form the key parses back from: `{name}@{duration}`, or `peak`."""
        if self._duration is None:
            return self._name
        return f"{self._name}@{_duration_text(self._duration)}"

    def __repr__(self) -> str:
        """The key as its constructor reads it, so a report names the duration it was built with."""
        return f"StatisticKey({self._name!r}, {self._duration!r})"

    def __eq__(self, other: object) -> bool:
        """Two keys are equal when they name the same statistic over the same duration."""
        if not isinstance(other, StatisticKey):
            return NotImplemented
        return (self._name, self._duration) == (other._name, other._duration)

    def __hash__(self) -> int:
        """The hash of the name and the duration, since a key is read as a mapping's key."""
        return hash((self._name, self._duration))


def frequency_address(key: StatisticKey) -> tuple[str, str]:
    """The two segments that name `key` in a selection's `frequency` table: the statistic and the duration.

    The duration is the key's canonical text, and `step` for `peak`, so `trailing_mean@24h` is chosen at
    `frequency.trailing_mean.24h` and `peak` at `frequency.peak.step`. The variable is no part of the name: a fit is
    keyed by its statistic alone, and the run's `[event_frequency_assessment]` table states which series each measures.
    """
    name, _, duration = str(key).partition("@")
    return name, duration or "step"


def parse_published_statistic(name: str, event_class: str) -> tuple[str, StatisticKey]:
    """Read one published statistic `name` of `event_class` into its driver and `StatisticKey`.

    A name prefixed with its driver (`rain_peak`, `surge_window_mean_24h`) states that driver; an unprefixed name
    (`peak`, `window_depth_24h`) states the event class's own driver when the class is `rain` or `surge`, and is
    refused for a combined event because the driver would be unstated. A name naming no closed statistic, a duration no
    segment can read, or a class outside `rain`, `surge` and `combined` is refused naming what was read.
    """
    if not isinstance(name, str) or not name:
        raise ConfigurationError(
            f"published statistic {name!r} is not non-empty text: it is a statistic segment such as 'peak' or "
            "'window_depth_24h', prefixed with its driver where the class does not state it"
        )
    if event_class not in (RAIN, SURGE, "combined"):
        raise ConfigurationError(
            f"published statistic {name!r} is read for event class {event_class!r}: it is one of "
            f"{RAIN!r}, {SURGE!r} and 'combined'"
        )
    driver: str | None = None
    segment = name
    for candidate in (RAIN, SURGE):
        prefix = f"{candidate}_"
        if name.startswith(prefix):
            driver = candidate
            segment = name[len(prefix) :]
            break
    try:
        key = StatisticKey.from_segment(segment)
    except ConfigurationError as error:
        raise ConfigurationError(
            f"published statistic {name!r} of a {event_class!r} event cannot be read: {error}"
        ) from error
    if driver is None:
        if event_class == "combined":
            raise ConfigurationError(
                f"published statistic {name!r} of a combined event names no driver: a combined event's statistics "
                "are prefixed with 'rain_' or 'surge_'"
            )
        driver = event_class
    return driver, key


def statistic_unit(key: StatisticKey, series_unit: str) -> str:
    """The unit of statistic `key` on a driver series whose unit is `series_unit`.

    A window depth is a depth in millimetres, whatever unit the driver's series states; every other statistic is in
    the unit of the driver's series.
    """
    if not isinstance(key, StatisticKey):
        raise ConfigurationError(f"statistic unit is read for {key!r}, a {type(key).__name__}: it is a StatisticKey")
    if not isinstance(series_unit, str) or not series_unit:
        raise ConfigurationError(
            f"series unit {series_unit!r} is not non-empty text: a statistic's unit is read from the unit of its "
            "driver's series"
        )
    return "mm" if key.name == WINDOW_DEPTH else series_unit


@dataclass(frozen=True)
class _Statistic:
    """One statistic of one event: its value, its time step, and the depth a rain window omits.

    `value` is `None` when the statistic is undefined, which is a different statement from a value that is NaN: NaN is a
    number the legacy side computed, and `None` is a statistic the record cannot state. `step` is the statistic's time
    step, the right edge of its window, and is absent exactly when the statistic is undefined. `omitted_depth` is the
    depth of a rain window that lies beyond its event, and is absent where the statistic is not a rain window statistic
    or its window lies inside its event.
    """

    value: float | None
    step: pd.Timestamp | None
    omitted_depth: float | None = None

    def __post_init__(self) -> None:
        """Refuse a value without a step, a step without a value, and an omitted depth without both."""
        if self.value is None and self.step is not None:
            raise ValueError(f"an undefined statistic states no time step, and {self.step!r} states one")
        if self.value is not None and self.step is None:
            raise ValueError(f"a defined statistic states the time step of its window, and {self.value!r} states none")
        if self.omitted_depth is not None and self.value is None:
            raise ValueError(f"an undefined statistic records no omitted depth, and {self.omitted_depth!r} states one")

    @property
    def defined(self) -> bool:
        """Whether the record states this statistic."""
        return self.value is not None


@dataclass(frozen=True)
class EventStatistics:
    """The statistics of one variable's events: one `_Statistic` for every event and every key, and the order of each.

    `variable` is the variable whose series the statistics were read from, `aggregation` the aggregation the pair's side
    was asked for, `keys` the statistics in the order a report names them, and `events` the label of each event in the
    order the side read them -- the event's start instant on the current side, and the legacy frame's own label on the
    pre-refactor side. `records` holds one entry per event and key, so a caller reading a statistic that was not
    computed meets a refusal rather than a default.
    """

    variable: str
    aggregation: str
    keys: tuple[StatisticKey, ...]
    events: tuple[object, ...]
    records: Mapping[tuple[object, StatisticKey], _Statistic]

    def __post_init__(self) -> None:
        """Refuse a variable outside the two, a repeated key or event, and a set of records that misses one of them."""
        if self.variable not in _VARIABLE_NAMES:
            closed = ", ".join(repr(name) for name in _VARIABLE_NAMES)
            raise ValueError(f"variable {self.variable!r} is not one of {closed}")
        if self.aggregation not in AGGREGATIONS:
            closed = ", ".join(repr(name) for name in AGGREGATIONS)
            raise ValueError(f"aggregation {self.aggregation!r} is not one of {closed}")
        _require_once(self.keys, "statistic")
        _require_once(self.events, "event")
        expected = {(event, key) for event in self.events for key in self.keys}
        recorded = set(self.records)
        if recorded != expected:
            missing = sorted(str(key) for key in expected - recorded)
            extra = sorted(str(key) for key in recorded - expected)
            raise ValueError(
                f"the records state one statistic for each event and key: {missing} are missing and {extra} are not "
                "an event and key of this set"
            )
        object.__setattr__(self, "records", MappingProxyType(dict(self.records)))

    def statistic(self, event: object, key: StatisticKey) -> _Statistic:
        """The statistic `key` of `event`, refusing an event or a key this set does not hold."""
        try:
            return self.records[(event, key)]
        except KeyError as error:
            raise KeyError(f"event {event!r} holds no statistic {key}: {self._known(event)}") from error

    def value(self, event: object, key: StatisticKey) -> float | None:
        """The value of `event`'s statistic `key`, or `None` when the record states none."""
        return self.statistic(event, key).value

    def step(self, event: object, key: StatisticKey) -> pd.Timestamp | None:
        """The time step of `event`'s statistic `key`, or `None` when the record states none."""
        return self.statistic(event, key).step

    def defined(self, event: object, key: StatisticKey) -> bool:
        """Whether the record states `event`'s statistic `key`."""
        return self.statistic(event, key).defined

    def omitted_depth(self, event: object, key: StatisticKey) -> float | None:
        """The depth `event`'s statistic `key` omits beyond the event, or `None` where the key records none."""
        return self.statistic(event, key).omitted_depth

    def undefined(self, event: object) -> tuple[StatisticKey, ...]:
        """Every key `event` is held for whose statistic the record does not state, in this set's key order."""
        return tuple(key for key in self.keys if not self.records[(event, key)].defined)

    def vector(self, event: object) -> dict[StatisticKey, float | None]:
        """`event`'s statistics as the vector a criterion is evaluated over: each key to its value or to `None`."""
        return {key: self.records[(event, key)].value for key in self.keys}

    def _known(self, event: object) -> str:
        """What this set holds, for the refusal of an event or a key it does not: an event's keys, or the held events."""
        if event in self.events:
            held = ", ".join(str(key) for key in self.keys)
            return f"it holds {held}"
        return f"the events are {', '.join(repr(label) for label in self.events)}"


def require_whole_steps(durations: Sequence[pd.Timedelta | str], step: pd.Timedelta | str) -> None:
    """Refuse a duration that is not a whole number of `step`, naming the duration and the step.

    A duration statistic is read over a window of the series' own steps, so a duration holding a part of a step names a
    window no set of steps fills. `step` is the series' step, and either argument may be a duration or the text of one.
    """
    istep = _duration(step, "the series' step")
    for candidate in durations:
        duration = _duration(candidate, "a duration")
        if duration % istep != pd.Timedelta(0):
            raise DurationStepError(
                f"duration {_duration_text(duration)} is not a whole number of the series' {_duration_text(istep)} "
                "steps, so no window of that length holds a set of steps"
            )


@pair_side(pair="combined-event-identification.event-statistics", side="current")
def event_statistics(
    series: pd.Series,
    spans: Sequence[Event],
    durations: Sequence[pd.Timedelta | str],
    *,
    variable: str,
    aggregation: str,
) -> EventStatistics:
    """The statistics of `spans`' events, read on the record `series` states, for each duration of `durations`.

    `series` is one variable's values indexed by their naive UTC stamps, as the record's adaptor delivers them, and
    `spans` are that variable's independent events, which bound the windows. `variable` names the variable the series
    belongs to, and it decides which keys are computed: rain states a window's depth and a window's mean, and surge
    states the mean only, since a level's depth over a duration is no quantity a selection reads. `aggregation` is the
    pair's argument: this side offers `mean`, and refuses `max` with `UnofferedAggregationError`, because a maximum over
    a window is a reading at one step and not the window statistic this module states.

    A record too short to hold a window that spans the event states no window, so the statistic is undefined rather than
    read over the steps the record does hold: a window of the declared duration is what the statistic is a statement
    about, and a record that cannot place one states none.
    """
    _require_variable(variable)
    _require_offered_aggregation(aggregation)
    grid, step = _record_grid(series)
    requested = _durations(durations)
    require_whole_steps(requested, step)
    labels = _labels(spans)
    keys = _keys(variable, requested)
    width_of = {duration: int(duration / step) for duration in requested}
    records: dict[tuple[object, StatisticKey], _Statistic] = {}
    for label, event in zip(labels, spans, strict=True):
        first, last = _bounds(grid, event, step)
        # Only a rain window records the depth it reads beyond its event, so only rain reads the event's own depth, as
        # the correctly rounded sum the window's own total is, so that an event with nothing beside it omits exactly 0.0.
        own_depth = math.fsum(grid.iloc[first : last + 1].dropna().to_numpy()) if variable == RAIN else 0.0
        for key in keys:
            records[(label, key)] = _read(grid, step, first, last, own_depth, key, width_of, variable)
    return EventStatistics(variable=variable, aggregation=aggregation, keys=keys, events=labels, records=records)


def other_record_statistics(
    series: pd.Series,
    spans: Sequence[Event],
    durations: Sequence[pd.Timedelta | str],
    *,
    variable: str,
    aggregation: str,
) -> EventStatistics:
    """`event_statistics` for events bounded on another record, which may cover another period than `series` does.

    A step of an event before the record's first stamp or after its last is a step the record holds no reading for, as a
    gap is: every duration statistic of such an event is undefined, and its peak is the largest reading the record holds
    inside it, undefined when it holds none. An event the record's period covers is read by `event_statistics`, and a
    bound that falls between the record's steps is refused wherever it lies.
    """
    grid, step = _record_grid(series)
    covered = [event for event in spans if not _reaches_beyond(grid, event, step)]
    read = event_statistics(series, covered, durations, variable=variable, aggregation=aggregation)
    if len(covered) == len(spans):
        return read
    labels = _labels(spans)
    held_labels = set(read.events)
    records: dict[tuple[object, StatisticKey], _Statistic] = {}
    for label, event in zip(labels, spans, strict=True):
        held = None if label in held_labels else grid[(grid.index >= event.start) & (grid.index < event.end)]
        for key in read.keys:
            if held is None:
                records[(label, key)] = read.statistic(label, key)
            elif key.name == PEAK:
                records[(label, key)] = _peak(held, step, 0, len(held) - 1)
            else:
                records[(label, key)] = _Statistic(None, None)
    return EventStatistics(variable=variable, aggregation=aggregation, keys=read.keys, events=labels, records=records)


@pair_side(pair="combined-event-identification.event-statistics", side="pre_refactor")
def legacy_event_statistics(
    series: pd.Series | pd.DataFrame,
    spans: Sequence[Event] | None,
    durations: Sequence[pd.Timedelta | str],
    *,
    variable: str,
    aggregation: str,
) -> EventStatistics:
    """The legacy statistics function's tables, as the set of statistics they state, for each duration of `durations`.

    `series` is the legacy function's own frame: a variable's values with one index level naming the event and one
    naming the time, or one level naming the time alone for a single event. A per-event frame may carry further index
    levels, which are dropped as the legacy text drops them. `spans` is not read, because the frame's index states which
    event each row belongs to; it is named here because both sides of the pair take one argument list. `durations` are
    durations, counted in the hours the legacy function counted in. `aggregation` is the legacy `agg_stat`, `mean` or
    `max`, and the legacy rolling window applies it to the steps of the window.

    The statistic each row states is the largest value of its rolling window over the event, and its time step is the
    stamp of the step holding that value, which are the legacy function's two columns. The set's events are the frame's
    event labels in the order the legacy function sorted them, and the single-event frame's one event is the label the
    legacy function gave its one row, which is the name of the column it read.
    """
    _require_variable(variable)
    if aggregation not in AGGREGATIONS:
        closed = ", ".join(repr(name) for name in AGGREGATIONS)
        raise ValueError(f"aggregation {aggregation!r} is not one of {closed}")
    requested = _durations(durations)
    hours = tuple(duration / pd.Timedelta(hours=1) for duration in requested)
    keys = tuple(StatisticKey(TRAILING_MEAN, duration) for duration in requested)
    if len(series.index.names) > 1:
        events, values, steps = _legacy_per_event(series, aggregation, hours)
    else:
        events, values, steps = _legacy_single_event(series, aggregation, hours)
    records = {
        (event, key): _Statistic(value, step)
        for event in events
        for key, value, step in zip(keys, values[event], steps[event], strict=True)
    }
    return EventStatistics(variable=variable, aggregation=aggregation, keys=keys, events=events, records=records)


def annual_events_figure(
    starts: pd.Series,
    series: pd.Series,
    threshold: float,
    rate: float,
    *,
    title: str | None = None,
    units: str = "mm",
) -> Figure:
    """The chart of the selected events per year: one bar per year, and the caption the legacy chart carried.

    `starts` holds the start instant of each selected event, and its own name labels the x axis, as the legacy chart's
    summary column did. `series` is the record the events were selected from, whose years of record the caption states;
    `threshold` is the selection threshold and `units` its unit; `rate` is the arrival rate in events per year; and
    `title` is the figure's title, which a caller that wants none leaves out. The figure is 8 by 4 inches at 200 dots
    per inch, as the legacy chart was, and it is returned rather than saved: the legacy cell saved the current figure
    and cleared it, so a caller that wants the file saves this figure with the keywords that cell saved with.
    """
    if not isinstance(starts, pd.Series):
        raise ValueError(
            f"the event starts are a {type(starts).__name__}: the chart counts them by year, and its x axis is labelled "
            "by the name of the column they were read from"
        )
    if not isinstance(series.index, pd.DatetimeIndex):
        raise ValueError(
            f"the record's index is a {type(series.index).__name__}: the caption counts the years of record, and only a "
            "pandas.DatetimeIndex states them"
        )
    figure = Figure(figsize=(8, 4), dpi=200)
    axes = figure.subplots()
    starts.dt.year.value_counts().sort_index().plot.bar(ax=axes)
    axes.set_ylabel("N events")
    caption = "{}\n{}\n{}\n{}".format(
        f"The {len(starts)} largest events were selected from {len(series.index.year.unique())} years of data",
        f"corresponding to an arrival rate of {rate:.2f} storms per year.",
        "The threshold corresponding to this",
        f"is {round(threshold, 2)} {units}",
    )
    figure.text(0.5, -0.12, caption, ha="center")
    if title is not None:
        figure.suptitle(title)
    figure.tight_layout()
    return figure


def _read(
    grid: pd.Series,
    step: pd.Timedelta,
    first: int,
    last: int,
    own_depth: float,
    key: StatisticKey,
    width_of: Mapping[pd.Timedelta, int],
    variable: str,
) -> _Statistic:
    """The statistic `key` of the event `first` to `last` bound, read over `grid` at `step`."""
    if key.name == PEAK:
        return _peak(grid, step, first, last)
    if key.duration is None:
        raise ValueError(f"statistic {key} states no duration, and only {PEAK!r} is measured over one step")
    width = width_of[key.duration]
    if key.name == TRAILING_MEAN:
        return _trailing(grid, step, first, last, width)
    total, at, omitted = _window(grid, step, first, last, width, own_depth, variable)
    if total is None:
        return _Statistic(None, None)
    # The readings are intensities per hour, so a depth is their total times the step in hours.
    hours = step / pd.Timedelta(hours=1)
    if omitted is not None:
        omitted *= hours
    if key.name == WINDOW_DEPTH:
        return _Statistic(total * hours, at, omitted)
    return _Statistic(total / width, at, omitted)


def _window(
    grid: pd.Series,
    step: pd.Timedelta,
    first: int,
    last: int,
    width: int,
    own_depth: float,
    variable: str,
) -> tuple[float | None, pd.Timestamp | None, float | None]:
    """The largest-total window of `width` steps that spans the event, as its total, its right edge and its omitted depth.

    For an event no longer than the window the window spans it and reaches outside it on the record; for a longer event
    the window lies inside it. The earliest of the windows that tie for the largest total is the one read, and its right
    edge is the one series step after its last step. A candidate window holding a step the record holds no reading for
    is not compared with the others, so the statistic is undefined.
    """
    starts = _window_starts(first, last, width, len(grid))
    totals = _totals(grid, starts, width)
    if totals is None or not totals:
        return None, None, None
    total, start = max(totals, key=lambda entry: (entry[0], -entry[1]))
    at = grid.index[start + width - 1] + step
    shorter = last - first + 1 < width
    omitted = total - own_depth if variable == RAIN and shorter else None
    return total, at, omitted


def _trailing(grid: pd.Series, step: pd.Timedelta, first: int, last: int, width: int) -> _Statistic:
    """The largest trailing mean over `width` steps whose window ends inside the event, at the window's right edge.

    The window's last step is one of the event's steps, so the window ends inside the event, and the window's first step
    reaches back over the record, including the hours before the event's own start: a trailing statistic is read on the
    record, so an event shorter than the duration still states one when the record holds the hours before it. An event
    whose last step lies too near the record's first to place a full window ending inside it states none, so its
    trailing statistic is undefined.
    """
    starts = range(max(0, first - width + 1), last + 2 - width)
    totals = _totals(grid, starts, width)
    if totals is None or not totals:
        return _Statistic(None, None)
    total, start = max(totals, key=lambda entry: (entry[0], -entry[1]))
    return _Statistic(total / width, grid.index[start + width - 1] + step)


def _peak(grid: pd.Series, step: pd.Timedelta, first: int, last: int) -> _Statistic:
    """The event's largest reading, at the right edge of the earliest step holding it; undefined with no reading at all."""
    readings = grid.iloc[first : last + 1].dropna()
    if readings.empty:
        return _Statistic(None, None)
    return _Statistic(float(readings.max()), readings.idxmax() + step)


def _window_starts(first: int, last: int, width: int, length: int) -> range:
    """The first step of every window of `width` steps that spans or lies inside the event, and inside the record."""
    if last - first + 1 <= width:
        low, high = max(0, last + 1 - width), min(first, length - width)
    else:
        low, high = first, last + 1 - width
    if high < low:
        return range(0)
    return range(low, high + 1)


def _totals(grid: pd.Series, starts: range, width: int) -> list[tuple[float, int]] | None:
    """The total of each window `starts` names, or `None` when one of them holds a step the record holds no reading for.

    A total is a correctly rounded sum of the window's readings (`math.fsum`), so two windows holding the same readings
    in another order hold exactly the same total and tie, and the depth one window reads beyond an event is `0.0` and
    not a residue of the order the additions grouped in.
    """
    if not starts:
        return []
    # One pass over an array of the steps the windows cover: slicing the series once per window costs far more than
    # the sums do.
    readings = grid.iloc[starts[0] : starts[-1] + width].to_numpy(dtype=float)
    if bool(numpy.isnan(readings).any()):
        return None
    values = readings.tolist()
    return [(math.fsum(values[start - starts[0] : start - starts[0] + width]), start) for start in starts]


def _keys(variable: str, durations: Sequence[pd.Timedelta]) -> tuple[StatisticKey, ...]:
    """The keys this side computes for `variable`: each duration's statistics in the duration's order, then peak."""
    keys = [StatisticKey(name, duration) for duration in durations for name in _VARIABLE_NAMES[variable]]
    return (*keys, StatisticKey(PEAK))


def _reaches_beyond(grid: pd.Series, event: Event, step: pd.Timedelta) -> bool:
    """Whether the event has a step before the record's first stamp or after its last, both bounds on the record's steps."""
    bounds = (event.start, event.end - step)
    if any((bound - grid.index[0]) % step for bound in bounds):
        return False
    return bounds[0] < grid.index[0] or bounds[1] > grid.index[-1]


def _bounds(grid: pd.Series, event: Event, step: pd.Timedelta) -> tuple[int, int]:
    """The positions of the event's first and last steps in `grid`, refusing an event the record does not state."""
    for bound in (event.start, event.end - step):
        if bound not in grid.index:
            raise ValueError(
                f"the event {event.start} to {event.end} is not a span of the record: its bound {bound} is no stamp of "
                "the series, so no window of the record states its statistics"
            )
    return int(grid.index.get_loc(event.start)), int(grid.index.get_loc(event.end - step))


def _labels(spans: Sequence[Event]) -> tuple[object, ...]:
    """The label of each event, which is the event's start instant, refusing two events that start together."""
    labels = tuple(event.start for event in spans)
    _require_once(labels, "event")
    return labels


def event_depth(series: pd.Series, span: Event) -> float | None:
    """The rain depth of `span` on a record of intensities per hour, or `None` where the record holds no reading in it.

    The depth is the total of the readings over `[start, end)` times the record's step in hours.
    """
    _, step = _record_grid(series)
    readings = series[(series.index >= span.start) & (series.index < span.end)].dropna()
    if readings.empty:
        return None
    return math.fsum(readings.to_numpy()) * (step / pd.Timedelta(hours=1))


def _record_grid(series: pd.Series) -> tuple[pd.Series, pd.Timedelta]:
    """`series` with every instant of the record's own grid restored, and that grid's step.

    The step is the greatest common divisor of the gaps between consecutive stamps, which is the step the record is
    delivered at however many of its instants a gap skips. A stamp the index omits is a step the record holds no reading
    for, so the series is reindexed onto the grid it states, and the independence rule restores the same grid before it
    bounds an event.
    """
    if not isinstance(series, pd.Series):
        raise ValueError(
            f"the series is a {type(series).__name__}: the statistics are read over one variable's values indexed by "
            "their stamps, and a value of another kind states no window"
        )
    index = series.index
    if not isinstance(index, pd.DatetimeIndex):
        raise ValueError(
            f"the index is a {type(index).__name__}, not a pandas.DatetimeIndex: a window is a stretch of the record's "
            "steps, and an index of another kind states none of them"
        )
    if not index.is_unique or not index.is_monotonic_increasing:
        raise ValueError("the index is not unique and increasing, so the steps it states are in no order to be read")
    if len(index) < 2:
        raise ValueError(
            "the series holds fewer than two stamps, so it states no step: no duration is a whole number of a step that "
            "does not exist"
        )
    step = _step_of(index)
    grid = pd.date_range(index[0], index[-1], freq=step)
    if len(grid) == len(index):
        return series, step
    return series.reindex(grid), step


def _step_of(index: pd.DatetimeIndex) -> pd.Timedelta:
    """The step the index is written at: the greatest common divisor of the gaps between consecutive stamps."""
    gaps = [int(gap) for gap in (index[1:] - index[:-1]).asi8]
    if any(gap <= 0 for gap in gaps):
        raise ValueError("the index is not unique and increasing, so the steps it states are in no order to be read")
    return pd.Timedelta(reduce(math.gcd, gaps), unit="ns")


def _legacy_per_event(
    series: pd.Series | pd.DataFrame, aggregation: str, hours: Sequence[float]
) -> tuple[tuple[object, ...], dict[object, list[float]], dict[object, list[pd.Timestamp]]]:
    """The legacy function's per-event tables: the event labels, and each event's value and time step per duration."""
    event_name, time_name = _legacy_levels(series)
    frame = _without_other_levels(series, event_name, time_name).reset_index().set_index(time_name)
    windows = [_rolling(int(hour * 60)) for hour in hours]
    values: dict[object, list[float]] = {}
    steps: dict[object, list[pd.Timestamp]] = {}
    events: tuple[object, ...] = ()
    for window in windows:
        rolled = frame.groupby(event_name).rolling(window).agg(aggregation)
        statistic = rolled.groupby(level=event_name).max().iloc[:, 0]
        step = rolled.reset_index().set_index(time_name).dropna().groupby(event_name).idxmax().iloc[:, 0]
        events = tuple(statistic.index)
        for event in events:
            values.setdefault(event, []).append(float(statistic.loc[event]))
            steps.setdefault(event, []).append(pd.Timestamp(step.loc[event]))
    return events, values, steps


def _legacy_single_event(
    series: pd.Series | pd.DataFrame, aggregation: str, hours: Sequence[float]
) -> tuple[tuple[object, ...], dict[object, list[float]], dict[object, list[pd.Timestamp]]]:
    """The legacy function's single-event table: the one event the frame holds, with its value and time step per duration."""
    label = _single_label(series)
    values: list[float] = []
    steps: list[pd.Timestamp] = []
    for window in (_rolling(minutes) for minutes in (int(hour * 60) for hour in hours)):
        rolled = series.rolling(window).agg(aggregation)
        statistic = rolled.max()
        step = rolled.dropna().idxmax()
        values.append(float(statistic.iloc[0] if isinstance(statistic, pd.Series) else statistic))
        steps.append(pd.Timestamp(step.iloc[0] if isinstance(step, pd.Series) else step))
    return (label,), {label: values}, {label: steps}


def _legacy_levels(series: pd.Series | pd.DataFrame) -> tuple[object, object]:
    """The frame's event level and time level, read from their dtypes, refusing a frame that states no such pair.

    The legacy function is told which level names the event and which names the time, and it drops every other level of
    the frame. This side carries no such names, so the level holding stamps names the time and the first level that is
    not the time level names the event, which is the order the legacy frames are built in; every other level is dropped
    by `_without_other_levels`, as the legacy text drops it. A frame of any other shape states no pair of levels this
    side can read, so it is refused rather than guessed at.
    """
    if not isinstance(series.index, pd.MultiIndex):
        raise ValueError(
            f"the frame's index is a {type(series.index).__name__}: a per-event frame names the event and the time in "
            "two index levels, and this one states no event level"
        )
    levels = list(series.index.names)
    if len(set(levels)) != len(levels):
        raise ValueError(
            f"the frame's index levels are {levels}: two of them share a name, so neither is the one this "
            "side reads as the event's"
        )
    times = [name for name in levels if _is_time_level(series, name)]
    events = [name for name in levels if name not in times]
    if len(times) != 1 or not events:
        raise ValueError(
            f"the frame's index levels are {levels}: one names the time and is the one holding the stamps, and another "
            "names the event"
        )
    return events[0], times[0]


def _without_other_levels(
    series: pd.Series | pd.DataFrame, event_name: object, time_name: object
) -> pd.Series | pd.DataFrame:
    """`series` with every index level but the event's and the time's dropped, as the legacy text drops them."""
    others = [name for name in series.index.names if name not in (event_name, time_name)]
    if not others:
        return series
    return series.droplevel(others)


def _is_time_level(series: pd.Series | pd.DataFrame, name: object) -> bool:
    """Whether the index level `name` holds time stamps."""
    return isinstance(series.index.get_level_values(name), pd.DatetimeIndex)


def _single_label(series: pd.Series | pd.DataFrame) -> object:
    """The label the legacy function gives a single-event frame's one row: the name of the column it read."""
    if isinstance(series, pd.DataFrame):
        if len(series.columns) != 1:
            raise ValueError(
                f"the frame holds {len(series.columns)} value columns: a single-event frame holds one, and the legacy "
                "function read the first"
            )
        return series.columns[0]
    return series.name


def _rolling(minutes: int) -> pd.Timedelta:
    """The window the legacy function wrote as `'{minutes}min'`, as the duration `pandas` rolls over."""
    return pd.Timedelta(minutes=minutes)


def _durations(durations: Sequence[pd.Timedelta | str]) -> tuple[pd.Timedelta, ...]:
    """The durations `durations` states, in its order, refusing a repeated one."""
    stated = tuple(_duration(duration, "a duration") for duration in durations)
    if len(set(stated)) != len(stated):
        repeated = sorted(_duration_text(duration) for duration in stated if stated.count(duration) > 1)
        raise ValueError(f"the durations {repeated} are stated more than once, so their windows are read twice")
    return stated


def _decode_duration(text: str) -> pd.Timedelta | None:
    """The canonical duration text's exact duration, or `None` when the text is not canonical.

    The count is multiplied by its unit's integer nanoseconds in Python integers, so text at the bottom of the
    nanosecond range reads exactly (unlike `pandas.Timedelta`, which reads the count through a float), and a count past
    `pandas.Timedelta.max` is refused naming the text.
    """
    match = _CANONICAL_DURATION.fullmatch(text)
    if match is None:
        return None
    count_text, unit = match.groups()
    nanoseconds = int(count_text) * _DURATION_NANOSECONDS[unit]
    if nanoseconds > pd.Timedelta.max.value:
        raise ValueError(f"duration text {text!r} is longer than the longest duration a key holds ({pd.Timedelta.max})")
    return pd.Timedelta(nanoseconds, unit="ns")


def _segment_name(text: str) -> str | None:
    """The closed name `text` states as a segment, or `None` when none of the closed names leads it."""
    for name in NAMES:
        if text == name or text.startswith(f"{name}_"):
            return name
    return None


def _duration_text(duration: pd.Timedelta) -> str:
    """`duration` in the largest unit its integer nanosecond count is a whole multiple of."""
    nanoseconds = int(duration.value)
    for unit, size in _DURATION_UNITS[:-1]:
        if nanoseconds % size == 0:
            return f"{nanoseconds // size}{unit}"
    return f"{nanoseconds}ns"


def _duration(value: pd.Timedelta | str | None, name: str) -> pd.Timedelta:
    """`value` as the positive nanosecond-resolution duration it states, refusing one a key cannot hold.

    A string first takes the canonical decoder, so canonical text reads exactly; text the canonical pattern does not
    match falls back to `pandas.Timedelta`, so configuration text such as '24h', '1 day' and ISO forms still reads.
    Whichever arm resolved it, a Timedelta object or text, the duration is bound to nanoseconds before the positivity
    check, refusing one that would overflow that binding by name rather than letting its `.value` raise later.
    """
    if isinstance(value, pd.Timedelta):
        duration = value
    elif isinstance(value, str):
        decoded = _decode_duration(value)
        if decoded is not None:
            duration = decoded
        else:
            try:
                duration = pd.Timedelta(value)
            except ValueError as error:
                raise ValueError(
                    f"{name} {value!r}: `pandas.Timedelta` does not parse it, so it states no duration"
                ) from error
    else:
        raise ValueError(
            f"{name} {value!r} is a {type(value).__name__}: a duration is text `pandas.Timedelta` parses, such as '24h', "
            "or the duration itself"
        )
    try:
        duration = duration.as_unit("ns")
    except (OverflowError, pd.errors.OutOfBoundsTimedelta) as error:
        raise ValueError(
            f"{name} {value!r} is longer than the longest duration a key holds ({pd.Timedelta.max}): {error}"
        ) from error
    if pd.isna(duration) or duration <= pd.Timedelta(0):
        raise ValueError(f"{name} {value!r} is not positive: a duration of zero or less names no window")
    return duration


def _require_variable(variable: str) -> None:
    """Refuse a variable outside the two this package defines, naming the closed set."""
    if variable not in _VARIABLE_NAMES:
        closed = ", ".join(repr(name) for name in _VARIABLE_NAMES)
        raise ValueError(f"variable {variable!r} is not one of {closed}")


def _require_offered_aggregation(aggregation: str) -> None:
    """Refuse an aggregation this side does not offer, naming it and the side's own."""
    if aggregation not in OFFERED_AGGREGATIONS:
        offered = ", ".join(repr(name) for name in OFFERED_AGGREGATIONS)
        raise UnofferedAggregationError(
            f"the current side of the statistics pair offers aggregation {offered}, not {aggregation!r}: a maximum over "
            "a window is a reading at one step and not the window statistic the record states"
        )


def _require_once(values: Sequence[object], kind: str) -> None:
    """Refuse a repeated value of `values`, naming it and the `kind` of thing it is."""
    for position, value in enumerate(values):
        if value in values[:position]:
            raise ValueError(f"the {kind} {value!r} is stated twice, so the set states it once under two entries")
