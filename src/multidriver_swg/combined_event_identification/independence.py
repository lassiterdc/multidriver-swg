"""The one independence rule: which stretches of a variable's series are one event, and which are two.

Every selection of this package and, through it, every sample a distribution is fitted to rests on one answer to that
question, so the answer is stated once here and every other module reads it rather than computing a boundary of its own.

A series arrives as the record's own values at the record's step, indexed by the stamps the adaptor delivers, and an event
is a maximal run of *active* steps: a step is inactive at or below the definition's inactive level, active above it, and a
step the record holds no reading for is none of the two and is decided by the definition's missing-step treatment. Two runs
of active steps are one event unless the inactive stretch between them lasts at least the definition's separation, and the
event spans its first to its last active step.

The record's index is sparse: a step the product holds no reading for is usually a stamp the index omits rather than a row
holding a missing value, so this module restores the series' own grid — from its first stamp to its last, at the step the
index states — and reads each grid instant. The step is the greatest common divisor of the gaps between consecutive stamps,
which is the delivered step however many of its instants a gap skips; an index whose gaps share no common divisor larger
than the first gap states one step and holes that are not whole multiples of it, and that is refused rather than read at a
step the record does not use.

A missing step is decided by the treatment the definition names, and none of the three has a default:

- `INACTIVE` reads it as inactive, so it counts toward the separation between two runs like any other inactive step;
- `NEITHER` reads it as neither active nor inactive, so it counts toward nothing and a stretch of missing steps joins the
  runs it lies between into one event;
- `LEGACY` reads it the way the pre-refactor rule of that variable read it, which is not one behaviour for both: the
  legacy rain selection fills a missing rain step with zero (`_utils.py:1318`), so the step is inactive at the rain level
  and counts toward the separation like any other inactive step, and the legacy surge selection takes no boundary at a step
  it holds no reading for (`_utils.py:1444-1453`), so a missing surge step counts toward nothing. A `VariableDefinition`
  names the variable whose rules it states, and the reader sets it from the table it read, which is how this module reads
  which one it serves.

An event longer than the definition's configured length is kept or cut as that definition names: under `NONE` it keeps its
whole span, and under `CUT` it keeps the window of that length the variable's own reading ranks highest — the largest depth
for rain, and the largest mean of the readings a window holds for surge, which are the same window only where every window
holds the same number of readings — the earliest of them where several rank alike.

The fit sample of a duration statistic is declustered at a separation no shorter than the larger of the variable's
separation and the statistic's duration, which `fit_sample_separation` states; event boundaries themselves keep the
variable's own separation, so a candidate event is not shortened to suit a duration; and `thin_sample` applies that
separation to one duration statistic's candidates, so the sample it returns holds no two of them it would read as one
stretch of record.

The legacy boundary rules themselves — the rolling-sum dry window, the boundary level with the removal of a minimum
inter-event time either side — stay inside the legacy selection texts their pairs keep as the pre-refactor side, so this
module holds no pre-refactor side of its own.
"""

from __future__ import annotations

import enum
import math
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from functools import reduce

import pandas as pd

from multidriver_swg.combined_event_identification.configuration import (
    SURGE,
    LongEventTreatment,
    MissingStepTreatment,
    VariableDefinition,
)

__all__ = ["Event", "fit_sample_separation", "independent_events", "thin_sample"]


class _Step(enum.Enum):
    """What one instant of the series is for the independence rule: active, inactive, or neither."""

    ACTIVE = "active"
    INACTIVE = "inactive"
    SKIPPED = "skipped"


@dataclass(frozen=True)
class Event:
    """One independent event, as the instant it starts and the instant it ends.

    `start` is the stamp of the event's first active step and `end` the instant its last active step ends, one series step
    after that step's stamp, so `end - start` is the event's own duration and a window read over the event is read over
    `[start, end)`. A series of one row states no step, so the one event it can hold ends where it starts.
    """

    start: pd.Timestamp
    end: pd.Timestamp

    def __post_init__(self) -> None:
        """Refuse the bounds of no instant, and a span that runs backwards."""
        for field_name in ("start", "end"):
            instant = getattr(self, field_name)
            if not isinstance(instant, pd.Timestamp):
                raise ValueError(f"{field_name} {instant!r} is a {type(instant).__name__}, not a pandas.Timestamp")
        if self.end < self.start:
            raise ValueError(f"event end {self.end} is before its start {self.start}")


def independent_events(series: pd.Series, definition: VariableDefinition) -> tuple[Event, ...]:
    """Every independent event of `series` under `definition`, in time order.

    `series` is one variable's values as the record's adaptor delivers them, indexed by their naive UTC stamps, and
    `definition` is that variable's event definition: its separation, its inactive level and its two treatments. The
    events are the maximal runs of active steps the separation keeps apart, each cut to the definition's configured length
    when it names one.
    """
    at_step = _at_series_step(series)
    if at_step.empty:
        return ()
    step = _step(at_step.index)
    kinds = [_kind(value, definition) for value in at_step.to_numpy()]
    spans = _spans(kinds, step, definition.separation)
    if definition.long_event is LongEventTreatment.CUT and definition.long_event_length is not None:
        spans = [_cut(span, at_step, step, definition) for span in spans]
    return tuple(_event(span, at_step.index, step) for span in spans)


def fit_sample_separation(separation: pd.Timedelta | str, duration: pd.Timedelta | str) -> pd.Timedelta:
    """The separation a duration statistic's fit sample is declustered at: the larger of the two, as a duration.

    A sample fitted over a duration holds no two candidates closer to each other than that duration, or the fit reads one
    event's own width as two independent observations; and no sample is declustered more finely than its variable's own
    separation, which is what makes two runs of activity two events at all. Both arguments are a duration or the text of
    one, so a caller states the statistic's configured duration without converting it first.
    """
    return max(_as_duration(separation, "separation"), _as_duration(duration, "duration"))


def thin_sample(
    events: Iterable[Event],
    values: Mapping[Event, float],
    separation: pd.Timedelta | str,
) -> tuple[Event, ...]:
    """The candidates of `events` a fit sample keeps when it is declustered at `separation`, in the order they come.

    `values` measures each candidate, by candidate, and `separation` is a duration or the text of one, so a caller
    states the separation `fit_sample_separation` returns for the statistic it fits. Two candidates are one
    observation while the inactive record between them — the later one's start less the earlier one's end — is shorter
    than `separation`, which is the gap the independence rule itself reads between two runs of activity, widened here to
    the statistic's duration. Of two such candidates the larger is kept, and of two measured alike the earlier is, so a
    run of candidates too close together thins to its largest and the sample resumes at the first candidate whose
    inactive gap after the one kept reaches `separation`.
    A candidate `values` measures by no finite number is refused by name, and so is a sequence whose starts run
    backwards, because the larger of two candidates is not a question a candidate whose statistic was never read
    answers, and which of two candidates is the earlier is not a question this rule can answer from a sample that
    states no order.
    """
    if not isinstance(values, Mapping):
        raise ValueError(
            f"values {values!r} is a {type(values).__name__}: the declustering measures one value per candidate, and a "
            "value of another kind states none"
        )
    gap = _as_duration(separation, "separation")
    kept: list[Event] = []
    previous_start: pd.Timestamp | None = None
    kept_end: pd.Timestamp | None = None
    kept_value = 0.0
    for event in events:
        if not isinstance(event, Event):
            raise ValueError(
                f"event {event!r} is a {type(event).__name__}: the sample holds a variable's candidates, and a value of "
                "another kind states no start to measure two candidates apart by"
            )
        if event not in values:
            raise KeyError(
                f"event {event!r} holds no value: the declustering measures one value per candidate, and a candidate "
                "whose statistic was never read cannot be kept against one that was"
            )
        measured = values[event]
        if isinstance(measured, bool) or not isinstance(measured, int | float) or not math.isfinite(float(measured)):
            raise ValueError(
                f"value {measured!r} of event {event!r} is no finite number: the declustering keeps the larger of two "
                "close candidates, which a candidate whose statistic was never read states none of"
            )
        value = float(measured)
        if previous_start is not None and event.start < previous_start:
            raise ValueError(
                f"event {event!r} starts before {previous_start}, the candidate before it: a sample runs in time "
                "order, so the earlier of two candidates is the one the series puts first"
            )
        previous_start = event.start
        if kept_end is None or event.start - kept_end >= gap:
            kept.append(event)
            kept_end = event.end
            kept_value = value
        elif value > kept_value:
            kept[-1] = event
            kept_end = event.end
            kept_value = value
    return tuple(kept)


def _at_series_step(series: pd.Series) -> pd.Series:
    """`series` with every instant of its own grid restored, holding a missing value at each instant it omits."""
    if not isinstance(series, pd.Series):
        raise ValueError(
            f"the series is a {type(series).__name__}: the rule reads one variable's values indexed by their stamps, and a "
            "value of another kind carries no stamp to decide an event's bounds from"
        )
    index = series.index
    if not isinstance(index, pd.DatetimeIndex):
        raise ValueError(
            f"the index is a {type(index).__name__}, not a pandas.DatetimeIndex: an event is bounded by the instants its "
            "active steps carry, and an index of another kind states none of them"
        )
    if not index.is_unique or not index.is_monotonic_increasing:
        raise ValueError("the index is not unique and increasing, so the steps it states are in no order to be read")
    step = _step(index)
    if step is None:
        return series
    grid = pd.date_range(index[0], index[-1], freq=step)
    if len(grid) == len(index):
        return series
    return series.reindex(grid)


def _step(index: pd.DatetimeIndex) -> pd.Timedelta | None:
    """The step the index is written at: the greatest common divisor of the gaps between consecutive stamps.

    `None` for an index of fewer than two stamps, which states no gap and so no step.
    """
    if len(index) < 2:
        return None
    gaps = [int(gap) for gap in (index[1:] - index[:-1]).asi8]
    if any(gap <= 0 for gap in gaps):
        raise ValueError("the index is not unique and increasing, so the steps it states are in no order to be read")
    return pd.Timedelta(reduce(math.gcd, gaps), unit="ns")


def _kind(value: object, definition: VariableDefinition) -> _Step:
    """What one step is under `definition`: active, inactive, or neither because the record holds no reading for it."""
    if pd.isna(value):
        if definition.missing_step is MissingStepTreatment.INACTIVE:
            return _Step.INACTIVE
        if definition.missing_step is MissingStepTreatment.NEITHER:
            return _Step.SKIPPED
        if definition.variable == SURGE:
            return _Step.SKIPPED
        return _reading(0.0, definition)
    return _reading(value, definition)


def _reading(value: object, definition: VariableDefinition) -> _Step:
    """Classify one reading against the inactive level: inactive at or below it, active above it."""
    return _Step.INACTIVE if float(value) <= definition.inactive_level else _Step.ACTIVE


def _spans(kinds: Sequence[_Step], step: pd.Timedelta | None, separation: pd.Timedelta) -> list[tuple[int, int]]:
    """The first and last position of each independent event in `kinds`, in time order.

    Two runs of active steps are one event when the inactive steps between them last less than `separation`; a step the
    treatment skips counts toward nothing, so a run of them joins the runs it lies between.
    """
    length_of_a_step = step if step is not None else pd.Timedelta(0)
    spans: list[list[int]] = []
    run: list[int] | None = None
    between = 0
    for position, kind in enumerate(kinds):
        if kind is _Step.ACTIVE:
            if run is None:
                run = [position, position]
            elif between * length_of_a_step >= separation:
                spans.append(run)
                run = [position, position]
            else:
                run[1] = position
            between = 0
        elif kind is _Step.INACTIVE:
            between += 1
    if run is not None:
        spans.append(run)
    return [(first, last) for first, last in spans]


def _cut(
    span: tuple[int, int], at_step: pd.Series, step: pd.Timedelta | None, definition: VariableDefinition
) -> tuple[int, int]:
    """`span`, or the window of the configured length inside it that the variable's own reading ranks highest.

    A series of one row states no step, so the one event it can hold has no duration and no length to exceed: the span comes
    back as it is rather than being refused for a step the series cannot state.
    """
    first, last = span
    length = definition.long_event_length
    if step is None or step <= pd.Timedelta(0):
        return span
    if length is None or length % step != pd.Timedelta(0):
        raise ValueError(
            f"the configured long-event length {length} is not a whole number of the series' {step} steps, so no window of "
            "exactly that length lies inside an event"
        )
    width = int(length / step)
    if last - first + 1 <= width:
        return span
    ranks = [_rank(at_step.iloc[start : start + width], definition) for start in range(first, last - width + 2)]
    best = max(range(len(ranks)), key=lambda offset: (ranks[offset], -offset))
    return (first + best, first + best + width - 1)


def _rank(window: pd.Series, definition: VariableDefinition) -> float:
    """How highly `window` ranks for its variable: rain's depth of it, or surge's mean of the readings it holds.

    A step the window holds no reading for is not a reading, so rain's depth is the total of the readings it does hold and
    surge's mean divides that total by how many readings it holds. The two rank alike only where every window of the event
    holds the same count, which is why the variable decides: a surge event can span missing steps that joined its runs.
    A window holding no reading at all ranks below every window that holds one.
    """
    readings = window.dropna()
    if readings.empty:
        return float("-inf")
    total = float(readings.sum())
    if definition.variable == SURGE:
        return total / len(readings)
    return total


def _event(span: tuple[int, int], index: pd.DatetimeIndex, step: pd.Timedelta | None) -> Event:
    """The event `span` names: its first step's stamp, and the instant its last step ends where the step is known."""
    first, last = span
    start = index[first]
    end = index[last] + step if step is not None else index[last]
    return Event(start=start, end=end)


def _as_duration(value: pd.Timedelta | str, name: str) -> pd.Timedelta:
    """`value` as the duration it states, refusing a value that states none."""
    if isinstance(value, pd.Timedelta):
        duration = value
    elif isinstance(value, str):
        try:
            duration = pd.Timedelta(value)
        except ValueError as error:
            raise ValueError(
                f"{name} {value!r}: `pandas.Timedelta` does not parse it, so it states no duration"
            ) from error
    else:
        raise ValueError(
            f"{name} {value!r} is a {type(value).__name__}: a duration is text `pandas.Timedelta` parses, such as '12h', or "
            "the duration itself, and a value of another kind states none"
        )
    if pd.isna(duration):
        raise ValueError(
            f"{name} {value!r} states no duration: `pandas` reads it as NaT, which is no time to compare two of, so a "
            "declustering separation of it would compare false against every duration and depend on the order of arguments"
        )
    return duration
