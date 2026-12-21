"""The missing-data measure of an event, the identifier of an event, and the exclusions a run configures.

The observed record states steps a product holds no reading for, and this package keeps an event that touches one: the
measure is what a selection publishes about it, and an exclusion is what a run chooses in its configuration. This module
is the one statement of both. `missing_measure` counts the steps of one event's span that the product holds no reading
for and states the fraction they are of it, over the span widened on each side by the variable's separation, because a
gap just outside an event is the one the event's window would read as a value the record never held.
`event_identifier` builds the identifier an event set publishes, `{variable}:{product}:{start}`, and `apply_exclusions`
reads the configured exclusions against the events a method returned and reports every exclusion with its reason.

The measure is taken at the series' declared step and never on the covered-day calendar, which cannot see a gap shorter
than a day, and a step is missing when the record states no reading at it: a stamp the index omits is missing exactly as
a stamp whose value is absent is, so the measure reads the record's own grid rather than its row count. The span is
widened by the variable's separation on each side and by nothing else, so a step outside it is not measured however many
the record holds beyond it.

An exclusion carries one reason of a closed pair. `percent-missing` is the configured threshold, compared as a
percentage against the measure's fraction, and an event whose fraction equals the threshold is kept: the threshold is
the largest fraction a kept event may hold. `listed` is an identifier the configuration names, which excludes its event
whatever the measure states, and an identifier naming no event the method returned is refused rather than ignored,
because a list whose entry matches nothing is an exclusion its writer believes is live while no event of the run
carries it. An event both the threshold and the list name carries `listed`, because the operator named that event
rather than a class of them.

`Selection` is what an entry point returns: the method's `SelectionResult` unchanged, the identifiers the exclusions
keep in the result's order, and the `MissingDataReport` holding each event's measure and the record of every exclusion.
The result is never filtered, so a consumer that wants the events a criterion kept reads `kept` while one that wants
what the method selected at all reads `result`: an exclusion is a decision published beside the selection rather than a
deletion of it. A report holds the measure of every event the result states, the excluded ones included, because the
measure is what the exclusion was read from and a report that dropped it would leave the reason unreadable. This
module's types live here because it already imports the result type along the registry's edge, and `criterion` may not
import this module.
"""

from __future__ import annotations

from collections.abc import Iterable, Iterator, Mapping, Sequence
from dataclasses import dataclass
from decimal import Decimal
from fractions import Fraction
from types import MappingProxyType

import pandas as pd

from multidriver_swg.combined_event_identification.configuration import (
    EventDefinitionConfiguration,
    read_exclusion_identifier,
)
from multidriver_swg.combined_event_identification.criterion import SelectionResult
from multidriver_swg.combined_event_identification.statistics import EventStatistics, StatisticKey

__all__ = [
    "ExclusionRecord",
    "MissingDataReport",
    "MissingMeasure",
    "Selection",
    "UnmatchedExclusionError",
    "apply_exclusions",
    "check_exclusion_scopes",
    "event_identifier",
    "missing_measure",
]

# The closed pair of exclusion reasons: the configured percent-missing threshold, and an identifier the configuration
# lists. A record states one of them per excluded event, and a report reader selects on the word.
PERCENT_MISSING = "percent-missing"
LISTED = "listed"
EXCLUSION_REASONS = (LISTED, PERCENT_MISSING)


class UnmatchedExclusionError(ValueError):
    """An identifier a configuration lists and no event of the run names, named beside the list it was read from."""


@dataclass(frozen=True)
class MissingMeasure:
    """The steps of one event's widened span the product holds no reading at, and the fraction they are of it.

    `span_steps` is how many of the series' steps the span holds once it is widened on each side by the variable's
    separation, and `missing_steps` how many of those the product states no reading at. The fraction is derived from the
    two counts, so a measure never states a fraction its own counts do not give.
    """

    missing_steps: int
    span_steps: int

    def __post_init__(self) -> None:
        """Refuse a count that is not a whole number of steps, and a span whose counts cannot both hold."""
        for name in ("missing_steps", "span_steps"):
            count = getattr(self, name)
            if isinstance(count, bool) or not isinstance(count, int):
                raise ValueError(f"{name} {count!r} is a {type(count).__name__}: a measure counts steps")
            if count < 0:
                raise ValueError(f"{name} {count!r} is negative: a count of steps is zero or more")
        if self.span_steps == 0:
            raise ValueError(
                "span_steps is 0: a measure is the missing steps of a span, and a span holding no step states none"
            )
        if self.missing_steps > self.span_steps:
            raise ValueError(
                f"missing_steps {self.missing_steps} exceeds span_steps {self.span_steps}: the missing steps are steps "
                "of the span they are counted over"
            )

    @property
    def fraction(self) -> float:
        """The missing steps as the fraction of the span's steps they are."""
        return self.missing_steps / self.span_steps

    @property
    def percent(self) -> float:
        """The same measure as a percentage, which is the quantity a configured threshold compares with.

        The product is taken before the division, so a measure whose percentage is a whole number states that number: one
        step of ten is `10.0`, where dividing first rounds `1/10` and prints `10.000000000000002`. The exclusion itself is
        never read from this figure — it compares the counts exactly, in `_above` — but a report a reader compares against
        a threshold must not appear to exceed one it does not.
        """
        return 100 * self.missing_steps / self.span_steps


@dataclass(frozen=True)
class _Exclusion:
    """One event's exclusion: the reason it was read under, and the statistics its gap left undefined."""

    reason: str
    undefined: tuple[StatisticKey, ...]

    def __post_init__(self) -> None:
        """Refuse a reason outside the closed pair and an undefined set that is not a tuple of keys."""
        if self.reason not in EXCLUSION_REASONS:
            closed = ", ".join(repr(name) for name in EXCLUSION_REASONS)
            raise ValueError(
                f"reason {self.reason!r} is not one of {closed}: an exclusion states one of the closed pair"
            )
        for key in self.undefined:
            if not isinstance(key, StatisticKey):
                raise ValueError(f"undefined {key!r} is a {type(key).__name__}, not a StatisticKey")


@dataclass(frozen=True)
class ExclusionRecord:
    """Every event an exclusion removed, with the reason it was removed under and the statistics it left undefined.

    `records` maps one identifier to its `_Exclusion`, in the order the events were read, so a report renders the
    exclusions in the selection's own order and a reader of one identifier meets `reason` or `undefined` rather than a
    positional guess.
    """

    records: Mapping[str, _Exclusion]

    def __post_init__(self) -> None:
        """Refuse a record whose key is not an identifier's text or whose value is no exclusion."""
        held = dict(self.records)
        for identifier, exclusion in held.items():
            if not isinstance(identifier, str) or not identifier:
                raise ValueError(f"excluded event {identifier!r} is not text: an exclusion is keyed by an identifier")
            if not isinstance(exclusion, _Exclusion):
                raise ValueError(
                    f"exclusion {exclusion!r} of {identifier!r} is a {type(exclusion).__name__}, not an exclusion record"
                )
        object.__setattr__(self, "records", MappingProxyType(held))

    def __len__(self) -> int:
        """How many events the record excludes, which is the records' own number."""
        return len(self.records)

    def __iter__(self) -> Iterator[str]:
        """The excluded identifiers, in the order the events were read."""
        return iter(self.records)

    def reason(self, identifier: str) -> str:
        """The reason `identifier` was excluded under, refusing an identifier this record does not hold."""
        return self._exclusion(identifier).reason

    def undefined(self, identifier: str) -> tuple[StatisticKey, ...]:
        """The statistics `identifier`'s gap left undefined, refusing an identifier this record does not hold."""
        return self._exclusion(identifier).undefined

    def excluded(self) -> tuple[str, ...]:
        """Every excluded identifier, in the order the events were read."""
        return tuple(self.records)

    def _exclusion(self, identifier: str) -> _Exclusion:
        """The exclusion of `identifier`, refusing one this record does not hold and naming the ones it does."""
        try:
            return self.records[identifier]
        except KeyError as error:
            held = ", ".join(repr(name) for name in self.records)
            raise KeyError(
                f"identifier {identifier!r} names no excluded event: the record holds {held or 'none'}"
            ) from error


@dataclass(frozen=True)
class MissingDataReport:
    """What a selection publishes about the record's gaps: each event's measure, and every exclusion with its reason.

    `measures` holds one `MissingMeasure` per event the selection's result states, the excluded events included, and
    `exclusions` holds the record of every event an exclusion removed.
    """

    measures: Mapping[str, MissingMeasure]
    exclusions: ExclusionRecord

    def __post_init__(self) -> None:
        """Refuse a measure that is not keyed by an identifier and an exclusion set that is not a record."""
        held = dict(self.measures)
        for identifier, measure in held.items():
            if not isinstance(identifier, str) or not identifier:
                raise ValueError(f"measured event {identifier!r} is not text: a measure is keyed by an identifier")
            if not isinstance(measure, MissingMeasure):
                raise ValueError(
                    f"measure {measure!r} of {identifier!r} is a {type(measure).__name__}, not a MissingMeasure"
                )
        if not isinstance(self.exclusions, ExclusionRecord):
            raise ValueError(
                f"exclusions {self.exclusions!r} is a {type(self.exclusions).__name__}: a report holds the record of "
                "the exclusions its measures were read against"
            )
        object.__setattr__(self, "measures", MappingProxyType(held))

    def measure(self, identifier: str) -> MissingMeasure:
        """The measure of `identifier`, refusing an event this report does not hold and naming the ones it does."""
        try:
            return self.measures[identifier]
        except KeyError as error:
            held = ", ".join(repr(name) for name in self.measures)
            raise KeyError(
                f"identifier {identifier!r} names no measured event: the report holds {held or 'none'}"
            ) from error


@dataclass(frozen=True)
class Selection:
    """What a selection returns: the method's result, the events the exclusions keep, and the report beside them.

    `result` is the `SelectionResult` the method returned, unchanged, so the selection of every event the criterion kept
    stays readable beside the exclusions that removed some of them. `kept` is the identifier of each event the exclusions
    keep, in the result's own order, which is a subsequence of the result's identifiers. `report` is the
    `MissingDataReport` holding the measure of every event and the record of the exclusions. The two together ACCOUNT for
    the result: every event it states is kept or excluded and no event is both, and no exclusion names an event the
    result does not state, because an event no exclusion removed is one the exclusions keep and a record of another run's
    event is no decision about this one.
    """

    result: SelectionResult
    kept: tuple[str, ...]
    report: MissingDataReport

    def __post_init__(self) -> None:
        """Refuse a result, a report or a kept set that disagrees with the result's own events."""
        if not isinstance(self.result, SelectionResult):
            raise ValueError(
                f"result {self.result!r} is a {type(self.result).__name__}: a selection holds the result its method "
                "returned"
            )
        if not isinstance(self.report, MissingDataReport):
            raise ValueError(
                f"report {self.report!r} is a {type(self.report).__name__}: a selection holds the report its exclusions "
                "were read into"
            )
        kept = tuple(self.kept)
        for identifier in kept:
            if not isinstance(identifier, str) or not identifier:
                raise ValueError(f"kept event {identifier!r} is not text: a kept event is named by its identifier")
        identifiers = [identifier for identifier, _, _ in self.result.events]
        positions = {identifier: position for position, identifier in enumerate(identifiers)}
        last = -1
        for identifier in kept:
            if identifier not in positions:
                raise ValueError(
                    f"kept identifier {identifier!r} names no event of the result: the kept events are the method's own "
                    f"events, and the result states {', '.join(repr(name) for name in identifiers) or 'none'}"
                )
            if positions[identifier] <= last:
                raise ValueError(
                    f"kept identifier {identifier!r} is not after the one before it: the kept events are the result's "
                    "events in the result's order, each at most once"
                )
            last = positions[identifier]
        foreign = [identifier for identifier in self.report.exclusions.records if identifier not in positions]
        if foreign:
            raise ValueError(
                f"the exclusion record names {', '.join(repr(name) for name in foreign)}, which names no event of the "
                f"result: an exclusion is a removal of one of the method's own events, and the result states "
                f"{', '.join(repr(name) for name in identifiers) or 'none'}"
            )
        for identifier in identifiers:
            if identifier not in self.report.measures:
                raise ValueError(
                    f"the report holds no measure of {identifier!r}: a selection measures every event its result states, "
                    "because the exclusion is read from that measure"
                )
            if identifier in kept and identifier in self.report.exclusions.records:
                raise ValueError(
                    f"identifier {identifier!r} is kept and excluded: a kept event is one no exclusion removed"
                )
            if identifier not in kept and identifier not in self.report.exclusions.records:
                raise ValueError(
                    f"identifier {identifier!r} is neither kept nor excluded: every event the result states is one the "
                    "exclusions keep or one they removed, because an event no exclusion removed is kept"
                )
        object.__setattr__(self, "kept", kept)


def missing_measure(
    values: pd.Series,
    step: pd.Timedelta | str,
    start: pd.Timestamp,
    end: pd.Timestamp,
    separation: pd.Timedelta | str,
) -> MissingMeasure:
    """The missing steps of one event's widened span, and the fraction they are of it.

    `values` is one product's values as its adaptor delivers them, indexed by their stamps, and `step` is the step the
    adaptor declares them at, which is the grid the measure is taken on. `start` and `end` bound the event, `end` being
    the instant its last step ends, and `separation` is the variable's separation: the span measured is `[start -
    separation, end + separation)`. The event's start is a stamp of the record's grid, so the span's steps are counted
    from it in the declared step each way, and a step is missing when the record states no reading at it, whether the
    index omits its stamp or the value there is absent.
    """
    series = _series(values)
    measured_step = _duration(step, "the declared step")
    widening = _separation(separation)
    first = _instant(start, "the event's start")
    last = _instant(end, "the event's end")
    if last < first:
        raise ValueError(f"event end {last} is before its start {first}, so the span it widens runs backwards")
    step_ns = measured_step.value
    # The steps before the start are those the widening holds whole, and the steps inside the span are the start's own
    # step and every step after it until the widened end, counted with the ceiling because a part of a step still holds
    # the steps whose stamps fall inside it.
    before = int(widening // measured_step)
    inside = -(-((last - first).value + widening.value) // step_ns)
    if before + inside < 1:
        raise ValueError(
            f"the span {first - widening} to {last + widening} holds no step of the series' {measured_step} grid, so it "
            "states no measure"
        )
    span = pd.date_range(first - before * measured_step, periods=before + inside, freq=measured_step)
    return MissingMeasure(missing_steps=int(series.reindex(span).isna().sum()), span_steps=len(span))


def event_identifier(variable: str, product: str, start: pd.Timestamp) -> str:
    """The identifier of one event: the variable it was selected from, the source product, and the instant it starts.

    `variable` is `rain` or `surge`, `product` names the delivered product the values came from, and `start` is the
    stamp of the event's first step. The start is written as an ISO 8601 instant, so an identifier states the instant
    unambiguously in one text and the configuration's exclusion list can name it.
    """
    _require_text(variable, "the variable")
    _require_text(product, "the product")
    instant = _instant(start, "the event's start")
    return f"{variable}:{product}:{instant.isoformat()}"


def apply_exclusions(
    events: Sequence[tuple[str, pd.Timestamp, pd.Timestamp]],
    measures: Mapping[str, MissingMeasure],
    statistics: EventStatistics,
    settings: EventDefinitionConfiguration,
    variable: str,
    product: str,
) -> tuple[tuple[str, ...], ExclusionRecord]:
    """The identifiers the configured exclusions keep, and the record of every event they removed.

    `events` are the events the method returned, each as its identifier and its bounds, and `measures` is the measure of
    each of them. `statistics` is the per-event statistics the method read, which states the keys of each event in the
    order the events were read, so a label is paired with its event by position: the label is the event's start instant
    on the current side and the pre-refactor frame's own label on the legacy side, and only the position identifies it on
    both. `settings` is the configuration, whose `exclusion_percent_missing` and `exclusion_identifiers` are the two
    exclusions T1's `exclusions` table states. `variable` and `product` are the selection's own scope: it reads only the
    listed identifiers whose `(variable, product)` is that pair, because an identifier states the selection it names and
    another selection of the same run reads it.

    An event is excluded when its measure's percentage exceeds the configured one and when a configured identifier names
    it. The comparison is exact rather than in floating point (`_above`), so an event at exactly the threshold is kept:
    the threshold is the largest percentage a kept event may hold. An identifier naming no event of `events` raises
    `UnmatchedExclusionError` when it is of this selection's scope, because a listed exclusion no event of the run
    carries is a decision its writer believes is live and no selection ever reads. An identifier of another scope is
    this selection's to ignore and `check_exclusion_scopes` is the one that refuses it when no selection holds it.
    """
    rows = tuple(_event_row(row) for row in events)
    identifiers = [identifier for identifier, _, _ in rows]
    if len(set(identifiers)) != len(identifiers):
        repeated = sorted({identifier for identifier in identifiers if identifiers.count(identifier) > 1})
        raise ValueError(f"identifiers {repeated} are stated more than once: an identifier names one event")
    if not isinstance(measures, Mapping):
        raise ValueError(
            f"measures {measures!r} is a {type(measures).__name__}, not a mapping of measures by identifier"
        )
    if not isinstance(statistics, EventStatistics):
        raise ValueError(
            f"statistics {statistics!r} is a {type(statistics).__name__}: an exclusion publishes the statistics its gap "
            "left undefined, which the event set states"
        )
    if not isinstance(settings, EventDefinitionConfiguration):
        raise ValueError(
            f"settings {settings!r} is a {type(settings).__name__}: the exclusions are the configuration's, read from its "
            "`exclusions` table"
        )
    labels = statistics.events
    if len(labels) != len(rows):
        raise ValueError(
            f"the statistics state {len(labels)} event(s) and the events {len(rows)}: an exclusion reads each event's "
            "undefined statistics by the position its label holds, so the two are read over one event set"
        )
    for identifier in identifiers:
        if identifier not in measures:
            raise ValueError(
                f"no measure of {identifier!r} is stated: an exclusion reads a measure, and an event measured at no span "
                "is neither kept nor excluded"
            )
    unmeasured = sorted(set(measures) - set(identifiers))
    if unmeasured:
        raise ValueError(
            f"measure(s) of {', '.join(repr(name) for name in unmeasured)} name no event of the selection: a report "
            "states the measure of the events the method returned"
        )
    threshold = _threshold(settings.exclusion_percent_missing)
    _require_text(variable, "the variable")
    _require_text(product, "the product")
    listed = tuple(
        identifier
        for identifier in settings.exclusion_identifiers
        if read_exclusion_identifier(identifier)[:2] == (variable, product)
    )
    unmatched = [identifier for identifier in listed if identifier not in set(identifiers)]
    if unmatched:
        raise UnmatchedExclusionError(
            f"identifier(s) {', '.join(repr(name) for name in unmatched)} name no event of the selection, whose events "
            f"are {', '.join(repr(name) for name in identifiers) or 'none'}: an exclusion that matches nothing is one "
            "the run never reads"
        )
    kept: list[str] = []
    records: dict[str, _Exclusion] = {}
    for identifier, label in zip(identifiers, labels, strict=True):
        if identifier in listed:
            records[identifier] = _Exclusion(reason=LISTED, undefined=statistics.undefined(label))
        elif threshold is not None and _above(measures[identifier], threshold):
            records[identifier] = _Exclusion(reason=PERCENT_MISSING, undefined=statistics.undefined(label))
        else:
            kept.append(identifier)
    return tuple(kept), ExclusionRecord(records=records)


def check_exclusion_scopes(identifiers: Iterable[str], scopes: Iterable[tuple[str, str]]) -> None:
    """Refuse a listed identifier whose `(variable, product)` is the scope of no selection the run makes.

    `apply_exclusions` reads only the identifiers of its own scope, so an identifier naming a product no selection runs
    on would be read by none of them. The first row of the run that reads the list calls this with the identifiers the
    configuration lists and the `(variable, product)` of every selection the run makes, so the identifier is refused
    once, naming it, instead of passing unread. Scopes are compared as equal pairs. An identifier of a scope some
    selection holds is that selection's to match against its events.
    """
    held = set(scopes)
    unknown = [identifier for identifier in identifiers if read_exclusion_identifier(identifier)[:2] not in held]
    if unknown:
        known = ", ".join(f"{variable}:{product}" for variable, product in sorted(held))
        raise UnmatchedExclusionError(
            f"identifier(s) {', '.join(repr(name) for name in unknown)} name the scope of no selection of the run, whose "
            f"selections are {known or 'none'}: an exclusion that names no selection is one the run never reads"
        )


def _above(measure: MissingMeasure, threshold: float) -> bool:
    """Whether `measure`'s percentage is above `threshold`, compared in exact arithmetic rather than in floating point.

    Two roundings have to be kept out of this comparison, and each has a spelling that lets one in.

    The first is the measure's own: `percent > threshold` reads a measure at exactly the threshold as above it whenever
    the percentage is not a binary fraction, because one step of ten is `10.000000000000002` as a float. The comparison
    multiplies out to `100 * missing > threshold * span` instead, so no division is taken at all.

    The second is the threshold's: the configuration holds the number its writer stated as a float, and that float is a
    hair off the decimal for most percentages — `10.1` is stored at 10.099999999999999644…, `0.7` at 0.6999999999999999…,
    `4.35` at 4.3499999999999996… — so reading the float's binary value would exclude an event at exactly the percentage
    the writer named. `repr` is the shortest decimal that round-trips to that float, which is the text the writer typed,
    and `Decimal(repr(...))` converts it without a second rounding. Every term is then an exact integer or rational, and
    an event at the threshold is kept however the two counts divide and however the percentage is written.
    """
    return 100 * measure.missing_steps > Fraction(Decimal(repr(threshold))) * measure.span_steps


def _series(values: object) -> pd.Series:
    """Return `values` as the series a measure is read over, refusing an index that states no grid of stamps."""
    if not isinstance(values, pd.Series):
        raise ValueError(
            f"values {type(values).__name__} is not a pandas.Series: a measure is read over one product's values "
            "indexed by their stamps"
        )
    index = values.index
    if not isinstance(index, pd.DatetimeIndex):
        raise ValueError(
            f"the index is a {type(index).__name__}, not a pandas.DatetimeIndex: a step is a stamp of the record, and an "
            "index of another kind states none of them"
        )
    if not index.is_unique:
        raise ValueError("the index states a stamp more than once, so no step holds one reading")
    return values


def _event_row(row: object) -> tuple[str, pd.Timestamp, pd.Timestamp]:
    """Return `row` as one event's identifier and bounds, refusing a row that is not three parts of those types."""
    if isinstance(row, str | bytes) or not isinstance(row, Sequence):
        raise ValueError(f"event {row!r} is a {type(row).__name__}: it is its identifier, its start and its end")
    parts = tuple(row)
    if len(parts) != 3:
        raise ValueError(f"event {row!r} holds {len(parts)} part(s): it is its identifier, its start and its end")
    identifier, start, end = parts
    if not isinstance(identifier, str) or not identifier:
        raise ValueError(f"event identifier {identifier!r} is not text: an identifier names one event")
    for instant in (start, end):
        _instant(instant, f"event {identifier!r} bound")
    if end < start:
        raise ValueError(f"event {identifier!r} ends at {end} before it starts at {start}")
    return identifier, start, end


def _threshold(value: object) -> float | None:
    """Return the configured percent-missing threshold, refusing a value outside `[0, 100]` or of another type."""
    if value is None:
        return None
    if isinstance(value, bool) or not isinstance(value, int | float):
        raise ValueError(
            f"the percent-missing threshold {value!r} is a {type(value).__name__}: it is a number in [0, 100]"
        )
    if pd.isna(value) or not 0 <= value <= 100:
        raise ValueError(f"the percent-missing threshold {value!r} is outside [0, 100], which is what a percentage is")
    return float(value)


def _require_text(value: object, name: str) -> None:
    """Refuse a `value` that is not the non-empty text `name` is stated as."""
    if not isinstance(value, str) or not value:
        raise ValueError(f"{name} {value!r} is not text: it names one thing of the identifier")


def _instant(value: object, name: str) -> pd.Timestamp:
    """Return `value` as the instant it is, refusing another type and a stamp that states no instant."""
    if not isinstance(value, pd.Timestamp):
        raise ValueError(f"{name} {value!r} is a {type(value).__name__}, not a pandas.Timestamp")
    if pd.isna(value):
        raise ValueError(f"{name} {value!r} states no instant")
    return value


def _duration(value: object, name: str) -> pd.Timedelta:
    """Return `value` as the positive duration it is or spells, refusing a value of another type and a non-duration."""
    if isinstance(value, pd.Timedelta):
        duration = value
    elif isinstance(value, str):
        try:
            duration = pd.Timedelta(value)
        except ValueError as error:
            raise ValueError(f"{name} {value!r} is no duration `pandas.Timedelta` parses") from error
    else:
        raise ValueError(f"{name} {value!r} is a {type(value).__name__}: a duration is a pandas.Timedelta or its text")
    if pd.isna(duration) or duration <= pd.Timedelta(0):
        raise ValueError(f"{name} {value!r} is not positive: a step is a positive stretch of the record")
    return duration


def _separation(value: object) -> pd.Timedelta:
    """Return `value` as the separation the span is widened by, refusing a negative one and no instant at all.

    A separation of zero is read rather than refused: it states that the span is the event's own steps and nothing
    beside them, which is a measure a run may ask for even though the event definition's own separation is positive.
    """
    if isinstance(value, pd.Timedelta):
        separation = value
    elif isinstance(value, str):
        try:
            separation = pd.Timedelta(value)
        except ValueError as error:
            raise ValueError(f"the separation {value!r} is no duration `pandas.Timedelta` parses") from error
    else:
        raise ValueError(
            f"the separation {value!r} is a {type(value).__name__}: a duration is a pandas.Timedelta or its text"
        )
    if pd.isna(separation) or separation < pd.Timedelta(0):
        raise ValueError(f"the separation {value!r} is negative: a span is widened by zero or more")
    return separation
