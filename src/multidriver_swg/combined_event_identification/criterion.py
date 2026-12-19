"""The criterion a selection reads, the levels it is given, and the registry of the methods that resolve to it.

A selection decides which candidates an event set keeps, and this module is the one statement of how the decision is
written: the criterion is an expression of threshold tests over a statistic vector, `evaluate` reads one vector to a
verdict, and `keep` applies the verdict to the candidates. `Pair` holds one threshold test, over one `StatisticKey` at
one threshold, and `AnyOf` and `AllOf` hold one member per branch, a member being a pair or another node. The threshold
arrives as a value and never as a return period: `ReturnPeriodParameters` states the return periods, and the caller
resolves each to the level that value is, so no rule of this module depends on a fit it cannot see.

A statistic the record does not state reaches no threshold. Such a pair is unevaluated rather than failed, and
`evaluate` returns every unevaluated pair beside the verdict, because a criterion that passed over a statistic with a
gap in its window would select an event on the statistics it could read while reporting a comparison it never made.
`AnyOf` selects when a member is reached and `AllOf` selects only when every member is reached, so an unevaluated or an
unreached member refuses an `all_of` selection. A pair whose value is NaN WAS evaluated and did not reach its threshold,
which is a different statement from a statistic the record does not state, and the two are never folded together.

A pair names where its threshold came from. `fitted` is the source of a level a fit states, `configured` the source of
the value a method's own parameters state, and `empirical` the source of a level ranked from the candidate set, which
the parent architecture admits for diagnostics only: the amendment that holds that source is stated as `OD_13` below
and quoted by every refusal of it, so this module refuses the word by name until that amendment resolves, and admits no
other word. A duration statistic's configured threshold admits the fitted level alone, because that threshold IS the
fitted level of the statistic's return period: a table naming `configured` there is refused, though a pair still admits
it for the value a method's own parameters state.

The levels a fit states arrive as a `LevelMap`: each statistic at its level for that statistic's configured return
period, beside the identity of the fits. `check_floor` refuses a fitted level at or below the candidate floor, because
a floor above a level censors the selection, and it compares in the floor's own quantity: a depth in millimetres for
rain, a level in feet for surge. A rain window or trailing statistic is a mean per hour, so its depth over its duration
is that mean times the duration's hours; a rain window depth is a depth already, and a peak is one step's own reading.
`RateRecord` holds what a run publishes about the rate its criterion realized: the rate of the refit the run selected
with, the band of the rate across the refits it was handed, the candidate events per year, the configured statistics and
levels, and the events each statistic adds beyond those the one-step statistic selects.

A selection method is a function registered in a `MethodRegistry`, one registry per variable. Its registration states the
parameter type the method takes, the function from those parameters to the `StatisticKey`s it reads, the pair it
runs both sides of where it has one, the extra inputs it names, and optionally a candidate-phase callable. The registry is
a closed set per variable: a second registration of one name is refused when the decorator is applied, and a lookup of a
name the registry does not hold is refused naming it, because a method name a run cannot resolve is a configuration error
and never a default. A method with no pair has no pre-refactor side to run, and says so with `NoPreRefactorSideError`
rather than selecting with the current code under a run that asked for the legacy one. A method that states no candidate
callable has no candidate phase, and a caller asking one for that method is refused with `NoCandidatePhaseError` naming
it.

A candidate-phase callable takes the series, the variable's `VariableDefinition` and the method's parameters, and returns
a `CandidateSet`: the floor-gated `Candidate` events of the independent rule, each carrying its `Event` span and the
statistic vector read over it, beside the candidate floor. The callable reads no level map, so a run with no fits can
publish its candidate set before the fits exist; the method's own final selection calls the same candidate construction,
so the two phases build the same independent events from the same definition.

A resolved criterion is published as a document of plain mappings, lists, text and numbers: a pair node states the
statistic's name, its duration (or `None` for `peak`), the threshold and its source, and a branch node states its node
name and its member documents. `write_criterion` produces that document from a `Pair`, `AnyOf` or `AllOf`, and
`read_criterion` reads one back into the same nodes, refusing a missing or unknown field by its path, so a reader of the
selected payload or of the event set reads one resolved criterion through one codec. `evaluate` over a criterion read
back from its document returns the verdict the original criterion states on the same vector.

`SelectionResult` is the one result type a selection returns: the method and its parameters, the separation the events
were bounded at, each event's identifier and its bounds in the order the method returned them, the per-event statistics,
the resolved criterion, and the rate figures and optional method record where the method reads them.
`MULTI_DURATION_DESCRIPTION` is the published description of the multi-duration return-period method, and it carries
the source that method follows.

The multi-duration return-period method is one method over two variables, so everything it does around the criterion is
stated here once rather than in each selection module: `refits` reads the level maps a caller hands in, `level_at` and
`reaches`/`reaches_any` read a hit against them, `configured_refit` cuts a refit to the statistics the method models,
`candidate_labels` gates the candidates on the quantity the floor is stated in, and `rate_record` publishes what the
selection realized. Only the quantity a floor is stated in belongs to the variable — a depth in millimetres for rain, a
level in feet for surge — and each selection module reads its own figure and hands it in, so no gate branches on which
variable it is. `with_peak` and `durations_of` are the two readings of a declared statistic set that both modules share.
"""

from __future__ import annotations

import math
from collections.abc import Callable, Collection, Iterable, Iterator, Mapping, Sequence
from dataclasses import dataclass, field
from types import MappingProxyType
from typing import TypeVar

import pandas as pd

from multidriver_swg.combined_event_identification.configuration import (
    RAIN,
    SURGE,
    ConfigurationError,
)
from multidriver_swg.combined_event_identification.independence import Event
from multidriver_swg.combined_event_identification.statistics import (
    PEAK,
    TRAILING_MEAN,
    WINDOW_DEPTH,
    EventStatistics,
    StatisticKey,
)

__all__ = [
    "AllOf",
    "AnyOf",
    "Candidate",
    "CandidateSet",
    "DuplicateMethodRegistration",
    "LevelMap",
    "MULTI_DURATION_DESCRIPTION",
    "MethodRegistry",
    "NoCandidatePhaseError",
    "NoPreRefactorSideError",
    "Pair",
    "RateRecord",
    "ReturnPeriodParameters",
    "SelectionResult",
    "UnknownMethodError",
    "UnofferedStopRuleError",
    "Verdict",
    "candidate_labels",
    "check_floor",
    "configured_refit",
    "durations_of",
    "evaluate",
    "keep",
    "level_at",
    "rate_record",
    "reaches",
    "reaches_any",
    "read_criterion",
    "refits",
    "register_method",
    "with_peak",
    "write_criterion",
]

# The sources a pair admits. `configured` is the value a method's own parameters state and `fitted` the level a fit
# states; `empirical` is named here only so its refusal can say why. A duration statistic's configured threshold admits
# the fitted level alone, which is the narrower set `THRESHOLD_SOURCES` states.
CONFIGURED = "configured"
FITTED = "fitted"
EMPIRICAL = "empirical"
PAIR_SOURCES = (CONFIGURED, FITTED)
THRESHOLD_SOURCES = (FITTED,)

# The parent amendment that holds the empirical return period as a threshold source, quoted by every refusal of it.
OD_13 = "OD-13"  # planning-ref-ok: the refusal the criterion requires names the amendment that holds the source

_F = TypeVar("_F", bound=Callable[..., object])


class UnknownMethodError(ValueError):  # noqa: N818  (the name the selection contract is written against)
    """A method name an entry point or a registry was asked for, and the registry of that variable does not hold."""


class NoCandidatePhaseError(ValueError):  # noqa: N818  (the name the selection contract is written against)
    """A method with no candidate callable, asked for its candidate set, which its registration does not state."""


class NoPreRefactorSideError(ValueError):  # noqa: N818  (the name the selection contract is written against)
    """A method with no pair, asked to run a run's pre-refactor side, which has no legacy function to run."""


class DuplicateMethodRegistration(ValueError):  # noqa: N818  (the name the registry contract is written against)
    """A second registration of one method name, which would silently replace the first."""


class UnofferedStopRuleError(ValueError):  # noqa: N818  (the name the selection contract is written against)
    """A stop rule a selection method does not offer, named beside the rule that method does offer."""


@dataclass(frozen=True)
class Pair:
    """One threshold test: a statistic, the threshold it reaches, and where that threshold came from.

    `statistic` names the quantity the test reads, `threshold` the value the statistic must reach or exceed, and
    `source` the word that says where the value came from, one of `configured` and `fitted`. The threshold is a value
    and never a return period: the caller resolves the return period to the level that value is, so this object states
    a comparison and not a fit. An `empirical` source is refused by name, naming the parent amendment that holds it.
    """

    statistic: StatisticKey
    threshold: float
    source: str

    def __post_init__(self) -> None:
        """Refuse a statistic of another type, a threshold no number states, and a source the design does not admit."""
        if not isinstance(self.statistic, StatisticKey):
            raise ConfigurationError(
                f"statistic {self.statistic!r} is a {type(self.statistic).__name__}: a pair tests one statistic, and a "
                "statistic of this package is a StatisticKey"
            )
        object.__setattr__(self, "threshold", _number(self.threshold, f"the threshold of statistic {self.statistic}"))
        _pair_source(self.source, f"the threshold source of statistic {self.statistic}")

    def reached(self, value: float | None) -> bool:
        """Whether `value` reaches this pair's threshold; an undefined value reaches nothing.

        A NaN is a value the record states and fails every comparison, so it is not reached and is not undefined: the
        caller reads `None` as the record stating no value and a NaN as one it states and no threshold admits.
        """
        return value is not None and value >= self.threshold


@dataclass(frozen=True)
class AnyOf:
    """A criterion that selects when one of its members is reached.

    `members` is one pair or node per branch, and at least one is stated. A member node is reached exactly when it
    selects, so a nested `any_of` reached by any of its own members reaches this one.
    """

    members: tuple[Pair | AnyOf | AllOf, ...]

    def __post_init__(self) -> None:
        """Replace `members` with its validated tuple, refusing an empty branch set and a member that is no node."""
        object.__setattr__(self, "members", _members(self.members))


@dataclass(frozen=True)
class AllOf:
    """A criterion that selects only when every member is reached.

    `members` is one pair or node per branch, and at least one is stated. A member that is unevaluated, or one that
    was evaluated and not reached, refuses the selection, so an `all_of` over a statistic the record does not state
    selects nothing rather than everything it could still read.
    """

    members: tuple[Pair | AnyOf | AllOf, ...]

    def __post_init__(self) -> None:
        """Replace `members` with its validated tuple, refusing an empty branch set and a member that is no node."""
        object.__setattr__(self, "members", _members(self.members))


@dataclass(frozen=True)
class Candidate:
    """One candidate event of a candidate phase: its span and the statistic vector read over it.

    `span` is the event's `Event` bounds from the independence rule, and `vector` maps each statistic the method reads,
    beside `peak`, to its value or to `None` where the record states none. The mapping is copied into a read-only one,
    so a caller changing the dict it passed cannot change a candidate vector a run has published.
    """

    span: Event
    vector: Mapping[StatisticKey, float | None]

    def __post_init__(self) -> None:
        """Refuse a span that is no `Event`, a vector that is no mapping, and a key or value of another type."""
        if not isinstance(self.span, Event):
            raise ValueError(
                f"span {self.span!r} is a {type(self.span).__name__}: a candidate's span is the Event of the "
                "independence rule that bounds its first and last active steps"
            )
        if not isinstance(self.vector, Mapping):
            raise ValueError(
                f"vector {self.vector!r} is a {type(self.vector).__name__}: a candidate maps each statistic to the "
                "value read over its event, or to None where the record states none"
            )
        resolved: dict[StatisticKey, float | None] = {}
        for key, value in self.vector.items():
            if not isinstance(key, StatisticKey):
                raise ValueError(
                    f"statistic {key!r} is a {type(key).__name__}: a candidate's vector maps a StatisticKey to its value"
                )
            if value is not None and (isinstance(value, bool) or not isinstance(value, int | float)):
                raise ValueError(
                    f"value {value!r} of statistic {key} is a {type(value).__name__}: a statistic's value is a number or "
                    "None where the record states none"
                )
            resolved[key] = None if value is None else float(value)
        object.__setattr__(self, "vector", MappingProxyType(resolved))


@dataclass(frozen=True)
class CandidateSet:
    """A method's candidate phase: its floor-gated candidates in time order, beside the floor they were gated at.

    `candidates` holds one `Candidate` per independent event whose own candidate measure reaches `floor`, in the order
    the independence rule states its events, and `floor` is the candidate floor the method's parameters state. The tuple
    of candidates is copied, so a caller's later edit to a list it passed cannot change a published candidate set.
    """

    candidates: tuple[Candidate, ...]
    floor: float

    def __post_init__(self) -> None:
        """Refuse a candidate list that is no sequence of `Candidate`s, and a floor no positive finite number states."""
        if isinstance(self.candidates, str | bytes) or not isinstance(self.candidates, Sequence):
            raise ValueError(
                f"candidates {self.candidates!r} is a {type(self.candidates).__name__}: a candidate set states one "
                "candidate per floor-gated event"
            )
        candidates = tuple(self.candidates)
        for candidate in candidates:
            if not isinstance(candidate, Candidate):
                raise ValueError(
                    f"candidate {candidate!r} is a {type(candidate).__name__}: a candidate set holds Candidate events"
                )
        object.__setattr__(self, "candidates", candidates)
        object.__setattr__(self, "floor", _positive(self.floor, "the candidate floor"))


@dataclass(frozen=True)
class Verdict:
    """What a criterion states about one statistic vector: whether it selects, and the pairs it could not evaluate.

    `unevaluated` holds one entry per pair whose statistic the vector states no value for, in the criterion's own
    order, so a caller reporting a missing selection can name the statistics it never compared.
    """

    selected: bool
    unevaluated: tuple[Pair, ...]

    def __post_init__(self) -> None:
        """Refuse a selection flag of another type, and an unevaluated set holding anything but pairs."""
        if not isinstance(self.selected, bool):
            raise ValueError(
                f"selected {self.selected!r} is a {type(self.selected).__name__}: a verdict selects or does not"
            )
        unevaluated = tuple(self.unevaluated)
        for pair in unevaluated:
            if not isinstance(pair, Pair):
                raise ValueError(f"unevaluated {pair!r} is a {type(pair).__name__}: only a pair is left unevaluated")
        object.__setattr__(self, "unevaluated", unevaluated)


def evaluate(criterion: Pair | AnyOf | AllOf, vector: Mapping[StatisticKey, float | None]) -> Verdict:
    """Read `vector` against `criterion` into the verdict it states.

    `vector` maps a statistic to its value, or to `None` where the record states none; a statistic the vector does not
    carry at all states no value either, so a vector missing a key and one holding `None` for it are one statement.
    Every pair of the criterion is evaluated once, in the criterion's own order, so the unevaluated set is complete
    and does not depend on which branch the selection settled on.
    """
    if not isinstance(vector, Mapping):
        raise ValueError(
            f"vector {vector!r} is a {type(vector).__name__}: a criterion is read over a mapping of statistic to value"
        )
    reached, unevaluated = _read(criterion, vector)
    return Verdict(selected=reached, unevaluated=unevaluated)


def keep(
    events: Iterable[object],
    vectors: Mapping[object, Mapping[StatisticKey, float | None]],
    criterion: Pair | AnyOf | AllOf,
) -> tuple[object, ...]:
    """The events of `events` whose vector selects, in the order `events` states them.

    `vectors` is the vector of each event, by event. An event it does not carry is refused by name rather than
    dropped: an event whose statistics were never read would otherwise leave the selection as a candidate its caller
    believes the criterion refused.
    """
    if not isinstance(vectors, Mapping):
        raise ValueError(
            f"vectors {vectors!r} is a {type(vectors).__name__}: the filter reads one vector per event, by event"
        )
    kept: list[object] = []
    for event in events:
        if event not in vectors:
            raise KeyError(
                f"event {event!r} carries no vector: the filter reads one vector per event, and an event without one is "
                "a candidate whose statistics were never read"
            )
        if evaluate(criterion, vectors[event]).selected:
            kept.append(event)
    return tuple(kept)


def write_criterion(criterion: Pair | AnyOf | AllOf) -> dict[str, object]:
    """`criterion` as the criterion document form: plain mappings, lists, text and numbers a reader reads back.

    A pair node states the statistic's name, its duration (or `None` for `peak`), the threshold and the threshold source.
    A branch node states its node name (`any_of` or `all_of`) beside one member document per branch, in the criterion's
    own order. The document holds no `Pair`, `StatisticKey` or `Timedelta`, so a JSON writer serializes it without a
    default encoder and `read_criterion` reads it back.
    """
    if not isinstance(criterion, Pair | AnyOf | AllOf):
        raise ConfigurationError(
            f"criterion {criterion!r} is a {type(criterion).__name__}: a resolved criterion is a Pair, an AnyOf or an "
            "AllOf"
        )
    return _criterion_document(criterion)


def read_criterion(document: object, *, path: str = "criterion") -> Pair | AnyOf | AllOf:
    """The resolved criterion `document` states in the criterion document form, refusing a field it does not state.

    `document` is the mapping `write_criterion` returns, or an equal mapping decoded from JSON, and `path` is the
    dotted path every refusal names. A node states `node`, a pair states `statistic`, `duration`, `threshold` and
    `source`, and a branch states `members`; a missing field, an unknown field, a node word outside the three and a
    member that is no document are each refused naming the field's path, so a document another writer produced is
    refused rather than half-read.
    """
    return _read_criterion_document(document, path)


@dataclass(frozen=True)
class LevelMap:
    """The levels one refit states: each statistic's fitted level, beside the identity of the fits.

    `levels` maps a statistic to its level at that statistic's configured return period, which is the quantity the
    statistic itself is measured in. `fits_identity` is whatever identifies the fits the levels came from, and the event
    set records it, so a refit that cannot be named is refused here rather than recorded as an unnamed fit. The mapping
    is copied into a read-only one, so a caller changing the dict it passed cannot change a level map a run has clicked.
    """

    levels: Mapping[StatisticKey, float]
    fits_identity: object

    def __post_init__(self) -> None:
        """Refuse a level set of no statistic, a statistic of another type, a level no number states, and no identity."""
        if not isinstance(self.levels, Mapping):
            raise ConfigurationError(
                f"levels {self.levels!r} is a {type(self.levels).__name__}: a refit states one level per statistic"
            )
        if not self.levels:
            raise ConfigurationError(
                "a refit states no level: a level map holds one level per statistic the fits state, and a map holding "
                "none names no fit"
            )
        resolved: dict[StatisticKey, float] = {}
        for key, level in self.levels.items():
            if not isinstance(key, StatisticKey):
                raise ConfigurationError(
                    f"statistic {key!r} is a {type(key).__name__}: a level is fitted for a StatisticKey of this package"
                )
            resolved[key] = _number(level, f"the level of statistic {key}")
        if self.fits_identity is None:
            raise ConfigurationError(
                "the fits' identity is absent: the event set records the identity of the fits it was selected with, and "
                "a refit that cannot be named is recorded as an unnamed fit"
            )
        object.__setattr__(self, "levels", MappingProxyType(resolved))

    def level(self, key: StatisticKey) -> float:
        """The level `key` states, refusing a statistic these fits state no level for."""
        try:
            return self.levels[key]
        except KeyError as error:
            held = ", ".join(str(known) for known in self.levels)
            raise KeyError(f"statistic {key} holds no level: the fits state {held}") from error


def check_floor(levels: Mapping[StatisticKey, float], *, variable: str, floor: float) -> None:
    """Refuse every level of `levels` at or below the candidate `floor`, naming the statistic it belongs to.

    `variable` decides the quantity the comparison is made in. For rain the floor is a depth in millimetres, so a
    window or trailing statistic's mean per hour is read as the depth it states over its own duration, a window depth
    is that depth already, and a peak is one step's own reading. For surge the floor is a level in feet and every
    statistic of a level's series is a level, so the level itself is compared. A floor above a level censors the
    selection, which is why this refusal stops the run rather than adjusting the level.
    """
    if variable not in (RAIN, SURGE):
        raise ConfigurationError(
            f"variable {variable!r} is not one of {RAIN!r}, {SURGE!r}: the floor's quantity is the variable's own"
        )
    below = _number(floor, "the candidate floor")
    for key, level in levels.items():
        if not isinstance(key, StatisticKey):
            raise ConfigurationError(f"statistic {key!r} is a {type(key).__name__}: a level belongs to a StatisticKey")
        quantity = _floor_quantity(_number(level, f"the level of statistic {key}"), key, variable)
        if quantity > below:
            continue
        unit = "mm" if variable == RAIN else "ft"
        if variable == RAIN:
            measured = f"its depth over its duration is {quantity:g} {unit}"
        else:
            measured = f"its level is {quantity:g} {unit}"
        raise ConfigurationError(
            f"statistic {key} holds a fitted level of {level:g} {unit}, and {measured}, at or below the candidate floor "
            f"of {below:g} {unit}: a floor above a level censors the selection"
        )


@dataclass(frozen=True)
class RateRecord:
    """What a run publishes about the rate its criterion realized, over the refits it was handed.

    `realized_rate` is the selected events per year of the refit the run selected with, which is the first level map of
    `over`, and `band` is the lowest and highest rate across every refit, so a reader sees how far the rate moves when
    the fits are redrawn. `candidate_events_per_year` is the candidate set's size over the years of record,
    `statistics` and `levels` are the configured statistics and their levels in that first refit, `additions` counts the
    events each statistic selects that the one-step statistic does not, and `fits_identity` is the identity of the fits
    the run selected with.
    """

    realized_rate: float
    candidate_events_per_year: float
    statistics: tuple[StatisticKey, ...]
    levels: Mapping[StatisticKey, float]
    additions: Mapping[StatisticKey, int]
    band: tuple[float, float]
    fits_identity: object

    def __post_init__(self) -> None:
        """Refuse a figure no number states, a negative count, and a band that is not an ordered pair of rates."""
        object.__setattr__(self, "realized_rate", _rate(self.realized_rate, "the realized rate"))
        object.__setattr__(
            self, "candidate_events_per_year", _rate(self.candidate_events_per_year, "the candidate rate")
        )
        statistics = tuple(self.statistics)
        for key in statistics:
            if not isinstance(key, StatisticKey):
                raise ValueError(
                    f"statistic {key!r} is a {type(key).__name__}: a configured statistic is a StatisticKey"
                )
        additions = dict(self.additions)
        for key, count in additions.items():
            if not isinstance(key, StatisticKey):
                raise ValueError(f"statistic {key!r} is a {type(key).__name__}: an addition belongs to a StatisticKey")
            if isinstance(count, bool) or not isinstance(count, int) or count < 0:
                raise ValueError(
                    f"the additions of statistic {key} carry {count!r}: a count is a whole number, and none"
                )
        band = tuple(self.band)
        if len(band) != 2:
            raise ValueError(f"band {self.band!r} is not the low and the high rate of the refits")
        low, high = (_rate(rate, "a rate of the band") for rate in band)
        if low > high:
            raise ValueError(f"band {self.band!r} states its low rate above its high one")
        object.__setattr__(self, "statistics", statistics)
        object.__setattr__(self, "levels", MappingProxyType(dict(self.levels)))
        object.__setattr__(self, "additions", MappingProxyType(additions))
        object.__setattr__(self, "band", (low, high))

    @classmethod
    def over(
        cls,
        *,
        years: float,
        candidate_count: int,
        level_maps: Sequence[LevelMap],
        kept_counts: Sequence[int],
        kept_by_statistic: Mapping[StatisticKey, Collection[object]],
        peak: StatisticKey,
    ) -> RateRecord:
        """The record of a selection made over `level_maps`, the refits it was handed.

        `years` is the years of record the rates are counted over and `candidate_count` the size of the candidate set.
        `kept_counts` is the number of events the resolved criterion keeps under each level map, in `level_maps`'
        order: the first is the refit the run selected with, and the rate of each is the band's population.
        `kept_by_statistic` is the events each statistic's pair alone keeps under that first refit, `peak` included,
        which is what an addition is counted against. Every statistic the first refit states a level for must appear in
        `kept_by_statistic`, and so must `peak`, because an absent selection would otherwise be read as a statistic that
        selected nothing rather than as a selection nobody made.
        """
        counted_years = _positive(years, "the years of record")
        candidates = _count(candidate_count, "the candidate count")
        maps = tuple(level_maps)
        if not maps:
            raise ValueError(
                "no level map: a rate record is computed over the refits it is handed, and it was handed none"
            )
        for level_map in maps:
            if not isinstance(level_map, LevelMap):
                raise ValueError(f"level map {level_map!r} is a {type(level_map).__name__}: a refit is a LevelMap")
        counts = tuple(_count(count, "a kept count") for count in kept_counts)
        if len(counts) != len(maps):
            raise ValueError(
                f"{len(counts)} kept count(s) for {len(maps)} level map(s): one count is stated per refit, and the rate "
                "of each is the band's population"
            )
        for count in counts:
            if count > candidates:
                raise ValueError(
                    f"a refit keeps {count} event(s) of a candidate set of {candidates}: a selection keeps candidates and "
                    "creates none"
                )
        if not isinstance(peak, StatisticKey):
            raise ValueError(f"peak {peak!r} is a {type(peak).__name__}: the one-step statistic is a StatisticKey")
        selected = dict(kept_by_statistic)
        for key, events in selected.items():
            if not isinstance(key, StatisticKey):
                raise ValueError(f"statistic {key!r} is a {type(key).__name__}: a selection belongs to a StatisticKey")
            if isinstance(events, str | bytes) or not isinstance(events, Collection):
                raise ValueError(
                    f"the selection of statistic {key} is {events!r}: it is the events that statistic keeps"
                )
        first = maps[0]
        for key in first.levels:
            if key not in selected:
                raise ValueError(
                    f"statistic {key} holds a level and no selection: the additions count the events each statistic "
                    "selects, so every configured statistic states its selection"
                )
        if peak not in selected:
            raise ValueError(
                f"statistic {peak} states no selection: the additions count the events a statistic selects beyond those "
                "the one-step statistic selects, so the peak's own selection is stated"
            )
        rates = tuple(count / counted_years for count in counts)
        one_step = set(selected[peak])
        additions = {key: len(set(selected[key]) - one_step) for key in first.levels}
        return cls(
            realized_rate=rates[0],
            candidate_events_per_year=candidates / counted_years,
            statistics=tuple(first.levels),
            levels=first.levels,
            additions=additions,
            band=(min(rates), max(rates)),
            fits_identity=first.fits_identity,
        )


@dataclass(frozen=True)
class ReturnPeriodParameters:
    """The parameters a multi-duration return-period method takes, shared by the two variables that run it.

    `durations` are the durations of interest, each statistic being the variable's `trailing_mean@duration`; a duration
    must be positive and is stated once. `return_period` is the variable's return period in years, which applies to
    every duration statistic `return_periods` does not name, and `return_periods` is that per-statistic override.
    `threshold_sources` names the source of each duration statistic's threshold with no default, and `fitted` is the
    one admitted source — the `configured` word a pair may name is refused here, because a duration statistic's
    threshold is a fitted level — until the amendment `OD_13` names resolves. `candidate_floor` is the floor of the
    candidate set's statistic, in millimetres for rain and feet for surge, which `check_floor` compares a level against.

    A per-statistic return period or source naming a statistic outside `durations` is refused naming the key, because a
    duration the method does not model is no statistic the run can configure. The mappings are copied into read-only
    ones, so a caller changing the dict it passed cannot change parameters a run has already selected with.
    """

    durations: tuple[pd.Timedelta, ...]
    return_period: float
    threshold_sources: Mapping[StatisticKey, str]
    candidate_floor: float
    return_periods: Mapping[StatisticKey, float] = field(default_factory=dict)

    def __post_init__(self) -> None:
        """Read the durations, the periods, the sources and the floor, refusing every key the method does not model."""
        object.__setattr__(self, "durations", _durations(self.durations))
        object.__setattr__(self, "return_period", _positive(self.return_period, "the return period"))
        object.__setattr__(self, "candidate_floor", _positive(self.candidate_floor, "the candidate floor"))
        keys = self.statistic_keys()
        object.__setattr__(self, "return_periods", MappingProxyType(self._periods(keys)))
        object.__setattr__(self, "threshold_sources", MappingProxyType(self._sources(keys)))

    def statistic_keys(self) -> tuple[StatisticKey, ...]:
        """The statistics the method reads: one trailing mean per duration of interest, in the durations' order."""
        return tuple(StatisticKey(TRAILING_MEAN, duration) for duration in self.durations)

    def return_period_for(self, key: StatisticKey) -> float:
        """`key`'s own return period, or the variable's where the parameters state none for it."""
        _require_modelled(key, self.statistic_keys())
        return self.return_periods.get(key, self.return_period)

    def threshold_source_for(self, key: StatisticKey) -> str:
        """The source `key`'s threshold is named with, which this object refused to hold unset."""
        _require_modelled(key, self.statistic_keys())
        return self.threshold_sources[key]

    def _periods(self, keys: tuple[StatisticKey, ...]) -> dict[StatisticKey, float]:
        """The per-statistic return periods, refusing a statistic outside the durations and a period no years state."""
        if not isinstance(self.return_periods, Mapping):
            raise ConfigurationError(
                f"return_periods {self.return_periods!r} is a {type(self.return_periods).__name__}: it maps a statistic "
                "to the return period that overrides the variable's"
            )
        periods: dict[StatisticKey, float] = {}
        for key, years in self.return_periods.items():
            _require_modelled(key, keys)
            periods[key] = _positive(years, f"the return period of statistic {key}")
        return periods

    def _sources(self, keys: tuple[StatisticKey, ...]) -> dict[StatisticKey, str]:
        """The per-statistic threshold sources, refusing a missing one, an unmodelled key and a word not admitted."""
        if not isinstance(self.threshold_sources, Mapping):
            raise ConfigurationError(
                f"threshold_sources {self.threshold_sources!r} is a {type(self.threshold_sources).__name__}: it names "
                "the source of each statistic's threshold"
            )
        sources: dict[StatisticKey, str] = {}
        for key in keys:
            if key not in self.threshold_sources:
                raise ConfigurationError(
                    f"key {str(key)!r} states no threshold source: a statistic's threshold source is named with no "
                    "default, and no default stands in for a judgement the run has to make"
                )
        for key, source in self.threshold_sources.items():
            _require_modelled(key, keys)
            sources[key] = _threshold_source(source, f"the threshold source of statistic {key}")
        return sources


# The two inputs a multi-duration method names beside its parameters, which its rate record is read from: the
# covered-day calendar its rates are counted over, and the refits its criterion is resolved from. A selection module
# declares them in the method's registration from these names, so the declaration and the reader cannot drift apart.
CALENDAR = "calendar"
LEVEL_MAPS = "level_maps"

# The days a year of record is counted in, which is the divisor a covered-day calendar's day count is taken in.
DAYS_PER_YEAR = 365.25


def with_peak(declared: Sequence[StatisticKey]) -> tuple[StatisticKey, ...]:
    """`declared` with `peak` beside it, which every method is given and which a method may also declare."""
    peak = StatisticKey(PEAK)
    return tuple(declared) if peak in declared else (*declared, peak)


def durations_of(keys: Sequence[StatisticKey]) -> tuple[pd.Timedelta, ...]:
    """The distinct durations of `keys`, in their order, which are the widths the windows are read over."""
    durations: list[pd.Timedelta] = []
    for key in keys:
        if key.duration is not None and key.duration not in durations:
            durations.append(key.duration)
    return tuple(durations)


def refits(value: object) -> tuple[LevelMap, ...]:
    """The refits `value` hands in, refused where it is neither one level map nor a sequence of at least one."""
    if isinstance(value, LevelMap):
        return (value,)
    if isinstance(value, str | bytes) or not isinstance(value, Sequence):
        raise ValueError(
            f"input {LEVEL_MAPS!r} is {value!r}, a {type(value).__name__}: it is the refits the method selects over, one "
            "LevelMap each, and a run that has no fits cannot select with this method"
        )
    maps = tuple(value)
    if not maps:
        raise ValueError(
            f"input {LEVEL_MAPS!r} holds no level map: the method's criterion is a level of each duration of interest, "
            "and no refit leaves no level to read"
        )
    for level_map in maps:
        if not isinstance(level_map, LevelMap):
            raise ValueError(
                f"level map {level_map!r} is a {type(level_map).__name__}: a refit is a LevelMap of one level per "
                "statistic beside the identity of its fits"
            )
    return maps


def level_at(level_map: LevelMap, key: StatisticKey) -> float:
    """The level `level_map` states for `key`, refusing a refit that states none and naming that refit's fits."""
    try:
        return level_map.level(key)
    except KeyError as error:
        raise ValueError(
            f"the fits {level_map.fits_identity!r} state no level for statistic {key}: a refit is read over every "
            "statistic the method models, and a refit silent on one selects nothing the run could read"
        ) from error


def reaches(vector: Mapping[StatisticKey, float | None], key: StatisticKey, level: float) -> bool:
    """Whether `vector` states a value for `key` that reaches `level`; an unstated statistic reaches none."""
    value = vector.get(key)
    return value is not None and value >= level


def reaches_any(vector: Mapping[StatisticKey, float | None], keys: Sequence[StatisticKey], level_map: LevelMap) -> bool:
    """Whether `vector` reaches the level `level_map` states for any of `keys`."""
    return any(reaches(vector, key, level_at(level_map, key)) for key in keys)


def configured_refit(level_map: LevelMap, keys: Sequence[StatisticKey], peak: StatisticKey) -> LevelMap:
    """`level_map` cut to the statistics the method models, beside the one-step statistic where the refit states it.

    A refit may be handed more levels than this method reads, and the record it publishes holds the configured
    statistics and their levels: a foreign duration carried into it reports a statistic nothing selected with as though
    the run had configured it. Dropping it here keeps the record's statistics, levels and additions one statement of
    what the method reads, and a refit silent on a configured duration is still refused by `level_at`, naming it.
    """
    levels = {key: level_at(level_map, key) for key in keys}
    if peak in level_map.levels:
        levels[peak] = level_at(level_map, peak)
    return LevelMap(levels, level_map.fits_identity)


def candidate_labels(
    parameters: ReturnPeriodParameters,
    labels: Sequence[object],
    measures: Sequence[float | None],
) -> tuple[object, ...]:
    """The candidate labels a multi-duration selection filters: each label whose own `measures` reaches the floor.

    `measures` is one figure per label, in the labels' order, stated in the quantity the candidate floor is stated in:
    the depth an event holds over its own steps in millimetres for rain, and the event's peak level in feet for surge.
    Which quantity that is belongs to the variable and is the caller's to read; this gate compares a figure with the
    floor and states nothing about where the figure came from, so the two variables' gates are one test in two units
    rather than one test with a branch on which variable it is.

    The candidate set is a gate and not a second criterion: an event the floor leaves out is never filtered by the
    criterion, so it is not selected even where a statistic read beside it would reach a level, and the candidate rate
    the record publishes is counted on the set the floor states. A label whose measure is unstated reaches no floor, in
    the same way a statistic a vector does not state reaches no level.
    """
    floor = parameters.candidate_floor
    return tuple(
        label for label, measure in zip(labels, measures, strict=True) if measure is not None and measure >= floor
    )


def rate_record(
    parameters: ReturnPeriodParameters,
    *,
    vectors: Mapping[object, Mapping[StatisticKey, float | None]],
    candidates: Sequence[object],
    inputs: Mapping[str, object],
) -> tuple[RateRecord, float]:
    """The rate record a multi-duration method publishes, and the years of record its rates were counted over.

    The years are the covered days of the calendar the caller built from the product it delivered, counted in years of
    365.25 days. The realized rate is the first refit's, the band is the rate under every refit handed in, the candidate
    rate is the floor-gated candidate set over those years, and the events each statistic adds are counted under the
    first refit beyond the ones the one-step statistic selects. A refit that states no level for a duration the method
    models is refused by `level_at` instead of being read as a duration that selected nothing.

    The published statistics are the method's configured durations plus the one-step statistic, so a refit that also
    states a level for a duration this method does not model has that level dropped here: publishing it would report a
    statistic the configuration never stated, with a count of no additions, as though the run had asked for it.

    `vectors` is each candidate's statistic vector and `inputs` is what the caller stated besides the parameters, which
    is where the refits and the calendar are read from by the names this module and the method's registration share.
    """
    maps = refits(_supplied(inputs, LEVEL_MAPS, "resolve its criterion from"))
    years = _covered_years(_supplied(inputs, CALENDAR, "count its rates over"))
    keys = parameters.statistic_keys()
    peak = StatisticKey(PEAK)
    published = tuple(configured_refit(level_map, keys, peak) for level_map in maps)
    counts = tuple(
        sum(1 for label in candidates if reaches_any(vectors[label], keys, level_map)) for level_map in published
    )
    first = published[0]
    selected: dict[StatisticKey, set[object]] = {
        key: {label for label in candidates if reaches(vectors[label], key, level_at(first, key))}
        for key in first.levels
    }
    selected.setdefault(peak, set())
    record = RateRecord.over(
        years=years,
        candidate_count=len(candidates),
        level_maps=published,
        kept_counts=counts,
        kept_by_statistic=selected,
        peak=peak,
    )
    return record, years


def _supplied(inputs: Mapping[str, object], name: str, purpose: str) -> object:
    """The value the caller stated for the input `name`, refused by name where the method names it and the run did not."""
    if name not in inputs:
        raise ValueError(
            f"input {name!r} is not stated: the multi-duration method names it to {purpose}, and a run that states no "
            f"{name} hands the method nothing to {purpose}"
        )
    return inputs[name]


def _covered_years(calendar: object) -> float:
    """The years a product covers, counted on its covered-day calendar in years of 365.25 days."""
    if not isinstance(calendar, pd.Series) or calendar.dtype != bool:
        raise ValueError(
            f"input {CALENDAR!r} is {calendar!r}, a {type(calendar).__name__}: it is the product's covered-day calendar, "
            "one truth value per day over the product's span, which the caller builds from the product it delivered"
        )
    covered = int(calendar.sum())
    if covered <= 0:
        raise ValueError(
            f"input {CALENDAR!r} covers no day: the rates are counted over the days the record covers, and a calendar "
            "that covers none states a rate of no record"
        )
    return covered / DAYS_PER_YEAR


MULTI_DURATION_DESCRIPTION = (
    "The multi-duration return-period method keeps the candidate events that reach, in at least one duration of "
    "interest, the fitted level of that duration statistic's configured return period. A duration's statistic is the "
    "largest trailing mean of the variable over the duration whose window ends inside the event, so an event selects "
    "when any one of its durations reaches its level and no single duration is required. A statistic's return period is "
    "its own configured value or the variable's, and a level at or below the candidate floor refuses the run, because a "
    "floor above a level censors the selection. The method publishes the realized selected-event rate beside the "
    "candidate events per year, the configured statistics and levels, the events each statistic adds beyond those the "
    "one-step statistic selects, and the band of the rate across refits. It follows Cache, Bevacqua, Zscheischler, "
    "Müller-Thomy and Peleg (2025), Water Resources Research 61, e2024WR039739."
)


@dataclass(frozen=True)
class _Method:
    """One registered selection method: its name, its function, and the five statements its registration carries."""

    name: str
    function: Callable[..., object]
    parameters: type
    statistics: Callable[[object], tuple[StatisticKey, ...]]
    candidates: Callable[..., object] | None
    pair: str | None
    inputs: tuple[str, ...]


class MethodRegistry(Mapping[str, _Method]):
    """The closed set of one variable's selection methods, filled by the modules that register their methods at import.

    A registry is a mapping of method name to its entry, so a caller may read the names it holds and ask whether it
    holds one. `method` is the lookup an entry point makes: it refuses a name the registry does not hold with
    `UnknownMethodError`, naming the names it does, because a method name a run cannot resolve is a configuration error
    and never a default. `parameters`, `statistics`, `candidates`, `pair` and `inputs` read one statement of one entry.
    """

    def __init__(self) -> None:
        """An empty registry, which the modules that register methods fill at import."""
        self._methods: dict[str, _Method] = {}

    def __getitem__(self, name: str) -> _Method:
        """The entry `name` holds, refusing a name this registry does not hold by a `KeyError`, as a mapping does."""
        try:
            return self._methods[name]
        except KeyError as error:
            raise KeyError(f"method {name!r} is not registered: {self._held()}") from error

    def __iter__(self) -> Iterator[str]:
        """Every registered name, in the order the modules registered them."""
        return iter(self._methods)

    def __len__(self) -> int:
        """How many methods the registry holds."""
        return len(self._methods)

    def names(self) -> tuple[str, ...]:
        """Every registered name, in the order the modules registered them."""
        return tuple(self._methods)

    def method(self, name: str) -> _Method:
        """The entry `name` holds, refusing a name this registry does not hold with `UnknownMethodError`."""
        if name not in self._methods:
            raise UnknownMethodError(f"method {name!r} is not registered for this variable: {self._held()}")
        return self._methods[name]

    def parameters(self, name: str) -> type:
        """The parameter type the method `name` declares, which the configuration's table is checked against."""
        return self.method(name).parameters

    def statistics(self, name: str) -> Callable[[object], tuple[StatisticKey, ...]]:
        """The function from the method's parameters to the statistics the entry point computes for it."""
        return self.method(name).statistics

    def candidates(self, name: str) -> Callable[..., object] | None:
        """The candidate-phase callable `name` declares, or `None` where the method has no candidate phase."""
        return self.method(name).candidates

    def pair(self, name: str) -> str | None:
        """The pair `name` runs both sides of, or `None` where the method has no pre-refactor side."""
        return self.method(name).pair

    def inputs(self, name: str) -> tuple[str, ...]:
        """The extra inputs `name` names, which the entry point passes to it beside the candidates and their vectors."""
        return self.method(name).inputs

    def _register(self, method: _Method) -> None:
        """Add `method`, refusing a name this registry already holds."""
        if method.name in self._methods:
            raise DuplicateMethodRegistration(
                f"method {method.name!r} is registered twice: {_qualified(self._methods[method.name].function)} and "
                f"{_qualified(method.function)}"
            )
        self._methods[method.name] = method

    def _held(self) -> str:
        """What this registry holds, for the refusal of a name it does not: the names, or that it holds none."""
        if not self._methods:
            return "no method of this variable is registered"
        return f"the methods are {', '.join(repr(name) for name in self._methods)}"


def register_method(
    registry: MethodRegistry,
    *,
    name: str,
    parameters: type,
    statistics: Callable[[object], tuple[StatisticKey, ...]],
    candidates: Callable[..., object] | None = None,
    pair: str | None = None,
    inputs: Sequence[str] = (),
) -> Callable[[_F], _F]:
    """Register the decorated function as the selection method `name` of `registry`, and return it unchanged.

    `parameters` is the type the method's table in the configuration is read into, `statistics` is the function from
    those parameters to the `StatisticKey`s the method reads, `candidates` is the optional callable that returns the
    method's candidate set from the series, the variable's definition and those parameters, `pair` is the identifier of
    the pair the method runs both sides of where it has one, and `inputs` names the extra inputs its function takes
    beside the candidates and their vectors. A second registration of one name raises `DuplicateMethodRegistration` when
    the decorator is applied, which is when the module carrying it is imported: without the refusal the later function
    would replace the earlier one and every selection through that name would run a method its author did not mean. Each
    argument is refused at the line that wrote it, so a misspelt registration fails there rather than at the first
    selection that reads it.
    """
    if not isinstance(registry, MethodRegistry):
        raise ValueError(
            f"registry {registry!r} is a {type(registry).__name__}: a method registers in one variable's MethodRegistry"
        )
    if not isinstance(name, str) or not name:
        raise ValueError(f"method name {name!r} is not text: a method is looked up by its name")
    if not isinstance(parameters, type):
        raise ValueError(f"parameters {parameters!r} of method {name!r} is a {type(parameters).__name__}: it is a type")
    if not callable(statistics):
        raise ValueError(
            f"statistics {statistics!r} of method {name!r} is not callable: it is the function from the method's "
            "parameters to the statistics the method reads"
        )
    if candidates is not None and not callable(candidates):
        raise ValueError(
            f"candidates {candidates!r} of method {name!r} is not callable: it returns the method's candidate set from "
            "the series, the variable's definition and the method's parameters"
        )
    if pair is not None and (not isinstance(pair, str) or not pair):
        raise ValueError(f"pair {pair!r} of method {name!r} is not a pair identifier: it is text or None")
    stated = _inputs(inputs, name)

    def decorate(function: _F) -> _F:
        """Record `function` as method `name` of `registry`, refusing a name the registry already holds."""
        if not callable(function):
            raise ValueError(f"method {name!r} is {function!r}, which is not callable")
        registry._register(_Method(name, function, parameters, statistics, candidates, pair, stated))
        return function

    return decorate


@dataclass(frozen=True)
class SelectionResult:
    """One selection's result: the method that ran, the events it kept, and the figures it published.

    `method` and `parameters` name what ran, and `separation` is the separation the events were bounded at. `events`
    holds each event's identifier and its bounds, in the order the method returned them, which is time order for a
    current method and selection order for a pre-refactor side, and an identifier is stated once. `statistics` is the
    per-event statistics the method read, and `criterion` is the criterion they were read against. `covered_years`,
    `realized_rate`, `rate_record` and `method_record` are the figures a method publishes and are absent where the
    method reads none of them. `event_count` is derived from the events, so it is never a second statement of their
    number.
    """

    method: str
    parameters: object
    separation: pd.Timedelta
    events: tuple[tuple[str, pd.Timestamp, pd.Timestamp], ...]
    statistics: EventStatistics
    criterion: Pair | AnyOf | AllOf
    covered_years: float | None = None
    realized_rate: float | None = None
    rate_record: RateRecord | None = None
    method_record: object | None = None

    def __post_init__(self) -> None:
        """Refuse a method, a separation, an event row or a criterion the result cannot hold, and a repeated identifier."""
        if not isinstance(self.method, str) or not self.method:
            raise ValueError(f"method {self.method!r} is not text: a result names the method that ran")
        if not isinstance(self.separation, pd.Timedelta) or pd.isna(self.separation):
            raise ValueError(f"separation {self.separation!r} is not a pandas.Timedelta: it bounds the events")
        rows = tuple(_event_row(row) for row in self.events)
        identifiers = [identifier for identifier, _, _ in rows]
        if len(set(identifiers)) != len(identifiers):
            repeated = sorted({identifier for identifier in identifiers if identifiers.count(identifier) > 1})
            raise ValueError(f"identifiers {repeated} are stated more than once: an event's identifier names one event")
        if not isinstance(self.statistics, EventStatistics):
            raise ValueError(
                f"statistics {self.statistics!r} is a {type(self.statistics).__name__}: a result holds the per-event "
                "statistics its events were read against"
            )
        if not isinstance(self.criterion, Pair | AnyOf | AllOf):
            raise ValueError(
                f"criterion {self.criterion!r} is a {type(self.criterion).__name__}: a result holds the criterion it "
                "selected against"
            )
        object.__setattr__(self, "events", rows)
        if self.covered_years is not None:
            object.__setattr__(self, "covered_years", _positive(self.covered_years, "the covered years"))
        if self.realized_rate is not None:
            object.__setattr__(self, "realized_rate", _rate(self.realized_rate, "the realized rate"))
        if self.rate_record is not None and not isinstance(self.rate_record, RateRecord):
            raise ValueError(
                f"rate record {self.rate_record!r} is a {type(self.rate_record).__name__}: a multi-duration result holds "
                "the RateRecord it published"
            )

    @property
    def event_count(self) -> int:
        """How many events the result holds, which is the events' own length."""
        return len(self.events)


def _read(node: Pair | AnyOf | AllOf, vector: Mapping[StatisticKey, float | None]) -> tuple[bool, tuple[Pair, ...]]:
    """Read `node` against `vector`: whether it is reached, and every pair under it the vector states no value for."""
    if isinstance(node, Pair):
        value = vector.get(node.statistic)
        if value is None:
            return False, (node,)
        return node.reached(value), ()
    outcomes = tuple(_read(member, vector) for member in node.members)
    if isinstance(node, AnyOf):
        reached = any(outcome[0] for outcome in outcomes)
    else:
        reached = all(outcome[0] for outcome in outcomes)
    return reached, tuple(pair for outcome in outcomes for pair in outcome[1])


def _members(members: object) -> tuple[Pair | AnyOf | AllOf, ...]:
    """Return `members` as the tuple of nodes a branch set holds, refusing an empty set and a member that is no node."""
    if isinstance(members, str | bytes) or not isinstance(members, Sequence):
        raise ConfigurationError(
            f"members {members!r} is a {type(members).__name__}: a node holds one pair or node per branch"
        )
    nodes = tuple(members)
    if not nodes:
        raise ConfigurationError(
            "a node holds no member: a criterion of no branch states no comparison, and selects on nothing"
        )
    for member in nodes:
        if not isinstance(member, Pair | AnyOf | AllOf):
            raise ConfigurationError(
                f"member {member!r} is a {type(member).__name__}: a branch is a pair or another node"
            )
    return nodes


def _floor_quantity(level: float, key: StatisticKey, variable: str) -> float:
    """The `level` of `key`, in the quantity the variable's candidate floor is stated in.

    For surge every statistic of a level's series is a level, so the level stands. For rain the floor is a depth, so a
    window or trailing statistic's mean per hour is read as the depth of its own duration, a window depth is that depth
    already, and a peak is measured over one step, whose own reading is the depth that step states.
    """
    if variable == SURGE or key.duration is None or key.name == WINDOW_DEPTH:
        return level
    return level * (key.duration / pd.Timedelta(hours=1))


def _pair_source(value: object, path: str) -> str:
    """Return `value` as a source a pair admits, refusing the empirical source by name and any other word."""
    if not isinstance(value, str):
        raise ConfigurationError(
            f"{path} is {value!r}: a threshold source is one of the words {_words(PAIR_SOURCES)}, and a value of another "
            "kind names none"
        )
    if value == EMPIRICAL:
        raise ConfigurationError(
            f"{path} is {EMPIRICAL!r}: an empirical level is no admitted threshold source while the parent amendment "
            f"{OD_13} keeps the empirical return period for diagnostics, so the fitted level is the one source a "
            "selection reads"
        )
    if value not in PAIR_SOURCES:
        raise ConfigurationError(f"{path} is {value!r}: it is one of the words {_words(PAIR_SOURCES)}")
    return value


def _threshold_source(value: object, path: str) -> str:
    """Return `value` as a source a duration statistic's configured threshold admits, which is the fitted level alone.

    The narrower set is the design's, not this module's preference: a duration statistic's threshold IS the fitted level
    of its configured return period, so a table naming the word a pair uses for a value its own parameters state would
    name a level no fit produced, and would read as configured while the run selected with a fit.
    """
    if not isinstance(value, str):
        raise ConfigurationError(
            f"{path} is {value!r}: a duration statistic's threshold source is the word {_words(THRESHOLD_SOURCES)}, and a "
            "value of another kind names none"
        )
    if value == EMPIRICAL:
        raise ConfigurationError(
            f"{path} is {EMPIRICAL!r}: an empirical level is no admitted threshold source while the parent amendment "
            f"{OD_13} keeps the empirical return period for diagnostics, so the fitted level is the one source a "
            "selection reads"
        )
    if value not in THRESHOLD_SOURCES:
        raise ConfigurationError(
            f"{path} is {value!r}: a duration statistic's threshold is the fitted level of its configured return period, "
            f"so {_words(THRESHOLD_SOURCES)} is the one source a selection reads"
        )
    return value


def _require_modelled(key: object, modelled: tuple[StatisticKey, ...]) -> None:
    """Refuse a statistic `key` the parameter object does not model, naming the key and the statistics it does read."""
    if key not in modelled:
        held = ", ".join(str(candidate) for candidate in modelled)
        raise ConfigurationError(
            f"key {str(key)!r} names no duration of interest: the method reads {held}, and a statistic it does not model "
            "is no statistic this configuration can set"
        )


def _durations(values: object) -> tuple[pd.Timedelta, ...]:
    """Return `values` as the tuple of distinct positive durations a method reads, refusing an empty or repeated set."""
    if isinstance(values, str | bytes) or not isinstance(values, Sequence):
        raise ConfigurationError(
            f"durations {values!r} is a {type(values).__name__}: they are the durations of interest, one statement each"
        )
    durations: list[pd.Timedelta] = []
    for value in values:
        durations.append(_duration(value, "a duration of interest"))
    if not durations:
        raise ConfigurationError(
            "no duration of interest: a multi-duration method reads one statistic per duration, and none was stated"
        )
    if len(set(durations)) != len(durations):
        repeated = sorted({duration for duration in durations if durations.count(duration) > 1})
        raise ConfigurationError(f"durations {repeated} are stated more than once: a duration is a statistic once")
    return tuple(durations)


def _duration(value: object, path: str) -> pd.Timedelta:
    """Return `value` as the positive duration it is or spells, refusing text `pandas.Timedelta` does not parse."""
    if isinstance(value, pd.Timedelta):
        duration = value
    elif isinstance(value, str):
        try:
            duration = pd.Timedelta(value)
        except ValueError as error:
            raise ConfigurationError(f"{path} is {value!r}: `pandas.Timedelta` does not parse it") from error
    else:
        raise ConfigurationError(
            f"{path} is {value!r}: a duration is a pandas.Timedelta or the text of one, and a value of another kind "
            "states none"
        )
    if pd.isna(duration) or duration <= pd.Timedelta(0):
        raise ConfigurationError(f"{path} is {value!r}: a duration is positive, and zero or less names no window")
    return duration


def _number(value: object, path: str) -> float:
    """Return `value` as the finite number it is, refusing text, a boolean, a NaN and either infinity."""
    if isinstance(value, bool) or not isinstance(value, int | float):
        raise ConfigurationError(f"{path} is {value!r}: it is a number, and a value of another kind names none")
    if not math.isfinite(value):
        raise ConfigurationError(
            f"{path} is {value!r}: it is a finite number, and a NaN or an infinity is no threshold a value can reach"
        )
    return float(value)


def _positive(value: object, path: str) -> float:
    """Return `value` as the positive finite number it is, refusing a period or a floor of zero and less."""
    number = _number(value, path)
    if number <= 0:
        raise ConfigurationError(f"{path} is {value!r}: it is positive, and zero or less states no period")
    return number


def _rate(value: object, path: str) -> float:
    """Return `value` as the finite non-negative rate it is, refusing a negative count of events per year."""
    number = _number(value, path)
    if number < 0:
        raise ConfigurationError(f"{path} is {value!r}: a rate is no fewer than zero events per year")
    return number


def _count(value: object, path: str) -> int:
    """Return `value` as the non-negative whole number it is, refusing a boolean, a float and a negative count."""
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        raise ValueError(f"{path} is {value!r}: a count is a whole number of events, and no fewer than none")
    return value


def _inputs(values: object, name: str) -> tuple[str, ...]:
    """Return `values` as the tuple of distinct input names a method declares, refusing an empty or repeated name."""
    if isinstance(values, str | bytes) or not isinstance(values, Sequence):
        raise ValueError(
            f"inputs {values!r} of method {name!r} is a {type(values).__name__}: it names the extra inputs, one per name"
        )
    names = tuple(values)
    for stated in names:
        if not isinstance(stated, str) or not stated:
            raise ValueError(f"input {stated!r} of method {name!r} is not a name: an input is named by its text")
    if len(set(names)) != len(names):
        raise ValueError(f"inputs {names} of method {name!r} name one input more than once")
    return names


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
        if not isinstance(instant, pd.Timestamp):
            raise ValueError(
                f"event {identifier!r} bound {instant!r} is a {type(instant).__name__}, not a pandas.Timestamp"
            )
    if end < start:
        raise ValueError(f"event {identifier!r} ends at {end} before it starts at {start}")
    return identifier, start, end


# The closed words and field sets of the criterion document form. A pair node names its statistic by its own name and
# duration, so a reader sees the statistic, the duration, the threshold and the source without parsing a key's text.
_PAIR_NODE = "pair"
_ANY_OF_NODE = "any_of"
_ALL_OF_NODE = "all_of"
_CRITERION_NODES = (_ANY_OF_NODE, _ALL_OF_NODE, _PAIR_NODE)
_PAIR_FIELDS = ("node", "statistic", "duration", "threshold", "source")
_BRANCH_FIELDS = ("node", "members")


def _criterion_document(node: Pair | AnyOf | AllOf) -> dict[str, object]:
    """`node` as the mapping its criterion document form states, recursively for a branch."""
    if isinstance(node, Pair):
        name, separator, duration = str(node.statistic).partition("@")
        return {
            "node": _PAIR_NODE,
            "statistic": name,
            "duration": duration if separator else None,
            "threshold": node.threshold,
            "source": node.source,
        }
    return {
        "node": _ANY_OF_NODE if isinstance(node, AnyOf) else _ALL_OF_NODE,
        "members": [_criterion_document(member) for member in node.members],
    }


def _read_criterion_document(document: object, path: str) -> Pair | AnyOf | AllOf:
    """The resolved criterion `document` states, refusing a missing or unknown field by its path."""
    if not isinstance(document, Mapping):
        raise ConfigurationError(
            f"{path} is {document!r}, a {type(document).__name__}: a criterion document is a mapping naming its node"
        )
    if "node" not in document:
        raise ConfigurationError(f"{path}.node is absent: a criterion document names its node")
    node = document["node"]
    if not isinstance(node, str) or node not in _CRITERION_NODES:
        closed = ", ".join(repr(word) for word in _CRITERION_NODES)
        raise ConfigurationError(f"{path}.node is {node!r}: a criterion node is one of {closed}")
    if node == _PAIR_NODE:
        _refuse_criterion_fields(document, _PAIR_FIELDS, path)
        name = _criterion_text(document, "statistic", path)
        duration = _criterion_duration(document, path)
        statistic = _pair_statistic(name, duration, path)
        threshold = _number(document["threshold"], f"{path}.threshold")
        source = _criterion_text(document, "source", path)
        return Pair(statistic, threshold, source)
    _refuse_criterion_fields(document, _BRANCH_FIELDS, path)
    members = document["members"]
    if isinstance(members, str | bytes) or not isinstance(members, Sequence):
        raise ConfigurationError(
            f"{path}.members is {members!r}, a {type(members).__name__}: a branch node states one member document per "
            "branch"
        )
    if not members:
        raise ConfigurationError(f"{path}.members is empty: a branch node states at least one member")
    resolved = tuple(
        _read_criterion_document(member, f"{path}.members[{index}]") for index, member in enumerate(members)
    )
    return AnyOf(resolved) if node == _ANY_OF_NODE else AllOf(resolved)


def _refuse_criterion_fields(document: Mapping[str, object], closed: tuple[str, ...], path: str) -> None:
    """Refuse a missing field of `closed` and a field outside it, naming each by its dotted path."""
    for key in closed:
        if key not in document:
            raise ConfigurationError(f"{path}.{key} is absent: a criterion document states every field of its node")
    for key in document:
        if key not in closed:
            names = ", ".join(repr(name) for name in closed)
            raise ConfigurationError(
                f"{path}.{key} is outside the closed criterion document field set ({names}): a field this reader does "
                "not name is one its writer believes is live while no rule of this system reads it"
            )


def _criterion_text(document: Mapping[str, object], key: str, path: str) -> str:
    """`document[key]` as non-empty text, refusing a value of another kind by its dotted path."""
    value = document[key]
    if not isinstance(value, str) or not value:
        raise ConfigurationError(f"{path}.{key} is {value!r}: it is text, and a value of another kind states none")
    return value


def _criterion_duration(document: Mapping[str, object], path: str) -> str | None:
    """`document['duration']` as the duration text it is, or `None` for the one-step statistic's absent duration."""
    value = document["duration"]
    if value is None:
        return None
    if not isinstance(value, str) or not value:
        raise ConfigurationError(
            f"{path}.duration is {value!r}: it is the duration text such as '24h', or None for the one-step statistic"
        )
    return value


def _pair_statistic(name: str, duration: str | None, path: str) -> StatisticKey:
    """The `StatisticKey` a pair's `name` and `duration` state, refusing a disagreement naming the field's path."""
    if name == PEAK:
        if duration is not None:
            raise ConfigurationError(
                f"{path}.duration is {duration!r}: statistic {PEAK!r} is measured over one step of the series, so its "
                "duration is None"
            )
        return StatisticKey(PEAK)
    if duration is None:
        raise ConfigurationError(
            f"{path}.duration is None: statistic {name!r} is read over a duration, and the document states it"
        )
    try:
        return StatisticKey(name, duration)
    except ValueError as error:
        raise ConfigurationError(f"{path}.statistic is {name!r} over {duration!r}: {error}") from error


def _words(names: Sequence[str]) -> str:
    """`names` as the quoted words a source or a treatment may state."""
    return ", ".join(repr(name) for name in names)


def _qualified(function: object) -> str:
    """`{module}:{qualified name}` of a registered function, for naming both registrations of one name."""
    return f"{getattr(function, '__module__', '?')}:{getattr(function, '__qualname__', repr(function))}"
