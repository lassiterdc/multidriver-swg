"""Whether the events the observed record is typed with and the events a generator draws are typed alike.

The observed events a model is fitted on are typed by two resolved criteria, one per variable, and a generated event is typed
by the same two criteria through `predicates.simulated_typing`. The commensurability test measures how well the two typings
agree. It takes two populations: the observed events, each with its statistic vector per variable and the label the
observed labelling gave it, and the vectors of the generated events. It publishes a `CommensurabilityResult`:

* a confusion matrix of three rows by four columns. A row is an observed class (rain, surge, combined) and a column is what the
  simulated-side predicate makes of that observed event's vectors (rain, surge, combined, none), so a row's total is the
  observed class's count and the diagonal is the observed events the simulated side types as they were typed;
* one interval per row on the diagonal proportion, which a registered route computes at the configured confidence level, and
  none for a row with no event, by an explicit branch that does not depend on what the interval routine returns for zero
  trials;
* the criterion-failure fraction, the share of the generated events the simulated-side predicate types as none, which is read
  from the generated population alone;
* the unmodelled-duration count, the number of observed events a route says only durations the fit does not model would have
  selected, which a registered route counts;
* the undefined-entry count, the number of observed events either of whose verdicts returned at least one unevaluated pair,
  counted once per event whether or not the event was selected and whatever its label.

An observed event enters the matrix only if it meets the classification thresholds. The observed events are the events the
criteria selected, so an observed event that reaches neither variable's criterion while every pair of both criteria was
evaluated is a contradiction in the inputs and not a row of the matrix: the test raises `CommensurabilityInvariantError`
naming the event before it publishes anything. An event of that kind can be typed none only when a pair was unevaluated, and
that is the case the undefined-entry count exists to report.

The test calls `simulated_typing` once per vector and reads the label, the verdicts' unevaluated pairs and the invariant from
the `SimulatedTyping` it returns, so no criterion is evaluated twice. The unmodelled-duration routes read a second criterion
over the same vector, the criterion resolved over every duration of interest, through a walk of their own and not through
`evaluate`, so the criteria the typing reads are the ones evaluated once per vector.

The interval and the unmodelled-duration count are methodological routes with selection required: each is registered in a
`MethodRegistry` with the `register_method` decorator the selection registries use, the configuration names the route and the
confidence level and `read_configuration` refuses a configuration that names none or names one the registry does not hold.
`exact` (Clopper-Pearson), `wilson` and `wilsoncc` ship as interval routes, each `scipy.stats.binomtest(k, n).proportion_ci`
under that method name. `re_resolve` and `any_unmodelled` ship as unmodelled-duration routes: the first counts an event the
criterion resolved over every duration of interest selects and the modelled criterion does not, and the second counts an event
an `any_of` over the unmodelled-duration pairs reaches and the modelled criterion does not.

`modelled_statistics` reads the per-variable modelled statistics `read_configuration` takes from the `frequency` table of a
modelled-selection document. The table's statistic segment states the variable and the statistic name, `rain_trailing_mean` or
`surge_peak`, and its duration segment states the duration, as in `24h`; the one statistic with no duration, `peak`, states
the duration segment `step`.
"""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from types import MappingProxyType

import pandas as pd
from scipy import stats

from multidriver_swg.combined_event_identification.configuration import (
    RAIN,
    SURGE,
    ConfigurationError,
    EventDefinitionConfiguration,
)
from multidriver_swg.combined_event_identification.criterion import (
    AllOf,
    AnyOf,
    MethodRegistry,
    Pair,
    register_method,
)
from multidriver_swg.combined_event_identification.pairing import EventType
from multidriver_swg.combined_event_identification.predicates import Criterion, simulated_typing
from multidriver_swg.combined_event_identification.statistics import NAMES, PEAK, StatisticKey

__all__ = [
    "ANY_UNMODELLED",
    "EXACT",
    "INTERVAL_ROUTES",
    "OBSERVED_CLASSES",
    "RE_RESOLVE",
    "SIMULATED_COLUMNS",
    "UNMODELLED_COUNT_ROUTES",
    "WILSON",
    "WILSONCC",
    "ClassInterval",
    "CommensurabilityInvariantError",
    "CommensurabilityResult",
    "DurationCriteria",
    "EventVectors",
    "ObservedEvent",
    "RouteParameters",
    "commensurability_test",
    "modelled_statistics",
]

EXACT = "exact"
WILSON = "wilson"
WILSONCC = "wilsoncc"
RE_RESOLVE = "re_resolve"
ANY_UNMODELLED = "any_unmodelled"

# The rows and columns of the confusion matrix, in order. A column is a type the simulated-side predicate states or none.
OBSERVED_CLASSES = (EventType.RAIN, EventType.SURGE, EventType.COMBINED)
NONE_COLUMN = "none"
SIMULATED_COLUMNS = (*(member.value for member in OBSERVED_CLASSES), NONE_COLUMN)

# The duration segment a modelled-selection document states for the one statistic with no duration.
PEAK_DURATION_SEGMENT = "step"

Vector = Mapping[StatisticKey, float | None]


class CommensurabilityInvariantError(ValueError):
    """An observed event that reaches neither criterion while every pair of both criteria was evaluated."""


@dataclass(frozen=True)
class RouteParameters:
    """The parameters of a commensurability route, which no shipped route states: a route is selected by its name alone."""


INTERVAL_ROUTES = MethodRegistry()
UNMODELLED_COUNT_ROUTES = MethodRegistry()


def _no_statistics(parameters: object) -> tuple[StatisticKey, ...]:
    """A commensurability route computes no statistic of a record: it reads counts and vectors it is handed."""
    del parameters
    return ()


def _binomial_interval(method: str) -> Callable[[int, int, float], tuple[float, float]]:
    """The interval function of scipy's binomial test under `method`, which is one of its own method names."""

    def interval(successes: int, trials: int, confidence_level: float) -> tuple[float, float]:
        """The `confidence_level` interval of the proportion `successes` of `trials`, as `(lower, upper)`."""
        found = stats.binomtest(successes, trials).proportion_ci(confidence_level=confidence_level, method=method)
        return float(found.low), float(found.high)

    interval.__name__ = f"{method}_interval"
    interval.__doc__ = f"The `{method}` interval of a binomial proportion at a confidence level."
    return interval


for _method in (EXACT, WILSON, WILSONCC):
    register_method(INTERVAL_ROUTES, name=_method, parameters=RouteParameters, statistics=_no_statistics)(
        _binomial_interval(_method)
    )


@dataclass(frozen=True)
class DurationCriteria:
    """One variable's criterion over every duration of interest, and the pairs of it over durations the fit does not model.

    `full` is the variable's criterion resolved over every duration of interest, and `unmodelled` holds the pairs of `full`
    whose statistic is one the fit does not model, in the criterion's own order. The criterion the typing reads is the
    modelled one and is passed to the test beside this; an unmodelled-duration route compares the two.
    """

    full: Criterion
    unmodelled: tuple[Pair, ...] = ()

    def __post_init__(self) -> None:
        """Refuse a criterion that is no node and an unmodelled entry that is no pair."""
        if not isinstance(self.full, Pair | AnyOf | AllOf):
            raise ValueError(f"full {self.full!r} is a {type(self.full).__name__}: it is a criterion, a pair or a node")
        unmodelled = tuple(self.unmodelled)
        for pair in unmodelled:
            if not isinstance(pair, Pair):
                raise ValueError(f"unmodelled entry {pair!r} is a {type(pair).__name__}: it is a pair of the criterion")
        object.__setattr__(self, "unmodelled", unmodelled)


def _reaches(node: Criterion, vector: Vector) -> bool:
    """Whether `node` is reached over `vector`: an unstated statistic reaches nothing, as `evaluate` reads it."""
    if isinstance(node, Pair):
        return node.reached(vector.get(node.statistic))
    reached = (_reaches(member, vector) for member in node.members)
    return any(reached) if isinstance(node, AnyOf) else all(reached)


@register_method(UNMODELLED_COUNT_ROUTES, name=RE_RESOLVE, parameters=RouteParameters, statistics=_no_statistics)
def re_resolve(vector: Vector, *, modelled_selected: bool, criteria: DurationCriteria) -> bool:
    """Whether the criterion over every duration of interest selects `vector` and the modelled criterion does not.

    `modelled_selected` is the verdict of the modelled criterion the typing already read.
    """
    return not modelled_selected and _reaches(criteria.full, vector)


@register_method(UNMODELLED_COUNT_ROUTES, name=ANY_UNMODELLED, parameters=RouteParameters, statistics=_no_statistics)
def any_unmodelled(vector: Vector, *, modelled_selected: bool, criteria: DurationCriteria) -> bool:
    """Whether an `any_of` over the unmodelled-duration pairs reaches `vector` and the modelled criterion does not."""
    if modelled_selected or not criteria.unmodelled:
        return False
    return _reaches(AnyOf(criteria.unmodelled), vector)


@dataclass(frozen=True)
class EventVectors:
    """One event's statistic vector for each variable: a statistic to its value, or `None` where the record states none."""

    rain: Vector
    surge: Vector

    def __post_init__(self) -> None:
        """Refuse a vector that is no mapping."""
        for variable, vector in ((RAIN, self.rain), (SURGE, self.surge)):
            if not isinstance(vector, Mapping):
                raise ValueError(
                    f"the {variable} vector {vector!r} is a {type(vector).__name__}: it maps a statistic to its value"
                )


@dataclass(frozen=True)
class ObservedEvent:
    """An observed event: its identifier, the label the observed labelling gave it, and its two statistic vectors."""

    identifier: str
    label: EventType
    vectors: EventVectors

    def __post_init__(self) -> None:
        """Refuse an identifier that is no text and a label that is none of the three observed classes."""
        if not isinstance(self.identifier, str) or not self.identifier:
            raise ValueError(f"identifier {self.identifier!r} is not text: it names the event")
        if self.label not in OBSERVED_CLASSES:
            raise ValueError(
                f"event {self.identifier!r} is labelled {self.label!r}: an observed event is a rain, a surge or a combined "
                "event, and an event of no type is not an observed event"
            )


@dataclass(frozen=True)
class ClassInterval:
    """The diagonal proportion of one observed class and its interval: `successes` of `trials` at the route's level."""

    successes: int
    trials: int
    proportion: float
    lower: float
    upper: float


@dataclass(frozen=True, eq=False)
class CommensurabilityResult:
    """What the commensurability test publishes, and the routes and level it computed the intervals and the count with.

    `matrix` holds one row per observed class and one column per simulated-side type and none, as integer counts.
    `intervals` has one entry per observed class, `None` for a class with no observed event. `criterion_failure_fraction` is
    the share of the generated events the simulated-side predicate types as none, `None` when no event was generated.
    """

    matrix: pd.DataFrame
    intervals: Mapping[EventType, ClassInterval | None]
    criterion_failure_fraction: float | None
    unmodelled_duration_count: int
    undefined_entry_count: int
    interval_route: str
    confidence_level: float
    unmodelled_count_route: str


def commensurability_test(
    observed: Sequence[ObservedEvent],
    simulated: Sequence[EventVectors],
    *,
    rain_criterion: Criterion,
    surge_criterion: Criterion,
    unmodelled: Mapping[str, DurationCriteria],
    configuration: EventDefinitionConfiguration,
    interval_routes: MethodRegistry = INTERVAL_ROUTES,
    unmodelled_count_routes: MethodRegistry = UNMODELLED_COUNT_ROUTES,
) -> CommensurabilityResult:
    """Compare the typing of the `observed` events with the typing of the `simulated` events by two resolved criteria.

    `rain_criterion` and `surge_criterion` are the modelled criteria the observed events were selected with and the
    simulated side types with. `unmodelled` maps each variable to its `DurationCriteria`. `configuration` names the interval
    route and its confidence level and the unmodelled-duration route, and each is looked up in the registry passed, a name
    the registry does not hold being refused with `UnknownMethodError`.

    Raises `CommensurabilityInvariantError`, naming the event, for an observed event that reaches neither criterion with
    every pair of both evaluated, before anything is counted.
    """
    if not isinstance(configuration, EventDefinitionConfiguration):
        raise ValueError(
            f"configuration {configuration!r} is a {type(configuration).__name__}: the routes and the confidence level "
            "are read from an EventDefinitionConfiguration"
        )
    held = _duration_criteria(unmodelled)
    interval = interval_routes.method(configuration.interval_route).function
    count_route = unmodelled_count_routes.method(configuration.unmodelled_count_route).function

    matrix = pd.DataFrame(0, index=[member.value for member in OBSERVED_CLASSES], columns=list(SIMULATED_COLUMNS))
    matrix.index.name = "observed"
    matrix.columns.name = "simulated"
    undefined = 0
    unmodelled_count = 0
    for event in observed:
        typing = simulated_typing(
            event.vectors.rain, event.vectors.surge, rain_criterion=rain_criterion, surge_criterion=surge_criterion
        )
        if typing.label is None and not typing.rain.unevaluated and not typing.surge.unevaluated:
            raise CommensurabilityInvariantError(
                f"observed event {event.identifier!r} is labelled {event.label.value!r} and reaches neither the rain nor "
                "the surge criterion with every pair of both evaluated: an event that meets no classification threshold "
                "is not an observed event of the matrix"
            )
        column = NONE_COLUMN if typing.label is None else typing.label.value
        matrix.loc[event.label.value, column] += 1
        undefined += bool(typing.rain.unevaluated or typing.surge.unevaluated)
        unmodelled_count += bool(
            count_route(event.vectors.rain, modelled_selected=typing.rain.selected, criteria=held[RAIN])
            or count_route(event.vectors.surge, modelled_selected=typing.surge.selected, criteria=held[SURGE])
        )

    intervals: dict[EventType, ClassInterval | None] = {}
    for member in OBSERVED_CLASSES:
        trials = int(matrix.loc[member.value].sum())
        successes = int(matrix.loc[member.value, member.value])
        if trials == 0:
            intervals[member] = None
            continue
        lower, upper = interval(successes, trials, configuration.confidence_level)
        intervals[member] = ClassInterval(successes, trials, successes / trials, lower, upper)

    return CommensurabilityResult(
        matrix=matrix,
        intervals=MappingProxyType(intervals),
        criterion_failure_fraction=_failure_fraction(simulated, rain_criterion, surge_criterion),
        unmodelled_duration_count=unmodelled_count,
        undefined_entry_count=undefined,
        interval_route=configuration.interval_route,
        confidence_level=configuration.confidence_level,
        unmodelled_count_route=configuration.unmodelled_count_route,
    )


def _failure_fraction(
    simulated: Sequence[EventVectors], rain_criterion: Criterion, surge_criterion: Criterion
) -> float | None:
    """The share of `simulated` the simulated-side predicate types as none, or `None` for an empty population."""
    if not simulated:
        return None
    failed = sum(
        simulated_typing(
            vectors.rain, vectors.surge, rain_criterion=rain_criterion, surge_criterion=surge_criterion
        ).label
        is None
        for vectors in simulated
    )
    return failed / len(simulated)


def _duration_criteria(unmodelled: object) -> Mapping[str, DurationCriteria]:
    """Return `unmodelled` as one `DurationCriteria` per variable, refusing any other mapping."""
    if (
        not isinstance(unmodelled, Mapping)
        or set(unmodelled) != {RAIN, SURGE}
        or not all(isinstance(held, DurationCriteria) for held in unmodelled.values())
    ):
        raise ValueError(
            f"unmodelled {unmodelled!r} is not a mapping of exactly {RAIN!r} and {SURGE!r} to a DurationCriteria each"
        )
    return unmodelled


def modelled_statistics(frequency: Mapping[tuple[str, str], object]) -> dict[str, frozenset[StatisticKey]]:
    """The statistics each variable's fit models, read from the `frequency` table of a modelled-selection document.

    `frequency` is the `frequency` mapping of a loaded `SelectionArtifact`, keyed by the statistic segment and the duration
    segment of a table entry. An entry whose statistic segment begins `rain_` or `surge_` states a statistic of that
    variable: the rest of the segment is a statistic name and the duration segment is its duration, `step` for `peak`.
    An entry of another statistic belongs to another system's selection and is not read. The result holds both variables,
    an empty set for a variable the table states no statistic of, and is the `modelled` argument of `read_configuration`.
    """
    modelled: dict[str, set[StatisticKey]] = {RAIN: set(), SURGE: set()}
    for statistic, duration in frequency:
        for variable, keys in modelled.items():
            prefix = f"{variable}_"
            if not statistic.startswith(prefix):
                continue
            name = statistic[len(prefix) :]
            if name not in NAMES:
                raise ConfigurationError(
                    f"frequency statistic {statistic!r} names {name!r} for the {variable} fit: a statistic is one of "
                    f"{', '.join(repr(candidate) for candidate in NAMES)}"
                )
            if name == PEAK:
                if duration != PEAK_DURATION_SEGMENT:
                    raise ConfigurationError(
                        f"frequency entry {statistic}.{duration} states a duration for {PEAK!r}: it is measured over one "
                        f"step, so its duration segment is {PEAK_DURATION_SEGMENT!r}"
                    )
                keys.add(StatisticKey(PEAK))
            else:
                keys.add(StatisticKey(name, duration))
    return {variable: frozenset(keys) for variable, keys in modelled.items()}
