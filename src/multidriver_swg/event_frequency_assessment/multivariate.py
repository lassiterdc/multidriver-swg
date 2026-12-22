"""The multivariate AND/OR return periods of an event: annual labels from the joint exceedance and the event rate.

The annual return period of an event's subset of statistics is the annual form
`T = 1 / (1 - exp(-lambda_c P))`, with `P` the joint exceedance probability the dependence-modelling query counts
over the class's fitted vine and `lambda_c` the class's event rate read from the observed occurrence record. AND is
the event that every statistic of the subset exceeds the event's value, and OR that at least one does. Every row a
subset and event publishes is annualised by the observed class rate, and carries that rate and its record-year count.

THE MARGINAL IS THE CLASS'S ACCEPTED MARGINAL. `marginal_maps(accepted_document, event_class)` rebuilds each
statistic's `ChainMap` from the class's `accepted_marginals.json` entry with `acceptance.rebuild_chain_map` and
returns one `MarginalMap` per statistic beside the `m_out` mapping the entry states. Those are the `maps=` and
`m_out=` arguments of every `exceedance` call, so the joint query counts over the marginals the marginal-fitting
system accepted rather than any other marginal.

THE T_i ARM IS COUNTED ON THE SAME DRAWS. On each event's query the single-statistic counts come from the one shared
sample the query reads, so every published label is checked against T-14 at zero tolerance: `T_OR <= T_i <= T_AND`
for each statistic of the subset, with `T_i` the period of that statistic's own count through the same accepted
marginal and annualising rate. The univariate labels of `efa-labelling`, which use another marginal and another
rate, are outside the arm.

UNRESOLVED COUNTS ARE REPORTED AS STATUS AND COUNTS. An estimate whose status is `unresolved-precision` with all
counts zero writes no row and an `unlabelled` entry; one with all counts equal to `N` writes a row at
`1 / (1 - exp(-lambda_c))` and an `unresolved` entry; a resolved all-N estimate certified by the support writes the
same row and no entry. No entry carries a numeric bound. The policy is a one-entry route registry, so a kept
alternative such as refusing an unresolved count or adapting `N` is one entry plus its tests.

THE STREAM IS KEYED ON THE CLASS, THE SUBSET AND THE EVENT. The labelling row's seed keyring supplies
`object_generator(json.dumps(["mv-refit", class]))` for the class's replicate draws and refits, and
`object_generator(json.dumps(["mv-query", class, subset, event]))` for one event and subset, where `subset` is the
list of its statistic names; the stream gives the point query's K seeds and then each replicate's K seeds in
replicate order. JSON array text is injective over names of any characters, so no two `(class, subset, event)`
tuples share an identifier.

THE INTERVAL IS A RECORD-YEAR BOOTSTRAP. Each replicate draws the observed record years with replacement, refits
each statistic and the vine on the class's complete events in the drawn years, and re-estimates the class rate from
the same drawn years. A replicate is invalid when a marginal refit returns `None`, when it holds fewer than
`MINIMUM_EVENTS` refit rows, or when the vine refit raises `FitError`; a valid replicate is unsupported for a label
when its query returns `unresolved-precision`. The interval bounds are `intervals.interval_bound` at
`INTERVAL_LEVEL` over the supported replicates, and absent below `min_valid_replicate_share` while the point row
stays.

CONSUMPTION CONTRACTS. The joint query is read through `dependence_modelling.query.exceedance` (T-22): a subset the
joint model does not hold is refused naming the subset. The event rate is read from an occurrence record with an
explicit `year_count` through `observed_rate` (T-23): a record without one is refused naming the record, and the
count is never inferred from the data. A joint model whose `event_class` is not one of the occurrence record's
`EVENT_TYPES` is refused by name before any query.

The joint probability is estimated on the class's complete events and annualised by the rate of every event of the
type, which assumes that an event's completeness is independent of its statistics. That residual stands beside the
census count `fit_input_census.json` publishes.
"""

from __future__ import annotations

import json
import math
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from itertools import combinations
from types import MappingProxyType
from typing import Any, NamedTuple

import numpy as np
import pandas as pd

import multidriver_swg.dependence_modelling as dependence_modelling
from multidriver_swg.dependence_modelling import regular_exceedance
from multidriver_swg.dependence_modelling.adapter import INCREASING, MarginalMap
from multidriver_swg.dependence_modelling.artifact import JointModelArtifact
from multidriver_swg.dependence_modelling.fit import MINIMUM_EVENTS
from multidriver_swg.dependence_modelling.fit import FitError as VineFitError
from multidriver_swg.dependence_modelling.query import (
    MIN_REPLICATES,
    RESOLVED,
    UNRESOLVED_PRECISION,
    EventEstimate,
    exceedance,
)
from multidriver_swg.dependence_modelling.seed import vine_seeds
from multidriver_swg.event_frequency_assessment import conversions, intervals
from multidriver_swg.event_frequency_assessment.fit import INTERVAL_LEVEL
from multidriver_swg.event_occurrence_modelling import occurrence_record
from multidriver_swg.event_occurrence_modelling.occurrence_record import EVENT_TYPES, OBSERVED
from multidriver_swg.event_occurrence_modelling.record_years import FIRST_DAY
from multidriver_swg.marginal_distribution_fitting import acceptance, candidate_fitting, copula_input
from multidriver_swg.marginal_distribution_fitting.chain_maps import ChainMap, ChainMapsError
from multidriver_swg.marginal_distribution_fitting.vocabulary import (
    STEP_BOXCOX,
    STEP_IDENTITY,
    STEP_REFLECT,
    STEP_SHIFT,
    STEP_STANDARDIZE,
    VocabularyError,
    family_entry,
)
from multidriver_swg.pairs import CURRENT, PRE_REFACTOR, pair_side
from multidriver_swg.run_configuration import FitSetting
from multidriver_swg.run_configuration.routes import RouteEntry
from multidriver_swg.run_configuration.seed_propagation import SeedKeyring
from multidriver_swg.run_configuration.selection_artifact import SelectionArtifactError

PAIR_ASSIGNMENT = "event-frequency-assessment.multivariate-assignment"
PAIR_TARGET_INTERVAL = "event-frequency-assessment.multivariate-target-interval"

KIND_AND = "AND"
KIND_OR = "OR"
KINDS = (KIND_AND, KIND_OR)

METHOD_CURRENT = "joint_exceedance"

CURRENT_OBSERVED = "current_observed"
CURRENT_GENERATED = "current_generated"
ROW_CLASSES = (CURRENT_OBSERVED, CURRENT_GENERATED)

REASON_FEWER_MEMBERS = "fewer than two member statistics"
REASON_MISSING_STATISTIC = "missing statistic"
REASON_ALL_ZERO = "all counts zero"
REASON_ALL_N = "all counts equal to N"

DEFAULT_MARGINAL_SOURCE = "accepted-marginal"
DEFAULT_INTERVAL_METHOD = "record_year_bootstrap"
DEFAULT_SUBSET_RULE = "size-range"
DEFAULT_UNRESOLVED_POLICY = "report"
DEFAULT_RATE_RECORD = "observed"
DEFAULT_JOINT_EXCEEDANCE_ROUTE = "regular_joint_exceedance"

DEFAULT_MAX_SUBSET_SIZE = 3
DEFAULT_JOINT_QUERY_POINTS = 1_000_000
DEFAULT_JOINT_QUERY_REPLICATES = 8
DEFAULT_JOINT_QUERY_REPLICATE_POINTS = 10_000
DEFAULT_MULTIVARIATE_BOOTSTRAP_REPLICATES = 199


class MultivariateError(ValueError):
    """A multivariate label input, subset, record or route this module refuses, naming the offending value."""


class MarginalMaps(NamedTuple):
    """The class's published marginal maps and the mass outside each, the two real-space query arguments."""

    maps: dict[str, MarginalMap]
    m_out: dict[str, float]


@dataclass(frozen=True)
class EventRate:
    """One class's annual event rate and the record-year count that annualises it."""

    event_rate: float
    year_count: int

    def __post_init__(self) -> None:
        """Refuse a rate that is not a finite non-negative number and a year count that is not a positive whole number."""
        if (
            isinstance(self.event_rate, bool)
            or not isinstance(self.event_rate, int | float)
            or not math.isfinite(float(self.event_rate))
            or float(self.event_rate) < 0.0
        ):
            raise MultivariateError(
                f"the event rate is {self.event_rate!r}: it is a finite non-negative number of events per year"
            )
        if isinstance(self.year_count, bool) or not isinstance(self.year_count, int) or self.year_count < 1:
            raise MultivariateError(
                f"the event rate's year count is {self.year_count!r}: it is a positive whole number of record years"
            )
        object.__setattr__(self, "event_rate", float(self.event_rate))


@dataclass(frozen=True)
class MultivariateEvent:
    """One event of the class: its identifier, its statistic values and the label row class it belongs to.

    `event_class` is the event set's class when the event states one, `start` its observed start time and `year`
    its record or synthetic year where a caller states it instead of a start time.
    """

    event: str
    statistics: Mapping[str, float | None]
    row_class: str = CURRENT_OBSERVED
    event_class: str | None = None
    start: Any = None
    year: int | None = None

    def __post_init__(self) -> None:
        """Refuse an empty identifier, a non-mapping statistic table, a value that is neither a number nor null, and an unknown row class."""
        if not isinstance(self.event, str) or not self.event:
            raise MultivariateError(f"the event identifier is {self.event!r}: it is non-empty text")
        if not isinstance(self.statistics, Mapping):
            raise MultivariateError(
                f"event {self.event!r} carries statistics {self.statistics!r}: it is a mapping of statistic to a "
                "finite number or null"
            )
        for name, value in self.statistics.items():
            if not isinstance(name, str) or not name:
                raise MultivariateError(
                    f"event {self.event!r} carries statistic name {name!r}: a statistic is named by non-empty text"
                )
            if value is None:
                continue
            if isinstance(value, bool) or not isinstance(value, int | float) or not math.isfinite(float(value)):
                raise MultivariateError(
                    f"event {self.event!r} statistic {name!r} is {value!r}: it is a finite number or null"
                )
        if self.row_class not in ROW_CLASSES:
            raise MultivariateError(
                f"event {self.event!r} row class is {self.row_class!r}: it is one of {', '.join(ROW_CLASSES)}"
            )
        if self.event_class is not None and (not isinstance(self.event_class, str) or not self.event_class):
            raise MultivariateError(
                f"event {self.event!r} event class is {self.event_class!r}: it is non-empty text or None"
            )
        if self.year is not None and (isinstance(self.year, bool) or not isinstance(self.year, int)):
            raise MultivariateError(f"event {self.event!r} year is {self.year!r}: it is a whole number or None")
        object.__setattr__(self, "statistics", MappingProxyType(dict(self.statistics)))


@dataclass(frozen=True)
class MultivariateLabelTable:
    """The multivariate label rows and the `unlabelled` and `unresolved` attribute entries."""

    rows: tuple[dict[str, Any], ...]
    unlabelled: tuple[dict[str, Any], ...] = ()
    unresolved: tuple[dict[str, Any], ...] = ()

    def unlabelled_json(self) -> str:
        """The `unlabelled` attribute's text: a JSON list of the entries in key order."""
        return json.dumps(list(self.unlabelled), allow_nan=False)

    def unresolved_json(self) -> str:
        """The `unresolved` attribute's text: a JSON list of the entries in key order."""
        return json.dumps(list(self.unresolved), allow_nan=False)


@dataclass(frozen=True)
class PolicyOutcome:
    """What a selected unresolved-count policy does with one estimate: its row, its entry and its reason."""

    row: bool
    period: float | None
    entry: str | None
    reason: str | None


@dataclass(frozen=True)
class ReplicateRefit:
    """One drawn replicate of a class's bootstrap: its refitted joint model and rate, or why it is invalid.

    `valid` is true exactly when `artifact` is a refitted joint model; `maps`, `m_out` are that model's accepted
    marginal maps and outside masses, and `event_rate` its re-estimated class rate. An invalid replicate states
    `reason` and no model, and the interval counts it against the supported share.
    """

    artifact: JointModelArtifact | None
    maps: Mapping[str, MarginalMap]
    m_out: Mapping[str, float]
    event_rate: float
    reason: str | None = None

    def __post_init__(self) -> None:
        """Refuse a replicate that states both a model and an invalid reason, or neither, and freeze its mappings."""
        if (self.artifact is None) == (self.reason is None):
            raise MultivariateError(
                "a replicate states a refitted joint model or the reason it is invalid, and not both"
            )
        object.__setattr__(self, "maps", MappingProxyType(dict(self.maps)))
        object.__setattr__(self, "m_out", MappingProxyType(dict(self.m_out)))

    @property
    def valid(self) -> bool:
        """Whether the replicate holds a refitted joint model, which is what an interval can evaluate."""
        return self.artifact is not None


def require_event_class(event_class: str) -> str:
    """Return `event_class` when it names one of the occurrence record's event types, refusing another by name."""
    if event_class not in EVENT_TYPES:
        raise MultivariateError(
            f"the joint model's event_class is {event_class!r}, which is not one of the occurrence record's event "
            f"types {', '.join(repr(name) for name in EVENT_TYPES)}"
        )
    return event_class


def annual_period(probability: float, rate: float) -> float:
    """The `poisson_annual` annual return period of a joint probability: the conversion registry's forward."""
    try:
        return conversions.forward(conversions.POISSON_ANNUAL, probability, rate)
    except conversions.ConversionError as error:
        raise MultivariateError(str(error)) from error


class JointExceedance(NamedTuple):
    """The forward evaluation of one placed vector: its per-event probability, gradient and annual return period.

    `period` is `None` when the call named no conversion, so the probability alone was wanted.
    """

    probability: float
    gradient: np.ndarray
    period: float | None


def regular_route(
    fit: JointModelArtifact,
    subset: Sequence[str],
    kind: str,
    vector: Sequence[float],
    *,
    evaluator: str | None = None,
) -> tuple[float, np.ndarray]:
    """The `regular_joint_exceedance` route: the dependence-modelling registry's evaluator at the marginal levels."""
    return regular_exceedance.regular_joint_exceedance(fit, subset, kind, vector, evaluator=evaluator)


JOINT_EXCEEDANCE_ROUTES: Mapping[str, RouteEntry] = MappingProxyType(
    {
        DEFAULT_JOINT_EXCEEDANCE_ROUTE: RouteEntry("DR-3", DEFAULT_JOINT_EXCEEDANCE_ROUTE, regular_route),
    }
)


def joint_exceedance_probability(
    fit: JointModelArtifact,
    subset: Sequence[str],
    kind: str,
    vector: Sequence[float] | Mapping[str, float],
    route: str = DEFAULT_JOINT_EXCEEDANCE_ROUTE,
    *,
    conversion: str | None = None,
    scale: float | None = None,
    target: str | None = None,
    evaluator: str | None = None,
) -> JointExceedance:
    """The forward evaluator of a placed vector: its joint exceedance, and its annual return period through a conversion.

    `vector` holds the marginal non-exceedance probabilities of `subset`, in the subset's order or keyed by statistic,
    and `route` names the registered route that evaluates them: `regular_joint_exceedance` dispatches to
    `dependence_modelling.regular_exceedance`, with `evaluator` naming one of its evaluators. When `conversion` names a
    registered occurrence conversion, `scale` (its rate or count) and the conversion annualise the probability; a
    `target` the conversion refuses (T-8: `average_recurrence` with `poisson_annual`) is refused by name before any
    evaluation. An unknown route, a conversion without a scale or a scale without a conversion is refused by name.
    """
    entry = _resolve(JOINT_EXCEEDANCE_ROUTES, route, "joint_exceedance_route")
    chosen = None
    if conversion is not None:
        try:
            chosen = conversions.require_target(conversion, target)
        except conversions.ConversionError as error:
            raise MultivariateError(str(error)) from error
        if scale is None:
            raise MultivariateError(
                f"conversion {conversion!r} needs its {', '.join(chosen.inputs)}, and none was given"
            )
    elif scale is not None or target is not None:
        raise MultivariateError("a scale or target is given with no conversion to annualise it through")
    subset = tuple(subset)
    if isinstance(vector, Mapping):
        missing = [name for name in subset if name not in vector]
        if missing:
            raise MultivariateError(f"the vector holds no level for {missing} of the subset {list(subset)}")
        levels: Sequence[float] = [vector[name] for name in subset]
    else:
        levels = vector
    try:
        probability, gradient = entry.function(fit, subset, kind, levels, evaluator=evaluator)
    except regular_exceedance.RegularExceedanceError as error:
        raise MultivariateError(str(error)) from error
    period = None
    if chosen is not None:
        try:
            period = chosen.forward(min(max(probability, 0.0), 1.0), scale)  # type: ignore[arg-type]
        except conversions.ConversionError as error:
            raise MultivariateError(str(error)) from error
    return JointExceedance(probability, gradient, period)


def marginal_maps(accepted_document: Mapping[str, Any], event_class: str) -> MarginalMaps:
    """Rebuild the class's accepted marginal maps and their `m_out` mapping from `accepted_marginals.json`'s document.

    Each statistic's entry is rebuilt with `acceptance.rebuild_chain_map`, and its `MarginalMap` publishes the rebuilt
    map's inverse and forward, its real-space interval, and direction `increasing` (which `ChainMap.forward` has
    whatever the chain's orientation). A missing class, statistic entry or `m_out` is refused naming what is absent.
    """
    if not isinstance(accepted_document, Mapping):
        raise MultivariateError(
            f"the accepted marginals document is {accepted_document!r}: it is the JSON object accepted_marginals.json "
            "writes, keyed by 'classes'"
        )
    classes = accepted_document.get("classes")
    if not isinstance(classes, Mapping):
        raise MultivariateError(
            f"the accepted marginals document {accepted_document!r} carries no 'classes' table: it is one object of "
            "that name keyed by class"
        )
    try:
        class_entry = classes[event_class]
    except KeyError:
        raise MultivariateError(
            f"the accepted marginals document holds no entry for the event class {event_class!r}; its classes are "
            f"{sorted(classes)}"
        ) from None
    if not isinstance(class_entry, Mapping) or not isinstance(class_entry.get("accepted"), Mapping):
        raise MultivariateError(
            f"the accepted marginals entry of class {event_class!r} carries no 'accepted' table of statistics"
        )
    accepted = class_entry["accepted"]
    maps: dict[str, MarginalMap] = {}
    m_out: dict[str, float] = {}
    for statistic, entry in accepted.items():
        if not isinstance(statistic, str) or not statistic:
            raise MultivariateError(
                f"the accepted marginals entry of class {event_class!r} carries statistic name {statistic!r}: it is "
                "non-empty text"
            )
        if not isinstance(entry, Mapping):
            raise MultivariateError(
                f"the accepted marginal of class {event_class!r} statistic {statistic!r} is {entry!r}: it is an object"
            )
        try:
            chain_map = acceptance.rebuild_chain_map(entry)
        except (acceptance.AcceptanceError, ChainMapsError, KeyError, TypeError, ValueError) as error:
            raise MultivariateError(
                f"the accepted marginal of class {event_class!r} statistic {statistic!r} cannot be rebuilt: {error}"
            ) from error
        if "m_out" not in entry:
            raise MultivariateError(
                f"the accepted marginal of class {event_class!r} statistic {statistic!r} states no m_out"
            )
        mass = entry["m_out"]
        if isinstance(mass, bool) or not isinstance(mass, int | float) or not math.isfinite(float(mass)):
            raise MultivariateError(
                f"the accepted marginal of class {event_class!r} statistic {statistic!r} states m_out {mass!r}: it "
                "is a finite number"
            )
        maps[statistic] = MarginalMap(
            statistic,
            inverse=chain_map.inverse,
            forward=chain_map.forward,
            interval=(chain_map.real_interval.lower, chain_map.real_interval.upper),
            direction=INCREASING,
        )
        m_out[statistic] = float(mass)
    return MarginalMaps(maps=maps, m_out=m_out)


def observed_rate(record: Any, event_class: str) -> EventRate:
    """The class's observed event rate and record-year count from an occurrence record carrying an explicit `year_count`.

    A record without a `year_count`, or whose `year_count` is not a positive whole number, is refused naming the
    record (T-23): the count is never inferred from the data. The event class must be one of the occurrence record's
    event types.
    """
    require_event_class(event_class)
    if isinstance(record, Mapping):
        present = "year_count" in record
        year_count = record.get("year_count")
    else:
        present = hasattr(record, "year_count")
        year_count = getattr(record, "year_count", None)
    if not present or year_count is None:
        raise MultivariateError(
            f"the occurrence record {record!r} carries no year_count: an event rate is annualised by the record's "
            "explicit record-year count, which is never inferred from the data"
        )
    if isinstance(year_count, bool) or not isinstance(year_count, int | float) or int(year_count) != year_count:
        raise MultivariateError(
            f"the occurrence record {record!r} states year_count {year_count!r}: it is a positive whole number"
        )
    years = int(year_count)
    if years < 1:
        raise MultivariateError(
            f"the occurrence record {record!r} states year_count {year_count!r}: it is a positive whole number"
        )
    if isinstance(record, Mapping):
        raise MultivariateError(
            f"the occurrence record {record!r} is not the occurrence record the rate reader reads: it has year_count "
            "but no counts"
        )
    try:
        rate = occurrence_record.rate(record, event_class)
    except (occurrence_record.OccurrenceRecordError, KeyError, TypeError, AttributeError) as error:
        raise MultivariateError(
            f"the occurrence record {record!r} states no rate for class {event_class!r}: {error}"
        ) from error
    return EventRate(float(rate), years)


def subset_key(names: Sequence[str]) -> str:
    """The `statistic_subset` key text of `names`: a compact JSON array in the joint model's statistic order."""
    return json.dumps(list(names), separators=(",", ":"))


def subsets(members: Mapping[str, bool], k: int) -> tuple[tuple[str, ...], ...]:
    """Every 2- to `min(k, m)`-subset of the statistics `members` flags, in the order the mapping states.

    The subsets are ordered by size and then by `itertools.combinations`, each subset keeping the mapping's statistic
    order. `k` is `multivariate_max_subset_size`, refused below 2. A mapping flagging fewer than two statistics
    returns no subset.
    """
    if isinstance(k, bool) or not isinstance(k, int) or k < 2:
        raise MultivariateError(
            f"the multivariate subset size is {k!r}: multivariate_max_subset_size is an integer at least 2"
        )
    if not isinstance(members, Mapping):
        raise MultivariateError(
            f"the member flags are {members!r}: they are a mapping of statistic name to a boolean membership flag"
        )
    flagged: list[str] = []
    for name, flag in members.items():
        if not isinstance(name, str) or not name:
            raise MultivariateError(f"a member flag is filed under {name!r}: a statistic is named by non-empty text")
        if not isinstance(flag, bool):
            raise MultivariateError(f"member {name!r} carries flag {flag!r}: a membership flag is a boolean")
        if flag:
            flagged.append(name)
    largest = min(k, len(flagged))
    return tuple(combination for size in range(2, largest + 1) for combination in combinations(flagged, size))


def record_year_bootstrap(
    periods: Sequence[float | None],
    *,
    drawn: int,
    min_valid_share: float,
) -> tuple[float | None, float | None]:
    """The DR-2 aggregate of one label's supported replicate periods over all replicates drawn.

    `periods` holds one period per supported replicate or `None` where a replicate states no period; `drawn` is the
    replicate count drawn. The share is the supported count over `drawn`, and below `min_valid_share` the interval is
    absent (`(None, None)`). Otherwise the bounds are `intervals.interval_bound` at `INTERVAL_LEVEL`.
    """
    if isinstance(drawn, bool) or not isinstance(drawn, int) or drawn < 1:
        raise MultivariateError(f"the drawn replicate count is {drawn!r}: it is a positive whole number")
    if (
        isinstance(min_valid_share, bool)
        or not isinstance(min_valid_share, int | float)
        or not math.isfinite(float(min_valid_share))
        or not 0.0 < float(min_valid_share) <= 1.0
    ):
        raise MultivariateError(
            f"the minimum valid replicate share is {min_valid_share!r}: it is a number above 0 and at most 1"
        )
    values = [float(period) for period in periods if period is not None]
    share = len(values) / drawn
    if not values or share < float(min_valid_share):
        return None, None
    tail = (1.0 - INTERVAL_LEVEL) / 2.0
    lower = intervals.interval_bound(values, tail)
    upper = intervals.interval_bound(values, 1.0 - tail)
    return float(lower), float(upper)


def report_unresolved(
    estimate: EventEstimate,
    *,
    rate: float,
    n: int,
) -> PolicyOutcome:
    """The registered `report` unresolved policy of DR-5: report status and counts, never a numeric bound.

    An `unresolved-precision` estimate whose counts are all zero gives no row and an `unlabelled` entry; one whose
    counts are all `n` gives a row at `1 / (1 - exp(-rate))` and an `unresolved` entry; every other estimate gives
    its row from its mean and no entry.
    """
    counts = tuple(int(count) for count in estimate.counts)
    if estimate.status == UNRESOLVED_PRECISION:
        if all(count == 0 for count in counts):
            return PolicyOutcome(False, None, "unlabelled", REASON_ALL_ZERO)
        if all(count == n for count in counts):
            return PolicyOutcome(True, annual_period(estimate.mean, rate), "unresolved", REASON_ALL_N)
    return PolicyOutcome(True, annual_period(estimate.mean, rate), None, None)


def planned_work(
    classes: Iterable[str],
    subsets_by_class: Mapping[str, Any],
    events_by_class: Mapping[str, Any],
    N_point: int,  # noqa: N803 -- the design names the planned-work factors N_point, N_rep, R and K
    N_rep: int,  # noqa: N803
    R: int,  # noqa: N803
    K: int,  # noqa: N803
    assignment_side: str,
    interval_side: str,
) -> int:
    """The class-local sum of joint vectors a run draws: `sum_c |events_c| * |subsets_c| * W`.

    `W` counts only the QMC work the selected sides execute: `K * N_point` when the assignment pair's selected side is
    `current`, plus `K * R * N_rep` when the target-interval pair's selected side is `current`. A `pre_refactor` side
    draws no joint vector and adds 0. The function never multiplies global counts.
    """
    if assignment_side not in (CURRENT, PRE_REFACTOR):
        raise MultivariateError(
            f"the assignment side is {assignment_side!r}: it is one of {CURRENT!r} and {PRE_REFACTOR!r}"
        )
    if interval_side not in (CURRENT, PRE_REFACTOR):
        raise MultivariateError(
            f"the target-interval side is {interval_side!r}: it is one of {CURRENT!r} and {PRE_REFACTOR!r}"
        )
    per_event_subset = 0
    if assignment_side == CURRENT:
        per_event_subset += int(K) * int(N_point)
    if interval_side == CURRENT:
        per_event_subset += int(K) * int(R) * int(N_rep)
    total = 0
    for name in classes:
        if name not in subsets_by_class:
            raise MultivariateError(
                f"the planned work names class {name!r}, and subsets_by_class holds no entry for it"
            )
        if name not in events_by_class:
            raise MultivariateError(f"the planned work names class {name!r}, and events_by_class holds no entry for it")
        subsets_value = subsets_by_class[name]
        events_value = events_by_class[name]
        n_subsets = (
            subsets_value
            if isinstance(subsets_value, int) and not isinstance(subsets_value, bool)
            else len(subsets_value)
        )
        n_events = (
            events_value if isinstance(events_value, int) and not isinstance(events_value, bool) else len(events_value)
        )
        total += int(n_events) * int(n_subsets) * per_event_subset
    return total


def _resolve(registry: Mapping[str, RouteEntry], name: str, field_name: str) -> RouteEntry:
    """The registered route `name` of `registry`, refusing an unregistered name listing the registered values."""
    if name not in registry:
        raise MultivariateError(
            f"the configuration's [event_frequency_assessment].{field_name} is {name!r}, which names no registered "
            f"route: it is one of {', '.join(repr(registered) for registered in registry)}"
        )
    return registry[name]


def _whole(value: object, name: str, minimum: int) -> int:
    """`value` as an integer at least `minimum`, refusing a boolean or another kind."""
    if isinstance(value, bool) or not isinstance(value, int) or value < minimum:
        raise MultivariateError(f"{name} is {value!r}: it is an integer at least {minimum}")
    return value


def _rate_parts(rate: EventRate | float | int, event_rate_years: int | None) -> tuple[float, int]:
    """The `(rate, year_count)` pair from an `EventRate` or a numeric rate with its year count."""
    if isinstance(rate, EventRate):
        return float(rate.event_rate), rate.year_count
    if isinstance(rate, bool) or not isinstance(rate, int | float):
        raise MultivariateError(
            f"the event rate is {rate!r}: it is an EventRate or a finite non-negative number with event_rate_years"
        )
    if event_rate_years is None:
        raise MultivariateError(
            f"the event rate is {rate!r} and event_rate_years is absent: a row carries the record-year count that "
            "annualises its rate, so the count or an EventRate is stated"
        )
    checked_years = _whole(event_rate_years, "event_rate_years", 1)
    checked = EventRate(float(rate), checked_years)
    return checked.event_rate, checked.year_count


def _first_attr(item: object, names: Sequence[str]) -> Any:
    """The first attribute of `item` among `names` that is not None, or None."""
    for name in names:
        value = getattr(item, name, None)
        if value is not None:
            return value
    return None


def _coerce_event(item: object, position: int, default_row_class: str) -> MultivariateEvent:
    """Read one event as a `MultivariateEvent` from itself, a mapping or an object exposing identifier and values."""
    if isinstance(item, MultivariateEvent):
        return item
    if isinstance(item, Mapping):
        identifier = item.get("event", item.get("identifier", item.get("id", item.get("identity"))))
        statistics = item.get("statistics", item.get("values"))
        row_class = item.get("row_class", default_row_class)
        event_class = item.get("event_class", item.get("class"))
        start = item.get("start")
        year = item.get("year")
    else:
        identifier = _first_attr(item, ("event", "identifier", "id", "identity"))
        statistics = _first_attr(item, ("statistics", "values"))
        row_class = getattr(item, "row_class", default_row_class)
        event_class = _first_attr(item, ("event_class", "class"))
        start = getattr(item, "start", None)
        year = getattr(item, "year", None)
    if identifier is None or statistics is None:
        raise MultivariateError(
            f"event {position} is {item!r}: it carries a non-empty event identifier and a statistics mapping"
        )
    return MultivariateEvent(str(identifier), statistics, row_class, event_class, start, year)  # type: ignore[arg-type]


def _entry(
    event: str,
    statistic_subset: str,
    kind: str,
    reason: str,
    counts: tuple[int, ...],
    n: int,
    replicates: int,
) -> dict[str, Any]:
    """One `unlabelled` or `unresolved` attribute entry in the key set DR-5 states."""
    return {
        "event": event,
        "statistic_subset": statistic_subset,
        "kind": kind,
        "reason": reason,
        "counts": tuple(int(count) for count in counts),
        "N": n,
        "K": replicates,
    }


def _observed(value: object) -> bool:
    """Whether `value` is an observation: not None and not NaN."""
    return value is not None and not (isinstance(value, float) and math.isnan(value))


@dataclass(frozen=True)
class _CopulaEvent:
    """One complete event in the form `copula_input.copula_input_table` reads."""

    identifier: str
    event_class: str
    values: Mapping[str, float | None]


def _accepted_class_entries(accepted_document: Mapping[str, Any], event_class: str) -> dict[str, Mapping[str, Any]]:
    """Return the accepted marginal entry of each statistic of `event_class` from `accepted_document`."""
    if not isinstance(accepted_document, Mapping):
        raise MultivariateError(
            f"the accepted marginals document is {accepted_document!r}: it is the JSON object accepted_marginals.json "
            "writes, keyed by 'classes'"
        )
    classes = accepted_document.get("classes")
    if not isinstance(classes, Mapping):
        raise MultivariateError(
            f"the accepted marginals document {accepted_document!r} carries no 'classes' table keyed by class"
        )
    try:
        class_entry = classes[event_class]
    except KeyError:
        raise MultivariateError(
            f"the accepted marginals document holds no entry for the event class {event_class!r}; its classes are "
            f"{sorted(classes)}"
        ) from None
    if not isinstance(class_entry, Mapping) or not isinstance(class_entry.get("accepted"), Mapping):
        raise MultivariateError(
            f"the accepted marginals entry of class {event_class!r} carries no 'accepted' table of statistics"
        )
    accepted = class_entry["accepted"]
    entries: dict[str, Mapping[str, Any]] = {}
    for statistic, entry in accepted.items():
        if not isinstance(statistic, str) or not statistic:
            raise MultivariateError(
                f"the accepted marginals entry of class {event_class!r} carries statistic name {statistic!r}: it is "
                "non-empty text"
            )
        if not isinstance(entry, Mapping):
            raise MultivariateError(
                f"the accepted marginal of class {event_class!r} statistic {statistic!r} is {entry!r}: it is an object"
            )
        entries[statistic] = entry
    return entries


def _chain_and_family(entry: Mapping[str, Any], event_class: str, statistic: str) -> tuple[str, Any]:
    """The family spelling and `ChainSpec` an accepted marginal entry's refit is made with."""
    family = entry.get("family")
    if not isinstance(family, str) or not family:
        raise MultivariateError(
            f"the accepted marginal of class {event_class!r} statistic {statistic!r} states family {family!r}: it is "
            "a non-empty family spelling"
        )
    try:
        family_entry(family)
    except VocabularyError as error:
        raise MultivariateError(
            f"the accepted marginal of class {event_class!r} statistic {statistic!r} names the unknown family "
            f"{family!r}: {error}"
        ) from error
    raw_chain = entry.get("chain")
    if isinstance(raw_chain, str):
        raw_chain = (raw_chain,)
    if not isinstance(raw_chain, Sequence) or isinstance(raw_chain, bytes) or not raw_chain:
        raise MultivariateError(
            f"the accepted marginal of class {event_class!r} statistic {statistic!r} states chain {raw_chain!r}: it "
            "is a non-empty ordered list of chain steps"
        )
    markers = tuple(raw_chain)
    if any(not isinstance(marker, str) for marker in markers):
        raise MultivariateError(
            f"the accepted marginal of class {event_class!r} statistic {statistic!r} states chain {list(markers)!r}: "
            "every chain step is text"
        )
    if markers == (STEP_IDENTITY,):
        return family, candidate_fitting.ChainSpec()
    known = {STEP_IDENTITY, STEP_REFLECT, STEP_SHIFT, STEP_STANDARDIZE, STEP_BOXCOX}
    unknown = [marker for marker in markers if marker not in known]
    if unknown:
        raise MultivariateError(
            f"the accepted marginal of class {event_class!r} statistic {statistic!r} states chain steps {unknown}: "
            f"they are among {sorted(known)}"
        )
    reflect = STEP_REFLECT in markers
    shift = STEP_SHIFT in markers
    standardize = STEP_STANDARDIZE in markers
    boxcox = STEP_BOXCOX in markers
    ordered = tuple(
        marker
        for marker, present in (
            (STEP_REFLECT, reflect),
            (STEP_SHIFT, shift),
            (STEP_STANDARDIZE, standardize),
            (STEP_BOXCOX, boxcox),
        )
        if present
    )
    if markers != ordered:
        raise MultivariateError(
            f"the accepted marginal of class {event_class!r} statistic {statistic!r} states chain {list(markers)!r}: "
            f"a chain orders its steps as {list(ordered)}"
        )
    bound = entry.get("bound")
    if (reflect or shift) and bound is None:
        raise MultivariateError(
            f"the accepted marginal of class {event_class!r} statistic {statistic!r} states chain {list(markers)!r} "
            "with no bound: a reflect or shift step reads the record's bound"
        )
    if bound is not None and (
        isinstance(bound, bool) or not isinstance(bound, int | float) or not math.isfinite(float(bound))
    ):
        raise MultivariateError(
            f"the accepted marginal of class {event_class!r} statistic {statistic!r} states bound {bound!r}: it is a "
            "finite number"
        )
    spec = candidate_fitting.ChainSpec(
        upper_bound=float(bound) if reflect else None,
        shift=-float(bound) if shift else 0.0,
        standardize=standardize,
        boxcox=boxcox,
    )
    return family, spec


def _fit_setting_object(fit_setting: object, artifact: JointModelArtifact) -> FitSetting:
    """The class's `FitSetting` from the explicit argument or the joint-model artifact's recorded setting."""
    if isinstance(fit_setting, FitSetting):
        return fit_setting
    raw: object = artifact.fit_setting if fit_setting is None else fit_setting
    if isinstance(raw, FitSetting):
        return raw
    if not isinstance(raw, Mapping) or not raw:
        raise MultivariateError(
            f"the class's fit setting is {raw!r}: a record-year bootstrap refits the vine under the class's "
            "FitSetting, which is passed or recorded on the joint model"
        )
    try:
        return FitSetting(
            selection_criterion=raw["selection_criterion"],
            parametric_method=raw["parametric_method"],
            tree_criterion=raw["tree_criterion"],
            select_trunc_lvl=raw["select_trunc_lvl"],
            conditioning_set=tuple(raw.get("conditioning_set", ())),
        )
    except (KeyError, SelectionArtifactError, TypeError, ValueError) as error:
        raise MultivariateError(
            f"the class's fit setting {dict(raw)!r} cannot be rebuilt as a FitSetting: {error}"
        ) from error


def _record_rows(
    record: Any, event_class: str
) -> tuple[pd.DataFrame, tuple[int, ...], tuple[pd.Timestamp, ...] | None]:
    """The occurrence record's counts frame, class counts and record-year first days, validating the record."""
    counts = getattr(record, "counts", None)
    if not isinstance(counts, pd.DataFrame):
        raise MultivariateError(
            f"the occurrence record {record!r} carries no counts frame: the record-year bootstrap resamples the "
            "observed occurrence record's years"
        )
    kind = getattr(record, "kind", None)
    if kind is not None and kind != OBSERVED:
        raise MultivariateError(
            f"the occurrence record {record!r} is {kind!r}: the record-year bootstrap resamples the observed "
            "occurrence record"
        )
    year_count = getattr(record, "year_count", None)
    if isinstance(year_count, bool) or not isinstance(year_count, int) or year_count < 1:
        raise MultivariateError(
            f"the occurrence record {record!r} states year_count {year_count!r}: it is a positive whole number"
        )
    if len(counts) != year_count:
        raise MultivariateError(
            f"the occurrence record {record!r} states year_count {year_count} but its counts frame holds "
            f"{len(counts)} row(s)"
        )
    if event_class not in counts.columns:
        raise MultivariateError(
            f"the occurrence record {record!r} holds no {event_class!r} count column: its columns are "
            f"{list(counts.columns)}"
        )
    class_counts: list[int] = []
    for position, raw in enumerate(counts[event_class].tolist()):
        if (
            isinstance(raw, bool)
            or not isinstance(raw, int | float | np.integer | np.floating)
            or not math.isfinite(float(raw))
            or float(raw) < 0.0
            or int(raw) != raw
        ):
            raise MultivariateError(
                f"the occurrence record {record!r} row {position} {event_class!r} count is {raw!r}: it is a "
                "non-negative whole number"
            )
        class_counts.append(int(raw))
    first_days: tuple[pd.Timestamp, ...] | None = None
    if FIRST_DAY in counts.columns:
        try:
            days = pd.to_datetime(counts[FIRST_DAY])
        except (TypeError, ValueError) as error:
            raise MultivariateError(
                f"the occurrence record {record!r} holds an unreadable {FIRST_DAY!r} column: {error}"
            ) from error
        if bool(pd.isna(days).any()):
            raise MultivariateError(f"the occurrence record {record!r} holds a missing {FIRST_DAY!r} value")
        first_days = tuple(pd.Timestamp(day) for day in days.tolist())
    return counts, tuple(class_counts), first_days


def _event_year_index(
    event: MultivariateEvent, first_days: tuple[pd.Timestamp, ...] | None, year_count: int
) -> int | None:
    """The index of the record year holding `event`, or None when the event lies outside every record year."""
    if event.start is not None:
        if first_days is None:
            raise MultivariateError(
                f"observed event {event.event!r} states start {event.start!r} and the occurrence record holds no "
                f"{FIRST_DAY!r} column, so its record year cannot be read"
            )
        try:
            stamp = pd.Timestamp(event.start)
        except (TypeError, ValueError) as error:
            raise MultivariateError(
                f"observed event {event.event!r} states start {event.start!r}, which is not a readable time: {error}"
            ) from error
        if bool(pd.isna(stamp)):
            raise MultivariateError(f"observed event {event.event!r} states start {event.start!r}, which is missing")
        for index, start in enumerate(first_days):
            if start <= stamp < start + pd.DateOffset(years=1):
                return index
        return None
    if event.year is not None:
        if first_days is not None:
            matches = [index for index, start in enumerate(first_days) if start.year == event.year]
            if len(matches) == 1:
                return matches[0]
        if 0 <= event.year < year_count:
            return event.year
        return None
    raise MultivariateError(
        f"observed event {event.event!r} states neither a start time nor a record year: the record-year bootstrap "
        "places its complete events in the drawn record years"
    )


def _complete_events_by_year(
    events: Iterable[MultivariateEvent],
    artifact: JointModelArtifact,
    first_days: tuple[pd.Timestamp, ...] | None,
    year_count: int,
) -> dict[int, tuple[MultivariateEvent, ...]]:
    """The class's complete observed events per record-year index, each year's events in event-identifier order."""
    grouped: dict[int, list[MultivariateEvent]] = {}
    statistics = tuple(artifact.statistics)
    for event in events:
        if event.row_class != CURRENT_OBSERVED:
            continue
        if event.event_class is not None and event.event_class != artifact.event_class:
            continue
        if not all(_observed(event.statistics.get(name)) for name in statistics):
            continue
        index = _event_year_index(event, first_days, year_count)
        if index is None:
            continue
        grouped.setdefault(index, []).append(event)
    return {index: tuple(sorted(items, key=lambda item: item.event)) for index, items in grouped.items()}


def record_year_refits(
    artifact: JointModelArtifact,
    accepted_marginals: Mapping[str, Any],
    events: Iterable[Any],
    record: Any,
    fit_setting: FitSetting | Mapping[str, Any] | None,
    copula_input_route: str,
    *,
    replicates: int,
    keyring: SeedKeyring,
) -> tuple[ReplicateRefit, ...]:
    """One class's DR-2 record-year bootstrap replicates: resampled years, refitted marginals and vine, re-estimated rate.

    The class stream `object_generator(json.dumps(["mv-refit", class]))` draws `replicates` resamples of the observed
    record years with replacement, each the record's own year count long. Each replicate's refit population is the
    class's complete events in the drawn years, with multiplicity, and its rate population is the observed occurrence
    record's rows for the same drawn years, `lambda_c*` their class-type count over the drawn year count. Each
    statistic is refitted with `candidate_fitting.refit_function(family, chain)` from its accepted marginal entry, the
    copula input is rebuilt with `copula_input_table` under `copula_input_route`, and the vine is refitted with
    `dependence_modelling.refit` under the class's `fit_setting`. A replicate is invalid, and states its reason, when
    a marginal refit returns `None`, when it holds fewer than `MINIMUM_EVENTS` refit rows, or when the vine refit
    raises `FitError`.
    """
    require_event_class(artifact.event_class)
    if not isinstance(keyring, SeedKeyring):
        raise MultivariateError(f"keyring is {keyring!r}: the class's replicate draws come from the run's SeedKeyring")
    count = _whole(replicates, "multivariate_bootstrap_replicates", 1)
    statistics = tuple(artifact.statistics)
    accepted_entries = _accepted_class_entries(accepted_marginals, artifact.event_class)
    refit_functions: dict[str, Any] = {}
    for statistic in statistics:
        entry = accepted_entries.get(statistic)
        if entry is None:
            raise MultivariateError(
                f"the accepted marginals document holds no entry of class {artifact.event_class!r} statistic "
                f"{statistic!r}: the record-year bootstrap refits every statistic the joint model holds"
            )
        family, spec = _chain_and_family(entry, artifact.event_class, statistic)
        refit_functions[statistic] = candidate_fitting.refit_function(family, spec)
    setting = _fit_setting_object(fit_setting, artifact)
    try:
        copula_input.select_copula_input_route(copula_input_route)
    except copula_input.CopulaInputError as error:
        raise MultivariateError(str(error)) from error
    _counts, class_counts, first_days = _record_rows(record, artifact.event_class)
    year_count = int(record.year_count)
    materialized = tuple(_coerce_event(item, position, CURRENT_OBSERVED) for position, item in enumerate(events))
    by_year = _complete_events_by_year(materialized, artifact, first_days, year_count)
    generator = keyring.object_generator(json.dumps(["mv-refit", artifact.event_class]))
    drawn_replicates: list[ReplicateRefit] = []
    for replicate in range(count):
        drawn = [int(index) for index in generator.integers(0, year_count, size=year_count)]
        rate = sum(class_counts[index] for index in drawn) / float(year_count)
        population = [event for index in drawn for event in by_year.get(index, ())]
        if len(population) < MINIMUM_EVENTS:
            drawn_replicates.append(
                ReplicateRefit(
                    None,
                    {},
                    {},
                    rate,
                    reason=(
                        f"class {artifact.event_class!r} replicate {replicate}: {len(population)} complete event(s) "
                        f"in the drawn record years are fewer than the {MINIMUM_EVENTS} a vine refit needs"
                    ),
                )
            )
            continue
        samples = {
            name: np.asarray([float(event.statistics[name]) for event in population], dtype=float)
            for name in statistics
        }
        chain_maps: dict[str, ChainMap] = {}
        failed_marginal: str | None = None
        for statistic in statistics:
            fitted = refit_functions[statistic](samples[statistic])
            if fitted is None:
                failed_marginal = statistic
                break
            chain_maps[statistic] = fitted
        if failed_marginal is not None:
            drawn_replicates.append(
                ReplicateRefit(
                    None,
                    {},
                    {},
                    rate,
                    reason=(
                        f"class {artifact.event_class!r} replicate {replicate}: the marginal refit of statistic "
                        f"{failed_marginal!r} returned no fit"
                    ),
                )
            )
            continue
        maps: dict[str, MarginalMap] = {}
        m_out: dict[str, float] = {}
        for statistic in statistics:
            chain_map = chain_maps[statistic]
            maps[statistic] = MarginalMap(
                statistic,
                inverse=chain_map.inverse,
                forward=chain_map.forward,
                interval=(chain_map.real_interval.lower, chain_map.real_interval.upper),
                direction=INCREASING,
            )
            m_out[statistic] = float(chain_map.m_out)
        copula_events = tuple(
            _CopulaEvent(event.event, artifact.event_class, dict(event.statistics)) for event in population
        )
        try:
            table = copula_input.copula_input_table(
                copula_events,
                artifact.event_class,
                statistics,
                copula_input_route,
                fits=chain_maps,
            )
        except copula_input.CopulaInputError as error:
            raise MultivariateError(
                f"class {artifact.event_class!r} replicate {replicate}: the copula input cannot be built: {error}"
            ) from error
        rows = np.asarray(table.rows, dtype=float)
        try:
            refitted_artifact = dependence_modelling.refit(artifact.event_class, statistics, rows, setting, generator)
        except VineFitError as error:
            drawn_replicates.append(
                ReplicateRefit(
                    None,
                    {},
                    {},
                    rate,
                    reason=f"class {artifact.event_class!r} replicate {replicate}: the vine refit failed: {error}",
                )
            )
            continue
        drawn_replicates.append(ReplicateRefit(refitted_artifact, maps, m_out, rate))
    return tuple(drawn_replicates)


def _consume_query_seeds(generator: np.random.Generator, replicates: int) -> None:
    """Advance a query stream by the `replicates` seeds one query would draw, reserving an invalid replicate's slot."""
    for _ in range(replicates):
        vine_seeds(generator)


def _replicate_periods(
    replicates: Sequence[ReplicateRefit],
    thresholds: Mapping[str, float],
    generator: np.random.Generator,
    *,
    n_points: int,
    k_replicates: int,
) -> dict[str, list[float | None]]:
    """Each kind's per-replicate annual periods, `None` where a replicate is invalid or its query is unresolved."""
    periods: dict[str, list[float | None]] = {kind: [] for kind in KINDS}
    for replicate in replicates:
        artifact = replicate.artifact
        if artifact is None:
            _consume_query_seeds(generator, k_replicates)
            for kind in KINDS:
                periods[kind].append(None)
            continue
        result = exceedance(
            artifact,
            thresholds,
            n_points,
            k_replicates,
            generator,
            maps=replicate.maps,
            m_out=replicate.m_out,
        )
        for kind, estimate in ((KIND_AND, result.joint_and), (KIND_OR, result.joint_or)):
            if estimate.status != RESOLVED:
                periods[kind].append(None)
            else:
                periods[kind].append(annual_period(estimate.mean, replicate.event_rate))
    return periods


@pair_side(pair="event-frequency-assessment.multivariate-assignment", side="current")
def multivariate_labels(
    artifact: JointModelArtifact,
    maps: Mapping[str, MarginalMap],
    m_out: Mapping[str, float],
    rate: EventRate | float | int,
    events: Iterable[Any],
    *,
    members: Mapping[str, bool] | None = None,
    max_subset_size: int = DEFAULT_MAX_SUBSET_SIZE,
    joint_query_points: int = DEFAULT_JOINT_QUERY_POINTS,
    joint_query_replicates: int = DEFAULT_JOINT_QUERY_REPLICATES,
    joint_query_replicate_points: int = DEFAULT_JOINT_QUERY_REPLICATE_POINTS,
    multivariate_bootstrap_replicates: int = DEFAULT_MULTIVARIATE_BOOTSTRAP_REPLICATES,
    min_valid_replicate_share: float | None = None,
    accepted_marginals: Mapping[str, Any] | None = None,
    record: Any = None,
    fit_setting: FitSetting | Mapping[str, Any] | None = None,
    copula_input_route: str | None = None,
    fit_events: Iterable[Any] = (),
    subset_rule: str = DEFAULT_SUBSET_RULE,
    unresolved_policy: str = DEFAULT_UNRESOLVED_POLICY,
    interval_method: str = DEFAULT_INTERVAL_METHOD,
    keyring: SeedKeyring | None = None,
    event_rate_years: int | None = None,
    n_synthetic_years: int | None = None,
    row_class: str = CURRENT_OBSERVED,
    n_years: int | None = None,
    generated: Sequence[Any] = (),
    observed: Sequence[Any] = (),
    rain_durations: Sequence[Any] = (),
    alpha: float | None = None,
    beta: float | None = None,
    assign_dup_vals_max_return: bool | None = None,
    interval_alpha: float | None = None,
    bootstrap_samples: int | None = None,
) -> MultivariateLabelTable:
    """The current-side multivariate AND/OR return periods of one class's events.

    `artifact` is the class's `JointModelArtifact`, `maps` and `m_out` the class's published marginal maps and masses
    outside them, `rate` the observed class rate (an `EventRate`, or a number beside `event_rate_years`), and `events`
    the class's events. `members` holds the class's statistic membership flags, `None` treating every statistic of the
    joint model as a member. `joint_query_points` (`N`) and `joint_query_replicates` (`K`) are the query's draw counts;
    `keyring` supplies the DR-3 streams, keyed on the class, the subset and the event. `subset_rule`,
    `unresolved_policy` and `interval_method` select entries of the DR-7 registries.

    When `accepted_marginals`, `record`, `copula_input_route` and `min_valid_replicate_share` are given, the registered
    DR-2 record-year bootstrap interval is evaluated for every event and subset on `multivariate_bootstrap_replicates`
    class replicates refitted from `fit_events` (the class's observed complete events, the fit input, not the events
    being labelled) in the observed record's years with replacement; `fit_events` is refused when empty, each replicate
    query makes `joint_query_replicate_points` draws over `joint_query_replicates` replicates. Its interval columns are the
    `intervals.interval_bound` bounds at `INTERVAL_LEVEL` over the supported replicates, absent below
    `min_valid_replicate_share`, and the point query's `K` seeds are followed by each replicate's `K` seeds in replicate
    order on the event/subset stream. Without those arguments the interval columns are left `None`.

    The rows and the `unlabelled` and `unresolved` entries are returned; a row carries the event, the compact JSON
    `statistic_subset` key, `kind` (`AND` or `OR`), the annual `return_period`, the annualising `event_rate` and
    `n_event_rate_years`, and, for a generated event, `n_synthetic_years`. Every row is checked against T-14 at zero
    tolerance, and an unregistered rule, an absent statistic subset, an unknown class, a malformed count or a missing
    statistic map is refused naming it.
    """
    del generated, observed, rain_durations, alpha, beta, assign_dup_vals_max_return, interval_alpha, bootstrap_samples
    require_event_class(artifact.event_class)
    statistics = tuple(artifact.statistics)
    lam, rate_years = _rate_parts(rate, event_rate_years)
    n = _whole(joint_query_points, "joint_query_points", 1)
    k_reps = _whole(joint_query_replicates, "joint_query_replicates", MIN_REPLICATES)
    if row_class not in ROW_CLASSES:
        raise MultivariateError(f"the row class is {row_class!r}: it is one of {', '.join(ROW_CLASSES)}")
    if n_years is not None:
        checked_n_years = _whole(n_years, "n_years", 0)
        if n_synthetic_years is not None and n_synthetic_years != checked_n_years:
            raise MultivariateError(
                f"n_years is {checked_n_years} and n_synthetic_years is {n_synthetic_years}: they state one "
                "synthetic-year count"
            )
        if n_synthetic_years is None:
            n_synthetic_years = checked_n_years
    if n_synthetic_years is not None:
        n_synthetic_years = _whole(n_synthetic_years, "n_synthetic_years", 0)
    if members is None:
        member_flags = dict.fromkeys(statistics, True)
    else:
        if not isinstance(members, Mapping):
            raise MultivariateError(
                f"members is {members!r}: it is a mapping of statistic name to a boolean membership flag"
            )
        member_flags = {name: members.get(name, False) for name in statistics}
        for name, flag in members.items():
            if name not in member_flags:
                member_flags[name] = flag
    subset_entry = _resolve(SUBSET_RULE_ROUTES, subset_rule, "multivariate_subset_rule")
    policy_entry = _resolve(UNRESOLVED_POLICY_ROUTES, unresolved_policy, "multivariate_unresolved_policy")
    interval_entry = _resolve(INTERVAL_METHOD_ROUTES, interval_method, "multivariate_interval_method")
    subset_list = tuple(subset_entry.function(member_flags, max_subset_size))
    if not subset_list:
        flagged = [name for name, flag in member_flags.items() if flag]
        entry = _entry("", subset_key(flagged), "", REASON_FEWER_MEMBERS, (), n, k_reps)
        return MultivariateLabelTable(rows=(), unlabelled=(entry,), unresolved=())

    for subset in subset_list:
        key = subset_key(subset)
        for name in subset:
            if name not in statistics:
                raise MultivariateError(
                    f"the joint model of class {artifact.event_class!r} holds no statistic {name!r} of the subset "
                    f"{key}: its statistics are {list(statistics)}"
                )
            if name not in maps:
                raise MultivariateError(f"the marginal maps publish no map for statistic {name!r} of the subset {key}")
            if name not in m_out:
                raise MultivariateError(f"the m_out mapping states no mass for statistic {name!r} of the subset {key}")

    interval_values = {
        "accepted_marginals": accepted_marginals,
        "record": record,
        "copula_input_route": copula_input_route,
        "min_valid_replicate_share": min_valid_replicate_share,
    }
    intervals_requested = any(value is not None for value in interval_values.values())
    if intervals_requested:
        missing_inputs = [name for name, value in interval_values.items() if value is None]
        if missing_inputs:
            raise MultivariateError(
                "the record-year bootstrap interval needs every refit input; missing: " + ", ".join(missing_inputs)
            )
        if (
            isinstance(min_valid_replicate_share, bool)
            or not isinstance(min_valid_replicate_share, int | float)
            or not math.isfinite(float(min_valid_replicate_share))
            or not 0.0 < float(min_valid_replicate_share) <= 1.0
        ):
            raise MultivariateError(
                f"min_valid_replicate_share is {min_valid_replicate_share!r}: it is a number above 0 and at most 1"
            )
        bootstrap_count = _whole(multivariate_bootstrap_replicates, "multivariate_bootstrap_replicates", 1)
        replicate_points = _whole(joint_query_replicate_points, "joint_query_replicate_points", 1)
        if keyring is None:
            raise MultivariateError(
                "the record-year bootstrap interval needs the run's seed keyring: the class's refits and each "
                "event's queries draw from streams the keyring supplies"
            )
    else:
        bootstrap_count = 0
        replicate_points = 0
        min_valid_replicate_share = None

    fit_materialized: tuple[MultivariateEvent, ...] = ()
    if intervals_requested:
        fit_materialized = tuple(
            _coerce_event(item, position, CURRENT_OBSERVED) for position, item in enumerate(fit_events)
        )
        if not fit_materialized:
            raise MultivariateError(
                "the record-year bootstrap interval needs the class's fit events: fit_events is empty, and the "
                "bootstrap refits the class's complete events rather than the events being labelled"
            )
    materialized = tuple(_coerce_event(item, position, row_class) for position, item in enumerate(events))
    refits: tuple[ReplicateRefit, ...] = ()
    if intervals_requested and materialized:
        assert accepted_marginals is not None
        assert keyring is not None
        assert min_valid_replicate_share is not None
        refits = tuple(
            interval_entry.function(
                artifact,
                accepted_marginals,
                fit_materialized,
                record,
                fit_setting,
                copula_input_route,
                replicates=bootstrap_count,
                keyring=keyring,
            )
        )
        if not isinstance(refits, tuple) or any(not isinstance(item, ReplicateRefit) for item in refits):
            raise MultivariateError(
                f"the interval method {interval_method!r} returned {refits!r}: it returns one ReplicateRefit per "
                "replicate drawn"
            )
    rows: list[dict[str, Any]] = []
    unlabelled: list[dict[str, Any]] = []
    unresolved: list[dict[str, Any]] = []
    for event in materialized:
        if event.row_class == CURRENT_GENERATED and n_synthetic_years is None:
            raise MultivariateError(
                f"generated event {event.event!r} has no synthetic-year count: a current generated row carries "
                "n_synthetic_years, read from the observed record of simulated events"
            )
        for subset in subset_list:
            key = subset_key(subset)
            thresholds: dict[str, float] = {}
            missing = False
            for name in subset:
                raw = event.statistics.get(name)
                if raw is None or (isinstance(raw, float) and math.isnan(raw)):
                    missing = True
                    break
                thresholds[name] = float(raw)
            if missing:
                for kind in KINDS:
                    unlabelled.append(_entry(event.event, key, kind, REASON_MISSING_STATISTIC, (), n, k_reps))
                continue
            if keyring is None:
                raise MultivariateError(
                    "a joint query needs the run's seed keyring: the query stream is keyed on the event class, the "
                    "statistic subset and the event"
                )
            generator = keyring.object_generator(
                json.dumps(["mv-query", artifact.event_class, list(subset), event.event])
            )
            result = exceedance(
                artifact,
                thresholds,
                n,
                k_reps,
                generator,
                maps=maps,
                m_out=m_out,
            )
            t_and = annual_period(result.joint_and.mean, lam)
            t_or = annual_period(result.joint_or.mean, lam)
            for name in subset:
                t_single = annual_period(result.single[name].mean, lam)
                if not (t_or <= t_single <= t_and):
                    raise MultivariateError(
                        f"T-14 is violated for event {event.event!r}, subset {key}: T_OR={t_or!r}, T_{name}="
                        f"{t_single!r}, T_AND={t_and!r}; the order T_OR <= T_i <= T_AND must hold at zero tolerance"
                    )
            bounds_by_kind: dict[str, tuple[float | None, float | None]] = dict.fromkeys(KINDS, (None, None))
            if refits:
                periods_by_kind = _replicate_periods(
                    refits,
                    thresholds,
                    generator,
                    n_points=replicate_points,
                    k_replicates=k_reps,
                )
                assert min_valid_replicate_share is not None
                for kind in KINDS:
                    bounds_by_kind[kind] = record_year_bootstrap(
                        periods_by_kind[kind],
                        drawn=len(refits),
                        min_valid_share=min_valid_replicate_share,
                    )
            for kind, estimate in ((KIND_AND, result.joint_and), (KIND_OR, result.joint_or)):
                outcome = policy_entry.function(estimate, rate=lam, n=n)
                if not isinstance(outcome, PolicyOutcome):
                    raise MultivariateError(
                        f"the unresolved policy {unresolved_policy!r} returned {outcome!r} for event {event.event!r}, "
                        f"subset {key}, kind {kind}: a policy returns a PolicyOutcome"
                    )
                if outcome.entry is not None:
                    entry = _entry(
                        event.event,
                        key,
                        kind,
                        outcome.reason or "",
                        tuple(int(count) for count in estimate.counts),
                        n,
                        k_reps,
                    )
                    if outcome.entry == "unresolved":
                        unresolved.append(entry)
                    elif outcome.entry == "unlabelled":
                        unlabelled.append(entry)
                    else:
                        raise MultivariateError(
                            f"the unresolved policy {unresolved_policy!r} returned unknown entry kind "
                            f"{outcome.entry!r} for event {event.event!r}, subset {key}, kind {kind}"
                        )
                if outcome.row:
                    if outcome.period is None:
                        raise MultivariateError(
                            f"the unresolved policy {unresolved_policy!r} published a row with no period for event "
                            f"{event.event!r}, subset {key}, kind {kind}"
                        )
                    lower, upper = bounds_by_kind[kind]
                    rows.append(
                        {
                            "event": event.event,
                            "statistic_subset": key,
                            "kind": kind,
                            "method": METHOD_CURRENT,
                            "return_period": float(outcome.period),
                            "interval_lower": lower,
                            "interval_upper": upper,
                            "event_rate": lam,
                            "n_event_rate_years": rate_years,
                            "n_synthetic_years": (n_synthetic_years if event.row_class == CURRENT_GENERATED else None),
                        }
                    )
    rows.sort(key=lambda row: (row["event"], row["statistic_subset"], row["kind"]))
    unlabelled.sort(key=lambda entry: (entry["event"], entry["statistic_subset"], entry["kind"], entry["reason"]))
    unresolved.sort(key=lambda entry: (entry["event"], entry["statistic_subset"], entry["kind"], entry["reason"]))
    return MultivariateLabelTable(
        rows=tuple(rows),
        unlabelled=tuple(unlabelled),
        unresolved=tuple(unresolved),
    )


def _label_rows(participants: object) -> tuple[dict[str, Any], ...] | None:
    """The multivariate label rows `participants` states, or None when they are not label rows."""
    if participants is None:
        return None
    if isinstance(participants, MultivariateLabelTable):
        return tuple(dict(row) for row in participants.rows)
    if isinstance(participants, pd.DataFrame):
        raw_rows: tuple[object, ...] = tuple(participants.to_dict("records"))
    elif isinstance(participants, Mapping):
        raw_rows = tuple(participants["rows"]) if "rows" in participants else (participants,)  # type: ignore[arg-type]
    elif isinstance(participants, str | bytes):
        return None
    else:
        try:
            raw_rows = tuple(participants)  # type: ignore[arg-type]
        except TypeError:
            return None
    rows: list[dict[str, Any]] = []
    required = ("event", "statistic_subset", "kind", "return_period")
    for row in raw_rows:
        if isinstance(row, pd.Series | Mapping):
            normalized = dict(row)
        else:
            return None
        if any(name not in normalized for name in required):
            return None
        rows.append(normalized)
    return tuple(rows)


def _target_values(targets: Iterable[Any]) -> tuple[float, ...]:
    """The configured target return periods as positive finite floats, refusing any other value by name."""
    values: list[float] = []
    for value in targets:
        if (
            isinstance(value, bool)
            or not isinstance(value, int | float)
            or not math.isfinite(float(value))
            or float(value) <= 0.0
        ):
            raise MultivariateError(f"target return period {value!r} is not a positive finite number")
        values.append(float(value))
    return tuple(values)


@pair_side(pair="event-frequency-assessment.multivariate-target-interval", side="current")
def target_interval(
    participants: object = None,
    targets: Sequence[float] = (),
    *,
    artifact: JointModelArtifact | None = None,
    maps: Mapping[str, MarginalMap] | None = None,
    m_out: Mapping[str, float] | None = None,
    rate: EventRate | float | int | None = None,
    events: Iterable[Any] = (),
    members: Mapping[str, bool] | None = None,
    max_subset_size: int = DEFAULT_MAX_SUBSET_SIZE,
    joint_query_points: int = DEFAULT_JOINT_QUERY_POINTS,
    joint_query_replicates: int = DEFAULT_JOINT_QUERY_REPLICATES,
    joint_query_replicate_points: int = DEFAULT_JOINT_QUERY_REPLICATE_POINTS,
    multivariate_bootstrap_replicates: int = DEFAULT_MULTIVARIATE_BOOTSTRAP_REPLICATES,
    min_valid_replicate_share: float | None = None,
    accepted_marginals: Mapping[str, Any] | None = None,
    record: Any = None,
    fit_setting: FitSetting | Mapping[str, Any] | None = None,
    copula_input_route: str | None = None,
    fit_events: Iterable[Any] = (),
    subset_rule: str = DEFAULT_SUBSET_RULE,
    unresolved_policy: str = DEFAULT_UNRESOLVED_POLICY,
    interval_method: str = DEFAULT_INTERVAL_METHOD,
    keyring: SeedKeyring | None = None,
    event_rate_years: int | None = None,
    n_synthetic_years: int | None = None,
    row_class: str = CURRENT_OBSERVED,
    n_years: int | None = None,
    generated: Sequence[Any] = (),
    observed: Sequence[Any] = (),
    rain_durations: Sequence[Any] = (),
    alpha: float | None = None,
    beta: float | None = None,
    assign_dup_vals_max_return: bool | None = None,
    interval_alpha: float | None = None,
    bootstrap_samples: int | None = None,
) -> tuple[dict[str, Any], ...]:
    """The current side of the multivariate target-interval pair: the event closest to each target period, with its interval.

    `participants` is the `MultivariateLabelTable` or its rows the assignment side returned (a DataFrame or a sequence
    of row mappings also reads), `targets` the positive finite target return periods. When no label rows are passed and
    the fitted inputs are, the point labels and their DR-2 intervals are evaluated here with the same arguments
    `multivariate_labels` takes, including the refit inputs `accepted_marginals`, `record`, `fit_setting`,
    `copula_input_route`, `min_valid_replicate_share` and `keyring`. Each returned entry names the statistic subset,
    kind, target period, chosen event, its point return period and its DR-2 interval bounds; a tie picks the
    lexicographically first event identifier. The keyword-only arguments are shared with the pre-refactor side so
    the dispatch adapts no arguments.
    """
    target_values = _target_values(targets)
    if not target_values:
        return ()
    rows = _label_rows(participants)
    if rows is None:
        if artifact is not None and maps is not None and m_out is not None and rate is not None:
            table = multivariate_labels(
                artifact,
                maps,
                m_out,
                rate,
                events,
                members=members,
                max_subset_size=max_subset_size,
                joint_query_points=joint_query_points,
                joint_query_replicates=joint_query_replicates,
                joint_query_replicate_points=joint_query_replicate_points,
                multivariate_bootstrap_replicates=multivariate_bootstrap_replicates,
                min_valid_replicate_share=min_valid_replicate_share,
                accepted_marginals=accepted_marginals,
                record=record,
                fit_setting=fit_setting,
                copula_input_route=copula_input_route,
                fit_events=fit_events,
                subset_rule=subset_rule,
                unresolved_policy=unresolved_policy,
                interval_method=interval_method,
                keyring=keyring,
                event_rate_years=event_rate_years,
                n_synthetic_years=n_synthetic_years,
                row_class=row_class,
                n_years=n_years,
                generated=generated,
                observed=observed,
                rain_durations=rain_durations,
                alpha=alpha,
                beta=beta,
                assign_dup_vals_max_return=assign_dup_vals_max_return,
                interval_alpha=interval_alpha,
                bootstrap_samples=bootstrap_samples,
            )
            rows = tuple(dict(row) for row in table.rows)
        elif participants is None:
            rows = ()
        else:
            raise MultivariateError(
                "target_interval takes the multivariate label rows as participants, or the fitted inputs (artifact, "
                "maps, m_out, rate, events) to evaluate them here"
            )
    groups: dict[tuple[str, str], list[dict[str, Any]]] = {}
    for row in rows:
        statistic_subset = row.get("statistic_subset")
        kind = row.get("kind")
        if not isinstance(statistic_subset, str) or not isinstance(kind, str):
            raise MultivariateError(
                f"multivariate label row {row!r} states no text statistic_subset and kind: target_interval groups "
                "rows on those keys"
            )
        groups.setdefault((statistic_subset, kind), []).append(row)
    entries: list[dict[str, Any]] = []
    for key, kind in sorted(groups):
        candidates: list[tuple[str, float, dict[str, Any]]] = []
        for row in sorted(groups[(key, kind)], key=lambda item: str(item.get("event", ""))):
            event = row.get("event")
            period = row.get("return_period")
            if not isinstance(event, str) or not event:
                raise MultivariateError(
                    f"multivariate label row {row!r} states no non-empty event identifier: it identifies the event "
                    "closest to a target period"
                )
            if isinstance(period, bool) or not isinstance(period, int | float) or math.isnan(float(period)):
                raise MultivariateError(
                    f"multivariate label row {row!r} states return_period {period!r}: it is a number, not NaN"
                )
            candidates.append((event, float(period), row))
        if not candidates:
            continue
        for target in target_values:
            chosen_event, chosen_period, chosen_row = min(candidates, key=lambda item: (abs(item[1] - target), item[0]))
            lower = chosen_row.get("interval_lower")
            upper = chosen_row.get("interval_upper")
            entries.append(
                {
                    "event": chosen_event,
                    "statistic_subset": key,
                    "kind": kind,
                    "target_return_period": target,
                    "return_period": chosen_period,
                    "interval_lower": None if lower is None else float(lower),
                    "interval_upper": None if upper is None else float(upper),
                }
            )
    return tuple(entries)


MARGINAL_SOURCE_ROUTES: Mapping[str, RouteEntry] = MappingProxyType(
    {
        DEFAULT_MARGINAL_SOURCE: RouteEntry("DR-1", DEFAULT_MARGINAL_SOURCE, marginal_maps),
    }
)
INTERVAL_METHOD_ROUTES: Mapping[str, RouteEntry] = MappingProxyType(
    {
        DEFAULT_INTERVAL_METHOD: RouteEntry("DR-2", DEFAULT_INTERVAL_METHOD, record_year_refits),
    }
)
SUBSET_RULE_ROUTES: Mapping[str, RouteEntry] = MappingProxyType(
    {
        DEFAULT_SUBSET_RULE: RouteEntry("DR-4", DEFAULT_SUBSET_RULE, subsets),
    }
)
UNRESOLVED_POLICY_ROUTES: Mapping[str, RouteEntry] = MappingProxyType(
    {
        DEFAULT_UNRESOLVED_POLICY: RouteEntry("DR-5", DEFAULT_UNRESOLVED_POLICY, report_unresolved),
    }
)
RATE_RECORD_ROUTES: Mapping[str, RouteEntry] = MappingProxyType(
    {
        DEFAULT_RATE_RECORD: RouteEntry("DR-6", DEFAULT_RATE_RECORD, observed_rate),
    }
)

# The DR-7 registry each `[event_frequency_assessment]` selector key checks against, keyed by the configuration field.
REGISTRIES: Mapping[str, Mapping[str, RouteEntry]] = MappingProxyType(
    {
        "multivariate_marginal_source": MARGINAL_SOURCE_ROUTES,
        "multivariate_interval_method": INTERVAL_METHOD_ROUTES,
        "multivariate_subset_rule": SUBSET_RULE_ROUTES,
        "multivariate_unresolved_policy": UNRESOLVED_POLICY_ROUTES,
        "multivariate_rate_record": RATE_RECORD_ROUTES,
    }
)

__all__ = [
    "CURRENT_GENERATED",
    "CURRENT_OBSERVED",
    "DEFAULT_INTERVAL_METHOD",
    "DEFAULT_JOINT_EXCEEDANCE_ROUTE",
    "DEFAULT_JOINT_QUERY_POINTS",
    "DEFAULT_JOINT_QUERY_REPLICATES",
    "DEFAULT_JOINT_QUERY_REPLICATE_POINTS",
    "DEFAULT_MULTIVARIATE_BOOTSTRAP_REPLICATES",
    "DEFAULT_MARGINAL_SOURCE",
    "DEFAULT_MAX_SUBSET_SIZE",
    "DEFAULT_RATE_RECORD",
    "DEFAULT_SUBSET_RULE",
    "DEFAULT_UNRESOLVED_POLICY",
    "INTERVAL_METHOD_ROUTES",
    "JOINT_EXCEEDANCE_ROUTES",
    "KIND_AND",
    "KIND_OR",
    "KINDS",
    "MARGINAL_SOURCE_ROUTES",
    "METHOD_CURRENT",
    "PAIR_ASSIGNMENT",
    "PAIR_TARGET_INTERVAL",
    "RATE_RECORD_ROUTES",
    "REASON_ALL_N",
    "REASON_ALL_ZERO",
    "REASON_FEWER_MEMBERS",
    "REASON_MISSING_STATISTIC",
    "REGISTRIES",
    "ROW_CLASSES",
    "SUBSET_RULE_ROUTES",
    "UNRESOLVED_POLICY_ROUTES",
    "EventRate",
    "JointExceedance",
    "MarginalMaps",
    "MultivariateError",
    "MultivariateEvent",
    "MultivariateLabelTable",
    "PolicyOutcome",
    "ReplicateRefit",
    "annual_period",
    "joint_exceedance_probability",
    "marginal_maps",
    "multivariate_labels",
    "observed_rate",
    "planned_work",
    "record_year_bootstrap",
    "record_year_refits",
    "regular_route",
    "report_unresolved",
    "require_event_class",
    "subset_key",
    "subsets",
    "target_interval",
]
