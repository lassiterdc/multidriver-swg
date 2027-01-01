"""The design inputs the sampler admits: the return-period copula, the marginal fits and the occurrence record.

`admit_target` takes one configured target and the inputs the run holds and returns an `AdmittedTarget`, or refuses by
name, before any draw, each of:

- a target statistic outside the return-period set (`StatisticMembershipError`);
- a time-lag statistic in a target, in a companion or in the return-period copula (`LagStatisticError`): a lag is a
  timing and no part of a return period, and it belongs to an auxiliary timing copula;
- a return-period copula that is not a `design_storm` model, or a timing copula that is not an `auxiliary_timing`
  model (`ModelRoleError`);
- inputs that name more than one eligible-event population, the timing copula's included (`MixedPopulationError`);
- a joint level set, a conditional draw or a modal point whose margin is not a per-event distribution, such as an
  annual-maxima fit used where a per-event distribution is read (`MixedBasisError`);
- an occurrence record that declares no model, a model no conversion registers, or a model that is not the conversion
  the target selects (`UnregisteredOccurrenceModelError`);
- a joint target subset no registered regular-joint-exceedance evaluator admits (`UnadmittedSubsetError`);
- a companion set whose conditioning set the copula's conditional operation does not admit
  (`InadmissibleConditioningSetError`).

A MARGIN is the object this module reads of a marginal fit: its identifier, its basis, the eligible-event population it
was fitted on, the annual inverse the univariate and component-wise levels read, and the per-event distribution
function, quantile function and density the joint reads use. `margin_from_fitted_statistic` adapts a fit of
`event_frequency_assessment` for its annual inverse.
"""

from __future__ import annotations

import math
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field

from multidriver_swg.dependence_modelling import regular_exceedance
from multidriver_swg.dependence_modelling.artifact import (
    AUXILIARY_TIMING_ROLE,
    DESIGN_STORM_ROLE,
    JointModelArtifact,
    lag_statistics,
)
from multidriver_swg.dependence_modelling.sampling import admissible_sets
from multidriver_swg.event_frequency_assessment import conversions
from multidriver_swg.event_frequency_assessment.fit import AnnualMaximaFit, FittedStatistic
from multidriver_swg.event_occurrence_modelling.observed_occurrence import ALL_EVENTS
from multidriver_swg.event_occurrence_modelling.occurrence_record import (
    EVENT_TYPES,
    OccurrenceRecord,
    OccurrenceRecordError,
)
from multidriver_swg.event_occurrence_modelling.occurrence_record import rate as occurrence_rate
from multidriver_swg.monte_carlo_design_storms import routes
from multidriver_swg.monte_carlo_design_storms.sampling_config import TargetConfig

PER_EVENT = "per_event"
ANNUAL_MAXIMA = "annual_maxima"
PEAKS_OVER_THRESHOLD = "peaks_over_threshold"
BASES = (PER_EVENT, ANNUAL_MAXIMA, PEAKS_OVER_THRESHOLD)


class DesignInputError(ValueError):
    """A design input refused by name before any draw."""


class StatisticMembershipError(DesignInputError):
    """A target statistic outside the return-period set."""


class LagStatisticError(DesignInputError):
    """A time-lag statistic where a return period is defined."""


class ModelRoleError(DesignInputError):
    """A copula whose declared role is not the role its use needs."""


class MixedPopulationError(DesignInputError):
    """Inputs that name more than one eligible-event population."""


class MixedBasisError(DesignInputError):
    """A margin whose basis is not the basis the joint read needs."""


class UnregisteredOccurrenceModelError(DesignInputError):
    """An occurrence record whose declared model is missing, unregistered or not the conversion the target selects."""


class UnadmittedSubsetError(DesignInputError):
    """A joint target subset no registered regular-joint-exceedance evaluator admits."""


class InadmissibleConditioningSetError(DesignInputError):
    """A conditioning set the return-period copula's conditional operation does not admit."""


@dataclass(frozen=True)
class MarginFit:
    """One statistic's marginal fit, as far as the sampler reads it.

    `annual_inverse(T)` is the annual-exceedance level at return period `T` years, and raises `ValueError` where `T` lies
    outside the fit's valid support. `basis` states what `cdf`, `quantile` and `pdf` describe: `per_event` for the
    distribution of one event's value, and an annual basis for a distribution of annual maxima or of exceedances. `cdf`
    maps a value to its non-exceedance probability, `quantile` is its inverse and `pdf` the density in the statistic's own
    units. `population` is the eligible-event population the fit was estimated on, when it states one.
    """

    statistic: str
    identifier: str
    basis: str
    population: str | None = None
    annual_inverse: Callable[[float], float] | None = None
    cdf: Callable[[float], float] | None = None
    quantile: Callable[[float], float] | None = None
    pdf: Callable[[float], float] | None = None

    def __post_init__(self) -> None:
        if self.basis not in BASES:
            raise DesignInputError(
                f"the margin {self.identifier!r} states basis {self.basis!r}, and the bases are {list(BASES)}"
            )


def margin_from_fitted_statistic(fitted: FittedStatistic, *, population: str | None = None) -> MarginFit:
    """The margin of an `event_frequency_assessment` fit, read for its annual inverse alone."""
    basis = ANNUAL_MAXIMA if isinstance(fitted.fit, AnnualMaximaFit) else PEAKS_OVER_THRESHOLD
    return MarginFit(
        statistic=str(fitted.key),
        identifier=fitted.identifier,
        basis=basis,
        population=population,
        annual_inverse=fitted.annual_level,
    )


EVENTS_SUFFIX = "_events"


def _event_type_of(population: str | None) -> str | None:
    """The event type a `{type}_events` population label names, or `None` for another label."""
    if population is None or not population.endswith(EVENTS_SUFFIX):
        return None
    event_type = population[: -len(EVENTS_SUFFIX)]
    return event_type if event_type in EVENT_TYPES else None


@dataclass(frozen=True)
class OccurrenceBasis:
    """The occurrence model an observed record declares, with the year count and rate that annualise a joint target.

    `rate` is the record's rate over every event type; `type_rates` holds each type's own rate where the record was
    read from counts and can state one.
    """

    identifier: str
    model: str | None
    record_year_count: int
    rate: float | None
    population: str | None
    type_rates: Mapping[str, float | None] = field(default_factory=dict)

    @classmethod
    def from_record(cls, identifier: str, record: OccurrenceRecord) -> OccurrenceBasis:
        """The basis an `OccurrenceRecord` declares: its model, record-year count, overall and per-type rates and population."""
        try:
            type_rates = {event_type: occurrence_rate(record, event_type) for event_type in EVENT_TYPES}
        except OccurrenceRecordError:
            type_rates = dict.fromkeys(EVENT_TYPES)
        return cls(
            identifier=identifier,
            model=record.occurrence_model,
            record_year_count=int(record.record_year_count),
            rate=record.event_rate,
            population=record.population,
            type_rates=type_rates,
        )

    def rate_for(self, population: str | None) -> float | None:
        """The yearly rate of the events `population` names: a type's own rate for `{type}_events`, else the overall rate."""
        event_type = _event_type_of(population)
        if event_type is not None and event_type in self.type_rates:
            return self.type_rates[event_type]
        return self.rate


@dataclass(frozen=True)
class DesignInputs:
    """The inputs a run holds, each under the identifier a design names it by."""

    return_period_set: tuple[str, ...]
    margins: Mapping[str, MarginFit]
    copulas: Mapping[str, JointModelArtifact]
    occurrence_records: Mapping[str, OccurrenceBasis]


@dataclass(frozen=True)
class AdmittedTarget:
    """A configured target with the inputs it reads, admitted.

    `margins` holds the target statistics' and the companions' margins by statistic, `copula` the return-period copula
    where the target reads one, `timing_copula` the auxiliary timing copula where it reads one, and `scale` the occurrence
    scale (a rate or a count) the selected conversion annualises with.
    """

    target: TargetConfig
    margins: Mapping[str, MarginFit]
    copula: JointModelArtifact | None
    timing_copula: JointModelArtifact | None
    occurrence: OccurrenceBasis | None
    conversion: conversions.Conversion | None
    scale: float | None
    evaluator: str | None = None

    @property
    def formulation(self) -> routes.Formulation:
        """The registered formulation of the target."""
        return routes.FORMULATIONS.get(self.target.formulation)


def _lookup(mapping: Mapping[str, object], identifier: str, kind: str, where: str) -> object:
    try:
        return mapping[identifier]
    except KeyError:
        raise DesignInputError(
            f"{where} reads the {kind} {identifier!r}, and the run holds none by that identifier"
        ) from None


def _require_per_event(margin: MarginFit, use: str, needs: tuple[str, ...]) -> None:
    if margin.basis != PER_EVENT:
        raise MixedBasisError(
            f"the margin {margin.identifier!r} of statistic {margin.statistic!r} is an {margin.basis} fit, and {use} "
            f"reads a {PER_EVENT} distribution: an annual-basis margin under a per-event copula mixes two bases"
        )
    absent = [name for name in needs if getattr(margin, name) is None]
    if absent:
        raise DesignInputError(
            f"the margin {margin.identifier!r} of statistic {margin.statistic!r} states no {absent}, which {use} reads"
        )


def admit_target(target: TargetConfig, inputs: DesignInputs, *, evaluator: str | None = None) -> AdmittedTarget:
    """The target with its inputs admitted, or the refusal by name that stops it before any draw."""
    where = f"target {target.index}"
    formulation = routes.FORMULATIONS.get(target.formulation)
    entry = routes.TARGET_DEFINITIONS.get(target.target_definition.value)
    members = set(inputs.return_period_set)
    for name in (*target.statistics, *target.companions):
        if name not in members:
            raise StatisticMembershipError(
                f"{where}: the statistic {name!r} is not in the return-period set {list(inputs.return_period_set)}"
            )
    lags = lag_statistics((*target.statistics, *target.companions))
    if lags:
        raise LagStatisticError(
            f"{where}: the time-lag statistics {list(lags)} are in no return period; a lag belongs to an auxiliary timing copula"
        )

    read_kinds = set(entry.inputs[formulation.level_read])
    needs_copula = routes.DESIGN_STORM_COPULA in read_kinds or bool(target.companions)
    copula = None
    if needs_copula:
        assert target.copula is not None
        copula = _lookup(inputs.copulas, target.copula, "return-period copula", where)
        assert isinstance(copula, JointModelArtifact)
        copula_lags = lag_statistics(copula.statistics)
        if copula_lags:
            raise LagStatisticError(
                f"{where}: the return-period copula {target.copula!r} declares the time-lag statistics {list(copula_lags)}: "
                "a lag is in no return-period copula"
            )
        if copula.model_role != DESIGN_STORM_ROLE:
            raise ModelRoleError(
                f"{where}: the copula {target.copula!r} has role {copula.model_role!r}, and a return period is defined by a {DESIGN_STORM_ROLE!r} copula"
            )
        outside = sorted((set(target.statistics) | set(target.companions)) - set(copula.statistics))
        if outside:
            raise StatisticMembershipError(
                f"{where}: the statistics {outside} are not statistics of the copula {target.copula!r}"
            )
    timing = None
    structure = routes.TEMPORAL_STRUCTURES.get(target.temporal_structure.value)
    if routes.TIMING_COPULA_READ in structure.inputs:
        assert target.timing_copula is not None
        timing = _lookup(inputs.copulas, target.timing_copula, "timing copula", where)
        assert isinstance(timing, JointModelArtifact)
        if timing.model_role != AUXILIARY_TIMING_ROLE:
            raise ModelRoleError(
                f"{where}: the copula {target.timing_copula!r} has role {timing.model_role!r}, and a timing copula has role {AUXILIARY_TIMING_ROLE!r}"
            )

    margins: dict[str, MarginFit] = {}
    for name in (*target.statistics, *target.companions):
        margin = _lookup(inputs.margins, target.fit_identifier(name), "marginal fit", where)
        assert isinstance(margin, MarginFit)
        margins[name] = margin

    occurrence = conversion = None
    if target.occurrence_conversion is not None:
        occurrence, conversion = _occurrence(target, inputs, where)

    populations = {
        f"margin {margin.identifier!r}": margin.population
        for margin in margins.values()
        if margin.population is not None
    }
    for label, artifact in (("return-period copula", copula), ("timing copula", timing)):
        if artifact is not None and artifact.population is not None:
            populations[f"{label} {target.copula if artifact is copula else target.timing_copula!r}"] = (
                artifact.population
            )
    population = _eligible_population(populations, occurrence, where)
    scale = None
    if occurrence is not None:
        assert conversion is not None
        scale = _occurrence_scale(target, occurrence, conversion, population, where)

    joint_level = formulation.level_read == routes.JOINT and routes.DESIGN_STORM_COPULA in read_kinds
    if joint_level:
        assert copula is not None
        for name in target.statistics:
            _require_per_event(margins[name], "a joint level set", ("quantile",))
        try:
            regular_exceedance.select(copula, target.statistics, evaluator)
        except regular_exceedance.RegularExceedanceError as error:
            raise UnadmittedSubsetError(f"{where}: {error}") from error
    else:
        for name in target.statistics:
            if margins[name].annual_inverse is None:
                raise DesignInputError(
                    f"{where}: the margin {margins[name].identifier!r} states no annual inverse, which the level reads"
                )
    if target.companions:
        assert copula is not None
        for name in (*target.statistics, *target.companions):
            _require_per_event(margins[name], "a conditional companion draw", ("cdf", "quantile"))
        given = set(target.statistics)
        known = copula.admissible_sets if copula.admissible_sets is not None else admissible_sets(copula)
        if not any(set(candidate) == given for candidate in known):
            raise InadmissibleConditioningSetError(
                f"{where}: the conditioning set {sorted(given)} is not one the copula {target.copula!r} admits; "
                f"the admissible sets are {[list(candidate) for candidate in known]}"
            )
    return AdmittedTarget(
        target=target,
        margins=margins,
        copula=copula,
        timing_copula=timing,
        occurrence=occurrence,
        conversion=conversion,
        scale=scale,
        evaluator=evaluator,
    )


def _eligible_population(populations: Mapping[str, str], occurrence: OccurrenceBasis | None, where: str) -> str | None:
    """The one eligible-event population the target reads, or the refusal naming every population its inputs declare.

    An occurrence record drawn from `all_events` counts every type, so paired with a `{type}_events` input it supplies
    that type's own rate and describes the same events. Any other pair of distinct labels mixes populations.
    """
    labels = set(populations.values())
    occurrence_label = occurrence.population if occurrence is not None else None
    if len(labels) > 1:
        raise _mixed_population(populations, occurrence, where)
    label = next(iter(labels), None)
    if occurrence_label is None:
        return label
    if label is None:
        return occurrence_label
    if occurrence_label == label:
        return label
    if occurrence_label == ALL_EVENTS and _event_type_of(label) is not None:
        return label
    raise _mixed_population(populations, occurrence, where)


def _mixed_population(
    populations: Mapping[str, str], occurrence: OccurrenceBasis | None, where: str
) -> MixedPopulationError:
    declared = dict(populations)
    if occurrence is not None and occurrence.population is not None:
        declared[f"occurrence record {occurrence.identifier!r}"] = occurrence.population
    return MixedPopulationError(f"{where} reads more than one eligible-event population: {declared}")


def _occurrence(
    target: TargetConfig, inputs: DesignInputs, where: str
) -> tuple[OccurrenceBasis, conversions.Conversion]:
    """The occurrence record and the selected conversion, each checked."""
    assert target.occurrence_record is not None and target.occurrence_conversion is not None
    record = _lookup(inputs.occurrence_records, target.occurrence_record, "occurrence record", where)
    assert isinstance(record, OccurrenceBasis)
    selected = target.occurrence_conversion.value
    if record.model is None:
        raise UnregisteredOccurrenceModelError(
            f"{where}: the occurrence record {record.identifier!r} declares no occurrence model"
        )
    if record.model not in conversions.registered():
        raise UnregisteredOccurrenceModelError(
            f"{where}: the occurrence model {record.model!r} of the record {record.identifier!r} is not a registered "
            f"conversion; the registered conversions are {list(conversions.registered())}"
        )
    if record.model != selected:
        raise UnregisteredOccurrenceModelError(
            f"{where}: the record {record.identifier!r} declares the occurrence model {record.model!r}, and the target "
            f"selects the conversion {selected!r}: the two annualise on different bases"
        )
    conversion = conversions.require_target(selected, target.return_period_scale.value)
    if conversion.inputs not in (("rate",), ("count",)):
        raise DesignInputError(
            f"{where}: the conversion {selected!r} reads the inputs {list(conversion.inputs)}, which the sampler cannot supply"
        )
    return record, conversion


def _occurrence_scale(
    target: TargetConfig,
    record: OccurrenceBasis,
    conversion: conversions.Conversion,
    population: str | None,
    where: str,
) -> float:
    """The rate or count the selected conversion annualises with, read for the target's own population."""
    if conversion.inputs == ("rate",):
        rate = record.rate_for(population)
        if rate is None or not math.isfinite(rate):
            raise UnregisteredOccurrenceModelError(
                f"{where}: the occurrence record {record.identifier!r} states no event rate"
            )
        return float(rate)
    if target.occurrence_count is None:
        raise DesignInputError(
            f"{where}: the conversion {conversion.name!r} annualises with a count, and the target names no occurrence_count"
        )
    return float(target.occurrence_count)


__all__ = [
    "ANNUAL_MAXIMA",
    "BASES",
    "PEAKS_OVER_THRESHOLD",
    "PER_EVENT",
    "AdmittedTarget",
    "DesignInputError",
    "DesignInputs",
    "InadmissibleConditioningSetError",
    "LagStatisticError",
    "MarginFit",
    "MixedBasisError",
    "MixedPopulationError",
    "ModelRoleError",
    "OccurrenceBasis",
    "StatisticMembershipError",
    "UnadmittedSubsetError",
    "UnregisteredOccurrenceModelError",
    "admit_target",
    "margin_from_fitted_statistic",
]
