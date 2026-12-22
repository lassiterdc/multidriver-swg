"""The sampling design the sampler reads: its targets, the route each resolves to, its identities and its keyed streams.

`parse_sampling_design` reads a design (a mapping of the run's selections and a list of targets) and returns a
`SamplingConfig`, or refuses before any draw, naming the decision and the value received.

SELECTIONS AND DEFAULTS. Each target selects a route for the target definition, the placement law, the coordinate
scope, the temporal structure, the occurrence conversion and the return-period scale, by naming it on the target or in
the design's run-level `selections`. A selection the target omits resolves to the default its registry declares
and is recorded with `resolved_by` set to `default`; a named one is recorded as `configured`. The formulation has no
default: a target that names none is refused. A default never replaces a selection that names an unregistered route.
The placement law and the occurrence conversion apply only to a joint target whose definition reads a level set, so a
target that needs neither records neither; a selection given for a decision no target uses is recorded as unused and
applied to nothing, and is still refused when it names an unregistered route.

IDENTITY. The `magnitude_key` of a target is a digest of its magnitude identity alone: the formulation, the ordered
statistic identities, the configured return period and its scale, the target definition, the placement law, the
coordinate scope and the identifiers of the fits and the return-period copula it reads. Two targets that differ only in
temporal structure share it. The `target_id` is a digest of the magnitude key with the temporal structure, the timing
copula or donor index it reads and the synthesis selections, so those two targets keep two catalog rows. A design whose
two targets share a `target_id` is refused. Each attempt's `design_event_id` is a digest of the `target_id` and the
attempt index, so it is unique across targets that share a `magnitude_key`.

KEYED STREAMS. `substream` builds the generator of one named substream of one attempt of one target through
`run_configuration.seed_propagation`. The `placement` and `companion` substreams are keyed on the run's seed, the
`magnitude_key`, the substream name and the attempt index, and the `timing` substream on the run's seed, the `target_id`,
the substream name and the attempt index, so a target's draws do not depend on the other targets or the order they run in,
a draw on one substream never advances another, and a refusal at one attempt leaves later attempts' variates unchanged.

READ SETS. `resolve_target_reads` is a pure function of the configuration and the registries. A target's read set is the
union of three independent parts: its magnitude inputs, which its target definition declares for its level read; its
companion inputs, the return-period copula and the companions' marginal fits, read only when the target has a companion;
and its temporal inputs, which its temporal structure declares. It holds an occurrence record only where the target
definition reads one.
"""

from __future__ import annotations

import hashlib
import json
import math
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Any

import numpy as np

from multidriver_swg.event_frequency_assessment import conversions
from multidriver_swg.monte_carlo_design_storms import routes
from multidriver_swg.run_configuration import SeedOrigin, seeded_generator

DEFAULT = "default"
CONFIGURED = "configured"

RULE_NAME = "monte_carlo_design_storms"
PLACEMENT_SUBSTREAM = "placement"
COMPANION_SUBSTREAM = "companion"
TIMING_SUBSTREAM = "timing"
SUBSTREAMS = (PLACEMENT_SUBSTREAM, COMPANION_SUBSTREAM, TIMING_SUBSTREAM)

TARGET_KEYS = frozenset(
    {
        "formulation",
        "return_period",
        "statistics",
        "companions",
        "realizations",
        "fits",
        "copula",
        "occurrence_record",
        "occurrence_count",
        "timing_copula_identifier",
        "donor_index",
        "design_products",
        "synthesis",
        routes.TARGET_DEFINITION,
        routes.PLACEMENT_LAW,
        routes.COORDINATE_SCOPE,
        routes.TEMPORAL_STRUCTURE,
        routes.OCCURRENCE_CONVERSION,
        routes.RETURN_PERIOD_SCALE,
    }
)
SELECTION_DECISIONS = (
    routes.TARGET_DEFINITION,
    routes.PLACEMENT_LAW,
    routes.COORDINATE_SCOPE,
    routes.TEMPORAL_STRUCTURE,
    routes.OCCURRENCE_CONVERSION,
    routes.RETURN_PERIOD_SCALE,
)
DESIGN_KEYS = frozenset({"selections", "targets"})


class SamplingConfigError(ValueError):
    """A sampling design refused before any draw, naming the decision and the value received."""


@dataclass(frozen=True)
class Resolved:
    """A resolved selection: the route name and whether the design named it or its registry's default supplied it."""

    value: str
    resolved_by: str


@dataclass(frozen=True)
class Read:
    """One input a target reads: its kind (see `routes.READ_KINDS`) and the identifier the design names for it."""

    kind: str
    identifier: str


@dataclass(frozen=True)
class TargetReads:
    """A target's resolved read set, as its three independent parts."""

    magnitude: tuple[Read, ...]
    companion: tuple[Read, ...]
    temporal: tuple[Read, ...]

    def all(self) -> tuple[Read, ...]:
        """Every read of the three parts, once each, sorted by kind and identifier."""
        return tuple(sorted(set(self.magnitude) | set(self.companion) | set(self.temporal), key=_read_order))


def _read_order(read: Read) -> tuple[str, str]:
    return (read.kind, read.identifier)


@dataclass(frozen=True)
class TargetConfig:
    """One configured target, with every selection resolved and its identities derived."""

    index: int
    formulation: str
    return_period: float
    statistics: tuple[str, ...]
    companions: tuple[str, ...]
    realizations: int
    fits: tuple[tuple[str, str], ...]
    copula: str | None
    occurrence_record: str | None
    occurrence_count: float | None
    timing_copula: str | None
    donor_index: str | None
    design_products: tuple[str, ...]
    synthesis: tuple[tuple[str, str], ...]
    target_definition: Resolved
    placement: Resolved | None
    coordinate_scope: Resolved
    temporal_structure: Resolved
    occurrence_conversion: Resolved | None
    return_period_scale: Resolved
    unused: tuple[str, ...]
    magnitude_key: str
    target_id: str

    def fit_identifier(self, statistic: str) -> str:
        """The identifier of the marginal fit the design names for `statistic`."""
        return dict(self.fits)[statistic]

    @property
    def level_read(self) -> str:
        """Whether this target's formulation reads a univariate level or a joint level set."""
        return routes.FORMULATIONS.get(self.formulation).level_read

    @property
    def draws_attempts(self) -> bool:
        """Whether the target selects the Monte Carlo sample, and so forms attempts."""
        return routes.MONTE_CARLO_SAMPLE in self.design_products

    @property
    def wants_modal_product(self) -> bool:
        """Whether the target selects the most likely design storm."""
        return routes.MOST_LIKELY_DESIGN_STORM in self.design_products

    def routes_record(self) -> dict[str, str | None]:
        """The route each decision resolved to, with None for a decision this target does not use."""
        return {
            routes.FORMULATION: self.formulation,
            routes.TARGET_DEFINITION: self.target_definition.value,
            routes.PLACEMENT_LAW: None if self.placement is None else self.placement.value,
            routes.COORDINATE_SCOPE: self.coordinate_scope.value,
            routes.TEMPORAL_STRUCTURE: self.temporal_structure.value,
            routes.OCCURRENCE_CONVERSION: None
            if self.occurrence_conversion is None
            else self.occurrence_conversion.value,
            routes.RETURN_PERIOD_SCALE: self.return_period_scale.value,
        }


@dataclass(frozen=True)
class SamplingConfig:
    """The resolved sampling design: the run's seed, its targets and the run-level selections no target used."""

    seed: int
    targets: tuple[TargetConfig, ...]
    unused_selections: tuple[tuple[str, str], ...]

    def target(self, target_id: str) -> TargetConfig:
        """The target whose identifier is `target_id`."""
        for candidate in self.targets:
            if candidate.target_id == target_id:
                return candidate
        raise SamplingConfigError(f"the design holds no target {target_id!r}")


def _digest(payload: Mapping[str, Any]) -> str:
    return hashlib.sha256(json.dumps(payload, sort_keys=True, separators=(",", ":")).encode("utf-8")).hexdigest()[:32]


def _text(value: object, where: str) -> str:
    if not isinstance(value, str) or not value:
        raise SamplingConfigError(f"{where} is {value!r}: it is non-empty text")
    return value


def _names(value: object, where: str) -> tuple[str, ...]:
    if isinstance(value, str) or not isinstance(value, Sequence):
        raise SamplingConfigError(f"{where} is {value!r}: it is a list of statistic names")
    names = tuple(_text(item, f"{where} entry") for item in value)
    if len(set(names)) != len(names):
        raise SamplingConfigError(f"{where} is {list(names)}: a name appears more than once")
    return names


def _number(value: object, where: str) -> float:
    if isinstance(value, bool) or not isinstance(value, int | float) or not math.isfinite(float(value)):
        raise SamplingConfigError(f"{where} is {value!r}: it is a finite number")
    return float(value)


def _resolve(decision: str, named: object, fallback: object, default: str | None) -> Resolved | None:
    """The route a decision resolves to: the target's selection, else the run's, else the registry default."""
    if named is not None:
        return Resolved(_text(named, decision), CONFIGURED)
    if fallback is not None:
        return Resolved(_text(fallback, decision), CONFIGURED)
    return None if default is None else Resolved(default, DEFAULT)


def _registered_selection(decision: str, value: str) -> str:
    """Refuse `value` as the selection of `decision` when it names no registered route."""
    if decision == routes.OCCURRENCE_CONVERSION:
        try:
            conversions.conversion(value)
        except conversions.ConversionError as error:
            raise SamplingConfigError(f"{decision} {value!r} is not registered: {error}") from error
    elif decision == routes.RETURN_PERIOD_SCALE:
        if value not in (routes.ANNUAL_EXCEEDANCE, routes.AVERAGE_RECURRENCE):
            raise SamplingConfigError(
                f"{decision} {value!r} is not registered; the scales are "
                f"{[routes.ANNUAL_EXCEEDANCE, routes.AVERAGE_RECURRENCE]}"
            )
    else:
        routes.REGISTRIES[decision].get(value)
    return value


def parse_sampling_design(design: Mapping[str, Any], *, seed: int) -> SamplingConfig:
    """The `SamplingConfig` a design describes, refused before any draw when any part of it is outside its registries."""
    if isinstance(seed, bool) or not isinstance(seed, int) or seed < 0:
        raise SamplingConfigError(f"the run seed is {seed!r}: it is a non-negative integer")
    if not isinstance(design, Mapping) or not set(design) <= DESIGN_KEYS:
        found = sorted(design) if isinstance(design, Mapping) else type(design).__name__
        raise SamplingConfigError(f"the sampling design holds {found}, and it holds only {sorted(DESIGN_KEYS)}")
    selections = design.get("selections", {})
    if not isinstance(selections, Mapping) or not set(selections) <= set(SELECTION_DECISIONS):
        raise SamplingConfigError(
            f"the run-level selections are {selections!r}: they name decisions among {list(SELECTION_DECISIONS)}"
        )
    for decision, value in selections.items():
        _registered_selection(decision, _text(value, f"selection {decision}"))
    raw_targets = design.get("targets")
    if isinstance(raw_targets, str) or not isinstance(raw_targets, Sequence) or not raw_targets:
        raise SamplingConfigError(f"the design's targets are {raw_targets!r}: it is a non-empty list of targets")

    targets = tuple(_parse_target(index, raw, selections) for index, raw in enumerate(raw_targets))
    seen: dict[str, int] = {}
    for target in targets:
        if target.target_id in seen:
            raise SamplingConfigError(
                f"targets {seen[target.target_id]} and {target.index} share the target identifier {target.target_id!r}: "
                "two configured targets differ in at least one identity field"
            )
        seen[target.target_id] = target.index
    used = {decision for target in targets for decision in _used_decisions(target)}
    unused = tuple(
        (decision, str(selections[decision]))
        for decision in SELECTION_DECISIONS
        if decision in selections and decision not in used
    )
    return SamplingConfig(seed=seed, targets=targets, unused_selections=unused)


def _used_decisions(target: TargetConfig) -> tuple[str, ...]:
    used = [routes.TARGET_DEFINITION, routes.COORDINATE_SCOPE, routes.TEMPORAL_STRUCTURE, routes.RETURN_PERIOD_SCALE]
    if target.placement is not None:
        used.append(routes.PLACEMENT_LAW)
    if target.occurrence_conversion is not None:
        used.append(routes.OCCURRENCE_CONVERSION)
    return tuple(used)


def _parse_target(index: int, raw: object, selections: Mapping[str, Any]) -> TargetConfig:
    where = f"target {index}"
    if not isinstance(raw, Mapping) or not set(raw) <= TARGET_KEYS:
        found = sorted(raw) if isinstance(raw, Mapping) else type(raw).__name__
        raise SamplingConfigError(f"{where} holds {found}, and a target holds only {sorted(TARGET_KEYS)}")
    formulation_name = raw.get("formulation")
    if formulation_name is None:
        raise SamplingConfigError(
            f"{where} names no formulation: the formulation has no default, and the registered formulations are "
            f"{list(routes.FORMULATIONS.names())}"
        )
    formulation = routes.FORMULATIONS.get(_text(formulation_name, f"{where} formulation"))
    return_period = _number(raw.get("return_period"), f"{where} return_period")
    if return_period <= 1.0:
        raise SamplingConfigError(
            f"{where} return_period is {return_period!r}: a target return period is above one year"
        )
    statistics = _names(raw.get("statistics"), f"{where} statistics")
    if len(statistics) != formulation.statistic_count:
        raise SamplingConfigError(
            f"{where} names {len(statistics)} statistics {list(statistics)}, and {formulation.name} names "
            f"{formulation.statistic_count}"
        )
    companions = _names(raw.get("companions", ()), f"{where} companions")
    overlap = sorted(set(statistics) & set(companions))
    if overlap:
        raise SamplingConfigError(f"{where} names {overlap} as both a target statistic and a companion")
    products = _names(raw.get("design_products", (routes.MONTE_CARLO_SAMPLE,)), f"{where} design_products")
    unknown = [product for product in products if product not in routes.DESIGN_PRODUCTS]
    if unknown or not products:
        raise SamplingConfigError(
            f"{where} design_products is {list(products)}: it names products among {list(routes.DESIGN_PRODUCTS)}"
        )
    realizations = raw.get("realizations", 0)
    if isinstance(realizations, bool) or not isinstance(realizations, int) or realizations < 0:
        raise SamplingConfigError(f"{where} realizations is {realizations!r}: it is a whole number")
    if routes.MONTE_CARLO_SAMPLE in products and realizations < 1:
        raise SamplingConfigError(
            f"{where} selects {routes.MONTE_CARLO_SAMPLE} with realizations {realizations!r}: it is at least one"
        )
    if routes.MONTE_CARLO_SAMPLE not in products and realizations != 0:
        raise SamplingConfigError(
            f"{where} selects {routes.MOST_LIKELY_DESIGN_STORM} alone with realizations {realizations!r}: it draws no attempt, so its count is zero"
        )

    fits = raw.get("fits")
    if not isinstance(fits, Mapping):
        raise SamplingConfigError(f"{where} fits is {fits!r}: it maps each statistic to its fit identifier")
    fits = {name: _text(identifier, f"{where} fit of {name!r}") for name, identifier in fits.items()}
    synthesis = raw.get("synthesis", {})
    if not isinstance(synthesis, Mapping):
        raise SamplingConfigError(f"{where} synthesis is {synthesis!r}: it maps a synthesis selection to its value")
    synthesis_pairs = tuple(sorted((str(key), str(value)) for key, value in synthesis.items()))

    def selection(decision: str) -> object:
        named = raw.get(decision)
        if named is not None:
            _registered_selection(decision, _text(named, f"{where} {decision}"))
        return named

    definition = _resolve(
        routes.TARGET_DEFINITION,
        selection(routes.TARGET_DEFINITION),
        selections.get(routes.TARGET_DEFINITION),
        routes.TARGET_DEFINITIONS.default,
    )
    scope = _resolve(
        routes.COORDINATE_SCOPE,
        selection(routes.COORDINATE_SCOPE),
        selections.get(routes.COORDINATE_SCOPE),
        routes.COORDINATE_SCOPES.default,
    )
    temporal = _resolve(
        routes.TEMPORAL_STRUCTURE,
        selection(routes.TEMPORAL_STRUCTURE),
        selections.get(routes.TEMPORAL_STRUCTURE),
        routes.TEMPORAL_STRUCTURES.default,
    )
    scale = _resolve(
        routes.RETURN_PERIOD_SCALE,
        selection(routes.RETURN_PERIOD_SCALE),
        selections.get(routes.RETURN_PERIOD_SCALE),
        routes.ANNUAL_EXCEEDANCE,
    )
    assert definition is not None and scope is not None and temporal is not None and scale is not None
    entry = routes.TARGET_DEFINITIONS.get(definition.value)
    if formulation.name not in entry.formulations:
        raise SamplingConfigError(
            f"{where}: the target definition {definition.value!r} applies to {list(entry.formulations)}, not to "
            f"{formulation.name!r}"
        )
    if formulation.level_read not in entry.inputs:
        raise SamplingConfigError(
            f"{where}: the target definition {definition.value!r} serves the level reads {list(entry.inputs)}, "
            f"and {formulation.name!r} reads a {formulation.level_read} level"
        )
    needs_level_set = (
        formulation.level_read == routes.JOINT and routes.OCCURRENCE_RECORD in entry.inputs[formulation.level_read]
    )
    placement = conversion = None
    if needs_level_set:
        placement = _resolve(
            routes.PLACEMENT_LAW,
            selection(routes.PLACEMENT_LAW),
            selections.get(routes.PLACEMENT_LAW),
            routes.PLACEMENT_LAWS.default,
        )
        conversion = _resolve(
            routes.OCCURRENCE_CONVERSION,
            selection(routes.OCCURRENCE_CONVERSION),
            selections.get(routes.OCCURRENCE_CONVERSION),
            conversions.POISSON_ANNUAL,
        )
        assert placement is not None and conversion is not None
        try:
            conversions.require_target(conversion.value, scale.value)
        except conversions.ConversionError as error:
            raise SamplingConfigError(f"{where}: {error}") from error
    elif scale.value != routes.ANNUAL_EXCEEDANCE:
        raise SamplingConfigError(
            f"{where}: the return-period scale {scale.value!r} is read by a joint level set through an occurrence "
            f"conversion, and this target reads the annual inverse of its fits; it states {routes.ANNUAL_EXCEEDANCE!r}"
        )
    unused = []
    for decision in (routes.PLACEMENT_LAW, routes.OCCURRENCE_CONVERSION):
        if (placement if decision == routes.PLACEMENT_LAW else conversion) is None and raw.get(decision) is not None:
            unused.append(decision)

    occurrence_count = raw.get("occurrence_count")
    if occurrence_count is not None:
        occurrence_count = _number(occurrence_count, f"{where} occurrence_count")
    structure = routes.TEMPORAL_STRUCTURES.get(temporal.value)
    config = {
        "copula": raw.get("copula"),
        "occurrence_record": raw.get("occurrence_record"),
        "timing_copula_identifier": raw.get("timing_copula_identifier"),
        "donor_index": raw.get("donor_index"),
    }
    for name, value in config.items():
        if value is not None:
            _text(value, f"{where} {name}")
    partial = TargetConfig(
        index=index,
        formulation=formulation.name,
        return_period=return_period,
        statistics=statistics,
        companions=companions,
        realizations=realizations,
        fits=tuple(sorted(fits.items())),
        copula=config["copula"],
        occurrence_record=config["occurrence_record"],
        occurrence_count=occurrence_count,
        timing_copula=config["timing_copula_identifier"],
        donor_index=config["donor_index"],
        design_products=products,
        synthesis=synthesis_pairs,
        target_definition=definition,
        placement=placement,
        coordinate_scope=scope,
        temporal_structure=temporal,
        occurrence_conversion=conversion,
        return_period_scale=scale,
        unused=tuple(unused),
        magnitude_key="",
        target_id="",
    )
    reads = _reads(partial, entry.inputs[formulation.level_read], structure.inputs, where)
    missing_fits = [name for name in (*statistics, *companions) if name not in fits]
    if missing_fits:
        raise SamplingConfigError(f"{where} names no fit for the statistics {missing_fits}")
    magnitude_identity = {
        "formulation": formulation.name,
        "statistics": list(statistics),
        "companions": list(companions),
        "return_period": return_period,
        "return_period_scale": scale.value,
        "target_definition": definition.value,
        "placement": None if placement is None else placement.value,
        "coordinate_scope": scope.value,
        "occurrence_conversion": None if conversion is None else conversion.value,
        "occurrence_count": occurrence_count,
        "reads": sorted([read.kind, read.identifier] for read in (*reads.magnitude, *reads.companion)),
    }
    magnitude_key = "mk_" + _digest(magnitude_identity)
    target_identity = {
        "magnitude_key": magnitude_key,
        "temporal_structure": temporal.value,
        "temporal_reads": sorted([read.kind, read.identifier] for read in reads.temporal),
        "synthesis": [list(pair) for pair in synthesis_pairs],
    }
    target_id = "tg_" + _digest(target_identity)
    return _replace_identity(partial, magnitude_key, target_id)


def _replace_identity(target: TargetConfig, magnitude_key: str, target_id: str) -> TargetConfig:
    from dataclasses import replace

    return replace(target, magnitude_key=magnitude_key, target_id=target_id)


def _identifier(target: TargetConfig, kind: str, where: str) -> str:
    value = {
        routes.DESIGN_STORM_COPULA: target.copula,
        routes.OCCURRENCE_RECORD: target.occurrence_record,
        routes.TIMING_COPULA_READ: target.timing_copula,
        routes.OBSERVED_DONOR_INDEX: target.donor_index,
    }[kind]
    if value is None:
        raise SamplingConfigError(f"{where} reads a {kind} and names no identifier for it")
    return value


def _reads(
    target: TargetConfig, magnitude_kinds: tuple[str, ...], temporal_kinds: tuple[str, ...], where: str
) -> TargetReads:
    """The three parts of a target's read set, from its declared kinds and the identifiers the design names."""
    fits = dict(target.fits)
    magnitude = []
    for kind in magnitude_kinds:
        if kind == routes.MARGINAL_FIT:
            magnitude.extend(Read(kind, fits[name]) for name in target.statistics if name in fits)
        else:
            magnitude.append(Read(kind, _identifier(target, kind, where)))
    companion: list[Read] = []
    if target.companions:
        companion.append(Read(routes.DESIGN_STORM_COPULA, _identifier(target, routes.DESIGN_STORM_COPULA, where)))
        companion.extend(Read(routes.MARGINAL_FIT, fits[name]) for name in target.companions if name in fits)
    temporal = [Read(kind, _identifier(target, kind, where)) for kind in temporal_kinds]
    return TargetReads(
        magnitude=tuple(sorted(set(magnitude), key=_read_order)),
        companion=tuple(sorted(set(companion), key=_read_order)),
        temporal=tuple(sorted(set(temporal), key=_read_order)),
    )


def resolve_target_reads(config: SamplingConfig) -> dict[str, TargetReads]:
    """Each target's resolved read set by `target_id`: a pure function of the configuration and the registries."""
    resolved: dict[str, TargetReads] = {}
    for target in config.targets:
        entry = routes.TARGET_DEFINITIONS.get(target.target_definition.value)
        structure = routes.TEMPORAL_STRUCTURES.get(target.temporal_structure.value)
        resolved[target.target_id] = _reads(
            target, entry.inputs[target.level_read], structure.inputs, f"target {target.index}"
        )
    return resolved


def substream_key(target: TargetConfig, substream: str, attempt_index: int) -> dict[str, str]:
    """The wildcards that key `substream` of attempt `attempt_index` of `target`, as `seed_propagation` takes them."""
    if substream not in SUBSTREAMS:
        raise SamplingConfigError(f"the substream {substream!r} is not one of {list(SUBSTREAMS)}")
    if isinstance(attempt_index, bool) or not isinstance(attempt_index, int) or attempt_index < 0:
        raise SamplingConfigError(f"the attempt index is {attempt_index!r}: it is a non-negative whole number")
    identity = (
        ("target_id", target.target_id) if substream == TIMING_SUBSTREAM else ("magnitude_key", target.magnitude_key)
    )
    return {identity[0]: identity[1], "substream": substream, "attempt_index": str(attempt_index)}


def substream(seed: int, target: TargetConfig, name: str, attempt_index: int) -> tuple[np.random.Generator, SeedOrigin]:
    """The generator of one substream of one attempt, and the origin that reproduces it, through the run's seed."""
    return seeded_generator(seed, RULE_NAME, substream_key(target, name, attempt_index))


def design_event_id(target: TargetConfig, attempt_index: int) -> str:
    """The identity of one attempt, derived from the target identifier and the attempt index alone."""
    return "de_" + _digest({"target_id": target.target_id, "attempt_index": attempt_index})


def modal_event_id(target: TargetConfig) -> str:
    """The identity of a target's modal product, which has no attempt index."""
    return "de_" + _digest({"target_id": target.target_id, "product": routes.MOST_LIKELY_DESIGN_STORM})


__all__ = [
    "COMPANION_SUBSTREAM",
    "CONFIGURED",
    "DEFAULT",
    "PLACEMENT_SUBSTREAM",
    "RULE_NAME",
    "SUBSTREAMS",
    "TIMING_SUBSTREAM",
    "Read",
    "Resolved",
    "SamplingConfig",
    "SamplingConfigError",
    "TargetConfig",
    "TargetReads",
    "design_event_id",
    "modal_event_id",
    "parse_sampling_design",
    "resolve_target_reads",
    "substream",
    "substream_key",
]
