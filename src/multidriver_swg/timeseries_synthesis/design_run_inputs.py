"""Build the synthesis `RunInputs` of the return-level design events, from the sampler's vectors and the run's settings.

A `DesignTarget` states what synthesis reads of one configured target: the storm-list entry its storms are made from and
the statistics a delivered storm must attain. `check_composition` refuses a target and storm list that cannot make storms;
it reads no vector, so the start of a run can call it. `build_design_run_inputs` reads the handed-on vectors and makes one
candidate per vector: a catalog entry with the rain scaled to the target (`vector_candidate`, with `draw_pattern_entry`
under `pattern_draw`) or a rescaled observed storm (`rescaling_candidate`). Each draw has its own stream, keyed on the
design event, so a target's storms do not depend on the other targets. Each target carries its own preflight group,
because its rainfall decision names its own statistics.
"""

from __future__ import annotations

import hashlib
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, replace
from pathlib import Path

from multidriver_swg.combined_event_identification.configuration import RAIN as STAT_RAIN
from multidriver_swg.combined_event_identification.configuration import SURGE as STAT_SURGE
from multidriver_swg.combined_event_identification.statistics import (
    PEAK,
    TRAILING_MEAN,
    WINDOW_MEAN,
    StatisticKey,
    statistic_unit,
)
from multidriver_swg.observed_record_assembly.observed_tide import read_observed_tide
from multidriver_swg.run_configuration.main_configuration import TimeseriesSynthesisConfiguration
from multidriver_swg.run_configuration.seed_propagation import SeedKeyring
from multidriver_swg.timeseries_synthesis import donors, forms, timing
from multidriver_swg.timeseries_synthesis.admission import PreflightInputs, system_contributions
from multidriver_swg.timeseries_synthesis.attempt import CompositionSelections
from multidriver_swg.timeseries_synthesis.decisions import RouteSelection
from multidriver_swg.timeseries_synthesis.design_inputs import (
    ATTEMPTS_FILE,
    MODAL_FILE,
    OBSERVED_EVENT_RESCALING,
    PATTERN_DRAW,
    DesignInputError,
    DesignVector,
    draw_pattern_entry,
    gate_input,
    read_design_vectors,
    rescaling_candidate,
    vector_candidate,
)
from multidriver_swg.timeseries_synthesis.design_storms import (
    COASTAL_ONLY,
    COMBINED_TARGET,
    COMPONENT_SUM,
    RAINFALL_TARGET,
    SCENARIO_RELATIVE,
    SOURCE_HUFF_DERIVED,
    DesignStormCatalog,
    DesignStormEntry,
)
from multidriver_swg.timeseries_synthesis.donor_attempt import ObservedDonors, donor_attempt, donor_slice, lag_unit_of
from multidriver_swg.timeseries_synthesis.gate import NTR, RAIN, GateInput, StatisticTarget
from multidriver_swg.timeseries_synthesis.orchestrator import Candidate, PreflightGroup, RunInputs
from multidriver_swg.timeseries_synthesis.rain import RainRoles, rainfall_decision
from multidriver_swg.timeseries_synthesis.run_inputs import (
    RunInputsError,
    _declared_statistics,
    _policy,
    _recompute,
    _registry_for,
    _roles_and_single,
    _select,
    _supplied,
    donor_selections,
    observed_donors,
)

__all__ = ["DesignStatistic", "DesignTarget", "build_design_run_inputs", "check_composition"]

_OBSERVED_FILES = ("observed_record.json", "observed_tide.json", "observed_donor_index.json", "event_set.json")
_PATTERN_RAIN_UNIT = "mm/h"
_DRIVER_WORDS = {RAIN: "rain", NTR: "surge"}
_FAMILY_DRIVERS = {RAINFALL_TARGET: {RAIN}, COMBINED_TARGET: {RAIN, NTR}, COASTAL_ONLY: set()}
_MISSING_SERIES = "the mean-sea-level series, which observed-record-assembly does not publish"


@dataclass(frozen=True)
class DesignStatistic:
    """One statistic of a target: the role its vectors carry it under, its driver (`rain` or `ntr`), its key and unit."""

    role: str
    driver: str
    key: StatisticKey
    unit: str


@dataclass(frozen=True)
class DesignTarget:
    """What synthesis reads of one configured target; `entry` is the storm-list entry its storms are made from."""

    target_id: str
    temporal_structure: str
    entry: str | None
    statistics: tuple[DesignStatistic, ...]

    @property
    def rescales(self) -> bool:
        """Whether the target's storms are rescaled observed storms."""
        return self.temporal_structure == OBSERVED_EVENT_RESCALING


def _refuse(problems: Sequence[str]) -> None:
    if problems:
        raise DesignInputError("; ".join(problems))


def check_composition(
    targets: Sequence[DesignTarget], catalog: DesignStormCatalog | None, *, list_unreadable: bool = False
) -> None:
    """Refuse, all together, every target and storm-list entry that cannot make storms.

    With `list_unreadable`, the list the run names could not be read, so no entry a target names is looked up.
    """
    entries = {} if catalog is None else {entry.design_event_id: entry for entry in catalog.entries}
    problems = []
    named = set()
    for target in targets:
        where = f"target {target.target_id!r}"
        drivers = {statistic.driver for statistic in target.statistics}
        named.add(target.entry)
        if target.rescales:
            if target.entry is not None:
                problems.append(f"{where} rescales an observed storm and names the entry {target.entry!r}")
            if drivers != {RAIN, NTR}:
                problems.append(f"{where} rescales an observed storm and lacks a rain or a surge statistic")
        elif target.entry is None:
            problems.append(f"{where} needs a storm-list entry and names none (synthesis = {{ entry = ... }})")
        elif list_unreadable:
            continue
        elif target.entry not in entries:
            problems.append(f"{where} names the entry {target.entry!r}, which the storm list lacks")
        else:
            family = entries[target.entry].target_family
            absent = sorted(_DRIVER_WORDS[driver] for driver in drivers - _FAMILY_DRIVERS[family])
            if absent:
                problems.append(f"{where} has {absent} statistics, which the {family} entry {target.entry!r} lacks")
    for identifier, entry in entries.items():
        where = f"entry {identifier!r}"
        if identifier not in named:
            problems.append(f"{where}: no target names it")
        constant = entry.constant_boundary
        if entry.coastal_method == COMPONENT_SUM:
            problems.append(f"{where} has a sampled tide, which needs {_MISSING_SERIES}")
        elif constant is not None and constant.elevation_meaning == SCENARIO_RELATIVE:
            problems.append(f"{where} is relative to a sea-level scenario, which needs {_MISSING_SERIES}")
        elif entry.form_name is None:
            problems.append(f"{where}: a {entry.target_family} under a constant boundary has no event form")
    _refuse(problems)


def _rescaling_refusals(
    targets: Sequence[DesignTarget], observed: ObservedDonors, configuration: TimeseriesSynthesisConfiguration
) -> list[str]:
    """What the rescaling targets' statistics and lag methods get wrong against the observed surge record."""
    step = observed.residual.index[1] - observed.residual.index[0]
    problems = []
    for target in targets:
        for statistic in target.statistics:
            key = statistic.key
            over_one_step = key.name in (TRAILING_MEAN, WINDOW_MEAN) and key.duration == step
            if statistic.driver == NTR and key.name != PEAK and not over_one_step:
                problems.append(
                    f"target {target.target_id!r}: the surge statistic {key} is not the peak; it is 'peak' or a mean "
                    f"over one step of the surge record, {step}"
                )
    truncation, _ = _supplied(configuration, timing.LAG_TRUNCATION_DECISION)
    for method in configuration.lag_supply_methods or ():
        if any(timing.reached_support_kinds((method,), truncation or "")):
            problems.append(f"lag method {method!r} reads lag_supports.json, which a rescaling target does not supply")
    return problems


def _water_level_refusals(
    targets: Sequence[DesignTarget], catalog: DesignStormCatalog | None, series: Mapping[str, str]
) -> tuple[str | None, list[str]]:
    """The one water-level unit of the levels and series the run composes, and a refusal when there are two."""
    sources = dict(series)
    for target in targets:
        for statistic in target.statistics:
            if statistic.driver == NTR:
                sources[f"the surge level of target {target.target_id!r}"] = statistic.unit
        if target.entry is not None:
            constant = catalog.entry(target.entry).constant_boundary  # pyright: ignore[reportOptionalMemberAccess]
            if constant is not None:
                sources[f"the level of entry {target.entry!r}"] = constant.value_units
    if len(set(sources.values())) > 1:
        stated = ", ".join(f"{name} in {unit!r}" for name, unit in sources.items())
        return None, [f"water levels and series are in one unit: {stated}"]
    return next(iter(sources.values()), None), []


def _rain_unit_refusals(targets: Sequence[DesignTarget], observed: ObservedDonors | None) -> list[str]:
    """What the rain statistics and series state in units that disagree; the storm-list patterns are in mm/h."""
    series = {}
    if any(target.entry is not None for target in targets):
        series["the storm-list patterns"] = _PATTERN_RAIN_UNIT
    if observed is not None:
        series["the observed rain record"] = observed.rain_unit
    problems = []
    if len(set(series.values())) > 1:
        stated = ", ".join(f"{name} in {unit!r}" for name, unit in series.items())
        problems.append(f"rain series are in one unit: {stated}")
    for target in targets:
        source = "the observed rain record" if target.rescales else "the storm-list patterns"
        for statistic in target.statistics:
            if statistic.driver != RAIN:
                continue
            expected = statistic_unit(statistic.key, series[source])
            if statistic.unit != expected:
                problems.append(
                    f"target {target.target_id!r}: the rain statistic {statistic.key} is in {statistic.unit!r}, "
                    f"and {source} give it in {expected!r}"
                )
    return problems


def _statistics(target: DesignTarget, vector: DesignVector, form: str) -> tuple[StatisticTarget, ...]:
    built = []
    for statistic in target.statistics:
        value = vector.rain_values.get(statistic.role) if statistic.driver == RAIN else vector.ntr_peak_target
        if value is None:
            raise DesignInputError(
                f"design event {vector.identity!r} carries no value for the role {statistic.role!r} of its target"
            )
        driver = STAT_RAIN if statistic.driver == RAIN else STAT_SURGE
        recompute = _recompute(statistic.role, target.target_id, driver, statistic.key, form)
        built.append(StatisticTarget(statistic.role, statistic.driver, value, recompute))
    return tuple(built)


def _rain_roles(target: DesignTarget, route: str) -> tuple[RainRoles, str]:
    rain = [(item.role, STAT_RAIN, item.key) for item in target.statistics if item.driver == RAIN]
    return _roles_and_single(target.target_id, rain, route)


def _selected(
    configuration: TimeseriesSynthesisConfiguration, roles: RainRoles, single_role: str, names: Sequence[str]
):
    registry = _registry_for(rainfall_decision(roles, single_role))
    return registry, {name: _select(registry, configuration, name) for name in names}


def _huff_selection(configuration: TimeseriesSynthesisConfiguration, catalog, registry) -> RouteSelection | None:
    # An omitted selection is the preflight's to refuse.
    if (
        SOURCE_HUFF_DERIVED not in catalog.pattern_source_kinds
        or _supplied(configuration, "huff_derivation")[0] is None
    ):
        return None
    return _select(registry, configuration, "huff_derivation")


def _level_attributes(entry: DesignStormEntry) -> dict[str, str]:
    constant = entry.constant_boundary
    assert constant is not None
    attributes = {"vertical_datum": constant.static_datum, "elevation_meaning": constant.elevation_meaning}
    if constant.epoch is not None:
        attributes["tidal_epoch"] = constant.epoch
    return attributes


def _pattern_candidates(
    target: DesignTarget,
    vectors: Sequence[DesignVector],
    provenance: Mapping[str, tuple[str, str]],
    catalog: DesignStormCatalog,
    configuration: TimeseriesSynthesisConfiguration,
    keyring: SeedKeyring,
) -> list[Candidate]:
    """The candidates of a target whose storms are a storm-list entry under a constant boundary."""
    template = catalog.entry(target.entry)  # pyright: ignore[reportArgumentType]
    # A storm-list entry is scaled in place by one multiplier; the preflight refuses another selected route by name.
    roles, single_role = _rain_roles(target, "single_multiplier")
    registry, selections = _selected(configuration, roles, single_role, ("rainfall", "window", "acceptance_policy"))
    composition = CompositionSelections(
        catalog=catalog,
        rainfall=selections["rainfall"],
        rain_roles=roles,
        rain_role=single_role,
        huff=_huff_selection(configuration, catalog, registry),
        window=selections["window"],
        policy=_policy(selections["acceptance_policy"]),
    )
    candidates = []
    for vector in vectors:
        attributes = _level_attributes(template)
        entry = None
        if vector.temporal_structure == PATTERN_DRAW:
            generator = keyring.object_generator(f"pattern:{vector.identity}")
            entry, name = draw_pattern_entry(vector, template, catalog, generator)
            attributes["pattern_identifier"] = name
        record_id, digest = provenance[vector.identity]
        candidates.append(
            vector_candidate(
                vector,
                template,
                gate_input(vector, _statistics(target, vector, template.form_name)),  # pyright: ignore[reportArgumentType]
                composition,
                provenance_record_id=record_id,
                provenance_record_sha256=digest,
                entry=entry,
                attributes=attributes,
            )
        )
    group = PreflightGroup(
        PreflightInputs(
            template.form_name,  # pyright: ignore[reportArgumentType]
            template.arm,
            vectors=tuple(candidate.input for candidate in candidates),
            design_storm_catalog=catalog,
        ),
        registry,
    )
    return [replace(candidate, preflight=group) for candidate in candidates]


def _rescaled_candidates(
    target: DesignTarget,
    vectors: Sequence[DesignVector],
    provenance: Mapping[str, tuple[str, str]],
    observed: ObservedDonors,
    index: donors.ObservedDonorIndex,
    configuration: TimeseriesSynthesisConfiguration,
    keyring: SeedKeyring,
) -> list[Candidate]:
    """The candidates of a target whose storms are rescaled observed storms, composed as the generator composes a donor."""
    rainfall_route, _ = _supplied(configuration, "rainfall")
    if rainfall_route is None:
        raise RunInputsError(f"target {target.target_id!r} needs the run's rainfall selection")
    roles, single_role = _rain_roles(target, rainfall_route)
    registry, selections = _selected(
        configuration,
        roles,
        single_role,
        (
            "rainfall",
            "ntr",
            timing.LAG_SUPPLY_DECISION,
            timing.LAG_MEASUREMENT_DECISION,
            timing.LAG_TRUNCATION_DECISION,
            "tide",
            "window",
            "acceptance_policy",
        ),
    )
    form, arm = forms.LEGACY_COMPONENTS, "legacy"
    attempt_limit = _policy(selections["acceptance_policy"]).attempt_limit
    candidates = []
    lag_cases: dict[str, timing.LagCase] = {}
    for vector in vectors:
        inputs = gate_input(vector, _statistics(target, vector, form))
        composed_with = donor_selections(
            selections,
            roles,
            observed,
            None,
            keyring,
            label=vector.identity,
            lag_key=target.target_id,
        )

        def compose(unit, gate: GateInput = inputs, chosen=composed_with):
            pair = donors.DonorUnit(unit.donor("rain"), unit.donor("surge"))
            return donor_attempt(pair, gate, chosen, observed)

        record_id, digest = provenance[vector.identity]
        candidate = rescaling_candidate(
            vector,
            index,
            keyring.object_generator(f"donor:{vector.identity}"),
            compose,
            inputs,
            form=form,
            arm=arm,
            provenance_record_id=record_id,
            provenance_record_sha256=digest,
            attempt_limit=attempt_limit,
            attributes={
                "vertical_datum": configuration.vertical_datum,  # pyright: ignore[reportArgumentType]
                "tidal_epoch": configuration.tidal_epoch,  # pyright: ignore[reportArgumentType]
                "elevation_meaning": "absolute",
            },
        )
        candidates.append(candidate)
        for unit in candidate.units:
            rain_event, surge_event = unit.donor("rain"), unit.donor("surge")
            # A unit lacking a donor series is skipped before it reaches a lag.
            held = (
                (observed.rain, observed.spans.get(rain_event)),
                (observed.residual, observed.spans.get(surge_event)),
            )
            if any(span is None or donor_slice(series, span) is None for series, span in held):
                continue
            pair = donors.DonorUnit(rain_event, surge_event)
            lag_unit = lag_unit_of(pair, target.target_id, composed_with.lag_sequence.peak_definition, observed)
            lag_cases.setdefault(lag_unit.identity, timing.LagCase(lag_unit, timing.LagVector()))
    checks = system_contributions()
    timing.lag_contributions(checks, supports=None, cases=tuple(lag_cases.values()))
    group = PreflightGroup(
        PreflightInputs(form, arm, vectors=tuple(candidate.input for candidate in candidates)), registry, checks
    )
    return [replace(candidate, preflight=group) for candidate in candidates]


def build_design_run_inputs(
    targets: Sequence[DesignTarget],
    inputs: Mapping[str, Path],
    catalog: DesignStormCatalog | None,
    configuration: TimeseriesSynthesisConfiguration,
    keyring: SeedKeyring,
) -> RunInputs | None:
    """The return-level `RunInputs` of every handed-on vector, or None when no vector was handed on.

    `inputs` holds the published files by name: the sampler's vector files and, for a rescaling target, the observed
    record, predicted tide, donor index and event set. What the targets, storm list, settings and record get wrong is
    refused before any draw.
    """
    check_composition(targets, catalog)
    if ATTEMPTS_FILE not in inputs:
        raise RunInputsError(f"build_design_run_inputs lacks the published file {ATTEMPTS_FILE!r}")
    vectors = read_design_vectors(inputs[ATTEMPTS_FILE], inputs.get(MODAL_FILE)).vectors
    if not vectors:
        return None
    by_target: dict[str, list[DesignVector]] = {target.target_id: [] for target in targets}
    for vector in vectors:
        if vector.target_id not in by_target:
            raise DesignInputError(
                f"design event {vector.identity!r} is of target {vector.target_id!r}, which the design does not hold"
            )
        by_target[vector.target_id].append(vector)
    provenance = {}
    for name in (ATTEMPTS_FILE, MODAL_FILE):
        if name in inputs:
            data = Path(inputs[name]).read_bytes()
            digest = hashlib.sha256(data).hexdigest()
            for vector in vectors:
                if (vector.product == "modal") == (name == MODAL_FILE):
                    provenance[vector.identity] = (f"{name}#{vector.identity}", digest)

    rescaling = [target for target in targets if target.rescales]
    observed = None
    series_units: dict[str, str] = {}
    problems: list[str] = []
    if rescaling:
        missing = [name for name in _OBSERVED_FILES if name not in inputs]
        if missing:
            raise RunInputsError(f"a rescaling target reads the published files {missing}, which are not supplied")
        _declared_statistics(configuration, "")
        tide_name, _ = _supplied(configuration, "tide")
        if tide_name != "legacy_recent_years":
            raise RunInputsError(
                f"a rescaled storm under the tide route {tide_name!r} composes sampled_components and is refused before "
                "any draw: it needs the separated residual and mean-sea-level series that observed-record-assembly still owes"
            )
        observed = observed_donors(inputs)
        series_units = {
            "the observed surge record": observed.water_level_unit,
            "the observed tide": read_observed_tide(inputs["observed_tide.json"]).unit,
        }
        problems += _rescaling_refusals(rescaling, observed, configuration)
    water_level_unit, unit_problems = _water_level_refusals(targets, catalog, series_units)
    _refuse(problems + _rain_unit_refusals(targets, observed) + unit_problems)

    index = donors.read_observed_donor_index(inputs["observed_donor_index.json"]) if rescaling else None
    units: dict[str, str] = {}
    candidates: list[Candidate] = []
    for target in targets:
        chosen = by_target[target.target_id]
        if not chosen:
            continue
        for statistic in target.statistics:
            if units.setdefault(statistic.role, statistic.unit) != statistic.unit:
                raise RunInputsError(
                    f"statistic {statistic.role!r} has two units {units[statistic.role]!r} and {statistic.unit!r}"
                )
        if target.rescales:
            assert observed is not None and index is not None
            candidates += _rescaled_candidates(target, chosen, provenance, observed, index, configuration, keyring)
        else:
            assert catalog is not None
            candidates += _pattern_candidates(target, chosen, provenance, catalog, configuration, keyring)

    dataset_attributes = {"rainfall_units": _PATTERN_RAIN_UNIT if observed is None else observed.rain_unit}
    if water_level_unit is not None:
        dataset_attributes["water_level_units"] = water_level_unit
    first = candidates[0].preflight
    assert first is not None
    return RunInputs(
        (),
        _policy(_select(first.decisions, configuration, "acceptance_policy")),
        units,
        return_level=tuple(candidates),
        diagnostic_record=configuration.diagnostic_record,
        dataset_attributes=dataset_attributes,
    )
