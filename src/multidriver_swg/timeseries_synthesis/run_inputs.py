"""Build the synthesis `RunInputs` from the published files and the run's settings."""

from __future__ import annotations

import hashlib
import itertools
import math
from collections.abc import Mapping
from pathlib import Path
from typing import Any

import pandas

from multidriver_swg.combined_event_identification.configuration import RAIN as STAT_RAIN
from multidriver_swg.combined_event_identification.configuration import SURGE as STAT_SURGE
from multidriver_swg.combined_event_identification.event_set import EventSetDocument, read_event_set
from multidriver_swg.combined_event_identification.independence import Event
from multidriver_swg.combined_event_identification.source_documents import read_observed_record_merged
from multidriver_swg.combined_event_identification.statistics import (
    PEAK,
    TRAILING_MEAN,
    WINDOW_DEPTH,
    WINDOW_MEAN,
    StatisticKey,
    event_statistics,
    parse_published_statistic,
    statistic_unit,
)
from multidriver_swg.event_occurrence_modelling.candidate_supply import CandidatePool
from multidriver_swg.event_occurrence_modelling.slot_files import read_candidate_pools, read_slot_table
from multidriver_swg.observed_record_assembly.observed_tide import read_observed_tide
from multidriver_swg.run_configuration.main_configuration import TimeseriesSynthesisConfiguration
from multidriver_swg.run_configuration.seed_propagation import SeedKeyring
from multidriver_swg.timeseries_synthesis import donors, forms, tide, timing
from multidriver_swg.timeseries_synthesis.admission import (
    PreflightInputs,
    SynthesisInput,
    system_contributions,
)
from multidriver_swg.timeseries_synthesis.decisions import DECISIONS, DecisionRegistry, RouteSelection
from multidriver_swg.timeseries_synthesis.donor_attempt import (
    DonorSelections,
    ObservedDonors,
    donor_attempt,
    donor_slice,
    driver_rescale,
    lag_unit_of,
)
from multidriver_swg.timeseries_synthesis.gate import NTR, RAIN, GateInput, StatisticTarget
from multidriver_swg.timeseries_synthesis.lag_supports import LagSupports, read_lag_supports
from multidriver_swg.timeseries_synthesis.orchestrator import (
    Candidate,
    PreflightGroup,
    RunInputs,
    StochasticType,
)
from multidriver_swg.timeseries_synthesis.rain import (
    RAIN_COLUMN,
    RainRoles,
    rainfall_decision,
)

__all__ = ["RunInputsError", "build_run_inputs", "donor_selections", "observed_donors"]

_HOUR = pandas.Timedelta(hours=1)
_LEGACY_ROUTE = tide.LEGACY_RECENT_YEARS
_LEGACY_FORM, _STOCHASTIC_ARM, _LEGACY_ARM = forms.LEGACY_COMPONENTS, "stochastic", "legacy"
_SINGLE = "single_multiplier"
_MULTIPLIER = "multiplier_time_stretch"


class RunInputsError(ValueError):
    """Published files or settings that cannot make a synthesis run."""


def _supplied(configuration: TimeseriesSynthesisConfiguration, name: str) -> tuple[str | None, Mapping[str, object]]:
    if name == timing.LAG_SUPPLY_DECISION:
        methods = configuration.lag_supply_methods
        return (None, {}) if methods is None else ("ordered_lag_methods", {"methods": methods})
    for entry in configuration.decisions:
        if entry.decision == name:
            return entry.route, dict(entry.parameters)
    return None, {}


def _registry_for(decision) -> DecisionRegistry:
    registry = DecisionRegistry()
    for registered in DECISIONS.decisions():
        if registered.name != decision.name:
            registry.register(registered)
    registry.register(decision)
    return registry


def _select(registry: DecisionRegistry, configuration: TimeseriesSynthesisConfiguration, name: str) -> RouteSelection:
    route, parameters = _supplied(configuration, name)
    return registry.select(name, route, parameters)


def _parse(stats: tuple[str, ...], event_type: str) -> list[tuple[str, str, Any]]:
    return [(name, *parse_published_statistic(name, event_type)) for name in stats]


def _roles_and_single(event_type: str, rain_stats: list[tuple[str, str, Any]], route: str) -> tuple[RainRoles, str]:
    if len(rain_stats) == 0:
        raise RunInputsError(f"event type {event_type!r} models no rain statistic")
    if route == _SINGLE:
        if len(rain_stats) != 1:
            raise RunInputsError(
                f"event type {event_type!r} models rain statistics {[s[0] for s in rain_stats]} under {route!r}: "
                f"{_SINGLE!r} takes one statistic"
            )
        name, _, key = rain_stats[0]
        if key.name == WINDOW_MEAN:
            depth, intensity = f"{name}__depth", name
        elif key.name == WINDOW_DEPTH:
            depth, intensity = name, f"{name}__intensity"
        else:
            depth, intensity = f"{name}__depth", name
        hours = key.duration / _HOUR if key.duration is not None else 1.0
        return RainRoles(depth, intensity, float(hours)), name
    if len(rain_stats) != 2:
        raise RunInputsError(
            f"event type {event_type!r} models rain statistics {[s[0] for s in rain_stats]} under {route!r}: "
            f"it needs one window depth and one window mean"
        )
    depths = [item for item in rain_stats if item[2].name == WINDOW_DEPTH]
    means = [item for item in rain_stats if item[2].name == WINDOW_MEAN]
    if len(depths) != 1 or len(means) != 1:
        raise RunInputsError(
            f"event type {event_type!r} models rain statistics {[s[0] for s in rain_stats]} under {route!r}: "
            f"it needs one window depth and one window mean"
        )
    mean_key = means[0][2]
    if mean_key.duration is None:
        raise RunInputsError(f"event type {event_type!r} rain mean {means[0][0]!r} states no duration")
    roles = RainRoles(depths[0][0], means[0][0], float(mean_key.duration / _HOUR))
    return roles, roles.depth


def _published_value(event, driver: str, key) -> float | None:
    name = key.segment if event.event_class == driver and event.event_class != "combined" else f"{driver}_{key.segment}"
    raw = event.statistics.get(name)
    if raw is None or not math.isfinite(float(raw)):
        return None
    return float(raw)


def _table_rows(
    event_set: EventSetDocument, donor_index, event_type: str, parsed: list[tuple[str, str, Any]]
) -> dict[str, pandas.DataFrame]:
    by_id = {event.identifier: event for event in event_set.events}
    roles = {event_id: tuple(event_roles) for event_id, event_roles in donor_index.events.items()}
    values = {}
    for event_id, role_set in roles.items():
        event = by_id.get(event_id)
        if event is None:
            continue
        row = {}
        for name, driver, key in parsed:
            value = _published_value(event, driver, key)
            if value is None:
                row = {}
                break
            row[name] = value
        if row:
            values[event_id] = (role_set, row)
    tables = {}
    for driver in ("rain", "ntr"):
        want = STAT_RAIN if driver == "rain" else STAT_SURGE
        columns = [name for name, drv, _ in parsed if drv == want]
        rows = {event_id: row for event_id, (role_set, row) in values.items() if want in role_set}
        tables[driver] = pandas.DataFrame(
            [{name: row[name] for name in columns} for row in rows.values()],
            index=list(rows),
            columns=columns,
            dtype=float,
        )
    columns_all = [name for name, _, _ in parsed]
    rows = {event_id: row for event_id, (role_set, row) in values.items() if set(role_set) >= {"rain", "surge"}}
    tables["both"] = pandas.DataFrame(
        [{name: row[name] for name in columns_all} for row in rows.values()],
        index=list(rows),
        columns=columns_all,
        dtype=float,
    )
    return tables


def _recompute(name: str, event_type: str, driver: str, key, form: str):
    variable = "rainfall" if driver == STAT_RAIN else ("raw_ntr" if form == _LEGACY_FORM else "separated_ntr")
    stat_variable = STAT_RAIN if driver == STAT_RAIN else STAT_SURGE

    def recompute(frame: pandas.DataFrame) -> float:
        """The statistic of the delivered series: the event ends one step after its last value, and no rain falls outside."""
        series = frame[variable].astype(float)
        index = series.index
        if isinstance(index, pandas.TimedeltaIndex):
            index = pandas.Timestamp("2000-01-01") + index
        base = pandas.Series(series.to_numpy(dtype=float), index=index)
        if len(base) < 2:
            return math.nan
        step = (base.index[1:] - base.index[:-1]).min()
        span = Event(base.index[0], base.index[-1] + step)
        if driver == STAT_RAIN and key.duration is not None:
            # Dry steps on both sides, so every window that reaches beyond the storm is a full one.
            dry = max(key.duration // step - 1, 0)
            before = pandas.date_range(end=base.index[0] - step, periods=dry, freq=step)
            after = pandas.date_range(start=span.end, periods=dry, freq=step)
            base = pandas.concat([pandas.Series(0.0, index=before), base, pandas.Series(0.0, index=after)])
        durations = [key.duration] if key.duration is not None else []
        stats = event_statistics(base, [span], durations, variable=stat_variable, aggregation="mean")
        value = stats.value(span.start, key)
        return math.nan if value is None else float(value)

    return recompute


def _lag_sequence(
    selections: Mapping[str, RouteSelection], supports: LagSupports | None, generator
) -> timing.LagSequence:
    measurement = selections[timing.LAG_MEASUREMENT_DECISION]
    label = timing.peak_definition_label(measurement.entry.name, measurement.parameters.get("window_hours"))
    truncation = selections[timing.LAG_TRUNCATION_DECISION].entry.name
    return timing.LagSequence(
        tuple(selections[timing.LAG_SUPPLY_DECISION].parameters["methods"]),
        label,
        truncation,
        supports=supports,
        generator=generator,
    )


def _policy(selection: RouteSelection):
    return selection.entry.function(selection.parameters)


def _declared_statistics(configuration: TimeseriesSynthesisConfiguration, event_type: str) -> None:
    for name in ("vertical_datum", "tidal_epoch"):
        value = getattr(configuration, name)
        if not isinstance(value, str) or not value.strip():
            raise RunInputsError(
                f"the timeseries_synthesis row reads field {name!r}, and its table leaves it absent or blank"
            )


def observed_donors(inputs: Mapping[str, str | Path]) -> ObservedDonors:
    """The observed series and event spans donor units read, from the record, the predicted tide and the event set."""
    record = read_observed_record_merged(inputs["observed_record.json"])
    tide_document = read_observed_tide(inputs["observed_tide.json"])
    spans = {}
    for event in read_event_set(inputs["event_set.json"]).events:
        if event.start is None or event.end is None:
            continue
        spans[event.identifier] = (pandas.Timestamp(event.start), pandas.Timestamp(event.end))
    return ObservedDonors(
        rain=record.rain_series.to_series().rename(RAIN_COLUMN),
        residual=record.surge_series.to_series().rename("surge_ft"),
        tide=tide_document.to_series().rename("tide_ft"),
        spans=spans,
        rain_unit=record.rain_series.unit,
        water_level_unit=record.surge_series.unit,
    )


def donor_selections(
    selections: Mapping[str, RouteSelection],
    roles: RainRoles,
    observed: ObservedDonors,
    supports: LagSupports | None,
    keyring: SeedKeyring,
    *,
    label: str,
    lag_key: str,
) -> DonorSelections:
    """What one simulated event's donor units are composed with; `label` keys its own lag and tide streams."""
    tide_selection = selections["tide"]
    return DonorSelections(
        rainfall=selections["rainfall"],
        rain_roles=roles,
        ntr=selections["ntr"],
        lag_sequence=_lag_sequence(selections, supports, keyring.object_generator(f"lag:{label}")),
        tide_route=tide.TideRoute(
            tide_selection.entry.name,
            tide.TideRecord(observed.tide),
            tide_selection.parameters,
            keyring.object_generator(f"tide:{label}"),
        ),
        window=selections["window"],
        policy=_policy(selections["acceptance_policy"]),
        scenario=None,
        reference_time=None,
        lag_key=lag_key,
    )


def _is_surge_peak(key: StatisticKey, step: pandas.Timedelta) -> bool:
    """Whether a surge statistic is the peak: `peak`, or a mean over exactly one step of the surge record."""
    if key.name in (TRAILING_MEAN, WINDOW_MEAN):
        return key.duration == step
    return key.name == PEAK and key.duration is None


def build_run_inputs(
    inputs: Mapping[str, str | Path],
    configuration: TimeseriesSynthesisConfiguration,
    keyring: SeedKeyring,
    *,
    lag_supports: LagSupports | None = None,
) -> RunInputs:
    """Make the synthesis `RunInputs` from the published files and the run's settings."""
    required = (
        "joint_model.json",
        "event_slots.json",
        "candidate_pools.json",
        "observed_record.json",
        "observed_tide.json",
        "observed_donor_index.json",
        "event_set.json",
    )
    missing = [name for name in required if name not in inputs]
    if missing:
        raise RunInputsError(f"build_run_inputs lacks the published files {missing}")
    _declared_statistics(configuration, "")
    observed = observed_donors(inputs)
    event_set = read_event_set(inputs["event_set.json"])
    event_set_digest = hashlib.sha256(Path(inputs["event_set.json"]).read_bytes()).hexdigest()
    donor_index = donors.read_observed_donor_index(inputs["observed_donor_index.json"])
    pools = read_candidate_pools(inputs["candidate_pools.json"])
    slots = read_slot_table(inputs["event_slots.json"])
    if lag_supports is None and "lag_supports.json" in inputs:
        methods = configuration.lag_supply_methods
        truncation_route = next(
            (entry.route for entry in configuration.decisions if entry.decision == timing.LAG_TRUNCATION_DECISION), ""
        )
        if methods is not None:
            want_sample, want_fit = timing.reached_support_kinds(methods, truncation_route)
            if want_sample or want_fit:
                lag_supports = read_lag_supports(inputs["lag_supports.json"], sample=want_sample, fit=want_fit)

    surge_step = observed.residual.index[1] - observed.residual.index[0]
    units: dict[str, str] = {}
    types: list[StochasticType] = []
    form = arm = None
    for event_type, pool in pools.items():
        if not isinstance(pool, CandidatePool):
            raise RunInputsError(f"candidate_pools entry {event_type!r} is not a CandidatePool")
        stats = tuple(str(column) for column in pool.vectors.columns)
        parsed = _parse(stats, event_type)
        rainfall_route, _ = _supplied(configuration, "rainfall")
        if rainfall_route is None:
            raise RunInputsError(f"event type {event_type!r} needs the run's rainfall selection")
        rain_stats = [item for item in parsed if item[1] == STAT_RAIN]
        surge_stats = [item for item in parsed if item[1] == STAT_SURGE]
        if len(surge_stats) != 1 or not _is_surge_peak(surge_stats[0][2], surge_step):
            raise RunInputsError(
                f"event type {event_type!r} models surge statistics {[item[0] for item in surge_stats]}: it is "
                f"refused unless its only surge statistic is the peak, 'peak' or a mean over one step of the surge "
                f"record, {surge_step}"
            )
        roles, single_role = _roles_and_single(event_type, rain_stats, rainfall_route)
        decision = rainfall_decision(roles, single_role)
        registry = _registry_for(decision)
        selections = {
            name: _select(registry, configuration, name)
            for name in (
                "donor",
                "rainfall",
                "ntr",
                timing.LAG_SUPPLY_DECISION,
                timing.LAG_MEASUREMENT_DECISION,
                timing.LAG_TRUNCATION_DECISION,
                "tide",
                "window",
                "acceptance_policy",
            )
        }
        tide_name = selections["tide"].entry.name
        if tide_name != _LEGACY_ROUTE:
            raise RunInputsError(
                f"a real run under the tide route {tide_name!r} composes sampled_components and is refused before any "
                "draw: it needs the separated residual and mean-sea-level series that observed-record-assembly still owes"
            )
        form, arm = _LEGACY_FORM, _LEGACY_ARM
        donor_route = selections["donor"].entry.name
        n_neighbors = int(selections["donor"].parameters["n_neighbors"])
        tables = _table_rows(event_set, donor_index, event_type, parsed)
        for name, driver, key in parsed:
            series_unit = observed.rain_unit if driver == STAT_RAIN else observed.water_level_unit
            unit = statistic_unit(key, series_unit)
            if name in units and units[name] != unit:
                raise RunInputsError(f"statistic {name!r} has two units {units[name]!r} and {unit!r}")
            units[name] = unit
        vectors = []
        candidates = []
        lag_cases: dict[str | int, timing.LagCase] = {}
        surge_name = surge_stats[0][0]
        for index, (_, row) in enumerate(pool.vectors.iterrows()):
            identity = f"{event_type}:{index}"
            ntr_target = float(row[surge_name])
            vectors.append(
                SynthesisInput(
                    identity,
                    rain_roles=tuple(item[0] for item in rain_stats),
                    ntr_peak_target=ntr_target,
                )
            )
            targets = tuple(
                StatisticTarget(
                    name,
                    RAIN if driver == STAT_RAIN else NTR,
                    float(row[name]),
                    _recompute(name, event_type, driver, key, form),
                )
                for name, driver, key in parsed
            )
            gate_input = GateInput(
                identity,
                rain_roles=tuple(item[0] for item in rain_stats),
                ntr_peak_target=ntr_target,
                statistics=targets,
            )
            composed_with = donor_selections(
                selections,
                roles,
                observed,
                lag_supports,
                keyring,
                label=f"{event_type}:{index}",
                lag_key=event_type,
            )
            target_frame = pandas.DataFrame([row[list(stats)].to_dict()], dtype=float)
            compose = lambda unit, outcomes=None, gi=gate_input, ds=composed_with: donor_attempt(  # noqa: E731
                unit, gi, ds, observed, outcomes
            )
            fields: dict[str, Any] = {
                "form": form,
                "arm": arm,
                "input": gate_input,
                "provenance_record_id": event_set.record or "",
                "provenance_record_sha256": event_set_digest,
                "compose": compose,
                "observed_event_dataset_id": event_set.record,
                "route": donor_route,
                "attributes": {
                    "vertical_datum": configuration.vertical_datum,
                    "tidal_epoch": configuration.tidal_epoch,
                    "elevation_meaning": "absolute",
                },
            }
            if donor_route == donors.LEGACY_TWO_SEARCH:
                spaces = {
                    driver: donors.DriverSpace(tables[driver], list(tables[driver].columns))
                    for driver in ("rain", "ntr")
                }
                fields["orders"] = lambda generator, target=target_frame, spaces=spaces, n=n_neighbors: (
                    donors.driver_orders(spaces, target, n, generator=generator)
                )
                fields["rescale"] = {
                    "rain": lambda donor, gi=gate_input, ds=composed_with: driver_rescale(
                        "rain", donor, gi, ds, observed
                    ),
                    "ntr": lambda donor, gi=gate_input, ds=composed_with: driver_rescale(
                        "ntr", donor, gi, ds, observed
                    ),
                }
                # The orders are drawn at run time, so every pairing of the two neighbour sets can be composed.
                neighbors = {
                    driver: donors.ranked_neighbours(space.pool, target_frame, space.columns, n_neighbors).iloc[0]
                    for driver, space in spaces.items()
                }
                units_of_slot = tuple(
                    donors.DonorUnit(rain_donor, ntr_donor)
                    for rain_donor, ntr_donor in itertools.product(neighbors["rain"], neighbors["ntr"])
                )
            else:
                units_of_slot = fields["units"] = donors.one_event_units(
                    tables["both"], target_frame, list(stats), n_neighbors
                )
            for unit in units_of_slot:
                key = f"{unit.rain}+{unit.ntr}"
                if key in lag_cases:
                    continue
                # A unit lacking a donor series is skipped before it reaches a lag.
                spans_of_unit = (observed.spans.get(str(unit.rain)), observed.spans.get(str(unit.ntr)))
                if any(
                    span is None or donor_slice(series, span) is None
                    for series, span in zip((observed.rain, observed.residual), spans_of_unit, strict=True)
                ):
                    continue
                lag_unit = lag_unit_of(unit, event_type, composed_with.lag_sequence.peak_definition, observed)
                lag_cases[key] = timing.LagCase(lag_unit, timing.LagVector())
            candidates.append(Candidate(**fields))
        preflight = PreflightInputs(form, arm, vectors=tuple(vectors))
        checks = system_contributions()
        timing.lag_contributions(checks, supports=lag_supports, cases=tuple(lag_cases.values()))
        slots_of_type = slots.loc[slots["event_type"] == event_type].reset_index(drop=True)
        types.append(
            StochasticType(
                event_type,
                pool,
                slots_of_type,
                tuple(candidates),
                preflight=PreflightGroup(preflight, registry, checks),
            )
        )
    if not types:
        raise RunInputsError("the candidate pools hold no event type, so there is nothing to synthesize")
    # Every type carries its own preflight inputs and registry; the run policy is the first type's.
    first_policy = _policy(_select(types[0].preflight.decisions, configuration, "acceptance_policy"))
    return RunInputs(
        (),
        first_policy,
        units,
        stochastic=tuple(types),
        diagnostic_record=configuration.diagnostic_record,
        dataset_attributes={"rainfall_units": observed.rain_unit, "water_level_units": observed.water_level_unit},
    )
