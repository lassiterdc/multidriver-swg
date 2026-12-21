"""One name-to-body table for the run's rules, and the context a body is handed.

A rule's body is the part a compute system plans; everything around it — the identity the artifact
records, the recording scope, the entry file, the identity file — is the same for every rule and belongs to
the runner (DR-10). This module is the seam: `RULE_BODIES` is the one place a rule name resolves to the body
that implements it, `body_for` answers a name or the stub, and `RuleContext` is the value a body receives.

The table holds the licence row, whose body writes the stub outputs and then the licence document the run's
stop reads, the attribution row, the fit row, whose body fits the run's member statistics and writes
`exceedance_fits.json`, the two event rows, whose bodies compose `per_source_event_sets.json` and `event_set.json`
from the run's event definitions, the candidate-fitting row, whose body fits every candidate to every statistic of the event
set and writes `candidate_marginals.json`, and the acceptance row, whose body accepts one fit per modelled statistic
of the run's selection and writes `accepted_marginals.json`, `copula_input.json` and `lag_supports.json`. Every other row falls back to
`STUB_BODY` — except a row the GRAPH marks as a checkpoint, whose body writes its stub document too, because the
reader it names is handed the file that body leaves. That rule is derived from the row rather than listed here, so a
second checkpoint needs no second entry. A compute system's later plan replaces a stub by adding one entry here, and
no other module changes. `RuleBody.implementation` is the name the rule's identity records, which is why the stub's is
the literal `stub` and the licence's is too: a run of the graph says of every artifact that no compute system
produced it.

A body receives PATHS, not the engine's objects: `inputs` and `outputs` are the paths the engine handed the
rule, in the order it declared them, and `identity` is what the runner will persist beside those outputs.
A body writes its outputs and no record of its own; the runner writes the entry file and the identity after
the body returns, so a body that raises leaves neither.

A body that DRAWS returns the `SeedOrigin` `seeded_generator` handed it, and the runner persists it beside
the identity it also writes; every other body returns `None`, which is the record saying it drew nothing.
The return value is the one channel a body has for the origin, because the runner owns the write: a body
never calls `persist_identity` itself.

Not established: that a row's body does what the row's name says, or that a table entry's
`implementation` is a name any reader recognises. The table states which code runs for a name; what that
code computes is the owning system's plan.
"""

from __future__ import annotations

import functools
import json
import math
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import pandas as pd
import xarray as xr

import multidriver_swg
from multidriver_swg.boundary_condition_output.container import NetCDF4Container
from multidriver_swg.boundary_condition_output.label_tables import load_label_contracts
from multidriver_swg.boundary_condition_output.writer import GateInputs, Publication, write_file
from multidriver_swg.combined_event_identification.configuration import (
    RAIN,
    SURGE,
    EventDefinitionConfiguration,
    VariableDefinition,
)
from multidriver_swg.combined_event_identification.event_set import write_event_set
from multidriver_swg.combined_event_identification.independence import Event
from multidriver_swg.combined_event_identification.rules import compose_event_set, compose_per_source_event_sets
from multidriver_swg.combined_event_identification.source_documents import (
    read_observed_record_merged,
    read_per_source_event_sets,
    read_pre_selection,
    write_per_source_event_sets,
)
from multidriver_swg.combined_event_identification.statistics import TRAILING_MEAN, StatisticKey
from multidriver_swg.dispatch import function_for, side_for
from multidriver_swg.event_frequency_assessment import artifact, intervals, labelling, pre_refactor
from multidriver_swg.event_frequency_assessment.checkpoint import read_event_definitions
from multidriver_swg.event_frequency_assessment.fit import FAMILIES, FittedStatistic, fit_identifier, fit_statistic
from multidriver_swg.event_frequency_assessment.generated import GeneratedEvent, assigned_events
from multidriver_swg.event_frequency_assessment.sample import (
    AnnualMaximaSample,
    PeaksOverThresholdSample,
    annual_maxima_sample,
    peaks_over_threshold_sample,
)
from multidriver_swg.event_occurrence_modelling.occurrence_record import read_occurrence_record
from multidriver_swg.event_occurrence_modelling.record_years import CALENDAR_COLUMNS, FIRST_DAY, LAST_DAY, record_years
from multidriver_swg.marginal_distribution_fitting.acceptance import run_acceptance
from multidriver_swg.marginal_distribution_fitting.candidate_fitting import fit_candidates, write_candidate_record
from multidriver_swg.method_attribution.resolution import attribute_run
from multidriver_swg.pairs import CURRENT, PRE_REFACTOR, registered_pairs
from multidriver_swg.run_configuration.main_configuration import (
    ComputeSystemTables,
    EventFrequencyAssessmentConfiguration,
)
from multidriver_swg.run_configuration.provenance import ImplementationIdentity
from multidriver_swg.run_configuration.seed_propagation import SeedKeyring, SeedOrigin, seed_keyring
from multidriver_swg.run_configuration.selection_artifact import load_selection
from multidriver_swg.workflow.graph import ENTRY_FILE, GraphLookupError, rule_named
from multidriver_swg.workflow.run_start import RUN_START_FILE, RunStart, read_run_start
from multidriver_swg.workflow.selection_summary import write_selection_summary
from multidriver_swg.workflow.stubs import write_checkpoint_stub, write_stub_outputs

LICENCE_RULE = "observed_record_licence"
ATTRIBUTION_RULE = "method_attribution"
FIT_RULE = "event_frequency_fit"
PER_SOURCE_RULE = "per_source_event_selection"
COMBINED_EVENT_RULE = "combined_event_identification"
CANDIDATE_FITTING_RULE = "marginal_distribution_fitting"
ACCEPTANCE_RULE = "marginal_acceptance"
LABELLING_RULE = "event_frequency_labelling"
SELECTION_SUMMARY_RULE = "selection_summary"


@dataclass(frozen=True)
class RuleContext:
    """What a rule's body is given: the rule, its owner, the paths it reads and writes, the identity it will record, and the row's display outcomes.

    `rule_name` is also the directory the row's artifacts live under; `system` is the owning system the
    row states; `inputs` and `outputs` are the paths the engine handed the rule; `identity` is the
    implementation the runner built for it, so a body that needs to name its own producer does not derive
    one a second way; `display` maps each decision the row's display inputs name to its procedure outcome,
    empty when the row declares no display input.
    """

    rule_name: str
    system: str
    inputs: tuple[Path, ...]
    outputs: tuple[Path, ...]
    identity: ImplementationIdentity
    display: Mapping[str, str] = field(default_factory=dict)


@dataclass(frozen=True)
class RuleBody:
    """One rule's implementation: the name its identity records, and the callable that runs it.

    `run` returns the `SeedOrigin` the body drew from, or `None` for a body that draws nothing. The value
    travels back to the runner rather than to `persist_identity`, because the runner owns the identity file
    (DR-10): a body states what it drew, and the one writer records it.
    """

    implementation: str
    run: Callable[[RuleContext], SeedOrigin | None]


def checkpoint_body(context: RuleContext) -> None:
    """Write a checkpoint row's outputs empty and then its stub document over the first of them.

    The document is what the run's stop reads, so this body is the one exception to "a stub writes nothing
    but its declared outputs": it writes a real document, and the mapping it reads is `STUB_REQUIRED_ENTRIES`,
    keyed by this row's own name. Every checkpoint row gets it, because a row is a checkpoint exactly when it
    names a reader (the graph's own field), and a reader handed an empty file could not decide anything.
    """
    write_stub_outputs(context)
    write_checkpoint_stub(context.rule_name, context.outputs[0])


STUB_BODY = RuleBody("stub", write_stub_outputs)

#: The body a row runs when its own field says it is a checkpoint, whatever the table below holds for it.
CHECKPOINT_BODY = RuleBody("stub", checkpoint_body)


class FitRowError(ValueError):
    """A run the fit row cannot fit, with the statistic, the table or the record it names in its message."""


def event_frequency_fit_body(context: RuleContext) -> SeedOrigin | None:
    """Fit every member statistic the run's `[event_frequency_assessment]` table declares, and write `exceedance_fits.json`.

    The body reads three things and nothing else: the assembled record its one input is, the run-start record the
    engine's working directory holds, and the run's seed. The run-start record carries the compute-system tables the
    run was prepared with, so the fit reads the table, the year settings and the variables' event definitions the run
    started with and never re-parses a configuration file. `RuleContext` carries no configuration, and the run's
    directory is the directory above the row's own, which the declared output's path states, so no field is added to
    the context and no gate is re-run by the body.

    A run prepared without the table fits no return period and writes the artifact with no fit: the record's bytes
    are still named, because the artifact states the record it was made from. A run with the table fits each member
    statistic at each configured duration by each configured method, under the table's year rule, estimator and
    interval method, and every fit draws its bootstrap from the stream the run's seed keys on that fit's identifier.
    Returns the seed origin those streams were built from.
    """
    (record_path,) = context.inputs
    (output,) = context.outputs
    run = read_run_start(output.parent.parent / RUN_START_FILE)
    tables = run.compute_system_tables
    table = tables.event_frequency_assessment
    keyring = seed_keyring(run.seed, context.rule_name, {})
    record = artifact.record_id(record_path)
    if table is None:
        # No table, no member: the writer still names the interval method, which no entry carries, so the default stands.
        artifact.write(
            output, record=record, interval_method=EventFrequencyAssessmentConfiguration.interval_method, fits=()
        )
        return None
    fits = _fit_members(table, tables, record_path, record, keyring)
    artifact.write(output, record=record, interval_method=table.interval_method, fits=fits)
    return keyring.origin() if fits else None


def _fit_members(
    table: EventFrequencyAssessmentConfiguration,
    tables: ComputeSystemTables,
    record_path: Path,
    record: str,
    keyring: SeedKeyring,
) -> list[FittedStatistic]:
    """The fit of every member statistic, duration and method of `table`, in the table's order."""
    members = [statistic for statistic, flagged in table.members.items() if flagged]
    if not members:
        return []
    for statistic in members:
        if statistic not in artifact.VARIABLES:
            raise FitRowError(
                f"member {statistic!r} is not one of {', '.join(repr(name) for name in artifact.VARIABLES)}: the fit row "
                "fits the multi-duration statistic of a modelled variable, and a member names that variable"
            )
    if tables.combined_event_identification is None:
        raise FitRowError(
            "the run was prepared without a [combined_event_identification] table: a fit sample is thinned at its "
            "variable's separation and censored at its inactive level, and both are read from that table"
        )
    definitions = read_event_definitions(tables)
    assert definitions is not None
    occurrence = tables.event_occurrence_modelling
    calendar = pd.DataFrame(
        True,
        index=pd.DatetimeIndex(artifact.covered_day_calendar(record_path)),
        columns=list(CALENDAR_COLUMNS),
    )
    years = record_years(calendar, occurrence.year_start, occurrence.missing_day_limit)
    candidates = artifact.assembled_candidates(record_path, variables=members)
    fitted: list[FittedStatistic] = []
    claimed: dict[StatisticKey, str] = {}
    variables = {RAIN: definitions.rain, SURGE: definitions.surge}
    for statistic in members:
        group = candidates[statistic]
        for duration, methods in table.methods[statistic].items():
            key = StatisticKey(TRAILING_MEAN, duration)
            if key in claimed:
                raise FitRowError(
                    f"members {claimed[key]!r} and {statistic!r} both fit {key}: the artifact keys a fit by its statistic "
                    "alone, so two variables cannot be fitted at one duration in one run"
                )
            claimed[key] = statistic
            values = _kept_values(group, key, years)
            for method in methods:
                fitted.append(
                    _fit(
                        table,
                        record=record,
                        keyring=keyring,
                        key=key,
                        method=method,
                        sample=_sample(
                            table, statistic, duration, method, values, years, group.floor, variables[statistic]
                        ),
                    )
                )
    return fitted


def _kept_values(group: artifact.AssembledCandidates, key: StatisticKey, years: pd.DataFrame) -> dict[Event, float]:
    """The value of `key` at each candidate of `group` that starts in a kept record year.

    A candidate in a year the record does not keep is no observation of an exposure the fit counts, so it is left out
    here, once, rather than refused by the sample.
    """
    starts = years[FIRST_DAY]
    stops = years[LAST_DAY] + pd.Timedelta(days=1)
    values: dict[Event, float] = {}
    for candidate in group.events:
        index = int(starts.searchsorted(candidate.start, side="right")) - 1
        if index < 0 or candidate.start >= stops.iloc[index]:
            continue
        stated = candidate.statistics.get(str(key))
        if stated is None:
            raise FitRowError(
                f"candidate {candidate.event_id!r} of the {group.variable} candidates states no {str(key)!r}: the fit "
                "reads that statistic of every candidate"
            )
        values[candidate.event] = stated
    return values


def _sample(
    table: EventFrequencyAssessmentConfiguration,
    statistic: str,
    duration: str,
    method: str,
    values: Mapping[Event, float],
    years: pd.DataFrame,
    floor: float | None,
    definition: VariableDefinition,
) -> AnnualMaximaSample | PeaksOverThresholdSample:
    """The sample `method` fits at `duration`: each year's largest candidate, or the exceedances over the threshold."""
    if method == "annual_maxima":
        return annual_maxima_sample(
            values=values, definition=definition, duration=duration, record_years_frame=years, floor=floor
        )
    return peaks_over_threshold_sample(
        values=values,
        definition=definition,
        duration=duration,
        record_years_frame=years,
        threshold=table.pot_thresholds[statistic][duration],
    )


def _fit(
    table: EventFrequencyAssessmentConfiguration,
    *,
    record: str,
    keyring: SeedKeyring,
    key: StatisticKey,
    method: str,
    sample: AnnualMaximaSample | PeaksOverThresholdSample,
) -> FittedStatistic:
    """One method's fit of `key`, bootstrapped from the stream the seed keys on the fit's own identifier."""
    families = FAMILIES[method] if table.families is None else table.families.get(method, FAMILIES[method])
    if len(families) != 1:
        raise FitRowError(
            f"the configuration names the families {', '.join(repr(name) for name in families)} for {method!r}: the "
            "artifact states one family per statistic and method, so exactly one candidate family is fitted"
        )
    (family,) = families
    year_rule = table.am_year_rule if method == "annual_maxima" else None
    identifier = fit_identifier(
        record_id=record,
        key=key,
        method=method,
        family=family,
        year_rule=year_rule,
        estimator=table.estimator,
        interval_method=table.interval_method,
    )
    return fit_statistic(
        sample,
        record_id=record,
        key=key,
        method=method,
        family=family,
        year_rule=table.am_year_rule,
        estimator=table.estimator,
        interval_method=table.interval_method,
        replicates=table.bootstrap_replicates,
        min_valid_share=table.min_valid_replicate_share,
        plotting_convention=table.plotting_convention,
        generator=keyring.object_generator(identifier),
    )


def candidate_fitting_body(context: RuleContext) -> SeedOrigin | None:
    """Fit every candidate of the grid to every statistic of the event set, and write `candidate_marginals.json`.

    The body reads the event set its one input is, the run-start record the engine's working directory holds, and the
    run's seed, and no selection: the table is the `[marginal_distribution_fitting]` table the run was prepared with and
    the sides are the run-start record's side selection. Each candidate's replicates are drawn from the stream the run's
    seed keys on that candidate's fit identifier. Returns the seed origin those streams were built from, or `None` when
    no candidate was calibrated by a draw (an empty event set, or the legacy screen).
    """
    (event_set,) = context.inputs
    (output,) = context.outputs
    run = read_run_start(output.parent.parent / RUN_START_FILE)
    keyring = seed_keyring(run.seed, context.rule_name, {})
    document = fit_candidates(
        event_set, run.compute_system_tables.marginal_distribution_fitting, run.side_selection, keyring
    )
    write_candidate_record(output, document)
    return keyring.origin() if keyring.origin().extensions else None


def marginal_acceptance_body(context: RuleContext) -> None:
    """Accept one fit per modelled statistic of the run's selection, and write `accepted_marginals.json`, `copula_input.json` and `lag_supports.json`.

    The body reads the candidate fit record and the event set it declares as inputs, the run-start record the engine's
    working directory holds, and through it the run's recorded selection and side selection. It draws no random number,
    so it returns no seed origin. A run whose selection leaves a modelled statistic without exactly one passing fit, or
    names a lag support it cannot write, is refused naming every gap, and no output is written.
    """
    candidate_record, event_set = context.inputs
    accepted, copula_input, lag_supports = context.outputs
    run = read_run_start(accepted.parent.parent / RUN_START_FILE)
    run_acceptance(candidate_record, event_set, run.selection, run.side_selection, accepted, copula_input, lag_supports)


def _event_definitions(run: RunStart) -> EventDefinitionConfiguration:
    """Return the run's event definitions, refusing a run-start record that carries no event-definition table."""
    configuration = read_event_definitions(run.compute_system_tables)
    if configuration is None:
        raise ValueError(
            "the run-start record carries no [combined_event_identification] table: the event rules read the run's "
            "event definitions from it"
        )
    return configuration


def per_source_event_selection_body(context: RuleContext) -> None:
    """Compose `per_source_event_sets.json` from the run's pre-selection document and event definitions.

    The body reads the pre-selection document its one input is and the run-start record the engine's working
    directory holds. The composition takes every input as an argument and writes no file itself.
    """
    (pre_selection_path,) = context.inputs
    (output,) = context.outputs
    run = read_run_start(output.parent.parent / RUN_START_FILE)
    definitions = _event_definitions(run)
    document = compose_per_source_event_sets(read_pre_selection(pre_selection_path), definitions, run.side_selection)
    write_per_source_event_sets(output, document)


def combined_event_identification_body(context: RuleContext) -> None:
    """Compose `event_set.json` from the observed record's merged fields, the fits and the run's selection.

    The body reads the observed record, fits and per-source event sets its three inputs are, the run-start record the
    engine's working directory holds, and the selection document the record names when it names one. The per-source
    document supplies the measures of a variable selected per-source. The assembled composition refuses fits made on
    another record before any selection runs and writes no file itself.
    """
    observed_record_path, fits_path, per_source_path = context.inputs
    (output,) = context.outputs
    run = read_run_start(output.parent.parent / RUN_START_FILE)
    definitions = _event_definitions(run)
    selection = None if run.selection is None else load_selection(run.selection)
    document = compose_event_set(
        read_observed_record_merged(observed_record_path),
        artifact.record_id(observed_record_path),
        definitions,
        run.side_selection,
        artifact.read(fits_path),
        selection,
        read_per_source_event_sets(per_source_path),
    )
    write_event_set(output, document)


class LabellingRowError(ValueError):
    """A labelling-row input or label table the row refuses, naming the file or field at fault."""


@dataclass(frozen=True)
class _ObservedEvent:
    """One observed event of `event_set.json`: its identifier and the statistic values it states."""

    identifier: str
    values: Mapping[str, float | None]


def _read_observed_events(path: Path) -> tuple[_ObservedEvent, ...]:
    """The observed events of the event set at `path`; a zero-byte file reads as no event."""
    try:
        size = path.stat().st_size
    except OSError as error:
        raise LabellingRowError(f"the event set {str(path)!r} cannot be read: {error}") from error
    if size == 0:
        return ()
    try:
        document = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as error:
        raise LabellingRowError(f"the event set {str(path)!r} cannot be read as JSON: {error}") from error
    raw = document.get("events") if isinstance(document, dict) else None
    if not isinstance(raw, list):
        raise LabellingRowError(f"the event set {str(path)!r} holds no 'events' list in field 'events'")
    events: list[_ObservedEvent] = []
    seen: set[str] = set()
    for position, item in enumerate(raw):
        if not isinstance(item, dict):
            raise LabellingRowError(f"the event set {str(path)!r} event {position} in field 'events' is not an object")
        identifier = item.get("id")
        if not isinstance(identifier, str) or not identifier:
            raise LabellingRowError(
                f"the event set {str(path)!r} event {position} states no non-empty text in field 'id'"
            )
        if identifier in seen:
            raise LabellingRowError(f"the event set {str(path)!r} repeats event {identifier!r} in field 'id'")
        seen.add(identifier)
        raw_statistics = item.get("statistics")
        if not isinstance(raw_statistics, dict):
            raise LabellingRowError(
                f"the event set {str(path)!r} event {identifier!r} holds no object in field 'statistics'"
            )
        values: dict[str, float | None] = {}
        for name, value in raw_statistics.items():
            if not isinstance(name, str) or not name:
                raise LabellingRowError(
                    f"the event set {str(path)!r} event {identifier!r} holds statistic key {name!r} in field "
                    "'statistics'"
                )
            if value is None:
                values[name] = None
            elif isinstance(value, bool) or not isinstance(value, int | float) or not math.isfinite(float(value)):
                raise LabellingRowError(
                    f"the event set {str(path)!r} event {identifier!r} statistic {name!r} in field "
                    f"'statistics.{name}' is {value!r}: it is a finite number or null"
                )
            else:
                values[name] = float(value)
        events.append(_ObservedEvent(identifier, values))
    return tuple(events)


def _synthetic_year_count(path: Path) -> int | None:
    """The occurrence record's year count at `path`, or `None` for a zero-byte file."""
    try:
        size = path.stat().st_size
    except OSError as error:
        raise LabellingRowError(f"the occurrence record {str(path)!r} cannot be read: {error}") from error
    if size == 0:
        return None
    try:
        return read_occurrence_record(path).year_count
    except (OSError, ValueError) as error:
        raise LabellingRowError(f"the occurrence record {str(path)!r} cannot be read: {error}") from error


def _write_label_file(
    path: Path,
    table_name: str,
    frame: pd.DataFrame,
    *,
    attributes: Mapping[str, str] | None = None,
) -> None:
    """Write `frame` as the table `table_name` of the NetCDF-4 file at `path`, with its root attributes."""
    contract = load_label_contracts()[table_name]
    path.parent.mkdir(parents=True, exist_ok=True)
    publication = Publication(
        xr.Dataset(attrs=dict(attributes or {})),
        {table_name: frame},
        nullable=contract.nullable_columns(),
        kind="label_tables",
        inputs=GateInputs(occurrence_record=None, route_side="current"),
    )
    write_file(publication, path, NetCDF4Container())


def check_row_or_reason(
    labels: labelling.LabelTable,
    *,
    generated: Iterable[GeneratedEvent],
    observed: Iterable[Any],
    selected: Iterable[labelling.SelectedFit],
) -> None:
    """Refuse a univariate label table in which a fitted key has neither a label row nor an `unlabelled` entry."""
    fitted = tuple(selected)
    expected: set[tuple[str, str, str]] = set()
    for event in generated:
        for fit in fitted:
            expected.add((event.identity, fit.statistic, fit.duration))
    for event in observed:
        identifier = getattr(event, "identifier", None)
        if identifier is None:
            identifier = getattr(event, "event", None)
        if not isinstance(identifier, str) or not identifier:
            raise LabellingRowError(f"observed event {event!r} states no identifier for the row-or-reason check")
        for fit in fitted:
            expected.add((identifier, fit.statistic, fit.duration))
    row_keys = {
        (str(event), str(statistic), str(duration))
        for event, statistic, duration in labels.rows.loc[:, ["event", "statistic", "duration"]].itertuples(
            index=False, name=None
        )
    }
    reason_keys = {(str(event), str(statistic), str(duration)) for event, statistic, duration, _ in labels.unlabelled}
    both = sorted(row_keys & reason_keys)
    if both:
        raise LabellingRowError(f"the univariate label table holds both a row and an unlabelled entry for {both[0]}")
    missing = sorted(expected - row_keys - reason_keys)
    if missing:
        raise LabellingRowError(
            f"the univariate label table has neither a row nor an unlabelled entry for {missing[0]}"
        )
    unexpected = sorted((row_keys | reason_keys) - expected)
    if unexpected:
        raise LabellingRowError(f"the univariate label table holds a key no event and fit states: {unexpected[0]}")


def _selected_side_function(pair: str, selection: Any, module: Any) -> Any:
    """The function the selected side of `pair` names; a replaced current-side module attribute is honoured."""
    function = function_for(pair, selection)
    registered = registered_pairs().get(pair, {}).get(CURRENT)
    name = getattr(function, "__name__", None)
    live = getattr(module, name, registered) if isinstance(name, str) else registered
    if registered is not None and live is not None and live is not registered:
        return live
    return function


def _pre_refactor_options(table: EventFrequencyAssessmentConfiguration) -> dict[str, Any]:
    """The legacy-only field values of `table`, refusing each absent field by its configuration name."""
    field_names = (
        "pre_refactor_duplicate_values_max_return",
        "pre_refactor_interval_alpha",
        "pre_refactor_bootstrap_samples",
    )
    missing = [name for name in field_names if getattr(table, name, None) is None]
    if missing:
        raise LabellingRowError(
            "field(s) "
            + ", ".join(f"'{name}'" for name in missing)
            + " are required when a run selects a pre_refactor side of a univariate pair, and are absent"
        )
    plotting = getattr(table, "plotting_convention", None)
    if plotting is None or len(plotting) != 2:
        raise LabellingRowError(
            "field 'plotting_convention' is required when a run selects a pre_refactor side of a univariate pair"
        )
    alpha, beta = plotting
    return {
        "alpha": float(alpha),
        "beta": float(beta),
        "assign_dup_vals_max_return": bool(table.pre_refactor_duplicate_values_max_return),
        "interval_alpha": float(table.pre_refactor_interval_alpha),
        "bootstrap_samples": int(table.pre_refactor_bootstrap_samples),
    }


def event_frequency_labelling_body(context: RuleContext) -> SeedOrigin | None:
    """Label the observed and generated events from the selected fits and write the label tables and target intervals.

    An inactive run (no `[event_frequency_assessment]` table, or an artifact with no fit) reads no selection, no event
    and no occurrence record, writes both label tables with zero rows and the inactive target-interval document, and
    returns `None`. An active run refuses a table without `target_return_periods` before computing, refuses a table
    missing a legacy-only field when either univariate pair's selected side is `pre_refactor`, calls the
    selection-totality check before reading any event, routes the univariate assignment and target-interval calls
    through `dispatch.function_for`, checks that every event and fitted key has either a row or an `unlabelled` entry
    on a current-side assignment run, writes the three outputs, and returns the seed origin when a pre-refactor
    replicate drew from its keyed stream (else `None`).
    """
    row = rule_named(context.rule_name)
    inputs = dict(zip(row.reads, context.inputs, strict=True))
    outputs = dict(zip(row.outputs, context.outputs, strict=True))
    univariate_path = outputs["univariate_labels.nc"]
    multivariate_path = outputs["multivariate_labels.nc"]
    intervals_path = outputs["univariate_target_intervals.json"]
    run = read_run_start(univariate_path.parent.parent / RUN_START_FILE)
    table = run.compute_system_tables.event_frequency_assessment
    fits = artifact.read(inputs["exceedance_fits.json"])
    if not labelling.row_active(table, fits):
        reason = labelling.inactive_reason(table, fits)
        assert reason is not None
        _write_label_file(
            univariate_path,
            "labels_univariate",
            labelling.empty_label_frame("labels_univariate"),
            attributes={"unlabelled": "[]"},
        )
        _write_label_file(multivariate_path, "labels_multivariate", labelling.empty_label_frame("labels_multivariate"))
        intervals.write_target_intervals(intervals_path, intervals.inactive_document(reason))
        return None
    targets = intervals.target_periods(table)
    intervals.published_forms(table)
    assignment_side = side_for(pre_refactor.PAIR_ASSIGNMENT, run.side_selection)
    interval_side = side_for(intervals.PAIR_ID, run.side_selection)
    legacy_options = _pre_refactor_options(table) if PRE_REFACTOR in (assignment_side, interval_side) else None
    alpha = None if legacy_options is None else legacy_options["alpha"]
    beta = None if legacy_options is None else legacy_options["beta"]
    assign_dup = None if legacy_options is None else legacy_options["assign_dup_vals_max_return"]
    interval_alpha = None if legacy_options is None else legacy_options["interval_alpha"]
    bootstrap_samples = None if legacy_options is None else legacy_options["bootstrap_samples"]
    methods = getattr(table, "methods", {})
    rain_durations = tuple(methods.get(RAIN, ())) if isinstance(methods, Mapping) else ()
    keyring = seed_keyring(run.seed, context.rule_name, {})
    selection_path = run.selection
    if selection_path is None:
        raise LabellingRowError(
            "field 'selection' is absent from the run-start record: an active labelling row reads the selection "
            "document's frequency table"
        )
    selection = load_selection(selection_path)
    selected = labelling.selected_fits(fits, selection)
    observed = _read_observed_events(inputs["event_set.json"])
    generated = assigned_events(inputs["synthesis_statistics.json"], inputs["synthetic_forcing.json"])
    n_synthetic_years = _synthetic_year_count(inputs["simulated_occurrence.json"])
    if generated and n_synthetic_years is None:
        raise LabellingRowError(
            f"the occurrence record {str(inputs['simulated_occurrence.json'])!r} is empty: field 'year_count' is "
            "required for a generated label row's synthetic-year count"
        )
    assignment = _selected_side_function(pre_refactor.PAIR_ASSIGNMENT, run.side_selection, labelling)
    labels = assignment(
        fits,
        selection,
        labelling.selection_document_id(selection_path),
        observed=observed,
        generated=generated,
        n_synthetic_years=n_synthetic_years,
        rain_durations=rain_durations,
        alpha=alpha,
        beta=beta,
        assign_dup_vals_max_return=assign_dup,
    )
    if assignment_side == CURRENT:
        check_row_or_reason(labels, generated=generated, observed=observed, selected=selected)
    interval_function = _selected_side_function(intervals.PAIR_ID, run.side_selection, intervals)
    interval_kwargs = {
        "generated": generated,
        "n_synthetic_years": n_synthetic_years,
        "rain_durations": rain_durations,
        "alpha": alpha,
        "beta": beta,
        "assign_dup_vals_max_return": assign_dup,
        "interval_alpha": interval_alpha,
        "bootstrap_samples": bootstrap_samples,
        "keyring": keyring,
    }
    if interval_side == PRE_REFACTOR:
        empirical = interval_function(selected, targets, **interval_kwargs)
        comparison = list(intervals.form_entries(selected, ("target_return_period",), targets))
        pair_entry: dict[str, Any] = {
            "pair": intervals.PAIR_ID,
            "side": PRE_REFACTOR,
            "result": empirical,
            "comparison": comparison,
        }
    else:
        pair_entry = {
            "pair": intervals.PAIR_ID,
            "side": CURRENT,
            "result": list(interval_function(selected, targets, **interval_kwargs)),
        }
    target_document = intervals.active_document(selected, table, pair=pair_entry)
    _write_label_file(
        univariate_path,
        "labels_univariate",
        labels.rows,
        attributes={"unlabelled": labels.unlabelled_json()},
    )
    _write_label_file(multivariate_path, "labels_multivariate", labelling.empty_label_frame("labels_multivariate"))
    intervals.write_target_intervals(intervals_path, target_document)
    origin = keyring.origin()
    return origin if origin.extensions else None


def selection_summary_body(context: RuleContext) -> None:
    """Write `selection_summary.html`: each choice in force of the run, with the note its author wrote when the note matches.

    The body reads the run-start record the engine's working directory holds, the main configuration it names and, when the
    record names a selection document, that document, which the row takes as its one input. It draws no random number.
    """
    (output,) = context.outputs
    write_selection_summary(output, read_run_start(output.parent.parent / RUN_START_FILE))


#: The rules whose body is not the stub. The licence row writes its document, and the attribution row renders
#: the run's citation record and section; a compute system's plan adds its own when it replaces its stub, and
#: `body_for` needs no edit for that. The attribution body is given the toolkit's own version here because the
#: subpackage it lives in may not import the package root, and this file may.
RULE_BODIES: dict[str, RuleBody] = {
    LICENCE_RULE: CHECKPOINT_BODY,
    ATTRIBUTION_RULE: RuleBody(
        "use-resolution",
        functools.partial(attribute_run, entry_file=ENTRY_FILE, toolkit_version=multidriver_swg.__version__),
    ),
    FIT_RULE: RuleBody("exceedance-fit", event_frequency_fit_body),
    PER_SOURCE_RULE: RuleBody("event-rules", per_source_event_selection_body),
    COMBINED_EVENT_RULE: RuleBody("event-rules", combined_event_identification_body),
    CANDIDATE_FITTING_RULE: RuleBody("marginal-fitting", candidate_fitting_body),
    ACCEPTANCE_RULE: RuleBody("marginal-fitting", marginal_acceptance_body),
    LABELLING_RULE: RuleBody("labelling", event_frequency_labelling_body),
    SELECTION_SUMMARY_RULE: RuleBody("selection-summary", selection_summary_body),
}


def body_for(rule_name: str) -> RuleBody:
    """Return the body `rule_name` runs: the table's entry, the checkpoint body, or the stub.

    The table answers first, so a compute system that registers a body keeps it. A name the table does not
    hold is then asked of the graph, because whether a row writes a checkpoint document is the ROW's own
    fact — a row is a checkpoint exactly when it names a reader — and a second list of checkpoint names here
    would be a restatement that could disagree with the table.

    A miss is not a refusal: a name no row carries runs the stub, which is the one behaviour that keeps the
    graph whole — and `rule_named` in the graph module is what refuses a name no row carries.
    """
    body = RULE_BODIES.get(rule_name)
    if body is not None:
        return body
    try:
        row = rule_named(rule_name)
    except GraphLookupError:
        return STUB_BODY
    return CHECKPOINT_BODY if row.checkpoint else STUB_BODY
