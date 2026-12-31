"""One name-to-body table for the run's rules, and the context a body is handed.

A rule's body is the part a compute system plans; everything around it — the identity the artifact
records, the recording scope, the entry file, the identity file — is the same for every rule and belongs to
the runner (DR-10). This module is the seam: `RULE_BODIES` is the one place a rule name resolves to the body
that implements it, `body_for` answers a name or the stub, and `RuleContext` is the value a body receives.

The table holds the pre-selection row and the licence row, whose bodies write the record's series and the pooling licence with
its rain scatter, the attribution row, the fit row, whose body fits the run's member statistics and writes
`exceedance_fits.json`, the threshold-sweep row, whose body writes `threshold_sweep.json`, the two event rows, whose
bodies compose `per_source_event_sets.json` and `event_set.json`
from the run's event definitions, the candidate-fitting row, whose body fits every candidate to every statistic of the event
set and writes `candidate_marginals.json`, the acceptance row, whose body accepts one fit per modelled statistic
of the run's selection and writes `accepted_marginals.json`, `copula_input.json` and `lag_supports.json`, and the
dependence-diagnostics row, whose body fits every setting of the run's candidate grid to each class's accepted input
and writes `dependence_diagnostics.json`, the dependence-modelling row, whose body fits every modelled class's
joint model through `workflow.bodies.dependence_modelling` and publishes a design's copulas, the
simulated-event-typing row, whose body types the assigned simulated events and writes their labels and the
commensurability evidence through `workflow.bodies.simulated_event_typing`, and the generator-validation row, whose
body runs the validation rule over the published files through `workflow.bodies.generator_validation` and writes
`validation_results.json`. and the two
event-occurrence rows, whose bodies through `workflow.bodies.event_occurrence` write the two occurrence records,
the slot table and the candidate pools with their figures. Every other row falls back to
`STUB_BODY` — except a row the GRAPH marks as a checkpoint, whose body writes its stub document too, because the
reader it names is handed the file that body leaves. That rule is derived from the row rather than listed here, so a
second checkpoint needs no second entry. A compute system's later plan replaces a stub by adding one entry here, and
no other module changes. `RuleBody.implementation` is the name the rule's identity records, which is why the stub's is
the literal `stub`: a run of the graph says of every artifact a stub wrote that no compute system produced it.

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
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import pandas as pd
import xarray as xr

import multidriver_swg
from multidriver_swg.boundary_condition_output.container import NetCDF4Container
from multidriver_swg.boundary_condition_output.label_tables import check_table_keys, load_label_contracts
from multidriver_swg.boundary_condition_output.tables import read_table as read_statistics_table
from multidriver_swg.boundary_condition_output.writer import GateInputs, Publication, write_file
from multidriver_swg.combined_event_identification.configuration import (
    RAIN,
    SURGE,
    EventDefinitionConfiguration,
    VariableDefinition,
)
from multidriver_swg.combined_event_identification.event_set import publish_donor_index, read_event_set, write_event_set
from multidriver_swg.combined_event_identification.independence import Event
from multidriver_swg.combined_event_identification.rules import compose_event_set, compose_per_source_event_sets
from multidriver_swg.combined_event_identification.source_documents import (
    read_observed_record_merged,
    read_per_source_event_sets,
    read_pre_selection,
    write_per_source_event_sets,
)
from multidriver_swg.combined_event_identification.statistics import (
    PEAK,
    TRAILING_MEAN,
    StatisticKey,
    event_statistics,
)
from multidriver_swg.combined_event_identification.threshold_sweep import (
    compose_threshold_sweep,
    write_threshold_sweep,
)
from multidriver_swg.dependence_modelling.artifact import ArtifactError as JointModelArtifactError
from multidriver_swg.dependence_modelling.diagnostics import pre_selection, write_diagnostics
from multidriver_swg.dependence_modelling.fit import read_joint_models
from multidriver_swg.dependence_modelling.seed import class_generator
from multidriver_swg.dispatch import function_for, side_for
from multidriver_swg.event_frequency_assessment import (
    artifact,
    intervals,
    labelling,
    multivariate,
    pre_refactor,
    pre_refactor_multivariate,
)
from multidriver_swg.event_frequency_assessment.checkpoint import read_event_definitions
from multidriver_swg.event_frequency_assessment.fit import FAMILIES, FittedStatistic, fit_identifier, fit_statistic
from multidriver_swg.event_frequency_assessment.generated import GeneratedEvent, assigned_events
from multidriver_swg.event_frequency_assessment.sample import (
    AnnualMaximaSample,
    PeaksOverThresholdSample,
    annual_maxima_sample,
    peaks_over_threshold_sample,
)
from multidriver_swg.event_occurrence_modelling.occurrence_record import (
    OccurrenceRecordError,
    read_occurrence_record,
)
from multidriver_swg.event_occurrence_modelling.record_years import CALENDAR_COLUMNS, FIRST_DAY, LAST_DAY, record_years
from multidriver_swg.generator_validation.routes import resolve_routes
from multidriver_swg.interactive_decision_support.judgements import JUDGEMENTS
from multidriver_swg.interactive_decision_support.statistic_evidence import (
    build_statistic_evidence,
    write_statistic_evidence,
)
from multidriver_swg.marginal_distribution_fitting.acceptance import run_acceptance
from multidriver_swg.marginal_distribution_fitting.candidate_fitting import fit_candidates, write_candidate_record
from multidriver_swg.method_attribution.resolution import attribute_run
from multidriver_swg.monte_carlo_design_storms.design_source import resolve_design
from multidriver_swg.monte_carlo_design_storms.row import run_engine_row
from multidriver_swg.observed_record_assembly.manifest import write_manifest
from multidriver_swg.observed_record_assembly.observed_tide import write_observed_tide
from multidriver_swg.observed_record_assembly.pooling_licence import read_licence, write_licence
from multidriver_swg.observed_record_assembly.rules import (
    GAUGE_END_PAD,
    GAUGE_MISSING_HOUR,
    JOINT_CALENDAR,
    PRIORITY_MERGE,
    PRODUCT_CALENDAR,
    WATER_LEVEL_FILL,
    LicenceRuleError,
    PreSelectionError,
    compose_assembly_manifest,
    compose_licence_evidence,
    compose_licence_pairs,
    compose_observed_record,
    compose_pre_selection,
    read_pre_selection_status,
    read_prepared_products,
    require_pooling_rulings,
    write_licence_pairs,
    write_observed_record,
    write_pre_selection,
    write_pre_selection_status,
)
from multidriver_swg.pairs import CURRENT, PRE_REFACTOR, registered_pairs
from multidriver_swg.run_configuration.main_configuration import (
    ComputeSystemTables,
    EventFrequencyAssessmentConfiguration,
)
from multidriver_swg.run_configuration.provenance import ImplementationIdentity
from multidriver_swg.run_configuration.seed_propagation import SeedKeyring, SeedOrigin, seed_keyring
from multidriver_swg.run_configuration.selection_artifact import load_selection
from multidriver_swg.timeseries_synthesis.candidate_table import ASSIGNED
from multidriver_swg.workflow.bodies.boundary_condition_output import boundary_condition_output_body
from multidriver_swg.workflow.bodies.dependence_modelling import dependence_modelling_body
from multidriver_swg.workflow.bodies.design_storms import (
    boundary_condition_output_design_body,
    timeseries_synthesis_design_body,
)
from multidriver_swg.workflow.bodies.event_occurrence import (
    event_occurrence_candidates_body,
    event_occurrence_counts_body,
    statistic_key_and_variable,
)
from multidriver_swg.workflow.bodies.generator_validation import generator_validation_body
from multidriver_swg.workflow.bodies.simulated_event_typing import simulated_event_typing_body
from multidriver_swg.workflow.bodies.timeseries_synthesis import timeseries_synthesis_body
from multidriver_swg.workflow.design_graph import DESIGN_PUBLISHER_ROW, DESIGN_SAMPLER_ROW, DESIGN_SYNTHESIS_ROW
from multidriver_swg.workflow.graph import ENTRY_FILE, GraphLookupError, rule_named
from multidriver_swg.workflow.run_start import RUN_START_FILE, RunStart, read_run_start
from multidriver_swg.workflow.selection_summary import write_selection_summary
from multidriver_swg.workflow.stubs import run_stub_body, write_checkpoint_stub

PRE_SELECTION_RULE = "observed_record_pre_selection"
LICENCE_RULE = "observed_record_licence"
ASSEMBLY_RULE = "observed_record_assembly"
ATTRIBUTION_RULE = "method_attribution"
FIT_RULE = "event_frequency_fit"
PER_SOURCE_RULE = "per_source_event_selection"
THRESHOLD_SWEEP_RULE = "threshold_sweep"
COMBINED_EVENT_RULE = "combined_event_identification"
CANDIDATE_FITTING_RULE = "marginal_distribution_fitting"
ACCEPTANCE_RULE = "marginal_acceptance"
LABELLING_RULE = "event_frequency_labelling"
SELECTION_SUMMARY_RULE = "selection_summary"
STATISTIC_EVIDENCE_RULE = "ids_statistic_evidence"
DEPENDENCE_DIAGNOSTICS_RULE = "dependence_diagnostics"
DEPENDENCE_MODELLING_RULE = "dependence_modelling"
SIMULATED_EVENT_TYPING_RULE = "simulated_event_typing"
GENERATOR_VALIDATION_RULE = "generator_validation"
EVENT_OCCURRENCE_COUNTS_RULE = "event_occurrence_counts"
EVENT_OCCURRENCE_CANDIDATES_RULE = "event_occurrence_candidates"
TIMESERIES_SYNTHESIS_RULE = "timeseries_synthesis"
BOUNDARY_CONDITION_OUTPUT_RULE = "boundary_condition_output"


@dataclass(frozen=True)
class RuleContext:
    """What a rule's body is given: the rule, its owner, the paths it reads and writes, the identity it will record, the row's display outcomes and the CPUs the row was given.

    `rule_name` is also the directory the row's artifacts live under; `system` is the owning system the
    row states; `inputs` and `outputs` are the paths the engine handed the rule; `identity` is the
    implementation the runner built for it, so a body that needs to name its own producer does not derive
    one a second way; `display` maps each decision the row's display inputs name to its procedure outcome,
    empty when the row declares no display input; `cpus` is the number of CPUs the row was given (DR-18),
    which a split body hands to `map_units`, and one when the caller states none.
    """

    rule_name: str
    system: str
    inputs: tuple[Path, ...]
    outputs: tuple[Path, ...]
    identity: ImplementationIdentity
    display: Mapping[str, str] = field(default_factory=dict)
    cpus: int = 1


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
    run_stub_body(context)
    write_checkpoint_stub(context.rule_name, context.outputs[0])


STUB_BODY = RuleBody("stub", run_stub_body)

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
        event_set,
        run.compute_system_tables.marginal_distribution_fitting,
        run.side_selection,
        keyring,
        cpus=context.cpus,
    )
    write_candidate_record(output, document)
    return keyring.origin() if keyring.origin().extensions else None


def marginal_acceptance_body(context: RuleContext) -> None:
    """Accept one fit per modelled statistic of the run's selection, and write `accepted_marginals.json`, `copula_input.json`, `lag_supports.json` and `modelled_statistics.json`.

    The body reads the candidate fit record and the event set it declares as inputs, the run-start record the engine's
    working directory holds, and through it the run's recorded selection and side selection. It draws no random number,
    so it returns no seed origin. A run whose selection leaves a modelled statistic without exactly one passing fit, or
    names a lag support it cannot write, is refused naming every gap, and no output is written. `modelled_statistics.json`
    names, for each event class the accepted fits cover, the modelled statistics in the candidate record's order.
    """
    row = rule_named(context.rule_name)
    inputs = dict(zip(row.reads, context.inputs, strict=True))
    outputs = dict(zip(row.outputs, context.outputs, strict=True))
    accepted = outputs["accepted_marginals.json"]
    run = read_run_start(accepted.parent.parent / RUN_START_FILE)
    run_acceptance(
        inputs["candidate_marginals.json"],
        inputs["event_set.json"],
        run.selection,
        run.side_selection,
        accepted,
        outputs["copula_input.json"],
        outputs["lag_supports.json"],
        modelled_statistics_path=outputs["modelled_statistics.json"],
    )


def dependence_diagnostics_body(context: RuleContext) -> SeedOrigin | None:
    """Write `dependence_diagnostics.json`: one diagnostic record per candidate grid setting for each modelled class.

    The body reads the accepted marginals and the copula input its two inputs are and the run-start record: the grid of
    `[dependence_modelling]`, the routes of `[generator_validation]` and the marginal selection, whose fits state each
    class's modelled statistics. A class with one modelled statistic has no joint model, which a selection's
    `dependence` entry refuses, so it has no record. A run prepared without a `[generator_validation]` table, whose
    `tau_statistic` the diagnostics cannot run without, or handed a zero-byte input (an upstream stub) writes a record
    with no class and draws nothing.

    Each class draws from `class_generator` of its own name; each record states the seed sequence and state its test
    began at. The two-sample battery draws from a separate keyed stream, which the returned origin names beside the run
    seed; `None` when nothing was drawn.
    """
    accepted, copula_input = context.inputs
    (output,) = context.outputs
    run = read_run_start(output.parent.parent / RUN_START_FILE)
    tables = run.compute_system_tables
    if tables.generator_validation is None or not accepted.stat().st_size or not copula_input.stat().st_size:
        write_diagnostics(output, {})
        return None
    modelled: dict[str, list[str]] = {}
    if run.selection is not None:
        for fit in load_selection(run.selection).fits:
            modelled.setdefault(fit.event_class, []).append(fit.statistic)
    vocabulary = {name: statistics for name, statistics in modelled.items() if len(statistics) > 1}
    keyring = seed_keyring(run.seed, context.rule_name, {})
    test_generator = keyring.object_generator("two_sample_tests")
    records = pre_selection(
        accepted,
        copula_input,
        tables.dependence_modelling.candidate_grid,
        lambda name: class_generator(run.seed, context.rule_name, name)[0],
        vocabulary=vocabulary,
        routes=resolve_routes(tables.generator_validation),
        test_generator=test_generator,
        output=output,
    )
    return keyring.origin() if records else None


def _event_definitions(run: RunStart) -> EventDefinitionConfiguration:
    """Return the run's event definitions, refusing a run-start record that carries no event-definition table."""
    configuration = read_event_definitions(run.compute_system_tables)
    if configuration is None:
        raise ValueError(
            "the run-start record carries no [combined_event_identification] table: the event rules read the run's "
            "event definitions from it"
        )
    return configuration


def observed_record_pre_selection_body(context: RuleContext) -> None:
    """Write `pre_selection.json`, `pre_selection_status.json` and `observed_tide.json` from the prepared products.

    The body reads the run-start record the engine's working directory holds and nothing else of the run's
    configuration: each product's resolved path and recorded digest are the record's, written by the pre-run step, so
    no main configuration and no binding document is opened here. A file whose bytes differ from the recorded digest
    is refused. The body draws no random number.
    """
    row = rule_named(context.rule_name)
    outputs = dict(zip(row.outputs, context.outputs, strict=True))
    pre_selection_path = outputs["pre_selection.json"]
    run = read_run_start(pre_selection_path.parent.parent / RUN_START_FILE)
    table = run.compute_system_tables.observed_record_assembly
    if table is None:
        raise PreSelectionError(
            "the run-start record carries no [observed_record_assembly] table: the pre-selection rule reads the "
            "products and the draw settings of the run from it"
        )
    products = read_prepared_products(table, function_for(GAUGE_MISSING_HOUR, run.side_selection))
    document, status, tide = compose_pre_selection(
        products,
        table,
        fill=function_for(WATER_LEVEL_FILL, run.side_selection),
        end_handler=function_for(GAUGE_END_PAD, run.side_selection),
        product_calendar=function_for(PRODUCT_CALENDAR, run.side_selection),
        joint_calendar=function_for(JOINT_CALENDAR, run.side_selection),
    )
    write_pre_selection(pre_selection_path, document)
    write_pre_selection_status(outputs["pre_selection_status.json"], status)
    write_observed_tide(outputs["observed_tide.json"], tide)


def observed_record_licence_body(context: RuleContext) -> SeedOrigin | None:
    """Write `licence.json` and `licence_pairs.json` from the pre-selection and per-source event documents.

    The body reads the three documents its row declares as inputs and the run-start record the engine's working
    directory holds, whose `[observed_record_assembly]` table gives the draw counts and the level. Every resample draws
    from the stream the run's seed keys on this row, and the body returns the seed origin of that stream when it made a
    comparison, and `None` when no variable holds two products and nothing was drawn.
    """
    row = rule_named(context.rule_name)
    inputs = dict(zip(row.reads, context.inputs, strict=True))
    outputs = dict(zip(row.outputs, context.outputs, strict=True))
    licence_path = outputs["licence.json"]
    run = read_run_start(licence_path.parent.parent / RUN_START_FILE)
    table = run.compute_system_tables.observed_record_assembly
    if table is None:
        raise LicenceRuleError(
            "the run-start record carries no [observed_record_assembly] table: the licence rule reads the draw "
            "counts, the level and the products of the run from it"
        )
    pre_selection = read_pre_selection(inputs["pre_selection.json"])
    status = read_pre_selection_status(inputs["pre_selection_status.json"])
    per_source = read_per_source_event_sets(inputs["per_source_event_sets.json"])
    keyring = seed_keyring(run.seed, context.rule_name, {})
    document = compose_licence_evidence(per_source, table, rng=keyring.generator)
    write_licence(licence_path, document)
    write_licence_pairs(outputs["licence_pairs.json"], compose_licence_pairs(pre_selection, status, per_source, table))
    return keyring.origin() if document["tests"] else None


def observed_record_assembly_body(context: RuleContext) -> None:
    """Write `observed_record.json` and `assembly_manifest.json` from the licence, the pre-selection and the event sets.

    The body reads the three documents its row declares as inputs, the run-start record the engine's working directory
    holds, and the selection document the record names when it names one. It pools a statistic the licence rejects only
    on a `pool` ruling in that document's `pooling` table: with no ruling it raises `UnruledPoolingError`, and with any
    other decision `PoolingRefusedError`, before it reads any other document, so the refusal holds when the body is called
    outside the engine as it does when the licence checkpoint stops the run. It draws no random number.
    """
    row = rule_named(context.rule_name)
    inputs = dict(zip(row.reads, context.inputs, strict=True))
    outputs = dict(zip(row.outputs, context.outputs, strict=True))
    record_path = outputs["observed_record.json"]
    run = read_run_start(record_path.parent.parent / RUN_START_FILE)
    table = run.compute_system_tables.observed_record_assembly
    if table is None:
        raise PreSelectionError(
            "the run-start record carries no [observed_record_assembly] table: the merge rule reads the products and "
            "their priority ranks from it"
        )
    licence = read_licence(inputs["licence.json"])
    selection = None if run.selection is None else load_selection(run.selection)
    rulings = require_pooling_rulings(licence, selection)
    pre_selection = read_pre_selection(inputs["pre_selection.json"])
    per_source = read_per_source_event_sets(inputs["per_source_event_sets.json"])
    record = compose_observed_record(
        pre_selection, per_source, table, merge=function_for(PRIORITY_MERGE, run.side_selection)
    )
    manifest = compose_assembly_manifest(
        read_prepared_products(table, function_for(GAUGE_MISSING_HOUR, run.side_selection)),
        table,
        pre_selection,
        licence,
        rulings,
    )
    write_observed_record(record_path, record)
    manifest_path = outputs["assembly_manifest.json"]
    manifest_path.parent.mkdir(parents=True, exist_ok=True)
    write_manifest(manifest_path, manifest)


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


def threshold_sweep_body(context: RuleContext) -> None:
    """Write `threshold_sweep.json` from the run's pre-selection document and event definitions."""
    (pre_selection_path,) = context.inputs
    (output,) = context.outputs
    run = read_run_start(output.parent.parent / RUN_START_FILE)
    record = compose_threshold_sweep(
        read_pre_selection(pre_selection_path), _event_definitions(run), run.side_selection
    )
    write_threshold_sweep(output, record)


def combined_event_identification_body(context: RuleContext) -> None:
    """Compose `event_set.json` from the observed record's merged fields, the fits and the run's selection.

    The body reads the observed record, fits and per-source event sets its three inputs are, the run-start record the
    engine's working directory holds, and the selection document the record names when it names one. The per-source
    document supplies the measures of a variable selected per-source. The assembled composition refuses fits made on
    another record before any selection runs and writes no file itself.
    """
    observed_record_path, fits_path, per_source_path = context.inputs
    output, _donor_index = context.outputs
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
    publish_donor_index(output)


def monte_carlo_design_storms_body(context: RuleContext) -> None:
    """Run the sampler row: the run's configured design, the paths the engine handed, the three branch files.

    The design is the one the run's `[monte_carlo_design_storms]` table selects. The row's own module checks its
    serialized read set against the paths the engine resolved from the graph's edges and refuses a difference; a run
    configuring no design writes the three files empty.
    """
    working_directory = context.outputs[0].parent.parent
    run = read_run_start(working_directory / RUN_START_FILE)
    table = run.compute_system_tables.monte_carlo_design_storms
    design = resolve_design(table, base=Path(run.main_configuration).parent, seed=run.seed)
    run_engine_row(context.inputs, context.outputs, design, table, run.seed)


class LabellingRowError(ValueError):
    """A labelling-row input or label table the row refuses, naming the file or field at fault."""


@dataclass(frozen=True)
class _ObservedEvent:
    """One observed event of `event_set.json`: its identifier, statistic values, class and either start or year."""

    identifier: str
    values: Mapping[str, float | None]
    event_class: str | None = None
    start: str | None = None
    year: int | None = None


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
        event_class = item.get("class")
        if event_class is not None and (not isinstance(event_class, str) or not event_class):
            raise LabellingRowError(
                f"the event set {str(path)!r} event {identifier!r} field 'class' is {event_class!r}: "
                "it is non-empty text or absent"
            )
        start = item.get("start")
        if start is not None and not isinstance(start, str):
            raise LabellingRowError(
                f"the event set {str(path)!r} event {identifier!r} field 'start' is {start!r}: it is text or absent"
            )
        year = item.get("year")
        if year is not None and (isinstance(year, bool) or not isinstance(year, int)):
            raise LabellingRowError(
                f"the event set {str(path)!r} event {identifier!r} field 'year' is {year!r}: it is a whole number or absent"
            )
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
        events.append(_ObservedEvent(identifier, values, event_class, start, year))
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
    attributes: Mapping[str, Any] | None = None,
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
            + " are required when a run selects a pre_refactor side of a pair, and are absent"
        )
    plotting = getattr(table, "plotting_convention", None)
    if plotting is None or len(plotting) != 2:
        raise LabellingRowError(
            "field 'plotting_convention' is required when a run selects a pre_refactor side of a pair"
        )
    alpha, beta = plotting
    return {
        "alpha": float(alpha),
        "beta": float(beta),
        "assign_dup_vals_max_return": bool(table.pre_refactor_duplicate_values_max_return),
        "interval_alpha": float(table.pre_refactor_interval_alpha),
        "bootstrap_samples": int(table.pre_refactor_bootstrap_samples),
    }


def _read_joint_models_or_empty(path: Path) -> dict[str, Any]:
    """The joint models of `joint_model.json` keyed by class; an absent or zero-byte file holds none."""
    try:
        size = path.stat().st_size
    except FileNotFoundError:
        return {}
    except OSError as error:
        raise LabellingRowError(f"the joint model {str(path)!r} cannot be read: {error}") from error
    if size == 0:
        return {}
    try:
        return read_joint_models(path)
    except (JointModelArtifactError, OSError, ValueError, json.JSONDecodeError) as error:
        raise LabellingRowError(f"the joint model {str(path)!r} cannot be read: {error}") from error


def _read_accepted_marginals_document(path: Path) -> dict[str, Any]:
    """The `accepted_marginals.json` document, refused naming the file when it is absent, empty or not an object."""
    try:
        text = path.read_text(encoding="utf-8")
    except OSError as error:
        raise LabellingRowError(f"the accepted marginals {str(path)!r} cannot be read: {error}") from error
    if not text.strip():
        raise LabellingRowError(f"the accepted marginals {str(path)!r} is empty: a current multivariate row reads it")
    try:
        document = json.loads(text)
    except json.JSONDecodeError as error:
        raise LabellingRowError(f"the accepted marginals {str(path)!r} is not JSON: {error}") from error
    if not isinstance(document, dict):
        raise LabellingRowError(
            f"the accepted marginals {str(path)!r} holds a JSON {type(document).__name__}: it is the object "
            "`accepted_marginals.json` writes"
        )
    return document


def _read_observed_occurrence_record(path: Path) -> Any:
    """The observed occurrence record at `path`, refused naming the file when absent, empty or unreadable."""
    try:
        size = path.stat().st_size
    except OSError as error:
        raise LabellingRowError(f"the observed occurrence record {str(path)!r} cannot be read: {error}") from error
    if size == 0:
        raise LabellingRowError(
            f"the observed occurrence record {str(path)!r} is empty: a current multivariate label row reads its "
            "event rate and record-year count"
        )
    try:
        return read_occurrence_record(path)
    except (OSError, OccurrenceRecordError, ValueError) as error:
        raise LabellingRowError(f"the observed occurrence record {str(path)!r} cannot be read: {error}") from error


def _multivariate_members(
    model: Any, event_class: str, table: EventFrequencyAssessmentConfiguration
) -> dict[str, bool]:
    """The membership flag of each statistic `model` holds, read from the run's `members` declaration."""
    statistics = tuple(model.statistics)
    declared = table.members
    if any(name in declared for name in statistics):
        return {name: bool(declared.get(name, False)) for name in statistics}
    if event_class in declared:
        return {name: bool(declared[event_class]) for name in statistics}
    flags: dict[str, bool] = {}
    for name in statistics:
        for variable in (RAIN, SURGE):
            if name.startswith(f"{variable}_") and variable in declared:
                flags[name] = bool(declared[variable])
                break
        else:
            flags[name] = True
    return flags


def _registry_function(registry: Mapping[str, Any], name: str, field_name: str) -> Callable[..., Any]:
    """The function of the registered route `name`, refusing an unregistered name listing the registered routes."""
    entry = registry.get(name)
    if entry is None:
        raise LabellingRowError(
            f"the configuration's [event_frequency_assessment].{field_name} is {name!r}, which names no registered "
            f"route: it is one of {', '.join(repr(key) for key in registry)}"
        )
    return entry.function


def _selection_copula_route(selection: Any) -> str:
    """The selection's copula-input route value, defaulting to `fitted-marginal` when the document names none."""
    copula = getattr(selection, "copula_input", None)
    route = getattr(copula, "copula_input_values", None)
    return route if isinstance(route, str) and route else "fitted-marginal"


def _class_fit_setting(selection: Any, event_class: str, model: Any) -> Any:
    """The class's FitSetting when the joint model records none, else None so the artifact's own setting is read."""
    recorded = getattr(model, "fit_setting", None)
    if recorded:
        return None
    for entry in getattr(selection, "dependence", ()):
        if getattr(entry, "event_class", None) == event_class:
            return getattr(entry, "fit_setting", None)
    return None


def _events_placeable_for_refit(events: Iterable[Mapping[str, Any]], model: Any) -> bool:
    """Whether every complete observed event states the start or year a record-year refit places it by."""
    for event in events:
        values = event.get("statistics") or {}
        complete = all(
            values.get(name) is not None and not (isinstance(values.get(name), float) and math.isnan(values[name]))
            for name in model.statistics
        )
        if complete and event.get("start") is None and event.get("year") is None:
            return False
    return True


def _series_for_variable(series: Mapping[str, pd.Series], variable: str) -> pd.Series | None:
    """The published series of `variable` in a generated event's series mapping, or `None` when it carries none."""
    names = ("rain", "rainfall") if variable == RAIN else ("surge", "storm_tide", "boundary")
    for name in names:
        if name in series:
            return series[name]
    return None


def _generated_event_statistics(
    event: GeneratedEvent,
    names: tuple[str, ...],
    realized: Mapping[str, float | None],
) -> dict[str, float | None]:
    """Each named statistic of one generated event, from the statistics table's realized value or its series."""
    values: dict[str, float | None] = {}
    grouped: dict[str, list[tuple[str, StatisticKey]]] = {}
    for name in names:
        if name in realized:
            values[name] = realized[name]
            continue
        variable, key = statistic_key_and_variable(name, event.event_type)
        if key is not None and variable is not None:
            grouped.setdefault(variable, []).append((name, key))
    for variable, entries in grouped.items():
        series = _series_for_variable(event.series, variable)
        if series is None:
            continue
        if len(series) < 2:
            if len(series) == 1:
                raw = series.iloc[0]
                if not pd.isna(raw):
                    for name, key in entries:
                        if key.name == PEAK and key.duration is None:
                            values[name] = float(raw)
            continue
        durations = tuple(dict.fromkeys(key.duration for _, key in entries if key.duration is not None))
        try:
            statistics = event_statistics(series, [event.span], durations, variable=variable, aggregation="mean")
        except (ValueError, TypeError, KeyError):
            continue
        for name, key in entries:
            value = statistics.value(event.span.start, key)
            if value is not None:
                values[name] = float(value)
    return values


def _read_realized_statistics(path: Path, names: Iterable[str]) -> dict[str, dict[str, float | None]]:
    """The realized statistic values of the table's assigned rows, keyed by emission identity, when it holds them."""
    try:
        size = path.stat().st_size
    except FileNotFoundError:
        return {}
    except OSError as error:
        raise LabellingRowError(f"the synthesis statistics {str(path)!r} cannot be read: {error}") from error
    if size == 0:
        return {}
    try:
        frame = read_statistics_table(path, "statistics")
    except Exception as error:  # noqa: BLE001 -- xarray raises several file-format errors, all naming the file
        raise LabellingRowError(f"the synthesis statistics {str(path)!r} cannot be read: {error}") from error
    if "candidate_outcome" not in frame.columns or "emission_identity" not in frame.columns:
        return {}
    columns = {name: f"{name}__realized" for name in names if f"{name}__realized" in frame.columns}
    mapping: dict[str, dict[str, float | None]] = {}
    for row in frame.to_dict("records"):
        if row.get("candidate_outcome") != ASSIGNED:
            continue
        identity = row.get("emission_identity")
        if not isinstance(identity, str) or not identity:
            continue
        values: dict[str, float | None] = {}
        for name, column in columns.items():
            raw = row.get(column)
            if raw is None or pd.isna(raw):
                continue
            values[name] = float(raw)
        mapping[identity] = values
    return mapping


def _multivariate_events(
    observed: tuple[_ObservedEvent, ...],
    generated: tuple[GeneratedEvent, ...],
    event_class: str,
    statistics: tuple[str, ...],
    realized: Mapping[str, Mapping[str, float | None]],
) -> list[dict[str, Any]]:
    """The class's observed and generated events in the form the multivariate label function reads."""
    events: list[dict[str, Any]] = []
    for event in observed:
        if event.event_class != event_class:
            continue
        events.append(
            {
                "event": event.identifier,
                "statistics": dict(event.values),
                "row_class": multivariate.CURRENT_OBSERVED,
                "event_class": event.event_class,
                "start": event.start,
                "year": event.year,
            }
        )
    for event in generated:
        if event.event_type != event_class:
            continue
        events.append(
            {
                "event": event.identity,
                "statistics": _generated_event_statistics(event, statistics, realized.get(event.identity, {})),
                "row_class": multivariate.CURRENT_GENERATED,
                "event_class": event_class,
                "year": event.year,
            }
        )
    return events


def _collect_multivariate_table(
    result: Any,
    rows: list[dict[str, Any]],
    unlabelled: list[dict[str, Any]],
    unresolved: list[dict[str, Any]],
) -> None:
    """Append one label table's rows and entries to the row's combined lists, refusing a value without its rows."""
    table_rows = getattr(result, "rows", None)
    if table_rows is None:
        raise LabellingRowError(f"the multivariate label function returned {result!r}: it carries no 'rows'")
    rows.extend(dict(row) for row in table_rows)
    unlabelled.extend(dict(entry) for entry in getattr(result, "unlabelled", ()))
    unresolved.extend(dict(entry) for entry in getattr(result, "unresolved", ()))


def _multivariate_label_frame(rows: Sequence[Mapping[str, Any]]) -> pd.DataFrame:
    """The multivariate label table with its contract's columns, its text columns as text, and its key checked."""
    contract = load_label_contracts()["labels_multivariate"]
    columns = [*contract.key, *contract.columns]
    text_columns = {"event", "statistic_subset", "kind", "method"}
    data: dict[str, list[Any]] = {column: [] for column in columns}
    for row in rows:
        for column in columns:
            data[column].append(row.get(column))
    frame = pd.DataFrame(data)
    for column in columns:
        if column in text_columns:
            frame[column] = frame[column].astype(object)
        else:
            frame[column] = pd.to_numeric(frame[column], errors="coerce").astype("float64")
    frame = frame.loc[:, columns]
    check_table_keys(contract, frame)
    return frame


def event_frequency_labelling_body(context: RuleContext) -> SeedOrigin | None:
    """Label the observed and generated events from the selected fits and write the label tables and target intervals.

    An inactive run (no `[event_frequency_assessment]` table, or an artifact with no fit) reads no selection, no event
    and no occurrence record, writes both label tables with zero rows and the inactive target-interval document, and
    returns `None`. An active run refuses a table without `target_return_periods` before computing, refuses a table
    missing a legacy-only field when any of the four pair sides is `pre_refactor`, calls the selection-totality check
    before reading any event, routes the univariate and multivariate assignment and target-interval calls through
    `dispatch.function_for`, refuses a multivariate draw plan above `multivariate_draw_budget` before any draw, checks
    that every event and fitted key has either a row or an `unlabelled` entry on a current-side assignment run, writes
    the three outputs, and returns the seed origin when a pre-refactor replicate drew from its keyed stream (else
    `None`). The multivariate label table carries the rows its selected assignment side returns and the four attributes
    `unlabelled`, `unresolved`, `joint_query_points` and `joint_query_replicates`.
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
    multivariate_assignment_side = side_for(pre_refactor_multivariate.PAIR_ASSIGNMENT, run.side_selection)
    multivariate_interval_side = side_for(multivariate.PAIR_TARGET_INTERVAL, run.side_selection)
    pre_refactor_selected = (
        assignment_side,
        interval_side,
        multivariate_assignment_side,
        multivariate_interval_side,
    )
    legacy_options = _pre_refactor_options(table) if PRE_REFACTOR in pre_refactor_selected else None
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
    variables = labelling.fitted_variables(table)
    selected = labelling.selected_fits(fits, selection, variables)
    observed = _read_observed_events(inputs["event_set.json"])
    generated = assigned_events(inputs["synthesis_statistics.nc"], inputs["synthetic_forcing.nc"])
    n_synthetic_years = _synthetic_year_count(inputs["simulated_occurrence.json"])
    if generated and n_synthetic_years is None:
        raise LabellingRowError(
            f"the occurrence record {str(inputs['simulated_occurrence.json'])!r} is empty: field 'year_count' is "
            "required for a generated label row's synthetic-year count"
        )
    joint_models = _read_joint_models_or_empty(inputs["joint_model.json"])
    multivariate_members: dict[str, dict[str, bool]] = {}
    subsets_by_class: dict[str, tuple[tuple[str, ...], ...]] = {}
    events_by_class: dict[str, list[Any]] = {}
    for class_name, model in joint_models.items():
        flags = _multivariate_members(model, class_name, table)
        multivariate_members[class_name] = flags
        subsets_by_class[class_name] = multivariate.subsets(flags, table.multivariate_max_subset_size)
        observed_of_class = [item for item in observed if item.event_class == class_name]
        generated_of_class = [item for item in generated if item.event_type == class_name]
        events_by_class[class_name] = [*observed_of_class, *generated_of_class]
    planned = multivariate.planned_work(
        tuple(joint_models),
        subsets_by_class,
        events_by_class,
        table.joint_query_points,
        table.joint_query_replicate_points,
        table.multivariate_bootstrap_replicates,
        table.joint_query_replicates,
        multivariate_assignment_side,
        multivariate_interval_side,
    )
    if planned > table.multivariate_draw_budget:
        factors = "; ".join(
            f"class {name!r} has {len(events_by_class[name])} event(s) and {len(subsets_by_class[name])} subset(s)"
            for name in joint_models
        )
        raise LabellingRowError(
            f"the multivariate draw plan is {planned} vectors, above the configured multivariate_draw_budget "
            f"{table.multivariate_draw_budget}: assignment side {multivariate_assignment_side!r}, target-interval side "
            f"{multivariate_interval_side!r}, joint_query_points={table.joint_query_points}, "
            f"joint_query_replicate_points={table.joint_query_replicate_points}, "
            f"multivariate_bootstrap_replicates={table.multivariate_bootstrap_replicates}, "
            f"joint_query_replicates={table.joint_query_replicates}; classes: {factors or 'none'}"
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
        variables=variables,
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
    multivariate_rows: list[dict[str, Any]] = []
    multivariate_unlabelled: list[dict[str, Any]] = []
    multivariate_unresolved: list[dict[str, Any]] = []
    multivariate_assignment = _selected_side_function(multivariate.PAIR_ASSIGNMENT, run.side_selection, multivariate)
    multivariate_target = _selected_side_function(multivariate.PAIR_TARGET_INTERVAL, run.side_selection, multivariate)
    accepted_document: dict[str, Any] | None = None
    observed_record: Any = None
    copula_route = _selection_copula_route(selection)
    realized: dict[str, dict[str, float | None]] = {}
    if multivariate_assignment_side == CURRENT and joint_models:
        accepted_document = _read_accepted_marginals_document(inputs["accepted_marginals.json"])
        observed_record = _read_observed_occurrence_record(inputs["observed_occurrence.json"])
        if generated:
            realized = _read_realized_statistics(
                inputs["synthesis_statistics.nc"],
                {name for model in joint_models.values() for name in model.statistics},
            )
    shared_multivariate_kwargs: dict[str, Any] = {
        "max_subset_size": table.multivariate_max_subset_size,
        "joint_query_points": table.joint_query_points,
        "joint_query_replicates": table.joint_query_replicates,
        "joint_query_replicate_points": table.joint_query_replicate_points,
        "multivariate_bootstrap_replicates": table.multivariate_bootstrap_replicates,
        "subset_rule": table.multivariate_subset_rule,
        "unresolved_policy": table.multivariate_unresolved_policy,
        "interval_method": table.multivariate_interval_method,
        "keyring": keyring,
        "n_synthetic_years": n_synthetic_years,
        "n_years": None,
        "generated": generated,
        "observed": observed,
        "rain_durations": rain_durations,
        "alpha": alpha,
        "beta": beta,
        "assign_dup_vals_max_return": assign_dup,
        "interval_alpha": interval_alpha,
        "bootstrap_samples": bootstrap_samples,
    }
    if multivariate_assignment_side == CURRENT and joint_models:
        assert accepted_document is not None and observed_record is not None
        marginal_function = _registry_function(
            multivariate.MARGINAL_SOURCE_ROUTES,
            table.multivariate_marginal_source,
            "multivariate_marginal_source",
        )
        rate_function = _registry_function(
            multivariate.RATE_RECORD_ROUTES,
            table.multivariate_rate_record,
            "multivariate_rate_record",
        )
        for class_name, model in joint_models.items():
            maps_result = marginal_function(accepted_document, class_name)
            maps, m_out = maps_result.maps, maps_result.m_out
            rate = rate_function(observed_record, class_name)
            events = _multivariate_events(observed, generated, class_name, tuple(model.statistics), realized)
            flags = multivariate_members[class_name]
            fit_events = [event for event in events if event["row_class"] == multivariate.CURRENT_OBSERVED]
            class_fit_setting = _class_fit_setting(selection, class_name, model)
            has_fit_setting = bool(getattr(model, "fit_setting", None)) or class_fit_setting is not None
            with_interval = (
                multivariate_interval_side == CURRENT
                and bool(fit_events)
                and has_fit_setting
                and _events_placeable_for_refit(fit_events, model)
            )
            kwargs = dict(shared_multivariate_kwargs)
            kwargs.update(
                members=flags,
                min_valid_replicate_share=table.min_valid_replicate_share if with_interval else None,
                accepted_marginals=accepted_document if with_interval else None,
                record=observed_record if with_interval else None,
                fit_setting=class_fit_setting if with_interval else None,
                copula_input_route=copula_route if with_interval else None,
                fit_events=fit_events if with_interval else (),
                event_rate_years=None,
                row_class=multivariate.CURRENT_OBSERVED,
            )
            result = multivariate_assignment(model, maps, m_out, rate, events, **kwargs)
            _collect_multivariate_table(result, multivariate_rows, multivariate_unlabelled, multivariate_unresolved)
    elif multivariate_assignment_side == PRE_REFACTOR:
        kwargs = dict(shared_multivariate_kwargs)
        kwargs.update(
            members=None,
            min_valid_replicate_share=None,
            accepted_marginals=None,
            record=None,
            fit_setting=None,
            copula_input_route=None,
            fit_events=(),
            event_rate_years=None,
            row_class=multivariate.CURRENT_OBSERVED,
        )
        result = multivariate_assignment(None, {}, {}, 0, (), **kwargs)
        _collect_multivariate_table(result, multivariate_rows, multivariate_unlabelled, multivariate_unresolved)
    multivariate_rows.sort(
        key=lambda item: (str(item.get("event")), str(item.get("statistic_subset")), str(item.get("kind")))
    )
    multivariate_unlabelled.sort(
        key=lambda item: (
            str(item.get("event")),
            str(item.get("statistic_subset")),
            str(item.get("kind")),
            str(item.get("reason")),
        )
    )
    multivariate_unresolved.sort(
        key=lambda item: (
            str(item.get("event")),
            str(item.get("statistic_subset")),
            str(item.get("kind")),
            str(item.get("reason")),
        )
    )
    target_multivariate_kwargs = dict(shared_multivariate_kwargs)
    target_multivariate_kwargs.update(
        artifact=None,
        maps=None,
        m_out=None,
        rate=None,
        events=(),
        members=None,
        min_valid_replicate_share=None,
        accepted_marginals=None,
        record=None,
        fit_setting=None,
        copula_input_route=None,
        fit_events=(),
        event_rate_years=None,
        row_class=multivariate.CURRENT_OBSERVED,
    )
    multivariate_target(tuple(multivariate_rows), targets, **target_multivariate_kwargs)
    _write_label_file(
        univariate_path,
        "labels_univariate",
        labels.rows,
        attributes={"unlabelled": labels.unlabelled_json()},
    )
    _write_label_file(
        multivariate_path,
        "labels_multivariate",
        _multivariate_label_frame(multivariate_rows),
        attributes={
            "unlabelled": json.dumps(multivariate_unlabelled, allow_nan=False),
            "unresolved": json.dumps(multivariate_unresolved, allow_nan=False),
            "joint_query_points": table.joint_query_points,
            "joint_query_replicates": table.joint_query_replicates,
        },
    )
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


def statistic_evidence_body(context: RuleContext) -> None:
    """Write `statistic_evidence.json`: the event set's statistics ranked and correlated under every registry row.

    The body reads the event set its one input is and draws no random number.
    """
    (event_set_path,) = context.inputs
    (output,) = context.outputs
    write_statistic_evidence(output, build_statistic_evidence(read_event_set(event_set_path)))


def decision_view_body(context: RuleContext) -> None:
    """Write a judgement row's decision view: its page, the figures its renderer draws, and no mark.

    The one body every `ids_` judgement rule runs, so a row's adapter and renderer take effect by being set in the
    judgement table and no row registers its own body. The view engine imports this module for `RuleBody`, so it is
    imported when the body runs and not when this module loads.
    """
    from multidriver_swg.interactive_decision_support.views import run_view

    run_view(context)


#: The rules whose body is not the stub. The pre-selection row writes the record's series, calendar and radar status; the licence row writes its document, and the attribution row renders
#: the run's citation record and section; a compute system's plan adds its own when it replaces its stub, and
#: `body_for` needs no edit for that. The attribution body is given the toolkit's own version here because the
#: subpackage it lives in may not import the package root, and this file may.
RULE_BODIES: dict[str, RuleBody] = {
    PRE_SELECTION_RULE: RuleBody("assembly-rules", observed_record_pre_selection_body),
    LICENCE_RULE: RuleBody("assembly-rules", observed_record_licence_body),
    ASSEMBLY_RULE: RuleBody("assembly-rules", observed_record_assembly_body),
    ATTRIBUTION_RULE: RuleBody(
        "use-resolution",
        functools.partial(attribute_run, entry_file=ENTRY_FILE, toolkit_version=multidriver_swg.__version__),
    ),
    FIT_RULE: RuleBody("frequency-rules", event_frequency_fit_body),
    PER_SOURCE_RULE: RuleBody("event-rules", per_source_event_selection_body),
    COMBINED_EVENT_RULE: RuleBody("event-rules", combined_event_identification_body),
    CANDIDATE_FITTING_RULE: RuleBody("marginal-fitting", candidate_fitting_body),
    ACCEPTANCE_RULE: RuleBody("marginal-fitting", marginal_acceptance_body),
    DEPENDENCE_DIAGNOSTICS_RULE: RuleBody("dependence-diagnostics", dependence_diagnostics_body),
    DEPENDENCE_MODELLING_RULE: RuleBody("dependence-diagnostics", dependence_modelling_body),
    SIMULATED_EVENT_TYPING_RULE: RuleBody("event-rules", simulated_event_typing_body),
    GENERATOR_VALIDATION_RULE: RuleBody("validation-rule", generator_validation_body),
    EVENT_OCCURRENCE_COUNTS_RULE: RuleBody("event-occurrence-modelling", event_occurrence_counts_body),
    EVENT_OCCURRENCE_CANDIDATES_RULE: RuleBody("event-occurrence-modelling", event_occurrence_candidates_body),
    BOUNDARY_CONDITION_OUTPUT_RULE: RuleBody("boundary-condition-output", boundary_condition_output_body),
    TIMESERIES_SYNTHESIS_RULE: RuleBody("timeseries-synthesis", timeseries_synthesis_body),
    LABELLING_RULE: RuleBody("frequency-rules", event_frequency_labelling_body),
    THRESHOLD_SWEEP_RULE: RuleBody("event-rules", threshold_sweep_body),
    SELECTION_SUMMARY_RULE: RuleBody("selection-summary", selection_summary_body),
    STATISTIC_EVIDENCE_RULE: RuleBody("view", statistic_evidence_body),
    **{row.rule: RuleBody("view", decision_view_body) for row in JUDGEMENTS},
    DESIGN_SAMPLER_ROW: RuleBody("monte-carlo-design-storms", monte_carlo_design_storms_body),
    DESIGN_SYNTHESIS_ROW: RuleBody("monte-carlo-design-storms", timeseries_synthesis_design_body),
    DESIGN_PUBLISHER_ROW: RuleBody("monte-carlo-design-storms", boundary_condition_output_design_body),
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
