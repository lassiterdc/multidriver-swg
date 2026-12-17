"""One name-to-body table for the run's rules, and the context a body is handed.

A rule's body is the part a compute system plans; everything around it — the identity the artifact
records, the recording scope, the entry file, the identity file — is the same for every rule and belongs to
the runner (DR-10). This module is the seam: `RULE_BODIES` is the one place a rule name resolves to the body
that implements it, `body_for` answers a name or the stub, and `RuleContext` is the value a body receives.

The table holds the licence row, whose body writes the stub outputs and then the licence document the run's
stop reads, the attribution row, the fit row, whose body fits the run's member statistics and writes
`exceedance_fits.json`, the candidate-fitting row, whose body fits every candidate to every statistic of the event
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
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from pathlib import Path

import pandas as pd

import multidriver_swg
from multidriver_swg.combined_event_identification.configuration import RAIN, SURGE, VariableDefinition
from multidriver_swg.combined_event_identification.independence import Event
from multidriver_swg.combined_event_identification.statistics import TRAILING_MEAN, StatisticKey
from multidriver_swg.event_frequency_assessment import artifact
from multidriver_swg.event_frequency_assessment.checkpoint import read_event_definitions
from multidriver_swg.event_frequency_assessment.fit import FAMILIES, FittedStatistic, fit_identifier, fit_statistic
from multidriver_swg.event_frequency_assessment.sample import (
    AnnualMaximaSample,
    PeaksOverThresholdSample,
    annual_maxima_sample,
    peaks_over_threshold_sample,
)
from multidriver_swg.event_occurrence_modelling.record_years import CALENDAR_COLUMNS, FIRST_DAY, LAST_DAY, record_years
from multidriver_swg.marginal_distribution_fitting.acceptance import run_acceptance
from multidriver_swg.marginal_distribution_fitting.candidate_fitting import fit_candidates, write_candidate_record
from multidriver_swg.method_attribution.resolution import attribute_run
from multidriver_swg.run_configuration.main_configuration import (
    ComputeSystemTables,
    EventFrequencyAssessmentConfiguration,
)
from multidriver_swg.run_configuration.provenance import ImplementationIdentity
from multidriver_swg.run_configuration.seed_propagation import SeedKeyring, SeedOrigin, seed_keyring
from multidriver_swg.workflow.graph import ENTRY_FILE, GraphLookupError, rule_named
from multidriver_swg.workflow.run_start import RUN_START_FILE, read_run_start
from multidriver_swg.workflow.stubs import write_checkpoint_stub, write_stub_outputs

LICENCE_RULE = "observed_record_licence"
ATTRIBUTION_RULE = "method_attribution"
FIT_RULE = "event_frequency_fit"
CANDIDATE_FITTING_RULE = "marginal_distribution_fitting"
ACCEPTANCE_RULE = "marginal_acceptance"


@dataclass(frozen=True)
class RuleContext:
    """What a rule's body is given: the rule, its owner, the paths it reads and writes, and the identity it will record.

    `rule_name` is also the directory the row's artifacts live under; `system` is the owning system the
    row states; `inputs` and `outputs` are the paths the engine handed the rule; `identity` is the
    implementation the runner built for it, so a body that needs to name its own producer does not derive
    one a second way.
    """

    rule_name: str
    system: str
    inputs: tuple[Path, ...]
    outputs: tuple[Path, ...]
    identity: ImplementationIdentity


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
    CANDIDATE_FITTING_RULE: RuleBody("candidate-fit", candidate_fitting_body),
    ACCEPTANCE_RULE: RuleBody("marginal-acceptance", marginal_acceptance_body),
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
