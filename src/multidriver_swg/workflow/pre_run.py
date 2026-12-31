"""The pre-run step: check what other systems own, compute the target list once, and write the run-start record.

The command runs this before it starts an engine. Three jobs, in the order the run's definition states:

1. **The checks other systems own.** The binding document and the three path keys it must bind, through the
   path resolver; then the pair registry the configuration's side override is checked against; then the
   revision gate's three checks — the running package belongs to a checkout, the checkout's commit is the
   one the project declares, and the checkout is clean; then the selection artifact's form, when the run
   has one. Both callers of those mechanisms exist because a parse-time gate cannot run before `sbatch`: a
   dirty tree must refuse here, at band 2, rather than queue an allocation whose engine refuses at parse.
2. **The target list, computed ONCE** from the rule table and two facts: how much of a selection the document
   HOLDS — its readiness: `none` for rulings alone or no document, `marginals` for the marginal fits without a
   joint fit setting, `complete` for both, and its file existing is a different fact — and whether the
   configuration names an automatic-selection procedure. Each row declares the stage it needs.
   One list is computed and then written into the record, so the step that prepares a run and the engine
   that runs it cannot disagree about what the run builds. The run's end-of-run record is the last target
   in every branch: the final rule depends on every other target of the list and nothing depends on it,
   so a list that omitted it would build every step and never close the run.
3. **The run-start record**, written into the run output the configuration resolves, in the form the
   graph-start gate reads at every parse.

The surface is three names: `prepare_run`, which performs the step and returns the record it wrote;
`compute_targets`, the pure function the step calls once; and `PreRunError`, the one class every refusal
arrives under.

The target list follows the readiness: a `complete` document builds every rule's declared outputs; a
`marginals` document builds each row whose stage is at most `marginals` and whose every producer is built,
which leaves out the joint fit and everything after it; a document that holds no marginal selection —
absent, or present with pooling rulings or frequency choices alone — builds the rows at stage `none` whose
producers are built, plus the attribution row. A configuration names how the joint fit setting is chosen in
`judgement.automatic_selection`: absent or `interactive`, the person-written document is used as it stands and
the run is not delegated; a name the dependence-modelling system's route registry does not hold is refused; and
a named procedure chooses the joint fit setting only. A `complete` document is used as it stands and the
procedure is not called; a document holding no marginal selection is refused, because the marginals are chosen
first; a `marginals` document whose run output holds no diagnostic record targets the diagnostics, as without a
procedure; and a `marginals` document whose run output holds the record is completed by the procedure, called
here at preparation, and the run is prepared as delegated with every target. The record names the selection
path whenever the document exists, so a run that stopped for want of a ruling is still told which document to
write it into, while its judgement state and target
list follow the selection the document holds.

The count route is resolved here too. `[event_occurrence_modelling].count_route` names a route of the
event-occurrence-modelling system's own registry, an absent field means that system's default route, and a name the
registry does not hold is refused before any rule runs and before the selection procedure is called. The entry the
run selected is then passed to `known_issue_report`, which emits one warning per known issue of the route and returns
the consolidated report; the run-start record carries that report, so the warning and the report come from one set.

Each multivariate return-period selector of `[event_frequency_assessment]` is checked here in the same way:
`multivariate_marginal_source`, `multivariate_interval_method`, `multivariate_subset_rule`,
`multivariate_unresolved_policy` and `multivariate_rate_record` name entries of the event-frequency-assessment
system's own registries in `multivariate.py`, and a value no registry holds is refused naming the field, the value
and the registered names, before any row runs.

Nothing here prompts, sleeps or waits: the step either finishes with a record or raises, and the command
turns the raise into its refusal band. Every refusal is a `PreRunError` naming the file or field its
repair acts on, because the command's report is the operator's only channel.

Not established: that the targets it computes can be built, that the estate's directories exist beyond the
run output it writes into, or that the engine will accept the record. The graph-start gate re-reads the
record and re-runs the revision checks, and the engine is the judge of the targets.
"""

from __future__ import annotations

import hashlib
import json
import tomllib
from dataclasses import dataclass, replace
from pathlib import Path
from typing import Any

from multidriver_swg.combined_event_identification.configuration import ConfigurationError
from multidriver_swg.dependence_modelling.selection_procedure import (
    DEFAULT_ROUTE,
    ROUTES,
    RouteFunction,
)
from multidriver_swg.event_frequency_assessment import multivariate
from multidriver_swg.event_frequency_assessment.checkpoint import read_event_definitions
from multidriver_swg.event_occurrence_modelling import count_routes
from multidriver_swg.marginal_distribution_fitting.chain_maps import ChainMapsError, refuse_rank_on_pre_refactor_side
from multidriver_swg.monte_carlo_design_storms.design_source import DesignSourceError
from multidriver_swg.monte_carlo_design_storms.sampling_config import SamplingConfigError
from multidriver_swg.run_configuration.main_configuration import (
    ComputeSystemTables,
    MainConfiguration,
    MainConfigurationError,
    require_registered_pairs,
)
from multidriver_swg.run_configuration.path_resolver import (
    PathKey,
    PathResolutionError,
    load_bindings,
    resolve,
    resolve_path_keys,
)
from multidriver_swg.run_configuration.provenance import ProvenanceError
from multidriver_swg.run_configuration.revision_gate import (
    DeclaredRevision,
    RevisionGateError,
    load_declared_revision,
    require_revision_gate,
    running_package_directory,
)
from multidriver_swg.run_configuration.routes import known_issue_report
from multidriver_swg.run_configuration.selection_artifact import (
    SelectionArtifact,
    SelectionArtifactError,
    load_selection,
)
from multidriver_swg.run_configuration.selection_update import update_selection
from multidriver_swg.workflow.design_graph import DESIGN_ROWS
from multidriver_swg.workflow.end_of_run import END_OF_RUN_RECORD
from multidriver_swg.workflow.graph import (
    GRAPH,
    SELECTION_STAGES,
    GraphLookupError,
    RuleSpec,
    downstream_of,
    rule_named,
)
from multidriver_swg.workflow.missing_computation import (
    MissingComputationError,
    RebuildPendingError,
    missing_computations,
    targets_no_stop_can_cut,
    update_rebuild_pending,
)
from multidriver_swg.workflow.requests import RequestError, resolve_requests
from multidriver_swg.workflow.run_graph import check_composition_of, graph_for_tables
from multidriver_swg.workflow.run_start import RUN_START_FILE, RunStart

# The declaration's fixed file name inside the project directory, as the configuration module's contract
# states it. The graph-start gate spells the same name for its own read; the two cannot share a constant
# without one of them importing the other, and each names the file the other reads.
REVISION_FILE = "toolkit_revision.toml"

# The attribution rule, named once because the shortened list names it explicitly: its inputs are computed
# from the list itself, so it is kept even when the branch it would read from is cut.
ATTRIBUTION_RULE = "method_attribution"

# The judgement state the run-start record names for each readiness the selection document can hold.
_JUDGEMENT_OF_READINESS = {"none": "kept-absent", "marginals": "marginals-selected", "complete": "present"}

# The two event-rule outputs whose rule bodies read the run's `[combined_event_identification]` table.
_EVENT_RULE_OUTPUTS = ("per_source_event_sets.json", "event_set.json")


class PreRunError(Exception):
    """The pre-run step refused the run: a check failed, or the list or the record could not be produced.

    One class for every refusal, because the command maps all of them to one band — the run did not start —
    and the message names the file or field the operator repairs.
    """


def compute_targets(readiness: str, delegated: bool) -> tuple[str, ...]:
    """Return the paths the run builds, from the two facts the shape names and nothing else.

    - `readiness` — how much of a selection the document HOLDS: one of `SELECTION_STAGES`. Its file existing
      is a weaker fact: a document of rulings alone exists, is the run's record of a pooling decision, and
      holds readiness `none`, which schedules nothing the judgement rows would read.
    - `delegated` — the configuration names an automatic-selection procedure. The pure function does not
      refuse it: it answers the branch the shape names — the list is NOT shortened — and the refusal of a
      configuration that names one belongs to `prepare_run`, which knows the toolkit provides none.

    A delegated choice targets every rule's declared outputs. Otherwise a row is built when its
    `selection_stage` is at or below `readiness` and every row that writes a file it reads is built too, so a
    row at stage `none` that reads a file only a judgement row writes is left out with it. The attribution
    rule reads nothing the table names and needs no stage, so it is always built. The end-of-run record is
    the LAST target of every list, because the final rule depends on every other target and nothing depends
    on it: a list without it would build every step and never produce the run's record.

    The list is in table order, so two runs' lists are comparable and a shortened run's `all` rule is built
    from the shortened list.

    The pure function deliberately takes no configuration, no path and no filesystem: the caller answers
    the two facts, and a test can drive every branch without an estate.
    """
    if readiness not in SELECTION_STAGES:
        raise PreRunError(
            f"readiness is {readiness!r}: the selection document's readiness is one of "
            f"{', '.join(repr(stage) for stage in SELECTION_STAGES)}"
        )
    rows = tuple(rule for rule in GRAPH if rule.name not in DESIGN_ROWS)
    return _targets_of(rows, readiness, delegated)


def _targets_of(rows: tuple[RuleSpec, ...], readiness: str, delegated: bool) -> tuple[str, ...]:
    """The target list of `compute_targets` over the rows of one run's table."""
    if delegated:
        return (*(f"{rule.name}/{output}" for rule in rows for output in rule.outputs), END_OF_RUN_RECORD)

    producers = {output: rule.name for rule in rows for output in rule.outputs}
    reached = SELECTION_STAGES.index(readiness)
    built: set[str] = set()
    for rule in rows:
        if SELECTION_STAGES.index(rule.selection_stage) > reached:
            continue
        if all(producers[read] in built for read in rule.reads if read in producers):
            built.add(rule.name)
    built.add(ATTRIBUTION_RULE)
    targets = [f"{rule.name}/{output}" for rule in rows if rule.name in built for output in rule.outputs]
    return (*targets, END_OF_RUN_RECORD)


@dataclass(frozen=True)
class _RerunPlan:
    """What one rerun list rebuilds against the run's targets: the checkpoints, the rows left stale, the rows to add."""

    checkpoints: tuple[str, ...]
    stale: tuple[str, ...]
    additions: tuple[str, ...]


def _rerun_plan(names: tuple[str, ...], targets: tuple[str, ...], table: tuple[RuleSpec, ...]) -> _RerunPlan:
    """Compute the rerun reach of `names` over `table` and the rows to add, as `_rerun_additions` states it.

    The engine plans again each time a checkpoint job runs, and a job planned again is rebuilt only when it
    is forced or when a job of the new plan updates one of its inputs. So a row rebuilt before a checkpoint
    reaches a row below that checkpoint only if the rebuilt row is itself listed or reached from a listed
    row that lies below the same checkpoints.
    """
    order = tuple(rule.name for rule in table)
    targeted = {target.split("/", 1)[0] for target in targets} & set(order)
    attribution = ATTRIBUTION_RULE if ATTRIBUTION_RULE in order else None

    # The closure: the listed rows and every row downstream of one of them (step 1).
    closure = set(names)
    for name in names:
        closure |= {rule.name for rule in downstream_of(name, table=table)}
    below_of = {rule.name: {row.name for row in downstream_of(rule.name, table=table)} for rule in table}

    # The rebuilt checkpoints, in table order (step 2).
    checkpoints = tuple(rule.name for rule in table if rule.checkpoint and rule.name in closure)

    # The rebuilt checkpoints a row lies below (step 3). The attribution row lies below all of them, and its
    # parents are every other targeted row, because its inputs are the run's target list.
    producers = {output: rule.name for rule in table for output in rule.outputs}
    parents = {rule.name: {producers[read] for read in rule.reads if read in producers} for rule in table}
    lies_below = {name: frozenset(c for c in checkpoints if name in below_of[c]) for name in order}
    if attribution is not None:
        parents[attribution] = targeted - {attribution}
        lies_below[attribution] = frozenset(checkpoints)

    def comparable(name: str) -> bool:
        """Whether `name` lies below, is, or lies above every rebuilt checkpoint."""
        if name == attribution:
            return True
        return all(name == c or name in below_of[c] or c in below_of[name] for c in checkpoints)

    # The rows the run must rebuild (step 4).
    must = {name for name in closure if name in targeted}
    if attribution is not None and attribution in targeted and (targeted - {attribution}) & closure:
        must.add(attribution)

    def rebuilt(added: list[str]) -> set[str]:
        """The rows the run rebuilds: the listed and added rows, then each row reached from a rebuilt row (step 5)."""
        done = set(names) | set(added)
        # Every pass that changes `done` adds a row of the table, so a pass beyond one per row finds nothing.
        for _ in range(len(order) + 1):
            changed = False
            for name in order:
                if name in done or not comparable(name):
                    continue
                if any(lies_below[parent] == lies_below[name] for parent in parents[name] & done):
                    done.add(name)
                    changed = True
            if not changed:
                break
        return done

    added: list[str] = []
    stale: tuple[str, ...] = ()
    # Every pass that finds a missing row appends one row of the table that no earlier pass appended, so the
    # pass after at most one append per row finds none and ends the loop.
    for _ in range(len(order) + 1):
        missing = tuple(name for name in order if name in must and name not in rebuilt(added))
        if not added:
            stale = missing
        if not missing:
            break
        added.append(missing[0])
    return _RerunPlan(checkpoints=checkpoints, stale=stale, additions=tuple(added))


def _rerun_additions(
    names: tuple[str, ...], targets: tuple[str, ...], *, table: tuple[RuleSpec, ...] | None = None
) -> tuple[str, ...]:
    """Return the rows to add to the rerun list `names` so that its rebuild reaches every row the run builds below the ones it names.

    `targets` is the run's target list and `table` the rows to walk, `GRAPH` when it is `None`; every
    ancestry question goes through `downstream_of`, the one walk the stop shares. A targeted row is a row
    whose name heads a path of `targets`. The steps, in order:

    1. The closure: the listed rows and every row downstream of one of them.
    2. The rebuilt checkpoints: the checkpoint rows in the closure.
    3. For each row, the rebuilt checkpoints it lies below. The attribution row lies below every rebuilt
       checkpoint, and its parents are every other targeted row.
    4. The rows the run must rebuild: every targeted row in the closure, and the attribution row when it is
       targeted and another targeted row is in the closure.
    5. The rows the run rebuilds: the listed rows, then, in table order, every row that reads the output of
       a row already rebuilt, lies below exactly the rebuilt checkpoints that row lies below, and is
       comparable with every rebuilt checkpoint (lies below it, is it, or lies above it).

    While a row of step 4 is missing from step 5 the first such row in table order is appended and step 5 is
    recomputed. The appended rows are returned in that order; an empty result admits the list. Comparability
    never fires on the shipped table, whose checkpoints lie on one chain with every other row; it covers a
    row beside a rebuilt checkpoint, which the engine may run before or after it, so that row is admitted
    only when listed.

    The boundary is the run's targets: a row the run does not build is not a row it must rebuild. Raises
    `GraphLookupError` for a listed name the table does not hold.
    """
    return _rerun_plan(names, targets, GRAPH if table is None else table).additions


def prepare_run(
    configuration: MainConfiguration,
    configuration_path: str | Path,
    *,
    stub_graph: bool = False,
    record_path: str | Path | None = None,
    update_pending: bool = True,
) -> RunStart:
    """Run the step: checks, one target list, one record; return the record it wrote.

    `record_path` places the run-start record somewhere other than the run output's fixed file name, and
    `update_pending=False` leaves the rebuild list for the engine job to bring up to date after it wins its
    run fence. A cluster start uses both so its checks only read shared files and its private writes stay
    inside the attempt's own folder.

    `configuration` is the validated configuration the command was given, and `configuration_path` is the
    path it was given at, resolved here to the absolute path the record carries. The run output, the
    project directory and the selection file are all resolved from the binding document the configuration
    names, so no path in this step comes from the process's working directory or environment.

    Raises `PreRunError` naming the file or field every refusal acts on: a binding document that cannot be
    read or does not bind one of the three keys; a projection whose revision declaration cannot be read; a
    revision gate refusal; a selection artifact the artifact's own reader refuses; a review setting whose run has
    no selection document; a configuration whose
    `judgement.automatic_selection` names a route the registry does not hold, or a procedure whose preconditions are
    unmet (a document with no marginal selection, an empty diagnostic record, a selection the procedure cannot make);
    a `[slurm]` request table the run's rule table cannot satisfy — a row name the graph does not hold,
    several CPUs for a row that cannot use them, or a request the one-allocation job leaves no room
    for after the engine's share — which `requests.resolve_requests` refuses and this step re-raises
    under its own class so the command reports one band;
    a configuration whose `[event_occurrence_modelling].count_route` names a count route the occurrence system's
    registry does not hold, and an `[event_frequency_assessment]` multivariate selector that names no entry of the
    event-frequency-assessment system's own registry, naming the field, the value and the registered names;
    a `pre_refactor_pairs` override naming a pair the registry does
    not hold, which the configuration module refuses and this step re-raises under its own class so the
    command reports one band; a `version_stacking.rerun_rules` name the rule table does not hold; a
    `version_stacking.rerun_rules` list whose rebuild would stop at a checkpoint and leave a row the run
    builds, or the method record, holding the previous run's outputs, which the message answers with the rows
    to add; a selection document that names the `rank` copula-input route in a run that selects the pre-refactor
    side of the copula-input pair, which the chain-maps check refuses with the value named; and an unwritable run
    output.

    The record names the selection path whenever the document exists, and its procedure outcome for the
    dependence decision is `called` when the delegated procedure wrote its result, `elected-not-called` when a
    procedure was elected but not called, and `interactive` when no procedure was elected; its judgement state
    follows the document's readiness: `present` for a complete selection, `marginals-selected` for marginal fits without
    a joint fit setting, and `kept-absent` for a document that holds no marginal selection, which is recorded
    with its path and the shortened list even if it holds frequency choices or pooling rulings. That is
    what lets a resumed run continue — the next preparation reads the document again, and one that now
    holds a fuller selection beside its rulings targets more of the graph.

    The record carries the configuration's four copied values: the compute-system tables, the seed and the
    side selection, which a rule body reads at job time, and `version_stacking.allow_mixed_versions`, which
    the end-of-run step reads. All four are copied rather than re-read later: a configuration edited between
    this step and a resumed parse must not change the values a job under the earlier parse reads. The rule
    list is not recorded: its one reader is the command, which reads the configuration at every invocation.
    It also carries the known-issue report of the count route the run selected, whose known issues are warned of
    once, here, as `RouteKnownIssueWarning`.
    """
    keys = _resolved_keys(configuration)
    run_output = keys["run_output"]
    project_directory = keys["project_directory"]
    selection_path = keys["selection"]

    selection_present = _selection_present(selection_path)
    if configuration.judgement.review and not selection_present:
        raise PreRunError(
            f"the configuration's judgement.review is true and the run has no selection document at "
            f"{selection_path}: a review stops at each judgement until its choice is confirmed on the evidence "
            "the run built, so a run with no selection document has no recorded choice to confirm; write the "
            "selection document or omit the review setting"
        )
    route_name = configuration.judgement.automatic_selection or DEFAULT_ROUTE
    if route_name not in ROUTES:
        raise PreRunError(
            f"the configuration's judgement.automatic_selection is {route_name!r}, which names no route that "
            f"chooses the joint fit setting: it is one of {', '.join(repr(name) for name in ROUTES)}; "
            "remove the field to keep the person-written selection"
        )
    procedure = ROUTES[route_name]

    count_route = configuration.compute_system_tables().event_occurrence_modelling.count_route
    if count_route is not None and count_route not in count_routes.ROUTES:
        raise PreRunError(
            f"the configuration's [event_occurrence_modelling].count_route is {count_route!r}, which names no "
            f"registered count route: it is one of {', '.join(repr(name) for name in count_routes.ROUTES)}; "
            f"remove the field to run the default route, {count_routes.DEFAULT_ROUTE!r}"
        )
    selected_routes = (count_routes.resolve_route(count_route),)

    tables = _prepare_assembly_products(configuration.compute_system_tables(), configuration)
    frequency_table = tables.event_frequency_assessment
    if frequency_table is not None:
        for field_name, registry in multivariate.REGISTRIES.items():
            selected = getattr(frequency_table, field_name)
            if selected not in registry:
                raise PreRunError(
                    f"the configuration's [event_frequency_assessment].{field_name} is {selected!r}, which names no "
                    f"registered multivariate route: it is one of "
                    f"{', '.join(repr(name) for name in registry)}; remove the field to run the default route, "
                    f"{next(iter(registry))!r}"
                )
    event_definitions = tables.combined_event_identification
    if event_definitions is not None:
        try:
            read_event_definitions(tables)
        except ConfigurationError as error:
            raise PreRunError(
                f"the configuration's [combined_event_identification] table is refused by the system's own reader, "
                f"so no row would read it: {error}"
            ) from error

    try:
        base = Path(configuration_path).resolve().parent
        check_composition_of(tables, base=base, seed=configuration.seed)
        graph = graph_for_tables(tables, base=base, seed=configuration.seed)
    except (DesignSourceError, SamplingConfigError, GraphLookupError) as error:
        raise PreRunError(
            f"the configuration's [monte_carlo_design_storms] table does not give a graph: {error}"
        ) from error

    try:
        resolve_requests(configuration, graph)
    except RequestError as error:
        raise PreRunError(str(error)) from error

    for name in configuration.version_stacking.rerun_rules:
        try:
            rule_named(name)
        except GraphLookupError as error:
            raise PreRunError(
                f"the configuration's version_stacking.rerun_rules names {name!r}, which is not a rule of the "
                f"workflow: {error}"
            ) from error

    side_selection = configuration.side_selection()
    try:
        require_registered_pairs(side_selection)
    except MainConfigurationError as error:
        raise PreRunError(str(error)) from error

    _require_declared_revision(project_directory)
    artifact = _require_selection_form(selection_path, present=selection_present)
    readiness = "none" if artifact is None else artifact.readiness
    delegated = False
    outcome = "interactive"
    if procedure is not None:
        delegated = _delegate(route_name, procedure, configuration, selection_path, run_output, readiness)
        outcome = "called" if delegated else "elected-not-called"
        if delegated:
            artifact = _require_selection_form(selection_path, present=True)
            readiness = "none" if artifact is None else artifact.readiness
    try:
        refuse_rank_on_pre_refactor_side(
            side_selection,
            None if artifact is None or artifact.copula_input is None else artifact.copula_input.copula_input_values,
        )
    except ChainMapsError as error:
        raise PreRunError(str(error)) from error
    rows_for_run = (
        graph
        if tables.monte_carlo_design_storms is not None or stub_graph
        else tuple(rule for rule in graph if rule.name not in DESIGN_ROWS)
    )
    targets = _targets_of(rows_for_run, readiness, delegated)
    if event_definitions is None and any(target.split("/", 1)[-1] in _EVENT_RULE_OUTPUTS for target in targets):
        raise PreRunError(
            "the configuration has no [combined_event_identification] table: the run's target list builds "
            "per_source_event_sets.json or event_set.json, and both rules read the run's event definitions from "
            "that table"
        )

    rerun_rules = configuration.version_stacking.rerun_rules
    rows_to_add = _rerun_additions(rerun_rules, targets, table=graph)
    if rows_to_add:
        plan = _rerun_plan(rerun_rules, targets, graph)
        raise PreRunError(
            f"the configuration's version_stacking.rerun_rules lists {', '.join(rerun_rules)}, and the rebuild "
            f"would stop at the checkpoint {', '.join(plan.checkpoints)}: the engine plans the rows below a "
            "checkpoint only once that checkpoint has run, so a row it rebuilds before the checkpoint does "
            f"not count there, and the run would leave {', '.join(plan.stale)} holding the previous run's "
            f"outputs and exit 0; add {', '.join(rows_to_add)} to version_stacking.rerun_rules"
        )

    if not isinstance(stub_graph, bool):
        raise PreRunError(
            f"prepare_run's stub_graph is {stub_graph!r}: it is true only when a test asks for the stub graph "
            "by name, and false for every other run"
        )
    if not stub_graph:
        uncut = targets_no_stop_can_cut(targets, graph)
        missing_now = missing_computations(uncut, graph)
        if missing_now:
            raise PreRunError(str(MissingComputationError(missing_now)))
        below_stop = tuple(name for name in missing_computations(targets, graph) if name not in set(missing_now))
        if below_stop:
            print("rows without a computation lie below a stop and may never run: " + ", ".join(below_stop))
        if update_pending:
            try:
                update_rebuild_pending(run_output, targets, graph)
            except (OSError, RebuildPendingError, ProvenanceError) as error:
                raise PreRunError(
                    f"the rebuild list cannot be written into the run output {run_output}: {error}"
                ) from error

    record = RunStart(
        main_configuration=str(Path(configuration_path).resolve()),
        targets=targets,
        selection=str(selection_path) if selection_present else None,
        judgement="delegated" if delegated else _JUDGEMENT_OF_READINESS[readiness],
        compute_system_tables=tables,
        seed=configuration.seed,
        side_selection=side_selection,
        allow_mixed_versions=configuration.version_stacking.allow_mixed_versions,
        procedure_outcome={"dependence": outcome},
        known_issues=known_issue_report(selected_routes),
        stub_graph=stub_graph,
        review=configuration.judgement.review,
    )
    destination = run_output / RUN_START_FILE if record_path is None else Path(record_path)
    try:
        record.write(destination)
    except OSError as error:
        raise PreRunError(f"the run-start record cannot be written to {destination}: {error}") from error
    return record


# The published files of the run output that a procedure reads, as the target list names them.
_DIAGNOSTIC_RECORD = ("dependence_diagnostics", "dependence_diagnostics.json")
_ACCEPTED_MARGINALS = ("marginal_acceptance", "accepted_marginals.json")
_COPULA_INPUT = ("marginal_acceptance", "copula_input.json")


def _delegate(
    route_name: str,
    procedure: RouteFunction,
    configuration: MainConfiguration,
    selection_path: Path,
    run_output: Path,
    readiness: str,
) -> bool:
    """Complete the selection document with `procedure` when it can, and say whether it did.

    A `complete` document is used as it stands and a `marginals` document with no diagnostic record in the run
    output is left for the run to build the diagnostics from, so both answer False and nothing is written. A
    document holding no marginal selection is refused, because the procedure chooses the joint fit setting only.
    A `marginals` document with the record is completed and written back, and the answer is True.
    """
    if readiness == "complete":
        return False
    if readiness == "none":
        raise PreRunError(
            f"the configuration's judgement.automatic_selection names the procedure {route_name!r}, and the "
            f"selection document {selection_path} holds no marginal selection: the marginals must be chosen "
            "first, because the procedure chooses the joint fit setting only"
        )
    record_path = run_output.joinpath(*_DIAGNOSTIC_RECORD)
    if not record_path.is_file():
        return False
    try:
        raw = record_path.read_bytes()
        records = json.loads(raw)
    except (OSError, UnicodeDecodeError, json.JSONDecodeError) as error:
        raise PreRunError(f"the diagnostic record {record_path} cannot be read as JSON: {error}") from error
    if not isinstance(records, dict) or not records:
        raise PreRunError(
            f"the diagnostic record {record_path} holds no event class, so the procedure {route_name!r} has "
            "nothing to rank: the diagnostics body is not registered yet, and the record it writes is empty"
        )
    document: dict[str, Any] = tomllib.loads(selection_path.read_text(encoding="utf-8"))
    diagnostics_evidence = ("/".join(_DIAGNOSTIC_RECORD), hashlib.sha256(raw).hexdigest())
    try:
        replacements = procedure(
            records,
            document,
            accepted_marginals=run_output.joinpath(*_ACCEPTED_MARGINALS),
            copula_input=run_output.joinpath(*_COPULA_INPUT),
            seed=configuration.seed,
            diagnostics_evidence=diagnostics_evidence,
        )
        update_selection(selection_path, replacements)
    except (ValueError, OSError, SelectionArtifactError) as error:
        raise PreRunError(
            f"the procedure {route_name!r} could not complete the selection document {selection_path}: {error}"
        ) from error
    return True


def _resolved_keys(configuration: MainConfiguration) -> dict[str, Path]:
    """Load the binding document and resolve the three fixed keys, refusing a document or key that fails.

    The resolution is `resolve_path_keys`, the path resolver's own; this wraps its one refusal class in
    this step's, naming the document.
    """
    bindings_path = Path(configuration.estate_root) / configuration.bindings
    try:
        keys = resolve_path_keys(configuration)
    except PathResolutionError as error:
        raise PreRunError(
            f"the binding document {bindings_path} cannot be read, or does not bind one of this project's "
            f"three path keys: {error}"
        ) from error
    return keys


def _prepare_assembly_products(tables: ComputeSystemTables, configuration: MainConfiguration) -> ComputeSystemTables:
    """Return `tables` with each assembly product's `resolved_path` and `sha256` written, or `tables` when the run has none.

    The path key of each product resolves through the binding document the run's three fixed keys resolve
    through, and the digest is that of the file's bytes, so the run-start record states which file and which
    bytes the pre-selection rule must read. A document that cannot be read, a key the document does not bind
    and a file that cannot be read are refused naming the document or the product.
    """
    table = tables.observed_record_assembly
    if table is None:
        return tables
    bindings_path = Path(configuration.estate_root) / configuration.bindings
    try:
        bindings = load_bindings(bindings_path)
    except (PathResolutionError, OSError, UnicodeDecodeError) as error:
        raise PreRunError(f"the binding document {bindings_path} cannot be read: {error}") from error
    prepared = {}
    for key, product in table.products.items():
        where = f"observed_record_assembly.products.{key}"
        try:
            path = resolve(PathKey.parse(product.path_key), bindings, bindings_path)
            digest = hashlib.sha256(path.read_bytes()).hexdigest()
        except PathResolutionError as error:
            raise PreRunError(
                f"the path key {product.path_key!r} of field '{where}.path_key' is not bound by the binding "
                f"document {bindings_path}: {error}"
            ) from error
        except OSError as error:
            raise PreRunError(
                f"the file the path key {product.path_key!r} of field '{where}.path_key' resolves to cannot be "
                f"read: {error}"
            ) from error
        prepared[key] = replace(product, resolved_path=str(path), sha256=digest)
    return replace(tables, observed_record_assembly=replace(table, products=prepared))


def _selection_present(selection_path: Path) -> bool:
    """Whether the selection artifact's file exists, refusing a path the filesystem cannot inspect.

    `Path.is_file` answers False for a missing file, but it RAISES for some names: a component longer than
    the filesystem's limit, a permission fault on a directory on the way. Each of those is a fact about the
    PATH rather than a run without a selection, so every `OSError` becomes this step's refusal naming the
    path — reading one as "no selection" would build the shortened graph for a run whose artifact exists and
    could not be looked at. A name under a regular file raises nothing and is read as an absent selection.
    """
    try:
        return selection_path.is_file()
    except OSError as error:
        raise PreRunError(f"the selection artifact's path {selection_path} cannot be inspected: {error}") from error


def _require_declared_revision(project_directory: Path) -> DeclaredRevision:
    """Read the project's revision declaration and run the gate's three checks against it."""
    try:
        declared = load_declared_revision(project_directory / REVISION_FILE)
    except (RevisionGateError, OSError, UnicodeDecodeError) as error:
        raise PreRunError(
            f"the project directory {project_directory} holds no readable {REVISION_FILE}: {error}"
        ) from error
    try:
        require_revision_gate(running_package_directory(), declared)
    except RevisionGateError as error:
        raise PreRunError(str(error)) from error
    return declared


def _require_selection_form(selection_path: Path, *, present: bool) -> SelectionArtifact | None:
    """Validate the selection artifact's form when the run has one, and return the artifact it read.

    `None` when the run has no document at all. A document that EXISTS is always validated, whatever it
    holds, and one holding rulings alone is a valid document: its artifact answers `readiness` `none`, which
    is what the caller needs in order to shorten the target list while still recording the
    path the run's stop reads a ruling from. A reader refusal is this step's refusal, so a document that
    is not the form stops the run rather than being read optimistically.
    """
    if not present:
        return None
    try:
        return load_selection(selection_path)
    except (SelectionArtifactError, OSError, UnicodeDecodeError) as error:
        raise PreRunError(
            f"the selection artifact {selection_path} is not the form this toolkit reads: {error}"
        ) from error
