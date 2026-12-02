"""The pre-run step: check what other systems own, compute the target list once, and write the run-start record.

The command runs this before it starts an engine. Three jobs, in the order the run's definition states:

1. **The checks other systems own.** The binding document and the three path keys it must bind, through the
   path resolver; then the pair registry the configuration's side override is checked against; then the
   revision gate's three checks — the running package belongs to a checkout, the checkout's commit is the
   one the project declares, and the checkout is clean; then the selection artifact's form, when the run
   has one. Both callers of those mechanisms exist because a parse-time gate cannot run before `sbatch`: a
   dirty tree must refuse here, at band 2, rather than queue an allocation whose engine refuses at parse.
2. **The target list, computed ONCE** from the rule table and three facts: whether the selection document
   HOLDS a selection — a document of rulings alone does not, and its file existing is a different fact —
   whether the configuration names an automatic-selection procedure, and which rows read the selection.
   One list is computed and then written into the record, so the step that prepares a run and the engine
   that runs it cannot disagree about what the run builds. The run's end-of-run record is the last target
   in every branch: the final rule depends on every other target of the list and nothing depends on it,
   so a list that omitted it would build every step and never close the run.
3. **The run-start record**, written into the run output the configuration resolves, in the form the
   graph-start gate reads at every parse.

The surface is three names: `prepare_run`, which performs the step and returns the record it wrote;
`compute_targets`, the pure function the step calls once; and `PreRunError`, the one class every refusal
arrives under.

The target list's three branches are the whole of the cut, and each is stated in the shape: a document
holding a marginal selection builds every rule's declared outputs; a document that holds no marginal
selection — absent, or present with pooling rulings or frequency choices alone — with the judgement kept builds every rule that neither reads the selection nor is
downstream of one, plus the attribution row; and a configuration naming an automatic-selection procedure is
refused, because the toolkit provides no such procedure and a list computed for one would claim a choice
nothing can make. The record names the selection path whenever the document exists, so a run that stopped
for want of a ruling is still told which document to write it into, while its judgement state and target
list follow the selection the document holds.

Nothing here prompts, sleeps or waits: the step either finishes with a record or raises, and the command
turns the raise into its refusal band. Every refusal is a `PreRunError` naming the file or field its
repair acts on, because the command's report is the operator's only channel.

Not established: that the targets it computes can be built, that the estate's directories exist beyond the
run output it writes into, or that the engine will accept the record. The graph-start gate re-reads the
record and re-runs the revision checks, and the engine is the judge of the targets.
"""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path

from multidriver_swg.run_configuration.main_configuration import (
    PATH_KEY_KINDS,
    MainConfiguration,
    MainConfigurationError,
    require_registered_pairs,
)
from multidriver_swg.run_configuration.path_resolver import (
    PathResolutionError,
    load_bindings,
    resolve,
)
from multidriver_swg.run_configuration.revision_gate import (
    DeclaredRevision,
    RevisionGateError,
    load_declared_revision,
    require_revision_gate,
    running_package_directory,
)
from multidriver_swg.run_configuration.selection_artifact import (
    SelectionArtifact,
    SelectionArtifactError,
    load_selection,
)
from multidriver_swg.workflow.end_of_run import END_OF_RUN_RECORD
from multidriver_swg.workflow.graph import (
    GRAPH,
    GraphLookupError,
    RuleSpec,
    downstream_of,
    judgement_rules,
    rule_named,
)
from multidriver_swg.workflow.run_start import RUN_START_FILE, RunStart

# The declaration's fixed file name inside the project directory, as the configuration module's contract
# states it. The graph-start gate spells the same name for its own read; the two cannot share a constant
# without one of them importing the other, and each names the file the other reads.
REVISION_FILE = "toolkit_revision.toml"

# The attribution rule, named once because the shortened list names it explicitly: its inputs are computed
# from the list itself, so it is kept even when the branch it would read from is cut.
ATTRIBUTION_RULE = "method_attribution"


class PreRunError(Exception):
    """The pre-run step refused the run: a check failed, or the list or the record could not be produced.

    One class for every refusal, because the command maps all of them to one band — the run did not start —
    and the message names the file or field the operator repairs.
    """


def compute_targets(*, selection_present: bool, delegated: bool) -> tuple[str, ...]:
    """Return the paths the run builds, from the three facts the shape names and nothing else.

    - `selection_present` — the selection document HOLDS a selection. Its file existing is a weaker fact:
      a document of rulings alone exists, is the run's record of a pooling decision, and still schedules
      nothing the judgement rows would read.
    - `delegated` — the configuration names an automatic-selection procedure. The pure function does not
      refuse it: it answers the branch the shape names — the list is NOT shortened — and the refusal of a
      configuration that names one belongs to `prepare_run`, which knows the toolkit provides none.

    A held selection, or a delegated choice, targets every rule's declared outputs. A document holding
    none, with the judgement kept, targets every rule that neither reads the selection nor is downstream
    of a reader, plus the attribution rule's output, whose inputs are that list. The end-of-run record is
    the LAST target of both lists, because the final rule depends on every other target and nothing
    depends on it: a list without it would build every step and never produce the run's record.

    The list is in table order, so two runs' lists are comparable and a shortened run's `all` rule is built
    from the shortened list.

    The pure function deliberately takes no configuration, no path and no filesystem: the caller answers
    the two booleans, and a test can drive both branches without an estate.
    """
    all_targets = tuple(f"{rule.name}/{output}" for rule in GRAPH for output in rule.outputs)
    if selection_present or delegated:
        return (*all_targets, END_OF_RUN_RECORD)

    excluded = {rule.name for rule in judgement_rules()}
    for reader in tuple(excluded):
        excluded |= {rule.name for rule in downstream_of(reader)}

    kept = [rule for rule in GRAPH if rule.name not in excluded]
    targets = [f"{rule.name}/{output}" for rule in kept for output in rule.outputs]
    attribution = rule_named(ATTRIBUTION_RULE)
    targets.extend(
        f"{attribution.name}/{output}"
        for output in attribution.outputs
        if f"{attribution.name}/{output}" not in targets
    )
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


def prepare_run(configuration: MainConfiguration, configuration_path: str | Path) -> RunStart:
    """Run the step: checks, one target list, one record; return the record it wrote.

    `configuration` is the validated configuration the command was given, and `configuration_path` is the
    path it was given at, resolved here to the absolute path the record carries. The run output, the
    project directory and the selection file are all resolved from the binding document the configuration
    names, so no path in this step comes from the process's working directory or environment.

    Raises `PreRunError` naming the file or field every refusal acts on: a binding document that cannot be
    read or does not bind one of the three keys; a projection whose revision declaration cannot be read; a
    revision gate refusal; a selection artifact the artifact's own reader refuses; a configuration that
    names an automatic-selection procedure; a `pre_refactor_pairs` override naming a pair the registry does
    not hold, which the configuration module refuses and this step re-raises under its own class so the
    command reports one band; a `version_stacking.rerun_rules` name the rule table does not hold; a
    `version_stacking.rerun_rules` list whose rebuild would stop at a checkpoint and leave a row the run
    builds, or the method record, holding the previous run's outputs, which the message answers with the rows
    to add; and an unwritable run output.

    The record names the selection path whenever the document exists, and its judgement state is `present`
    only when that document HOLDS a marginal selection: a document that holds no marginal selection is
    recorded with its path and the shortened list, even if it holds frequency choices or pooling rulings. That is
    what lets a resumed run continue — the next preparation reads the document again, and one that now
    holds a selection beside its rulings targets the whole graph.

    The record carries the configuration's four copied values: the compute-system tables, the seed and the
    side selection, which a rule body reads at job time, and `version_stacking.allow_mixed_versions`, which
    the end-of-run step reads. All four are copied rather than re-read later: a configuration edited between
    this step and a resumed parse must not change the values a job under the earlier parse reads. The rule
    list is not recorded: its one reader is the command, which reads the configuration at every invocation.
    """
    keys = _resolved_keys(configuration)
    run_output = keys["run_output"]
    project_directory = keys["project_directory"]
    selection_path = keys["selection"]

    selection_present = _selection_present(selection_path)
    delegated = configuration.judgement.automatic_selection is not None
    if delegated:
        raise PreRunError(
            f"the configuration's judgement.automatic_selection names the procedure "
            f"{configuration.judgement.automatic_selection!r}, and this toolkit provides no such procedure: "
            "the interactive decision surfaces are the design's to provide, so a run that would delegate the "
            "model choice cannot be prepared; remove the field to keep the judgement stage"
        )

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
    holds_selection = artifact is not None and artifact.holds_selection
    targets = compute_targets(selection_present=holds_selection, delegated=False)

    rerun_rules = configuration.version_stacking.rerun_rules
    rows_to_add = _rerun_additions(rerun_rules, targets)
    if rows_to_add:
        plan = _rerun_plan(rerun_rules, targets, GRAPH)
        raise PreRunError(
            f"the configuration's version_stacking.rerun_rules lists {', '.join(rerun_rules)}, and the rebuild "
            f"would stop at the checkpoint {', '.join(plan.checkpoints)}: the engine plans the rows below a "
            "checkpoint only once that checkpoint has run, so a row it rebuilds before the checkpoint does "
            f"not count there, and the run would leave {', '.join(plan.stale)} holding the previous run's "
            f"outputs and exit 0; add {', '.join(rows_to_add)} to version_stacking.rerun_rules"
        )

    record = RunStart(
        main_configuration=str(Path(configuration_path).resolve()),
        targets=targets,
        selection=str(selection_path) if selection_present else None,
        judgement="present" if holds_selection else "kept-absent",
        compute_system_tables=configuration.compute_system_tables(),
        seed=configuration.seed,
        side_selection=side_selection,
        allow_mixed_versions=configuration.version_stacking.allow_mixed_versions,
    )
    try:
        record.write(run_output / RUN_START_FILE)
    except OSError as error:
        raise PreRunError(
            f"the run-start record cannot be written into the run output {run_output}: {error}"
        ) from error
    return record


def _resolved_keys(configuration: MainConfiguration) -> dict[str, Path]:
    """Load the binding document and resolve the three fixed keys, refusing a document or key that fails.

    The document's reader covers the document's FORM; a missing document and a document that is not UTF-8
    reach here as the operating system's and the codec's exceptions, so all three are caught and become
    this step's one refusal naming the document.
    """
    bindings_path = Path(configuration.estate_root) / configuration.bindings
    try:
        bindings = load_bindings(bindings_path)
        keys = {kind: resolve(configuration.path_key(kind), bindings, bindings_path) for kind in PATH_KEY_KINDS}
    except (PathResolutionError, OSError, UnicodeDecodeError) as error:
        raise PreRunError(
            f"the binding document {bindings_path} cannot be read, or does not bind one of this project's "
            f"three path keys: {error}"
        ) from error
    return keys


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
    holds, and one holding rulings alone is a valid document: its artifact answers `holds_selection`
    false, which is what the caller needs in order to shorten the target list while still recording the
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
