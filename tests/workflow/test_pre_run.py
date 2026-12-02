"""Check the pre-run step: the target list's three branches, the checks it runs, and the record it writes.

Each check is written against a form the defect takes when the step stops being one list and one record: a
target list that is recomputed per caller and so can differ between the record and the engine, a selection
that is judged present without its form being read, a delegation accepted because no list has to be
shortened, and a check reordered so the operator repairs the wrong file. The pure function is driven
directly on both branches, and the step itself is driven over a committed copy and a full estate, because
the checks it runs are the other systems' mechanisms and a mocked one would let a mis-wired call pass.

Every check names the wrong implementation it is red under, because a check that cannot fail for the reason
it claims constrains nothing.
"""

from __future__ import annotations

import inspect
from dataclasses import dataclass
from pathlib import Path

import pytest

import multidriver_swg.workflow.pre_run as pre_run
from multidriver_swg.run_configuration.main_configuration import MainConfiguration
from multidriver_swg.workflow.end_of_run import END_OF_RUN_RECORD
from multidriver_swg.workflow.graph import GRAPH, RuleSpec
from multidriver_swg.workflow.pre_run import PreRunError, compute_targets, prepare_run
from multidriver_swg.workflow.run_start import RUN_START_FILE, read_run_start
from tests.workflow.conftest import ToolkitCopy

PROJECT = "smoke.run"

# The paths an absent selection with the judgement kept builds: the four rows before the fit, the fit
# itself, the attribution rule, and the end-of-run record last, in table order. Hand-computed from the
# table, not from the implementation.
KEPT_TARGETS = (
    "observed_record_pre_selection/pre_selection.json",
    "per_source_event_selection/per_source_event_sets.json",
    "observed_record_licence/licence.json",
    "observed_record_assembly/observed_record.json",
    "event_frequency_fit/exceedance_fits.json",
    "method_attribution/method_citations.json",
    "method_attribution/citation_section.html",
    END_OF_RUN_RECORD,
)

ALL_TARGETS = tuple(f"{rule.name}/{output}" for rule in GRAPH for output in rule.outputs) + (END_OF_RUN_RECORD,)

# A selection document the artifact's own reader admits: two marginals of one event class, one edge's
# family, and a non-empty stamp. Its content is irrelevant to this step, which reads only its FORM.
VALID_SELECTION = """rule = "modelled-selection:3"
selection = ["compound.rainfall_depth.gamma.identity", "compound.surge_height.lognormal.identity"]

[copula_input]
copula_input_values = "rank"

[[dependence]]
event_class = "compound"
marginals = ["compound.rainfall_depth.gamma.identity", "compound.surge_height.lognormal.identity"]
structure = "d-vine"
copula_families = ["gaussian"]

[stamp.inputs]
source = "test"

[stamp.seeds.swg]
run_seed = 1
spawn_key = [458101277, 1142124451]
wildcards = {}
bit_generator = "PCG64"
extensions = []

[stamp.identities.swg]
system = "swg"
implementation = "vine"
code_version = "0"
package_versions = { numpy = "2.4.6" }
"""


@dataclass(frozen=True)
class _Estate:
    """The three keys' directories and files, the declaration, and the configuration."""

    root: Path
    project_directory: Path
    configuration: Path
    bindings: Path
    run_output: Path
    selection: Path


def _estate(tmp_path: Path, toolkit: ToolkitCopy, *, bind_selection: bool = True) -> _Estate:
    """Write a full estate: a binding document for all three keys, the declaration, and the configuration."""
    root = tmp_path / "estate"
    project_directory = root / "projects" / "smoke"
    project_directory.mkdir(parents=True)
    (root / "config").mkdir(parents=True)
    run_output = tmp_path / "run"
    run_output.mkdir()
    selection = project_directory / "selection.toml"

    bindings = root / "config" / "paths_test.toml"
    lines = [
        'rule = "path-bindings:1"',
        "",
        "[paths]",
        f'"{PROJECT}.project_directory" = "{project_directory}"',
        f'"{PROJECT}.run_output" = "{run_output}"',
    ]
    if bind_selection:
        lines.append(f'"{PROJECT}.selection" = "{selection}"')
    bindings.write_text("\n".join(lines) + "\n", encoding="utf-8")

    (project_directory / "toolkit_revision.toml").write_text(
        f'rule = "toolkit-revision:1"\ncommit = "{toolkit.commit}"\n', encoding="utf-8"
    )

    configuration = root / "config" / "run.toml"
    configuration.write_text(
        'rule = "main-configuration:1"\n'
        f'estate_root = "{root}"\n'
        'bindings = "config/paths_test.toml"\n'
        f'project = "{PROJECT}"\n'
        'mode = "local"\n'
        "seed = 12345\n\n[local]\ncores = 1\n"
        "\n[marginal_distribution_fitting]\n"
        'fit_metric_set = "legacy-scales"\n'
        'gof_pvalue_calibration = "legacy-screen"\n'
        "pvalue_thresholds = [0.05, 0.1]\n",
        encoding="utf-8",
    )

    return _Estate(
        root=root,
        project_directory=project_directory,
        configuration=configuration,
        bindings=bindings,
        run_output=run_output,
        selection=selection,
    )


def _prepare(monkeypatch: pytest.MonkeyPatch, toolkit: ToolkitCopy, estate: _Estate):
    """Run the step as the command would, with the revision gate's package pointed at the committed copy."""
    monkeypatch.setattr(pre_run, "running_package_directory", lambda: toolkit.package)
    return prepare_run(MainConfiguration.load(estate.configuration), estate.configuration)


def test_the_pure_target_function_takes_exactly_the_two_facts() -> None:
    """Property: `compute_targets`'s parameters are exactly `selection_present` and `delegated`, both keyword-only.

    Class: the function's signature.
    Why it is required: the function is the one place the cut is made, and the shape says it takes the
    delegation as an argument; a third parameter — a configuration, a path, a directory — would make the
    branch a function of machine state the record cannot show.
    What kills it: adding a parameter, or making either one positional-only-hidden by a default.
    Second correct implementation: none — the signature is the contract, and any extra operand is red.
    """
    parameters = inspect.signature(compute_targets).parameters

    assert tuple(parameters) == ("selection_present", "delegated")
    assert all(parameter.kind is inspect.Parameter.KEYWORD_ONLY for parameter in parameters.values())


def test_an_absent_selection_keeps_the_pre_choice_rows_and_the_attribution_row() -> None:
    """Property: `compute_targets(selection_present=False, delegated=False)` is exactly the kept rows' outputs plus the attribution row's.

    Class: the kept-absent branch, over the stub graph's seventeen rows.
    Why it is required: this is the cut the run makes when no selection exists — every rule that neither
    reads the selection nor is downstream of a reader, plus the row whose inputs are that list — and a
    wrong cut either strands a rule or builds the judgement branch with nothing to read.
    What kills it: keeping a consumer row (6, 10, 11, 12, 13 or 15), keeping a row downstream of one
    (7, 8, 9, 14 or 16), or forgetting the attribution row.
    Second correct implementation: an excluded-set computation from the graph's own functions; the same
    eight paths result.
    """
    targets = compute_targets(selection_present=False, delegated=False)

    assert targets == KEPT_TARGETS
    for excluded in (
        "combined_event_identification/event_set.json",
        "marginal_distribution_fitting/candidate_marginals.json",
        "event_occurrence_modelling/occurrence_model.json",
        "interactive_decision_support/decision_views.html",
        "marginal_acceptance/accepted_marginals.json",
        "dependence_modelling/joint_model.json",
        "timeseries_synthesis/synthetic_forcing.json",
        "event_frequency_labelling/univariate_labels.json",
        "boundary_condition_output/boundary_conditions.json",
        "generator_validation/validation_results.json",
        "monte_carlo_design_storms/design_storm_realizations.json",
    ):
        assert excluded not in targets


@pytest.mark.parametrize(
    ("selection_present", "delegated"),
    [(True, False), (False, True), (True, True)],
    ids=["selection", "delegation", "both"],
)
def test_a_present_selection_or_a_delegation_targets_the_whole_graph(selection_present: bool, delegated: bool) -> None:
    """Property: either fact targets every rule's declared outputs, in table order.

    Class: the three fact combinations that do not shorten the list.
    Why it is required: a present selection is read by the judgement rows, so the branch must build; and a
    delegation is not shortened by the shape's own wording, even though the step refuses one today.
    What kills it: shortening whenever the selection file is missing, regardless of the delegation fact.
    Second correct implementation: returning the full list before any branch is read; the same
    twenty-one paths result.
    """
    assert compute_targets(selection_present=selection_present, delegated=delegated) == ALL_TARGETS


def test_the_target_list_is_deterministic_for_the_same_facts() -> None:
    """Property: two calls with the same facts return equal tuples, and the list is in table order.

    Class: both branches, called twice each.
    Why it is required: the list is written into the record and compared by the engine's `all` rule; an
    unordered or set-derived result would make two runs of the same facts differ.
    What kills it: deriving the order from a set or a mapping.
    Second correct implementation: any table-order traversal; the equality and the order both hold.
    """
    for facts in ({"selection_present": False, "delegated": False}, {"selection_present": True, "delegated": False}):
        first = compute_targets(**facts)
        second = compute_targets(**facts)
        assert first == second
        assert len(first) == len(set(first))
        assert list(first) == sorted(first, key=ALL_TARGETS.index)


def test_a_conforming_run_writes_a_kept_absent_record_with_the_shortened_targets(
    tmp_path: Path, toolkit_copy: ToolkitCopy, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Property: with no selection, the step writes the record into the run output, and the record it wrote reads back equal to the one it returned.

    Class: a full estate over a committed copy, with no selection file.
    Why it is required: the record is the engine's only statement of what to build; a field the write
    loses, or a record written somewhere the engine does not read, makes the run build nothing.
    What kills it: writing before the targets are computed, writing to the process's working directory, or
    recording a relative configuration path.
    Second correct implementation: writing through any writer that produces the same object; the reader is
    the comparison.
    """
    estate = _estate(tmp_path, toolkit_copy)

    record = _prepare(monkeypatch, toolkit_copy, estate)

    written = read_run_start(estate.run_output / RUN_START_FILE)
    assert written == record
    assert record.targets == KEPT_TARGETS
    assert record.judgement == "kept-absent"
    assert record.selection is None
    path = Path(record.main_configuration)
    assert path.is_absolute()
    assert path == estate.configuration.resolve()


def test_a_present_selection_is_validated_and_the_whole_graph_is_targeted(
    tmp_path: Path, toolkit_copy: ToolkitCopy, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Property: with a conforming selection file, the step targets the whole graph and records the selection's absolute path and the `present` state.

    Class: a conforming selection document at the key's path.
    Why it is required: an artifact that HOLDS a selection means the judgement rows can run — a document of
    rulings alone exists at the same path and does not — and the record must say which artifact the run
    consumes; a boolean would lose the path a reader needs.
    What kills it: recording `None` whenever no branch reads the file, or shortening the list anyway.
    Second correct implementation: the same facts answered from the artifact the reader returned; the same
    twelve targets and the same record fields.
    """
    estate = _estate(tmp_path, toolkit_copy)
    estate.selection.write_text(VALID_SELECTION, encoding="utf-8")

    record = _prepare(monkeypatch, toolkit_copy, estate)

    assert record.targets == ALL_TARGETS
    assert record.judgement == "present"
    assert record.selection == str(estate.selection)


def test_a_malformed_selection_is_refused_naming_it(
    tmp_path: Path, toolkit_copy: ToolkitCopy, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Property: a selection file the artifact's reader refuses stops the step with `PreRunError` naming the file, and no record is written.

    Class: a document declaring another version.
    Why it is required: the shape makes a reader refusal a refusal of the RUN, because a run that consumed
    an unvalidated selection would model something no one chose.
    What kills it: deciding presence from the file's existence and never reading its form.
    Second correct implementation: calling the reader's loader anywhere before the record write; the same
    refusal and the same absent record result.
    """
    estate = _estate(tmp_path, toolkit_copy)
    estate.selection.write_text('rule = "modelled-selection:2"\n', encoding="utf-8")

    with pytest.raises(PreRunError) as caught:
        _prepare(monkeypatch, toolkit_copy, estate)

    assert str(estate.selection) in str(caught.value)
    assert not (estate.run_output / RUN_START_FILE).exists()


def test_a_configuration_naming_a_procedure_is_refused_naming_it(
    tmp_path: Path, toolkit_copy: ToolkitCopy, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Property: an `automatic_selection` procedure stops the step, and the message names the procedure and says none is provided.

    Class: a configuration whose `[judgement]` names a procedure.
    Why it is required: the toolkit provides no procedure, so a run prepared for one would claim a choice
    nothing can make; the operator needs to know the field's value was read and is the blocker.
    What kills it: computing the full list and writing the record for a delegation.
    Second correct implementation: refusing before the target computation or after it; the same class and
    the same named value arrive.
    """
    estate = _estate(tmp_path, toolkit_copy)
    estate.configuration.write_text(
        estate.configuration.read_text(encoding="utf-8").replace(
            "[local]", '[judgement]\nautomatic_selection = "nearest"\n\n[local]'
        ),
        encoding="utf-8",
    )

    with pytest.raises(PreRunError) as caught:
        _prepare(monkeypatch, toolkit_copy, estate)

    message = str(caught.value)
    assert "'nearest'" in message
    assert "provides no such procedure" in message
    assert not (estate.run_output / RUN_START_FILE).exists()


def test_an_unbound_key_is_refused_naming_the_binding_document(
    tmp_path: Path, toolkit_copy: ToolkitCopy, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Property: a binding document missing the selection key stops the step, naming the document and the key.

    Class: the estate's binding document with the selection key removed.
    Why it is required: the three keys are the step's whole route to the files it checks; a resolver that
    defaulted one would read a file no machine bound.
    What kills it: catching the resolver's refusal and continuing, or resolving only the keys the
    judgement branch needs.
    Second correct implementation: resolving the keys in any order; the same key is reported missing.
    """
    estate = _estate(tmp_path, toolkit_copy, bind_selection=False)

    with pytest.raises(PreRunError) as caught:
        _prepare(monkeypatch, toolkit_copy, estate)

    message = str(caught.value)
    assert str(estate.bindings) in message
    assert "selection" in message


def test_a_dirty_checkout_or_a_differing_declaration_stops_the_step(
    tmp_path: Path, toolkit_copy: ToolkitCopy, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Property: the revision gate's checks run in this step, so an untracked file and a declaration naming another commit each raise `PreRunError`.

    Class: the committed copy with one untracked file, and the same copy with its declaration replaced.
    Why it is required: the command must refuse at band 2 before submitting an allocation whose engine
    would refuse at parse; a step that skipped the gate would queue the work and fail later.
    What kills it: writing the record before the gate, or relying on the engine's parse-time gate alone.
    Second correct implementation: the composed gate or its three checks in their order; both cases refuse.
    """
    estate = _estate(tmp_path, toolkit_copy)
    (toolkit_copy.root / "untracked_module.py").write_text("value = 1\n", encoding="utf-8")

    with pytest.raises(PreRunError) as dirty:
        _prepare(monkeypatch, toolkit_copy, estate)
    assert "untracked_module.py" in str(dirty.value)

    (toolkit_copy.root / "untracked_module.py").unlink()
    (estate.project_directory / "toolkit_revision.toml").write_text(
        'rule = "toolkit-revision:1"\ncommit = "' + "0" * 40 + '"\n', encoding="utf-8"
    )

    with pytest.raises(PreRunError) as mismatch:
        _prepare(monkeypatch, toolkit_copy, estate)
    assert "0" * 40 in str(mismatch.value)
    assert toolkit_copy.commit in str(mismatch.value)
    assert not (estate.run_output / RUN_START_FILE).exists()


def test_an_unwritable_run_output_is_refused_naming_it(
    tmp_path: Path, toolkit_copy: ToolkitCopy, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Property: a run output that does not exist stops the step with `PreRunError` naming the directory, rather than an interpreter error.

    Class: a resolved run output removed before the step runs.
    Why it is required: the command reports one class for every refusal it did not start the run for, and
    a raw `FileNotFoundError` would escape as a traceback naming a temp path.
    What kills it: letting `Path.write_text`'s error out of the step.
    Second correct implementation: creating the directory, or checking it first; the shape's run output is
    the resolver's to locate and the step's to write into, and this implementation refuses.
    """
    estate = _estate(tmp_path, toolkit_copy)
    estate.run_output.rmdir()

    with pytest.raises(PreRunError) as caught:
        _prepare(monkeypatch, toolkit_copy, estate)

    assert str(estate.run_output) in str(caught.value)


def test_the_module_docstring_states_the_three_jobs_and_names_its_entry_points() -> None:
    """Property: the module docstring states the checks, the once-computed list and the record, and names `compute_targets`, `prepare_run` and `PreRunError`.

    Class: any version of the docstring, searched whole.
    Why it is required: the statements are the deliverable text; a docstring reduced to a step list would
    leave the order and the one-list rule unstated.
    What kills it: deleting or rephrasing a statement, or ceasing to name an entry point.
    Second correct implementation: the sentences in any surrounding prose; containment only is asserted.
    """
    docstring = pre_run.__doc__ or ""

    assert "The checks other systems own" in docstring
    assert "The target list, computed ONCE" in docstring
    assert "The run-start record" in docstring
    assert "compute_targets" in docstring
    assert "prepare_run" in docstring
    assert "PreRunError" in docstring


# The rows to add for a one-name rerun list over the shipped table, read off the design's table T5 by hand
# and not computed by the function: a row of the first five names the later rows the run must also list.
# A row this mapping omits is admitted, which is T5's other rows. The two mappings differ in the row the
# kept-absent run is told to add: it does not build the identification row, so it is told the attribution row.
_HELD_ADDITIONS = {
    "observed_record_pre_selection": ("observed_record_assembly", "combined_event_identification"),
    "per_source_event_selection": ("observed_record_assembly", "combined_event_identification"),
    "observed_record_licence": ("observed_record_assembly", "combined_event_identification"),
    "observed_record_assembly": ("combined_event_identification",),
    "event_frequency_fit": ("combined_event_identification",),
}
_KEPT_ADDITIONS = {
    "observed_record_pre_selection": ("observed_record_assembly", "method_attribution"),
    "per_source_event_selection": ("observed_record_assembly", "method_attribution"),
    "observed_record_licence": ("observed_record_assembly", "method_attribution"),
    "observed_record_assembly": ("method_attribution",),
    "event_frequency_fit": ("method_attribution",),
}


def _table(*rows: tuple[str, tuple[str, ...], bool]) -> tuple[RuleSpec, ...]:
    """Build a table from `(name, rows it reads, is a checkpoint)`, each row writing one file named after it."""
    return tuple(
        RuleSpec(
            name=name,
            system="s",
            reads=tuple(f"{read}.json" for read in reads),
            outputs=(f"{name}.json",),
            checkpoint_reader="module:function" if checkpoint else None,
        )
        for name, reads, checkpoint in rows
    )


def _all_targets(table: tuple[RuleSpec, ...]) -> tuple[str, ...]:
    return tuple(f"{rule.name}/{output}" for rule in table for output in rule.outputs)


@pytest.mark.parametrize("held", [True, False], ids=["held", "kept-absent"])
@pytest.mark.parametrize("row", [rule.name for rule in GRAPH])
def test_a_one_row_rerun_list_over_the_shipped_table_returns_the_rows_to_add(row: str, held: bool) -> None:
    """Property: over the shipped table a one-name rerun list returns the rows to add that table T5 states, under the held and the kept-absent target list.

    Class: every row of the table as a one-name list, under both lists `compute_targets` returns.
    Why it is required: the refusal is only as right as this function; T5 is the developer-approved account
    of which lists are refused and which rows they are told to add.
    What kills it: stopping the walk at the first checkpoint, counting a row below a checkpoint as rebuilt
    through a row above it, or naming a row the run does not build.
    Second correct implementation: any computation of the same sets; only the returned rows are compared.
    """
    targets = compute_targets(selection_present=held, delegated=False)
    expected = (_HELD_ADDITIONS if held else _KEPT_ADDITIONS).get(row, ())

    assert pre_run._rerun_additions((row,), targets) == expected


def test_the_lists_the_stacking_tests_name_are_admitted_over_the_shipped_table() -> None:
    """Property: the lists the landed stacking checks rebuild through the engine are admitted, so the refusal does not reach them.

    Class: the merge row with the identification row under the held list; the four tail rows under the held list.
    Why it is required: DR-13 adds to a list rather than replacing a row, and those two lists are the ones
    the engine measured rebuilding every row below them.
    What kills it: refusing every list that names a row above a checkpoint.
    Second correct implementation: a different rule that admits the same two lists.
    """
    held = compute_targets(selection_present=True, delegated=False)

    assert pre_run._rerun_additions(("observed_record_assembly", "combined_event_identification"), held) == ()
    assert (
        pre_run._rerun_additions(
            ("boundary_condition_output", "generator_validation", "monte_carlo_design_storms", "method_attribution"),
            held,
        )
        == ()
    )


def test_a_rerun_list_over_a_chain_with_a_checkpoint_is_told_the_row_below_it() -> None:
    """Property: over the chain (a, cp, b, c) with every row targeted, listing `a` or `cp` returns `b`, and listing `a` and `b` returns nothing.

    Class: a hand-built table whose one checkpoint sits between a listed row and the rows that read it.
    Why it is required: the rule is a statement about the table's shape, so it is held on a table whose
    shape the test states and not only on the shipped one.
    What kills it: a rule keyed to a row name, or one that treats the checkpoint's reader as rebuilt.
    Second correct implementation: any computation of the same rows; only the returned rows are compared.
    """
    table = _table(("a", (), False), ("cp", ("a",), True), ("b", ("cp",), False), ("c", ("b",), False))
    targets = _all_targets(table)

    assert pre_run._rerun_additions(("a",), targets, table=table) == ("b",)
    assert pre_run._rerun_additions(("cp",), targets, table=table) == ("b",)
    assert pre_run._rerun_additions(("a", "b"), targets, table=table) == ()


def test_a_rerun_list_adds_a_row_beside_a_checkpoint_in_table_order() -> None:
    """Property: over (a, cp, z, b), where `z` reads `a` and `b` reads `cp`, listing `a` returns `z` then `b`, the rows appended in table order.

    Class: a hand-built table with a row beside a rebuilt checkpoint: neither above nor below it.
    Why it is required: the engine may run such a row before or after the checkpoint, so it is admitted
    only when listed; this is the one clause the shipped table, whose checkpoints lie on one chain with
    every other row, never reaches.
    What kills it: dropping the comparability clause, which would treat `z` as rebuilt through `a`.
    Second correct implementation: any computation of the same rows in the same order.
    """
    table = _table(("a", (), False), ("cp", ("a",), True), ("z", ("a",), False), ("b", ("cp",), False))

    assert pre_run._rerun_additions(("a",), _all_targets(table), table=table) == ("z", "b")


def test_a_rerun_list_over_a_table_with_no_checkpoint_returns_nothing() -> None:
    """Property: over (a, b), where `b` reads `a`, listing `a` returns nothing.

    Class: a hand-built table with no checkpoint.
    Why it is required: with no checkpoint the engine plans once, so every reader of a rebuilt row is rebuilt.
    What kills it: refusing a list because it names a row above some row, without a checkpoint between.
    Second correct implementation: any computation that returns the empty tuple here.
    """
    table = _table(("a", (), False), ("b", ("a",), False))

    assert pre_run._rerun_additions(("a",), _all_targets(table), table=table) == ()


def _write_rerun_list(estate: _Estate, rules: tuple[str, ...], *, allow_mixed_versions: bool = False) -> None:
    """Append a `[version_stacking]` table holding the given list and flag to the estate's configuration."""
    names = ", ".join(f'"{name}"' for name in rules)
    with estate.configuration.open("a", encoding="utf-8") as handle:
        handle.write(
            f"\n[version_stacking]\nrerun_rules = [{names}]\n"
            f"allow_mixed_versions = {'true' if allow_mixed_versions else 'false'}\n"
        )


@pytest.mark.parametrize("allow_mixed_versions", [False, True], ids=["default", "override"])
def test_a_rerun_list_that_stops_at_a_checkpoint_is_refused_naming_the_rows_to_add(
    tmp_path: Path, toolkit_copy: ToolkitCopy, monkeypatch: pytest.MonkeyPatch, allow_mixed_versions: bool
) -> None:
    """Property: under a held selection, a rerun list naming only the merge row is refused naming the field, the listed row, the checkpoint and the row to add, with no record written, whether or not mixed versions are allowed.

    Class: a held selection and `rerun_rules = ["observed_record_assembly"]`, with the override off and on.
    Why it is required: the engine plans the rows below a checkpoint only once it has run, so such a list
    rebuilds the merge row and the fit and exits 0 leaving every later row, and the attribution record,
    holding the previous run's outputs; the refusal is the one place that says so before the run starts.
    What kills it: no check, a check that writes the record first, or one that the override lifts.
    Second correct implementation: the refusal raised from any step before the record write.
    """
    estate = _estate(tmp_path, toolkit_copy)
    estate.selection.write_text(VALID_SELECTION, encoding="utf-8")
    _write_rerun_list(estate, ("observed_record_assembly",), allow_mixed_versions=allow_mixed_versions)

    with pytest.raises(PreRunError) as caught:
        _prepare(monkeypatch, toolkit_copy, estate)

    message = str(caught.value)
    for name in (
        "version_stacking.rerun_rules",
        "observed_record_assembly",
        "event_frequency_fit",
        "combined_event_identification",
    ):
        assert name in message
    assert not (estate.run_output / RUN_START_FILE).exists()


def test_a_rerun_list_that_names_the_row_below_the_checkpoint_is_admitted_under_a_held_selection(
    tmp_path: Path, toolkit_copy: ToolkitCopy, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Property: under a held selection, the merge row listed with the identification row writes the record.

    Class: the list the refusal tells a user to write.
    Why it is required: a refusal naming rows to add is useful only if adding them is admitted.
    What kills it: refusing every list that names a row above a checkpoint.
    Second correct implementation: any rule that admits this list.
    """
    estate = _estate(tmp_path, toolkit_copy)
    estate.selection.write_text(VALID_SELECTION, encoding="utf-8")
    _write_rerun_list(estate, ("observed_record_assembly", "combined_event_identification"))

    _prepare(monkeypatch, toolkit_copy, estate)

    assert (estate.run_output / RUN_START_FILE).exists()


def test_a_rerun_list_without_the_attribution_row_is_refused_by_a_kept_absent_run_and_admitted_with_it(
    tmp_path: Path, toolkit_copy: ToolkitCopy, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Property: with no selection, the merge row alone is refused naming the attribution row, and the merge row with the attribution row writes the record.

    Class: a kept-absent run, which builds no identification row, so the row to add is the attribution row.
    Why it is required: the boundary is the run's targets, so a refusal naming a row the run does not build
    would be advice nothing can follow.
    What kills it: computing over the whole table and naming the identification row here.
    Second correct implementation: any rule that names the attribution row and admits the longer list.
    """
    estate = _estate(tmp_path, toolkit_copy)
    _write_rerun_list(estate, ("observed_record_assembly",))

    with pytest.raises(PreRunError) as caught:
        _prepare(monkeypatch, toolkit_copy, estate)

    assert "method_attribution" in str(caught.value)
    assert "combined_event_identification" not in str(caught.value)
    assert not (estate.run_output / RUN_START_FILE).exists()

    estate.configuration.write_text(
        estate.configuration.read_text(encoding="utf-8").split("\n[version_stacking]", 1)[0], encoding="utf-8"
    )
    _write_rerun_list(estate, ("observed_record_assembly", "method_attribution"))

    _prepare(monkeypatch, toolkit_copy, estate)

    assert (estate.run_output / RUN_START_FILE).exists()
