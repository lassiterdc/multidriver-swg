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

import hashlib
import inspect
import json
import tomllib
import warnings
from dataclasses import dataclass, replace
from pathlib import Path

import pytest

import multidriver_swg.dependence_modelling.selection_procedure as selection_procedure
import multidriver_swg.workflow.pre_run as pre_run
from multidriver_swg.dependence_modelling import diagnostics
from multidriver_swg.dependence_modelling.fit import refit
from multidriver_swg.dependence_modelling.fit_input import read_fit_input
from multidriver_swg.event_frequency_assessment import multivariate
from multidriver_swg.event_occurrence_modelling import count_routes
from multidriver_swg.generator_validation.routes import resolve_routes
from multidriver_swg.run_configuration import FitSetting, RouteKnownIssueWarning, load_selection, seeded_generator
from multidriver_swg.run_configuration.main_configuration import MainConfiguration
from multidriver_swg.workflow.end_of_run import END_OF_RUN_RECORD
from multidriver_swg.workflow.graph import GRAPH, RuleSpec
from multidriver_swg.workflow.pre_run import PreRunError, compute_targets, prepare_run
from multidriver_swg.workflow.run_start import RUN_START_FILE, read_run_start
from tests.workflow.conftest import (
    ToolkitCopy,
    assembly_binding_lines,
    commit_all,
    commit_stub_documents,
    configuration_text,
)
from tests.workflow.test_ruling_stop import stubbed_bodies

PROJECT = "smoke.run"

# The paths an absent selection with the judgement kept builds: the four rows before the fit (the pre-selection row
# declares three outputs, the series document, its status document and the predicted-tide document; the licence row
# two, the licence and its pairs; the merge row two, the record and its manifest), the fit itself, the view rows whose
# reads the pre-selection rows already produce (the exclusion view reads the event set, which a row above selection
# stage `none` writes, so it is left out), the three design-branch rows (a graph built from no design reads nothing of
# the generator or the fits), the attribution rule, and the end-of-run record last, in table order.
# Hand-computed from the table, not from the implementation.
KEPT_TARGETS = (
    "observed_record_pre_selection/pre_selection.json",
    "observed_record_pre_selection/pre_selection_status.json",
    "observed_record_pre_selection/observed_tide.json",
    "per_source_event_selection/per_source_event_sets.json",
    "threshold_sweep/threshold_sweep.json",
    "observed_record_licence/licence.json",
    "observed_record_licence/licence_pairs.json",
    "observed_record_assembly/observed_record.json",
    "observed_record_assembly/assembly_manifest.json",
    "event_frequency_fit/exceedance_fits.json",
    "ids_thresholds/ids_thresholds_view",
    "ids_pooling/ids_pooling_view",
    "ids_frequency/ids_frequency_view",
    "selection_summary/selection_summary.html",
    "monte_carlo_design_storms/design_storm_targets.json",
    "monte_carlo_design_storms/design_storm_attempts.json",
    "monte_carlo_design_storms/design_storm_modal_vectors.json",
    "timeseries_synthesis_design/design_storm_forcing.nc",
    "timeseries_synthesis_design/design_storm_synthesis_statistics.nc",
    "boundary_condition_output_design/design_storm_catalog.nc",
    "method_attribution/method_citations.json",
    "method_attribution/citation_section.html",
    END_OF_RUN_RECORD,
)

ALL_TARGETS = tuple(f"{rule.name}/{output}" for rule in GRAPH for output in rule.outputs) + (END_OF_RUN_RECORD,)

# A selection document the artifact's own reader admits: two marginals of one event class, one edge's
# family, and a non-empty stamp. Its content is irrelevant to this step, which reads only its FORM.
VALID_SELECTION = """rule = "modelled-selection:4"
selection = ["combined.rainfall_depth.gamma.identity", "combined.surge_height.lognormal.identity"]

[copula_input]
copula_input_values = "rank"

[[dependence]]
event_class = "combined"
marginals = ["combined.rainfall_depth.gamma.identity", "combined.surge_height.lognormal.identity"]

[dependence.fit_setting]
selection_criterion = "aic"
parametric_method = "mle"
tree_criterion = "tau"
select_trunc_lvl = true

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


def _estate(
    tmp_path: Path,
    toolkit: ToolkitCopy,
    *,
    bind_selection: bool = True,
    include_event_definitions: bool = True,
) -> _Estate:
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
    bindings.write_text("\n".join(lines) + "\n" + assembly_binding_lines(project_directory), encoding="utf-8")

    (project_directory / "toolkit_revision.toml").write_text(
        f'rule = "toolkit-revision:1"\ncommit = "{toolkit.commit}"\n', encoding="utf-8"
    )

    configuration = root / "config" / "run.toml"
    overlay = None if include_event_definitions else {"combined_event_identification": None}
    configuration.write_text(
        configuration_text(estate_root=root, bindings="config/paths_test.toml", project=PROJECT, overlay=overlay),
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
    """Property: `compute_targets`'s parameters are exactly `readiness` and `delegated`.

    Class: the function's signature.
    Why it is required: the function is the one place the cut is made, and the shape says it takes the
    delegation as an argument; a third parameter — a configuration, a path, a directory — would make the
    branch a function of machine state the record cannot show.
    What kills it: adding a parameter, or giving either one a default.
    Second correct implementation: none — the signature is the contract, and any extra operand is red.
    """
    parameters = inspect.signature(compute_targets).parameters

    assert tuple(parameters) == ("readiness", "delegated")
    assert all(parameter.default is inspect.Parameter.empty for parameter in parameters.values())


def test_an_absent_selection_keeps_the_pre_choice_rows_and_the_attribution_row() -> None:
    """Property: `compute_targets("none", False)` is exactly the kept rows' outputs plus the attribution row's.

    Class: the kept-absent branch, over the stub graph's thirty rows.
    Why it is required: this is the cut the run makes when no selection exists — every rule that neither
    reads the selection nor is downstream of a reader, plus the row whose inputs are that list — and a
    wrong cut either strands a rule or builds the judgement branch with nothing to read.
    What kills it: keeping a consumer row, keeping a row downstream of one, or forgetting the attribution
    row.
    Second correct implementation: an excluded-set computation from the graph's own functions; the same
    thirteen paths result.
    """
    targets = compute_targets("none", False)

    assert targets == KEPT_TARGETS
    for excluded in (
        "combined_event_identification/event_set.json",
        "marginal_distribution_fitting/candidate_marginals.json",
        "event_occurrence_counts/observed_occurrence.json",
        "event_occurrence_candidates/candidate_pools.json",
        "ids_marginals/ids_marginals_view",
        "ids_lag_supports/ids_lag_supports_view",
        "ids_dependence/ids_dependence_view",
        "marginal_acceptance/accepted_marginals.json",
        "dependence_diagnostics/dependence_diagnostics.json",
        "dependence_modelling/joint_model.json",
        "timeseries_synthesis/synthetic_forcing.nc",
        "event_frequency_labelling/univariate_labels.nc",
        "boundary_condition_output/boundary_conditions.nc",
        "generator_validation/validation_results.json",
    ):
        assert excluded not in targets


@pytest.mark.parametrize(
    ("readiness", "delegated"),
    [("complete", False), ("none", True), ("complete", True)],
    ids=["selection", "delegation", "both"],
)
def test_a_complete_selection_or_a_delegation_targets_the_whole_graph(readiness: str, delegated: bool) -> None:
    """Property: either fact targets every rule's declared outputs, in table order.

    Class: the three fact combinations that do not shorten the list.
    Why it is required: a present selection is read by the judgement rows, so the branch must build; and a
    delegation is not shortened by the shape's own wording.
    What kills it: shortening whenever the selection file is missing, regardless of the delegation fact.
    Second correct implementation: returning the full list before any branch is read; the same
    same paths result.
    """
    assert compute_targets(readiness, delegated) == ALL_TARGETS


def test_the_target_list_is_deterministic_for_the_same_facts() -> None:
    """Property: two calls with the same facts return equal tuples, and the list is in table order.

    Class: both branches, called twice each.
    Why it is required: the list is written into the record and compared by the engine's `all` rule; an
    unordered or set-derived result would make two runs of the same facts differ.
    What kills it: deriving the order from a set or a mapping.
    Second correct implementation: any table-order traversal; the equality and the order both hold.
    """
    for facts in (("none", False), ("marginals", False), ("complete", False)):
        first = compute_targets(*facts)
        second = compute_targets(*facts)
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
    assert record.procedure_outcome == {"dependence": "interactive"}
    path = Path(record.main_configuration)
    assert path.is_absolute()
    assert path == estate.configuration.resolve()


def test_preparation_refuses_no_combined_event_identification_table_and_prepares_it_with_one(
    tmp_path: Path, toolkit_copy: ToolkitCopy, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Property: a configuration with no `[combined_event_identification]` table is refused naming the table on the readiness-none, not-delegated list, and the same configuration with the table present prepares.

    Class: an estate whose configuration omits the event-definition table, with no selection document.
    Why it is required: every target list the run computes holds `per_source_event_sets.json`, and both event
    rules read their definitions from that table, so preparation must refuse a configuration that cannot run
    them rather than write a record whose engine fails at the first event row.
    What kills it: checking only the full target list, reading the table only when present, or refusing the
    configuration with the table present.
    Second correct implementation: a refusal raised from any post-target check naming the table; the same
    message and absent record result.
    """
    refused = _estate(tmp_path, toolkit_copy, include_event_definitions=False)

    with pytest.raises(PreRunError) as caught:
        _prepare(monkeypatch, toolkit_copy, refused)

    assert "[combined_event_identification]" in str(caught.value)
    assert not (refused.run_output / RUN_START_FILE).exists()

    refused.configuration.write_text(
        configuration_text(estate_root=refused.root, bindings="config/paths_test.toml", project=PROJECT),
        encoding="utf-8",
    )
    record = _prepare(monkeypatch, toolkit_copy, refused)

    assert record.targets == KEPT_TARGETS
    assert "per_source_event_sets.json" in " ".join(record.targets)
    assert (refused.run_output / RUN_START_FILE).exists()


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
    targets and the same record fields.
    """
    estate = _estate(tmp_path, toolkit_copy)
    estate.selection.write_text(VALID_SELECTION, encoding="utf-8")

    record = _prepare(monkeypatch, toolkit_copy, estate)

    assert record.targets == ALL_TARGETS
    assert record.judgement == "present"
    assert record.selection == str(estate.selection)


_MARGINALS_ONLY_SELECTION = VALID_SELECTION.replace(
    """[[dependence]]
event_class = "combined"
marginals = ["combined.rainfall_depth.gamma.identity", "combined.surge_height.lognormal.identity"]

[dependence.fit_setting]
selection_criterion = "aic"
parametric_method = "mle"
tree_criterion = "tau"
select_trunc_lvl = true

""",
    "",
)

# The rows each readiness adds to the one before, stated by hand from the rows' stages and edges.
NONE_ROWS = (
    "observed_record_pre_selection",
    "per_source_event_selection",
    "threshold_sweep",
    "observed_record_licence",
    "observed_record_assembly",
    "event_frequency_fit",
    "method_attribution",
    "ids_thresholds",
    "ids_pooling",
    "ids_frequency",
    "selection_summary",
    "monte_carlo_design_storms",
    "timeseries_synthesis_design",
    "boundary_condition_output_design",
)
MARGINALS_ADDED = (
    "combined_event_identification",
    "marginal_distribution_fitting",
    "event_occurrence_counts",
    "marginal_acceptance",
    "dependence_diagnostics",
    "ids_exclusion",
    "ids_statistic_evidence",
    "ids_statistics",
    "ids_marginals",
    "ids_lag_supports",
    "ids_dependence",
)


def _rows_of(targets: tuple[str, ...]) -> set[str]:
    """Return the names of the rows a target list builds, leaving out the end-of-run record."""
    return {target.split("/", 1)[0] for target in targets if target != END_OF_RUN_RECORD}


def test_each_readiness_targets_the_rows_its_stage_and_producers_allow() -> None:
    """Property: readiness `none` builds the fourteen pre-selection, no-read view and design-branch rows, `marginals` adds the eight rows that need only the marginal fits, and `complete` builds all thirty.

    Class: the three readiness states the selection document can hold.
    Why it is required: the marginals state exists so the diagnostics can run before a joint fit setting is
    chosen; a list that kept the final fit at that readiness would fit a model nobody selected, and one that
    left the diagnostics out would give the person choosing nothing to choose from.
    What kills it: reading a row's stage without its producers (the diagnostics would be built at `none`
    with nothing writing their input), or treating `marginals` like `complete`.
    Second correct implementation: a fixed point over the rows' reads; the same three sets result.
    """
    none = _rows_of(compute_targets("none", False))
    marginals = _rows_of(compute_targets("marginals", False))
    complete = _rows_of(compute_targets("complete", False))

    assert none == set(NONE_ROWS)
    assert marginals - none == set(MARGINALS_ADDED)
    assert none < marginals < complete
    assert complete == {rule.name for rule in GRAPH}
    assert len(complete) == len(GRAPH)
    for readiness in ("none", "marginals", "complete"):
        assert compute_targets(readiness, False)[-1] == END_OF_RUN_RECORD


def test_a_readiness_outside_the_three_stages_is_refused() -> None:
    """Property: a readiness the selection document cannot hold is refused naming the three, instead of being read as `none`.

    Class: a misspelled state and an old boolean.
    Why it is required: the old call passed a boolean, so a caller not yet moved would otherwise pass a value
    that silently reads as the shortest list.
    What kills it: indexing with a default, or treating any unknown text as the absent selection.
    Second correct implementation: a membership test before the walk; the same refusal.
    """
    for readiness in ("marginal", True):
        with pytest.raises(PreRunError) as caught:
            compute_targets(readiness, False)  # type: ignore[arg-type]
        assert "'marginals'" in str(caught.value)


def test_a_selection_without_a_joint_fit_records_the_marginals_selected_state(
    tmp_path: Path, toolkit_copy: ToolkitCopy, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Property: a document holding the marginal fits and no joint fit setting is recorded as `marginals-selected` with the list of readiness `marginals`.

    Class: the `marginals` document, read through the step.
    Why it is required: the third state exists so a person can see the diagnostics before choosing a joint
    fit setting; recording `present` would build the final fit, and `kept-absent` would build neither.
    What kills it: deciding the state from whether a selection exists, or from the dependence block alone.
    Second correct implementation: the state answered from the artifact's readiness through any mapping; the
    same record fields.
    """
    estate = _estate(tmp_path, toolkit_copy)
    estate.selection.write_text(_MARGINALS_ONLY_SELECTION, encoding="utf-8")

    record = _prepare(monkeypatch, toolkit_copy, estate)

    assert record.judgement == "marginals-selected"
    assert record.targets == compute_targets("marginals", False)
    assert record.selection == str(estate.selection)
    assert "dependence_modelling/joint_model.json" not in record.targets
    assert "dependence_diagnostics/dependence_diagnostics.json" in record.targets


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
    estate.selection.write_text('rule = "modelled-selection:4"\n', encoding="utf-8")

    with pytest.raises(PreRunError) as caught:
        _prepare(monkeypatch, toolkit_copy, estate)

    assert str(estate.selection) in str(caught.value)
    assert not (estate.run_output / RUN_START_FILE).exists()


_FIXTURES = Path(__file__).resolve().parents[1] / "dependence_modelling" / "fixtures"
_VOCABULARY = json.loads((_FIXTURES / "modelled_statistics.json").read_text(encoding="utf-8"))
_GRID = tuple(
    FitSetting(criterion, "mle", "tau", truncation)
    for criterion in ("bic", "loglik", "aic")
    for truncation in (True, False)
)

# The marginals document over the two classes of the dependence-modelling fixtures.
_FIXTURE_MARGINALS = _MARGINALS_ONLY_SELECTION.replace(
    'selection = ["combined.rainfall_depth.gamma.identity", "combined.surge_height.lognormal.identity"]',
    'selection = ["rain.volume.gamma.identity", "rain.intensity.gamma.identity", "rain.duration.gamma.identity", '
    '"surge.surge_peak.gamma.identity", "surge.surge_volume.gamma.identity"]',
)


def _stand_in_replacements(document: dict) -> dict:
    """The replacements a stand-in route returns: one dependence entry per class of `document`'s selection, named `stand-in`."""
    fit_setting = tomllib.loads(VALID_SELECTION)["dependence"][0]["fit_setting"]
    marginals: dict[str, list[str]] = {}
    for spelling in document["selection"]:
        marginals.setdefault(spelling.split(".")[0], []).append(spelling)
    return {
        ("dependence",): [
            {"event_class": name, "marginals": held, "fit_setting": dict(fit_setting)}
            for name, held in marginals.items()
        ],
        ("stamp", "identities", "swg", "implementation"): "stand-in",
    }


@pytest.fixture(scope="module")
def diagnostic_record():
    """One record per grid setting of each fixture class, at a small B so the module runs in seconds."""
    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(diagnostics, "TAU_SAMPLES", 20)
        patch.setattr(diagnostics, "MARGIN_SAMPLES", 3)
        patch.setattr(diagnostics, "MARGIN_NULL", 2)
        return diagnostics.pre_selection(
            _FIXTURES / "accepted_marginals.json",
            _FIXTURES / "copula_input.json",
            _GRID,
            lambda name: seeded_generator(7, "dependence_modelling", {"event_class": name})[0],
            vocabulary=_VOCABULARY,
            routes=resolve_routes({"tau_statistic": "kendall_tau_b"}),
            replicates=3,
        )


def _name_route(estate: _Estate, name: str) -> None:
    """Name `name` as the configuration's `judgement.automatic_selection`."""
    estate.configuration.write_text(
        estate.configuration.read_text(encoding="utf-8").replace(
            "[local]", f'[judgement]\nautomatic_selection = "{name}"\n\n[local]'
        ),
        encoding="utf-8",
    )


def _stage_record(estate: _Estate, records: object) -> Path:
    """Put the published inputs and the diagnostic record where the run output holds them."""
    acceptance = estate.run_output / "marginal_acceptance"
    acceptance.mkdir()
    for name in ("accepted_marginals.json", "copula_input.json"):
        (acceptance / name).write_bytes((_FIXTURES / name).read_bytes())
    record = estate.run_output / "dependence_diagnostics" / "dependence_diagnostics.json"
    record.parent.mkdir()
    record.write_text(json.dumps(records), encoding="utf-8")
    return record


def test_a_configuration_naming_no_route_in_the_registry_is_refused_naming_the_field_and_the_value(
    tmp_path: Path, toolkit_copy: ToolkitCopy, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Property: a `judgement.automatic_selection` the registry does not hold stops the step naming the field and the value, and no record is written.

    Class: a configuration whose `[judgement]` names a route no registry entry carries.
    Why it is required: a run prepared for a route nothing can call would claim a choice nothing makes; the
    operator must learn which field and which value are the blocker.
    What kills it: reading any name as a delegation, or checking the name after the record is written.
    Second correct implementation: refusing before or after the other checks; the same class and the same
    field and value arrive.
    """
    estate = _estate(tmp_path, toolkit_copy)
    _name_route(estate, "nearest")

    with pytest.raises(PreRunError) as caught:
        _prepare(monkeypatch, toolkit_copy, estate)

    message = str(caught.value)
    assert "judgement.automatic_selection" in message
    assert "'nearest'" in message
    assert not (estate.run_output / RUN_START_FILE).exists()


def test_the_interactive_route_and_no_route_prepare_the_same_undelegated_run(
    tmp_path: Path, toolkit_copy: ToolkitCopy, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Property: naming `interactive` and naming nothing give the same judgement and the same target list, undelegated.

    Class: the two spellings of the named default, over a `marginals` document with a diagnostic record present.
    Why it is required: the default is a route of the registry and a configuration naming it must not differ
    from one that does not; a record that a procedure would use must not be read under it.
    What kills it: treating any present name as a delegation, or calling the registry's `None` entry.
    Second correct implementation: resolving the default before or after the registry lookup; the same lists.
    """
    assert selection_procedure.DEFAULT_ROUTE == "interactive"
    assert selection_procedure.ROUTES["interactive"] is None
    runs = []
    for name in (None, "interactive"):
        (tmp_path / str(name)).mkdir()
        estate = _estate(tmp_path / str(name), toolkit_copy)
        estate.selection.write_text(_FIXTURE_MARGINALS, encoding="utf-8")
        _stage_record(estate, {"rain": [{"bic": 1.0}]})
        if name is not None:
            _name_route(estate, name)
        record = _prepare(monkeypatch, toolkit_copy, estate)
        assert estate.selection.read_text(encoding="utf-8") == _FIXTURE_MARGINALS
        runs.append((record.judgement, record.targets))
    assert runs[0] == runs[1] == ("marginals-selected", compute_targets("marginals", False))


def _name_count_route(estate: _Estate, name: str) -> None:
    """Name `name` as the configuration's `[event_occurrence_modelling].count_route`."""
    estate.configuration.write_text(
        estate.configuration.read_text(encoding="utf-8").replace(
            "draw_limit = 1000000\n", f'draw_limit = 1000000\ncount_route = "{name}"\n'
        ),
        encoding="utf-8",
    )


def test_a_count_route_the_registry_does_not_hold_is_refused_naming_the_value_and_the_registered_names(
    tmp_path: Path, toolkit_copy: ToolkitCopy, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Property: a `count_route` outside the occurrence system's registry stops the step naming the field, the value and every registered name, and no record is written.

    Class: a configuration whose `[event_occurrence_modelling]` names a route no registry entry carries.
    Why it is required: a run prepared for a count route nothing can draw would fail inside a rule, after the
    allocation queued; the operator must learn which field and which value are the blocker, and which names
    would have been admitted.
    What kills it: reading the name as free text, resolving it only when a rule draws, or listing the other
    systems' routes in the refusal.
    Second correct implementation: refusing before or after the other checks; the same class, field, value and
    names arrive, and no record exists.
    """
    estate = _estate(tmp_path, toolkit_copy)
    _name_count_route(estate, "poisson")

    with pytest.raises(PreRunError) as caught:
        _prepare(monkeypatch, toolkit_copy, estate)

    message = str(caught.value)
    assert "[event_occurrence_modelling].count_route" in message
    assert "'poisson'" in message
    assert all(f"'{name}'" in message for name in count_routes.ROUTES)
    assert not (estate.run_output / RUN_START_FILE).exists()


@pytest.mark.parametrize("field_name", sorted(multivariate.REGISTRIES))
def test_an_unregistered_multivariate_selector_is_refused_naming_the_field_the_value_and_the_registered_names(
    field_name: str, tmp_path: Path, toolkit_copy: ToolkitCopy, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Property: a multivariate selector outside its registry stops the step naming the field, the value and every registered name, and no record is written.

    Class: each `[event_frequency_assessment]` registry key set to a value its registry does not hold.
    Why it is required: a run prepared for a multivariate route nothing implements would fail inside the labelling
    row, after the allocation queued; the operator must learn which field and which value are the blocker, and which
    names would have been admitted.
    What kills it: checking only one selector, reading the name as free text, or reporting a refusal after the
    record is written.
    Second correct implementation: any refusal raised before the record write from the registry `multivariate.py`
    holds; the same field, value and names arrive and no record exists.
    """
    estate = _estate(tmp_path, toolkit_copy)
    registry = multivariate.REGISTRIES[field_name]
    estate.configuration.write_text(
        estate.configuration.read_text(encoding="utf-8").replace(
            "[event_frequency_assessment]\n",
            f'[event_frequency_assessment]\n{field_name} = "not-registered"\n',
        ),
        encoding="utf-8",
    )

    with pytest.raises(PreRunError) as caught:
        _prepare(monkeypatch, toolkit_copy, estate)

    message = str(caught.value)
    assert f"[event_frequency_assessment].{field_name}" in message
    assert "'not-registered'" in message
    assert all(f"'{name}'" in message for name in registry)
    assert not (estate.run_output / RUN_START_FILE).exists()


def test_the_route_with_a_known_issue_warns_once_and_the_record_reports_it_and_reads_back(
    tmp_path: Path, toolkit_copy: ToolkitCopy, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Property: preparing a run that selects `independent_poisson` emits exactly one `RouteKnownIssueWarning`, and the record written names the route with the same known issue and reads back equal.

    Class: the one registered route that carries a known issue, selected by the configuration.
    Why it is required: the warning the operator sees and the report the record carries must come from one set
    of entries; a record that omitted the report, or a warning emitted twice or not at all, would leave a run
    that used the flawed route looking clean.
    What kills it: building the report from a different set than the warning, emitting nothing, or writing the
    record without the field.
    Second correct implementation: any pass over the selected entries that warns once per issue and reports the
    same entries.
    """
    estate = _estate(tmp_path, toolkit_copy)
    _name_count_route(estate, "independent_poisson")

    with pytest.warns(RouteKnownIssueWarning) as warned:
        record = _prepare(monkeypatch, toolkit_copy, estate)

    issues = count_routes.ROUTES["independent_poisson"].known_issues
    assert len(issues) == 1
    assert [str(w.message) for w in warned if w.category is RouteKnownIssueWarning] == [
        f"route 'independent_poisson' ({count_routes.DECISION}) has a known issue: {issues[0]}"
    ]
    assert [(r.name, r.known_issues) for r in record.known_issues.routes] == [("independent_poisson", issues)]
    assert read_run_start(estate.run_output / RUN_START_FILE) == record


def test_a_configuration_naming_no_count_route_records_the_default_route_and_warns_of_nothing(
    tmp_path: Path, toolkit_copy: ToolkitCopy, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Property: with no `count_route` the record names the default route, with no known issue, and no known-issue warning is emitted.

    Class: the absent field, over the registry's two routes.
    Why it is required: absent means the default route, and the report must say which route the run used even
    when it has no known issue; an empty report would not distinguish that run from one that selected nothing.
    What kills it: treating an absent field as no route, or defaulting to the route with the known issue.
    Second correct implementation: resolving the default before or after the registry lookup; the same report.
    """
    estate = _estate(tmp_path, toolkit_copy)

    with warnings.catch_warnings():
        warnings.simplefilter("error", RouteKnownIssueWarning)
        record = _prepare(monkeypatch, toolkit_copy, estate)

    assert count_routes.DEFAULT_ROUTE == "resample_record_years"
    assert [(r.name, r.known_issues) for r in record.known_issues.routes] == [(count_routes.DEFAULT_ROUTE, ())]


@pytest.mark.parametrize("held", [False, True], ids=["no-document", "rulings-only"])
def test_a_procedure_over_a_document_holding_no_marginal_selection_is_refused_naming_the_reason(
    held: bool, tmp_path: Path, toolkit_copy: ToolkitCopy, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Property: a named procedure with no marginal selection stops the step saying the marginals must be chosen first, and no record is written.

    Class: an absent document and a document of rulings alone, readiness `none`.
    Why it is required: the procedure chooses the joint fit setting only, so over no marginals it would claim
    a choice it cannot make.
    What kills it: treating readiness `none` as a run the procedure may complete, or ignoring the name.
    Second correct implementation: refusing before or after the revision gate; the same class and reason.
    """
    estate = _estate(tmp_path, toolkit_copy)
    _name_route(estate, "lowest-bic-calibrated")
    if held:
        estate.selection.write_text(
            'rule = "modelled-selection:4"\n\n[pooling.rainfall_depth]\ndecision = "pool"\nwriter = "test"\n\n'
            '[stamp.inputs]\nsource = "test"\n\n[stamp.seeds]\n\n[stamp.identities]\n',
            encoding="utf-8",
        )

    with pytest.raises(PreRunError) as caught:
        _prepare(monkeypatch, toolkit_copy, estate)

    message = str(caught.value)
    assert "marginals must be chosen first" in message
    assert "'lowest-bic-calibrated'" in message
    assert not (estate.run_output / RUN_START_FILE).exists()


def test_a_procedure_over_marginals_without_a_record_targets_the_diagnostics_and_changes_nothing(
    tmp_path: Path, toolkit_copy: ToolkitCopy, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Property: a `marginals` document with no diagnostic record is prepared as `marginals-selected` with the diagnostics targeted, undelegated, and the document is not written.

    Class: the named procedure over a `marginals` document, run output without the record.
    Why it is required: the procedure ranks the record, so the first preparation must build it; a delegated
    list would claim a choice over diagnostics that do not exist.
    What kills it: calling the procedure without a record, or delegating on the name alone.
    Second correct implementation: any order of the readiness and record checks; the same record fields.
    """
    estate = _estate(tmp_path, toolkit_copy)
    estate.selection.write_text(_FIXTURE_MARGINALS, encoding="utf-8")
    _name_route(estate, "lowest-bic-calibrated")

    record = _prepare(monkeypatch, toolkit_copy, estate)

    assert record.judgement == "marginals-selected"
    assert record.targets == compute_targets("marginals", False)
    assert "dependence_diagnostics/dependence_diagnostics.json" in record.targets
    assert record.procedure_outcome == {"dependence": "elected-not-called"}
    assert estate.selection.read_text(encoding="utf-8") == _FIXTURE_MARGINALS


def test_an_empty_diagnostic_record_is_refused_naming_the_unregistered_body(
    tmp_path: Path, toolkit_copy: ToolkitCopy, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Property: a record with no event class, the stub body's output, stops the step naming the record and the unregistered diagnostics body, leaving the document as it was.

    Class: the named procedure over a `marginals` document and a record of `{}`.
    Why it is required: the procedure would rank nothing and either fail obscurely or complete a document no
    ranking chose.
    What kills it: passing the empty record on, or reading it as a missing one.
    Second correct implementation: refusing in the entrance or in the procedure; the same class and message.
    """
    estate = _estate(tmp_path, toolkit_copy)
    estate.selection.write_text(_FIXTURE_MARGINALS, encoding="utf-8")
    _name_route(estate, "lowest-bic-calibrated")
    record_path = _stage_record(estate, {})

    with pytest.raises(PreRunError) as caught:
        _prepare(monkeypatch, toolkit_copy, estate)

    assert str(record_path) in str(caught.value)
    assert "not registered" in str(caught.value)
    assert estate.selection.read_text(encoding="utf-8") == _FIXTURE_MARGINALS
    assert not (estate.run_output / RUN_START_FILE).exists()


def test_a_complete_document_is_used_as_it_stands_and_the_procedure_is_not_called(
    tmp_path: Path, toolkit_copy: ToolkitCopy, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Property: a `complete` document under a named route is recorded `present` with every target, and the route's function is never called.

    Class: a stand-in route that fails when called, over the complete fixture document.
    Why it is required: a person-written choice must not be overwritten by a procedure.
    What kills it: calling the procedure whenever a name is present.
    Second correct implementation: checking the readiness before or after the record; the same record.
    """

    def refuse(*args, **kwargs):
        raise AssertionError("the procedure was called over a complete document")

    monkeypatch.setitem(selection_procedure.ROUTES, "stand-in", refuse)
    estate = _estate(tmp_path, toolkit_copy)
    estate.selection.write_text(VALID_SELECTION, encoding="utf-8")
    _name_route(estate, "stand-in")

    record = _prepare(monkeypatch, toolkit_copy, estate)

    assert record.judgement == "present"
    assert record.targets == ALL_TARGETS
    assert record.procedure_outcome == {"dependence": "elected-not-called"}
    assert estate.selection.read_text(encoding="utf-8") == VALID_SELECTION


def test_a_route_added_to_the_registry_is_called_with_the_record_and_the_document_and_prepares_a_delegated_run(
    tmp_path: Path, toolkit_copy: ToolkitCopy, monkeypatch: pytest.MonkeyPatch, diagnostic_record
) -> None:
    """Property: a function registered in `ROUTES` alone is the procedure `prepare_run` calls, and the document completed by its replacements is the one the run reads.

    Class: a stand-in that returns the replacements that complete the fixture document, with its own name in the stamp.
    Why it is required: adding a route must take only its code and its registry entry.
    What kills it: a second list of names in the entrance, or a call that ignores the returned replacements.
    Second correct implementation: any writer that applies the replacements; the same document on disk.
    """
    received = {}

    def stand_in(records, document, **inputs):
        received.update(records=records, document=document, inputs=inputs)
        return _stand_in_replacements(document)

    monkeypatch.setitem(selection_procedure.ROUTES, "stand-in", stand_in)
    assert "stand-in" in selection_procedure.PROCEDURES
    estate = _estate(tmp_path, toolkit_copy)
    estate.selection.write_text(_MARGINALS_ONLY_SELECTION, encoding="utf-8")
    _name_route(estate, "stand-in")
    _stage_record(estate, diagnostic_record)

    record = _prepare(monkeypatch, toolkit_copy, estate)

    assert record.judgement == "delegated"
    assert record.targets == ALL_TARGETS
    assert record.procedure_outcome == {"dependence": "called"}
    assert received["records"] == json.loads(json.dumps(diagnostic_record))
    assert received["document"] == tomllib.loads(_MARGINALS_ONLY_SELECTION)
    assert received["inputs"]["seed"] == 12345
    completed = load_selection(estate.selection)
    assert completed.readiness == "complete"
    assert completed.stamp.identities["swg"].implementation == "stand-in"


_PROBE_BODY = """

def _ids_view_probe(context):
    import json
    from pathlib import Path

    output = Path(context.outputs[0])
    output.mkdir(parents=True, exist_ok=True)
    (output / "index.html").write_text("", encoding="utf-8")
    (output.parent / "probe.json").write_text(
        json.dumps(
            {
                "display": dict(context.display),
                "inputs": [str(path) for path in context.inputs],
            }
        ),
        encoding="utf-8",
    )


RULE_BODIES["ids_dependence"] = RuleBody("probe", _ids_view_probe)
"""


def _probe_toolkit(toolkit: ToolkitCopy) -> ToolkitCopy:
    """Return `toolkit` with the marginal bodies stubbed, the shared stub documents installed, the fit checkpoint's reader stood in and a probe registered for `ids_dependence`.

    The probe writes the context's display mapping and input paths beside its directory output, so an
    engine run shows what the rendered `run_rule(..., params.display)` call actually handed the body.
    The fit row's checkpoint reader is replaced by one that reports no lack: these runs check how a view row is
    rendered, and the selections they use carry no frequency ruling, which the real reader would stop the run on
    before the view row builds.
    """
    toolkit = commit_stub_documents(stubbed_bodies(toolkit))
    workflow = toolkit.package / "workflow"
    (workflow / "no_lack_reader.py").write_text(
        "def reader(path, selection):\n    return ()\n",
        encoding="utf-8",
    )
    graph = workflow / "graph.py"
    text = graph.read_text(encoding="utf-8")
    real_reader = (
        '_FIT_CHECKPOINT_READER = "multidriver_swg.event_frequency_assessment.checkpoint:fit_checkpoint_reader"'
    )
    assert real_reader in text
    graph.write_text(
        text.replace(real_reader, '_FIT_CHECKPOINT_READER = "multidriver_swg.workflow.no_lack_reader:reader"'),
        encoding="utf-8",
    )
    bodies = workflow / "rule_bodies.py"
    bodies.write_text(bodies.read_text(encoding="utf-8") + _PROBE_BODY, encoding="utf-8")
    return replace(toolkit, commit=commit_all(toolkit.root, "register the ids dependence view probe"))


@pytest.mark.parametrize(
    ("mode", "expected"),
    [
        pytest.param("interactive", "interactive", id="no-procedure"),
        pytest.param("elected", "elected-not-called", id="cold-elected"),
        pytest.param("called", "called", id="called"),
    ],
)
def test_the_rendered_route_hands_ids_dependence_its_outcome_and_takes_the_selection_only_when_called(
    mode: str,
    expected: str,
    tmp_path: Path,
    toolkit_copy: ToolkitCopy,
    monkeypatch: pytest.MonkeyPatch,
    engine,
) -> None:
    """Property: through the workflow file's rendered `run_rule(..., params.display)` call, a probe body on `ids_dependence` receives display `{"dependence": outcome}` for all three outcomes, gets the run-start selection as an input only when the outcome is `called`, and takes no selection input otherwise.

    Class: an interactive run, a cold elected run with a marginals document and no diagnostic record, and a called run completed by a registered stand-in route.
    Why it is required: a view marks the procedure's choice only when the preparation called the procedure and wrote its result, so the body must learn the outcome and must receive the selection document only on the called branch; a routing error would show a stale or absent result beside evidence it was not made on.
    What kills it: passing no display mapping, passing the full mapping to every row, adding the selection input for every elected run or for an interactive one, or reading the route name instead of the recorded outcome.
    Second correct implementation: any rendering that derives the display mapping and the selection input from the row's display inputs and the record's outcome; the same display and input lists result.
    """
    probe = _probe_toolkit(toolkit_copy)
    estate = _estate(tmp_path, probe)
    if mode == "elected":
        estate.selection.write_text(_FIXTURE_MARGINALS, encoding="utf-8")
        _name_route(estate, "lowest-bic-calibrated")
    elif mode == "called":

        def stand_in(records, document, **inputs):
            return _stand_in_replacements(document)

        monkeypatch.setitem(selection_procedure.ROUTES, "stand-in", stand_in)
        estate.selection.write_text(_FIXTURE_MARGINALS, encoding="utf-8")
        _name_route(estate, "stand-in")
        _stage_record(estate, {"rain": [{"bic": 1.0}]})

    record = _prepare(monkeypatch, probe, estate)
    assert record.procedure_outcome == {"dependence": expected}
    run_start = estate.run_output / RUN_START_FILE
    document = json.loads(run_start.read_text(encoding="utf-8"))
    document["targets"] = ["ids_dependence/ids_dependence_view"]
    run_start.write_text(json.dumps(document, indent=2) + "\n", encoding="utf-8")

    completed = engine(probe, estate)

    assert completed.returncode == 0, completed.stdout + completed.stderr
    observed = json.loads((estate.run_output / "ids_dependence" / "probe.json").read_text(encoding="utf-8"))
    assert observed["display"] == {"dependence": expected}
    assert observed["inputs"][0] == "dependence_diagnostics/dependence_diagnostics.json"
    if mode == "called":
        assert observed["inputs"][1:] == [str(estate.selection)]
    else:
        assert observed["inputs"] == ["dependence_diagnostics/dependence_diagnostics.json"]


def test_the_registry_holds_the_two_routes_and_the_procedures_are_computed_from_it_on_each_read(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Property: `PROCEDURES` is the non-`None` entries of `ROUTES` at the time it is read, holding `lowest-bic-calibrated` alone as shipped.

    Class: the registry as shipped and with an entry added and removed.
    Why it is required: a stored copy would make an added route a second edit.
    What kills it: binding `PROCEDURES` once at import.
    Second correct implementation: a property or a function over the registry; the same contents.
    """
    assert list(selection_procedure.ROUTES) == ["interactive", "lowest-bic-calibrated"]
    assert {"lowest-bic-calibrated": selection_procedure.lowest_bic_calibrated} == selection_procedure.PROCEDURES
    monkeypatch.setitem(selection_procedure.ROUTES, "added", selection_procedure.lowest_bic_calibrated)
    assert set(selection_procedure.PROCEDURES) == {"lowest-bic-calibrated", "added"}


def test_lowest_bic_calibrated_completes_the_document_the_loader_accepts_and_the_fit_runs_on(
    tmp_path: Path, toolkit_copy: ToolkitCopy, monkeypatch: pytest.MonkeyPatch, diagnostic_record
) -> None:
    """Property: the named procedure over a `marginals` document and a record writes a `complete` document with each class's lowest-BIC setting and its own name in the stamp, and prepares a delegated run over every target.

    Class: the two fixture classes, six settings each, B lowered so that every first-ranked setting calibrates.
    Why it is required: the written document is what the final fit reads, so it must load, hold one entry per
    class over that class's marginals, and carry the setting the ranking chose.
    What kills it: ranking by another column or in another order, dropping a class, or not naming the
    procedure in the stamp.
    Second correct implementation: ranking with a stable sort or an explicit tie-break; the same settings.
    """
    monkeypatch.setattr(selection_procedure, "CALIBRATION_REPLICATES", 3)
    estate = _estate(tmp_path, toolkit_copy)
    estate.selection.write_text(_FIXTURE_MARGINALS, encoding="utf-8")
    _name_route(estate, "lowest-bic-calibrated")
    record_path = _stage_record(estate, diagnostic_record)

    record = _prepare(monkeypatch, toolkit_copy, estate)

    assert record.judgement == "delegated"
    assert record.targets == ALL_TARGETS
    assert record.procedure_outcome == {"dependence": "called"}
    completed = load_selection(estate.selection)
    assert completed.readiness == "complete"
    assert completed.stamp.identities["dependence-modelling"].implementation == "lowest-bic-calibrated"
    assert completed.stamp.inputs["dependence"] == {
        "path": "dependence_diagnostics/dependence_diagnostics.json",
        "sha256": hashlib.sha256(record_path.read_bytes()).hexdigest(),
    }
    assert completed.stamp.inputs["source"] == "test"
    assert [entry.event_class for entry in completed.dependence] == ["rain", "surge"]
    for entry in completed.dependence:
        entries = diagnostic_record[entry.event_class]
        lowest = min(range(len(entries)), key=lambda position: (entries[position]["bic"], position))
        expected = entries[lowest]["setting"]
        assert entry.fit_setting == FitSetting(
            expected["selection_criterion"],
            expected["parametric_method"],
            expected["tree_criterion"],
            expected["select_trunc_lvl"],
        )
        assert [fit.statistic for fit in entry.marginals] == _VOCABULARY[entry.event_class]
    inputs = read_fit_input(
        _FIXTURES / "accepted_marginals.json", _FIXTURES / "copula_input.json", _VOCABULARY, completed.dependence
    )
    for name, fit_input in inputs.items():
        refit(name, fit_input.statistics, fit_input.table, fit_input.fit_setting, seeded_generator(1, "fit", {})[0])


def test_a_ranking_no_setting_of_which_calibrates_is_refused_naming_every_setting_tried(
    tmp_path: Path, toolkit_copy: ToolkitCopy, monkeypatch: pytest.MonkeyPatch, diagnostic_record
) -> None:
    """Property: when no setting of a class reaches the threshold the step stops naming each setting tried, and the document is not written.

    Class: a threshold above every p-value, over the six settings of a class.
    Why it is required: the procedure must not choose a setting the test rejects, and the operator needs the
    list to choose by hand.
    What kills it: returning the first-ranked setting regardless of its p-value, or naming only the last tried.
    Second correct implementation: any order of fitting and testing; the same six names.
    """
    monkeypatch.setattr(selection_procedure, "CALIBRATION_REPLICATES", 3)
    monkeypatch.setattr(selection_procedure, "CALIBRATION_THRESHOLD", 1.5)
    estate = _estate(tmp_path, toolkit_copy)
    estate.selection.write_text(_FIXTURE_MARGINALS, encoding="utf-8")
    _name_route(estate, "lowest-bic-calibrated")
    _stage_record(estate, diagnostic_record)

    with pytest.raises(PreRunError) as caught:
        _prepare(monkeypatch, toolkit_copy, estate)

    message = str(caught.value)
    for setting in _GRID:
        assert diagnostics.setting_key(setting) in message
    assert estate.selection.read_text(encoding="utf-8") == _FIXTURE_MARGINALS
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
# and not computed by the function: the rows above a checkpoint name the later rows the run must also list,
# including the two view rows that read checkpoint outputs beside the chain (`ids_pooling` from the licence
# checkpoint and `ids_frequency` from the fit checkpoint). A row this mapping omits is admitted, which is
# T5's other rows. The two mappings differ in the rows a kept-absent run builds, which excludes the
# identification and joint-fit rows.
_HELD_ADDITIONS = {
    "observed_record_pre_selection": (
        "threshold_sweep",
        "observed_record_assembly",
        "combined_event_identification",
        "ids_thresholds",
        "ids_pooling",
        "ids_frequency",
    ),
    "per_source_event_selection": (
        "observed_record_assembly",
        "combined_event_identification",
        "ids_pooling",
        "ids_frequency",
    ),
    "observed_record_licence": (
        "observed_record_assembly",
        "combined_event_identification",
        "ids_pooling",
        "ids_frequency",
    ),
    "observed_record_assembly": ("combined_event_identification", "ids_frequency"),
    "event_frequency_fit": ("combined_event_identification", "ids_frequency"),
}
_KEPT_ADDITIONS = {
    "observed_record_pre_selection": (
        "threshold_sweep",
        "observed_record_assembly",
        "ids_thresholds",
        "ids_pooling",
        "ids_frequency",
    ),
    "per_source_event_selection": ("observed_record_assembly", "ids_pooling", "ids_frequency"),
    "observed_record_licence": ("observed_record_assembly", "ids_pooling", "ids_frequency"),
    "observed_record_assembly": ("ids_frequency",),
    "event_frequency_fit": ("ids_frequency",),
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
    targets = compute_targets("complete" if held else "none", False)
    expected = (_HELD_ADDITIONS if held else _KEPT_ADDITIONS).get(row, ())

    assert pre_run._rerun_additions((row,), targets) == expected


def test_the_lists_the_stacking_tests_name_are_admitted_over_the_shipped_table() -> None:
    """Property: the lists the stacking checks rebuild through the engine are admitted, so the refusal does not reach them.

    Class: the merge row with the identification row and the fit-checkpoint view row under the held list; the four tail rows under the held list.
    Why it is required: DR-13 adds to a list rather than replacing a row, and those two lists are the ones
    the engine measured rebuilding every row below them.
    What kills it: refusing every list that names a row above a checkpoint.
    Second correct implementation: a different rule that admits the same two lists.
    """
    held = compute_targets("complete", False)

    assert (
        pre_run._rerun_additions(("observed_record_assembly", "combined_event_identification", "ids_frequency"), held)
        == ()
    )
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
    """Property: under a held selection, the merge row listed with the identification row and the fit-checkpoint view row writes the record.

    Class: the list the refusal tells a user to write.
    Why it is required: a refusal naming rows to add is useful only if adding them is admitted.
    What kills it: refusing every list that names a row above a checkpoint.
    Second correct implementation: any rule that admits this list.
    """
    estate = _estate(tmp_path, toolkit_copy)
    estate.selection.write_text(VALID_SELECTION, encoding="utf-8")
    _write_rerun_list(estate, ("observed_record_assembly", "combined_event_identification", "ids_frequency"))

    _prepare(monkeypatch, toolkit_copy, estate)

    assert (estate.run_output / RUN_START_FILE).exists()


def test_a_rerun_list_without_the_fit_checkpoint_view_row_is_refused_by_a_kept_absent_run_and_admitted_with_it(
    tmp_path: Path, toolkit_copy: ToolkitCopy, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Property: with no selection, the merge row alone is refused naming `ids_frequency` to add, and the merge row with `ids_frequency` writes the record.

    Class: a kept-absent run, which builds no identification row, so the row to add is the view row that reads the fit checkpoint's output.
    Why it is required: the boundary is the run's targets, so a refusal naming a row the run does not build
    would be advice nothing can follow.
    What kills it: computing over the whole table and naming the identification row here.
    Second correct implementation: any rule that names `ids_frequency` and admits the longer list.
    """
    estate = _estate(tmp_path, toolkit_copy)
    _write_rerun_list(estate, ("observed_record_assembly",))

    with pytest.raises(PreRunError) as caught:
        _prepare(monkeypatch, toolkit_copy, estate)

    assert "ids_frequency" in str(caught.value)
    assert "combined_event_identification" not in str(caught.value)
    assert not (estate.run_output / RUN_START_FILE).exists()

    estate.configuration.write_text(
        estate.configuration.read_text(encoding="utf-8").split("\n[version_stacking]", 1)[0], encoding="utf-8"
    )
    _write_rerun_list(estate, ("observed_record_assembly", "ids_frequency"))

    _prepare(monkeypatch, toolkit_copy, estate)

    assert (estate.run_output / RUN_START_FILE).exists()
