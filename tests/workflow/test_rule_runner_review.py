"""Independent tests of the rule runner, the rule-body table and the entry file, written against the design.

Each arm registers a body under a name the graph does not hold and runs the runner in a temporary working
directory. The arms ask what the runner's own tests leave open: the order of the two writes, the exact
context a body is handed, a refused nested scope, a body that starts a thread, a failed body leaving the
scope closed, the table's exact contents, the stub's reach, and that both rendering branches of the workflow
file make one and the same call. The entry file's refusals are asserted here too, because the runner is the
only writer of it.
"""

from __future__ import annotations

import dataclasses
import json
import re
import threading
from pathlib import Path

import pytest

import multidriver_swg.workflow.graph as graph
import multidriver_swg.workflow.stubs as stubs
from multidriver_swg.method_attribution import (
    RecordingScopeError,
    implements_method,
    read_entries,
    recording_scope,
)
from multidriver_swg.method_attribution.entries import ENTRY_RULE, EntryFileError, write_entries
from multidriver_swg.run_configuration.provenance import ImplementationIdentity, read_identity
from multidriver_swg.run_configuration.revision_gate import running_revision
from multidriver_swg.workflow import rule_bodies, rule_runner
from multidriver_swg.workflow.graph import ENTRY_FILE, IDENTITY_FILE, output_classes
from multidriver_swg.workflow.rule_bodies import (
    ASSEMBLY_RULE,
    ATTRIBUTION_RULE,
    LABELLING_RULE,
    LICENCE_RULE,
    PRE_SELECTION_RULE,
    RULE_BODIES,
    STUB_BODY,
    RuleBody,
    RuleContext,
    body_for,
)
from multidriver_swg.workflow.rule_runner import run_rule
from multidriver_swg.workflow.stubs import run_stub_body, write_stub_outputs

SNAKEFILE = Path(rule_runner.__file__).with_name("Snakefile")


@implements_method("a-work")
def _first() -> int:
    """A tagged function."""
    return 1


@implements_method("b-work")
def _second() -> int:
    """Another tagged function."""
    return 2


def _register(monkeypatch: pytest.MonkeyPatch, name: str, run, implementation: str = "probe") -> None:
    """Register a body under `name` for one arm."""
    monkeypatch.setitem(rule_bodies.RULE_BODIES, name, RuleBody(implementation, run))


def _nothing(context: RuleContext) -> None:
    """A body that does nothing."""


def test_the_entry_file_is_written_before_the_identity_and_both_after_the_body(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    """Property: the body runs first, then the entry file is written, then the identity.

    Class: the order DR-10 fixes. Why: a failure between the two writes must leave an entry file with no
    identity rather than the reverse, and neither before the body has returned. Killed by: writing the
    identity first, or either before the body.
    """
    monkeypatch.chdir(tmp_path)
    events: list[str] = []
    real_persist = rule_runner.persist_identity

    def body(context: RuleContext) -> None:
        events.append("body")
        assert not (tmp_path / "ordered" / ENTRY_FILE).exists()
        assert not (tmp_path / "ordered" / IDENTITY_FILE).exists()

    def persist(path, identity, *, seed_origin):
        events.append("identity")
        assert (tmp_path / "ordered" / ENTRY_FILE).exists()
        real_persist(path, identity, seed_origin=seed_origin)

    _register(monkeypatch, "ordered", body)
    monkeypatch.setattr(rule_runner, "persist_identity", persist)

    run_rule("ordered", "probe-system", [], [])

    assert events == ["body", "identity"]


def test_a_failure_writing_the_entry_file_leaves_no_identity(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    """Property: if the entry file's write raises, the identity is not written."""
    monkeypatch.chdir(tmp_path)
    _register(monkeypatch, "half", _nothing)

    def refuse(path, identifiers):
        raise OSError("disk full")

    monkeypatch.setattr(rule_runner, "write_entries", refuse)

    with pytest.raises(OSError):
        run_rule("half", "probe-system", [], [])
    assert not (tmp_path / "half" / IDENTITY_FILE).exists()


def test_a_body_is_handed_the_exact_context_and_the_identity_it_will_record(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    """Property: `RuleContext` carries the row, its system, inputs and outputs as ordered tuples of paths, and the persisted identity."""
    monkeypatch.chdir(tmp_path)
    seen: list[RuleContext] = []
    _register(monkeypatch, "ctx", seen.append, implementation="the-body")

    run_rule("ctx", "owner-system", ["up/b.txt", "up/a.txt"], ["ctx/z.txt", "ctx/y.txt"])

    (context,) = seen
    assert context.rule_name == "ctx"
    assert context.system == "owner-system"
    assert context.inputs == (Path("up/b.txt"), Path("up/a.txt"))
    assert context.outputs == (Path("ctx/z.txt"), Path("ctx/y.txt"))
    assert isinstance(context.inputs, tuple) and isinstance(context.outputs, tuple)
    assert context.identity == ImplementationIdentity("owner-system", "the-body", running_revision(), ())
    assert context.display == {}
    persisted = read_identity(tmp_path / "ctx" / IDENTITY_FILE)
    assert persisted.identity == context.identity
    assert persisted.seed_origin is None


def test_run_rule_hands_the_rows_display_outcomes_to_the_context(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    """Property: `run_rule` passes its display mapping to the body's context unchanged, and an omitted display is the empty mapping."""
    monkeypatch.chdir(tmp_path)
    seen: list[RuleContext] = []
    _register(monkeypatch, "shown", seen.append)

    run_rule("shown", "owner-system", [], [], {"dependence": "called"})

    (context,) = seen
    assert context.display == {"dependence": "called"}


def test_the_context_and_the_body_record_are_frozen_with_the_designs_fields():
    """Property: `RuleContext` and `RuleBody` are frozen dataclasses with exactly the fields DR-10, DR-7 and DR-18 name."""
    assert [f.name for f in dataclasses.fields(RuleContext)] == [
        "rule_name",
        "system",
        "inputs",
        "outputs",
        "identity",
        "display",
        "cpus",
    ]
    assert [f.name for f in dataclasses.fields(RuleBody)] == ["implementation", "run"]
    assert RuleContext.__dataclass_params__.frozen and RuleBody.__dataclass_params__.frozen  # type: ignore[attr-defined]


def test_one_system_per_call_not_the_last_one_bound(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    """Property: two rules run one after the other each record the system they were called with."""
    monkeypatch.chdir(tmp_path)
    _register(monkeypatch, "one", _nothing)
    _register(monkeypatch, "two", _nothing)

    run_rule("one", "system-one", [], [])
    run_rule("two", "system-two", [], [])

    assert read_identity(tmp_path / "one" / IDENTITY_FILE).identity.system == "system-one"
    assert read_identity(tmp_path / "two" / IDENTITY_FILE).identity.system == "system-two"


def test_only_calls_made_inside_the_body_are_recorded_sorted_and_once(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    """Property: a tagged call before or after the runner is not in the file; calls inside are, sorted and unique."""
    monkeypatch.chdir(tmp_path)

    def body(context: RuleContext) -> None:
        _second()
        _first()
        _second()

    _register(monkeypatch, "scoped", body)
    _first()
    run_rule("scoped", "probe-system", [], [])
    _second()

    assert read_entries(tmp_path / "scoped" / ENTRY_FILE) == ("a-work", "b-work")
    text = (tmp_path / "scoped" / ENTRY_FILE).read_text(encoding="utf-8")
    assert text == json.dumps({"format": ENTRY_RULE, "entries": ["a-work", "b-work"]}, sort_keys=True, indent=2) + "\n"


def test_a_tagged_call_on_a_thread_the_body_starts_is_recorded(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    """Property: the runner's scope is process-wide, so a thread a body starts and joins records into the file."""
    monkeypatch.chdir(tmp_path)

    def body(context: RuleContext) -> None:
        worker = threading.Thread(target=_second)
        worker.start()
        worker.join()

    _register(monkeypatch, "threaded", body)

    run_rule("threaded", "probe-system", [], [])

    assert read_entries(tmp_path / "threaded" / ENTRY_FILE) == ("b-work",)


def test_a_failed_body_leaves_the_scope_closed_and_its_exception_unchanged(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    """Property: the very exception reaches the caller, no record is written, and a later scope opens and starts empty."""
    monkeypatch.chdir(tmp_path)
    marker = ValueError("failed")

    def body(context: RuleContext) -> None:
        _first()
        raise marker

    _register(monkeypatch, "failing", body)

    with pytest.raises(ValueError) as caught:
        run_rule("failing", "probe-system", [], [])

    assert caught.value is marker
    assert not (tmp_path / "failing" / ENTRY_FILE).exists()
    assert not (tmp_path / "failing" / IDENTITY_FILE).exists()
    with recording_scope() as scope:
        assert scope.identifiers() == ()


def test_the_runner_refuses_inside_an_open_scope_and_runs_no_body(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    """Property: calling the runner while a scope is open raises `RecordingScopeError`, runs no body and writes no record."""
    monkeypatch.chdir(tmp_path)
    ran: list[str] = []
    _register(monkeypatch, "nested", lambda context: ran.append("body"))

    with recording_scope(), pytest.raises(RecordingScopeError):
        run_rule("nested", "probe-system", [], [])

    assert ran == []
    assert not (tmp_path / "nested" / ENTRY_FILE).exists()
    assert not (tmp_path / "nested" / IDENTITY_FILE).exists()


def test_a_body_that_calls_the_runner_again_fails_and_writes_neither_record(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    """Property: a body may not nest a second runner call; the refusal surfaces and the outer rule writes nothing."""
    monkeypatch.chdir(tmp_path)
    _register(monkeypatch, "inner", _nothing)
    _register(monkeypatch, "outer", lambda context: run_rule("inner", "probe-system", [], []))

    with pytest.raises(RecordingScopeError):
        run_rule("outer", "probe-system", [], [])

    for rule in ("outer", "inner"):
        assert not (tmp_path / rule / ENTRY_FILE).exists()
        assert not (tmp_path / rule / IDENTITY_FILE).exists()


def test_the_runner_creates_the_rule_directory_and_accepts_an_existing_one(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    """Property: the directory need not exist, and an existing one with other files in it is kept."""
    monkeypatch.chdir(tmp_path)
    (tmp_path / "kept").mkdir()
    (tmp_path / "kept" / "other.txt").write_text("x", encoding="utf-8")
    _register(monkeypatch, "kept", _nothing)
    _register(monkeypatch, "fresh", _nothing)

    run_rule("kept", "probe-system", [], [])
    run_rule("fresh", "probe-system", [], [])

    assert (tmp_path / "kept" / "other.txt").read_text(encoding="utf-8") == "x"
    assert (tmp_path / "fresh" / ENTRY_FILE).exists()


IDS_VIEW_RULES = (
    "ids_thresholds",
    "ids_pooling",
    "ids_exclusion",
    "ids_statistics",
    "ids_marginals",
    "ids_lag_supports",
    "ids_dependence",
    "ids_frequency",
)


def test_the_table_holds_the_pre_selection_licence_merge_attribution_fit_candidate_fitting_acceptance_dependence_diagnostics_labelling_summary_event_occurrence_typing_validation_and_decision_view_rows_and_every_other_name_is_the_stub():
    """Property: the table's keys are the pre-selection, licence, merge, attribution, fit, per-source, combined-event, candidate-fitting, acceptance, dependence-diagnostics, labelling, summary, event-occurrence, simulated-event-typing, generator-validation, statistic-evidence, the eight decision-view rows and design-sampler rows, and a name it does not hold answers the stub itself."""
    assert set(RULE_BODIES) == {
        PRE_SELECTION_RULE,
        LICENCE_RULE,
        ATTRIBUTION_RULE,
        "event_frequency_fit",
        "per_source_event_selection",
        "threshold_sweep",
        "combined_event_identification",
        "marginal_distribution_fitting",
        "marginal_acceptance",
        "dependence_diagnostics",
        "dependence_modelling",
        ASSEMBLY_RULE,
        LABELLING_RULE,
        "selection_summary",
        "event_occurrence_counts",
        "event_occurrence_candidates",
        "simulated_event_typing",
        "generator_validation",
        "boundary_condition_output",
        "timeseries_synthesis",
        "ids_statistic_evidence",
        *IDS_VIEW_RULES,
        "monte_carlo_design_storms",
        "timeseries_synthesis_design",
        "boundary_condition_output_design",
    }
    assert RULE_BODIES["event_frequency_fit"].implementation == "frequency-rules"
    assert RULE_BODIES["per_source_event_selection"].implementation == "event-rules"
    assert RULE_BODIES["threshold_sweep"].implementation == "event-rules"
    assert RULE_BODIES["combined_event_identification"].implementation == "event-rules"
    assert RULE_BODIES["marginal_distribution_fitting"].implementation == "marginal-fitting"
    assert RULE_BODIES["marginal_acceptance"].implementation == "marginal-fitting"
    assert RULE_BODIES["dependence_diagnostics"].implementation == "dependence-diagnostics"
    assert RULE_BODIES["dependence_modelling"].implementation == "dependence-diagnostics"
    assert RULE_BODIES[LABELLING_RULE].implementation == "frequency-rules"
    assert RULE_BODIES["selection_summary"].implementation == "selection-summary"
    assert RULE_BODIES["event_occurrence_counts"].implementation == "event-occurrence-modelling"
    assert RULE_BODIES["event_occurrence_candidates"].implementation == "event-occurrence-modelling"
    assert RULE_BODIES["simulated_event_typing"].implementation == "event-rules"
    assert RULE_BODIES["generator_validation"].implementation == "validation-rule"
    assert RULE_BODIES["boundary_condition_output"].implementation == "boundary-condition-output"
    assert RULE_BODIES["timeseries_synthesis"].implementation == "timeseries-synthesis"
    assert RULE_BODIES["ids_statistic_evidence"].implementation == "view"
    for rule in IDS_VIEW_RULES:
        assert RULE_BODIES[rule].implementation == "view", rule
    assert LICENCE_RULE == "observed_record_licence"
    assert ATTRIBUTION_RULE == "method_attribution"
    assert LABELLING_RULE == "event_frequency_labelling"
    for rule in (LICENCE_RULE, ATTRIBUTION_RULE, LABELLING_RULE):
        assert rule in {row.name for row in graph.GRAPH}
    assert RULE_BODIES[PRE_SELECTION_RULE].implementation == "assembly-rules"
    assert RULE_BODIES[LICENCE_RULE].implementation == "assembly-rules"
    assert RULE_BODIES[ASSEMBLY_RULE].implementation == "assembly-rules"
    assert RULE_BODIES[ATTRIBUTION_RULE].implementation == "use-resolution"
    assert body_for("no_such_rule") is STUB_BODY
    assert body_for("") is STUB_BODY
    assert body_for(LICENCE_RULE) is RULE_BODIES[LICENCE_RULE]
    assert body_for(ATTRIBUTION_RULE) is RULE_BODIES[ATTRIBUTION_RULE]
    assert body_for(LICENCE_RULE).run is not write_stub_outputs
    assert RuleBody("stub", run_stub_body) == STUB_BODY


def test_every_row_of_the_graph_resolves_to_a_body_naming_an_implementation():
    """Property: each row's name resolves to a body whose implementation is a non-empty string."""
    for rule in graph.GRAPH:
        assert isinstance(body_for(rule.name).implementation, str) and body_for(rule.name).implementation


def test_the_stub_writes_only_empty_outputs_and_no_record(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    """Property: `write_stub_outputs` creates each output empty, with its parent directory, and writes no identity or entry file."""
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(stubs, "_require_stub_graph", lambda *args, **kwargs: None)
    context = RuleContext(
        "stubbed",
        "probe-system",
        (),
        (Path("stubbed/deep/one.bin"), Path("stubbed/two.bin")),
        ImplementationIdentity("probe-system", "stub", "x", ()),
    )

    write_stub_outputs(context)

    assert (tmp_path / "stubbed" / "deep" / "one.bin").read_bytes() == b""
    assert (tmp_path / "stubbed" / "two.bin").read_bytes() == b""
    assert sorted(path.name for path in (tmp_path / "stubbed").rglob("*") if path.is_file()) == ["one.bin", "two.bin"]


def test_both_rendering_branches_make_the_one_same_call_and_nothing_else_writes_the_records():
    """Property: the workflow file calls `run_rule(params.rule_name, params.system, list(input), list(output), params.display)` twice, and calls no stub or identity writer itself."""
    text = SNAKEFILE.read_text(encoding="utf-8")
    calls = re.findall(r"^\s*run_rule\(.*\)\s*$", text, re.M)

    assert [call.strip() for call in calls] == [
        "run_rule(params.rule_name, params.system, list(input), list(output), params.display)"
    ] * 2
    for name in ("write_stub_outputs", "write_licence_stub", "persist_identity", "write_entries", "recording_scope"):
        assert not re.search(rf"^(?!\s*#).*\b{name}\b", text, re.M), name


def test_the_entry_file_name_is_the_graphs_constant_beside_the_identity_file_and_is_listed_after_it():
    """Property: `ENTRY_FILE` is `method_entries.json`, and each row lists outputs, then identity file, then entry file."""
    assert ENTRY_FILE == "method_entries.json"
    listing = output_classes()
    for rule in graph.GRAPH:
        rows = [(name, output, cls) for name, output, cls in listing if name == rule.name]
        assert [output for _, output, _ in rows] == [*rule.outputs, IDENTITY_FILE, ENTRY_FILE]
        assert rows[-1][2] == rows[-2][2] == "Run provenance records"


def test_write_entries_sorts_dedups_and_takes_any_iterable(tmp_path: Path):
    """Property: an unsorted list with repeats and a generator both write the sorted, duplicate-free file."""
    path = tmp_path / "e.json"

    write_entries(path, ["b-work", "a-work", "b-work"])
    assert read_entries(path) == ("a-work", "b-work")
    write_entries(path, (name for name in ("z-work", "y-work")))
    assert read_entries(path) == ("y-work", "z-work")
    write_entries(path, [])
    assert path.read_text(encoding="utf-8") == '{\n  "entries": [],\n  "format": "method-entries:1"\n}\n'


@pytest.mark.parametrize(
    "text",
    [
        "",
        "not json",
        "[]",
        "null",
        '"method-entries:1"',
        "{}",
        '{"format": "method-entries:1"}',
        '{"entries": []}',
        '{"format": "method-entries:2", "entries": []}',
        '{"format": 1, "entries": []}',
        '{"format": null, "entries": []}',
        '{"format": "method-entries:1", "entries": [], "extra": 1}',
        '{"format": "method-entries:1", "entries": "a-work"}',
        '{"format": "method-entries:1", "entries": null}',
        '{"format": "method-entries:1", "entries": [1]}',
        '{"format": "method-entries:1", "entries": ["a-work", null]}',
        '{"format": "method-entries:1", "entries": [["a-work"]]}',
        '{"format": "method-entries:1", "entries": {"a-work": 1}}',
    ],
)
def test_each_refusal_of_the_reader_is_one_entry_file_error_naming_the_file(tmp_path: Path, text: str):
    """Property: every document that is not the form raises `EntryFileError`, and the message names the file."""
    path = tmp_path / "named_entries.json"
    path.write_text(text, encoding="utf-8")

    with pytest.raises(EntryFileError, match="named_entries.json"):
        read_entries(path)


def test_a_file_that_is_not_text_is_an_entry_file_error_naming_the_file(tmp_path: Path):
    """Property: bytes that are not UTF-8 are a document that does not parse, refused as the form's own error."""
    path = tmp_path / "bytes_entries.json"
    path.write_bytes(b"\xff\xfe\x00{")

    with pytest.raises(EntryFileError, match="bytes_entries.json"):
        read_entries(path)


def test_the_reader_takes_a_string_path_and_returns_entries_in_file_order(tmp_path: Path):
    """Property: `read_entries` accepts `str`, and a hand-edited file reads back in its own order (only the writer sorts)."""
    path = tmp_path / "e.json"
    path.write_text('{"entries": ["b-work", "a-work"], "format": "method-entries:1"}', encoding="utf-8")

    assert read_entries(str(path)) == ("b-work", "a-work")


def test_the_rows_of_one_system_name_one_implementation():
    """A run is refused as mixed when two rows of one system persist unequal implementation names."""
    names: dict[str, set[str]] = {}
    for row in graph.GRAPH:
        if row.name in RULE_BODIES:
            names.setdefault(row.system, set()).add(RULE_BODIES[row.name].implementation)

    assert {system: found for system, found in names.items() if len(found) > 1} == {}
