"""Tests of the rule runner: what a body is handed, what the two files hold, and that a failed body writes neither.

A body is registered in the table for the length of one arm, because the shipped table holds the licence row
and every other row is the stub. The runner resolves a body by NAME, so the arms register a name the graph
does not hold and call the runner with it: that is the seam a compute system's plan will use, and it is the
one under test here.

Each arm runs in a temporary working directory, because a rule's artifacts are paths relative to the engine's
working directory, and each reads the files back through the modules that own their forms rather than through
a second parser.
"""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from multidriver_swg.method_attribution import implements_method, read_entries, recording_scope
from multidriver_swg.run_configuration.provenance import read_identity
from multidriver_swg.run_configuration.revision_gate import running_revision
from multidriver_swg.run_configuration.seed_propagation import SeedOrigin, seeded_generator
from multidriver_swg.workflow import rule_bodies
from multidriver_swg.workflow.graph import ENTRY_FILE, IDENTITY_FILE
from multidriver_swg.workflow.rule_bodies import RuleBody, RuleContext
from multidriver_swg.workflow.rule_runner import run_rule
from multidriver_swg.workflow.ruling_stop import REQUIRED_ENTRIES_KEY
from tests.workflow.conftest import write_stub_graph_record


def _writes_only(context: RuleContext) -> None:
    """A body that writes its one output and calls no tagged function, so the scope records nothing."""
    path = Path(context.outputs[0])
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("computed", encoding="utf-8")


@implements_method("gumbel-19-58")
def _estimate(values: list[float]) -> float:
    """A tagged function whose call is what the scope records."""
    return max(values)


def _body_calling_a_tagged_function(context: RuleContext) -> None:
    """A body that writes its output and then calls a tagged function."""
    Path(context.outputs[0]).parent.mkdir(parents=True, exist_ok=True)
    Path(context.outputs[0]).write_text("computed", encoding="utf-8")
    _estimate([1.0, 2.0])


def _failing_body(context: RuleContext) -> None:
    """A body that fails before returning, so the runner must write neither record."""
    raise RuntimeError(f"the body for {context.rule_name} failed")


def _drawing_body(context: RuleContext) -> SeedOrigin:
    """A body that draws from a fixed seed and returns the origin its stream was built from."""
    Path(context.outputs[0]).parent.mkdir(parents=True, exist_ok=True)
    Path(context.outputs[0]).write_text("drawn", encoding="utf-8")
    _generator, origin = seeded_generator(7, context.rule_name, {})
    return origin


def _nothing_body(context: RuleContext) -> None:
    """A body that draws nothing, so the runner records no origin."""
    Path(context.outputs[0]).parent.mkdir(parents=True, exist_ok=True)
    Path(context.outputs[0]).write_text("plain", encoding="utf-8")


def _wrong_return(context: RuleContext) -> object:
    """A body whose return is neither a `SeedOrigin` nor `None`, which the runner must refuse."""
    Path(context.outputs[0]).parent.mkdir(parents=True, exist_ok=True)
    Path(context.outputs[0]).write_text("mystery", encoding="utf-8")
    return "an origin"


def _drawing_then_failing(context: RuleContext) -> SeedOrigin:
    """A body that builds its stream and then fails, so the origin it would have returned is never written."""
    _generator, _origin = seeded_generator(7, context.rule_name, {})
    raise RuntimeError(f"the body for {context.rule_name} drew and then failed")


def _registered(monkeypatch: pytest.MonkeyPatch, name: str, body: RuleBody) -> None:
    """Register `body` under `name` for the length of one arm."""
    monkeypatch.setitem(rule_bodies.RULE_BODIES, name, body)


def _run(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, name: str, system: str = "probe-system") -> Path:
    """Run `name` in `tmp_path` over one declared output and return the rule's directory."""
    monkeypatch.chdir(tmp_path)
    run_rule(name, system, [], [f"{name}/artifact.txt"])

    return tmp_path / name


def test_a_body_that_calls_a_tagged_function_records_it_and_its_identity_names_the_body(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    """Property: the entry file names the tagged call and the identity names the body's implementation and the row's system.

    Class: a compute system's body, which replaces a stub by one table entry. Why: this is the whole seam —
    a body supplies computation, the runner supplies the record — so an entry file that missed the call or an
    identity that named `stub` would attribute a system's artifact to nothing. Killed by: writing the entry
    file from the scope before the body runs, or building the identity from a constant rather than from the
    body's `implementation`. Second correct implementation: any runner that reads the table by name and, in the same
    order, writes the files.
    """
    _registered(monkeypatch, "probe", RuleBody("probe-implementation", _body_calling_a_tagged_function))

    directory = _run(tmp_path, monkeypatch, "probe")

    assert read_entries(directory / ENTRY_FILE) == ("gumbel-19-58",)
    persisted = read_identity(directory / IDENTITY_FILE)
    identity = persisted.identity
    assert identity.implementation == "probe-implementation"
    assert identity.system == "probe-system"
    assert identity.code_version == running_revision()
    assert persisted.seed_origin is None


def test_the_stub_writes_an_empty_entry_file_and_records_that_it_is_the_stub(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    """Property: a rule the table does not hold runs the stub, which writes `entries: []` and an identity naming `stub`.

    Class: every row of the shipped graph, where no compute system has a body yet. Why: the shipped run must
    be whole and must say of every artifact that no system produced it; an entry file missing from a stub's
    directory would read as a job that never ran. Killed by: a table that refuses an unlisted name, or a
    runner that writes the entry file only when the scope recorded something.
    """
    write_stub_graph_record(tmp_path)
    directory = _run(tmp_path, monkeypatch, "no_such_row")

    assert read_entries(directory / ENTRY_FILE) == ()
    identity = read_identity(directory / IDENTITY_FILE).identity
    assert identity.implementation == "stub"
    assert identity.system == "probe-system"


def test_a_body_that_raises_writes_neither_record_and_the_runner_re_raises(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    """Property: a body that raises leaves no entry file and no identity, and the exception reaches the caller.

    Class: a body whose computation fails, which is the case a run stops on. Why: a half-written record
    would let a later rule attribute a failed body's artifact, and a runner that swallowed the exception
    would let the engine record the rule as done. Killed by: writing the files before the body runs, or
    writing them in a `finally`. Second correct implementation: a body run without a scope, as long as the
    files are still written only after it returns.
    """
    _registered(monkeypatch, "failing", RuleBody("failing", _failing_body))

    with pytest.raises(RuntimeError):
        _run(tmp_path, monkeypatch, "failing")

    directory = tmp_path / "failing"
    assert not (directory / ENTRY_FILE).exists()
    assert not (directory / IDENTITY_FILE).exists()


def test_the_licence_row_writes_the_licence_document_through_the_runner(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    """Property: `observed_record_licence` run through the runner, with no registered body, writes its declared output as the checkpoint document.

    Class: the table's answer for a checkpoint row that holds no registered body, reached by the name the table keys it on.
    The licence row's registered body reads the run's product documents and has its own checks; this one removes the
    entry so the runner's own derivation of the checkpoint body from the row is what runs. Why: the stop reads this
    document, so a runner that bypassed the table, or a table keyed by another name, would write an empty file where
    the run expects a licence. Killed by: a table whose key disagrees with the row's name, or a body the runner never
    calls.
    """
    monkeypatch.chdir(tmp_path)
    write_stub_graph_record(tmp_path)
    monkeypatch.delitem(rule_bodies.RULE_BODIES, "observed_record_licence")

    run_rule("observed_record_licence", "observed-record-assembly", [], ["observed_record_licence/licence.json"])

    document = (tmp_path / "observed_record_licence" / "licence.json").read_text(encoding="utf-8")
    assert REQUIRED_ENTRIES_KEY in document
    assert read_entries(tmp_path / "observed_record_licence" / ENTRY_FILE) == ()


def test_the_scope_is_closed_before_the_files_are_written(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    """Property: a tagged call the arm makes outside the body, after the runner returned, is not in the file.

    Class: the scope's lifetime, which the runner owns rather than the body. Why: the entry file must hold
    what THIS body recorded; a record that kept collecting after the body returned would attribute a later
    call, or another rule's, to this rule. Killed by: a runner that opens the scope without closing it, or one
    that writes the live set rather than the handle's snapshot. Second correct implementation: reading the
    handle's identifiers after the block, as this runner does.
    """
    _registered(monkeypatch, "probe", RuleBody("probe-implementation", _writes_only))
    directory = _run(tmp_path, monkeypatch, "probe")
    before = (directory / ENTRY_FILE).read_text(encoding="utf-8")

    with recording_scope() as later:
        _estimate([3.0])
    after = (directory / ENTRY_FILE).read_text(encoding="utf-8")

    assert later.identifiers() == ("gumbel-19-58",)
    assert before == after
    assert read_entries(directory / ENTRY_FILE) == ()


def test_a_body_that_draws_has_the_origin_it_returns_persisted(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    """Property: a body that returns a `SeedOrigin` has that origin written beside the identity it also gets.

    Class: a drawing body, which is the one channel by which an origin can reach the identity file now that
    the runner owns the write (DR-10). Why: the origin is what a later run replays, and a runner that dropped
    the return value would record a drawing rule as one that drew nothing. Killed by: ignoring the body's
    return value, or passing a constant `None`. Second correct implementation: any runner that persists what
    the body returned, in the same order after the body.
    """
    monkeypatch.chdir(tmp_path)
    _registered(monkeypatch, "draw", RuleBody("drawing", _drawing_body))

    run_rule("draw", "probe-system", [], ["draw/artifact.txt"])

    persisted = read_identity(tmp_path / "draw" / IDENTITY_FILE)
    assert persisted.seed_origin is not None
    assert persisted.seed_origin.run_seed == 7
    assert persisted.identity.implementation == "drawing"


def test_a_body_that_draws_nothing_persists_an_absent_origin(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    """Property: a body returning `None` has `seed_origin` written as an explicit null, not left out.

    Class: every body the shipped table holds, none of which draws. Why: the persisted form takes the origin
    as a required keyword, and a record that omitted the key would be refused by its own reader rather than
    saying the rule drew nothing. Killed by: writing the file without the key, or defaulting it at the writer.
    """
    monkeypatch.chdir(tmp_path)
    _registered(monkeypatch, "plain", RuleBody("plain", _nothing_body))

    run_rule("plain", "probe-system", [], ["plain/artifact.txt"])

    record = json.loads((tmp_path / "plain" / IDENTITY_FILE).read_text(encoding="utf-8"))
    assert "seed_origin" in record and record["seed_origin"] is None
    assert read_identity(tmp_path / "plain" / IDENTITY_FILE).seed_origin is None


def test_a_body_that_returns_something_else_is_refused_naming_the_rule_and_writes_neither_file(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    """Property: a return value that is neither a `SeedOrigin` nor `None` raises `TypeError` naming the rule, and neither file is written.

    Class: a body whose return the identity file cannot carry, which is the mistake a new body makes when it
    returns its own value. Why: the writer would either refuse deep inside its form or, worse, write an
    object nothing can replay, and the rule that made the mistake is the one a reader must be told. Killed
    by: passing the value through to `persist_identity`, or refusing after the entry file is written.
    """
    monkeypatch.chdir(tmp_path)
    _registered(monkeypatch, "confused", RuleBody("confused", _wrong_return))  # type: ignore[arg-type]

    with pytest.raises(TypeError, match="confused"):
        run_rule("confused", "probe-system", [], ["confused/artifact.txt"])

    directory = tmp_path / "confused"
    assert not (directory / ENTRY_FILE).exists()
    assert not (directory / IDENTITY_FILE).exists()


def test_a_body_that_draws_and_then_raises_writes_neither_file(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    """Property: a body that builds its stream and then raises leaves no entry file and no identity, so its origin is never written.

    Class: the drawing case of the failure rule. Why: an origin written for a job that produced no artifact
    would name a stream the run never used, and the provenance file would carry it. Killed by: writing the
    identity before the body returns, or in a `finally`.
    """
    monkeypatch.chdir(tmp_path)
    _registered(monkeypatch, "drawn-failure", RuleBody("stub", _drawing_then_failing))

    with pytest.raises(RuntimeError):
        run_rule("drawn-failure", "probe-system", [], ["drawn-failure/artifact.txt"])

    directory = tmp_path / "drawn-failure"
    assert not (directory / ENTRY_FILE).exists()
    assert not (directory / IDENTITY_FILE).exists()
