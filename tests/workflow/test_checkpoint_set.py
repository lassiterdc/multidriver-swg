"""Check the checkpoint set: the reader resolver, the stop over hand-built tables, and the stub reader and writer.

Every check here is pure: a tuple of rows, a callable from a row to the entries its reader reports, and a
selection document are the whole of what these functions take, so no engine and no estate is built. The
tables are hand-built rather than read from `GRAPH` because the stop's arms need two checkpoints in a
chain, two on independent branches, and a table with no checkpoint at all — shapes worth testing on their
own, including ones the shipped table also has now that the fit's row has landed.

The field itself — `checkpoint_reader`, its form refusal and the `checkpoint` property — is checked in
`test_graph.py` beside the row's other fields.
"""

from __future__ import annotations

import json
from pathlib import Path

import pytest

import multidriver_swg.workflow.stubs as stubs
from multidriver_swg.run_configuration.selection_artifact import SelectionArtifact
from multidriver_swg.workflow.graph import GRAPH, RuleSpec
from multidriver_swg.workflow.ruling_stop import (
    LICENCE_FILE,
    REQUIRED_ENTRIES_KEY,
    RulingStopError,
    resolve_reader,
    stop_targets,
    stub_checkpoint_reader,
)

# A reader path the hand-built rows carry. `stop_targets` never resolves it: the `lacks` argument stands in
# for the reader, which is what lets the stop be checked without a module on the path.
CHAIN_READER = "checkpoint_set:reader"

# The end-of-run record, which the pre-run step puts last in every target list and no row produces.
RECORD = "end_of_run/record"


def _chain() -> tuple[RuleSpec, ...]:
    """Return the chain `a -> cp1 -> b -> cp2 -> c`, then a row whose reads are computed.

    The last row has `method_attribution`'s shape: no reads, its own output, and no row that reaches it as
    a downstream row, so the cut has to leave it in.
    """
    return (
        RuleSpec(name="a", system="s", outputs=("a.json",)),
        RuleSpec(name="cp1", system="s", reads=("a.json",), outputs=("cp1.json",), checkpoint_reader=CHAIN_READER),
        RuleSpec(name="b", system="s", reads=("cp1.json",), outputs=("b.json",)),
        RuleSpec(name="cp2", system="s", reads=("b.json",), outputs=("cp2.json",), checkpoint_reader=CHAIN_READER),
        RuleSpec(name="c", system="s", reads=("cp2.json",), outputs=("c.json",)),
        RuleSpec(name="attribution", system="s", outputs=("citation_section.html",)),
    )


def _targets(rows: tuple[RuleSpec, ...]) -> list[str]:
    """Return every row's output path in table order, then the end-of-run record."""
    return [f"{rule.name}/{output}" for rule in rows for output in rule.outputs] + [RECORD]


def _directories(targets: tuple[str, ...]) -> list[str]:
    """Return the rule directory of each target, in the order given."""
    return [target.split("/", 1)[0] for target in targets]


class _Lacks:
    """A `lacks` for `stop_targets`: reports one entry for each checkpoint row named, and records every row it is asked about."""

    def __init__(self, *lacking: str) -> None:
        self._lacking = frozenset(lacking)
        self.asked: list[str] = []

    def __call__(self, rule: RuleSpec) -> tuple[str, ...]:
        """Return the entries this row's reader reports, recording the question."""
        self.asked.append(rule.name)
        return ("compound.rainfall_depth",) if rule.name in self._lacking else ()


def test_every_checkpoint_rows_reader_resolves_through_the_resolver_to_a_callable() -> None:
    """Property: each checkpoint row of the shipped table names a reader path that `resolve_reader` turns into a callable.

    Class: every checkpoint row of the constant table — the population a plan re-points, not a list here.
    Why it is required: the path is text in a data-only module, so nothing checks it at import; a row whose
    path does not resolve would be a checkpoint the stop can never ask, and the run would build past it.
    What kills it: a misspelled module or attribute, or a path naming a constant instead of a function.
    Second correct implementation: `importlib` in the test and `getattr` twice; the same callables.
    """
    checkpoints = [rule for rule in GRAPH if rule.checkpoint]

    assert checkpoints
    for rule in checkpoints:
        assert callable(resolve_reader(rule.checkpoint_reader))  # type: ignore[arg-type]


def test_the_stub_reader_resolves_to_the_function_the_module_defines() -> None:
    """Property: `resolve_reader` returns the module's own object for the stub reader's path, not a copy or a wrapper.

    Class: the one path both shipped checkpoint rows name.
    Why it is required: the class of defect a resolver can introduce is a callable that is not the reader
    the owning system published; identity is what says the row reaches that function.
    What kills it: a resolver that returns a partial, a lambda, or a re-exported alias.
    Second correct implementation: `importlib.import_module(...).stub_checkpoint_reader`; the same object.
    """
    assert resolve_reader("multidriver_swg.workflow.ruling_stop:stub_checkpoint_reader") is stub_checkpoint_reader


@pytest.mark.parametrize(
    "path",
    [
        pytest.param("multidriver_swg.workflow.ruling_stop:absent", id="absent-attribute"),
        pytest.param("multidriver_swg.no_such_module:f", id="module-that-does-not-import"),
        pytest.param("multidriver_swg.workflow.ruling_stop:LICENCE_FILE", id="not-callable"),
    ],
)
def test_resolve_reader_refuses_a_path_that_does_not_name_a_callable(path: str) -> None:
    """Property: an absent attribute, a module that does not import, and an attribute that is not callable are each refused with `RulingStopError` naming the path.

    Class: the three refusals the resolver owns, one per branch.
    Why it is required: each is a row the stop would otherwise fail on with an exception naming nothing a
    reader can repair — an `AttributeError`, an `ImportError`, or a `TypeError` at the call site.
    What kills it: letting the underlying exception escape, or a message that names only the module.
    Second correct implementation: `hasattr` and `callable` checks in another order; the same three
    refusals, each carrying the whole path.
    """
    with pytest.raises(RulingStopError) as caught:
        resolve_reader(path)

    assert path in str(caught.value)


def test_a_lack_at_the_first_checkpoint_keeps_the_rows_before_it_the_attribution_row_and_the_record() -> None:
    """Property: when the first checkpoint reports, the rows downstream of it are cut, the attribution row and the record are kept, and no later checkpoint is asked.

    Class: the hand-built chain with a reading `lacks` at `cp1`.
    Why it is required: a stopped run's report must still carry the citation section and the run its
    closing record, and a checkpoint below an already-cut row never runs, so asking its reader would be a
    file read whose answer the cut already decided.
    What kills it: cutting by table position (which drops the attribution row), or asking `cp2` anyway.
    Second correct implementation: filtering by the downstream set of every reporting checkpoint; the same
    four directories.
    """
    rows = _chain()
    lacks = _Lacks("cp1")

    stopped = stop_targets(_targets(rows), lacks, table=rows)

    assert _directories(stopped) == ["a", "cp1", "attribution", "end_of_run"]
    assert lacks.asked == ["cp1"]


def test_a_lack_at_the_second_checkpoint_only_cuts_below_it() -> None:
    """Property: when only the second checkpoint reports, every row up to it is kept and only its downstream rows are cut.

    Class: the same chain with `cp1` reporting nothing and `cp2` reporting.
    Why it is required: an answer of "nothing missing" means the run continues past that checkpoint, so the
    cut must be the union of the reporting checkpoints' downstream rows and nothing else.
    What kills it: cutting at the last checkpoint regardless of its answer, or an empty answer treated as a lack.
    Second correct implementation: the same walk with the cut accumulated as a set; the same six directories.
    """
    rows = _chain()
    lacks = _Lacks("cp2")

    stopped = stop_targets(_targets(rows), lacks, table=rows)

    assert _directories(stopped) == ["a", "cp1", "b", "cp2", "attribution", "end_of_run"]
    assert lacks.asked == ["cp1", "cp2"]


def test_two_checkpoints_on_independent_branches_cut_the_union_of_their_downstream_rows() -> None:
    """Property: two checkpoints with no row between them both reporting cut exactly the union of their downstream rows.

    Class: a table holding `a -> cp1 -> b` and `d -> cp2 -> e`, both readers reporting.
    Why it is required: the graph may hold several checkpoints, so the cut is a union and not the answer of
    one row; a walk that stopped at the first reporting checkpoint would leave the other branch building
    on an entry its own reader withheld.
    What kills it: returning at the first reporting checkpoint, or replacing the cut instead of adding to it.
    Second correct implementation: one pass collecting every reporting checkpoint, then one filter; the same
    four kept directories.
    """
    rows = (
        RuleSpec(name="a", system="s", outputs=("a.json",)),
        RuleSpec(name="cp1", system="s", reads=("a.json",), outputs=("cp1.json",), checkpoint_reader=CHAIN_READER),
        RuleSpec(name="b", system="s", reads=("cp1.json",), outputs=("b.json",)),
        RuleSpec(name="d", system="s", outputs=("d.json",)),
        RuleSpec(name="cp2", system="s", reads=("d.json",), outputs=("cp2.json",), checkpoint_reader=CHAIN_READER),
        RuleSpec(name="e", system="s", reads=("cp2.json",), outputs=("e.json",)),
    )
    lacks = _Lacks("cp1", "cp2")

    stopped = stop_targets(_targets(rows), lacks, table=rows)

    assert _directories(stopped) == ["a", "cp1", "d", "cp2", "end_of_run"]


def test_a_checkpoint_with_no_kept_target_below_it_is_never_asked() -> None:
    """Property: when the target list reaches no row downstream of a checkpoint, that checkpoint's reader is not called.

    Class: the chain with a target list holding only `a`'s output, and both readers reporting if asked.
    Why it is required: the engine runs a checkpoint whose output a kept target needs, and one no kept
    target lies below cuts nothing, so asking its reader is a file read that cannot change the answer.
    What kills it: asking every checkpoint row in table order without the target test.
    Second correct implementation: filtering the table's checkpoints to those with a kept target below them
    first, then asking each; the same empty `asked` list.
    """
    rows = _chain()
    lacks = _Lacks("cp1", "cp2")

    stopped = stop_targets(["a/a.json"], lacks, table=rows)

    assert stopped == ("a/a.json",)
    assert lacks.asked == []


def test_a_table_with_no_checkpoint_returns_the_targets_unchanged() -> None:
    """Property: a table holding no checkpoint row returns the given targets, in the given order, and asks nothing.

    Class: a two-row table with no reader anywhere.
    Why it is required: the workflow file calls the stop on every run, so a table with no checkpoint must
    be the identity rather than an error or an empty list.
    What kills it: a run-length check that raises when the table holds none, or reordering the result.
    Second correct implementation: an early return when no row names a reader; the same list.
    """
    rows = (
        RuleSpec(name="a", system="s", outputs=("a.json",)),
        RuleSpec(name="b", system="s", reads=("a.json",), outputs=("b.json",)),
    )
    targets = _targets(rows)
    lacks = _Lacks()

    assert stop_targets(targets, lacks, table=rows) == tuple(targets)
    assert lacks.asked == []


class _Rulings:
    """The one member `missing_entries` reads from a selection: the ruling a statistic's samples were pooled under."""

    def __init__(self, *ruled: str) -> None:
        self._ruled = frozenset(ruled)

    def pooling_ruling(self, statistic: str) -> str | None:
        """Return the ruling's decision for `statistic`, or `None` when the document rules nothing there."""
        return "pooled" if statistic in self._ruled else None


def _selection(*ruled: str) -> SelectionArtifact:
    """Return an object carrying `ruled` where the stub reader looks its rulings up."""
    return _Rulings(*ruled)  # type: ignore[return-value]


def test_the_stub_reader_reports_the_documents_entries_the_selection_lacks(tmp_path: Path) -> None:
    """Property: the stub reader returns the entries the file holds that the selection rules nothing about, and the empty tuple when it does.

    Class: no selection, a selection holding no ruling for the entry, and a selection holding it.
    Why it is required: this reader is what both shipped checkpoint rows name, so its answer is the whole
    of what the run's stop decides until the owning plans publish their own readers.
    What kills it: ignoring the selection, or reading the entry's event class instead of its statistic.
    Second correct implementation: `missing_entries` over the document's list; the same three answers.
    """
    path = tmp_path / LICENCE_FILE
    path.write_text(json.dumps({REQUIRED_ENTRIES_KEY: ["compound.rainfall_depth"]}), encoding="utf-8")

    assert stub_checkpoint_reader(path, None) == ("compound.rainfall_depth",)
    assert stub_checkpoint_reader(path, _selection()) == ("compound.rainfall_depth",)
    assert stub_checkpoint_reader(path, _selection("rainfall_depth")) == ()


def test_the_stub_reader_refuses_a_document_with_another_key(tmp_path: Path) -> None:
    """Property: a stub document whose only key is not `required_entries` is refused with `RulingStopError` naming the key.

    Class: a document carrying `entries` in place of the one key the form states.
    Why it is required: the reader's answer decides whether the run stops, and a document it cannot parse
    must not read as "nothing is required"; the message has to name the key so the writer can repair it.
    What kills it: `.get(REQUIRED_ENTRIES_KEY, [])`, which turns the wrong key into no requirement.
    Second correct implementation: `required_entries` refusing the key set before the list is read; the same
    refusal and the same name.
    """
    path = tmp_path / LICENCE_FILE
    path.write_text(json.dumps({"entries": []}), encoding="utf-8")

    with pytest.raises(RulingStopError) as caught:
        stub_checkpoint_reader(path, None)

    assert "entries" in str(caught.value)


def test_the_stub_writer_writes_the_mappings_list_for_a_named_row_and_nothing_for_another(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Property: the writer writes `{"required_entries": [...]}` from the mapping read at call time, an unnamed row getting `[]`, and the shipped mapping is empty.

    Class: the shipped mapping, one row set to one entry, and a different row under the same setting.
    Why it is required: the shipped graph must never stop, a test or probe must be able to set the mapping
    for one checkpoint without changing another, and a mapping read at import would ignore the setting.
    What kills it: reading the mapping at import, writing a non-empty shipped default, or keying the
    document on the rule name rather than the row's own entry.
    Second correct implementation: passing the entries as an argument; this check would change its call.
    """
    assert stubs.STUB_REQUIRED_ENTRIES == {}
    path = tmp_path / LICENCE_FILE

    stubs.write_checkpoint_stub("observed_record_licence", path)
    assert json.loads(path.read_text(encoding="utf-8")) == {REQUIRED_ENTRIES_KEY: []}

    monkeypatch.setitem(stubs.STUB_REQUIRED_ENTRIES, "observed_record_licence", ("compound.rainfall_depth",))
    stubs.write_checkpoint_stub("observed_record_licence", path)
    assert json.loads(path.read_text(encoding="utf-8")) == {REQUIRED_ENTRIES_KEY: ["compound.rainfall_depth"]}

    stubs.write_checkpoint_stub("event_frequency_fit", path)
    assert json.loads(path.read_text(encoding="utf-8")) == {REQUIRED_ENTRIES_KEY: []}


def test_the_stub_module_holds_no_licence_only_names_any_more() -> None:
    """Property: `stubs` has no `LICENCE_REQUIRED_ENTRIES` and no `write_licence_stub`.

    Class: the two names the licence-only form shipped.
    Why it is required: a leftover name is a second way to state what a checkpoint requires, and the
    removed constant would be read by nothing while looking authoritative to the next reader.
    What kills it: keeping an alias for compatibility; the cutover leaves one name per fact.
    Second correct implementation: any module that binds the mapping and the writer alone; the same absence.
    """
    assert not hasattr(stubs, "LICENCE_REQUIRED_ENTRIES")
    assert not hasattr(stubs, "write_licence_stub")
