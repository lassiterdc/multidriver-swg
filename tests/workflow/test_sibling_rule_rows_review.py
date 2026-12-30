"""Independent checks of the seventeen-row table's checkpoints: which reader each row names, and which body writes each checkpoint's document."""

from __future__ import annotations

import json
from pathlib import Path

import pytest

import multidriver_swg.workflow.rule_bodies as rule_bodies
import multidriver_swg.workflow.stubs as stubs
from multidriver_swg.run_configuration.provenance import ImplementationIdentity
from multidriver_swg.workflow.graph import GRAPH
from multidriver_swg.workflow.rule_bodies import RuleBody, RuleContext, body_for
from multidriver_swg.workflow.ruling_stop import REQUIRED_ENTRIES_KEY

LICENCE_READER = "multidriver_swg.observed_record_assembly.pooling_licence:licence_checkpoint_reader"
FIT_READER = "multidriver_swg.event_frequency_assessment.checkpoint:fit_checkpoint_reader"
CHECKPOINT_ROWS = ("observed_record_licence", "event_frequency_fit")
STUB_CHECKPOINT_ROWS = ("observed_record_licence",)
ENTRY = "combined.rainfall_depth"


@pytest.fixture(autouse=True)
def _allow_stub_bodies(monkeypatch: pytest.MonkeyPatch) -> None:
    """The unit bodies here run the stub directly, outside a run-start record, so the record gate is stood aside."""
    monkeypatch.setattr(stubs, "_require_stub_graph", lambda *args, **kwargs: None)


def _context(rule_name: str, tmp_path: Path) -> RuleContext:
    row = next(rule for rule in GRAPH if rule.name == rule_name)
    return RuleContext(
        rule_name,
        row.system,
        (),
        tuple(tmp_path / rule_name / output for output in row.outputs),
        ImplementationIdentity(row.system, "stub", "x", ()),
    )


def test_the_licence_names_the_stub_reader_the_fit_names_its_own_and_no_other_row_names_one() -> None:
    """Property: the shipped table's reader column is the licence's own reader path on the licence row, the fit system's own on the fit row, and `None` on all others.

    Class: the whole shipped table, read by field.
    Why it is required: the stop resolves each reader from its row, so a checkpoint whose path differs from
    the one its system publishes, or a third row that names one, changes where a run can end.
    What kills it: a mistyped or re-pointed path on either row, or a reader left on a row that moved.
    """
    named = {rule.name: rule.checkpoint_reader for rule in GRAPH if rule.checkpoint_reader is not None}

    assert named == {"observed_record_licence": LICENCE_READER, "event_frequency_fit": FIT_READER}
    assert [rule.name for rule in GRAPH if rule.checkpoint] == list(CHECKPOINT_ROWS)


@pytest.mark.parametrize("rule_name", STUB_CHECKPOINT_ROWS)
def test_every_stub_checkpoint_rows_body_writes_the_document_the_mapping_holds_for_that_row(
    rule_name: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Property: the body a checkpoint row runs leaves its first output holding `{"required_entries": [...]}` from `STUB_REQUIRED_ENTRIES[rule_name]`, and `[]` when the mapping names another row only.

    Class: each checkpoint row of the shipped table, with the shipped mapping, a mapping naming the row, and a
    mapping naming the other checkpoint row.
    Why it is required: the reader a checkpoint names is handed the file its body leaves, so a checkpoint
    whose body leaves an empty file makes the reader fail on the first parse that reaches that row.
    What kills it: a body list holding the licence row alone, or a document keyed on another row's name.
    """
    monkeypatch.delitem(rule_bodies.RULE_BODIES, rule_name, raising=False)
    context = _context(rule_name, tmp_path)
    target = context.outputs[0]
    other = next(name for name in CHECKPOINT_ROWS if name != rule_name)

    body_for(rule_name).run(context)
    assert json.loads(target.read_text(encoding="utf-8")) == {REQUIRED_ENTRIES_KEY: []}

    monkeypatch.setitem(stubs.STUB_REQUIRED_ENTRIES, rule_name, (ENTRY,))
    body_for(rule_name).run(context)
    assert json.loads(target.read_text(encoding="utf-8")) == {REQUIRED_ENTRIES_KEY: [ENTRY]}

    monkeypatch.delitem(stubs.STUB_REQUIRED_ENTRIES, rule_name)
    monkeypatch.setitem(stubs.STUB_REQUIRED_ENTRIES, other, (ENTRY,))
    body_for(rule_name).run(context)
    assert json.loads(target.read_text(encoding="utf-8")) == {REQUIRED_ENTRIES_KEY: []}


def test_a_row_that_is_not_a_checkpoint_runs_the_stub_and_leaves_every_output_empty(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Property: every row that is neither a checkpoint nor a row with a registered body resolves to the stub body, which writes each declared file output as zero bytes and each directory report output as a directory holding its empty index page, even when the mapping names that row.

    Class: the rows that are not checkpoints and hold no registered body, with a mapping entry for every row.
    Why it is required: the checkpoint body is derived from the row's own field, so a derivation that read a
    name list or the mapping would turn a stub into a document writer; and a directory report item's output
    is opened by the engine through its htmlindex, so the stub creates that directory and index page.
    What kills it: choosing the checkpoint body from the mapping's keys, for every row, or writing a
    directory report output as an empty file.
    """
    for rule in GRAPH:
        monkeypatch.setitem(stubs.STUB_REQUIRED_ENTRIES, rule.name, (ENTRY,))
    plain = [rule for rule in GRAPH if not rule.checkpoint and rule.name not in rule_bodies.RULE_BODIES]
    registered = set(rule_bodies.RULE_BODIES)
    assert registered <= {rule.name for rule in GRAPH}
    assert plain
    assert len(plain) == len(GRAPH) - len({rule.name for rule in GRAPH if rule.checkpoint} | registered)

    for rule in plain:
        assert body_for(rule.name) is rule_bodies.STUB_BODY
        context = _context(rule.name, tmp_path)
        body_for(rule.name).run(context)
        directories = {item.output: item.htmlindex for item in rule.report_items if item.htmlindex is not None}
        for path in context.outputs:
            htmlindex = directories.get(path.name)
            if htmlindex is None:
                assert path.read_bytes() == b"", rule.name
            else:
                assert path.is_dir(), rule.name
                assert (path / htmlindex).read_bytes() == b"", rule.name


def test_a_body_registered_for_a_checkpoint_row_wins_over_the_derived_one(monkeypatch: pytest.MonkeyPatch) -> None:
    """Property: a body the table holds for a checkpoint row is the body `body_for` returns, so a system that registers its own keeps it.

    Class: the fit row with one entry added to the table.
    Why it is required: the derivation is the fallback for a row the table does not hold; a derivation that
    ran first would discard the body its owning system registered.
    What kills it: asking the graph before the table.
    """
    registered = RuleBody("owner", lambda context: None)
    monkeypatch.setitem(rule_bodies.RULE_BODIES, "event_frequency_fit", registered)

    assert body_for("event_frequency_fit") is registered
