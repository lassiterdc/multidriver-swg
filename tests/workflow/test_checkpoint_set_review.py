"""Review check for the checkpoint set: the stop's cut accumulates across independent checkpoints that share a downstream row."""

from __future__ import annotations

from multidriver_swg.workflow.graph import RuleSpec
from multidriver_swg.workflow.ruling_stop import stop_targets

READER = "checkpoint_set_review:reader"


def _join() -> tuple[RuleSpec, ...]:
    """Return two independent checkpoints, each with a private row, and one row `j` that reads both."""
    return (
        RuleSpec(name="a", system="s", outputs=("a.json",)),
        RuleSpec(name="cp1", system="s", reads=("a.json",), outputs=("cp1.json",), checkpoint_reader=READER),
        RuleSpec(name="d", system="s", outputs=("d.json",)),
        RuleSpec(name="cp2", system="s", reads=("d.json",), outputs=("cp2.json",), checkpoint_reader=READER),
        RuleSpec(name="j", system="s", reads=("cp1.json", "cp2.json"), outputs=("j.json",)),
    )


def test_a_checkpoint_whose_only_kept_row_an_earlier_stop_cut_is_not_asked() -> None:
    """Property: when the first checkpoint reports and the only target below the second lies below the first too, the second is never asked.

    Class: two independent checkpoints joined by one row, targets reaching only the join.
    Why it is required: the cut set an earlier stop built is what decides whether a later checkpoint has a
    kept target below it, so the kept set must be recomputed against the growing cut.
    What kills it: computing the kept set once before the walk.
    """
    asked: list[str] = []

    def lacks(rule: RuleSpec) -> tuple[str, ...]:
        asked.append(rule.name)
        return ("combined.rainfall_depth",)

    rows = _join()
    stopped = stop_targets(["j/j.json"], lacks, table=rows)

    assert stopped == ()
    assert asked == ["cp1"]


def test_a_second_checkpoint_is_asked_when_the_first_reports_nothing_and_the_join_is_kept() -> None:
    """Property: an empty answer at the first checkpoint cuts nothing, so the second is asked and its lack cuts the join.

    Class: the same table, the first checkpoint reporting nothing.
    Why it is required: an empty answer means the run continues past that checkpoint.
    What kills it: treating any asked checkpoint as a stop.
    """
    asked: list[str] = []

    def lacks(rule: RuleSpec) -> tuple[str, ...]:
        asked.append(rule.name)
        return () if rule.name == "cp1" else ("combined.rainfall_depth",)

    rows = _join()
    stopped = stop_targets(["j/j.json", "a/a.json"], lacks, table=rows)

    assert stopped == ("a/a.json",)
    assert asked == ["cp1", "cp2"]


# --- the merged tree: a licence row that holds no registered body writes the mapping through the checkpoint writer ---

import json  # noqa: E402
from pathlib import Path  # noqa: E402

import pytest  # noqa: E402

import multidriver_swg.workflow.rule_bodies as rule_bodies  # noqa: E402
import multidriver_swg.workflow.stubs as stubs  # noqa: E402
from multidriver_swg.run_configuration.provenance import ImplementationIdentity  # noqa: E402
from multidriver_swg.workflow.rule_bodies import LICENCE_RULE, RULE_BODIES, RuleContext, body_for  # noqa: E402
from multidriver_swg.workflow.ruling_stop import REQUIRED_ENTRIES_KEY  # noqa: E402
from tests.workflow.conftest import write_stub_graph_record  # noqa: E402


def _licence_context(tmp_path: Path) -> RuleContext:
    return RuleContext(
        LICENCE_RULE,
        "observed-record-assembly",
        (),
        (tmp_path / LICENCE_RULE / "licence.json",),
        ImplementationIdentity("observed-record-assembly", "stub", "x", ()),
    )


def test_the_licence_body_writes_the_document_the_mapping_holds_for_its_own_row(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Property: `licence_body` leaves the first output holding `{"required_entries": [...]}` from `STUB_REQUIRED_ENTRIES[rule_name]`, and `[]` when the mapping holds nothing for the row.

    Class: the shipped empty mapping, the mapping naming the licence row, and the mapping naming another row only.
    Why it is required: the engine tests reach this call only through a run; this states the restated criterion
    (body calls `write_stub_outputs(context)` then `write_checkpoint_stub(context.rule_name, context.outputs[0])`) directly.
    What kills it: writing from a module constant, keying on another name, or writing to another output path.
    """
    monkeypatch.delitem(RULE_BODIES, LICENCE_RULE)
    monkeypatch.chdir(tmp_path)
    write_stub_graph_record(tmp_path)
    context = _licence_context(tmp_path)
    body = body_for(LICENCE_RULE).run
    target = context.outputs[0]

    body(context)
    assert json.loads(target.read_text(encoding="utf-8")) == {REQUIRED_ENTRIES_KEY: []}

    monkeypatch.setitem(stubs.STUB_REQUIRED_ENTRIES, LICENCE_RULE, ("combined.rainfall_depth",))
    body(context)
    assert json.loads(target.read_text(encoding="utf-8")) == {REQUIRED_ENTRIES_KEY: ["combined.rainfall_depth"]}

    monkeypatch.delitem(stubs.STUB_REQUIRED_ENTRIES, LICENCE_RULE)
    monkeypatch.setitem(stubs.STUB_REQUIRED_ENTRIES, "event_frequency_fit", ("combined.rainfall_depth",))
    body(context)
    assert json.loads(target.read_text(encoding="utf-8")) == {REQUIRED_ENTRIES_KEY: []}


def test_the_merged_modules_name_no_licence_only_writer_or_constant() -> None:
    """Property: neither `stubs` nor `rule_bodies` binds `write_licence_stub` or `LICENCE_REQUIRED_ENTRIES`, and `rule_bodies` binds the checkpoint writer."""
    for module in (stubs, rule_bodies):
        assert not hasattr(module, "write_licence_stub")
        assert not hasattr(module, "LICENCE_REQUIRED_ENTRIES")
    assert rule_bodies.write_checkpoint_stub is stubs.write_checkpoint_stub
