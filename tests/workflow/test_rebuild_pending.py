"""Check the rebuild list: stub-written rows and every targeted row made from them are forced until rebuilt.

The list is keyed by row with a random token per entry. A row leaves it only when `{row}/rebuilt.json` holds that
token, so touching files or equal time stamps change nothing. Later starts keep a listed row's token and add new
rows. The row runner writes the token only after a real body has succeeded and its identity record is written.
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
from dataclasses import replace
from pathlib import Path

import pytest

from multidriver_swg.run_configuration.provenance import ImplementationIdentity, persist_identity, read_identity
from multidriver_swg.workflow.exercised_set import STUB_IMPLEMENTATION
from multidriver_swg.workflow.graph import IDENTITY_FILE, RuleSpec
from multidriver_swg.workflow.missing_computation import (
    REBUILD_PENDING_FILE,
    REBUILT_FILE,
    collect_rebuild_rows,
    mark_rebuilt,
    read_rebuild_pending,
    update_rebuild_pending,
)
from tests.workflow.conftest import commit_all, committed_copy, run_engine, write_record
from tests.workflow.test_pre_run import _estate

TABLE = (
    RuleSpec(name="parent", system="probe", outputs=("one.json",)),
    RuleSpec(name="child", system="probe", reads=("one.json",), outputs=("two.json",)),
    RuleSpec(name="beside", system="probe", outputs=("three.json",)),
)


def _write(path: Path, text: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding="utf-8")


def _identity(run_output: Path, row: str, implementation: str) -> None:
    directory = run_output / row
    directory.mkdir(parents=True, exist_ok=True)
    persist_identity(
        directory / IDENTITY_FILE,
        ImplementationIdentity(system="probe", implementation=implementation, code_version="1", package_versions=()),
        seed_origin=None,
    )


def test_a_stub_written_row_and_its_targeted_descendants_are_listed_with_fresh_tokens(tmp_path: Path) -> None:
    """Property: a parent whose identity names the stub and the child target that reads it are listed; a beside row is not, and each entry carries a token."""
    _write(tmp_path / "parent" / "one.json", "stub\n")
    _identity(tmp_path, "parent", STUB_IMPLEMENTATION)
    _identity(tmp_path, "beside", "probe")

    rows = update_rebuild_pending(tmp_path, ("child/two.json",), TABLE)

    assert list(rows) == ["parent", "child"]
    assert all(isinstance(token, str) and token for token in rows.values())
    assert "beside" not in rows


def test_a_missing_identity_with_an_output_is_listed_and_a_real_row_with_no_stub_above_is_not(tmp_path: Path) -> None:
    """Property: an output with no identity record seeds the list, while a real-computed row with no stub above it stays off."""
    _write(tmp_path / "parent" / "one.json", "left without identity\n")
    _write(tmp_path / "child" / "two.json", "real\n")
    _identity(tmp_path, "child", "probe")

    rows = collect_rebuild_rows(tmp_path, ("child/two.json",), TABLE)

    assert rows == ("parent", "child")


def test_a_rebuilt_identity_and_real_row_need_no_rebuild(tmp_path: Path) -> None:
    """Property: a row whose identity names its real implementation and whose output exists is neither seeded nor added."""
    _write(tmp_path / "parent" / "one.json", "real\n")
    _write(tmp_path / "child" / "two.json", "real\n")
    _identity(tmp_path, "parent", "probe")
    _identity(tmp_path, "child", "probe")

    assert collect_rebuild_rows(tmp_path, ("child/two.json",), TABLE) == ()
    assert update_rebuild_pending(tmp_path, ("child/two.json",), TABLE) == {}


def test_a_row_leaves_only_when_its_rebuilt_file_holds_the_entry_token(tmp_path: Path) -> None:
    """Property: after the parent's token is written the parent leaves while the child stays, even when every file is touched to one time stamp, and a mismatched token leaves the row listed."""
    _write(tmp_path / "parent" / "one.json", "stub\n")
    _identity(tmp_path, "parent", STUB_IMPLEMENTATION)
    first = update_rebuild_pending(tmp_path, ("child/two.json",), TABLE)
    _token_parent, token_child = first["parent"], first["child"]

    mark_rebuilt("parent", "probe", tmp_path)
    _identity(tmp_path, "parent", "probe")
    for row in ("parent", "child"):
        for path in (tmp_path / row).rglob("*"):
            os.utime(path, (1_700_000_000, 1_700_000_000))

    second = update_rebuild_pending(tmp_path, ("child/two.json",), TABLE)
    assert second == {"child": token_child}

    _write(tmp_path / "child" / REBUILT_FILE, json.dumps({"token": "a different token"}) + "\n")
    third = update_rebuild_pending(tmp_path, ("child/two.json",), TABLE)
    assert third == {"child": token_child}

    _write(tmp_path / "child" / REBUILT_FILE, json.dumps({"token": token_child}) + "\n")
    assert update_rebuild_pending(tmp_path, ("child/two.json",), TABLE) == {}


def test_later_starts_keep_a_listed_token_and_do_not_delete_any_file(tmp_path: Path) -> None:
    """Property: a second start keeps the existing token, adds a new row with a fresh token, and deletes none of the row's files."""
    _write(tmp_path / "parent" / "one.json", "stub\n")
    _identity(tmp_path, "parent", STUB_IMPLEMENTATION)
    first = update_rebuild_pending(tmp_path, ("child/two.json",), TABLE)
    _write(tmp_path / "beside" / "three.json", "stub\n")
    _identity(tmp_path, "beside", STUB_IMPLEMENTATION)

    second = update_rebuild_pending(tmp_path, ("child/two.json", "beside/three.json"), TABLE)

    assert second["parent"] == first["parent"]
    assert second["child"] == first["child"]
    assert second["beside"] != first["parent"]
    assert (tmp_path / "parent" / "one.json").is_file()
    assert (tmp_path / "beside" / "three.json").is_file()
    assert json.loads((tmp_path / REBUILD_PENDING_FILE).read_text(encoding="utf-8"))["rows"] == second


def test_a_stub_body_never_marks_a_row_rebuilt_and_a_failed_row_stays_listed(tmp_path: Path) -> None:
    """Property: the stub implementation writes no rebuilt token, so a listed row whose body fails or is still a stub stays on the list."""
    _write(tmp_path / "parent" / "one.json", "stub\n")
    _identity(tmp_path, "parent", STUB_IMPLEMENTATION)
    listed = update_rebuild_pending(tmp_path, ("parent/one.json",), TABLE)

    mark_rebuilt("parent", STUB_IMPLEMENTATION, tmp_path)

    assert not (tmp_path / "parent" / REBUILT_FILE).exists()
    assert update_rebuild_pending(tmp_path, ("parent/one.json",), TABLE) == listed


def test_a_row_below_a_checkpoint_is_still_collected(tmp_path: Path) -> None:
    """Property: `collect_rebuild_rows` reaches a targeted row below a checkpoint through `downstream_of`, so a stop does not hide it."""
    table = (
        RuleSpec(name="parent", system="probe", outputs=("one.json",)),
        RuleSpec(
            name="checkpoint",
            system="probe",
            reads=("one.json",),
            outputs=("two.json",),
            checkpoint_reader="module:reader",
        ),
        RuleSpec(name="below", system="probe", reads=("two.json",), outputs=("three.json",)),
    )
    _write(tmp_path / "parent" / "one.json", "stub\n")
    _identity(tmp_path, "parent", STUB_IMPLEMENTATION)

    rows = collect_rebuild_rows(tmp_path, ("below/three.json",), table)

    assert rows == ("parent", "below")


def test_read_rebuild_pending_refuses_a_document_outside_its_form(tmp_path: Path) -> None:
    """Property: a missing list reads as empty and a malformed one is refused naming the file."""
    assert read_rebuild_pending(tmp_path) == {}
    (tmp_path / REBUILD_PENDING_FILE).write_text("{not json", encoding="utf-8")
    from multidriver_swg.workflow.missing_computation import RebuildPendingError

    with pytest.raises(RebuildPendingError, match="rebuild_pending.json"):
        read_rebuild_pending(tmp_path)


_SMALL_GRAPH = """

from multidriver_swg.workflow.graph import RuleSpec as _SmallRuleSpec

GRAPH = (
    _SmallRuleSpec(name="parent", system="probe", outputs=("one.json",)),
    _SmallRuleSpec(name="child", system="probe", reads=("one.json",), outputs=("two.json",)),
    _SmallRuleSpec(name="failer", system="probe", reads=("one.json", "two.json"), outputs=("three.json",)),
)
"""

_SMALL_BODIES = """

def _probe_parent_body(context):
    from pathlib import Path
    target = Path(context.outputs[0])
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text("real-parent\\n", encoding="utf-8")


def _probe_child_body(context):
    from pathlib import Path
    if not Path("allow_child").exists():
        raise RuntimeError("child fails before writing its output")
    target = Path(context.outputs[0])
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text("real-child\\n", encoding="utf-8")


def _probe_failer_body(context):
    raise RuntimeError("the failer row always fails")


RULE_BODIES["parent"] = RuleBody("probe", _probe_parent_body)
RULE_BODIES["child"] = RuleBody("probe", _probe_child_body)
RULE_BODIES["failer"] = RuleBody("probe", _probe_failer_body)
"""


def _small_command(toolkit, estate, tmp_path: Path) -> subprocess.CompletedProcess[str]:
    environment = dict(os.environ)
    environment["PYTHONPATH"] = str(toolkit.root / "src")
    environment["XDG_CACHE_HOME"] = str(tmp_path / "cache")
    return subprocess.run(
        [sys.executable, "-m", "multidriver_swg.workflow", str(estate.configuration)],
        env=environment,
        capture_output=True,
        text=True,
        timeout=120,
    )


def test_a_stub_run_is_rebuilt_through_the_command_and_a_failed_row_stays_listed(tmp_path: Path) -> None:
    """Property: a stub run leaves a token per row; a real start forces the listed rows, a child that dies keeps its entry, and a later start prunes only rebuilt rows."""
    toolkit = committed_copy(tmp_path / "toolkit")
    graph_file = toolkit.package / "workflow" / "graph.py"
    graph_file.write_text(graph_file.read_text(encoding="utf-8") + _SMALL_GRAPH, encoding="utf-8")
    toolkit = replace(toolkit, commit=commit_all(toolkit.root, "small probe graph"))
    estate = _estate(tmp_path, toolkit)
    targets = ("parent/one.json", "child/two.json", "failer/three.json")
    write_record(estate, targets, stub_graph=True)
    stub = run_engine(toolkit, estate, cache_root=tmp_path / "stub-cache")
    assert stub.returncode == 0, stub.stderr
    assert read_identity(estate.run_output / "parent" / IDENTITY_FILE).identity.implementation == STUB_IMPLEMENTATION
    assert (estate.run_output / "failer" / "three.json").exists()

    bodies = toolkit.package / "workflow" / "rule_bodies.py"
    bodies.write_text(bodies.read_text(encoding="utf-8") + _SMALL_BODIES, encoding="utf-8")
    toolkit = replace(toolkit, commit=commit_all(toolkit.root, "real probe bodies"))
    (estate.project_directory / "toolkit_revision.toml").write_text(
        f'rule = "toolkit-revision:1"\ncommit = "{toolkit.commit}"\n', encoding="utf-8"
    )

    first = _small_command(toolkit, estate, tmp_path)
    assert first.returncode == 3, first.stderr
    first_pending = read_rebuild_pending(estate.run_output)
    assert set(first_pending) == {"parent", "child", "failer"}
    assert json.loads((estate.run_output / "parent" / REBUILT_FILE).read_text(encoding="utf-8")) == {
        "token": first_pending["parent"]
    }
    assert (estate.run_output / "parent" / "one.json").read_text(encoding="utf-8") == "real-parent\n"
    assert not (estate.run_output / "child" / REBUILT_FILE).exists()

    (estate.run_output / "allow_child").write_text("", encoding="utf-8")
    second = _small_command(toolkit, estate, tmp_path)
    assert second.returncode == 3, second.stderr
    assert read_rebuild_pending(estate.run_output) == {
        "child": first_pending["child"],
        "failer": first_pending["failer"],
    }
    assert json.loads((estate.run_output / "child" / REBUILT_FILE).read_text(encoding="utf-8")) == {
        "token": first_pending["child"]
    }
    assert not (estate.run_output / "failer" / REBUILT_FILE).exists()

    third = _small_command(toolkit, estate, tmp_path)
    assert third.returncode == 3, third.stderr
    assert read_rebuild_pending(estate.run_output) == {"failer": first_pending["failer"]}
    assert not (estate.run_output / "failer" / REBUILT_FILE).exists()


def test_a_first_start_creates_the_run_output_before_writing_the_list(tmp_path: Path) -> None:
    """Property: a start whose run output folder does not exist yet writes the list instead of refusing."""
    output = tmp_path / "not" / "there"

    assert update_rebuild_pending(output, ("child/two.json",), TABLE) == {}
    assert (output / REBUILD_PENDING_FILE).is_file()
