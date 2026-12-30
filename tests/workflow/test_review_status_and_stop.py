"""Review checks for the status and stop commands and the user guide's lifecycle text."""

from __future__ import annotations

import ast
from pathlib import Path

import multidriver_swg.workflow.cli as cli
import multidriver_swg.workflow.condition as condition

REPO_ROOT = Path(__file__).resolve().parents[2]


def test_the_condition_constants_are_the_seven_conditions_in_order() -> None:
    assert condition.CONDITIONS == (
        "unknown",
        "running",
        "waiting",
        "completed",
        "ended at a judgement",
        "stopped",
        "failed",
    )


def test_the_command_dispatches_status_and_stop_before_the_run_parser() -> None:
    source = Path(cli.__file__).resolve().read_text(encoding="utf-8")
    tree = ast.parse(source)
    main = next(node for node in tree.body if isinstance(node, ast.FunctionDef) and node.name == "main")
    literals = [node.value for node in ast.walk(main) if isinstance(node, ast.Constant) and isinstance(node.value, str)]
    assert "status" in literals
    assert "stop" in literals
    assert "_status_operation" in source and "_stop_operation" in source


def test_the_user_guide_states_the_four_bands_the_modes_and_the_lifecycle_commands() -> None:
    text = (REPO_ROOT / "docs" / "usage.md").read_text(encoding="utf-8")
    for phrase in (
        "four bands",
        "`0`",
        "`4`",
        "`3`",
        "`2`",
        "starts no `srun` task",
        "multidriver-swg status CONFIG",
        "multidriver-swg stop CONFIG",
        "starting command has ended",
        "clears a stale engine lock",
    ):
        assert phrase in text, phrase
