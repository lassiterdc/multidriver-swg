"""A comparison of two runs reports a declared output the runs were to build and do not hold.

The runs here are bare directories: the refusal checks and the graph are replaced, so only the reading of the
declared outputs is under test.
"""

from __future__ import annotations

from pathlib import Path
from types import SimpleNamespace

import pytest

from tests.workflow import compare_modes

JSON_TARGET = "counts/counts.json"
DIRECTORY_TARGET = "view/view_directory"


@pytest.fixture
def runs(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> tuple[Path, Path]:
    """Two equal runs, each built for one JSON output and one directory output."""
    specs = (
        SimpleNamespace(name="counts", outputs=("counts.json",)),
        SimpleNamespace(name="view", outputs=("view_directory",)),
    )
    run_start = SimpleNamespace(targets=(JSON_TARGET, DIRECTORY_TARGET, "end_of_run/record"))
    monkeypatch.setattr(compare_modes, "completed_run", lambda run: run_start)
    monkeypatch.setattr(compare_modes, "run_graph", lambda run: specs)
    made = (tmp_path / "first", tmp_path / "second")
    for run in made:
        (run / DIRECTORY_TARGET).mkdir(parents=True)
        (run / DIRECTORY_TARGET / "index.html").write_text("page", encoding="utf-8")
        (run / "counts").mkdir()
        (run / JSON_TARGET).write_text('{"count": 1}', encoding="utf-8")
    return made


def _status(runs: tuple[Path, Path]) -> int:
    return compare_modes.main([str(run) for run in runs])


def test_the_two_whole_runs_are_equal(runs: tuple[Path, Path]):
    assert _status(runs) == compare_modes.EXIT_EQUAL


def test_a_targeted_output_missing_from_both_runs_is_not_equal(runs: tuple[Path, Path]):
    for run in runs:
        (run / JSON_TARGET).unlink()

    assert _status(runs) != compare_modes.EXIT_EQUAL


def test_a_targeted_directory_output_missing_from_one_run_is_not_equal(runs: tuple[Path, Path]):
    directory = runs[1] / DIRECTORY_TARGET
    (directory / "index.html").unlink()
    directory.rmdir()

    assert _status(runs) != compare_modes.EXIT_EQUAL
