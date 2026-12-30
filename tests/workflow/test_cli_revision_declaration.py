"""Check the revision refusal through the real command on the run-entry form, against a matched control.

The command takes one path, the project's run entry, and the entry's own directory decides which project's
`toolkit_revision.toml` the revision gate reads. These tests build one otherwise-valid throwaway estate in
the entry form (an entry, a run definition and a machine file) over a committed copy of the toolkit, and
drive `main` on the entry's path. Only the declared commit changes between the matched and the mismatched
arm, so the band alone never counts as the mismatch: the mismatch is told from a missing declaration and
from a broken binding by the message each one gives.

The engine is never started: `_run_engine` is the command's one seam, so a fake process stands in for it and
records whether the command reached it.
"""

from __future__ import annotations

import subprocess
from dataclasses import dataclass
from pathlib import Path

import pytest

import multidriver_swg.workflow.cli as cli
import multidriver_swg.workflow.pre_run as pre_run
from multidriver_swg.workflow.cli import EXIT_COMPLETED, EXIT_REFUSED, main
from multidriver_swg.workflow.run_start import RUN_START_FILE
from tests.workflow.conftest import BASELINE_TABLES, ToolkitCopy

_RUN_DEFINITION = (
    """\
rule = "run-definition:1"
project = "dom.proj"
seed = 12345

[marginal_distribution_fitting]
fit_metric_set = "legacy-scales"
gof_pvalue_calibration = "legacy-screen"
pvalue_thresholds = [0.05, 0.1]

[event_occurrence_modelling]
year_start = "01-01"
missing_day_limit = 10
synthetic_years = 1000
reserve = 0.5
draw_limit = 1000000

"""
    + BASELINE_TABLES["event_frequency_assessment"]
    + "\n"
    + BASELINE_TABLES["combined_event_identification"]
)

_ENTRY = 'rule = "run-entry:1"\nestate = "../../.."\nmachine = "config/desk.toml"\nrun = "../run.toml"\n'

_MISMATCH_TEXT = "differs from the commit the project declares"


@dataclass(frozen=True)
class _EntryEstate:
    """A throwaway estate in the run-entry form: the entry the command is given and the files it reads."""

    entry: Path
    project_directory: Path
    machine: Path
    run_output: Path
    declaration: Path


class _FakeEngine:
    """A stand-in for the engine process that completes at once and records that it was started."""

    def __init__(self) -> None:
        self.calls = 0

    def __call__(self, command, *, environment, cwd):
        self.calls += 1
        return subprocess.CompletedProcess(args=command, returncode=0, stdout="", stderr="")


def _machine_text(project_directory: Path, run_output: Path, *, bound_directory: Path) -> str:
    return (
        'rule = "machine:1"\nmode = "local"\n\n[local]\ncores = 1\n\n'
        '[bindings]\nrule = "path-bindings:1"\n\n[bindings.paths]\n'
        f'"dom.proj.project_directory" = "{bound_directory}"\n'
        f'"dom.proj.run_output" = "{run_output}"\n'
        f'"dom.proj.selection" = "{project_directory / "selection.toml"}"\n'
    )


def _entry_estate(tmp_path: Path, declared_commit: str) -> _EntryEstate:
    """Write the estate whose project directory declares `declared_commit` and whose bindings are correct."""
    root = (tmp_path / "estate").resolve()
    project_directory = root / "dom" / "proj"
    entry = project_directory / "machines" / "desk.toml"
    machine = root / "config" / "desk.toml"
    run_output = tmp_path / "run"
    for directory in (entry.parent, machine.parent, run_output):
        directory.mkdir(parents=True)

    entry.write_text(_ENTRY, encoding="utf-8")
    (project_directory / "run.toml").write_text(_RUN_DEFINITION, encoding="utf-8")
    machine.write_text(
        _machine_text(project_directory, run_output, bound_directory=project_directory), encoding="utf-8"
    )
    declaration = project_directory / "toolkit_revision.toml"
    declaration.write_text(f'rule = "toolkit-revision:1"\ncommit = "{declared_commit}"\n', encoding="utf-8")
    return _EntryEstate(
        entry=entry,
        project_directory=project_directory,
        machine=machine,
        run_output=run_output,
        declaration=declaration,
    )


@pytest.fixture
def engine(monkeypatch: pytest.MonkeyPatch, toolkit_copy: ToolkitCopy) -> _FakeEngine:
    """Run the command over the committed toolkit copy with the engine replaced by a recording fake."""
    fake = _FakeEngine()
    monkeypatch.setattr(cli, "_run_engine", fake)
    monkeypatch.setattr(pre_run, "running_package_directory", lambda: toolkit_copy.package)
    return fake


def _other_commit(commit: str) -> str:
    """Return a well-formed commit id that differs from `commit` only in its last character."""
    return commit[:-1] + ("0" if commit[-1] != "0" else "1")


def test_the_matched_run_passes_the_revision_gate_and_the_mismatched_run_stops_naming_both_commits(
    tmp_path: Path, toolkit_copy: ToolkitCopy, engine: _FakeEngine, capsys: pytest.CaptureFixture[str]
) -> None:
    """Property: with only the declared commit changed, the run passes at the copy's commit and stops otherwise.

    Class: one otherwise-valid entry-form estate, run twice through `main`, the matched arm declaring the
    toolkit copy's commit and the mismatched arm declaring another well-formed commit.
    Why it is required: the matched arm shows the fixture is valid, so the mismatched arm's refusal can only
    be the declared commit; without the control a refusal could come from any other defect of the estate.
    What kills it: a gate that never compared the declaration, one that read it from somewhere other than the
    entry's project, or a refusal that named one commit, or that left a run-start record or started the
    engine.
    """
    matched = _entry_estate(tmp_path / "matched", toolkit_copy.commit)
    assert main([str(matched.entry)]) == EXIT_COMPLETED
    assert engine.calls == 1
    assert (matched.run_output / RUN_START_FILE).is_file()
    capsys.readouterr()

    declared = _other_commit(toolkit_copy.commit)
    mismatched = _entry_estate(tmp_path / "mismatched", declared)
    engine.calls = 0

    band = main([str(mismatched.entry)])

    message = capsys.readouterr().err
    assert band == EXIT_REFUSED
    assert _MISMATCH_TEXT in message
    assert toolkit_copy.commit in message
    assert declared in message
    assert engine.calls == 0
    assert not (mismatched.run_output / RUN_START_FILE).exists()


def test_a_missing_declaration_and_a_broken_binding_give_their_own_messages(
    tmp_path: Path, toolkit_copy: ToolkitCopy, engine: _FakeEngine, capsys: pytest.CaptureFixture[str]
) -> None:
    """Property: a project with no declaration and an entry whose binding names another directory each exit 2
    with a message that is neither the mismatch's nor each other's.

    Class: the two refusals that share the mismatch's band — a deleted `toolkit_revision.toml`, and a machine
    file whose `project_directory` binding resolves to a directory other than the entry's project.
    Why it is required: the band is 2 for every refusal, so a test that asserted the band alone would count a
    missing file or a bad binding as the revision refusal.
    What kills it: a missing declaration reported as a commit difference, a binding that was not checked
    against the entry's own project, or a gate that read another project's declaration instead.
    """
    declared = _other_commit(toolkit_copy.commit)

    missing = _entry_estate(tmp_path / "missing", declared)
    missing.declaration.unlink()
    assert main([str(missing.entry)]) == EXIT_REFUSED
    missing_message = capsys.readouterr().err
    assert str(missing.declaration) in missing_message
    assert _MISMATCH_TEXT not in missing_message
    assert not (missing.run_output / RUN_START_FILE).exists()

    broken = _entry_estate(tmp_path / "broken", declared)
    other_project = broken.project_directory.parent / "other"
    other_project.mkdir()
    (other_project / "toolkit_revision.toml").write_text(
        f'rule = "toolkit-revision:1"\ncommit = "{toolkit_copy.commit}"\n', encoding="utf-8"
    )
    broken.machine.write_text(
        _machine_text(broken.project_directory, broken.run_output, bound_directory=other_project), encoding="utf-8"
    )
    assert main([str(broken.entry)]) == EXIT_REFUSED
    broken_message = capsys.readouterr().err
    assert str(broken.entry) in broken_message
    assert _MISMATCH_TEXT not in broken_message
    assert "toolkit_revision.toml" not in broken_message
    assert not (broken.run_output / RUN_START_FILE).exists()

    assert engine.calls == 0
    assert missing_message != broken_message
