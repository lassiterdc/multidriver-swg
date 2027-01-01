"""Check the missing-computation refusal at pre-run band 2 and after a stop at engine band 3.

A registered body taken away makes that row's body the stub. A row no stop can cut is refused before any job
starts, naming every missing row. A row below a stop is refused only after the stop has been passed; the rows
above it keep their files, and a run that stops before reaching the row still succeeds with its report.
"""

from __future__ import annotations

from dataclasses import replace
from pathlib import Path

import pytest

import multidriver_swg.workflow.cli as cli
import multidriver_swg.workflow.pre_run as pre_run
from multidriver_swg.workflow.graph import GRAPH, IDENTITY_FILE
from multidriver_swg.workflow.missing_computation import missing_computations
from multidriver_swg.workflow.run_start import RUN_START_FILE
from tests.workflow.conftest import ToolkitCopy, commit_all, run_engine
from tests.workflow.test_pre_run import VALID_SELECTION, _estate

PROJECT = "smoke.run"
ABOVE_STOP = "observed_record_pre_selection"
BELOW_STOP = "combined_event_identification"


def _without_bodies(toolkit: ToolkitCopy, *rows: str) -> ToolkitCopy:
    bodies = toolkit.package / "workflow" / "rule_bodies.py"
    bodies.write_text(
        bodies.read_text(encoding="utf-8") + f"\n\nfor _row in {tuple(rows)!r}:\n    del RULE_BODIES[_row]\n",
        encoding="utf-8",
    )
    return replace(toolkit, commit=commit_all(toolkit.root, "remove test row bodies"))


def _selection(path: Path, text: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding="utf-8")


def test_missing_computations_reports_only_the_stub_rows_a_target_list_needs(monkeypatch: pytest.MonkeyPatch) -> None:
    """Property: over the shipped graph a removed body is reported only when a target needs its row or one of its readers, in table order."""
    from multidriver_swg.workflow import rule_bodies

    targets = ("combined_event_identification/event_set.json",)
    assert missing_computations(targets, GRAPH) == ()
    monkeypatch.delitem(rule_bodies.RULE_BODIES, BELOW_STOP)
    assert missing_computations(targets, GRAPH) == (BELOW_STOP,)
    assert missing_computations((f"{ABOVE_STOP}/pre_selection.json",), GRAPH) == ()


def test_a_missing_body_no_stop_can_cut_is_refused_at_band_2_before_any_job(
    tmp_path: Path,
    toolkit_copy: ToolkitCopy,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """Property: removing a body above every checkpoint makes the command refuse at band 2, name the row, write no record and launch no engine."""
    toolkit = _without_bodies(toolkit_copy, ABOVE_STOP)
    estate = _estate(tmp_path, toolkit)
    calls: list[object] = []

    def engine(*args, **kwargs):
        calls.append((args, kwargs))
        raise AssertionError("the engine must not launch after a missing-computation refusal")

    from multidriver_swg.workflow import rule_bodies

    monkeypatch.delitem(rule_bodies.RULE_BODIES, ABOVE_STOP)
    monkeypatch.setattr(pre_run, "running_package_directory", lambda: toolkit.package)
    monkeypatch.setattr(cli, "_run_engine", engine)

    band = cli.main([str(estate.configuration)])

    assert band == cli.EXIT_REFUSED
    assert ABOVE_STOP in capsys.readouterr().err
    assert calls == []
    assert not (estate.run_output / RUN_START_FILE).exists()
    assert not any((estate.run_output / row).exists() for row in (ABOVE_STOP,))


def test_a_missing_body_below_a_stop_is_refused_at_band_3_after_the_stop_and_keeps_the_files_above(
    tmp_path: Path,
    toolkit_copy: ToolkitCopy,
    monkeypatch: pytest.MonkeyPatch,
    real_route: None,
) -> None:
    """Property: with a complete selection that passes the fit stop, a body missing below that stop lets the rows above build and then fails the engine naming the row."""
    toolkit = _without_bodies(toolkit_copy, BELOW_STOP)
    estate = _estate(tmp_path, toolkit)
    selection = (
        VALID_SELECTION
        + '\n[frequency.trailing_mean.24h]\nfamily = "genextreme"\n'
        + '\n[frequency.trailing_mean.12h]\nfamily = "genextreme"\n'
    )
    _selection(estate.selection, selection)
    monkeypatch.setattr(pre_run, "running_package_directory", lambda: toolkit.package)
    pre_run.prepare_run(pre_run.MainConfiguration.load(estate.configuration), estate.configuration)

    completed = run_engine(toolkit, estate, cache_root=tmp_path / "cache")

    assert completed.returncode != 0
    output = completed.stdout + completed.stderr
    assert BELOW_STOP in output
    assert (estate.run_output / ABOVE_STOP / IDENTITY_FILE).is_file()
    assert (estate.run_output / "observed_record_licence" / IDENTITY_FILE).is_file()
    assert not (estate.run_output / BELOW_STOP).exists()


def test_a_run_that_stops_before_the_missing_row_succeeds_and_builds_its_report(
    tmp_path: Path,
    toolkit_copy: ToolkitCopy,
    monkeypatch: pytest.MonkeyPatch,
    real_route: None,
) -> None:
    """Property: the same missing body below a stop is cut by an unruled selection, so the run ends at the stop with exit 0 and its report."""
    toolkit = _without_bodies(toolkit_copy, BELOW_STOP)
    estate = _estate(tmp_path, toolkit)
    _selection(estate.selection, VALID_SELECTION)
    monkeypatch.setattr(pre_run, "running_package_directory", lambda: toolkit.package)
    pre_run.prepare_run(pre_run.MainConfiguration.load(estate.configuration), estate.configuration)
    report = estate.run_output / "report.zip"

    completed = run_engine(
        toolkit,
        estate,
        cache_root=tmp_path / "cache",
        extra_arguments=("--report", str(report), "--report-after-run"),
    )

    assert completed.returncode == 0, completed.stderr
    assert report.is_file()
    assert (estate.run_output / "event_frequency_fit" / IDENTITY_FILE).is_file()
    assert not (estate.run_output / BELOW_STOP).exists()


def test_the_stub_body_refuses_without_a_stub_graph_record(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Property: a stub body called in a run output whose record does not say stub_graph = true raises naming the row and the flag."""
    from multidriver_swg.run_configuration.provenance import ImplementationIdentity
    from multidriver_swg.workflow.rule_bodies import STUB_BODY, RuleContext
    from multidriver_swg.workflow.stubs import StubBodyError

    monkeypatch.chdir(tmp_path)
    context = RuleContext(
        "plain", "probe", (), (tmp_path / "plain" / "one.bin",), ImplementationIdentity("probe", "stub", "x", ())
    )
    with pytest.raises(StubBodyError, match="stub_graph"):
        STUB_BODY.run(context)
