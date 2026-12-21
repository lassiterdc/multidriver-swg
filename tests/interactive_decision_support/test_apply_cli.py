"""`select apply` as the command reaches it: the word pair that selects it, its bands, and the run parser it leaves alone."""

from __future__ import annotations

import tomllib
from pathlib import Path

import pytest

from multidriver_swg.interactive_decision_support import apply as apply_module
from multidriver_swg.workflow import cli
from multidriver_swg.workflow.cli import EXIT_COMPLETED, EXIT_REFUSED
from multidriver_swg.workflow.run_start import RUN_START_FILE
from tests.interactive_decision_support.test_apply import (
    EXCLUSION_CHOICE,
    EXCLUSION_DEFINITIONS,
    EXCLUSION_RECORDS,
    RAIN_1,
    event_set,
    make_run,
    sha256,
)


def test_select_apply_applies_a_fragment_and_returns_the_applys_band(tmp_path: Path) -> None:
    run = make_run(tmp_path, event_definitions=EXCLUSION_DEFINITIONS)
    run.evidence("event_set.json", event_set())
    fragment = run.fragment("exclusion", EXCLUSION_RECORDS, EXCLUSION_CHOICE, [RAIN_1])

    assert cli.main(["select", "apply", str(fragment), str(run.directory)]) == EXIT_COMPLETED

    held = tomllib.loads(run.configuration.read_text())["combined_event_identification"]
    assert held["exclusions"] == {"events": [RAIN_1]}


def test_select_apply_with_no_run_start_record_returns_the_refusal_band_naming_the_path(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    run = make_run(tmp_path, event_definitions=EXCLUSION_DEFINITIONS)
    run.evidence("event_set.json", event_set())
    fragment = run.fragment("exclusion", EXCLUSION_RECORDS, EXCLUSION_CHOICE, [RAIN_1])
    (run.directory / RUN_START_FILE).unlink()
    before = sha256(run.configuration)

    assert cli.main(["select", "apply", str(fragment), str(run.directory)]) == EXIT_REFUSED

    assert str(run.directory / RUN_START_FILE) in capsys.readouterr().err
    assert sha256(run.configuration) == before


@pytest.mark.parametrize("words", [["select", "apply"], ["select", "apply", "only-a-fragment"]])
def test_select_apply_without_both_paths_is_a_usage_error_at_the_refusal_band(words: list[str]) -> None:
    with pytest.raises(SystemExit) as stopped:
        cli.main(words)

    assert stopped.value.code == EXIT_REFUSED


@pytest.mark.parametrize("first", ["./select", "select"])
def test_only_the_exact_word_pair_selects_the_apply_command(
    first: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """`./select` is a configuration path, and so is `select` followed by anything but `apply`."""

    def apply_must_not_run(*_: object) -> int:
        raise AssertionError("the run command was routed to the apply command")

    monkeypatch.setattr(apply_module, "apply_fragment", apply_must_not_run)
    monkeypatch.setattr(cli, "_engine_available", lambda: True)
    monkeypatch.chdir(tmp_path)

    assert cli.main([first]) == EXIT_REFUSED

    assert "select" in capsys.readouterr().err
