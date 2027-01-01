"""The worked example's completion check: what it refuses in a run output, and what it accepts."""

from __future__ import annotations

import importlib.util
import json
import os
from pathlib import Path

import pytest
import xarray as xr

from multidriver_swg.boundary_condition_output.tables import group_path

REPOSITORY = Path(__file__).resolve().parents[2]


def _load_check():
    path = REPOSITORY / "examples" / "worked_example" / "check_complete.py"
    spec = importlib.util.spec_from_file_location("worked_example_check_complete", path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


CHECK = _load_check()
ROWS = CHECK.REQUIRED_ROWS


def _identity(run_output: Path, row: str) -> Path:
    return run_output / row / CHECK.IDENTITY_FILE


def _write_catalog(run_output: Path, delivered: dict[str, float]) -> None:
    path = run_output / CHECK.CATALOG
    path.parent.mkdir(parents=True, exist_ok=True)
    table = xr.Dataset({"target_id": ("row", list(delivered)), "delivered": ("row", list(delivered.values()))})
    table.to_netcdf(path, mode="w", group=group_path(CHECK.TARGETS_TABLE), engine="netcdf4")


def _run_output(destination: Path, identities: dict[str, str]) -> Path:
    """A run output whose record names `identities`, one implementation per row."""
    run_output = destination / "run"
    record = run_output / CHECK.END_OF_RUN_RECORD
    record.parent.mkdir(parents=True)
    record.write_text(
        json.dumps({"rule_identities": {row: {"implementation": name} for row, name in identities.items()}}),
        encoding="utf-8",
    )
    for row in ROWS:
        _identity(run_output, row).parent.mkdir(parents=True, exist_ok=True)
        _identity(run_output, row).write_text("{}", encoding="utf-8")
    _write_catalog(run_output, {"tg_a": 2.0, "tg_b": 1.0})
    return run_output


@pytest.fixture
def second_start(monkeypatch: pytest.MonkeyPatch) -> list[str]:
    """Replace the second start with one that rewrites the identity of each row the test lists."""
    rebuilds: list[str] = []

    def start(destination: Path) -> None:
        for row in rebuilds:
            path = _identity(destination / "run", row)
            later = path.stat().st_mtime_ns + 1_000_000_000
            os.utime(path, ns=(later, later))

    monkeypatch.setattr(CHECK, "_second_start", start)
    return rebuilds


def test_a_complete_run_that_a_second_start_leaves_alone_passes(tmp_path, second_start):
    _run_output(tmp_path, dict.fromkeys(ROWS, "real"))

    assert CHECK.main([str(tmp_path)]) == 0


def test_a_second_start_that_rebuilds_a_row_is_refused_naming_it(tmp_path, second_start, capsys):
    _run_output(tmp_path, dict.fromkeys(ROWS, "real"))
    second_start.append("timeseries_synthesis")

    assert CHECK.main([str(tmp_path)]) == 1
    error = capsys.readouterr().err
    assert "timeseries_synthesis" in error
    assert "observed_record_assembly" not in error


@pytest.mark.parametrize("implementation", [None, "stub"], ids=["row_not_named", "stub_row"])
def test_a_record_missing_a_row_or_naming_a_stub_is_refused_naming_the_row(
    tmp_path, second_start, capsys, implementation
):
    identities = dict.fromkeys(ROWS, "real")
    if implementation is None:
        del identities["timeseries_synthesis"]
    else:
        identities["timeseries_synthesis"] = implementation
    _run_output(tmp_path, identities)

    assert CHECK.main([str(tmp_path)]) == 1
    assert "timeseries_synthesis" in capsys.readouterr().err


def test_a_run_started_with_a_shortened_row_list_is_refused_naming_the_rows_it_left_out(tmp_path, second_start, capsys):
    run_output = _run_output(tmp_path, {"observed_record_assembly": "real"})
    (run_output / "run_start.json").write_text(
        json.dumps({"targets": ["observed_record_assembly/observed_record.json"]}), encoding="utf-8"
    )

    assert CHECK.main([str(tmp_path)]) == 1
    error = capsys.readouterr().err
    assert "timeseries_synthesis" in error
    assert "boundary_condition_output_design" in error


def test_a_run_output_with_no_end_of_run_record_is_refused(tmp_path, second_start, capsys):
    assert CHECK.main([str(tmp_path)]) == 1
    assert "end-of-run record" in capsys.readouterr().err


def test_a_design_target_with_no_delivered_event_is_refused_naming_it(tmp_path, second_start, capsys):
    run_output = _run_output(tmp_path, dict.fromkeys(ROWS, "real"))
    _write_catalog(run_output, {"tg_delivered": 2.0, "tg_empty": 0.0})

    assert CHECK.main([str(tmp_path)]) == 1
    error = capsys.readouterr().err
    assert "tg_empty" in error
    assert "tg_delivered" not in error
