"""The row through the engine: it publishes, and a second engine run after a changed tolerance replaces the file.

The five input files are placed where the producing rows write them and `--allowed-rules` keeps the engine to the one
row under review, so the removal of the old output is the engine's own and no test step deletes it. The gate refuses an
existing destination, so a second run that succeeds proves the engine removed the file before the body ran.
"""

from __future__ import annotations

from pathlib import Path

import pytest
import xarray as xr

from multidriver_swg.workflow.graph import GRAPH, rule_named
from tests.workflow.bodies.test_boundary_condition_output import PARENT, ROW, _write_inputs
from tests.workflow.conftest import ToolkitCopy, committed_copy, run_engine
from tests.workflow.test_fit_row import _record
from tests.workflow.test_pre_run import _Estate, _estate

TARGET = f"{ROW}/boundary_conditions.nc"


@pytest.fixture
def toolkit(tmp_path: Path) -> ToolkitCopy:
    return committed_copy(tmp_path / "toolkit")


def _state_tolerance(estate: _Estate, base: str, atol: float) -> None:
    tables = "".join(f"\n[reconciliation.{pair}]\nrtol = 0.0\natol = {atol}\n" for pair in ("rain_depth", "peak_surge"))
    estate.configuration.write_text(base + tables, encoding="utf-8")


def _producer(name: str) -> str:
    (producer,) = [rule.name for rule in GRAPH if name in rule.outputs]
    return producer


def test_a_second_engine_run_after_a_changed_tolerance_replaces_the_file(toolkit: ToolkitCopy, tmp_path: Path) -> None:
    estate = _estate(tmp_path, toolkit)
    base = estate.configuration.read_text(encoding="utf-8")
    _write_inputs({name: estate.run_output / _producer(name) / name for name in rule_named(ROW).reads})
    arguments = ("--allowed-rules", ROW, "--", TARGET)
    published = estate.run_output / TARGET

    _state_tolerance(estate, base, 0.0)
    _record(toolkit, estate)
    first = run_engine(toolkit, estate, cache_root=tmp_path / "cache", extra_arguments=arguments)
    assert first.returncode == 0, first.stderr[-3000:]
    before = published.stat()
    with xr.open_dataset(published, engine="netcdf4") as opened:
        assert opened["rain_intensity"].dims == ("event", "timestep")
        assert opened.attrs["parent_id"] == PARENT

    _state_tolerance(estate, base, 1e-9)
    _record(toolkit, estate)
    second = run_engine(toolkit, estate, cache_root=tmp_path / "cache", extra_arguments=arguments)
    assert second.returncode == 0, second.stderr[-3000:]
    after = published.stat()
    assert (after.st_ino, after.st_mtime_ns) != (before.st_ino, before.st_mtime_ns)
    assert not list(published.parent.glob("boundary_conditions.nc.*"))
