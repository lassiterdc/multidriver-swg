"""What the design rows and the start's refusal owe beyond making a catalog: every fault at once, and the diagnostic."""

from __future__ import annotations

from dataclasses import replace
from pathlib import Path

import pytest

from multidriver_swg.event_frequency_assessment import artifact as fits_artifact
from multidriver_swg.monte_carlo_design_storms import row
from multidriver_swg.monte_carlo_design_storms.design_source import DesignSourceError
from multidriver_swg.workflow.bodies.timeseries_synthesis import DIAGNOSTIC_FILE
from multidriver_swg.workflow.run_graph import check_composition_of, graph_for_tables
from multidriver_swg.workflow.run_start import RUN_START_FILE
from tests.monte_carlo_design_storms.test_catalog_set import INTERVAL, RECORD, SEED
from tests.timeseries_synthesis.test_run_inputs import _write_published
from tests.workflow.bodies.test_design_storms import DESIGN_ROWS, _fits, _record, _run_row, _tables


def test_an_unreadable_storm_list_does_not_hide_a_target_that_names_no_entry(tmp_path: Path) -> None:
    tables = _tables(tmp_path)
    table = dict(tables.monte_carlo_design_storms)
    first, *others = table["targets"]
    table["targets"] = [{key: value for key, value in first.items() if key != "synthesis"}, *others]
    (tmp_path / "storm_list.json").unlink()

    with pytest.raises(DesignSourceError) as refused:
        check_composition_of(replace(tables, monte_carlo_design_storms=table), base=tmp_path, seed=SEED)

    message = str(refused.value)
    assert "storm_list.json" in message
    assert "needs a storm-list entry and names none" in message
    # The entries the other targets name cannot be judged without the list.
    assert "which the storm list lacks" not in message


def test_the_synthesis_row_writes_the_diagnostic_file_the_run_asks_for(tmp_path: Path) -> None:
    run_output = tmp_path / "out"
    run_output.mkdir()
    tables = _tables(tmp_path)
    tables = replace(tables, timeseries_synthesis=replace(tables.timeseries_synthesis, diagnostic_record=True))
    _record(tmp_path, tables).write(run_output / RUN_START_FILE)
    graph = graph_for_tables(tables, base=tmp_path, seed=SEED)
    files = _write_published(tmp_path / "published")
    files[row.FITS_ARTIFACT] = tmp_path / "published" / row.FITS_ARTIFACT
    fits_artifact.write(files[row.FITS_ARTIFACT], record=RECORD, interval_method=INTERVAL, fits=_fits().values())

    for name in DESIGN_ROWS[:2]:
        _run_row(graph, name, run_output, files)

    assert (run_output / "timeseries_synthesis_design" / DIAGNOSTIC_FILE).is_file()
