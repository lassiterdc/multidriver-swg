"""Engine checks of two stopping points that each lack a ruling at once, and of a run whose rulings meet both."""

from __future__ import annotations

import time
from pathlib import Path

import pytest

from multidriver_swg.event_frequency_assessment.artifact import assembled_candidates
from multidriver_swg.observed_record_assembly.pooling_licence import read_licence
from multidriver_swg.workflow.design_graph import DESIGN_ROWS
from multidriver_swg.workflow.end_of_run import END_OF_RUN_RECORD
from multidriver_swg.workflow.exercised_set import PROVENANCE_FILE, read_provenance
from multidriver_swg.workflow.graph import GRAPH
from tests.workflow.conftest import (
    POOL_RULINGS,
    POOLING_KEYS,
    PRODUCTION_YEARS,
    Estate,
    ToolkitCopy,
    add_second_rain_product,
    assert_merge_fed_the_fit,
    run_engine,
)
from tests.workflow.test_ruling_stop import (
    BOTH_FREQUENCY_CHOICES,
    POOLING_RULING,
    SELECTION,
    SURGE_POOLING_RULING,
    UNRULED_SELECTION,
    _bind_three_keys,
    _built,
    _prepare,
    _requiring,
    stubbed_bodies,
)


@pytest.fixture
def toolkit_copy(toolkit_copy: ToolkitCopy, request: pytest.FixtureRequest) -> ToolkitCopy:
    """The committed copy with the marginal rows' registered bodies removed, so the whole graph runs over stubs.

    A check that requests the `real_route` fixture keeps the real licence and merge rows instead.
    """
    return stubbed_bodies(toolkit_copy, real_assembly="real_route" in request.fixturenames)


REQUIREMENTS = {"observed_record_licence": ("combined.rainfall_depth",)}
# The statistics view reads the statistic evidence, which reads the event set, so it is built only once the combined
# events are identified, after the fit's stopping point, and is not in either stopping set; nor is the exclusion view,
# which reads the event set. The pooling view reads the licence's own evidence and the frequency view the fit's, so each
# is built at the stop it decides.
UP_TO_LICENCE = (
    "observed_record_pre_selection",
    "per_source_event_selection",
    "threshold_sweep",
    "observed_record_licence",
    "ids_thresholds",
    "ids_pooling",
    # The design-less graph's design branch reads nothing a checkpoint writes, so it is built before the first stop.
    *DESIGN_ROWS,
)
UP_TO_FIT = (*UP_TO_LICENCE, "observed_record_assembly", "event_frequency_fit", "ids_frequency")


def _mtimes(estate: Estate, rows: tuple[str, ...]) -> dict[Path, int]:
    return {
        path: path.stat().st_mtime_ns for row in rows for path in (estate.run_output / row).rglob("*") if path.is_file()
    }


def test_both_stopping_points_lacking_a_ruling_stop_at_the_licence_then_the_fit_then_finish(
    tmp_path: Path, toolkit_copy: ToolkitCopy, estate: Estate, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Property: with a ruling missing at both stopping points, the run ends after the licence and never runs the fit; supplying the licence's ruling lets it reach the fit and end there; supplying the fit's lets it finish; no earlier output is rewritten.

    Class: one output and three runs under one copy whose mapping requires an entry at each stopping point.
    Why it is required: the engine plans rows after a checkpoint only once it has run, so a stop at the
    first must not ask for the second's output, and each resume must continue from the stop it reached.
    What kills it: asking the second stop's reader before the first has let the run through, running the fit
    despite the first stop, or a resume that re-runs a row built before the stop.
    """
    toolkit = _requiring(toolkit_copy, estate, REQUIREMENTS)
    selection_path = estate.project_directory / "selection.toml"
    selection_path.write_text(UNRULED_SELECTION, encoding="utf-8")
    _bind_three_keys(estate, selection_path)
    _prepare(estate, toolkit, monkeypatch)

    first = run_engine(toolkit, estate, cache_root=tmp_path / "cache")

    assert first.returncode == 0, first.stderr
    assert _built(estate) == {*UP_TO_LICENCE, "selection_summary", "method_attribution"}
    assert not (estate.run_output / "event_frequency_fit").exists()
    assert (estate.run_output / END_OF_RUN_RECORD).is_dir()
    after_first = _mtimes(estate, UP_TO_LICENCE)

    selection_path.write_text(UNRULED_SELECTION + POOLING_RULING, encoding="utf-8")
    time.sleep(1.1)
    _prepare(estate, toolkit, monkeypatch)
    second = run_engine(toolkit, estate, cache_root=tmp_path / "cache")

    assert second.returncode == 0, second.stderr
    assert _built(estate) == {*UP_TO_FIT, "selection_summary", "method_attribution"}
    assert not (estate.run_output / "combined_event_identification").exists()
    invoked = read_provenance(estate.run_output / END_OF_RUN_RECORD / PROVENANCE_FILE)["invocation_rules"]
    assert isinstance(invoked, list)
    assert set(UP_TO_LICENCE).isdisjoint(invoked)
    assert {"observed_record_assembly", "event_frequency_fit", "ids_frequency"} <= set(invoked)
    assert _mtimes(estate, UP_TO_LICENCE) == after_first
    after_second = _mtimes(estate, UP_TO_FIT)

    selection_path.write_text(UNRULED_SELECTION + POOLING_RULING + BOTH_FREQUENCY_CHOICES, encoding="utf-8")
    time.sleep(1.1)
    _prepare(estate, toolkit, monkeypatch)
    third = run_engine(toolkit, estate, cache_root=tmp_path / "cache")

    assert third.returncode == 0, third.stderr
    assert _built(estate) == {rule.name for rule in GRAPH}
    invoked = read_provenance(estate.run_output / END_OF_RUN_RECORD / PROVENANCE_FILE)["invocation_rules"]
    assert isinstance(invoked, list)
    assert set(UP_TO_FIT).isdisjoint(invoked)
    assert _mtimes(estate, UP_TO_FIT) == after_second


def test_a_selection_ruling_both_stopping_points_builds_the_whole_graph_in_one_run(
    tmp_path: Path, toolkit_copy: ToolkitCopy, estate: Estate, monkeypatch: pytest.MonkeyPatch, real_route: None
) -> None:
    """Property: when the selection already rules every entry the two stopping points require, one run builds every row over the genuine merge and exits 0.

    Class: the production route (real licence and merge rows), with a second rain product so the real licence requires
    a pooling ruling for each rain statistic it rejects, and a selection holding those rulings and the fit's choices.
    Why it is required: the run must pass through a stopping point whose document is non-empty when its reader
    answers nothing lacking, at the first and at the second, within one invocation; the second reads the fits the
    real fit wrote from the candidates the real merge assembled.
    What kills it: treating a non-empty requirement as a lack, ending the run at the second point, or a merge that
    supplies the fit no candidate.
    """
    # The empty mapping only commits the shared stub documents and points the estate at that commit; the real licence
    # row does not read the mapping.
    toolkit = _requiring(toolkit_copy, estate, {})
    selection_path = estate.project_directory / "selection.toml"
    selection_path.write_text(
        SELECTION + SURGE_POOLING_RULING + POOL_RULINGS + BOTH_FREQUENCY_CHOICES, encoding="utf-8"
    )
    _bind_three_keys(estate, selection_path)
    add_second_rain_product(estate.project_directory, estate.bindings, estate.configuration)
    _prepare(estate, toolkit, monkeypatch)

    completed = run_engine(toolkit, estate, cache_root=tmp_path / "cache")

    assert completed.returncode == 0, completed.stderr
    assert _built(estate) == {rule.name for rule in GRAPH}
    licence = read_licence(estate.run_output / "observed_record_licence" / "licence.json")
    assert sorted(licence["required_entries"]) == sorted(f"rain.{key}" for key in POOLING_KEYS)
    record = estate.run_output / "observed_record_assembly" / "observed_record.json"
    candidates = assembled_candidates(record)
    for variable in ("rain", "surge"):
        assert len(candidates[variable].events) >= PRODUCTION_YEARS, variable
    assert_merge_fed_the_fit(estate.run_output)
