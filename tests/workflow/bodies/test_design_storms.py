"""The two design rows: from the sampler's files to a catalog, what a changed storm list rebuilds, and the start's refusal.

The design, fits and storm list are the invented ones of the set-assembly witnesses; the rows' edges are read from the
graph the run's tables build, and the bodies are called as the runner calls them.
"""

from __future__ import annotations

from dataclasses import replace
from pathlib import Path

import pytest

from multidriver_swg.boundary_condition_output.tables import read_table
from multidriver_swg.event_frequency_assessment import artifact as fits_artifact
from multidriver_swg.monte_carlo_design_storms import catalog_contract as contract
from multidriver_swg.monte_carlo_design_storms import row
from multidriver_swg.run_configuration.main_configuration import ComputeSystemTables
from multidriver_swg.run_configuration.provenance import ImplementationIdentity
from multidriver_swg.workflow.fingerprint import row_fingerprint
from multidriver_swg.workflow.pre_run import PreRunError
from multidriver_swg.workflow.rule_bodies import RuleContext, body_for
from multidriver_swg.workflow.run_graph import graph_for_tables
from multidriver_swg.workflow.run_start import RUN_START_FILE, RunStart
from tests.monte_carlo_design_storms.test_catalog_set import INTERVAL, LEVELS, RECORD, SEED, TABLE, _design, _fitted
from tests.timeseries_synthesis.test_design_run_inputs import _catalog_file
from tests.timeseries_synthesis.test_run_inputs import _configuration, _write_published
from tests.workflow.bodies.test_boundary_condition_output import _tables as _other_tables
from tests.workflow.test_pre_run import _estate, _prepare

DESIGN_ROWS = ("monte_carlo_design_storms", "timeseries_synthesis_design", "boundary_condition_output_design")


def _fits() -> dict:
    return {name: _fitted(name, level) for name, level in LEVELS.items()}


def _table(fits) -> dict:
    """The `[monte_carlo_design_storms]` table of the set-assembly witnesses' design, typed inline."""
    targets = []
    for target in _design(fits).targets:
        item = {
            "formulation": target.formulation,
            "return_period": target.return_period,
            "statistics": list(target.statistics),
            "realizations": target.realizations,
            "fits": dict(target.fits),
        }
        if target.synthesis:
            item["synthesis"] = dict(target.synthesis)
        if target.donor_index is not None:
            item["donor_index"] = target.donor_index
            item["target_definition"] = target.target_definition.value
        if target.temporal_structure.value != "conventional_shapes":
            item["temporal_structure"] = target.temporal_structure.value
        targets.append(item)
    return {**TABLE, "composition_catalog": "storm_list.json", "targets": targets}


def _tables(root: Path) -> ComputeSystemTables:
    _catalog_file(root)
    return replace(_other_tables(), monte_carlo_design_storms=_table(_fits()), timeseries_synthesis=_configuration())


def _record(root: Path, tables: ComputeSystemTables) -> RunStart:
    return RunStart(
        main_configuration=str(root / "run.toml"),
        targets=("boundary_condition_output_design/design_storm_catalog.nc",),
        selection=None,
        judgement="kept-absent",
        compute_system_tables=tables,
        stub_graph=True,
        seed=SEED,
    )


def _run_row(graph, name: str, run_output: Path, files: dict[str, Path]) -> None:
    rule = next(item for item in graph if item.name == name)
    outputs = tuple(run_output / name / output for output in rule.outputs)
    (run_output / name).mkdir(parents=True, exist_ok=True)
    body = body_for(name)
    body.run(
        RuleContext(
            rule_name=name,
            system=rule.system,
            inputs=tuple(files[read] for read in rule.reads),
            outputs=outputs,
            identity=ImplementationIdentity(
                system=rule.system, implementation=body.implementation, code_version="0", package_versions=()
            ),
        )
    )
    files.update({path.name: path for path in outputs})


def test_the_three_rows_turn_the_published_files_into_a_catalog_that_passes_its_checks(tmp_path: Path) -> None:
    run_output = tmp_path / "out"
    run_output.mkdir()
    tables = _tables(tmp_path)
    _record(tmp_path, tables).write(run_output / RUN_START_FILE)
    graph = graph_for_tables(tables, base=tmp_path, seed=SEED)
    files = _write_published(tmp_path / "published")
    files[row.FITS_ARTIFACT] = tmp_path / "published" / row.FITS_ARTIFACT
    fits_artifact.write(files[row.FITS_ARTIFACT], record=RECORD, interval_method=INTERVAL, fits=_fits().values())

    for name in DESIGN_ROWS:
        _run_row(graph, name, run_output, files)

    # Publication is through the gate, so a catalog on disk has passed its checks.
    published = read_table(files["design_storm_catalog.nc"], contract.TARGETS_TABLE)
    assert len(published) == 3
    assert set(published["completeness"]) == {contract.COMPLETE}


def test_a_changed_pattern_file_rebuilds_the_synthesis_row_and_what_reads_it_and_not_the_sampler(
    tmp_path: Path,
) -> None:
    tables = _tables(tmp_path)
    named = tmp_path / "surge_events.json"
    named.write_text("{}", encoding="utf-8")
    storm_list = tmp_path / "storm_list.json"
    storm_list.write_text(
        storm_list.read_text(encoding="utf-8").replace(
            '"patterns": [',
            '"surge_event_set": {"path": "surge_events.json", "basis": "events"}, "patterns": [',
        ),
        encoding="utf-8",
    )

    def fingerprints() -> dict[str, str]:
        graph = graph_for_tables(tables, base=tmp_path, seed=SEED)
        record = _record(tmp_path, tables)
        return {rule.name: row_fingerprint(rule, record) for rule in graph if rule.name in DESIGN_ROWS}

    before = fingerprints()
    named.write_text('{"changed": true}', encoding="utf-8")
    after = fingerprints()

    assert {name for name in DESIGN_ROWS if before[name] != after[name]} == {"timeseries_synthesis_design"}
    # The catalog reads what the synthesis row writes, so the engine rebuilds it after that row.
    graph = graph_for_tables(tables, base=tmp_path, seed=SEED)
    reads = next(rule for rule in graph if rule.name == "boundary_condition_output_design").reads
    assert {"design_storm_forcing.nc", "design_storm_synthesis_statistics.nc"} <= set(reads)


@pytest.mark.parametrize(
    ("storm_list", "synthesis", "named"),
    [
        (None, '{ entry = "type_ii" }', ("storm_list.json",)),
        ("{}", '{ entry = "type_ii", shape = "x" }', ("storm_list.json", "'shape'")),
        ("list", '{ entry = "absent" }', ("'absent'", "no target names it")),
    ],
    ids=["no-list-file", "bad-list-and-key", "entry-the-list-lacks"],
)
def test_a_bad_storm_list_is_refused_at_the_start_with_everything_wrong(
    tmp_path: Path, toolkit_copy, monkeypatch: pytest.MonkeyPatch, storm_list, synthesis: str, named
) -> None:
    estate = _estate(tmp_path, toolkit_copy)
    directory = estate.configuration.parent
    if storm_list == "list":
        _catalog_file(directory)
    elif storm_list is not None:
        (directory / "storm_list.json").write_text(storm_list, encoding="utf-8")
    statistic = "trailing_mean@24h"
    estate.configuration.write_text(
        estate.configuration.read_text(encoding="utf-8")
        + f"""
[monte_carlo_design_storms]
composition_catalog = "storm_list.json"
coordinates = [{{ statistic = "{statistic}", unit = "mm/h", role = "rain24", driver = "rain", duration_hours = 24.0 }}]
[[monte_carlo_design_storms.targets]]
formulation = "MCDS-U"
return_period = 5.0
statistics = ["{statistic}"]
realizations = 1
fits = {{ "{statistic}" = "fit" }}
synthesis = {synthesis}
""",
        encoding="utf-8",
    )

    with pytest.raises(PreRunError) as refused:
        _prepare(monkeypatch, toolkit_copy, estate, stub_graph=True)

    for name in named:
        assert name in str(refused.value)
    assert not (estate.run_output / RUN_START_FILE).exists()
