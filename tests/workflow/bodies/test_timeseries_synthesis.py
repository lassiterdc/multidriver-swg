"""The `timeseries_synthesis` row body: published files to series/statistics files and the optional diagnostic."""

from __future__ import annotations

from pathlib import Path

from multidriver_swg.run_configuration.main_configuration import (
    ComputeSystemTables,
    EventOccurrenceModellingConfiguration,
    MarginalDistributionFittingConfiguration,
)
from multidriver_swg.run_configuration.provenance import ImplementationIdentity
from multidriver_swg.timeseries_synthesis.output_files import read_series, read_statistics
from multidriver_swg.workflow.bodies.timeseries_synthesis import (
    DIAGNOSTIC_FILE,
    timeseries_synthesis_body,
)
from multidriver_swg.workflow.graph import rule_named
from multidriver_swg.workflow.rule_bodies import RuleContext, body_for
from multidriver_swg.workflow.run_start import RUN_START_FILE, RunStart
from tests.timeseries_synthesis.test_run_inputs import _configuration, _write_published

RULE = "timeseries_synthesis"


def _prepare(tmp_path: Path, *, diagnostic: bool = False) -> RuleContext:
    run_dir = tmp_path / "run"
    run_dir.mkdir(exist_ok=True)
    paths = _write_published(tmp_path / "inputs")
    configuration = _configuration(diagnostic_record=diagnostic)
    tables = ComputeSystemTables(
        marginal_distribution_fitting=MarginalDistributionFittingConfiguration(
            fit_metric_set="legacy-scales", gof_pvalue_calibration="legacy-screen", pvalue_thresholds=(0.05, 0.1)
        ),
        event_occurrence_modelling=EventOccurrenceModellingConfiguration(
            year_start="01-01", missing_day_limit=10, synthetic_years=1, reserve=0.5, draw_limit=1000
        ),
        timeseries_synthesis=configuration,
    )
    row = rule_named(RULE)
    RunStart(
        main_configuration=str(tmp_path / "run.toml"),
        targets=tuple(f"{RULE}/{name}" for name in row.outputs),
        selection=None,
        judgement="present",
        compute_system_tables=tables,
        seed=7,
        stub_graph=True,
    ).write(run_dir / RUN_START_FILE)
    outputs = tuple(run_dir / RULE / name for name in row.outputs)
    (run_dir / RULE).mkdir(exist_ok=True)
    return RuleContext(
        rule_name=RULE,
        system="timeseries-synthesis",
        inputs=tuple(paths[name] for name in row.reads),
        outputs=outputs,
        identity=ImplementationIdentity("timeseries-synthesis", "timeseries-synthesis", "0", ()),
    )


def _run(tmp_path: Path, *, diagnostic: bool):
    context = _prepare(tmp_path, diagnostic=diagnostic)
    origin = body_for(RULE).run(context)
    return context, origin


def test_the_row_writes_the_two_files_which_pass_their_readers_and_the_diagnostic_only_when_on(tmp_path: Path) -> None:
    context, origin = _run(tmp_path, diagnostic=False)
    series_path = context.outputs[0]
    stats_path = context.outputs[1]
    diagnostic_path = series_path.parent / DIAGNOSTIC_FILE
    assert read_series(series_path).data_vars
    assert len(read_statistics(stats_path).frame) >= 3
    assert not diagnostic_path.exists()
    assert origin is not None and origin.extensions

    context, origin = _run(tmp_path, diagnostic=True)
    assert (context.outputs[0].parent / DIAGNOSTIC_FILE).is_file()
    assert read_series(context.outputs[0]).data_vars

    context, origin = _run(tmp_path, diagnostic=False)
    assert not (context.outputs[0].parent / DIAGNOSTIC_FILE).exists()
    assert origin is not None


def test_a_zero_byte_upstream_input_leaves_the_declared_outputs_empty(tmp_path: Path) -> None:
    context = _prepare(tmp_path)
    context.inputs[0].write_bytes(b"")
    origin = timeseries_synthesis_body(context)
    assert origin is None
    assert all(path.exists() and path.stat().st_size == 0 for path in context.outputs)
