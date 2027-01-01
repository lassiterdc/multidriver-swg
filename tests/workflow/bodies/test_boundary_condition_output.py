"""The `boundary_condition_output` row end to end: its body publishes through the gate and a second run replaces it.

The row runs over the synthesis files a run writes (`synthetic_forcing.nc`, `synthesis_statistics.nc`), the two
occurrence records and the slot table. The published file opens with the reference reader and holds the series by
event and time step, the statistics, the occurrence and the slot tables. A zero-byte upstream refuses
nothing: the body writes its declared output empty, as the stub graph expects.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd
import xarray as xr

from multidriver_swg.boundary_condition_output.tables import Table, read_table
from multidriver_swg.event_occurrence_modelling.occurrence_record import OccurrenceRecord, write_occurrence_record
from multidriver_swg.event_occurrence_modelling.slot_files import write_slot_table
from multidriver_swg.run_configuration.main_configuration import (
    ComputeSystemTables,
    EventOccurrenceModellingConfiguration,
    MarginalDistributionFittingConfiguration,
    ReconciliationConfiguration,
    ReconciliationToleranceConfiguration,
)
from multidriver_swg.run_configuration.provenance import ImplementationIdentity
from multidriver_swg.timeseries_synthesis import forms
from multidriver_swg.timeseries_synthesis.candidate_table import (
    ASSIGNED,
    REJECTED,
    CandidateRow,
    ReplayToken,
    StatisticRecord,
    StatisticsTable,
)
from multidriver_swg.timeseries_synthesis.output_files import write_series, write_statistics
from multidriver_swg.timeseries_synthesis.publisher import PublishedEvent, publish
from multidriver_swg.workflow.bodies.boundary_condition_output import PUBLISHED_FILE, boundary_condition_output_body
from multidriver_swg.workflow.graph import rule_named
from multidriver_swg.workflow.rule_bodies import RuleContext
from multidriver_swg.workflow.run_start import RUN_START_FILE, RunStart

ROW = "boundary_condition_output"
HOUR = pd.Timedelta(hours=1)
PROVENANCE = {"provenance_record_id": "prov-1", "provenance_record_sha256": "ab" * 32}
UNITS = {"rainfall_depth": "mm"}
PARENT = "sha256:" + "1" * 64
DATASET_ATTRIBUTES = {"scenario_id": "s1", "rainfall_units": "mm h-1", "water_level_units": "ft"}
EVENT_ATTRIBUTES = {
    "vertical_datum": "NAVD88",
    "tidal_epoch": "1983-2001",
    "elevation_meaning": "absolute",
}


def _index(steps: int) -> pd.TimedeltaIndex:
    return pd.TimedeltaIndex([HOUR * position for position in range(steps)], name="time")


def _event(key: str, rain: list[float], tide: list[float], ntr: list[float], msl: list[float]) -> PublishedEvent:
    storm = [t + n + m for t, n, m in zip(tide, ntr, msl, strict=True)]
    forcing = pd.DataFrame(
        {
            "rainfall": rain,
            "predicted_tide": tide,
            "separated_ntr": ntr,
            "mean_sea_level_term": msl,
            "storm_tide": storm,
        },
        index=_index(len(rain)),
    )
    return PublishedEvent(key, forms.SAMPLED_COMPONENTS, "stochastic", forcing, dict(EVENT_ATTRIBUTES))


def _row(index: int, key: str, event_type: str, outcome: str = ASSIGNED) -> CandidateRow:
    fields: dict[str, Any] = {
        "event_form": forms.SAMPLED_COMPONENTS,
        "arm": "stochastic",
        "candidate_outcome": outcome,
        "event_type": event_type,
        "candidate_index": index,
        "token": ReplayToken("none"),
        "observed_event_dataset_id": PARENT,
        **PROVENANCE,
    }
    if outcome == ASSIGNED:
        fields["emission_identity"] = key
        fields["statistics"] = {"rainfall_depth": StatisticRecord(4.0, 3.5)}
    else:
        fields["candidate_reason"] = "no_valid_attempt"
        fields["terminal_reason"] = "attainment_missed"
    return CandidateRow(**fields)


def _events_and_rows() -> tuple[list[PublishedEvent], list[CandidateRow]]:
    events = [
        _event("rain_0_1", [1.0, 2.0, 3.0], [1.0, 1.0, 1.0], [0.5, 1.0, 0.5], [0.2, 0.2, 0.2]),
        _event("surge_0_1", [0.0, 0.0], [2.0, 2.0], [1.0, 1.5], [0.3, 0.3]),
    ]
    rows = [_row(0, "rain_0_1", "rain"), _row(1, "surge_0_1", "surge"), _row(2, "", "surge", REJECTED)]
    return events, rows


def _counts() -> tuple[OccurrenceRecord, OccurrenceRecord]:
    observed = OccurrenceRecord(
        "observed",
        pd.DataFrame(
            {
                "rain": [1, 0],
                "surge": [0, 1],
                "combined": [0, 0],
                "any": [1, 1],
                "first_day": pd.to_datetime(["1999-01-01", "2000-01-01"]),
                "uncovered_days": [0, 2],
                "uncovered_rainfall_days": [0, 1],
                "uncovered_water_level_days": [0, 1],
            }
        ),
        2,
        year_start="01-01",
        missing_day_limit=10,
    )
    simulated = OccurrenceRecord(
        "simulated",
        pd.DataFrame(
            {"rain": [2, 0], "surge": [1, 1], "combined": [0, 1], "any": [3, 2], "source_year": [0, 0]}
        ).astype({"source_year": "Int64"}),
        2,
        observed_year_count=2,
    )
    return observed, simulated


def _tables(rtol: float = 0.0, atol: float = 0.0) -> ComputeSystemTables:
    return ComputeSystemTables(
        marginal_distribution_fitting=MarginalDistributionFittingConfiguration(
            fit_metric_set="legacy-scales",
            gof_pvalue_calibration="legacy-screen",
            pvalue_thresholds=(0.05, 0.1),
        ),
        event_occurrence_modelling=EventOccurrenceModellingConfiguration(
            year_start="01-01", missing_day_limit=10, synthetic_years=2, reserve=0.5, draw_limit=1000000
        ),
        reconciliation=ReconciliationConfiguration(
            tolerances={
                "rain_depth": ReconciliationToleranceConfiguration(rtol=rtol, atol=atol),
                "peak_surge": ReconciliationToleranceConfiguration(rtol=rtol, atol=atol),
            }
        ),
    )


def _write_record(run_dir: Path, tmp_path: Path, *, rtol: float = 0.0, atol: float = 0.0) -> None:
    row = rule_named(ROW)
    record = RunStart(
        main_configuration=str(tmp_path / "run.toml"),
        targets=tuple(f"{ROW}/{name}" for name in row.outputs),
        selection=None,
        judgement="kept-absent",
        compute_system_tables=_tables(rtol=rtol, atol=atol),
        stub_graph=True,
    )
    record.write(run_dir / RUN_START_FILE)


def _context(run_dir: Path, inputs: dict[str, Path], outputs: dict[str, Path]) -> RuleContext:
    row = rule_named(ROW)
    return RuleContext(
        rule_name=ROW,
        system="boundary-condition-output",
        inputs=tuple(inputs[name] for name in row.reads),
        outputs=tuple(outputs[name] for name in row.outputs),
        identity=ImplementationIdentity(
            system="boundary-condition-output",
            implementation="boundary-condition-output",
            code_version="0",
            package_versions=(),
        ),
    )


def _write_inputs(inputs: dict[str, Path]) -> None:
    events, rows = _events_and_rows()
    outputs = publish(events, rows, UNITS, dataset_attributes=DATASET_ATTRIBUTES)
    for path in inputs.values():
        path.parent.mkdir(parents=True, exist_ok=True)
    write_series(outputs.series, inputs["synthetic_forcing.nc"])
    write_statistics(
        StatisticsTable(outputs.statistics, outputs.statistics_column_attrs), inputs["synthesis_statistics.nc"]
    )
    observed, simulated = _counts()
    write_occurrence_record(observed, inputs["observed_occurrence.json"])
    write_occurrence_record(simulated, inputs["simulated_occurrence.json"], synthetic_years=2)
    write_slot_table(
        pd.DataFrame({"event_type": ["rain", "surge"], "year": [0, 0], "event_number": [1, 1]}).astype(
            {"event_type": object, "year": "int64", "event_number": "int64"}
        ),
        inputs["event_slots.json"],
    )


def _prepare(tmp_path: Path) -> tuple[RuleContext, dict[str, Path], dict[str, Path]]:
    row = rule_named(ROW)
    run_dir = tmp_path / "run"
    run_dir.mkdir()
    inputs = {name: tmp_path / "inputs" / name for name in row.reads}
    outputs = {name: run_dir / ROW / name for name in row.outputs}
    outputs[PUBLISHED_FILE].parent.mkdir(parents=True)
    _write_inputs(inputs)
    _write_record(run_dir, tmp_path)
    return _context(run_dir, inputs, outputs), inputs, outputs


def _frame(table: object) -> pd.DataFrame:
    return table.frame if isinstance(table, Table) else table  # type: ignore[return-value]


def test_the_body_publishes_the_series_statistics_occurrence_and_slot_tables(tmp_path: Path) -> None:
    """From files of events of different lengths the body publishes through the gate and the file opens with the
    reference reader holding the series by event and time step, the statistics, the occurrence and the slot tables."""
    context, _, outputs = _prepare(tmp_path)
    boundary_condition_output_body(context)
    destination = outputs[PUBLISHED_FILE]

    with xr.open_dataset(destination, engine="netcdf4") as opened:
        root = opened.load()
    assert root["rain_intensity"].dims == ("event", "timestep")
    assert root["rain_intensity"].shape == (2, 3)
    assert root["event_type"].values.tolist() == ["rain", "surge"]
    assert root["year"].values.tolist() == [0, 0]
    assert root["event_number"].values.tolist() == [1, 1]
    assert pd.Timestamp(root["timestep"].values[0]) == pd.Timestamp("2025-08-31")
    np.testing.assert_array_equal(root["rain_intensity"].values[0], [1.0, 2.0, 3.0])
    assert np.isnan(root["rain_intensity"].values[1, 2])
    np.testing.assert_array_equal(root["surge"].values[0], np.array([0.5, 1.0, 0.5]) * 0.3048)
    assert root.attrs["n_synthetic_years"] == 2
    assert root.attrs["parent_id"] == PARENT
    assert root.attrs["id"].startswith("sha256:")

    statistics = _frame(read_table(destination, "statistics"))
    assert len(statistics) == 2
    assert {"event_type", "year", "event_number", "precip_depth_mm", "surge_peak_ft"} <= set(statistics.columns)
    assert statistics["candidate_outcome"].tolist() == [ASSIGNED, ASSIGNED]
    slots = _frame(read_table(destination, "slots"))
    assert slots["event_type"].tolist() == ["rain", "surge"]
    occurrence = _frame(read_table(destination, "occurrence"))
    assert set(occurrence["record"]) == {"observed", "simulated"}
    assert "first_day" in occurrence.columns and "source_year" in occurrence.columns


def test_a_second_run_after_a_changed_tolerance_replaces_the_file(tmp_path: Path) -> None:
    """After the engine removes the output and the run's tolerance changes, a second run writes the file again."""
    context, _, outputs = _prepare(tmp_path)
    boundary_condition_output_body(context)
    destination = outputs[PUBLISHED_FILE]
    first = destination.read_bytes()

    destination.unlink()
    _write_record(tmp_path / "run", tmp_path, rtol=0.0, atol=1e-9)
    boundary_condition_output_body(context)

    assert destination.exists()
    assert destination.read_bytes() == first
    assert destination.read_bytes() != b""


def test_a_zero_byte_upstream_input_leaves_the_declared_output_empty(tmp_path: Path) -> None:
    """A stub graph leaves zero-byte inputs; the body writes its declared output empty and does not read them."""
    context, inputs, outputs = _prepare(tmp_path)
    for path in inputs.values():
        path.write_bytes(b"")
    boundary_condition_output_body(context)
    assert outputs[PUBLISHED_FILE].read_bytes() == b""
