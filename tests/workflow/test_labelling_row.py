"""Tests of the `event_frequency_labelling` row: registration, inactive and active forms, and the writer boundary."""

from __future__ import annotations

import dataclasses
import json
from pathlib import Path

import numpy as np
import pandas as pd
import pytest
import pyvinecopulib as pv
import xarray as xr

from multidriver_swg.boundary_condition_output.container import NetCDF4Container
from multidriver_swg.boundary_condition_output.label_tables import load_label_contracts, read_label_table
from multidriver_swg.boundary_condition_output.tables import Table
from multidriver_swg.boundary_condition_output.writer import GateInputs, Publication, write_file
from multidriver_swg.combined_event_identification.statistics import StatisticKey
from multidriver_swg.dependence_modelling.query import (
    RESOLVED,
    UNRESOLVED_PRECISION,
    EventEstimate,
    ExceedanceResult,
)
from multidriver_swg.event_frequency_assessment import artifact as artifact_model
from multidriver_swg.event_frequency_assessment import intervals, labelling, multivariate
from multidriver_swg.event_frequency_assessment.diagnostics.measures import measures_for
from multidriver_swg.event_frequency_assessment.fit import (
    AnnualMaximaFit,
    FitError,
    PeaksOverThresholdFit,
    fit_identifier,
)
from multidriver_swg.event_frequency_assessment.generated import assigned_events
from multidriver_swg.event_occurrence_modelling.occurrence_record import OccurrenceRecord, write_occurrence_record
from multidriver_swg.run_configuration.main_configuration import (
    ComputeSystemTables,
    EventFrequencyAssessmentConfiguration,
    EventOccurrenceModellingConfiguration,
    MarginalDistributionFittingConfiguration,
)
from multidriver_swg.run_configuration.provenance import ImplementationIdentity
from multidriver_swg.timeseries_synthesis import forms
from multidriver_swg.timeseries_synthesis.candidate_table import (
    ASSIGNED,
    REJECTED,
    CandidateRow,
    ReplayToken,
    build_table,
)
from multidriver_swg.timeseries_synthesis.publisher import PublishedEvent, build_series
from multidriver_swg.workflow import rule_bodies
from multidriver_swg.workflow.graph import rule_named
from multidriver_swg.workflow.rule_bodies import (
    LABELLING_RULE,
    RULE_BODIES,
    LabellingRowError,
    RuleContext,
    event_frequency_labelling_body,
)
from multidriver_swg.workflow.run_start import RUN_START_FILE, RunStart

KEY = StatisticKey("trailing_mean", "1h")
RECORD_ID = "record-fixture"
HOUR = pd.Timedelta(hours=1)
PROVENANCE = {"provenance_record_id": "prov-1", "provenance_record_sha256": "ab" * 32}
INPUTS = GateInputs(occurrence_record=None, route_side="current")


def _table(*, targets: tuple[float, ...] | None = (2.0, 20.0)) -> EventFrequencyAssessmentConfiguration:
    return EventFrequencyAssessmentConfiguration(
        members={"rain": True},
        methods={"rain": {"1h": ("annual_maxima",)}},
        plotting_convention=(0.44, 0.44),
        min_valid_replicate_share=0.5,
        target_return_periods=targets,
    )


def _tables(table: EventFrequencyAssessmentConfiguration | None) -> ComputeSystemTables:
    return ComputeSystemTables(
        marginal_distribution_fitting=MarginalDistributionFittingConfiguration(
            fit_metric_set="legacy-scales",
            gof_pvalue_calibration="legacy-screen",
            pvalue_thresholds=(0.05, 0.1),
        ),
        event_occurrence_modelling=EventOccurrenceModellingConfiguration(
            year_start="01-01",
            missing_day_limit=10,
            synthetic_years=1000,
            reserve=0.5,
            draw_limit=1000000,
        ),
        event_frequency_assessment=table,
    )


def _am_law(parameters: tuple[float, float, float] = (0.1, 10.0, 2.0), years: int = 20) -> dict[str, object]:
    return {
        "parameters": list(parameters),
        "censoring_level": 0.0,
        "no_value_share": 0.0,
        "year_rule": "candidate_maxima",
        "record_years": years,
    }


def _pot_law(
    parameters: tuple[float, float, float] = (0.1, 0.0, 2.0),
    threshold: float = 5.0,
    years: int = 10,
    exceedances: int = 4,
) -> dict[str, object]:
    return {
        "parameters": list(parameters),
        "threshold": threshold,
        "record_years": years,
        "exceedances": exceedances,
    }


def _published_members(family: str, law: dict[str, object]) -> dict[str, object]:
    """The sample, measures and return levels a fit of `law` publishes, the sample being the law's own quantiles."""
    parameters = tuple(law["parameters"])
    if "threshold" in law:
        fit = PeaksOverThresholdFit(
            family=family,
            parameters=parameters,
            threshold=law["threshold"],
            years=law["record_years"],
            exceedances=law["exceedances"],
        )
        size = fit.exceedances
    else:
        fit = AnnualMaximaFit(
            family=family,
            parameters=parameters,
            c0=law["censoring_level"],
            p0=law["no_value_share"],
            year_rule=law["year_rule"],
            years=law["record_years"],
        )
        size = fit.years
    sample = fit.distribution.ppf((np.arange(size) + 0.5) / size, *parameters).tolist()
    levels = []
    for period in artifact_model.RETURN_PERIODS:
        try:
            levels.append({"period": period, "level": float(fit.annual_level(period))})
        except FitError:
            continue
    measures = measures_for(fit, sample, alpha=0.44, beta=0.44)
    return {
        "fitted_sample": sample,
        "measures": {name: float(value) if np.isfinite(value) else None for name, value in measures.items()},
        "return_levels": levels,
    }


def _fit_entry(
    key: StatisticKey,
    method: str,
    family: str,
    law: dict[str, object],
    *,
    year_rule: str | None,
) -> dict[str, object]:
    identifier = fit_identifier(
        record_id=RECORD_ID,
        key=key,
        method=method,
        family=family,
        year_rule=year_rule,
        estimator="mle",
        interval_method="record_year_bootstrap",
    )
    return {
        "statistic": str(key),
        "method": method,
        "family": family,
        "estimator": "mle",
        "interval_method": "record_year_bootstrap",
        "identifier": identifier,
        "min_valid_replicate_share": 0.5,
        "fit": law,
        "replicates": [law, law, law],
        **_published_members(family, law),
    }


def _write_fits(path: Path, entries: list[dict[str, object]]) -> None:
    document = {
        "schema": {"name": artifact_model.SCHEMA_NAME, "version": artifact_model.SCHEMA_VERSION},
        "record": RECORD_ID,
        "fits": entries,
    }
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(document, indent=2) + "\n", encoding="utf-8")


def _write_selection(path: Path, *, method: str | None = "annual-maxima", family: str = "genextreme") -> None:
    method_field = f', method = "{method}"' if method is not None else ""
    path.write_text(
        'rule = "modelled-selection:4"\n\n'
        "[frequency.trailing_mean]\n"
        f'"1h" = {{ family = "{family}"{method_field} }}\n\n'
        "[stamp.inputs]\n"
        'source = "test"\n\n'
        "[stamp.seeds]\n\n"
        "[stamp.identities.swg]\n"
        'system = "swg"\n'
        'implementation = "test"\n'
        'code_version = "0"\n\n'
        "[stamp.identities.swg.package_versions]\n"
        'numpy = "2.6.0"\n',
        encoding="utf-8",
    )


def _write_event_set(path: Path, events: list[dict[str, object]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps({"events": events}), encoding="utf-8")


def _write_occurrence(path: Path, year_count: int = 1000) -> None:
    rows = [{"rain": 0, "surge": 0, "combined": 0, "any": 0, "source_year": 0} for _ in range(year_count)]
    document = {
        "kind": "simulated",
        "year_count": year_count,
        "year_start": None,
        "missing_day_limit": None,
        "covered_days": None,
        "observed_year_count": 1,
        "distinct_count_vectors": 1,
        "rows": rows,
    }
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(document), encoding="utf-8")


def _candidate_row(index: int, outcome: str = ASSIGNED, event_type: str = "rain", year: int = 3) -> CandidateRow:
    fields: dict[str, object] = {
        "event_form": forms.RAINFALL_CONSTANT_BOUNDARY,
        "arm": "absolute",
        "candidate_outcome": outcome,
        "event_type": event_type,
        "candidate_index": index,
        "token": ReplayToken("none"),
        **PROVENANCE,
    }
    if outcome == ASSIGNED:
        fields["emission_identity"] = f"{event_type}_{year}_{index}"
    else:
        fields["candidate_reason"] = "no_valid_attempt"
        fields["terminal_reason"] = "attainment_missed"
    return CandidateRow(**fields)


def _published_event(key: str, values: list[float], step: pd.Timedelta = HOUR) -> PublishedEvent:
    index = pd.TimedeltaIndex([step * position for position in range(len(values))])
    return PublishedEvent(
        key=key,
        form=forms.RAINFALL_CONSTANT_BOUNDARY,
        arm="absolute",
        forcing=pd.DataFrame({"rainfall": values, "boundary": values}, index=index),
    )


def _write_synthesis(
    stats_path: Path,
    forcing_path: Path,
    rows: list[CandidateRow],
    events: list[PublishedEvent],
) -> None:
    frame = build_table(rows, {}).frame
    text_columns = [column for column in frame.columns if frame[column].dtype == object]
    container = NetCDF4Container()
    stats_path.parent.mkdir(parents=True, exist_ok=True)
    write_file(
        Publication(xr.Dataset(), {"statistics": Table(frame)}, nullable=text_columns, kind="x", inputs=INPUTS),
        stats_path,
        container,
    )
    write_file(Publication(build_series(events), kind="x", inputs=INPUTS), forcing_path, container)


def _prepare(
    tmp_path: Path,
    *,
    table: EventFrequencyAssessmentConfiguration | None,
    selection: bool = True,
    selection_method: str | None = "annual-maxima",
) -> tuple[RuleContext, dict[str, Path], dict[str, Path], Path | None]:
    run_dir = tmp_path / "run"
    run_dir.mkdir()
    row = rule_named(LABELLING_RULE)
    inputs = {name: tmp_path / "inputs" / name for name in row.reads}
    outputs = {name: run_dir / LABELLING_RULE / name for name in row.outputs}
    selection_path: Path | None = None
    if selection:
        selection_path = tmp_path / "selection.toml"
        _write_selection(selection_path, method=selection_method)
    record = RunStart(
        main_configuration=str(tmp_path / "run.toml"),
        targets=tuple(f"{LABELLING_RULE}/{name}" for name in row.outputs),
        selection=None if selection_path is None else str(selection_path),
        judgement="present" if selection_path is not None else "kept-absent",
        compute_system_tables=_tables(table),
    )
    record.write(run_dir / RUN_START_FILE)
    context = RuleContext(
        rule_name=LABELLING_RULE,
        system="event-frequency-assessment",
        inputs=tuple(inputs[name] for name in row.reads),
        outputs=tuple(outputs[name] for name in row.outputs),
        identity=ImplementationIdentity(
            system="event-frequency-assessment",
            implementation="frequency-rules",
            code_version="0",
            package_versions=(),
        ),
    )
    return context, inputs, outputs, selection_path


def _active_fixture(
    tmp_path: Path,
    *,
    table: EventFrequencyAssessmentConfiguration | None = None,
) -> tuple[RuleContext, dict[str, Path], dict[str, Path], Path]:
    context, inputs, outputs, selection_path = _prepare(
        tmp_path,
        table=_table() if table is None else table,
        selection=True,
    )
    assert selection_path is not None
    _write_fits(
        inputs["exceedance_fits.json"],
        [
            _fit_entry(KEY, "annual_maxima", "genextreme", _am_law(), year_rule="candidate_maxima"),
        ],
    )
    _write_event_set(
        inputs["event_set.json"],
        [
            {
                "id": "obs-1",
                "class": "rain",
                "statistics": {"rain_trailing_mean@1h": 4.0},
            }
        ],
    )
    _write_synthesis(
        inputs["synthesis_statistics.nc"],
        inputs["synthetic_forcing.nc"],
        [_candidate_row(0), _candidate_row(1), _candidate_row(2, REJECTED)],
        [_published_event("rain_3_0", [1.0, 2.0, 3.0, 4.0]), _published_event("rain_3_1", [5.0])],
    )
    _write_occurrence(inputs["simulated_occurrence.json"])
    return context, inputs, outputs, selection_path


def test_the_labelling_row_is_registered_under_its_own_implementation() -> None:
    """T-19/DR-4: the graph row runs a real body whose identity names `labelling`."""
    assert RULE_BODIES[LABELLING_RULE].implementation == "frequency-rules"
    assert rule_bodies.body_for(LABELLING_RULE).run is event_frequency_labelling_body
    row = rule_named(LABELLING_RULE)
    assert row.outputs == ("univariate_labels.nc", "multivariate_labels.nc", "univariate_target_intervals.json")
    assert "synthesis_statistics.nc" in row.reads


@pytest.mark.parametrize(
    ("table", "fits", "reason"),
    [
        pytest.param(None, [], "no event_frequency_assessment table", id="no-table"),
        pytest.param(_table(), [], "no fit", id="empty-artifact"),
    ],
)
def test_an_inactive_run_writes_three_readable_files_and_reads_no_selection_or_event(
    tmp_path: Path,
    table: EventFrequencyAssessmentConfiguration | None,
    fits: list[dict[str, object]],
    reason: str,
) -> None:
    """DR-12: an inactive row writes zero-row label tables and the inactive interval document, reading no event."""
    context, inputs, outputs, _ = _prepare(tmp_path, table=table, selection=False)
    _write_fits(inputs["exceedance_fits.json"], fits)

    result = event_frequency_labelling_body(context)

    assert result is None
    univariate = read_label_table(outputs["univariate_labels.nc"], "labels_univariate")
    multivariate = read_label_table(outputs["multivariate_labels.nc"], "labels_multivariate")
    assert list(univariate.columns[:3]) == ["event", "statistic", "duration"]
    assert list(multivariate.columns[:3]) == ["event", "statistic_subset", "kind"]
    assert len(univariate) == 0 and len(multivariate) == 0
    with xr.open_dataset(outputs["univariate_labels.nc"], engine="netcdf4") as opened:
        assert opened.attrs["unlabelled"] == "[]"
    document = intervals.read_target_intervals(outputs["univariate_target_intervals.json"])
    assert document["status"] == "inactive"
    assert document["reason"] == reason
    assert document["forms"] == [] and document["pair"] is None


def test_an_active_run_without_target_return_periods_is_refused_before_reading_the_selection(
    tmp_path: Path,
) -> None:
    """DR-12: an active row refuses a table without `target_return_periods`, naming the field."""
    context, inputs, outputs, _ = _prepare(tmp_path, table=_table(targets=None), selection=False)
    _write_fits(
        inputs["exceedance_fits.json"],
        [_fit_entry(KEY, "annual_maxima", "genextreme", _am_law(), year_rule="candidate_maxima")],
    )

    with pytest.raises(intervals.IntervalError, match="target_return_periods"):
        event_frequency_labelling_body(context)

    assert not outputs["univariate_labels.nc"].exists()
    assert not outputs["univariate_target_intervals.json"].exists()


def test_a_both_methods_pair_with_no_selected_method_is_refused_before_any_row(
    tmp_path: Path,
) -> None:
    """DR-4: the selection-totality check refuses a both-methods pair with no selected method by name."""
    context, inputs, outputs, _ = _prepare(tmp_path, table=_table(), selection=True, selection_method=None)
    _write_fits(
        inputs["exceedance_fits.json"],
        [
            _fit_entry(KEY, "annual_maxima", "genextreme", _am_law(), year_rule="candidate_maxima"),
            _fit_entry(KEY, "peaks_over_threshold", "genpareto", _pot_law(), year_rule=None),
        ],
    )

    with pytest.raises(FitError, match="selection names neither"):
        event_frequency_labelling_body(context)

    assert not outputs["univariate_labels.nc"].exists()
    assert not outputs["univariate_target_intervals.json"].exists()


def test_an_active_run_writes_rows_in_all_three_outputs(tmp_path: Path) -> None:
    """T-15/T-21/DR-3/DR-12: an active run writes readable labels and target intervals, with zero multivariate rows."""
    context, inputs, outputs, selection_path = _active_fixture(tmp_path)

    result = event_frequency_labelling_body(context)

    assert result is None
    univariate = read_label_table(outputs["univariate_labels.nc"], "labels_univariate")
    assert set(univariate["event"]) == {"obs-1", "rain_3_0"}
    assert set(univariate["statistic"]) == {"rain_trailing_mean"}
    assert set(univariate["method"]) == {"annual_maxima"}
    assert univariate.loc[univariate["event"] == "rain_3_0", "n_synthetic_years"].iloc[0] == 1000
    assert pd.isna(univariate.loc[univariate["event"] == "obs-1", "n_synthetic_years"].iloc[0])
    selection_id = labelling.selection_document_id(selection_path)
    assert set(univariate["selection_id"]) == {selection_id}
    assert univariate["fit_id"].notna().all()

    multivariate = read_label_table(outputs["multivariate_labels.nc"], "labels_multivariate")
    assert len(multivariate) == 0

    with xr.open_dataset(outputs["univariate_labels.nc"], engine="netcdf4") as opened:
        unlabelled = json.loads(opened.attrs["unlabelled"])
    assert unlabelled == [["rain_3_1", "rain_trailing_mean", "1h", "single sample"]]

    document = intervals.read_target_intervals(outputs["univariate_target_intervals.json"])
    assert document["status"] == "active"
    assert document["forms"]
    assert {(entry["form"], entry["statistic"], entry["duration"], entry["target"]) for entry in document["forms"]} == {
        (form, "rain_trailing_mean", "1h", target)
        for form in ("target_return_period", "target_return_level")
        for target in (2.0, 20.0)
    }
    assert document["pair"]["pair"] == intervals.PAIR_ID
    assert document["pair"]["side"] == "current"
    assert [entry["form"] for entry in document["pair"]["result"]] == [
        "target_return_period",
        "target_return_period",
    ]


def test_a_label_table_that_drops_a_row_without_an_entry_is_refused_before_writing(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """DR-2: a fixture that drops a row without an entry fails the row-or-reason check before any output lands."""
    context, _, outputs, _ = _active_fixture(tmp_path)
    original = labelling.univariate_labels

    def corrupted(*args: object, **kwargs: object) -> labelling.LabelTable:
        table = original(*args, **kwargs)
        return labelling.LabelTable(rows=table.rows.iloc[1:], unlabelled=table.unlabelled)

    monkeypatch.setattr(rule_bodies.labelling, "univariate_labels", corrupted)

    with pytest.raises(LabellingRowError, match="neither a row nor an unlabelled entry"):
        event_frequency_labelling_body(context)

    assert not outputs["univariate_labels.nc"].exists()
    assert not outputs["multivariate_labels.nc"].exists()
    assert not outputs["univariate_target_intervals.json"].exists()


def test_the_published_row_matches_the_assigned_events_reader(tmp_path: Path) -> None:
    """T-20: the row's generated events are the assigned rows, read through the producer's builders."""
    _, inputs, _, _ = _active_fixture(tmp_path)
    events = assigned_events(inputs["synthesis_statistics.nc"], inputs["synthetic_forcing.nc"])
    assert [event.identity for event in events] == ["rain_3_0", "rain_3_1"]
    assert events[0].step == HOUR and events[1].step is None


MV_STATISTICS = ("trailing_mean_1h", "peak")
UNCERTIFIED_PEAK = 1.0
CERTIFIED_PEAK = 2.5


def _mv_table() -> EventFrequencyAssessmentConfiguration:
    return dataclasses.replace(
        _table(),
        joint_query_points=200,
        joint_query_replicate_points=50,
        multivariate_bootstrap_replicates=2,
    )


def _write_mv_inputs(inputs: dict[str, Path], observed: dict[str, float], classes: tuple[str, ...] = ("rain",)) -> None:
    """Write a joint model and accepted marginals per class, the observed record, and one unplaceable observed event each.

    `observed` maps an event key to its `peak`; each event is complete and states neither a start nor a year, so the
    record-year refit is not attempted and every interval column stays absent.
    """
    vine = pv.Vinecop.from_dimension(len(MV_STATISTICS))
    joint = {
        name: {
            "schema": {"name": "dependence-modelling.joint-model", "version": 1},
            "event_class": name,
            "statistics": list(MV_STATISTICS),
            "library": {"name": "pyvinecopulib", "version": pv.__version__},
            "fit_setting": {
                "selection_criterion": "loglik",
                "parametric_method": "mle",
                "tree_criterion": "tau",
                "select_trunc_lvl": False,
            },
            "fit_controls": {},
            "fit_threads": 1,
            "model": json.loads(vine.to_json()),
        }
        for name in classes
    }
    inputs["joint_model.json"].parent.mkdir(parents=True, exist_ok=True)
    inputs["joint_model.json"].write_text(json.dumps(joint), encoding="utf-8")
    entry = {
        "family": "norm",
        "chain": ["identity"],
        "parameters": [4.0, 2.0],
        "chain_constants": {},
        "bound": None,
        "m_out": 0.0,
    }
    inputs["accepted_marginals.json"].write_text(
        json.dumps(
            {"classes": {name: {"accepted": {stat: dict(entry) for stat in MV_STATISTICS}} for name in classes}}
        ),
        encoding="utf-8",
    )
    events = [
        {
            "id": f"obs-{name}-{key}",
            "class": name,
            "statistics": {"rain_trailing_mean@1h": 4.0, "trailing_mean_1h": 2.0, "peak": peak},
        }
        for name in classes
        for key, peak in observed.items()
    ]
    _write_event_set(inputs["event_set.json"], events)
    counts = pd.DataFrame(
        {
            "rain": [1, 1],
            "surge": [1, 1],
            "combined": [1, 1],
            "any": [3, 3],
            "first_day": [pd.Timestamp("2000-01-01"), pd.Timestamp("2001-01-01")],
            "uncovered_days": [0, 0],
            "uncovered_rainfall_days": [0, 0],
            "uncovered_water_level_days": [0, 0],
        }
    )
    record = OccurrenceRecord("observed", counts, 2, year_start="01-01", missing_day_limit=10, covered_days=365 * 2)
    write_occurrence_record(record, inputs["observed_occurrence.json"])


def _all_n_exceedance(*args: object, **kwargs: object) -> ExceedanceResult:
    """An exceedance whose every count equals N, resolved only where the threshold stands for a certified support."""
    _, thresholds, n, replicates, _ = args[:5]
    status = RESOLVED if thresholds["peak"] == CERTIFIED_PEAK else UNRESOLVED_PRECISION
    estimate = EventEstimate((n,) * replicates, np.ones(replicates), 1.0, 0.0, None, None, status)
    return ExceedanceResult(
        tuple(thresholds), n, replicates, 0.95, estimate, estimate, dict.fromkeys(thresholds, estimate), None
    )


def test_the_labelling_row_reads_the_accepted_marginals_and_a_row_publishes_them() -> None:
    """the graph lists `accepted_marginals.json` among the labelling row's reads, and another row writes it."""
    from multidriver_swg.workflow.graph import GRAPH

    assert "accepted_marginals.json" in rule_named(LABELLING_RULE).reads
    assert any("accepted_marginals.json" in row.outputs for row in GRAPH if row.name != LABELLING_RULE)


def test_an_uncertified_all_n_row_joins_one_unresolved_entry_and_a_certified_one_joins_none(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """read back with its attributes, each uncertified all-N row joins exactly one `unresolved` entry."""
    context, inputs, outputs, _ = _active_fixture(tmp_path, table=_mv_table())
    _write_mv_inputs(inputs, {"uncertified": UNCERTIFIED_PEAK, "certified": CERTIFIED_PEAK})
    monkeypatch.setattr(multivariate, "exceedance", _all_n_exceedance)

    event_frequency_labelling_body(context)

    frame = read_label_table(outputs["multivariate_labels.nc"], "labels_multivariate")
    with xr.open_dataset(outputs["multivariate_labels.nc"], engine="netcdf4") as opened:
        unresolved = json.loads(opened.attrs["unresolved"])
    rows = frame.loc[frame["event"].isin({"obs-rain-uncertified", "obs-rain-certified"})]
    assert len(rows) == 4
    for _, row in rows.iterrows():
        joined = [
            entry
            for entry in unresolved
            if (entry["event"], entry["statistic_subset"], entry["kind"])
            == (row["event"], row["statistic_subset"], row["kind"])
        ]
        assert len(joined) == (1 if row["event"] == "obs-rain-uncertified" else 0)
    observed_entries = [entry for entry in unresolved if entry["event"].startswith("obs-")]
    assert {entry["event"] for entry in observed_entries} == {"obs-rain-uncertified"}
    assert len(observed_entries) == 2


def test_rows_of_all_three_classes_carry_exactly_their_contract_columns(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """an observed row of each class carries the contract's columns, its rate and no synthetic-year count."""
    context, inputs, outputs, _ = _active_fixture(tmp_path, table=_mv_table())
    _write_mv_inputs(inputs, {"a": CERTIFIED_PEAK}, classes=("rain", "surge", "combined"))
    monkeypatch.setattr(multivariate, "exceedance", _all_n_exceedance)

    event_frequency_labelling_body(context)

    contract = load_label_contracts()["labels_multivariate"]
    frame = read_label_table(outputs["multivariate_labels.nc"], "labels_multivariate")
    assert list(frame.columns) == [*contract.key, *contract.columns]
    observed = frame.loc[frame["event"].isin({"obs-rain-a", "obs-surge-a", "obs-combined-a"})]
    assert set(observed["event"]) == {"obs-rain-a", "obs-surge-a", "obs-combined-a"}
    assert set(observed["kind"]) == {"AND", "OR"}
    assert set(observed["method"]) == {"joint_exceedance"}
    assert observed["event_rate"].notna().all() and observed["n_event_rate_years"].notna().all()
    assert observed["n_synthetic_years"].isna().all()
    assert observed["interval_lower"].isna().all() and observed["interval_upper"].isna().all()
