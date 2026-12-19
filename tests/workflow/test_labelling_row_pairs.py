"""Tests of the `event_frequency_labelling` row's two univariate pair sides, their overrides, and the divergence report."""

from __future__ import annotations

from pathlib import Path

import numpy as np
import pandas as pd
import pytest

from multidriver_swg import divergence_ledger, divergence_report, pairs
from multidriver_swg.boundary_condition_output.label_tables import read_label_table
from multidriver_swg.dispatch import SideSelection
from multidriver_swg.event_frequency_assessment import artifact, intervals, labelling, pre_refactor
from multidriver_swg.event_frequency_assessment.generated import assigned_events
from multidriver_swg.run_configuration.main_configuration import (
    ComputeSystemTables,
    EventFrequencyAssessmentConfiguration,
    EventOccurrenceModellingConfiguration,
    MarginalDistributionFittingConfiguration,
    populate_pair_registry,
)
from multidriver_swg.run_configuration.provenance import ImplementationIdentity
from multidriver_swg.run_configuration.seed_propagation import seed_keyring
from multidriver_swg.run_configuration.selection_artifact import load_selection
from multidriver_swg.timeseries_synthesis.candidate_table import REJECTED
from multidriver_swg.workflow.graph import rule_named
from multidriver_swg.workflow.rule_bodies import (
    LABELLING_RULE,
    LabellingRowError,
    RuleContext,
    event_frequency_labelling_body,
)
from multidriver_swg.workflow.run_start import RUN_START_FILE, RunStart
from tests.correspondence.test_event_frequency_assessment_pairs import legacy_namespace
from tests.workflow.test_labelling_row import (
    KEY,
    _am_law,
    _candidate_row,
    _fit_entry,
    _published_event,
    _write_event_set,
    _write_fits,
    _write_occurrence,
    _write_selection,
    _write_synthesis,
)

RUN_SEED = 5
BOOTSTRAP_SAMPLES = 3
TARGETS = (2.0, 10.0)
ALPHA = 0.44
BETA = 0.44
INTERVAL_ALPHA = 0.1
PAIR_ASSIGNMENT = "event-frequency-assessment.univariate-assignment"
PAIR_TARGET = "event-frequency-assessment.univariate-target-interval"


def _table(
    *,
    interval_forms: tuple[str, ...] = ("target_return_level",),
    legacy: bool = True,
    missing: str | None = None,
) -> EventFrequencyAssessmentConfiguration:
    fields: dict[str, object] = {
        "members": {"rain": True},
        "methods": {"rain": {"1h": ("annual_maxima",)}},
        "plotting_convention": (ALPHA, BETA),
        "min_valid_replicate_share": 0.5,
        "target_return_periods": TARGETS,
        "interval_forms": interval_forms,
    }
    if legacy:
        fields.update(
            pre_refactor_duplicate_values_max_return=False,
            pre_refactor_interval_alpha=INTERVAL_ALPHA,
            pre_refactor_bootstrap_samples=BOOTSTRAP_SAMPLES,
        )
        if missing is not None:
            fields[missing] = None
    return EventFrequencyAssessmentConfiguration(**fields)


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
            synthetic_years=2,
            reserve=0.5,
            draw_limit=1000000,
        ),
        event_frequency_assessment=table,
    )


def _fixture(
    tmp_path: Path,
    *,
    table: EventFrequencyAssessmentConfiguration,
    side_selection: SideSelection,
) -> tuple[RuleContext, dict[str, Path], dict[str, Path], Path]:
    run_dir = tmp_path / "run"
    run_dir.mkdir()
    row = rule_named(LABELLING_RULE)
    inputs = {name: tmp_path / "inputs" / name for name in row.reads}
    outputs = {name: run_dir / LABELLING_RULE / name for name in row.outputs}
    selection_path = tmp_path / "selection.toml"
    _write_selection(selection_path)
    record = RunStart(
        main_configuration=str(tmp_path / "run.toml"),
        targets=tuple(f"{LABELLING_RULE}/{name}" for name in row.outputs),
        selection=str(selection_path),
        judgement="present",
        compute_system_tables=_tables(table),
        seed=RUN_SEED,
        side_selection=side_selection,
    )
    record.write(run_dir / RUN_START_FILE)
    context = RuleContext(
        rule_name=LABELLING_RULE,
        system="event-frequency-assessment",
        inputs=tuple(inputs[name] for name in row.reads),
        outputs=tuple(outputs[name] for name in row.outputs),
        identity=ImplementationIdentity(
            system="event-frequency-assessment",
            implementation="labelling",
            code_version="0",
            package_versions=(),
        ),
    )
    _write_fits(
        inputs["exceedance_fits.json"],
        [_fit_entry(KEY, "annual_maxima", "genextreme", _am_law(), year_rule="candidate_maxima")],
    )
    _write_event_set(
        inputs["event_set.json"],
        [{"id": "obs-1", "class": "rain", "statistics": {"rain_trailing_mean@1h": 4.0}}],
    )
    rows = [_candidate_row(0, year=0), _candidate_row(1, year=1), _candidate_row(2, REJECTED)]
    events = [
        _published_event("rain_0_0", [1.0, 2.0, 3.0, 4.0]),
        _published_event("rain_1_1", [2.0, 1.0, 4.0, 3.0]),
    ]
    _write_synthesis(
        inputs["synthesis_statistics.json"],
        inputs["synthetic_forcing.json"],
        rows,
        events,
    )
    _write_occurrence(inputs["simulated_occurrence.json"], year_count=2)
    return context, inputs, outputs, selection_path


def _legacy_assignment_and_bootstrap(
    tmp_path: Path, generated: tuple[object, ...]
) -> tuple[pd.DataFrame, pd.DataFrame, list[dict[str, object]], list[dict[str, object]]]:
    """The legacy assignment tables and the legacy bootstrap's quantiles and picked events for `generated`."""
    namespace = legacy_namespace(
        rain_windows_min=(60,),
        n_years=2,
        alpha=ALPHA,
        beta=BETA,
        assign_dup_vals_max_return=False,
        interval_alpha=INTERVAL_ALPHA,
        targets=TARGETS,
    )
    dataset = pre_refactor._legacy_dataset(generated)
    df_wlevel, df_rain = namespace["compute_univariate_event_return_periods"](dataset)
    keyring = seed_keyring(RUN_SEED, LABELLING_RULE, {})
    paths: list[str] = []
    state = np.random.get_state()
    try:
        for bs_id in range(BOOTSTRAP_SAMPLES):
            seed = keyring.object_seed(f"{PAIR_TARGET}:{bs_id}")
            np.random.seed(seed)
            frame = namespace["bs_samp_of_univar_event_return_period"](bs_id, dataset, df_wlevel, df_rain)
            path = tmp_path / f"univar_rtrn_bs_{bs_id}.csv"
            frame.to_csv(path)
            paths.append(str(path))
    finally:
        np.random.set_state(state)
    df_all = pd.concat([df_wlevel, df_rain], axis=1)
    legacy_cis, legacy_unique = namespace["analyze_bootstrapped_samples"](
        paths,
        "event_type.year.event_id",
        ["bs_id", "formulation", "event_stat", "return_period_yrs"],
        df_all,
    )
    display = {
        "max_waterlevel_m": ("surge_peak", "step"),
        "max_1hr_0min_mm": ("rain_depth", "1h"),
    }
    cis = legacy_cis.reset_index()
    cis_groups: dict[tuple[str, float], dict[float, float]] = {}
    for _, row in cis.iterrows():
        key = (str(row["event_stat"]), float(row["return_period_yrs"]))
        cis_groups.setdefault(key, {})[float(row["quantile"])] = float(row["empirical_univar_return_pd_yrs_og"])
    quantiles = []
    for (legacy_stat, target), values in cis_groups.items():
        statistic, duration = display[legacy_stat]
        quantiles.append(
            {
                "statistic": statistic,
                "duration": duration,
                "target": target,
                "lower": values[INTERVAL_ALPHA / 2],
                "median": values[0.5],
                "upper": values[1 - INTERVAL_ALPHA / 2],
            }
        )
    quantiles.sort(key=lambda item: (item["statistic"], item["duration"], item["target"]))
    unique = legacy_unique.reset_index()
    picked = []
    for _, row in unique.iterrows():
        statistic, duration = display[str(row["event_stat"])]
        event_type = str(row["event_type"])
        year = int(row["year"])
        event_id = int(row["event_id"])
        picked.append(
            {
                "statistic": statistic,
                "duration": duration,
                "target": float(row["return_period_yrs"]),
                "event": f"{event_type}_{year}_{event_id}",
                "event_type": event_type,
                "year": year,
                "event_id": event_id,
                "statistic_value": float(row["q1"]),
            }
        )
    picked.sort(key=lambda item: (item["statistic"], item["duration"], item["target"], item["event"]))
    return df_wlevel, df_rain, quantiles, picked


def _expected_empirical_rows(df_wlevel: pd.DataFrame, df_rain: pd.DataFrame) -> dict[tuple[str, str, str], float]:
    rows: dict[tuple[str, str, str], float] = {}
    columns = [
        ("rain_depth", "1h", "max_1hr_0min_mm_return_pd_yrs"),
        ("surge_peak", "step", "max_waterlevel_m_return_pd_yrs"),
    ]
    for frame in (df_rain, df_wlevel):
        for index_label, row in frame.iterrows():
            event_type, year, event_id = index_label
            event = f"{event_type}_{int(year)}_{int(event_id)}"
            for statistic, duration, column in columns:
                if column in frame.columns:
                    rows[(event, statistic, duration)] = float(row[column])
    return rows


def test_a_pre_refactor_method_run_writes_empirical_rows_empirical_interval_and_divergence_report(
    tmp_path: Path,
) -> None:
    """The pre-refactor default writes both sides' empirical results and names both pairs in the report."""
    table = _table(interval_forms=("target_return_level",))
    context, inputs, outputs, _ = _fixture(
        tmp_path, table=table, side_selection=SideSelection(default_side=pairs.PRE_REFACTOR)
    )
    generated = assigned_events(inputs["synthesis_statistics.json"], inputs["synthetic_forcing.json"])
    df_wlevel, df_rain, expected_quantiles, expected_picked = _legacy_assignment_and_bootstrap(tmp_path, generated)
    expected_rows = _expected_empirical_rows(df_wlevel, df_rain)

    origin = event_frequency_labelling_body(context)

    assert origin is not None
    extension_ids = [identifier for identifier, _ in origin.extensions]
    assert sorted(extension_ids) == sorted(f"{PAIR_TARGET}:{bs_id}" for bs_id in range(BOOTSTRAP_SAMPLES))

    labels = read_label_table(outputs["univariate_labels.nc"], "labels_univariate")
    assert len(labels) == len(expected_rows)
    assert set(labels["event"]) == {"rain_0_0", "rain_1_1"}
    assert set(labels["method"]) == {"empirical"}
    assert set(labels["statistic"]) == {"rain_depth", "surge_peak"}
    assert labels["fit_id"].isna().all() and labels["selection_id"].isna().all()
    assert labels["interval_lower"].isna().all() and labels["interval_upper"].isna().all()
    assert labels["n_record_years"].isna().all() and labels["exceedance_rate"].isna().all()
    assert (labels["n_synthetic_years"] == 2).all()
    for _, row in labels.iterrows():
        key = (row["event"], row["statistic"], row["duration"])
        assert key in expected_rows
        assert row["return_period"] == pytest.approx(expected_rows[key], rel=0, abs=1e-12)

    document = intervals.read_target_intervals(outputs["univariate_target_intervals.json"])
    assert document["status"] == "active"
    assert {(entry["form"], entry["statistic"], entry["duration"], entry["target"]) for entry in document["forms"]} == {
        ("target_return_level", "rain_trailing_mean", "1h", target) for target in TARGETS
    }
    pair_entry = document["pair"]
    assert pair_entry["pair"] == PAIR_TARGET and pair_entry["side"] == pairs.PRE_REFACTOR
    assert pair_entry["result"]["status"] == "available"
    assert pair_entry["result"]["empty_replicates"] == 0
    assert pair_entry["result"]["quantiles"] == expected_quantiles
    assert pair_entry["result"]["picked_events"] == expected_picked
    fits = artifact.read(inputs["exceedance_fits.json"])
    selected = labelling.selected_fits(fits, load_selection(tmp_path / "selection.toml"))
    comparison = intervals.form_entries(selected, ("target_return_period",), TARGETS)
    assert pair_entry["comparison"] == list(comparison)

    populate_pair_registry()
    report = divergence_report.render_report(divergence_report.build_report())
    ledger = divergence_ledger.load()
    entries = {entry["id"]: entry for entry in ledger.pairs}
    for pair_id in (PAIR_ASSIGNMENT, PAIR_TARGET):
        assert pair_id in entries
        assert entries[pair_id]["diverges"] is True
        assert f"Pair {pair_id} diverges:" in report
        assert " ".join(entries[pair_id]["why"].split()) in report


def test_assignment_current_with_interval_pre_refactor_keeps_fitted_labels_and_empirical_interval(
    tmp_path: Path,
) -> None:
    """A current assignment with a pre-refactor interval keeps fitted labels and the empirical band."""
    table = _table(interval_forms=("target_return_level",))
    selection = SideSelection(default_side=pairs.CURRENT, per_pair={PAIR_TARGET: pairs.PRE_REFACTOR})
    context, inputs, outputs, _ = _fixture(tmp_path, table=table, side_selection=selection)
    generated = assigned_events(inputs["synthesis_statistics.json"], inputs["synthetic_forcing.json"])
    _, _, expected_quantiles, expected_picked = _legacy_assignment_and_bootstrap(tmp_path, generated)

    origin = event_frequency_labelling_body(context)

    assert origin is not None
    labels = read_label_table(outputs["univariate_labels.nc"], "labels_univariate")
    assert set(labels["method"]) == {"annual_maxima"}
    assert set(labels["event"]) == {"obs-1", "rain_0_0", "rain_1_1"}
    assert labels["fit_id"].notna().all() and labels["selection_id"].notna().all()
    document = intervals.read_target_intervals(outputs["univariate_target_intervals.json"])
    pair_entry = document["pair"]
    assert pair_entry["pair"] == PAIR_TARGET and pair_entry["side"] == pairs.PRE_REFACTOR
    assert pair_entry["result"]["quantiles"] == expected_quantiles
    assert pair_entry["result"]["picked_events"] == expected_picked
    assert pair_entry["comparison"]


def test_assignment_pre_refactor_with_interval_current_keeps_empirical_labels_and_fitted_forms(tmp_path: Path) -> None:
    """A pre-refactor assignment with a current interval keeps empirical labels and fitted forms."""
    table = _table(interval_forms=("target_return_period", "target_return_level"))
    selection = SideSelection(default_side=pairs.CURRENT, per_pair={PAIR_ASSIGNMENT: pairs.PRE_REFACTOR})
    context, inputs, outputs, _ = _fixture(tmp_path, table=table, side_selection=selection)
    generated = assigned_events(inputs["synthesis_statistics.json"], inputs["synthetic_forcing.json"])
    df_wlevel, df_rain, _, _ = _legacy_assignment_and_bootstrap(tmp_path, generated)

    event_frequency_labelling_body(context)

    labels = read_label_table(outputs["univariate_labels.nc"], "labels_univariate")
    assert set(labels["method"]) == {"empirical"}
    assert set(labels["event"]) == {"rain_0_0", "rain_1_1"}
    document = intervals.read_target_intervals(outputs["univariate_target_intervals.json"])
    pair_entry = document["pair"]
    assert pair_entry["pair"] == PAIR_TARGET and pair_entry["side"] == pairs.CURRENT
    assert isinstance(pair_entry["result"], list)
    assert [entry["form"] for entry in pair_entry["result"]] == ["target_return_period"] * len(TARGETS)
    assert {entry["form"] for entry in document["forms"]} == {"target_return_period", "target_return_level"}
    expected_rows = _expected_empirical_rows(df_wlevel, df_rain)
    for _, row in labels.iterrows():
        assert row["return_period"] == pytest.approx(
            expected_rows[(row["event"], row["statistic"], row["duration"])], rel=0, abs=1e-12
        )


@pytest.mark.parametrize(
    "field_name",
    [
        "pre_refactor_duplicate_values_max_return",
        "pre_refactor_interval_alpha",
        "pre_refactor_bootstrap_samples",
    ],
)
def test_an_active_pre_refactor_run_refuses_a_missing_legacy_field_by_name(tmp_path: Path, field_name: str) -> None:
    """A pre-refactor side refuses a table missing a legacy-only field, naming the field."""
    table = _table(missing=field_name)
    context, _, outputs, _ = _fixture(
        tmp_path, table=table, side_selection=SideSelection(default_side=pairs.PRE_REFACTOR)
    )
    with pytest.raises(LabellingRowError, match=field_name):
        event_frequency_labelling_body(context)
    assert not outputs["univariate_labels.nc"].exists()
    assert not outputs["univariate_target_intervals.json"].exists()


def test_a_current_side_run_never_reads_the_legacy_only_fields(tmp_path: Path) -> None:
    """A current-side run whose table omits every legacy-only field writes its current outputs."""
    table = _table(legacy=False)
    context, _, outputs, _ = _fixture(tmp_path, table=table, side_selection=SideSelection(default_side=pairs.CURRENT))
    event_frequency_labelling_body(context)
    labels = read_label_table(outputs["univariate_labels.nc"], "labels_univariate")
    assert set(labels["method"]) == {"annual_maxima"}
    document = intervals.read_target_intervals(outputs["univariate_target_intervals.json"])
    assert document["pair"]["side"] == pairs.CURRENT
