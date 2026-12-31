"""Exercise the observed-record assembly rules through the workflow bodies and their documents."""

from __future__ import annotations

import hashlib
import json
from datetime import date
from pathlib import Path

import pandas as pd
import pytest

from multidriver_swg.combined_event_identification.source_documents import (
    CandidateEntry,
    EventEntry,
    PerSourceEventSets,
    PreSelectionDocument,
    SeriesDocument,
    read_observed_record_merged,
    read_pre_selection,
    write_per_source_event_sets,
)
from multidriver_swg.event_frequency_assessment.artifact import assembled_candidates
from multidriver_swg.observed_record_assembly.observed_tide import read_observed_tide
from multidriver_swg.observed_record_assembly.pooling_licence import write_licence
from multidriver_swg.observed_record_assembly.rules import (
    PoolingRefusedError,
    PreSelectionStatus,
    UnruledPoolingError,
    write_pre_selection,
    write_pre_selection_status,
)
from multidriver_swg.run_configuration.main_configuration import MainConfiguration, MainConfigurationError
from multidriver_swg.run_configuration.provenance import ImplementationIdentity
from multidriver_swg.workflow import pre_run
from multidriver_swg.workflow.fingerprint import row_fingerprint
from multidriver_swg.workflow.graph import rule_named
from multidriver_swg.workflow.rule_bodies import RuleContext, body_for
from multidriver_swg.workflow.run_start import RUN_START_FILE, RunStart, read_run_start
from tests.workflow.conftest import committed_copy, configuration_text

_ASSEMBLY_TABLE = """\
[observed_record_assembly]
n_bootstrap = 20
n_per_sample = 10
alpha = 0.05

[observed_record_assembly.products.hourly]
legacy_product = "water_level_hourly"
priority = 2
path_key = "smoke.run.level"

[observed_record_assembly.products.radar]
legacy_product = "radar_rainfall"
priority = 1
path_key = "smoke.run.radar"
"""

_RADAR = """\
time,rain_mean,bias_corrected
2020-01-01 00:00:00,2,True
2020-01-01 00:02:00,4,False
2020-01-01 00:04:00,6,
2020-01-01 00:08:00,8,True
"""

_LEVEL = """\
date_time,waterlevel_ft,tide_ft,surge_ft
2020-01-01 00:00:00,5,2,3
2020-01-01 01:00:00,7,2,5
2020-01-02 00:00:00,9,2,7
"""

_ROW = "observed_record_pre_selection"


def _prepare(configuration: Path, run_directory: Path) -> RunStart:
    pre_run.prepare_run(MainConfiguration.load(configuration), configuration)
    return read_run_start(run_directory / RUN_START_FILE)


@pytest.fixture
def assembly_estate(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> tuple[Path, Path, Path, dict[str, Path]]:
    toolkit = committed_copy(tmp_path / "toolkit")
    monkeypatch.setattr(pre_run, "running_package_directory", lambda: toolkit.package)
    estate = tmp_path / "estate"
    project = estate / "project"
    configuration_directory = estate / "config"
    run_directory = tmp_path / "run"
    for directory in (project, configuration_directory, run_directory):
        directory.mkdir(parents=True)
    (project / "toolkit_revision.toml").write_text(
        f'rule = "toolkit-revision:1"\ncommit = "{toolkit.commit}"\n', encoding="utf-8"
    )
    products = {"radar": project / "radar.csv", "hourly": project / "level.csv"}
    products["radar"].write_text(_RADAR, encoding="utf-8")
    products["hourly"].write_text(_LEVEL, encoding="utf-8")
    bindings = configuration_directory / "paths_test.toml"
    bindings.write_text(
        'rule = "path-bindings:1"\n\n[paths]\n'
        f'"smoke.run.project_directory" = "{project}"\n'
        f'"smoke.run.selection" = "{project / "selection.toml"}"\n'
        f'"smoke.run.run_output" = "{run_directory}"\n'
        f'"smoke.run.level" = "{products["hourly"]}"\n'
        f'"smoke.run.radar" = "{products["radar"]}"\n',
        encoding="utf-8",
    )
    configuration = configuration_directory / "main.toml"
    configuration.write_text(
        configuration_text(estate_root=estate, overlay={"observed_record_assembly": _ASSEMBLY_TABLE}),
        encoding="utf-8",
    )
    return configuration, bindings, run_directory, products


def _run_pre_selection(run_directory: Path) -> tuple[Path, Path, Path]:
    outputs = (
        run_directory / _ROW / "pre_selection.json",
        run_directory / _ROW / "pre_selection_status.json",
        run_directory / _ROW / "observed_tide.json",
    )
    body = body_for(_ROW)
    body.run(
        RuleContext(
            rule_name=_ROW,
            system="observed-record-assembly",
            inputs=(),
            outputs=outputs,
            identity=ImplementationIdentity("observed-record-assembly", body.implementation, "test", ()),
        )
    )
    return outputs


def test_pre_selection_runs_from_prepared_products_without_configuration_or_bindings(
    assembly_estate: tuple[Path, Path, Path, dict[str, Path]],
) -> None:
    configuration, bindings, run_directory, products = assembly_estate
    run = _prepare(configuration, run_directory)
    table = run.compute_system_tables.observed_record_assembly
    assert table is not None
    actual = {key: (product.resolved_path, product.sha256) for key, product in table.products.items()}
    assert actual == {key: (str(path), hashlib.sha256(path.read_bytes()).hexdigest()) for key, path in products.items()}
    configuration.unlink()
    bindings.unlink()

    document_path, status_path, tide_path = _run_pre_selection(run_directory)

    document = read_pre_selection(document_path)
    assert document.rain["radar"].values == (2.0, 4.0, 6.0, None, 8.0)
    assert document.surge["hourly"].step == pd.Timedelta(minutes=2)
    assert document.surge["hourly"].values[:31] == (3.0,) * 30 + (5.0,)
    tide = read_observed_tide(tide_path)
    assert tide.start == document.surge["hourly"].start
    assert tide.step == pd.Timedelta(minutes=2)
    assert tide.unit == "ft"
    assert tide.values[:60] == (2.0,) * 60
    assert tide.values[-1] == 2.0
    assert None in tide.values
    assert document.covered_day_calendar == (date(2020, 1, 1),)
    assert document.rainfall_day_calendar == (date(2020, 1, 1),)
    assert document.water_level_day_calendar == (date(2020, 1, 1), date(2020, 1, 2))
    status = json.loads(status_path.read_text(encoding="utf-8"))["radar"]
    assert set(status) == {"radar"}
    assert pd.Timestamp(status["radar"]["start"]) == document.rain["radar"].start
    assert pd.Timedelta(status["radar"]["step"]) == document.rain["radar"].step
    assert status["radar"]["values"] == [1, 1, None, None, 1]


@pytest.mark.parametrize("prepared_field", ['resolved_path = "/elsewhere"', 'sha256 = "0000"'])
def test_pre_selection_prepared_fields_cannot_be_set_in_main_configuration(prepared_field: str, tmp_path: Path) -> None:
    configuration = tmp_path / "main.toml"
    configuration.write_text(
        configuration_text(
            estate_root=tmp_path,
            overlay={"observed_record_assembly": f"{_ASSEMBLY_TABLE}{prepared_field}\n"},
        ),
        encoding="utf-8",
    )
    with pytest.raises(MainConfigurationError, match=prepared_field.split()[0]):
        MainConfiguration.load(configuration)


def test_pre_selection_repreparation_changes_all_three_fingerprints_after_one_source_byte_changes(
    assembly_estate: tuple[Path, Path, Path, dict[str, Path]],
) -> None:
    configuration, _, run_directory, products = assembly_estate
    before = _prepare(configuration, run_directory)
    products["radar"].write_text(_RADAR.replace(",2,True", ",3,True"), encoding="utf-8")
    with pytest.raises(ValueError, match="file changed after the run was prepared"):
        _run_pre_selection(run_directory)
    after = _prepare(configuration, run_directory)

    for name in (_ROW, "observed_record_licence", "observed_record_assembly"):
        row = rule_named(name)
        assert row_fingerprint(row, before) != row_fingerprint(row, after), name
    document_path, _, _ = _run_pre_selection(run_directory)
    assert read_pre_selection(document_path).rain["radar"].values[0] == 3.0


def test_pre_selection_checks_changed_bytes_before_parsing_an_invalid_replacement(
    assembly_estate: tuple[Path, Path, Path, dict[str, Path]],
) -> None:
    configuration, _, run_directory, products = assembly_estate
    _prepare(configuration, run_directory)
    products["radar"].write_bytes(b"")

    with pytest.raises(ValueError, match="file changed after the run was prepared"):
        _run_pre_selection(run_directory)


@pytest.mark.parametrize(
    ("first_kind", "second_kind", "second_hour_available", "expected_hourly", "expected_event"),
    [
        pytest.param("radar_rainfall", "gridded_rainfall", True, [(1, 3), (3, 1)], [(4, 4)], id="both-hours"),
        pytest.param("radar_rainfall", "gridded_rainfall", False, [(1, 3)], [(1, 3)], id="missing-hour"),
        pytest.param("radar_rainfall", None, True, [], [], id="one-rain-product"),
        pytest.param("radar_rainfall", "radar_rainfall", True, [], [], id="two-radars-without-gridded-rain"),
        pytest.param("gridded_rainfall", "gridded_rainfall", True, [], [], id="two-gridded-products-without-radar"),
    ],
)
def test_licence_writes_comparison_evidence_and_only_scatters_radar_against_gridded_rain(
    assembly_estate: tuple[Path, Path, Path, dict[str, Path]],
    first_kind: str,
    second_kind: str | None,
    second_hour_available: bool,
    expected_hourly: list[tuple[int, int]],
    expected_event: list[tuple[int, int]],
) -> None:
    configuration, _, run_directory, _ = assembly_estate
    if first_kind != "radar_rainfall":
        text = configuration.read_text(encoding="utf-8")
        configuration.write_text(
            text.replace('legacy_product = "radar_rainfall"', f'legacy_product = "{first_kind}"'),
            encoding="utf-8",
        )
    if second_kind is not None:
        with configuration.open("a", encoding="utf-8") as stream:
            stream.write(
                "\n[observed_record_assembly.products.second]\n"
                f'legacy_product = "{second_kind}"\n'
                'priority = 3\npath_key = "smoke.run.radar"\n'
            )
    _prepare(configuration, run_directory)

    start = pd.Timestamp("2020-01-01")
    step = pd.Timedelta(minutes=2)
    radar = SeriesDocument(start, step, "mm/h", (0.5, 1.5) * 15 + (2.5, 3.5) * 15)
    second = SeriesDocument(start, step, "mm/h", (3.0,) * 30 + (1.0,) * 30)
    availability = (1.0,) * 30 + ((1.0,) if second_hour_available else (None,)) * 30
    status = SeriesDocument(start, step, "status", availability)
    rain = {"radar": radar}
    statuses = {"radar": status} if first_kind == "radar_rainfall" else {}
    if second_kind is not None:
        rain["second"] = second
    if second_kind == "radar_rainfall":
        statuses["second"] = status
    write_pre_selection(
        run_directory / "pre_selection.json",
        PreSelectionDocument(rain, {}, (start.date(),), (start.date(),), (start.date(),)),
    )
    write_pre_selection_status(run_directory / "pre_selection_status.json", PreSelectionStatus(statuses))

    def events(product: str, offset: int) -> CandidateEntry:
        entries = []
        for index in range(8):
            stamp = start + pd.DateOffset(years=index)
            entries.append(
                EventEntry(
                    f"{product}-{index}",
                    stamp,
                    stamp + step * 59,
                    {"trailing_mean@24h": float(offset + index)},
                )
            )
        return CandidateEntry(0.5, tuple(entries))

    sources = {"radar": events("radar", 1)}
    if second_kind is not None:
        sources["second"] = events("second", 100)
    write_per_source_event_sets(run_directory / "per_source_event_sets.json", PerSourceEventSets(sources, {}))

    row = rule_named("observed_record_licence")
    body = body_for(row.name)
    outputs = tuple(run_directory / row.name / name for name in row.outputs)
    body.run(
        RuleContext(
            rule_name=row.name,
            system=row.system,
            inputs=tuple(run_directory / name for name in row.reads),
            outputs=outputs,
            identity=ImplementationIdentity(row.system, body.implementation, "test", ()),
        )
    )
    licence = json.loads((run_directory / row.name / "licence.json").read_text(encoding="utf-8"))
    scatter = json.loads((run_directory / row.name / "licence_pairs.json").read_text(encoding="utf-8"))
    assert [(p["event"], p["radar_rate"], p["gridded_rate"]) for p in scatter["hourly"]] == [
        ("radar-0", radar_rate, gridded_rate) for radar_rate, gridded_rate in expected_hourly
    ]
    assert [(p["event"], p["radar_rate"], p["gridded_rate"]) for p in scatter["event"]] == [
        ("radar-0", radar_rate, gridded_rate) for radar_rate, gridded_rate in expected_event
    ]
    assert row.configuration_table == "observed_record_assembly"
    assert row.checkpoint_reader == "multidriver_swg.observed_record_assembly.pooling_licence:licence_checkpoint_reader"
    if second_kind is None:
        assert licence == {"required_entries": [], "tests": [], "draws": [], "annual_counts": []}
    else:
        assert licence["required_entries"] == ["rain.rain_trailing_mean_24h"]
        assert {(r["variable"], r["pooling_key"], tuple(r["products"])) for r in licence["tests"]} == {
            ("rain", "rain_trailing_mean_24h", ("radar", "second"))
        }
        assert [r["test"] for r in licence["draws"]] == [r["test"] for r in licence["tests"]]
        assert {len(r["p_values"]) for r in licence["draws"]} == {20}
        assert [(r["variable"], r["products"]) for r in licence["annual_counts"]] == [("rain", ["radar", "second"])]


_SELECTION = (
    'rule = "modelled-selection:4"\n\n'
    "[pooling.rain_trailing_mean_24h]\n"
    'decision = "@decision@"\nwriter = "test"\n\n'
    '[stamp.inputs]\nsource = "test"\n\n'
    "[stamp.seeds]\n\n"
    "[stamp.identities.swg]\n"
    'system = "swg"\nimplementation = "test"\ncode_version = "0"\n'
    'package_versions = { numpy = "2.6.0" }\n'
)

_MERGE_ROW = "observed_record_assembly"


def _merge_inputs(
    configuration: Path, run_directory: Path, products: dict[str, Path], *, second: bool, decision: str | None
) -> None:
    """Prepare a run and write the three documents the merge row reads, with the licence rejecting the second product's rain."""
    if second:
        with configuration.open("a", encoding="utf-8") as stream:
            stream.write(
                '\n[observed_record_assembly.products.second]\nlegacy_product = "radar_rainfall"\n'
                'priority = 3\npath_key = "smoke.run.radar"\n'
            )
    if decision is not None:
        (products["radar"].parent / "selection.toml").write_text(
            _SELECTION.replace("@decision@", decision), encoding="utf-8"
        )
    _prepare(configuration, run_directory)

    start, step, steps = pd.Timestamp("2020-01-01"), pd.Timedelta(minutes=2), 3 * 720

    def span(first: str, last: str) -> tuple[pd.Timestamp, pd.Timestamp]:
        return pd.Timestamp(first), pd.Timestamp(last)

    def event(identifier: str, bounds: tuple[pd.Timestamp, pd.Timestamp], statistic: str, value: float) -> EventEntry:
        return EventEntry(identifier, bounds[0], bounds[1], {statistic: value})

    rain = {"radar": SeriesDocument(start, step, "mm/hr", (2.0,) * steps)}
    candidates = {
        "radar": CandidateEntry(
            0.5, (event("rain:radar:a", span("2020-01-01 10:00", "2020-01-01 12:00"), "peak", 2.0),)
        )
    }
    if second:
        rain["second"] = SeriesDocument(start, step, "mm/hr", (3.0,) * steps)
        candidates["second"] = CandidateEntry(
            0.5,
            (
                event("rain:second:b", span("2020-01-01 11:00", "2020-01-01 13:00"), "peak", 3.0),
                event("rain:second:c", span("2020-01-02 10:00", "2020-01-02 12:00"), "peak", 3.0),
            ),
        )
    surge = {"hourly": SeriesDocument(start, step, "ft", (0.5,) * steps)}
    days = (date(2020, 1, 1), date(2020, 1, 2), date(2020, 1, 3))
    write_pre_selection(run_directory / "pre_selection.json", PreSelectionDocument(rain, surge, days, days, days))
    hourly = CandidateEntry(0.5, (event("surge:hourly:d", span("2020-01-01 10:00", "2020-01-01 12:00"), "peak", 0.5),))
    write_per_source_event_sets(
        run_directory / "per_source_event_sets.json", PerSourceEventSets(candidates, {"hourly": hourly})
    )
    rejected = {
        "variable": "rain",
        "pooling_key": "rain_trailing_mean_24h",
        "products": ["radar", "second"],
        "test": "ks",
        "p_value": 0.001,
        "verdict": "reject",
    }
    write_licence(
        run_directory / "licence.json",
        {
            "required_entries": ["rain.rain_trailing_mean_24h"] if second else [],
            "tests": [rejected] if second else [],
            "draws": [],
            "annual_counts": [],
        },
    )


def _run_merge(run_directory: Path) -> tuple[Path, Path]:
    row = rule_named(_MERGE_ROW)
    body = body_for(row.name)
    outputs = tuple(run_directory / row.name / name for name in row.outputs)
    body.run(
        RuleContext(
            rule_name=row.name,
            system=row.system,
            inputs=tuple(run_directory / name for name in row.reads),
            outputs=outputs,
            identity=ImplementationIdentity(row.system, body.implementation, "test", ()),
        )
    )
    record, manifest = outputs
    return record, manifest


@pytest.mark.parametrize(
    ("decision", "refusal"),
    [
        pytest.param(None, UnruledPoolingError, id="no-ruling"),
        pytest.param("do-not-pool", PoolingRefusedError, id="do-not-pool"),
    ],
)
def test_merge_refuses_a_rejected_statistic_without_a_pool_ruling_and_writes_nothing(
    assembly_estate: tuple[Path, Path, Path, dict[str, Path]], decision: str | None, refusal: type[ValueError]
) -> None:
    configuration, _, run_directory, products = assembly_estate
    _merge_inputs(configuration, run_directory, products, second=True, decision=decision)

    with pytest.raises(refusal, match="rain_trailing_mean_24h"):
        _run_merge(run_directory)
    assert not (run_directory / _MERGE_ROW).exists()


def test_merge_pools_a_rejected_statistic_on_a_pool_ruling_and_writes_the_record_and_its_manifest(
    assembly_estate: tuple[Path, Path, Path, dict[str, Path]],
) -> None:
    configuration, _, run_directory, products = assembly_estate
    _merge_inputs(configuration, run_directory, products, second=True, decision="pool")

    record_path, manifest_path = _run_merge(run_directory)

    candidates = assembled_candidates(record_path)
    # The second product's overlapping event loses to the radar event that holds a reading; its later event is admitted.
    assert [event.event_id for event in candidates["rain"].events] == ["rain:radar:a", "rain:second:c"]
    assert [event.event_id for event in candidates["surge"].events] == ["surge:hourly:d"]
    assert candidates["rain"].floor == 0.5
    merged = read_observed_record_merged(record_path)
    assert merged.selected_events == {}
    assert len(merged.rain_series.values) == 3 * 720
    written = json.loads(record_path.read_text(encoding="utf-8"))
    expected_days = ["2020-01-01", "2020-01-02", "2020-01-03"]
    assert written["covered_day_calendar"] == expected_days
    assert written["rainfall_day_calendar"] == expected_days
    assert written["water_level_day_calendar"] == expected_days
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    assert manifest["rulings"] == {
        "rain_trailing_mean_24h": {"decision": "pool", "writer": "test", "justification": None}
    }
    assert manifest["licence"] == {"rain_trailing_mean_24h": "reject"}
    assert [product["key"] for product in manifest["products"]] == [
        "smoke.run.radar",
        "smoke.run.level",
        "smoke.run.radar",
    ]
    assert [operation["op_id"] for operation in manifest["operations"]] == ["A-1"]
    assert manifest["calendar"]["day_count"] == 3


def test_merge_with_one_rain_product_needs_no_ruling_and_keeps_that_products_events(
    assembly_estate: tuple[Path, Path, Path, dict[str, Path]],
) -> None:
    configuration, _, run_directory, products = assembly_estate
    _merge_inputs(configuration, run_directory, products, second=False, decision=None)

    record_path, manifest_path = _run_merge(run_directory)

    assert [event.event_id for event in assembled_candidates(record_path)["rain"].events] == ["rain:radar:a"]
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    assert manifest["rulings"] == {}
    assert manifest["licence"] == {}
