"""The design-storm set assembled from the files of a run: the sampler, synthesis through `synthesize`, then the publisher.

The run holds a fixed-pattern target, a drawn-pattern target and a rescaled-storm target. Its fits are invented Gumbel
laws over the record id of the invented published files, and its storm list names shipped patterns.
"""

from __future__ import annotations

import json
from pathlib import Path

import pandas
import pytest

from multidriver_swg.boundary_condition_output.catalog import (
    DesignStormCatalogRefusal,
    publish_design_storm_catalog,
)
from multidriver_swg.boundary_condition_output.container import NetCDF4Container
from multidriver_swg.boundary_condition_output.tables import read_table
from multidriver_swg.combined_event_identification.statistics import StatisticKey
from multidriver_swg.event_frequency_assessment import artifact as fits_artifact
from multidriver_swg.event_frequency_assessment.fit import (
    AnnualMaximaFit,
    FitReplicate,
    FittedStatistic,
    fit_identifier,
)
from multidriver_swg.monte_carlo_design_storms import catalog_contract as contract
from multidriver_swg.monte_carlo_design_storms import ledger, row
from multidriver_swg.monte_carlo_design_storms.catalog_set import (
    SERIES_FILE,
    SERIES_MISMATCH,
    STATISTICS_FILE,
    TARGETS_FILE_MISMATCH,
    design_storm_set,
)
from multidriver_swg.monte_carlo_design_storms.design_source import synthesis_targets
from multidriver_swg.monte_carlo_design_storms.sampling_config import parse_sampling_design
from multidriver_swg.monte_carlo_design_storms.uncertainty import univariate_interval
from multidriver_swg.run_configuration.seed_propagation import seed_keyring
from multidriver_swg.timeseries_synthesis.candidate_table import StatisticsTable
from multidriver_swg.timeseries_synthesis.design_run_inputs import build_design_run_inputs
from multidriver_swg.timeseries_synthesis.design_storms import read_design_storm_catalog
from multidriver_swg.timeseries_synthesis.orchestrator import synthesize
from multidriver_swg.timeseries_synthesis.output_files import (
    read_series,
    read_statistics,
    write_series,
    write_statistics,
)
from multidriver_swg.timeseries_synthesis.publisher import publish
from tests.timeseries_synthesis.test_design_run_inputs import _catalog_file
from tests.timeseries_synthesis.test_run_inputs import _configuration, _write_published

SEED = 7
RECORD = "record-1"
INTERVAL = "record_year_bootstrap"
CONTAINER = NetCDF4Container()
# The level at 5 years of a Gumbel law lies this many scales above its location.
GUMBEL_5 = 1.4999399867595157
SCALE = 0.05
LEVELS = {"trailing_mean@24h": 3.0, "trailing_mean@6h": 6.0, "trailing_mean@2h": 9.0, "peak": 1.8}
ROLES = {"trailing_mean@24h": "rain24", "trailing_mean@6h": "rain6", "trailing_mean@2h": "rain2", "peak": "surge"}
TABLE = {
    "coordinates": [
        {"statistic": name, "unit": "mm/h", "role": role, "driver": "rain", "duration_hours": float(hours)}
        for name, role, hours in (
            ("trailing_mean@24h", "rain24", 24),
            ("trailing_mean@6h", "rain6", 6),
            ("trailing_mean@2h", "rain2", 2),
        )
    ]
    + [{"statistic": "peak", "unit": "ft", "role": "surge", "driver": "ntr"}]
}


def _fitted(name: str, level: float) -> FittedStatistic:
    key = StatisticKey.parse(name)

    def law(shift: float) -> AnnualMaximaFit:
        location = level - GUMBEL_5 * SCALE + shift
        return AnnualMaximaFit("genextreme", (0.0, location, SCALE), c0=-100.0, p0=0.0, year_rule="censored", years=8)

    return FittedStatistic(
        key=key,
        method="annual_maxima",
        fit=law(0.0),
        replicates=tuple(FitReplicate(None, law(shift)) for shift in (-0.1, 0.0, 0.2)),
        observations=(level,),
        measures={},
        identifier=fit_identifier(
            record_id=RECORD,
            key=key,
            method="annual_maxima",
            family="genextreme",
            year_rule="censored",
            estimator="mle",
            interval_method=INTERVAL,
        ),
        estimator="mle",
        family="genextreme",
        min_valid_share=0.5,
    )


def _design(fits: dict[str, FittedStatistic], names=("fixed", "drawn", "rescaled")):
    def target(statistics, **fields):
        return {
            "return_period": 5.0,
            "statistics": statistics,
            "realizations": 2,
            "fits": {name: fits[name].identifier for name in statistics},
            **fields,
        }

    targets = {
        "fixed": target(["trailing_mean@24h"], formulation="MCDS-U", synthesis={"entry": "type_ii"}),
        "drawn": target(
            ["trailing_mean@6h"],
            formulation="MCDS-U",
            temporal_structure="pattern_draw",
            synthesis={"entry": "type_ii"},
        ),
        "rescaled": target(
            ["trailing_mean@2h", "peak"],
            formulation="MCDS-AND",
            target_definition="componentwise_marginal_levels",
            temporal_structure="observed_event_rescaling",
            donor_index="observed_donor_index",
        ),
        # A 2 h accumulation above the 6 h one holding it, which the sampler refuses before any hand-off.
        "unattainable": target(
            ["trailing_mean@2h", "trailing_mean@6h"],
            formulation="MCDS-AND",
            target_definition="componentwise_marginal_levels",
            synthesis={"entry": "type_ii"},
        ),
    }
    return parse_sampling_design({"targets": [targets[name] for name in names]}, seed=SEED)


def _run(root: Path, *, table=TABLE, names=("fixed", "drawn", "rescaled")):
    """The files of one run by name, its design, and the fits it was sampled from."""
    published = _write_published(root / "published")
    fits = {name: _fitted(name, level) for name, level in LEVELS.items()}
    fits_path = root / "published" / row.FITS_ARTIFACT
    fits_artifact.write(fits_path, record=RECORD, interval_method=INTERVAL, fits=fits.values())
    design = _design(fits, names)

    reads = [fits_path]
    if "rescaled" in names:
        reads.append(published["observed_donor_index.json"])
    outputs = [root / "sampler" / name for name in row.OUTPUTS]
    row.run_engine_row(reads, outputs, design, table, SEED)
    files = {path.name: path for path in (*reads, *outputs)}

    targets = synthesis_targets(design, table)
    catalog = None
    if any(target.entry is not None for target in targets):
        catalog = read_design_storm_catalog(_catalog_file(root))
    configuration = _configuration()
    keyring = seed_keyring(SEED, "timeseries_synthesis", {})
    run_inputs = build_design_run_inputs(targets, {**published, **files}, catalog, configuration, keyring)
    synthesized = publish((), (), {}) if run_inputs is None else synthesize(run_inputs, configuration, keyring)
    files[SERIES_FILE] = root / SERIES_FILE
    files[STATISTICS_FILE] = root / STATISTICS_FILE
    write_series(synthesized.series, files[SERIES_FILE])
    write_statistics(
        StatisticsTable(synthesized.statistics, synthesized.statistics_column_attrs), files[STATISTICS_FILE]
    )
    return files, design, fits


def _publish(root: Path, files, design) -> Path:
    destination = root / "design_storm_catalog.nc"
    publish_design_storm_catalog(design_storm_set(design, TABLE, files), destination, CONTAINER)
    return destination


def test_the_published_catalog_equals_the_files_of_the_run(tmp_path: Path) -> None:
    files, design, fits = _run(tmp_path)
    destination = _publish(tmp_path, files, design)

    targets = read_table(destination, contract.TARGETS_TABLE).set_index("target_id")
    attempts = read_table(destination, contract.ATTEMPTS_TABLE).set_index("design_event_id")
    ledger_rows = ledger.AttemptLedger.from_bytes(files[ledger.ATTEMPTS_FILE].read_bytes()).rows
    statistics = read_statistics(files[STATISTICS_FILE]).frame.set_index("design_event_id")
    index = json.loads(files[row.DONOR_INDEX_ARTIFACT].read_text())

    assert sorted(attempts.index) == sorted(item["design_event_id"] for item in ledger_rows)
    for configured in design.targets:
        published = targets.loc[configured.target_id]
        assert [published[column] for column in contract.COUNT_COLUMNS] == [2, 0, 0, 2]
        assert published["completeness"] == contract.COMPLETE
        assert published["observed_dataset"] == RECORD
        assert [fit["record_years"] for fit in json.loads(published["fits"])] == [8] * len(configured.statistics)
    for item in ledger_rows:
        event_id = item["design_event_id"]
        published = attempts.loc[event_id]
        assert published["forcing_ref"] == f"{SERIES_FILE}#{event_id}"
        assert published["evaluation_ref"] == f"{STATISTICS_FILE}#{event_id}"
        for value in json.loads(published["values"]):
            role = ROLES[value["statistic"]]
            assert value["drawn"] == pytest.approx(LEVELS[value["statistic"]])
            assert value["realized"] == statistics.loc[event_id, f"{role}__realized"]
            assert value["residual"] == statistics.loc[event_id, f"{role}__residual"]
            assert value["unit"] == ("ft" if role == "surge" else "mm/h")

    by_statistics = {configured.statistics: configured.target_id for configured in design.targets}
    for name in ("trailing_mean@24h", "trailing_mean@6h"):
        interval = json.loads(targets.loc[by_statistics[(name,)], "interval"])
        expected = univariate_interval(fits[name], 5.0)
        assert (interval["low"], interval["high"]) == (list(expected.low), list(expected.high))
    rescaled = by_statistics[("trailing_mean@2h", "peak")]
    assert pandas.isna(targets.loc[rescaled, "interval"])

    design_set = design_storm_set(design, TABLE, files)
    series = read_series(files[SERIES_FILE])
    donors = {event["id"]: event["roles"] for event in index["events"]}
    for item in ledger_rows:
        event_id = item["design_event_id"]
        donor = design_set.outcomes[event_id].donor
        if item["target_id"] != rescaled:
            assert donor is None
            continue
        assert (
            donor.index_digest
            == index["event_set_digest"]
            == series[f"{event_id}__rainfall"].attrs["donor_index_digest"]
        )
        assert [trace.role for trace in donor.traces] == ["rain", "ntr"]
        assert all(contract.TRACE_INDEX_ROLE[trace.role] in donors[trace.donor_event_id] for trace in donor.traces)


def test_a_changed_targets_file_and_a_missing_series_are_refused_by_name(tmp_path: Path) -> None:
    files, design, _ = _run(tmp_path)
    original = files[row.TARGETS_FILE].read_bytes()
    files[row.TARGETS_FILE].write_bytes(original.replace(b'"return_period":5.0', b'"return_period":6.0'))
    with pytest.raises(contract.CatalogContractError, match=f"{TARGETS_FILE_MISMATCH}.*{row.TARGETS_FILE}"):
        design_storm_set(design, TABLE, files)
    files[row.TARGETS_FILE].write_bytes(original)

    series = read_series(files[SERIES_FILE])
    lost = str(next(iter(series.data_vars))).split("__")[0]
    files[SERIES_FILE].unlink()
    write_series(
        series.drop_vars(
            [name for name in series.variables if str(name).endswith(lost) or str(name).startswith(f"{lost}__")]
        ),
        files[SERIES_FILE],
    )
    with pytest.raises(contract.CatalogContractError, match=f"{SERIES_MISMATCH}.*{lost}"):
        design_storm_set(design, TABLE, files)


@pytest.mark.parametrize(
    ("change", "name"),
    [
        (
            lambda index: index.update(events=[{"id": "other", "roles": ["rain", "surge"]}]),
            contract.DONOR_EVENT_NOT_IN_INDEX,
        ),
        (lambda index: index.update(event_set_digest="0" * 64), contract.DONOR_INDEX_DIGEST_MISMATCH),
    ],
    ids=["donor-outside-the-index", "changed-index"],
)
def test_a_donor_record_the_index_no_longer_gives_is_refused_by_name(tmp_path: Path, change, name: str) -> None:
    files, design, _ = _run(tmp_path)
    path = files[row.DONOR_INDEX_ARTIFACT]
    index = json.loads(path.read_text())
    change(index)
    path.write_text(json.dumps(index))

    with pytest.raises(DesignStormCatalogRefusal, match=name):
        _publish(tmp_path, files, design)
    assert not (tmp_path / "design_storm_catalog.nc").exists()


def test_a_target_that_hands_on_no_vector_is_published_as_incomplete(tmp_path: Path) -> None:
    accumulations = {
        "coordinates": [{**item, "quantity": "maximum_accumulation"} for item in TABLE["coordinates"][:-1]]
    }
    files, design, _ = _run(tmp_path, table=accumulations, names=("unattainable",))
    destination = tmp_path / "design_storm_catalog.nc"

    publish_design_storm_catalog(design_storm_set(design, accumulations, files), destination, CONTAINER)

    published = read_table(destination, contract.TARGETS_TABLE).iloc[0]
    assert [published[column] for column in contract.COUNT_COLUMNS] == [2, 2, 0, 0]
    assert published["completeness"] == contract.INCOMPLETE
    assert read_table(destination, contract.ATTEMPTS_TABLE)["forcing_ref"].isna().all()
