"""Witnesses of the return-level `RunInputs` built from the sampler's vector files, composed through `synthesize`.

The vector files are invented documents shaped as the sampler writes them; the storm list names shipped 24 h patterns under
a constant boundary; the observed record is the generator's invented fixture, whose one storm the rescaling target draws.
"""

from __future__ import annotations

import json
from pathlib import Path

import pandas
import pytest

from multidriver_swg.combined_event_identification.statistics import StatisticKey
from multidriver_swg.monte_carlo_design_storms.design_source import (
    DesignSourceError,
    composition_of,
    synthesis_targets,
)
from multidriver_swg.monte_carlo_design_storms.sampling_config import parse_sampling_design
from multidriver_swg.monte_carlo_design_storms.vectors import VectorEntry
from multidriver_swg.run_configuration.seed_propagation import seed_keyring
from multidriver_swg.timeseries_synthesis.admission import PreflightError
from multidriver_swg.timeseries_synthesis.design_inputs import (
    CONVENTIONAL_SHAPES,
    OBSERVED_EVENT_RESCALING,
    PATTERN_DRAW,
    DesignInputError,
)
from multidriver_swg.timeseries_synthesis.design_run_inputs import (
    DesignStatistic,
    DesignTarget,
    build_design_run_inputs,
    check_composition,
)
from multidriver_swg.timeseries_synthesis.design_storms import catalog_digests, read_design_storm_catalog
from multidriver_swg.timeseries_synthesis.orchestrator import synthesize
from tests.timeseries_synthesis.test_design_inputs import _files, _row
from tests.timeseries_synthesis.test_run_inputs import _configuration, _write_published

LEVEL = 0.5


def _statistic(role: str, hours: int | None = None, *, driver: str = "rain") -> DesignStatistic:
    key = StatisticKey("peak") if hours is None else StatisticKey("trailing_mean", f"{hours}h")
    return DesignStatistic(role, driver, key, "mm/h" if driver == "rain" else "ft")


FIXED = DesignTarget("fixed", CONVENTIONAL_SHAPES, "type_ii", (_statistic("rain24", 24),))
DRAWN = DesignTarget("drawn", PATTERN_DRAW, "type_ii", (_statistic("rain6", 6),))
RESCALED = DesignTarget(
    "rescaled", OBSERVED_EVENT_RESCALING, None, (_statistic("rain2", 2), _statistic("surge", driver="ntr"))
)
VALUES = {"fixed": {"rain24": 3.0}, "drawn": {"rain6": 6.0}, "rescaled": {"rain2": 9.0}}
SURGE = 1.8


def _entry(identifier: str = "type_ii", **fields) -> dict:
    entry = {
        "design_event_id": identifier,
        "target_family": "rainfall_target",
        "coastal_method": "constant_boundary",
        "arm": "absolute",
        "elevation_meaning": "absolute",
        "value": LEVEL,
        "value_units": "ft",
        "static_datum": "NAVD88",
        "value_source": "fixture",
        "duration_hours": 24,
        "step_hours": 1,
        "placements": [{"pattern": "nrcs_24h_type_ii", "weight": 1, "offset_hours": 0}],
    }
    entry.update(fields)
    return entry


def _catalog_file(root: Path, *entries: dict) -> Path:
    patterns = [
        {"name": name, "source_kind": "shipped", "manifest_name": name}
        for name in ("nrcs_24h_type_i", "nrcs_24h_type_ii")
    ]
    path = root / "storm_list.json"
    path.write_text(json.dumps({"entries": list(entries) or [_entry()], "patterns": patterns}))
    return path


def _inputs(root: Path, targets) -> dict[str, Path]:
    paths = _write_published(root / "published")
    rows = []
    for target in targets:
        for number in range(2):
            surge = SURGE if target is RESCALED or target.temporal_structure == OBSERVED_EVENT_RESCALING else None
            vector = VectorEntry(
                f"{target.target_id}-{number}",
                target.target_id,
                VALUES[target.target_id],
                None if surge is None else "surge",
                surge,
                None,
                {},
            )
            rows.append(_row(vector, target.temporal_structure))
    attempts, _ = _files(root, rows)
    paths["design_storm_attempts.json"] = attempts.rename(root / "design_storm_attempts.json")
    return paths


def _build(root: Path, targets=(FIXED, DRAWN, RESCALED), *, configuration=None, entry=None, seed: int = 7):
    root.mkdir(parents=True, exist_ok=True)
    catalog = None
    if any(target.entry is not None for target in targets):
        catalog = read_design_storm_catalog(_catalog_file(root, *([] if entry is None else [entry])))
    configuration = configuration or _configuration()
    keyring = seed_keyring(seed, "timeseries_synthesis", {})
    return build_design_run_inputs(targets, _inputs(root, targets), catalog, configuration, keyring), keyring


def _run(root: Path, targets=(FIXED, DRAWN, RESCALED), *, seed: int = 7):
    run_inputs, keyring = _build(root, targets, seed=seed)
    return synthesize(run_inputs, _configuration(), keyring)


def _event(outputs, identity: str, variable: str) -> pandas.Series:
    return outputs.series[f"{identity}__{variable}"].to_series().reset_index(drop=True)


def test_each_kind_of_target_gives_delivered_events_that_reach_its_statistics(tmp_path: Path) -> None:
    outputs = _run(tmp_path)
    assert sorted(outputs.statistics["emission_identity"]) == sorted(
        f"{name}-{number}" for name in ("fixed", "drawn", "rescaled") for number in range(2)
    )
    for number in range(2):
        for name, role, hours in (("fixed", "rain24", 24), ("drawn", "rain6", 6), ("rescaled", "rain2", 2)):
            rain = _event(outputs, f"{name}-{number}", "rainfall")
            dry = pandas.Series(0.0, index=range(hours - 1))
            largest = pandas.concat([dry, rain, dry]).rolling(hours).mean().max()
            assert largest == pytest.approx(VALUES[name][role], rel=0.05)
        assert _event(outputs, f"rescaled-{number}", "raw_ntr").max() == pytest.approx(SURGE, rel=0.05)
        assert set(_event(outputs, f"fixed-{number}", "boundary")) == {LEVEL}
    assert outputs.series["fixed-0__boundary"].attrs["vertical_datum"] == "NAVD88"
    assert outputs.series["rescaled-0__storm_tide"].attrs["tidal_epoch"] == "1983-2001"
    assert outputs.series.attrs == {"rainfall_units": "mm/h", "water_level_units": "ft"}


def test_the_same_seed_repeats_the_events_and_another_target_changes_none(tmp_path: Path) -> None:
    together = _run(tmp_path / "together")
    again = _run(tmp_path / "again")
    assert together.series.equals(again.series)
    for target in (FIXED, DRAWN, RESCALED):
        alone = _run(tmp_path / target.target_id, (target,))
        for name in alone.series.data_vars:
            event, variable = str(name).split("__")
            pandas.testing.assert_series_equal(_event(alone, event, variable), _event(together, event, variable))


def test_no_vector_handed_on_gives_no_run(tmp_path: Path) -> None:
    catalog = read_design_storm_catalog(_catalog_file(tmp_path))
    attempts, _ = _files(tmp_path, [])
    keyring = seed_keyring(7, "timeseries_synthesis", {})
    inputs = {"design_storm_attempts.json": attempts}
    assert build_design_run_inputs((FIXED,), inputs, catalog, _configuration(), keyring) is None


def _target(**fields) -> DesignTarget:
    values = {"target_id": "bad", "temporal_structure": CONVENTIONAL_SHAPES, "entry": "type_ii"}
    values["statistics"] = (_statistic("rain24", 24),)
    return DesignTarget(**{**values, **fields})


SAMPLED = {
    "coastal_method": "component_sum",
    "arm": "conventional_rainfall_target",
    "month": 9,
}


def _sampled_entry() -> dict:
    entry = {**_entry("sampled"), **SAMPLED}
    for name in ("elevation_meaning", "value", "value_units", "static_datum", "value_source"):
        del entry[name]
    return entry


@pytest.mark.parametrize(
    ("target", "extra", "message"),
    [
        pytest.param(_target(entry=None), None, "'bad' needs a storm-list entry and names none", id="no-entry"),
        pytest.param(_target(entry="nrcs"), None, "'bad' names the entry 'nrcs', which", id="unknown-entry"),
        pytest.param(
            _target(temporal_structure=OBSERVED_EVENT_RESCALING, statistics=RESCALED.statistics),
            None,
            "'bad' rescales an observed storm and names the entry 'type_ii'",
            id="rescaling-with-entry",
        ),
        pytest.param(
            _target(temporal_structure=OBSERVED_EVENT_RESCALING, entry=None),
            None,
            "'bad' rescales an observed storm and lacks a rain or a surge",
            id="rescaling-one-driver",
        ),
        pytest.param(None, _entry("spare"), "entry 'spare': no target names it", id="unused-entry"),
        pytest.param(None, _sampled_entry(), "entry 'sampled' has a sampled tide.*mean-sea-level", id="sampled-tide"),
        pytest.param(
            None,
            _entry(
                "rising",
                arm="scenario_relative",
                elevation_meaning="scenario_relative",
                base_above_mean_sea_level=True,
                scenario="s",
                reference_time=2050,
            ),
            "entry 'rising' is relative to a sea-level scenario.*mean-sea-level",
            id="scenario-relative",
        ),
        pytest.param(
            _target(statistics=(_statistic("rain24", 24), _statistic("surge", driver="ntr"))),
            None,
            r"'bad' has \['surge'\] statistics, which the rainfall_target entry 'type_ii' lacks",
            id="family",
        ),
    ],
)
def test_a_target_or_entry_that_cannot_make_storms_is_refused_by_name(tmp_path, target, extra, message) -> None:
    catalog = read_design_storm_catalog(_catalog_file(tmp_path, _entry(), *([] if extra is None else [extra])))
    targets = [FIXED, *([] if target is None else [target])]
    with pytest.raises(DesignInputError, match=message):
        check_composition(targets, catalog)


def test_start_refusals_are_shown_together(tmp_path: Path) -> None:
    catalog = read_design_storm_catalog(_catalog_file(tmp_path, _entry(), _entry("spare")))
    with pytest.raises(DesignInputError, match="(?s)'bad' needs a storm-list entry.*'spare': no target"):
        check_composition([FIXED, _target(entry=None)], catalog)


@pytest.mark.parametrize(
    ("hours", "lag", "message"),
    [
        (2, None, "target 'rescaled': the surge statistic trailing_mean@2h is not the peak.*0 days 01:00:00"),
        (None, ("empirical_lag_draw",), "lag method 'empirical_lag_draw' reads lag_supports.json"),
    ],
)
def test_the_synthesis_row_refuses_a_surge_mean_and_a_lag_method_without_supports(tmp_path, hours, lag, message):
    configuration = _configuration()
    if lag is not None:
        object.__setattr__(configuration, "lag_supply_methods", lag)
    target = DesignTarget(
        "rescaled",
        OBSERVED_EVENT_RESCALING,
        None,
        (_statistic("rain2", 2), _statistic("surge", hours, driver="ntr")),
    )
    with pytest.raises(DesignInputError, match=message):
        _build(tmp_path, (target,), configuration=configuration)


def test_a_surge_mean_over_one_record_step_is_the_peak(tmp_path: Path) -> None:
    target = DesignTarget(
        "rescaled", OBSERVED_EVENT_RESCALING, None, (_statistic("rain2", 2), _statistic("surge", 1, driver="ntr"))
    )
    outputs = _run(tmp_path, (target,))
    assert _event(outputs, "rescaled-0", "raw_ntr").max() == pytest.approx(SURGE, rel=0.05)


def test_levels_in_two_units_are_refused_naming_both(tmp_path: Path) -> None:
    with pytest.raises(DesignInputError, match="(?s)in 'ft'.*level of entry 'type_ii' in 'm'"):
        _build(tmp_path, (FIXED, RESCALED), entry=_entry(value_units="m"))


def test_time_stretch_with_a_standard_pattern_is_refused_before_any_attempt(tmp_path: Path) -> None:
    stretch = ("multiplier_time_stretch", {"n_cutoff": 10, "rtol": 0.01, "atol": 0.01})
    configuration = _configuration(routes={"rainfall": stretch})
    run_inputs, keyring = _build(tmp_path, (FIXED,), configuration=configuration)
    with pytest.raises(PreflightError, match="multiplier_time_stretch"):
        synthesize(run_inputs, configuration, keyring)


def test_an_unreadable_storm_list_or_named_file_is_refused_and_digests_follow_the_files(tmp_path: Path) -> None:
    table = {"composition_catalog": "storm_list.json"}
    with pytest.raises(DesignSourceError, match="storm_list.json"):
        composition_of(table, base=tmp_path)
    pattern = tmp_path / "ramp.csv"
    pattern.write_text("hours,value\n0,0\n24,1\n")
    block = {
        "name": "ramp",
        "source_kind": "supplied",
        "path": "ramp.csv",
        "form": "cumulative",
        "axis": "hours",
        "source": "fixture",
        "licence": "public domain",
    }
    entry = _entry(placements=[{"pattern": "ramp", "weight": 1, "offset_hours": 0}])
    (tmp_path / "storm_list.json").write_text(json.dumps({"entries": [entry], "patterns": [block]}))
    before = catalog_digests(composition_of(table, base=tmp_path))
    pattern.write_text("hours,value\n0,0\n12,1\n24,1\n")
    after = catalog_digests(composition_of(table, base=tmp_path))
    assert set(before) == {"storm_list.json", "ramp.csv"}
    assert before["ramp.csv"] != after["ramp.csv"] and before["storm_list.json"] == after["storm_list.json"]
    pattern.unlink()
    with pytest.raises(DesignSourceError, match="storm_list.json.*cannot be read"):
        composition_of(table, base=tmp_path)


def _design(synthesis: dict):
    target = {
        "formulation": "MCDS-U",
        "return_period": 5.0,
        "statistics": ["trailing_mean@24h"],
        "realizations": 2,
        "fits": {"trailing_mean@24h": "f"},
        "synthesis": synthesis,
    }
    return parse_sampling_design({"targets": [target]}, seed=1)


TABLE = {
    "coordinates": [
        {"statistic": "trailing_mean@24h", "unit": "mm/h", "role": "rain24", "driver": "rain", "duration_hours": 24.0}
    ]
}


def test_a_target_reads_its_entry_and_bound_statistics_and_no_other_synthesis_key() -> None:
    design = _design({"entry": "type_ii"})
    (target,) = synthesis_targets(design, TABLE)
    assert target == DesignTarget(
        design.targets[0].target_id, CONVENTIONAL_SHAPES, "type_ii", (_statistic("rain24", 24),)
    )
    refused = _design({"entry": "type_ii", "pattern": "x"})
    with pytest.raises(DesignSourceError, match=f"{refused.targets[0].target_id}.*'pattern'"):
        synthesis_targets(refused, TABLE)
