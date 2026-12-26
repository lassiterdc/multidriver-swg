"""Correspondence tests of the two univariate event-frequency-assessment pre-refactor pairs and their legacy units.

The oracle is the stored extraction of each unit under `tests/correspondence/extractions/flood-frequency-toolkit/__utils/`,
executed with the names its legacy module read and the legacy settings the pair function now takes as arguments.
The bootstrap oracle seeds numpy's global state with each `bs_id`'s `object_seed` integer and restores it at the end,
and the negative control substitutes `default_rng` for the keyed `RandomState`, which must turn the equality red.
"""

from __future__ import annotations

import inspect
import sys
import textwrap
from pathlib import Path
from types import SimpleNamespace

import numpy as np
import pandas as pd
import pytest
from scipy.stats.mstats import plotting_positions

from multidriver_swg import pairs
from multidriver_swg.combined_event_identification.independence import Event
from multidriver_swg.event_frequency_assessment import empirical, intervals, labelling, pre_refactor
from multidriver_swg.event_frequency_assessment.generated import ORIGIN, GeneratedEvent
from multidriver_swg.run_configuration.seed_propagation import SeedKeyring, seed_keyring
from tests.correspondence import pair_scan

pytestmark = pytest.mark.state_check

HOUR = pd.Timedelta(hours=1)
ALPHA = 0.44
BETA = 0.44
N_YEARS = 2
TARGETS = (2.0, 10.0)
RAIN_WINDOWS_MIN = (60, 120)
INTERVAL_ALPHA = 0.1
EXTRACTIONS = Path(__file__).resolve().parent / "extractions" / "flood-frequency-toolkit" / "__utils"
LEGACY_RANGES = (
    "1412-1512",
    "1513-1525",
    "1916-1939",
    "2574-2592",
    "1940-1998",
    "2023-2126",
    "2340-2387",
    "2432-2496",
)
PAIR_ASSIGNMENT = "event-frequency-assessment.univariate-assignment"
PAIR_TARGET = "event-frequency-assessment.univariate-target-interval"
RULINGS = {"__utils.py:2023-2126": {2034: "LICENSED"}}


class _DesignYears:
    def __init__(self, targets: tuple[float, ...]) -> None:
        self.year = SimpleNamespace(values=np.asarray(targets, dtype=float))

    def chunk(self, *_args: object, **_kwargs: object) -> _DesignYears:
        return self


class _FakeXray:
    def __init__(self, targets: tuple[float, ...]) -> None:
        self.targets = targets

    def open_dataset(self, *_args: object, **_kwargs: object) -> _DesignYears:
        return _DesignYears(self.targets)


def legacy_namespace(
    *,
    rain_windows_min: tuple[int, ...] = RAIN_WINDOWS_MIN,
    n_years: int = N_YEARS,
    alpha: float = ALPHA,
    beta: float = BETA,
    assign_dup_vals_max_return: bool = False,
    interval_alpha: float = INTERVAL_ALPHA,
    targets: tuple[float, ...] = TARGETS,
) -> dict[str, object]:
    """The eight extracted legacy units in one namespace, with the legacy module settings bound."""
    namespace: dict[str, object] = {
        "__name__": "legacy_extraction",
        "np": np,
        "pd": pd,
        "sys": sys,
        "plotting_positions": plotting_positions,
        "RAIN_WINDOWS_MIN": list(rain_windows_min),
        "N_YEARS_SYNTHESIZED": n_years,
        "ALPHA": alpha,
        "BETA": beta,
        "ASSIGN_DUP_VALS_MAX_RETURN": assign_dup_vals_max_return,
        "FLD_RTRN_PD_ALPHA": interval_alpha,
        "xr": _FakeXray(targets),
        "F_TRITON_OUTPUTS_DSGN": "design-storms",
    }
    for legacy_range in LEGACY_RANGES:
        path = EXTRACTIONS / f"{legacy_range}.txt"
        exec(compile(textwrap.dedent(path.read_text(encoding="utf-8")), str(path), "exec"), namespace)  # noqa: S102
    return namespace


def _series(values: list[float], step: pd.Timedelta = HOUR) -> pd.Series:
    stamps = pd.DatetimeIndex([ORIGIN + step * position for position in range(len(values))])
    return pd.Series(values, index=stamps)


def _event(
    event_type: str,
    year: int,
    event_id: int,
    rainfall: list[float],
    waterlevel: list[float],
    step: pd.Timedelta = HOUR,
) -> GeneratedEvent:
    rain_series = _series(rainfall, step)
    water_series = _series(waterlevel, step)
    first = rain_series.index[0]
    last = first if len(rainfall) == 1 else rain_series.index[-1] + step
    return GeneratedEvent(
        identity=f"{event_type}_{year}_{event_id}",
        event_type=event_type,
        year=year,
        series={"rainfall": rain_series, "boundary": water_series},
        span=Event(start=first, end=last),
        step=None if len(rainfall) == 1 else step,
    )


def events_fixture() -> tuple[GeneratedEvent, ...]:
    """Three events across two synthetic years, with distinguishable rain and water-level series."""
    return (
        _event("rain", 0, 0, [1.0, 2.0, 4.0, 3.0], [2.0, 3.0, 5.0, 4.0]),
        _event("rain", 0, 1, [2.0, 1.0, 3.0, 5.0], [1.0, 4.0, 3.0, 2.0]),
        _event("rain", 1, 0, [5.0, 1.0, 2.0, 2.0], [6.0, 2.0, 1.0, 3.0]),
    )


def year_zero_events() -> tuple[GeneratedEvent, ...]:
    """Two events in synthetic year 0 only, for the empty-replicate case of two synthetic years."""
    return (
        _event("rain", 0, 0, [1.0, 2.0, 3.0, 4.0], [2.0, 3.0, 4.0, 5.0]),
        _event("rain", 0, 1, [2.0, 1.0, 4.0, 3.0], [1.0, 2.0, 3.0, 4.0]),
    )


def _keyring(outer_seed: int = 7) -> SeedKeyring:
    return SeedKeyring(outer_seed, (0, 0), ())


def _assert_table_equal(left: pd.DataFrame, right: pd.DataFrame) -> None:
    """Compare two legacy tables on index labels, columns and exact values, ignoring CSV-derived dtypes."""
    left_sorted = left.sort_index().reset_index(drop=True)
    right_sorted = right.sort_index().reset_index(drop=True)
    assert list(left_sorted.columns) == list(right_sorted.columns)
    assert list(left.index.names) == list(right.index.names)
    assert left.index.astype(object).equals(right.index.astype(object))
    pd.testing.assert_frame_equal(left_sorted, right_sorted, check_dtype=False)


def _parameter_signature(function: object) -> list[tuple[str, inspect._ParameterKind, object]]:
    return [
        (parameter.name, parameter.kind, parameter.default)
        for parameter in inspect.signature(function).parameters.values()
    ]


def test_the_registry_holds_both_pairs_and_both_sides_share_one_signature() -> None:
    """Both univariate pairs are registered with both sides, signatures equal, and count matches the scan."""
    package_dir = Path(pairs.__file__).resolve().parent
    scan = pair_scan.scan_pairs(package_dir)
    for module in pair_scan.scanned_modules(scan, package_dir):
        __import__(module)
    registered = pairs.registered_pairs()
    assert scan.findings == []
    assert pair_scan.registry_mismatch(scan, registered, pairs.EXPECTED_PAIR_COUNT) == []
    assert registered[PAIR_ASSIGNMENT][pairs.CURRENT] is labelling.univariate_labels
    assert registered[PAIR_ASSIGNMENT][pairs.PRE_REFACTOR] is pre_refactor.empirical_univariate_labels
    assert registered[PAIR_TARGET][pairs.CURRENT] is intervals.target_return_period_interval
    assert registered[PAIR_TARGET][pairs.PRE_REFACTOR] is pre_refactor.empirical_target_interval
    assert _parameter_signature(labelling.univariate_labels) == _parameter_signature(
        pre_refactor.empirical_univariate_labels
    )
    assert _parameter_signature(intervals.target_return_period_interval) == _parameter_signature(
        pre_refactor.empirical_target_interval
    )


@pytest.mark.equivalence(unit="__utils.py:1412-1512", system="event-frequency-assessment")
def test_vendored_calculate_positions_equals_the_extracted_unit() -> None:
    """__utils.py:1412-1512: the vendored plotting positions equal the extracted legacy function exactly."""
    namespace = legacy_namespace()
    legacy_calculate = namespace["calculate_positions"]
    data = np.array([3.0, 1.0, 5.0, 2.0, 4.0])
    assert np.array_equal(
        empirical.calculate_positions(data, ALPHA, BETA),
        legacy_calculate(data, ALPHA, BETA),
    )
    with_missing = np.array([3.0, np.nan, 5.0, 2.0])
    assert np.array_equal(
        empirical.calculate_positions(with_missing, ALPHA, BETA, fillna_val=0.0),
        legacy_calculate(with_missing, ALPHA, BETA, fillna_val=0.0),
    )


@pytest.mark.equivalence(unit="__utils.py:1513-1525", system="event-frequency-assessment")
def test_return_period_conversion_equals_the_extracted_unit() -> None:
    """__utils.py:1513-1525: the exceedance conversion equals the extracted legacy function exactly."""
    namespace = legacy_namespace()
    positions = np.array([0.0, 0.5, 1.0, 0.2, 0.9])
    ours = pre_refactor.calculate_return_period(positions, 10, 5)
    expected = namespace["calculate_return_period"](positions.copy(), 10, 5)
    assert np.array_equal(ours, expected)


@pytest.mark.equivalence(unit="__utils.py:2574-2592", system="event-frequency-assessment")
def test_compute_return_periods_equals_the_extracted_unit_with_ties_and_original_index() -> None:
    """__utils.py:2574-2592: assignment equals the extracted unit, preserving the original index through sorting."""
    namespace = legacy_namespace()
    series = pd.Series([5.0, 2.0, 5.0, 1.0, 3.0], index=["e3", "e1", "e2", "e4", "e5"], name="stat")
    ours = pre_refactor.compute_return_periods(series.copy(), N_YEARS, ALPHA, BETA, "max_waterlevel_m")
    expected = namespace["compute_return_periods"](series.copy(), N_YEARS, ALPHA, BETA, "max_waterlevel_m")
    pd.testing.assert_frame_equal(ours, expected)


@pytest.mark.equivalence(unit="__utils.py:1916-1939", system="event-frequency-assessment")
def test_series_wrapper_equals_the_extracted_unit_for_both_tie_switches() -> None:
    """__utils.py:1916-1939: the series wrapper equals the extracted unit on ties under both duplicate switches."""
    index = pd.MultiIndex.from_tuples(
        [("rain", 0, 0), ("rain", 0, 1), ("rain", 1, 0), ("rain", 1, 1)],
        names=["event_type", "year", "event_id"],
    )
    series = pd.Series([4.0, 2.0, 4.0, 7.0], index=index, name="max_1hr_0min_mm")
    for assign_dup in (False, True):
        namespace = legacy_namespace(assign_dup_vals_max_return=assign_dup)
        ours = pre_refactor.compute_return_periods_for_series(
            series.copy(),
            N_YEARS,
            alpha=ALPHA,
            beta=BETA,
            assign_dup_vals_max_return=assign_dup,
        )
        expected = namespace["compute_return_periods_for_series"](series.copy(), N_YEARS)
        pd.testing.assert_frame_equal(ours, expected)


@pytest.mark.equivalence(unit="__utils.py:1940-1998", system="event-frequency-assessment")
def test_univariate_assignment_equals_the_extracted_unit() -> None:
    """__utils.py:1940-1998: the univariate assignment equals the extracted unit on the legacy event grid."""
    namespace = legacy_namespace()
    dataset = pre_refactor._legacy_dataset(events_fixture())
    ours_wlevel, ours_rain = pre_refactor.compute_univariate_event_return_periods(
        dataset,
        n_years=N_YEARS,
        rain_windows_min=RAIN_WINDOWS_MIN,
        alpha=ALPHA,
        beta=BETA,
        assign_dup_vals_max_return=False,
    )
    expected_wlevel, expected_rain = namespace["compute_univariate_event_return_periods"](dataset)
    pd.testing.assert_frame_equal(ours_wlevel, expected_wlevel)
    pd.testing.assert_frame_equal(ours_rain, expected_rain)


def test_the_assignment_pair_labels_equal_the_extracted_legacy_assignment() -> None:
    """__utils.py:1940-1998 through the pair: pre-refactor rows carry the legacy periods and row class."""
    namespace = legacy_namespace()
    events = events_fixture()
    dataset = pre_refactor._legacy_dataset(events)
    df_wlevel, df_rain = namespace["compute_univariate_event_return_periods"](dataset)
    result = pre_refactor.empirical_univariate_labels(
        None,
        None,
        None,
        generated=events,
        n_synthetic_years=N_YEARS,
        rain_durations=("1h", "2h"),
        alpha=ALPHA,
        beta=BETA,
        assign_dup_vals_max_return=False,
    )
    rows = result.rows.set_index(["event", "statistic", "duration"])
    assert len(rows) == len(events) * (len(RAIN_WINDOWS_MIN) + 1)
    for event in events:
        expected_index = (event.event_type, event.year, int(event.identity.rsplit("_", 1)[1]))
        for minutes, duration in zip(RAIN_WINDOWS_MIN, ("1h", "2h"), strict=True):
            varname = pre_refactor._rain_window_varname(minutes)
            row = rows.loc[(event.identity, "rain_depth", duration)]
            assert row["return_period"] == df_rain.loc[expected_index, f"{varname}_return_pd_yrs"]
            assert row["method"] == "empirical"
            assert row["n_synthetic_years"] == N_YEARS
            assert pd.isna(row["fit_id"]) and pd.isna(row["selection_id"])
            assert pd.isna(row["interval_lower"]) and pd.isna(row["interval_upper"])
            assert pd.isna(row["n_record_years"]) and pd.isna(row["exceedance_rate"])
        surge = rows.loc[(event.identity, "surge_peak", "step")]
        assert surge["return_period"] == df_wlevel.loc[expected_index, "max_waterlevel_m_return_pd_yrs"]
        assert surge["method"] == "empirical" and surge["n_synthetic_years"] == N_YEARS


@pytest.mark.equivalence(unit="__utils.py:2340-2387", system="event-frequency-assessment")
def test_return_vars_associated_with_event_stat_equals_the_extracted_unit() -> None:
    """__utils.py:2340-2387: the associated-value lookup equals the extracted unit for rain and water level."""
    namespace = legacy_namespace()
    index = pd.MultiIndex.from_tuples([("rain", 1, 2), ("surge", 1, 2)], names=["event_type", "year", "event_id"])
    stats_table = pd.DataFrame(
        {
            "max_waterlevel_m": [4.0, 9.0],
            "max_waterlevel_m_emp_cdf": [0.3, 0.7],
            "max_waterlevel_m_return_pd_yrs": [3.0, 7.0],
            "max_5min_mm": [1.5, 2.5],
            "max_5min_mm_emp_cdf": [0.4, 0.6],
            "max_5min_mm_return_pd_yrs": [2.0, 5.0],
        },
        index=index,
    )
    row = pd.Series({"event_type": "rain", "year": "1", "event_id": "2", "event_stat": "5min"})
    ours = pre_refactor.return_vars_associated_with_event_stat(row.copy(), stats_table)
    expected = namespace["return_vars_associated_with_event_stat"](row.copy(), stats_table)
    pd.testing.assert_series_equal(ours, expected)
    water_row = pd.Series({"event_type": "surge", "year": "1", "event_id": "2", "event_stat": "max_waterlevel_m"})
    pd.testing.assert_series_equal(
        pre_refactor.return_vars_associated_with_event_stat(water_row.copy(), stats_table),
        namespace["return_vars_associated_with_event_stat"](water_row.copy(), stats_table),
    )


def _legacy_bootstrap(
    tmp_path: Path,
    events: tuple[GeneratedEvent, ...],
    seeds: list[int],
    *,
    n_years: int = N_YEARS,
    rain_windows_min: tuple[int, ...] = RAIN_WINDOWS_MIN,
    interval_alpha: float = INTERVAL_ALPHA,
    targets: tuple[float, ...] = TARGETS,
) -> tuple[dict[str, object], pd.DataFrame, pd.DataFrame, list[pd.DataFrame], pd.DataFrame, pd.DataFrame]:
    namespace = legacy_namespace(
        rain_windows_min=rain_windows_min,
        n_years=n_years,
        interval_alpha=interval_alpha,
        targets=targets,
    )
    dataset = pre_refactor._legacy_dataset(events)
    df_wlevel_og, df_rain_og = namespace["compute_univariate_event_return_periods"](dataset)
    frames: list[pd.DataFrame] = []
    paths: list[str] = []
    state = np.random.get_state()
    try:
        for bs_id, seed in enumerate(seeds):
            np.random.seed(seed)
            frame = namespace["bs_samp_of_univar_event_return_period"](bs_id, dataset, df_wlevel_og, df_rain_og)
            frames.append(frame)
            path = tmp_path / f"univar_rtrn_bs_{bs_id}.csv"
            frame.to_csv(path)
            paths.append(str(path))
    finally:
        np.random.set_state(state)
    df_event_all_stats = pd.concat([df_wlevel_og, df_rain_og], axis=1)
    cis, unique = namespace["analyze_bootstrapped_samples"](
        paths,
        "event_type.year.event_id",
        ["bs_id", "formulation", "event_stat", "return_period_yrs"],
        df_event_all_stats,
    )
    return namespace, df_wlevel_og, df_rain_og, frames, cis, unique


@pytest.mark.equivalence(unit="__utils.py:2432-2496", system="event-frequency-assessment")
def test_analyze_bootstrapped_samples_equals_the_extracted_unit(tmp_path: Path) -> None:
    """__utils.py:2432-2496: interval aggregation and picked-event table equal the extracted unit on fixed samples."""
    events = events_fixture()
    seeds = [_keyring().object_seed(f"{PAIR_TARGET}:{bs_id}") for bs_id in range(3)]
    _, df_wlevel_og, df_rain_og, frames, legacy_cis, legacy_unique = _legacy_bootstrap(tmp_path, events, seeds)
    df_event_all_stats = pd.concat([df_wlevel_og, df_rain_og], axis=1)
    ours_cis, ours_unique = pre_refactor.analyze_bootstrapped_samples(
        frames,
        "event_type.year.event_id",
        ["bs_id", "formulation", "event_stat", "return_period_yrs"],
        df_event_all_stats,
        interval_alpha=INTERVAL_ALPHA,
    )
    _assert_table_equal(ours_cis, legacy_cis)
    _assert_table_equal(ours_unique, legacy_unique)


def _expected_from_legacy(
    legacy_cis: pd.DataFrame,
    legacy_unique: pd.DataFrame,
) -> tuple[list[dict[str, object]], list[dict[str, object]]]:
    display = {
        "max_waterlevel_m": ("surge_peak", "step"),
        "max_1hr_0min_mm": ("rain_depth", "1h"),
        "max_2hr_0min_mm": ("rain_depth", "2h"),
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
    return quantiles, picked


@pytest.mark.equivalence(unit="__utils.py:2023-2126", system="event-frequency-assessment")
def test_bootstrap_matches_extracted_legacy_text_under_seeded_global_state(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """__utils.py:2023-2126: the pre-refactor interval equals the extracted bootstrap under the same keyed seed."""
    events = events_fixture()
    run_seed = 17
    rule_name = "event_frequency_labelling"
    oracle_keyring = seed_keyring(run_seed, rule_name, {})
    seeds = [oracle_keyring.object_seed(f"{PAIR_TARGET}:{bs_id}") for bs_id in range(3)]
    _, _, _, _, legacy_cis, legacy_unique = _legacy_bootstrap(tmp_path, events, seeds)
    expected_quantiles, expected_picked = _expected_from_legacy(legacy_cis, legacy_unique)

    state_before = np.random.get_state()
    result = pre_refactor.empirical_target_interval(
        None,
        TARGETS,
        generated=events,
        n_synthetic_years=N_YEARS,
        rain_durations=("1h", "2h"),
        alpha=ALPHA,
        beta=BETA,
        assign_dup_vals_max_return=False,
        interval_alpha=INTERVAL_ALPHA,
        bootstrap_samples=3,
        keyring=seed_keyring(run_seed, rule_name, {}),
    )
    state_after = np.random.get_state()
    assert state_before[0] == state_after[0]
    assert np.array_equal(state_before[1], state_after[1])
    assert state_before[2:] == state_after[2:]
    assert result["status"] == "available" and result["empty_replicates"] == 0
    assert result["quantiles"] == expected_quantiles
    assert result["picked_events"] == expected_picked

    monkeypatch.setattr(pre_refactor, "_random_state", lambda seed: np.random.default_rng(seed))
    control = pre_refactor.empirical_target_interval(
        None,
        TARGETS,
        generated=events,
        n_synthetic_years=N_YEARS,
        rain_durations=("1h", "2h"),
        alpha=ALPHA,
        beta=BETA,
        assign_dup_vals_max_return=False,
        interval_alpha=INTERVAL_ALPHA,
        bootstrap_samples=3,
        keyring=seed_keyring(run_seed, rule_name, {}),
    )
    assert control["picked_events"] != expected_picked or control["quantiles"] != expected_quantiles


def _keyring_for_draws(wanted: list[list[int]], *, size: int = 2) -> tuple[SeedKeyring, int]:
    """A keyring and its outer seed whose replicate seeds make the `wanted` draws from `np.arange(size)`."""
    for outer in range(10000):
        keyring = SeedKeyring(outer, (0, 0), ())
        draws = []
        for bs_id in range(len(wanted)):
            seed = keyring.object_seed(f"{PAIR_TARGET}:{bs_id}")
            draws.append(np.random.RandomState(seed).choice(np.arange(size), size=size, replace=True).tolist())
        if draws == wanted:
            return SeedKeyring(outer, (0, 0), ()), outer
    raise AssertionError(f"no seed keyed the requested draws {wanted!r}")


def test_an_empty_replicate_is_counted_and_the_other_replicates_equal_the_legacy_text(tmp_path: Path) -> None:
    """A draw [1, 1] of events only in year 0 gives no rows, is counted, and the other replicate is legacy's."""
    events = year_zero_events()
    keyring, outer = _keyring_for_draws([[1, 1], [0, 0]])
    result = pre_refactor.empirical_target_interval(
        None,
        (2.0,),
        generated=events,
        n_synthetic_years=2,
        rain_durations=("1h",),
        alpha=ALPHA,
        beta=BETA,
        assign_dup_vals_max_return=False,
        interval_alpha=INTERVAL_ALPHA,
        bootstrap_samples=2,
        keyring=keyring,
    )
    assert result["replicates"] == 2
    assert result["empty_replicates"] == 1
    assert result["status"] == "available"
    oracle_keyring = SeedKeyring(outer, (0, 0), ())
    seed_one = oracle_keyring.object_seed(f"{PAIR_TARGET}:1")
    namespace = legacy_namespace(rain_windows_min=(60,), n_years=2, targets=(2.0,))
    dataset = pre_refactor._legacy_dataset(events)
    df_wlevel_og, df_rain_og = namespace["compute_univariate_event_return_periods"](dataset)
    state = np.random.get_state()
    try:
        np.random.seed(seed_one)
        frame = namespace["bs_samp_of_univar_event_return_period"](1, dataset, df_wlevel_og, df_rain_og)
    finally:
        np.random.set_state(state)
    path = tmp_path / "univar_rtrn_bs_1.csv"
    frame.to_csv(path)
    df_all = pd.concat([df_wlevel_og, df_rain_og], axis=1)
    legacy_cis, legacy_unique = namespace["analyze_bootstrapped_samples"](
        [str(path)],
        "event_type.year.event_id",
        ["bs_id", "formulation", "event_stat", "return_period_yrs"],
        df_all,
    )
    assert result["quantiles"] and result["picked_events"]
    display = {
        "max_waterlevel_m": ("surge_peak", "step"),
        "max_1hr_0min_mm": ("rain_depth", "1h"),
    }
    cis = legacy_cis.reset_index()
    expected_quantiles: dict[tuple[str, float], dict[float, float]] = {}
    for _, row in cis.iterrows():
        key = (str(row["event_stat"]), float(row["return_period_yrs"]))
        expected_quantiles.setdefault(key, {})[float(row["quantile"])] = float(row["empirical_univar_return_pd_yrs_og"])
    assert len(result["quantiles"]) == len(expected_quantiles)
    for entry in result["quantiles"]:
        matching = next(
            (key for key in expected_quantiles if display[key[0]] == (entry["statistic"], entry["duration"])), None
        )
        assert matching is not None
        values = expected_quantiles[matching]
        assert entry["lower"] == values[INTERVAL_ALPHA / 2]
        assert entry["median"] == values[0.5]
        assert entry["upper"] == values[1 - INTERVAL_ALPHA / 2]
    expected_unique = legacy_unique.reset_index()
    assert len(result["picked_events"]) == len(expected_unique)
    for _, row in expected_unique.iterrows():
        statistic, duration = display[str(row["event_stat"])]
        match = [
            entry
            for entry in result["picked_events"]
            if entry["statistic"] == statistic and entry["duration"] == duration
        ]
        assert match and match[0]["statistic_value"] == row["q1"]


def test_an_all_empty_bootstrap_is_unavailable_with_its_reason() -> None:
    """When every replicate draws no event year the entry is unavailable with the stated reason."""
    events = year_zero_events()
    keyring, _ = _keyring_for_draws([[1, 1]])
    result = pre_refactor.empirical_target_interval(
        None,
        (2.0,),
        generated=events,
        n_synthetic_years=2,
        rain_durations=("1h",),
        alpha=ALPHA,
        beta=BETA,
        assign_dup_vals_max_return=False,
        interval_alpha=INTERVAL_ALPHA,
        bootstrap_samples=1,
        keyring=keyring,
    )
    assert result["status"] == "unavailable"
    assert result["reason"] == "no replicate drew an event year"
    assert result["empty_replicates"] == 1
    assert result["quantiles"] == [] and result["picked_events"] == []


def test_an_active_run_with_no_generated_event_has_an_unavailable_empirical_entry() -> None:
    """With no generated event the empirical side is unavailable with the stated reason."""
    result = pre_refactor.empirical_target_interval(
        None,
        (2.0,),
        generated=(),
        n_synthetic_years=2,
        rain_durations=("1h",),
        alpha=ALPHA,
        beta=BETA,
        assign_dup_vals_max_return=False,
        interval_alpha=INTERVAL_ALPHA,
        bootstrap_samples=3,
        keyring=_keyring(),
    )
    assert result["status"] == "unavailable"
    assert result["reason"] == "no generated event"
    assert result["quantiles"] == [] and result["picked_events"] == []
