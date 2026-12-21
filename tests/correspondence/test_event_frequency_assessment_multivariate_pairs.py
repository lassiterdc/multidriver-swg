"""Correspondence tests of the two multivariate event-frequency-assessment pre-refactor pairs and their legacy units.

The oracle of both pairs is the stored extraction of each modern-port unit under
`tests/correspondence/extractions/flood-frequency-toolkit/event_statistics/`, executed with the names its module read
(the duplicate-value switch, the year aliases, the return-period conversion) bound in the test namespace. The bootstrap
oracle seeds numpy's global state with each `bs_id`'s `object_seed` integer and restores it at the end, and the negative
control substitutes `default_rng` for the keyed `RandomState`, which must turn the equality red. The two legacy units
`__utils.py:2127-2211` and `:2212-2339` are asserted by the `NameError` they raise for the unbound `n_years`.
"""

from __future__ import annotations

import inspect
import sys
import textwrap
from itertools import combinations
from pathlib import Path
from typing import cast

import numpy as np
import pandas as pd
import pytest

from multidriver_swg import pairs
from multidriver_swg.combined_event_identification.independence import Event
from multidriver_swg.event_frequency_assessment import multivariate, pre_refactor, pre_refactor_multivariate
from multidriver_swg.event_frequency_assessment.generated import ORIGIN, GeneratedEvent
from multidriver_swg.run_configuration.seed_propagation import SeedKeyring, seed_keyring
from tests.correspondence import pair_scan

pytestmark = pytest.mark.state_check

HOUR = pd.Timedelta(hours=1)
ALPHA = 0.44
BETA = 0.44
N_YEARS = 3
TARGETS = (2.0, 6.0)
RAIN_DURATIONS = ("1h", "2h")
INTERVAL_ALPHA = 0.2
RUN_SEED = 23
RULE_NAME = "event_frequency_labelling"
BOOTSTRAP_SAMPLES = 5
UTILS = Path(__file__).resolve().parent / "extractions" / "flood-frequency-toolkit" / "__utils"
MODERN = Path(__file__).resolve().parent / "extractions" / "flood-frequency-toolkit" / "event_statistics"
MODERN_RANGES = ("64-83", "233-317", "436-541", "684-821", "822-921", "922-961")
# Two stored modern units cannot complete on the installed pandas, so the oracle is the stored text with exactly these
# repairs, each asserted to match once. 684-821: the original-period lookup returns a Series where the text then reads
# `.columns`, and a year drawn twice returns a DataFrame where the text then reads `.to_frame()`. 922-961: the event
# identity splits out of a CSV-style string as text, where the text then indexes integer index levels with it.
ORACLE_REPAIRS = {
    "684-821": (
        (
            "s_row = df_stat.loc[pd.IndexSlice[idx_rtrn]].copy().drop_duplicates()  # type: ignore[index]",
            "s_row = df_stat.loc[pd.IndexSlice[idx_rtrn]].copy().drop_duplicates()\n"
            "                if isinstance(s_row, pd.DataFrame):\n"
            "                    s_row = s_row.iloc[0].copy()",
        ),
        (
            ").copy()\n                df_og.columns = [",
            ").copy()\n                if isinstance(df_og, pd.Series):\n                    df_og = df_og.to_frame().T\n"
            "                df_og.columns = [",
        ),
    ),
    "922-961": (
        (
            "idx_vals = tuple(s_row[n] for n in idx_names)",
            "idx_vals = tuple(\n"
            "            int(s_row[n]) if pd.api.types.is_integer_dtype(df_event_stats.index.levels[i].dtype) else s_row[n]\n"
            "            for i, n in enumerate(idx_names)\n"
            "        )",
        ),
    ),
}
LEGACY_RANGES = ("1513-1525", "1904-1915", "2127-2211", "2212-2339", "2520-2573")
PAIR_ASSIGNMENT = "event-frequency-assessment.multivariate-assignment"
PAIR_TARGET = "event-frequency-assessment.multivariate-target-interval"
EVENT_INDEX = ["event_type", "year", "event_id"]
EVENT_COLUMN = "event_type.year.event_id"
BOOTSTRAP_INDEX = ["bs_id", "formulation", "event_stat", "return_period_yrs"]
SUBSETS = ("1hr,2hr", "1hr,w", "2hr,w", "1hr,2hr,w")


class ComputationError(RuntimeError):
    """The error class the extracted modern units raise, bound in their namespace."""


def _exec_ranges(namespace: dict[str, object], directory: Path, ranges: tuple[str, ...]) -> None:
    for extracted in ranges:
        path = directory / f"{extracted}.txt"
        exec(compile(textwrap.dedent(path.read_text(encoding="utf-8")), str(path), "exec"), namespace)  # noqa: S102


def modern_namespace(*, assign_dup_vals_max_return: bool = False, repaired: bool = True) -> dict[str, object]:
    """The six extracted modern-port units in one namespace, with the module-level names they read bound.

    With `repaired` the two units that cannot complete carry `ORACLE_REPAIRS`; without it they are the stored text.
    """
    namespace: dict[str, object] = {
        "__name__": "modern_extraction",
        "np": np,
        "pd": pd,
        "sys": sys,
        "cast": cast,
        "combinations": combinations,
        "ComputationError": ComputationError,
        "ASSIGN_DUP_VALS_MAX_RETURN": assign_dup_vals_max_return,
        "WEATHER_EVENT_INDEX_YEAR_ALIASES": frozenset({"year", "yr", "y"}),
    }
    _exec_ranges(namespace, UTILS, ("1513-1525",))  # calculate_return_period, the one name the modern units import
    for extracted in MODERN_RANGES:
        path = MODERN / f"{extracted}.txt"
        source = textwrap.dedent(path.read_text(encoding="utf-8"))
        if repaired:
            for old, new in ORACLE_REPAIRS.get(extracted, ()):
                assert source.count(old) == 1, f"the stored text of {extracted} no longer holds {old!r} once"
                source = source.replace(old, new)
        exec(compile(source, str(path), "exec"), namespace)  # noqa: S102
    return namespace


def legacy_namespace() -> dict[str, object]:
    """The legacy multivariate units with the legacy module settings bound; `n_years` stays unbound."""
    namespace: dict[str, object] = {
        "__name__": "legacy_extraction",
        "np": np,
        "pd": pd,
        "sys": sys,
        "N_YEARS_SYNTHESIZED": N_YEARS,
    }
    _exec_ranges(namespace, UTILS, LEGACY_RANGES)
    return namespace


def _series(values: list[float]) -> pd.Series:
    stamps = pd.DatetimeIndex([ORIGIN + HOUR * position for position in range(len(values))])
    return pd.Series(values, index=stamps)


def _event(year: int, event_id: int, rainfall: list[float], waterlevel: list[float]) -> GeneratedEvent:
    rain_series = _series(rainfall)
    first = rain_series.index[0]
    return GeneratedEvent(
        identity=f"rain_{year}_{event_id}",
        event_type="rain",
        year=year,
        series={"rainfall": rain_series, "boundary": _series(waterlevel)},
        span=Event(start=first, end=rain_series.index[-1] + HOUR),
        step=HOUR,
    )


def events_fixture() -> tuple[GeneratedEvent, ...]:
    """Seven events across three synthetic years; two events tie on every statistic."""
    return (
        _event(0, 0, [1.0, 2.0, 4.0, 3.0], [2.0, 3.0, 5.0, 4.0]),
        _event(0, 1, [2.0, 1.0, 3.0, 5.0], [1.0, 4.0, 3.0, 2.0]),
        _event(1, 0, [5.0, 1.0, 2.0, 2.0], [6.0, 2.0, 1.0, 3.0]),
        _event(1, 1, [3.0, 3.0, 1.0, 1.0], [2.0, 2.0, 7.0, 1.0]),
        _event(1, 2, [1.0, 2.0, 4.0, 3.0], [2.0, 3.0, 5.0, 4.0]),
        _event(2, 0, [2.0, 6.0, 1.0, 1.0], [4.0, 1.0, 1.0, 8.0]),
        _event(2, 1, [4.0, 4.0, 4.0, 4.0], [3.0, 3.0, 3.0, 3.0]),
    )


def year_zero_events() -> tuple[GeneratedEvent, ...]:
    """Three events in synthetic year 0 only, for the empty-replicate case of two synthetic years."""
    return (
        _event(0, 0, [1.0, 2.0, 3.0, 4.0], [2.0, 3.0, 4.0, 5.0]),
        _event(0, 1, [2.0, 1.0, 4.0, 3.0], [1.0, 2.0, 3.0, 4.0]),
        _event(0, 2, [3.0, 1.0, 2.0, 5.0], [4.0, 1.0, 5.0, 2.0]),
    )


def _keyring(outer_seed: int = RUN_SEED) -> SeedKeyring:
    return seed_keyring(outer_seed, RULE_NAME, {})


def _univariate_tables(
    events: tuple[GeneratedEvent, ...], n_years: int, *, assign_dup_vals_max_return: bool = False
) -> tuple[pd.DataFrame, pd.DataFrame]:
    return pre_refactor.compute_univariate_event_return_periods(
        pre_refactor._legacy_dataset(events),
        n_years=n_years,
        rain_windows_min=[60, 120],
        alpha=ALPHA,
        beta=BETA,
        assign_dup_vals_max_return=assign_dup_vals_max_return,
    )


def _parameter_signature(function: object) -> list[tuple[str, inspect._ParameterKind, object]]:
    return [
        (parameter.name, parameter.kind, parameter.default)
        for parameter in inspect.signature(function).parameters.values()  # type: ignore[arg-type]
    ]


def _assert_table_equal(left: pd.DataFrame, right: pd.DataFrame) -> None:
    """Compare two legacy tables on index labels, columns and exact values, ignoring CSV-derived dtypes."""
    left_sorted = left.sort_index().reset_index(drop=True)
    right_sorted = right.sort_index().reset_index(drop=True)
    assert list(left_sorted.columns) == list(right_sorted.columns)
    assert list(left.index.names) == list(right.index.names)
    assert left.sort_index().index.astype(object).equals(right.sort_index().index.astype(object))
    pd.testing.assert_frame_equal(left_sorted, right_sorted, check_dtype=False)


def test_the_registry_holds_both_pairs_and_both_sides_share_one_signature() -> None:
    """Both multivariate pairs are registered with both sides, signatures equal, and the count matches the scan."""
    package_dir = Path(pairs.__file__).resolve().parent
    scan = pair_scan.scan_pairs(package_dir)
    for module in pair_scan.scanned_modules(scan, package_dir):
        __import__(module)
    registered = pairs.registered_pairs()
    assert scan.findings == []
    assert len(registered) == pairs.EXPECTED_PAIR_COUNT
    assert pair_scan.registry_mismatch(scan, registered, pairs.EXPECTED_PAIR_COUNT) == []
    assert registered[PAIR_ASSIGNMENT][pairs.CURRENT] is multivariate.multivariate_labels
    assert registered[PAIR_ASSIGNMENT][pairs.PRE_REFACTOR] is pre_refactor_multivariate.empirical_multivariate_labels
    assert registered[PAIR_TARGET][pairs.CURRENT] is multivariate.target_interval
    assert (
        registered[PAIR_TARGET][pairs.PRE_REFACTOR] is pre_refactor_multivariate.empirical_multivariate_target_interval
    )
    assert _parameter_signature(multivariate.multivariate_labels) == _parameter_signature(
        pre_refactor_multivariate.empirical_multivariate_labels
    )
    assert _parameter_signature(multivariate.target_interval) == _parameter_signature(
        pre_refactor_multivariate.empirical_multivariate_target_interval
    )


def test_shorten_rain_stat_name_equals_the_extracted_unit() -> None:
    """event_statistics.py:64-83: the compact rainfall label equals the extracted unit for hour and minute windows."""
    legacy_shorten = modern_namespace()["_shorten_rain_stat_name"]
    for varname in ("max_24hr_0min_mm", "max_0hr_5min_mm", "max_1hr_0min_mm", "max_0hr_30min_mm"):
        assert pre_refactor_multivariate._shorten_rain_stat_name(varname) == legacy_shorten(varname)


@pytest.mark.parametrize("assign_dup", [False, True])
def test_empirical_multivariate_return_periods_equals_the_extracted_unit(assign_dup: bool) -> None:
    """event_statistics.py:233-317: AND/OR cdfs and periods equal the extracted unit exactly, with ties."""
    namespace = modern_namespace(assign_dup_vals_max_return=assign_dup)
    index = pd.MultiIndex.from_tuples(
        [("rain", 0, 0), ("rain", 0, 1), ("rain", 1, 0), ("rain", 1, 1), ("rain", 2, 0)], names=EVENT_INDEX
    )
    samples = pd.DataFrame(
        {"max_waterlevel_m": [2.0, 5.0, 5.0, 1.0, 7.0], "max_1hr_0min_mm": [3.0, 1.0, 1.0, 4.0, 2.0]}, index=index
    )
    expected = namespace["empirical_multivariate_return_periods"](samples.copy(), N_YEARS, ALPHA, BETA)
    ours = pre_refactor_multivariate.empirical_multivariate_return_periods(
        samples.copy(), N_YEARS, ALPHA, BETA, assign_dup
    )
    pd.testing.assert_frame_equal(ours, expected)


@pytest.mark.parametrize("assign_dup", [False, True])
def test_the_combination_function_equals_the_extracted_unit(assign_dup: bool) -> None:
    """event_statistics.py:436-541: every bi- and tri-variate combination equals the extracted unit, labels included."""
    namespace = modern_namespace(assign_dup_vals_max_return=assign_dup)
    df_wlevel, df_rain = _univariate_tables(events_fixture(), N_YEARS, assign_dup_vals_max_return=assign_dup)
    expected = namespace["compute_all_multivariate_return_period_combinations"](
        df_rain, df_wlevel, N_YEARS, ALPHA, BETA
    )
    ours = pre_refactor_multivariate.compute_all_multivariate_return_period_combinations(
        df_rain, df_wlevel, N_YEARS, ALPHA, BETA, assign_dup
    )
    assert sorted(set(ours.index.get_level_values("event_stats"))) == sorted(SUBSETS)
    pd.testing.assert_frame_equal(ours, expected)


def test_the_combination_function_refuses_nan_statistics_by_name() -> None:
    """event_statistics.py:436-541: NaN rain return periods are refused, as the extracted unit refuses them."""
    namespace = modern_namespace()
    df_wlevel, df_rain = _univariate_tables(events_fixture(), N_YEARS)
    df_nan = df_rain.copy()
    df_nan.iloc[0, 0] = np.nan
    with pytest.raises(ComputationError, match="NaN values in rain return periods"):
        namespace["compute_all_multivariate_return_period_combinations"](df_nan, df_wlevel, N_YEARS, ALPHA, BETA)
    with pytest.raises(pre_refactor_multivariate.PreRefactorError, match="NaN values in rain return periods"):
        pre_refactor_multivariate.compute_all_multivariate_return_period_combinations(
            df_nan, df_wlevel, N_YEARS, ALPHA, BETA, False
        )


def _assignment(events: tuple[GeneratedEvent, ...], **overrides: object):
    arguments: dict[str, object] = {
        "generated": events,
        "n_synthetic_years": N_YEARS,
        "rain_durations": RAIN_DURATIONS,
        "alpha": ALPHA,
        "beta": BETA,
        "assign_dup_vals_max_return": False,
    }
    arguments.update(overrides)
    return pre_refactor_multivariate.empirical_multivariate_labels(None, {}, {}, 1.0, (), **arguments)  # type: ignore[arg-type]


@pytest.mark.parametrize("assign_dup", [False, True])
def test_the_assignment_pair_labels_equal_the_extracted_modern_assignment(assign_dup: bool) -> None:
    """event_statistics.py:233-317 and :436-541 through the pair: rows carry the legacy label, kind, periods and years."""
    namespace = modern_namespace(assign_dup_vals_max_return=assign_dup)
    events = events_fixture()
    df_wlevel, df_rain = _univariate_tables(events, N_YEARS, assign_dup_vals_max_return=assign_dup)
    expected = namespace["compute_all_multivariate_return_period_combinations"](
        df_rain, df_wlevel, N_YEARS, ALPHA, BETA
    )
    result = _assignment(events, assign_dup_vals_max_return=assign_dup)
    assert result.unlabelled == () and result.unresolved == ()
    assert len(result.rows) == len(expected) * 2
    by_key = {(row["event"], row["statistic_subset"], row["kind"]): row for row in result.rows}
    assert len(by_key) == len(result.rows)
    for (event_stat, event_type, year, event_id), record in expected.iterrows():
        event = f"{event_type}_{year}_{event_id}"
        for kind, column in (("AND", "empirical_multivar_rtrn_yrs_AND"), ("OR", "empirical_multivar_rtrn_yrs_OR")):
            row = by_key[(event, event_stat, kind)]
            assert row["return_period"] == record[column]
            assert row["method"] == "empirical"
            assert row["n_synthetic_years"] == N_YEARS
            assert row["interval_lower"] is None and row["interval_upper"] is None
            assert row["event_rate"] is None and row["n_event_rate_years"] is None


def test_the_assignment_pair_binds_the_synthetic_year_count_where_the_legacy_text_leaves_it_unbound() -> None:
    """The departure for `__utils.py:2127-2211`: the periods scale with the bound year count, so n_years is read."""
    events = events_fixture()

    def periods_for(years: int) -> dict[tuple[str, str, str], float]:
        result = _assignment(events, n_synthetic_years=years)
        return {(row["event"], row["statistic_subset"], row["kind"]): row["return_period"] for row in result.rows}

    three, six = periods_for(3), periods_for(6)
    assert three and three.keys() == six.keys()
    assert all(six[key] == pytest.approx(three[key] * 2.0) for key in three)


def test_the_assignment_pair_refuses_a_missing_or_disagreeing_year_count() -> None:
    """An absent year count, or two year counts that disagree, is refused naming the argument."""
    with pytest.raises(pre_refactor_multivariate.PreRefactorError, match="n_years"):
        _assignment(events_fixture(), n_synthetic_years=None)
    with pytest.raises(pre_refactor_multivariate.PreRefactorError, match="n_years"):
        _assignment(events_fixture(), n_years=3, n_synthetic_years=4)


def test_the_assignment_pair_with_no_generated_event_is_empty() -> None:
    """With no generated event the pre-refactor assignment publishes no row and no entry."""
    result = _assignment((), n_synthetic_years=N_YEARS)
    assert result.rows == () and result.unlabelled == () and result.unresolved == ()


def _oracle_replicate(
    namespace: dict[str, object],
    events: tuple[GeneratedEvent, ...],
    df_multivar_og: pd.DataFrame,
    df_wlevel: pd.DataFrame,
    df_rain: pd.DataFrame,
    seed: int,
    bs_id: int,
    n_years: int,
    targets: tuple[float, ...] = TARGETS,
) -> pd.DataFrame:
    """One extracted modern replicate with numpy's global state seeded by `seed` and restored afterwards."""
    dataset = pre_refactor._legacy_dataset(events)
    state = np.random.get_state()
    try:
        np.random.seed(seed)
        return namespace["bs_samp_of_multivar_event_return_period"](
            bs_id,
            df_multivar_og,
            dataset,
            df_rain,
            df_wlevel,
            EVENT_INDEX,
            "mm_per_hr",
            n_years,
            ALPHA,
            BETA,
            list(targets),
        )
    finally:
        np.random.set_state(state)


def _oracle_tables(namespace: dict[str, object], events: tuple[GeneratedEvent, ...], n_years: int):
    df_wlevel, df_rain = _univariate_tables(events, n_years)
    df_multivar_og = namespace["compute_all_multivariate_return_period_combinations"](
        df_rain, df_wlevel, n_years, ALPHA, BETA
    )
    return df_wlevel, df_rain, df_multivar_og


def test_one_bootstrap_replicate_equals_the_extracted_unit_under_the_same_seed() -> None:
    """event_statistics.py:684-821: a replicate equals the extracted unit when both draw from the same keyed seed."""
    namespace = modern_namespace()
    events = events_fixture()
    df_wlevel, df_rain, df_multivar_og = _oracle_tables(namespace, events, N_YEARS)
    dataset = pre_refactor._legacy_dataset(events)
    keyring = _keyring()
    for bs_id in range(BOOTSTRAP_SAMPLES):
        seed = keyring.object_seed(f"mv-bs/{bs_id}")
        expected = _oracle_replicate(namespace, events, df_multivar_og, df_wlevel, df_rain, seed, bs_id, N_YEARS)
        ours = pre_refactor_multivariate.bs_samp_of_multivar_event_return_period(
            bs_id,
            df_multivar_og,
            dataset,
            df_rain,
            df_wlevel,
            EVENT_INDEX,
            "mm_per_hr",
            N_YEARS,
            ALPHA,
            BETA,
            list(TARGETS),
            assign_dup_vals_max_return=False,
            random_state=np.random.RandomState(seed),
        )
        assert ours is not None
        _assert_table_equal(ours, expected)


def test_the_aggregation_equals_the_extracted_unit_on_the_same_replicate_frames(tmp_path: Path) -> None:
    """event_statistics.py:822-961: intervals and the picked-event table equal the extracted unit on fixed frames."""
    namespace = modern_namespace()
    events = events_fixture()
    df_wlevel, df_rain, df_multivar_og = _oracle_tables(namespace, events, N_YEARS)
    keyring = _keyring()
    frames = []
    paths = []
    for bs_id in range(BOOTSTRAP_SAMPLES):
        seed = keyring.object_seed(f"mv-bs/{bs_id}")
        frame = _oracle_replicate(namespace, events, df_multivar_og, df_wlevel, df_rain, seed, bs_id, N_YEARS)
        frames.append(frame)
        path = tmp_path / f"multivar_rtrn_bs_{bs_id}.csv"
        frame.to_csv(path)
        paths.append(str(path))
    df_event_all_stats = pd.concat([df_wlevel, df_rain], axis=1)
    expected_cis, expected_unique = namespace["analyze_bootstrapped_samples"](
        paths, EVENT_COLUMN, BOOTSTRAP_INDEX, df_event_all_stats, INTERVAL_ALPHA
    )
    ours_cis, ours_unique = pre_refactor_multivariate.analyze_bootstrapped_samples(
        frames, EVENT_COLUMN, BOOTSTRAP_INDEX, df_event_all_stats, interval_alpha=INTERVAL_ALPHA
    )
    _assert_table_equal(ours_cis, expected_cis)
    _assert_table_equal(ours_unique, expected_unique)


def _expected_entries(
    cis: pd.DataFrame, unique: pd.DataFrame
) -> tuple[list[dict[str, object]], list[dict[str, object]]]:
    """The pair's quantile and picked-event entries, rebuilt from the extracted unit's two tables."""
    quantiles: dict[tuple[str, str, float], dict[float, float]] = {}
    for _, row in cis.reset_index().iterrows():
        for column in cis.columns:
            kind = "AND" if column.endswith("_AND_og") else "OR"
            key = (str(row["event_stat"]), kind, float(row["return_period_yrs"]))
            quantiles.setdefault(key, {})[float(row["quantile"])] = float(row[column])
    expected_quantiles = [
        {
            "statistic_subset": stat,
            "kind": kind,
            "target": target,
            "lower": values[INTERVAL_ALPHA / 2],
            "median": values[0.5],
            "upper": values[1 - INTERVAL_ALPHA / 2],
        }
        for (stat, kind, target), values in quantiles.items()
    ]
    expected_quantiles.sort(key=lambda entry: (entry["statistic_subset"], entry["kind"], entry["target"]))
    expected_picked: list[dict[str, object]] = []
    for _, row in unique.reset_index().iterrows():
        stat = str(row["event_stat"])
        expected_picked.append(
            {
                "statistic_subset": stat,
                "kind": "AND" if str(row["formulation"]).endswith("_AND") else "OR",
                "target": float(row["return_period_yrs"]),
                "event": f"{row['event_type']}_{int(row['year'])}_{int(row['event_id'])}",
                "event_type": str(row["event_type"]),
                "year": int(row["year"]),
                "event_id": int(row["event_id"]),
                "statistic_values": {
                    member: float(row[f"q{position}"]) for position, member in enumerate(stat.split(","), start=1)
                },
            }
        )
    expected_picked.sort(key=lambda entry: (entry["statistic_subset"], entry["kind"], entry["target"], entry["event"]))
    return expected_quantiles, expected_picked


def _target_interval(
    events: tuple[GeneratedEvent, ...],
    *,
    n_years: int,
    samples: int,
    keyring: SeedKeyring,
    targets: tuple[float, ...] = TARGETS,
) -> dict[str, object]:
    return pre_refactor_multivariate.empirical_multivariate_target_interval(
        None,
        targets,
        generated=events,
        n_synthetic_years=n_years,
        rain_durations=RAIN_DURATIONS,
        alpha=ALPHA,
        beta=BETA,
        assign_dup_vals_max_return=False,
        interval_alpha=INTERVAL_ALPHA,
        bootstrap_samples=samples,
        keyring=keyring,
    )


def test_the_target_interval_equals_the_extracted_bootstrap_under_the_keyed_seeds(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """event_statistics.py:684-961: quantiles and picked events equal the extracted bootstrap under `mv-bs/{bs_id}`."""
    namespace = modern_namespace()
    events = events_fixture()
    df_wlevel, df_rain, df_multivar_og = _oracle_tables(namespace, events, N_YEARS)
    oracle_keyring = _keyring()
    paths = []
    for bs_id in range(BOOTSTRAP_SAMPLES):
        seed = oracle_keyring.object_seed(f"mv-bs/{bs_id}")
        frame = _oracle_replicate(namespace, events, df_multivar_og, df_wlevel, df_rain, seed, bs_id, N_YEARS)
        path = tmp_path / f"multivar_rtrn_bs_{bs_id}.csv"
        frame.to_csv(path)
        paths.append(str(path))
    cis, unique = namespace["analyze_bootstrapped_samples"](
        paths, EVENT_COLUMN, BOOTSTRAP_INDEX, pd.concat([df_wlevel, df_rain], axis=1), INTERVAL_ALPHA
    )
    expected_quantiles, expected_picked = _expected_entries(cis, unique)
    assert expected_quantiles and expected_picked

    state_before = np.random.get_state()
    result = _target_interval(events, n_years=N_YEARS, samples=BOOTSTRAP_SAMPLES, keyring=_keyring())
    state_after = np.random.get_state()
    assert state_before[0] == state_after[0]
    assert np.array_equal(state_before[1], state_after[1])
    assert state_before[2:] == state_after[2:]
    assert result["status"] == "available" and result["reason"] is None
    assert result["replicates"] == BOOTSTRAP_SAMPLES and result["empty_replicates"] == 0
    assert result["quantiles"] == expected_quantiles
    assert result["picked_events"] == expected_picked
    assert {entry["statistic_subset"] for entry in cast(list[dict[str, object]], result["quantiles"])} == set(SUBSETS)

    monkeypatch.setattr(pre_refactor_multivariate, "_random_state", lambda seed: np.random.default_rng(seed))
    control = _target_interval(events, n_years=N_YEARS, samples=BOOTSTRAP_SAMPLES, keyring=_keyring())
    assert control["picked_events"] != expected_picked or control["quantiles"] != expected_quantiles


def test_a_rerun_with_the_same_keyring_seed_reproduces_the_entry_and_another_seed_does_not() -> None:
    """The bootstrap is a function of the run seed: the same seed repeats the entry, another seed changes it."""
    events = events_fixture()
    first = _target_interval(events, n_years=N_YEARS, samples=BOOTSTRAP_SAMPLES, keyring=_keyring())
    again = _target_interval(events, n_years=N_YEARS, samples=BOOTSTRAP_SAMPLES, keyring=_keyring())
    other = _target_interval(events, n_years=N_YEARS, samples=BOOTSTRAP_SAMPLES, keyring=_keyring(RUN_SEED + 1))
    assert first == again
    assert first["picked_events"] != other["picked_events"] or first["quantiles"] != other["quantiles"]


def _keyring_for_draws(wanted: list[list[int]], *, size: int) -> tuple[SeedKeyring, int]:
    """A keyring and its outer seed whose `mv-bs/{bs_id}` seeds make the `wanted` draws from `np.arange(size)`."""
    for outer in range(20000):
        keyring = _keyring(outer)
        draws = [
            np.random.RandomState(keyring.object_seed(f"mv-bs/{bs_id}"))
            .choice(np.arange(size), size=size, replace=True)
            .tolist()
            for bs_id in range(len(wanted))
        ]
        if draws == wanted:
            return _keyring(outer), outer
    raise AssertionError(f"no seed keyed the requested draws {wanted!r}")


def test_an_empty_replicate_is_counted_and_the_other_replicate_equals_the_extracted_unit(tmp_path: Path) -> None:
    """A draw [1, 1] of events only in year 0 gives no frame, is counted, and the other replicate is the oracle's."""
    namespace = modern_namespace()
    events = year_zero_events()
    keyring, outer = _keyring_for_draws([[1, 1], [0, 0]], size=2)
    result = _target_interval(events, n_years=2, samples=2, keyring=keyring, targets=(2.0,))
    assert result["status"] == "available"
    assert result["replicates"] == 2 and result["empty_replicates"] == 1

    df_wlevel, df_rain, df_multivar_og = _oracle_tables(namespace, events, 2)
    seed = _keyring(outer).object_seed("mv-bs/1")
    frame = _oracle_replicate(namespace, events, df_multivar_og, df_wlevel, df_rain, seed, 1, 2, targets=(2.0,))
    path = tmp_path / "multivar_rtrn_bs_1.csv"
    frame.to_csv(path)
    cis, unique = namespace["analyze_bootstrapped_samples"](
        [str(path)], EVENT_COLUMN, BOOTSTRAP_INDEX, pd.concat([df_wlevel, df_rain], axis=1), INTERVAL_ALPHA
    )
    expected_quantiles, expected_picked = _expected_entries(cis, unique)
    assert expected_quantiles and expected_picked
    assert result["quantiles"] == expected_quantiles
    assert result["picked_events"] == expected_picked


def test_an_all_empty_bootstrap_is_unavailable_with_its_reason() -> None:
    """When every replicate draws no event year the entry is unavailable with the stated reason."""
    keyring, _ = _keyring_for_draws([[1, 1]], size=2)
    result = _target_interval(year_zero_events(), n_years=2, samples=1, keyring=keyring, targets=(2.0,))
    assert result["status"] == "unavailable"
    assert result["reason"] == "no replicate drew an event year"
    assert result["replicates"] == 1 and result["empty_replicates"] == 1
    assert result["quantiles"] == [] and result["picked_events"] == []


def test_a_run_with_no_generated_event_has_an_unavailable_empirical_entry() -> None:
    """With no generated event the empirical side is unavailable with the stated reason."""
    result = _target_interval((), n_years=2, samples=3, keyring=_keyring(), targets=(2.0,))
    assert result["status"] == "unavailable"
    assert result["reason"] == "no generated event"
    assert result["quantiles"] == [] and result["picked_events"] == []


@pytest.mark.parametrize(
    ("override", "match"),
    [
        ({"bootstrap_samples": 0}, "bootstrap_samples"),
        ({"interval_alpha": 1.5}, "interval_alpha"),
        ({"keyring": None}, "keyring"),
        ({"alpha": None}, "alpha"),
    ],
)
def test_the_target_interval_refuses_an_unusable_argument_by_name(override: dict[str, object], match: str) -> None:
    """A missing or out-of-range legacy setting is refused naming the argument."""
    arguments: dict[str, object] = {
        "generated": events_fixture(),
        "n_synthetic_years": N_YEARS,
        "rain_durations": RAIN_DURATIONS,
        "alpha": ALPHA,
        "beta": BETA,
        "assign_dup_vals_max_return": False,
        "interval_alpha": INTERVAL_ALPHA,
        "bootstrap_samples": 2,
        "keyring": _keyring(),
    }
    arguments.update(override)
    with pytest.raises(pre_refactor_multivariate.PreRefactorError, match=match):
        pre_refactor_multivariate.empirical_multivariate_target_interval(None, TARGETS, **arguments)  # type: ignore[arg-type]


def test_the_legacy_combination_unit_raises_name_error_for_the_unbound_year_count() -> None:
    """__utils.py:2127-2211: on aligned NA-free inputs the legacy function raises NameError at its first combination."""
    namespace = legacy_namespace()
    df_wlevel, df_rain = _univariate_tables(events_fixture(), N_YEARS)
    assert not df_rain.isna().any().any() and not df_wlevel.isna().any().any()
    with pytest.raises(NameError) as raised:
        namespace["compute_all_multivariate_return_period_combinations"](df_rain, df_wlevel)
    assert raised.value.name == "n_years"


def test_the_legacy_bootstrap_unit_raises_the_same_name_error_through_its_combination_call() -> None:
    """__utils.py:2212-2339: the legacy bootstrap reaches the combination function and raises the same NameError."""
    namespace = legacy_namespace()
    events = events_fixture()
    df_wlevel, df_rain = _univariate_tables(events, N_YEARS)
    dataset = pre_refactor._legacy_dataset(events)
    state = np.random.get_state()
    try:
        np.random.seed(5)
        with pytest.raises(NameError) as raised:
            namespace["bs_samp_of_multivar_event_return_period"](
                0, pd.DataFrame(), dataset, df_rain, df_wlevel, list(TARGETS)
            )
    finally:
        np.random.set_state(state)
    assert raised.value.name == "n_years"


def test_the_stored_modern_bootstrap_and_aggregation_cannot_complete_without_the_oracle_repairs(tmp_path: Path) -> None:
    """The stored 684-821 text fails on its Series lookup and the stored 922-961 text on its text-keyed index."""
    stored = modern_namespace(repaired=False)
    events = events_fixture()
    df_wlevel, df_rain, df_multivar_og = _oracle_tables(stored, events, N_YEARS)
    with pytest.raises(AttributeError, match="columns"):
        _oracle_replicate(stored, events, df_multivar_og, df_wlevel, df_rain, 1, 0, N_YEARS)

    repaired = modern_namespace()
    frame = _oracle_replicate(repaired, events, df_multivar_og, df_wlevel, df_rain, 1, 0, N_YEARS)
    path = tmp_path / "multivar_rtrn_bs_0.csv"
    frame.to_csv(path)
    with pytest.raises(KeyError):
        stored["analyze_bootstrapped_samples"](
            [str(path)], EVENT_COLUMN, BOOTSTRAP_INDEX, pd.concat([df_wlevel, df_rain], axis=1), INTERVAL_ALPHA
        )
