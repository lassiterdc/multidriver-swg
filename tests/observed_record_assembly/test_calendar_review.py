"""Independent tests of the covered-day calendars, their two legacy pairs, the rejected-period data and its figures.

Each test states one behaviour of the approved definition and checks the delivered code against it, against a brute-force
reading of the definition or against the legacy statements themselves, without reusing the helpers of `test_calendar.py`.
"""

from __future__ import annotations

import ast
import importlib
import re
import tomllib
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

from multidriver_swg import dispatch, pairs
from multidriver_swg.observed_record_assembly import (
    RejectedPeriod,
    joint_calendar,
    joint_calendar_by_rainfall_union,
    product_calendar,
    product_calendar_by_index_presence,
    rejected_period_coverage,
    rejected_period_figure,
    rejected_periods_all_figure,
)
from multidriver_swg.observed_record_assembly import calendar as calendar_module
from tests.correspondence import pair_scan

ROOT = Path(__file__).resolve().parents[2]
SOURCE = ROOT / "src" / "multidriver_swg" / "observed_record_assembly"
EXTRACTIONS = ROOT / "tests" / "correspondence" / "extractions" / "stormy"
PRODUCT_PAIR = "observed-record-assembly.product-calendar"
JOINT_PAIR = "observed-record-assembly.joint-calendar"


def _random_table(seed: int) -> pd.DataFrame:
    """Rows at random stamps over about forty days, two value columns, each value missing about a third of the time."""
    rng = np.random.default_rng(seed)
    stamps = pd.DatetimeIndex(
        pd.Timestamp("2019-03-01") + pd.to_timedelta(np.sort(rng.integers(0, 40 * 24 * 60, size=25)), unit="min")
    )
    frame = pd.DataFrame(rng.normal(size=(25, 2)), index=stamps, columns=["a", "b"])
    return frame.mask(rng.random((25, 2)) < 0.35)


def _brute_force_product_calendar(frame: pd.DataFrame, columns: list[str]) -> dict[pd.Timestamp, bool]:
    first, last = frame.index.min().normalize(), frame.index.max().normalize()
    covered = dict.fromkeys(pd.date_range(first, last, freq="D"), False)
    for stamp, row in frame.iterrows():
        if all(not pd.isna(row[column]) for column in columns):
            covered[stamp.normalize()] = True
    return covered


@pytest.mark.parametrize("seed", range(8))
def test_the_current_product_calendar_equals_a_row_by_row_reading_of_the_definition(seed):
    frame = _random_table(seed)
    expected = _brute_force_product_calendar(frame, ["a", "b"])
    result = product_calendar(frame, ("a", "b"))
    assert result.to_dict() == expected
    assert result.index.is_monotonic_increasing and result.dtype == bool


def _legacy_function(extraction: str, name: str):
    """The legacy function `name` compiled from the stored extraction text, in a namespace holding only pandas."""
    namespace = {"pd": pd}
    exec(compile((EXTRACTIONS / extraction).read_text(), extraction, "exec"), namespace)  # noqa: S102
    return namespace[name]


@pytest.mark.parametrize("seed", range(8))
def test_the_legacy_product_calendar_side_returns_what_the_legacy_function_marks_valid(seed):
    frame = _random_table(seed)
    legacy = _legacy_function("_b2_event_selection/88-94.txt", "find_dates_with_data")(frame["a"])
    result = product_calendar_by_index_presence(frame, ("a",))
    assert result.tolist() == legacy["valid"].tolist()
    assert list(result.index) == list(legacy.index)


def test_the_two_product_sides_agree_on_a_table_of_full_rows_and_differ_on_a_day_of_missing_values():
    full = pd.DataFrame({"a": [1.0, 2.0, 3.0]}, index=pd.to_datetime(["2020-01-01", "2020-01-02", "2020-01-04"]))
    assert product_calendar(full, ("a",)).tolist() == product_calendar_by_index_presence(full, ("a",)).tolist()
    holed = full.assign(a=[np.nan, 2.0, 3.0])
    assert product_calendar(holed, ("a",)).tolist() == [False, True, False, True]
    assert product_calendar_by_index_presence(holed, ("a",)).tolist() == [True, True, False, True]


def test_a_row_of_a_status_column_alone_never_covers_a_day():
    frame = pd.DataFrame({"v": [np.nan, 1.0], "flag": [True, True]}, index=pd.to_datetime(["2020-02-01", "2020-02-02"]))
    assert product_calendar(frame, ("v",)).tolist() == [False, True]
    assert product_calendar(frame, ("v", "flag")).tolist() == [False, True]


def test_the_product_calendar_does_not_mutate_its_input():
    frame = _random_table(3)
    before = frame.copy()
    product_calendar(frame, ("a", "b"))
    product_calendar_by_index_presence(frame, ("a", "b"))
    pd.testing.assert_frame_equal(frame, before)


def _random_calendar(rng: np.random.Generator) -> pd.Series:
    start = pd.Timestamp("2018-01-01") + pd.Timedelta(days=int(rng.integers(0, 15)))
    length = int(rng.integers(1, 30))
    return pd.Series(rng.random(length) < 0.6, index=pd.date_range(start, periods=length, freq="D"), name="covered")


@pytest.mark.parametrize("seed", range(12))
def test_the_joint_calendar_covers_a_day_when_some_rainfall_calendar_and_the_water_level_do(seed):
    rng = np.random.default_rng(seed)
    rainfall = {f"r{i}": _random_calendar(rng) for i in range(int(rng.integers(1, 4)))}
    water_level = _random_calendar(rng)
    everything = [*rainfall.values(), water_level]
    span = pd.date_range(min(c.index.min() for c in everything), max(c.index.max() for c in everything), freq="D")
    expected = {}
    for day in span:
        rain = any(bool(c.get(day, False)) for c in rainfall.values())
        expected[day] = rain and bool(water_level.get(day, False))
    result = joint_calendar(rainfall, water_level)
    assert result.to_dict() == expected
    assert result.dtype == bool and result.name == "covered"
    assert list(result.index) == list(span)


@pytest.mark.parametrize("seed", range(12))
def test_the_legacy_joint_side_covers_the_same_days_as_the_current_side_on_every_input(seed):
    rng = np.random.default_rng(100 + seed)
    rainfall = {f"r{i}": _random_calendar(rng) for i in range(int(rng.integers(1, 4)))}
    water_level = _random_calendar(rng)
    current = joint_calendar(rainfall, water_level)
    legacy = joint_calendar_by_rainfall_union(rainfall, water_level)
    pd.testing.assert_series_equal(current, legacy)


def test_the_legacy_joint_side_reproduces_the_legacy_inner_join_of_day_lists():
    """The legacy statements of `_b6:79-98` (radar and gridded days unioned, joined inner with water-level days)."""
    radar = pd.Series([True, True, False, True], index=pd.date_range("2020-01-01", periods=4, freq="D"))
    gridded = pd.Series([False, True, True, True, False], index=pd.date_range("2020-01-02", periods=5, freq="D"))
    water = pd.Series([True, False, True, True, True], index=pd.date_range("2020-01-03", periods=5, freq="D"))
    rain_dates = [pd.Series(data="rain", index=pd.Series(s.index[s.to_numpy()])) for s in (radar, gridded)]
    idx_valid_rainfall = pd.concat(rain_dates).index.unique().sort_values()
    all_rain_dates = pd.Series(data="rain", index=pd.Series(idx_valid_rainfall))
    wlevel_dates = pd.Series(data="wlevel", index=pd.Series(water.index[water.to_numpy()]))
    legacy_days = pd.to_datetime(pd.concat([all_rain_dates, wlevel_dates], join="inner", axis=1).index)
    result = joint_calendar_by_rainfall_union({"radar": radar, "gridded": gridded}, water)
    assert list(result.index[result]) == list(legacy_days)


def test_a_day_outside_a_calendars_span_is_not_covered_for_it_and_the_span_is_the_union():
    rain = pd.Series([True, True], index=pd.date_range("2020-01-01", periods=2, freq="D"))
    water = pd.Series([True, True, True], index=pd.date_range("2020-01-02", periods=3, freq="D"))
    for function in (joint_calendar, joint_calendar_by_rainfall_union):
        result = function({"rain": rain}, water)
        assert list(result.index) == list(pd.date_range("2020-01-01", "2020-01-04", freq="D"))
        assert result.tolist() == [False, True, False, False]


@pytest.mark.parametrize("function", [joint_calendar, joint_calendar_by_rainfall_union])
def test_a_joint_calendar_with_no_rainfall_calendar_is_refused(function):
    water = pd.Series([True], index=pd.date_range("2020-01-01", periods=1, freq="D"))
    with pytest.raises(ValueError):
        function({}, water)


def test_a_second_rainfall_calendar_can_only_add_covered_days():
    rng = np.random.default_rng(7)
    one, two, water = _random_calendar(rng), _random_calendar(rng), _random_calendar(rng)
    alone = joint_calendar({"one": one}, water)
    both = joint_calendar({"one": one, "two": two}, water)
    shared = alone.index.intersection(both.index)
    assert both.loc[shared].ge(alone.loc[shared]).all()


# ---- pairs, ledger and dispatch ----------------------------------------------------------------------------------


def _ledger() -> dict:
    return tomllib.loads((ROOT / "src" / "multidriver_swg" / "divergence_ledger.toml").read_text())


def _entry(pair_id: str) -> dict:
    (entry,) = [entry for entry in _ledger()["pair"] if entry["id"] == pair_id]
    return entry


def test_the_two_calendar_pairs_are_registered_with_both_sides_and_the_system_holds_the_declared_pair_count():
    """The registry holds every pair the source declares, so the declared count and the ledger's entry count agree.

    The registry fills as the modules carrying a `pair_side` declaration are imported, so the modules the scan finds are
    imported here: a check that read the registry without them would compare the count with whichever pairs the other
    modules of this session happened to import.
    """
    package = ROOT / "src" / "multidriver_swg"
    scan = pair_scan.scan_pairs(package, "multidriver_swg")
    for name in pair_scan.scanned_modules(scan, package):
        importlib.import_module(name)

    assert {PRODUCT_PAIR, JOINT_PAIR} <= set(pairs.registered_pairs())
    assert len(pairs.registered_pairs()) == pairs.EXPECTED_PAIR_COUNT
    assert len(_ledger()["pair"]) == pairs.EXPECTED_PAIR_COUNT


@pytest.mark.parametrize(
    ("pair_id", "current", "legacy"),
    [
        (PRODUCT_PAIR, product_calendar, product_calendar_by_index_presence),
        (JOINT_PAIR, joint_calendar, joint_calendar_by_rainfall_union),
    ],
)
def test_dispatch_returns_the_current_side_by_default_and_the_legacy_side_on_selection(pair_id, current, legacy):
    assert dispatch.function_for(pair_id, dispatch.SideSelection()) is current
    assert dispatch.function_for(pair_id, dispatch.SideSelection(default_side="pre_refactor")) is legacy


def test_the_product_pair_ledger_entry_declares_its_divergence_and_the_joint_entry_declares_none():
    product = _entry(PRODUCT_PAIR)
    assert product["diverges"] is True
    for field in ("changed", "why", "judged_correct_when"):
        assert product[field].strip()
    joint = _entry(JOINT_PAIR)
    assert joint["diverges"] is False
    assert not {"changed", "why", "judged_correct_when"} & set(joint)


@pytest.mark.parametrize(
    ("pair_id", "current", "legacy"),
    [
        (PRODUCT_PAIR, "product_calendar", "product_calendar_by_index_presence"),
        (JOINT_PAIR, "joint_calendar", "joint_calendar_by_rainfall_union"),
    ],
)
def test_each_ledger_entry_names_the_functions_that_carry_its_side(pair_id, current, legacy):
    entry = _entry(pair_id)
    assert entry["current"]["function"] == f"multidriver_swg.observed_record_assembly.calendar:{current}"
    assert entry["pre_refactor"]["function"] == f"multidriver_swg.observed_record_assembly.calendar:{legacy}"
    for side in ("current", "pre_refactor"):
        assert re.fullmatch(r"canon-ast:1:[0-9a-f]{64}", entry[side]["combined"])


# ---- imports and the module surface ------------------------------------------------------------------------------


def _imports(path: Path) -> set[str]:
    names: set[str] = set()
    for node in ast.walk(ast.parse(path.read_text())):
        if isinstance(node, ast.Import):
            names.update(alias.name for alias in node.names)
        elif isinstance(node, ast.ImportFrom):
            names.add(node.module or "")
            names.update(f"{node.module}.{alias.name}" for alias in node.names)
    return names


def test_the_calendar_module_imports_no_plotting_library_no_alignment_and_no_dispatch():
    names = _imports(SOURCE / "calendar.py")
    assert not [n for n in names if n.split(".")[0] in {"matplotlib", "seaborn", "plotly"}]
    assert not [n for n in names if "alignment" in n or n.endswith("dispatch") or ".dispatch" in n]


def test_matplotlib_is_imported_by_the_figure_module_only():
    importing = [
        path.name
        for path in sorted(SOURCE.glob("*.py"))
        if any(n.split(".")[0] == "matplotlib" for n in _imports(path))
    ]
    assert importing == ["figures.py"]


def test_the_calendar_module_names_its_public_surface_and_the_threshold_constant():
    assert set(calendar_module.__all__) == {
        "MIN_MISSING_DAYS",
        "RejectedPeriod",
        "joint_calendar",
        "joint_calendar_by_rainfall_union",
        "product_calendar",
        "product_calendar_by_index_presence",
        "rejected_period_coverage",
    }
    assert calendar_module.MIN_MISSING_DAYS == 10


def test_the_current_and_legacy_sides_of_a_pair_share_one_signature():
    import inspect

    for current, legacy in (
        (product_calendar, product_calendar_by_index_presence),
        (joint_calendar, joint_calendar_by_rainfall_union),
    ):
        assert list(inspect.signature(current).parameters) == list(inspect.signature(legacy).parameters)


# ---- rejected-period coverage ------------------------------------------------------------------------------------


def _annual_counts() -> pd.DataFrame:
    return pd.DataFrame(
        {
            "begin_date": pd.to_datetime(["2016-01-01", "2017-01-01", "2018-01-01", "2019-01-01"]),
            "end_date": pd.to_datetime(["2016-01-31", "2017-01-20", "2018-01-10", "2019-01-12"]),
            "n_missing": [9, 10, 25, 11],
        }
    )


def test_a_period_is_kept_exactly_when_its_missing_days_reach_the_threshold_and_in_row_order():
    valid = pd.DatetimeIndex(["2017-01-02", "2018-01-05"])
    periods = rejected_period_coverage(_annual_counts(), valid)
    assert [p.n_missing for p in periods] == [10, 25, 11]
    assert [p.begin_date for p in periods] == list(pd.to_datetime(["2017-01-01", "2018-01-01", "2019-01-01"]))
    assert [p.n_missing for p in rejected_period_coverage(_annual_counts(), valid, min_missing_days=11)] == [25, 11]
    assert [p.n_missing for p in rejected_period_coverage(_annual_counts(), valid, min_missing_days=26)] == []
    assert all(isinstance(p, RejectedPeriod) for p in periods)


def test_the_valid_days_of_a_period_are_dense_boolean_named_valid_date_and_mark_exactly_the_listed_days():
    valid = pd.DatetimeIndex(["2017-01-02", "2017-01-05", "2017-02-01", "2016-12-31"])
    (period, *_) = rejected_period_coverage(_annual_counts(), valid)
    series = period.valid_days
    assert list(series.index) == list(pd.date_range("2017-01-01", "2017-01-20", freq="D"))
    assert series.dtype == bool and series.name == "valid_date"
    assert list(series.index[series]) == list(pd.to_datetime(["2017-01-02", "2017-01-05"]))


def test_a_valid_day_on_the_end_date_counts_whatever_time_of_day_the_end_date_carries():
    counts = pd.DataFrame(
        {
            "begin_date": [pd.Timestamp("2020-03-01")],
            "end_date": [pd.Timestamp("2020-03-05 17:30")],
            "n_missing": [12],
        }
    )
    valid = pd.DatetimeIndex(["2020-03-05", "2020-03-02"])
    (period,) = rejected_period_coverage(counts, valid)
    assert period.valid_days.loc["2020-03-05"] and period.valid_days.loc["2020-03-02"]
    assert int(period.valid_days.sum()) == 2


def test_the_legacy_loop_statements_agree_with_the_data_on_the_legacy_inputs():
    """Brute-force reading of `_b6:356-376`: a day is valid when it is in the valid-day list, over the period's dates."""
    valid = pd.DatetimeIndex(["2018-01-01", "2018-01-03", "2018-01-10", "2019-01-12", "2019-01-13"])
    kept = rejected_period_coverage(_annual_counts(), valid)
    for period in kept:
        for day, flag in period.valid_days.items():
            assert flag == (day in valid)


def test_the_extraction_this_chunk_replaces_still_states_the_threshold_the_constant_names():
    text = (EXTRACTIONS / "_b6_simulate_from_vincop" / "356-376.txt").read_text()
    assert re.search(r'row\["n_missing"\]\s*<\s*10\b', text)
    assert calendar_module.MIN_MISSING_DAYS == 10


# ---- figures -----------------------------------------------------------------------------------------------------


def _period(begin: str, end: str, n_missing: int, days: list[str]) -> RejectedPeriod:
    index = pd.date_range(begin, end, freq="D")
    series = pd.Series(index.isin(pd.to_datetime(days)), index=index, name="valid_date")
    return RejectedPeriod(pd.Timestamp(begin), pd.Timestamp(end), n_missing, series)


def _bar_heights(figure) -> list[float]:
    (axes,) = figure.axes
    return [patch.get_height() for patch in axes.patches]


def test_the_one_period_figure_counts_valid_days_by_month_with_the_legacy_title_and_file_name():
    period = _period("2018-01-25", "2018-02-05", 14, ["2018-01-26", "2018-01-30", "2018-02-02"])
    figure, name = rejected_period_figure(period)
    (axes,) = figure.axes
    assert name == "rejected_time_periods_2018-01-25_to_2018-02-05.png"
    assert axes.get_title() == "Valid Date Observation Count by Month\n2018-01-25 to 2018-02-05 (n_missing = 14)"
    assert _bar_heights(figure) == [2, 1]
    assert [label.get_text() for label in axes.get_xticklabels()] == ["1", "2"]


def test_the_all_periods_figure_sums_the_valid_days_of_every_period_by_month_over_years():
    first = _period("2018-01-25", "2018-02-05", 14, ["2018-01-26", "2018-02-02"])
    second = _period("2019-01-01", "2019-01-10", 12, ["2019-01-02", "2019-01-03", "2019-01-04"])
    figure, name = rejected_periods_all_figure([first, second])
    (axes,) = figure.axes
    assert name == "rejected_time_periods_all.png"
    assert axes.get_title() == "Valid Date Observation Count by Month\nfor all rejected time periods"
    assert _bar_heights(figure) == [4, 1]


def test_the_all_periods_figure_refuses_an_empty_list():
    with pytest.raises(ValueError):
        rejected_periods_all_figure([])


def test_the_figure_functions_create_no_pyplot_state_and_save_nothing(tmp_path, monkeypatch):
    import matplotlib.pyplot as plt

    monkeypatch.chdir(tmp_path)
    before = list(plt.get_fignums())
    period = _period("2018-01-01", "2018-01-12", 11, ["2018-01-02"])
    rejected_period_figure(period)
    rejected_periods_all_figure([period])
    assert list(plt.get_fignums()) == before
    assert list(tmp_path.iterdir()) == []


def test_the_figure_docstrings_state_that_the_legacy_cell_saved_with_a_tight_box():
    for function in (rejected_period_figure, rejected_periods_all_figure):
        assert "bbox_inches" in (function.__doc__ or "") and "tight" in (function.__doc__ or "")


def test_the_package_root_exports_the_calendar_and_figure_names():
    import multidriver_swg.observed_record_assembly as package

    for name in (
        "RejectedPeriod",
        "joint_calendar",
        "joint_calendar_by_rainfall_union",
        "product_calendar",
        "product_calendar_by_index_presence",
        "rejected_period_coverage",
        "rejected_period_figure",
        "rejected_periods_all_figure",
    ):
        assert name in package.__all__ and hasattr(package, name)
