"""Independent tests of the declared operations that change a product's time step.

Each test states one behaviour of the operations (the closed methods, the six-row table, the bounded water-level fill,
the gauge end pad, the nearest surge, the per-event mean, the three pairs and the layering) and checks the delivered code
against it. No helper of `test_alignment.py` is reused, and every expected value is written out by hand or computed by the
legacy statement itself.
"""

from __future__ import annotations

import ast
import importlib
import inspect
import tomllib
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

from multidriver_swg import dispatch, pairs
from multidriver_swg.observed_record_assembly import alignment
from multidriver_swg.observed_record_assembly.alignment import (
    OPERATIONS,
    DeclaredOperation,
    Method,
    ResamplingStep,
    apply,
    extend_to_last_source_step,
    nearest_at_any_distance,
    nearest_within_half_step,
    pad_with_one_zero_step,
    unbounded_water_level_fill,
)
from multidriver_swg.observed_record_assembly.source_inputs import LEGACY_FORMS, LegacyProduct
from tests.correspondence import pair_scan

ROOT = Path(__file__).resolve().parents[2]
MINUTE = pd.Timedelta(minutes=1)
RADAR = pd.Timedelta(minutes=5)
HOUR = pd.Timedelta(hours=1)
PAIRS = {
    "observed-record-assembly.water-level-fill": ("bounded_water_level_fill", "unbounded_water_level_fill"),
    "observed-record-assembly.gauge-end-pad": ("extend_to_last_source_step", "pad_with_one_zero_step"),
    "observed-record-assembly.nearest-surge": ("nearest_within_half_step", "nearest_at_any_distance"),
}


def _levels(stamps, values) -> pd.DataFrame:
    """The three water-level columns, each carrying the one value given for its row."""
    values = np.asarray(values, dtype=float)
    return pd.DataFrame(
        {"waterlevel_ft": values, "tide_ft": values + 100.0, "surge_ft": values / 10.0},
        index=pd.DatetimeIndex(stamps),
    )


def test_the_methods_are_exactly_four_and_a_step_refuses_anything_else():
    assert {method.name for method in Method} == {"MEAN", "FORWARD_FILL", "AS_FREQUENCY", "NEAREST"}
    with pytest.raises(ValueError):
        ResamplingStep("mean", RADAR)  # a string is not a member of the closed set


@pytest.mark.parametrize(
    "build",
    [
        lambda: ResamplingStep(Method.MEAN, RADAR, MINUTE),  # a bound on a mean
        lambda: ResamplingStep(Method.NEAREST, HOUR, MINUTE),  # a bound on a nearest
        lambda: ResamplingStep(Method.AS_FREQUENCY, RADAR, MINUTE),  # a bound on an as-frequency
        lambda: ResamplingStep(Method.FORWARD_FILL, RADAR, -MINUTE),  # a negative bound
        lambda: ResamplingStep(Method.FORWARD_FILL, RADAR, 5),  # a bound that is not a Timedelta
        lambda: ResamplingStep(Method.MEAN, pd.Timedelta(0)),  # a step that is not positive
        lambda: ResamplingStep(Method.MEAN, 300),  # a step that is not a Timedelta
    ],
)
def test_a_step_that_is_not_a_method_a_positive_step_and_an_admissible_bound_is_refused(build):
    with pytest.raises(ValueError):
        build()


def test_an_operation_is_frozen_and_must_end_at_the_step_it_declares():
    step = ResamplingStep(Method.MEAN, RADAR)
    operation = DeclaredOperation(
        "X-1", LegacyProduct.RADAR_RAINFALL, MINUTE, RADAR, [step]
    )  # a list is accepted as steps
    assert operation.steps == (step,)
    with pytest.raises(AttributeError):
        operation.op_id = "X-2"  # type: ignore[misc]
    with pytest.raises(ValueError):
        DeclaredOperation("X-1", LegacyProduct.RADAR_RAINFALL, MINUTE, HOUR, (step,))  # ends at 5 min, declares 1 h
    with pytest.raises(ValueError):
        DeclaredOperation("X-1", LegacyProduct.RADAR_RAINFALL, MINUTE, RADAR, ())  # no steps
    with pytest.raises(ValueError):
        DeclaredOperation("", LegacyProduct.RADAR_RAINFALL, MINUTE, RADAR, (step,))  # no name


def test_a_forward_fill_whose_bound_is_shorter_than_its_step_carries_nothing_and_does_not_fail():
    """A bound under one target step lets no reading reach the next step, so the series comes back as it went in.

    Either the declaration is refused when it is built or running it leaves the series unchanged; what a declaration must not
    do is pass its checks and then stop the run with a limit error from the resampling library.
    """
    series = pd.Series([1.0, np.nan, np.nan], index=pd.date_range("2015-06-01", periods=3, freq="5min"))
    for bound in (pd.Timedelta(0), pd.Timedelta(minutes=2)):
        try:
            step = ResamplingStep(Method.FORWARD_FILL, RADAR, bound)
        except ValueError:
            continue
        operation = DeclaredOperation("X-1", LegacyProduct.RADAR_RAINFALL, RADAR, RADAR, (step,))
        pd.testing.assert_series_equal(apply(operation, series), series)


def test_the_table_is_the_six_operations_each_built_from_the_declared_step_of_its_product():
    assert list(OPERATIONS) == ["A-1", "A-2", "A-3", "A-4", "A-5", "A-6"]
    with pytest.raises(TypeError):
        OPERATIONS["A-7"] = OPERATIONS["A-1"]  # type: ignore[index]
    forms = {product: LEGACY_FORMS[product].step for product in LegacyProduct}
    radar = forms[LegacyProduct.RADAR_RAINFALL]
    expected = {
        "A-1": (LegacyProduct.WATER_LEVEL_HOURLY, forms[LegacyProduct.WATER_LEVEL_HOURLY], radar),
        "A-2": (LegacyProduct.WATER_LEVEL_6MIN, forms[LegacyProduct.WATER_LEVEL_6MIN], radar),
        "A-3": (LegacyProduct.GRIDDED_RAINFALL, forms[LegacyProduct.GRIDDED_RAINFALL], radar),
        "A-4": (LegacyProduct.GAUGE_RAINFALL, forms[LegacyProduct.GAUGE_RAINFALL], radar),
    }
    for op_id, (product, source, target) in expected.items():
        operation = OPERATIONS[op_id]
        assert (operation.product, operation.source_step, operation.target_step) == (product, source, target)
        assert operation.op_id == op_id
    assert (OPERATIONS["A-5"].source_step, OPERATIONS["A-5"].target_step) == (radar, HOUR)
    assert (OPERATIONS["A-6"].source_step, OPERATIONS["A-6"].target_step) == (radar, HOUR)
    assert [step.method for step in OPERATIONS["A-5"].steps] == [Method.NEAREST]
    assert [step.method for step in OPERATIONS["A-6"].steps] == [Method.MEAN]
    for op_id in ("A-3", "A-4"):
        assert [step.method for step in OPERATIONS[op_id].steps] == [Method.AS_FREQUENCY, Method.FORWARD_FILL]
    assert {step.method for operation in OPERATIONS.values() for step in operation.steps} == set(Method)


def test_the_water_level_fill_is_bounded_by_the_source_step_less_one_minute():
    bounds = {
        op_id: [s.fill_bound for s in OPERATIONS[op_id].steps if s.method is Method.FORWARD_FILL]
        for op_id in ("A-1", "A-2")
    }
    assert bounds == {"A-1": [pd.Timedelta(minutes=59)], "A-2": [pd.Timedelta(minutes=5)]}


def test_an_hourly_record_with_a_missing_hour_leaves_that_hour_missing_and_the_legacy_side_fills_it():
    stamps = ["2015-06-01 00:00", "2015-06-01 02:00"]
    values = _levels(stamps, [10.0, 20.0])
    current = apply(OPERATIONS["A-1"], values)
    legacy = apply(OPERATIONS["A-1"], values, fill=unbounded_water_level_fill)

    first_hour = current.loc["2015-06-01 00:00":"2015-06-01 00:55"]
    gap_hour = current.loc["2015-06-01 01:00":"2015-06-01 01:55"]
    assert len(first_hour) == 12 and (first_hour["waterlevel_ft"] == 10.0).all()
    assert len(gap_hour) == 12 and gap_hour.isna().all().all()
    assert current.loc["2015-06-01 02:00", "waterlevel_ft"] == 20.0
    assert (legacy.loc["2015-06-01 01:00":"2015-06-01 01:55", "waterlevel_ft"] == 10.0).all()


def test_a_six_minute_record_carries_a_reading_five_minutes_and_leaves_the_rest_of_a_longer_gap_missing():
    values = _levels(["2015-06-01 00:00", "2015-06-01 00:18"], [7.0, 9.0])
    current = apply(OPERATIONS["A-2"], values)

    # minutes 0-5 hold 7.0, minutes 6-17 are missing, minutes 18 and 19 hold 9.0
    assert current["waterlevel_ft"].isna().tolist()[:4] == [False, False, True, False]
    assert current.loc["2015-06-01 00:00", "waterlevel_ft"] == 7.0
    assert current.loc["2015-06-01 00:05", "waterlevel_ft"] == 7.0  # minute 5 is carried, minutes 6-9 are not
    assert np.isnan(current.loc["2015-06-01 00:10", "waterlevel_ft"])
    assert current.loc["2015-06-01 00:15", "waterlevel_ft"] == 9.0


def test_the_pre_refactor_fill_is_the_legacy_statements_on_a_record_with_gaps_of_every_length():
    rng = np.random.default_rng(2024)
    stamps = pd.date_range("2015-06-01", periods=60, freq="1h")
    keep = np.sort(rng.choice(60, size=35, replace=False))
    values = _levels(stamps[keep], rng.normal(size=35))
    legacy = values.resample("1min").mean().ffill().resample("5min").mean()

    result = apply(OPERATIONS["A-1"], values, fill=unbounded_water_level_fill)
    pd.testing.assert_frame_equal(result, legacy)


def test_the_current_fill_equals_the_legacy_fill_wherever_no_gap_is_longer_than_its_source_step():
    stamps = pd.date_range("2015-06-01", periods=48, freq="6min")
    values = _levels(stamps, np.arange(48.0))
    pd.testing.assert_frame_equal(
        apply(OPERATIONS["A-2"], values), apply(OPERATIONS["A-2"], values, fill=unbounded_water_level_fill)
    )


def test_the_gridded_operation_fills_each_hour_with_its_reading_and_leaves_an_absent_hour_missing():
    stamps = pd.DatetimeIndex(["2015-06-01 00:00", "2015-06-01 01:00", "2015-06-01 03:00"], name="date_time")
    values = pd.Series([1.0, 2.0, 4.0], index=stamps, name="rain_mean")

    result = apply(OPERATIONS["A-3"], values)

    assert result.loc["2015-06-01 00:00":"2015-06-01 00:55"].eq(1.0).all()
    assert result.loc["2015-06-01 01:00":"2015-06-01 01:55"].eq(2.0).all()
    assert result.loc["2015-06-01 02:00":"2015-06-01 02:55"].isna().all()
    assert result.loc["2015-06-01 03:00"] == 4.0
    legacy = values.resample("5min").asfreq().groupby(pd.Grouper(level="date_time", freq=HOUR)).ffill()
    pd.testing.assert_series_equal(result, legacy, check_freq=False)


def test_the_current_gauge_pad_extends_the_last_hour_and_writes_nothing_after_it():
    stamps = pd.DatetimeIndex(["2015-06-01 00:00", "2015-06-01 01:00"], name="DATE")
    values = pd.Series([3.0, 5.0], index=stamps, name="HPCP")
    before = values.copy()

    extended = extend_to_last_source_step(values, HOUR, RADAR)
    padded = pad_with_one_zero_step(values, HOUR, RADAR)

    pd.testing.assert_series_equal(values, before)  # neither side changes its input
    assert extended.index.max() == pd.Timestamp("2015-06-01 01:55")
    assert len(extended) == 2 + 11
    assert extended.loc["2015-06-01 01:05":].eq(5.0).all()
    assert extended.index.name == "DATE" and extended.name == "HPCP"
    assert padded.index.max() == pd.Timestamp("2015-06-01 02:00") and padded.loc["2015-06-01 02:00"] == 0.0
    assert len(padded) == 3


def test_the_gauge_operation_ends_at_the_last_radar_step_of_the_last_hour_or_at_the_legacy_zero():
    stamps = pd.DatetimeIndex(["2015-06-01 00:00", "2015-06-01 01:00", "2015-06-01 03:00"], name="DATE")
    values = pd.Series([3.0, 5.0, 8.0], index=stamps, name="HPCP")

    current = apply(OPERATIONS["A-4"], values)
    legacy = apply(OPERATIONS["A-4"], values, end_handler=pad_with_one_zero_step)

    assert current.index.max() == pd.Timestamp("2015-06-01 03:55") and current.iloc[-1] == 8.0
    assert legacy.index.max() == pd.Timestamp("2015-06-01 04:00") and legacy.iloc[-1] == 0.0
    assert current.loc["2015-06-01 02:00":"2015-06-01 02:55"].isna().all()  # an absent hour stays missing
    pd.testing.assert_series_equal(current, legacy.iloc[:-1], check_freq=False)


def test_the_gauge_operation_drops_exactly_the_years_it_is_told_to_exclude():
    stamps = pd.DatetimeIndex(["2014-12-31 22:00", "2014-12-31 23:00", "2015-01-01 00:00"], name="DATE")
    values = pd.Series([1.0, 2.0, 3.0], index=stamps, name="HPCP")

    result = apply(OPERATIONS["A-4"], values, years_to_exclude=[2014])

    assert set(result.index.year) == {2015}
    assert result.loc["2015-01-01 00:00"] == 3.0
    kept = apply(OPERATIONS["A-4"], values, years_to_exclude=[])
    assert set(kept.index.year) == {2014, 2015}


def test_the_nearest_hour_takes_a_reading_within_half_an_hour_and_misses_one_further_away():
    stamps = pd.DatetimeIndex(
        ["2015-06-01 00:00", "2015-06-01 00:05", "2015-06-01 01:25", "2015-06-03 00:00", "2015-06-03 00:05"]
    )
    surge = pd.Series([1.0, 2.0, 3.0, 4.0, 5.0], index=stamps)

    current = apply(OPERATIONS["A-5"], surge)
    legacy = apply(OPERATIONS["A-5"], surge, nearest=nearest_at_any_distance)

    assert current.loc["2015-06-01 00:00"] == 1.0
    assert current.loc["2015-06-01 01:00"] == 3.0  # 25 minutes away is within half an hour
    assert current.loc["2015-06-01 02:00":"2015-06-02 23:00"].isna().all()  # no reading within half an hour
    assert current.loc["2015-06-03 00:00"] == 4.0
    assert legacy.loc["2015-06-01 02:00":"2015-06-02 23:00"].notna().all()  # the legacy form fills every hour
    pd.testing.assert_series_equal(legacy, surge.resample("h").nearest())
    within = current.dropna().index
    pd.testing.assert_series_equal(current.loc[within], legacy.loc[within])


def test_the_nearest_hour_takes_a_reading_exactly_half_an_hour_away_and_not_one_a_minute_further():
    on_the_edge = pd.Series([1.0, 2.0], index=pd.DatetimeIndex(["2015-06-01 00:00", "2015-06-01 01:30"]))
    beyond = pd.Series([1.0, 2.0], index=pd.DatetimeIndex(["2015-06-01 00:00", "2015-06-01 01:31"]))

    assert (
        nearest_within_half_step(on_the_edge, HOUR).loc["2015-06-01 01:00"] == 2.0
    )  # 30 minutes from 1:30, 60 from 0:00
    assert np.isnan(nearest_within_half_step(beyond, HOUR).loc["2015-06-01 01:00"])  # 31 minutes from 1:31
    assert nearest_at_any_distance(beyond, HOUR).loc["2015-06-01 01:00"] == 2.0
    stranded = pd.Series([1.0, 2.0], index=pd.DatetimeIndex(["2015-06-01 00:00", "2015-06-01 02:31"]))
    assert np.isnan(nearest_within_half_step(stranded, HOUR).loc["2015-06-01 01:00"])
    assert nearest_at_any_distance(stranded, HOUR).loc["2015-06-01 01:00"] == 1.0


def test_the_per_event_mean_is_the_legacy_groupby_resample_and_never_mixes_two_events():
    stamps = pd.date_range("2015-06-01", periods=24, freq="5min")
    index = pd.MultiIndex.from_arrays(
        [["a"] * 12 + ["b"] * 12, list(stamps[:12]) + list(stamps[:12])], names=["event_id", "date_time"]
    )
    table = pd.DataFrame({"radar": np.arange(24.0), "grid": np.arange(24.0) * 2}, index=index)
    legacy = table.groupby(level="event_id").resample("1h", level="date_time").mean()

    result = apply(OPERATIONS["A-6"], table)

    pd.testing.assert_frame_equal(result, legacy)
    assert result.loc[("a", pd.Timestamp("2015-06-01 00:00")), "radar"] == np.arange(12.0).mean()
    assert result.loc[("b", pd.Timestamp("2015-06-01 00:00")), "radar"] == np.arange(12.0, 24.0).mean()


def test_no_operation_changes_its_input():
    levels = _levels(pd.date_range("2015-06-01", periods=5, freq="1h"), np.arange(5.0))
    series = pd.Series(
        np.arange(5.0), index=pd.date_range("2015-06-01", periods=5, freq="1h", name="DATE"), name="HPCP"
    )
    surge = pd.Series(np.arange(5.0), index=pd.date_range("2015-06-01", periods=5, freq="5min"))
    for operation, values in (
        (OPERATIONS["A-1"], levels),
        (OPERATIONS["A-3"], series),
        (OPERATIONS["A-4"], series),
        (OPERATIONS["A-5"], surge),
    ):
        before = values.copy()
        apply(operation, values)
        if isinstance(values, pd.DataFrame):
            pd.testing.assert_frame_equal(values, before)
        else:
            pd.testing.assert_series_equal(values, before)


def test_a_nearest_step_cannot_be_run_among_the_steps_of_another_operation():
    operation = DeclaredOperation(
        "X-1", LegacyProduct.RADAR_RAINFALL, RADAR, HOUR, (ResamplingStep(Method.NEAREST, HOUR),)
    )
    with pytest.raises(ValueError):
        apply(operation, pd.Series([1.0], index=pd.DatetimeIndex(["2015-06-01"])))


def test_each_pair_registers_both_sides_and_the_selection_returns_the_function_of_the_side_it_names():
    package = Path(pairs.__file__).resolve().parent
    scan = pair_scan.scan_pairs(package)
    for name in pair_scan.scanned_modules(scan, package):
        importlib.import_module(name)

    registered = pairs.registered_pairs()
    for pair, (current_name, legacy_name) in PAIRS.items():
        assert set(registered[pair]) == {"current", "pre_refactor"}
        current = dispatch.function_for(pair, dispatch.SideSelection(default_side="current"))
        legacy = dispatch.function_for(pair, dispatch.SideSelection(default_side="pre_refactor"))
        assert current is getattr(alignment, current_name)
        assert legacy is getattr(alignment, legacy_name)
    assert len(registered) == pairs.EXPECTED_PAIR_COUNT  # the declared count equals the registry


def test_the_two_sides_of_each_pair_take_the_same_parameters_and_return_the_same_type():
    for pair, (current_name, legacy_name) in PAIRS.items():
        current = inspect.signature(getattr(alignment, current_name))
        legacy = inspect.signature(getattr(alignment, legacy_name))
        assert [(p.name, p.annotation) for p in current.parameters.values()] == [
            (p.name, p.annotation) for p in legacy.parameters.values()
        ], pair
        assert current.return_annotation == legacy.return_annotation, pair


def test_the_ledger_carries_one_diverging_entry_per_pair_with_a_fingerprint_for_each_side():
    ledger = tomllib.loads((ROOT / "src/multidriver_swg/divergence_ledger.toml").read_text())
    entries = {entry["id"]: entry for entry in ledger["pair"]}
    for pair, (current_name, legacy_name) in PAIRS.items():
        entry = entries[pair]
        assert entry["diverges"] is True
        for field in ("changed", "why", "judged_correct_when"):
            assert entry[field].strip()
        assert entry["current"]["function"].endswith(f"alignment:{current_name}")
        assert entry["pre_refactor"]["function"].endswith(f"alignment:{legacy_name}")
        for side in ("current", "pre_refactor"):
            assert entry[side]["combined"].startswith("canon-ast:1:")
        assert entry["current"]["combined"] != entry["pre_refactor"]["combined"]


def test_the_alignment_module_imports_no_dispatch_no_plotting_library_and_does_not_exit():
    tree = ast.parse((ROOT / "src/multidriver_swg/observed_record_assembly/alignment.py").read_text())
    imported = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            imported |= {alias.name for alias in node.names}
        elif isinstance(node, ast.ImportFrom) and node.module:
            imported.add(node.module)
        elif isinstance(node, ast.Call) and getattr(node.func, "attr", "") == "exit":
            pytest.fail("the module calls an exit function")
    assert not {name for name in imported if name.split(".")[0] in {"matplotlib", "sys"}}
    assert "multidriver_swg.dispatch" not in imported
