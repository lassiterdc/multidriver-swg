"""Tests of the declared operations that change a product's time step, their closed methods and their three pairs.

Every table below is invented; none reads real data. The legacy forms the tests compare against are the legacy statements
themselves, written out in the test or executed from the extraction of the legacy function, so a test states what the legacy
code does rather than what the new code does.
"""

from __future__ import annotations

import ast
import hashlib
import importlib
import textwrap
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

from multidriver_swg import dispatch, pairs
from multidriver_swg.observed_record_assembly import (
    OPERATIONS,
    DeclaredOperation,
    LegacyProduct,
    Method,
    ProductIdentity,
    ResamplingStep,
    adapt_gauge_rainfall,
    alignment,
    bounded_water_level_fill,
    extend_to_last_source_step,
    nearest_at_any_distance,
    nearest_within_half_step,
    pad_with_one_zero_step,
    to_record_units,
    unbounded_water_level_fill,
)
from multidriver_swg.observed_record_assembly.alignment import apply
from multidriver_swg.observed_record_assembly.source_inputs import LEGACY_FORMS
from multidriver_swg.run_configuration.path_resolver import PathKey
from tests.correspondence import pair_scan

REPO_ROOT = Path(__file__).resolve().parents[2]
ALIGNMENT_SOURCE = REPO_ROOT / "src" / "multidriver_swg" / "observed_record_assembly" / "alignment.py"
LEGACY_GAUGE_FUNCTION = REPO_ROOT / "tests/correspondence/extractions/stormy/_utils/1990-2016.txt"
IDENTITY = ProductIdentity(PathKey.parse("test.product.table"), "sha256:" + hashlib.sha256(b"x").hexdigest())
RADAR = pd.Timedelta(minutes=5)
HOUR = pd.Timedelta(hours=1)
SIX_MINUTES = pd.Timedelta(minutes=6)
PRE_REFACTOR = dispatch.SideSelection(default_side="pre_refactor")
WATER_LEVEL_COLUMNS = ["waterlevel_ft", "tide_ft", "surge_ft"]


def _water_levels(stamps) -> pd.DataFrame:
    """A table of the three water-level columns, each reading distinct, on the given stamps."""
    values = np.arange(len(stamps), dtype=float)
    return pd.DataFrame(
        {"waterlevel_ft": values + 1.0, "tide_ft": values + 0.5, "surge_ft": values * 0.25},
        index=pd.DatetimeIndex(stamps),
    )


def _legacy_gauge_function():
    """`process_ncei_data`, executed from the extraction of the legacy text with the names it reads."""
    namespace = {"pd": pd, "np": np, "mm_per_inch": 25.4}
    exec(textwrap.dedent(LEGACY_GAUGE_FUNCTION.read_text()), namespace)  # noqa: S102  (the legacy text, read from this repository)
    return namespace["process_ncei_data"]


def test_the_methods_form_a_closed_set_of_four():
    """`Method` has exactly the four members the operation table's method column states.

    Class: NEW CAPABILITY -- a change of time step names one method of a closed set.
    What kills it: adding a member for a method no operation of the table uses.
    """
    assert {method.name for method in Method} == {"MEAN", "FORWARD_FILL", "AS_FREQUENCY", "NEAREST"}


@pytest.mark.parametrize(
    "build",
    [
        lambda: ResamplingStep("mean", RADAR),
        lambda: ResamplingStep(Method.MEAN, pd.Timedelta(0)),
        lambda: ResamplingStep(Method.MEAN, 300),
        lambda: ResamplingStep(Method.MEAN, RADAR, fill_bound=HOUR),
        lambda: ResamplingStep(Method.NEAREST, RADAR, fill_bound=pd.Timedelta(0)),
        lambda: ResamplingStep(Method.FORWARD_FILL, RADAR, fill_bound=-HOUR),
        lambda: ResamplingStep(Method.FORWARD_FILL, RADAR, fill_bound=60),
    ],
    ids=[
        "method outside the set",
        "zero step",
        "step not a timedelta",
        "bound on a mean",
        "bound on a nearest",
        "negative bound",
        "bound not a timedelta",
    ],
)
def test_a_resampling_step_that_names_no_method_step_or_admissible_bound_is_refused(build):
    """Each malformed step is a `ValueError` when it is built.

    Class: NEW CAPABILITY -- a declared step states a method, a positive step, and a bound only where a fill reads one.
    What kills it: a step that accepts a bound it never reads, or a method given as a string.
    """
    with pytest.raises(ValueError):
        build()


def test_a_forward_fill_may_be_unbounded_or_bounded_and_no_other_step_carries_a_bound():
    """A forward fill takes `None` or a timedelta bound, and the bound is kept as given.

    Class: NEW CAPABILITY -- the unbounded legacy fill and the bounded current fill are both expressible.
    What kills it: refusing `None`, or normalising a bound.
    """
    assert ResamplingStep(Method.FORWARD_FILL, RADAR).fill_bound is None
    assert ResamplingStep(Method.FORWARD_FILL, RADAR, HOUR).fill_bound == HOUR
    assert ResamplingStep(Method.MEAN, RADAR).fill_bound is None


def test_an_operation_is_refused_unless_it_names_a_product_steps_and_ends_at_its_target_step():
    """A declaration with no name, a foreign product, a non-positive step, no step, or a last step off the target is refused.

    Class: NEW CAPABILITY -- an operation cannot declare a target step its steps do not reach.
    What kills it: validating the fields one at a time and never comparing the last step with the target.
    """
    mean_to_hour = (ResamplingStep(Method.MEAN, HOUR),)
    good = {
        "op_id": "X",
        "product": LegacyProduct.RADAR_RAINFALL,
        "source_step": RADAR,
        "target_step": HOUR,
        "steps": mean_to_hour,
    }
    assert DeclaredOperation(**good).steps == mean_to_hour
    for change in (
        {"op_id": ""},
        {"product": "radar"},
        {"source_step": pd.Timedelta(0)},
        {"target_step": 3600},
        {"steps": ()},
        {"steps": ("mean",)},
        {"target_step": pd.Timedelta(hours=2)},
    ):
        with pytest.raises(ValueError):
            DeclaredOperation(**{**good, **change})


def test_the_operation_table_holds_the_six_operations_with_the_declared_steps_of_their_products():
    """`OPERATIONS` holds `A-1` to `A-6`, each with the source and target step the legacy products declare.

    Class: NEW CAPABILITY -- the table is the operation table of the design as data, with no inferred step.
    Why: every row is built from `LEGACY_FORMS`, so a changed declaration moves the row.
    What kills it: a literal step in the table, or a missing or extra row.
    """
    radar = LEGACY_FORMS[LegacyProduct.RADAR_RAINFALL].step
    assert list(OPERATIONS) == ["A-1", "A-2", "A-3", "A-4", "A-5", "A-6"]
    rows = {
        op_id: (operation.product, operation.source_step, operation.target_step)
        for op_id, operation in OPERATIONS.items()
    }
    assert rows == {
        "A-1": (LegacyProduct.WATER_LEVEL_HOURLY, HOUR, radar),
        "A-2": (LegacyProduct.WATER_LEVEL_6MIN, SIX_MINUTES, radar),
        "A-3": (LegacyProduct.GRIDDED_RAINFALL, HOUR, radar),
        "A-4": (LegacyProduct.GAUGE_RAINFALL, HOUR, radar),
        "A-5": (LegacyProduct.WATER_LEVEL_6MIN, radar, HOUR),
        "A-6": (LegacyProduct.RADAR_RAINFALL, radar, HOUR),
    }
    with pytest.raises(TypeError):
        OPERATIONS["A-7"] = OPERATIONS["A-1"]  # type: ignore[index]


def test_every_method_of_the_closed_set_is_used_by_an_operation_and_the_water_level_fill_is_bounded():
    """The six rows use all four methods, and `A-1` and `A-2` carry a fill bounded by one source step less one minute.

    Class: NEW CAPABILITY -- the manifest can list each operation's methods and the bound of its fill.
    What kills it: a table in which a method is never used, or a water-level fill with no bound.
    """
    used = {step.method for operation in OPERATIONS.values() for step in operation.steps}
    assert used == set(Method)
    bounds = {
        op_id: [step.fill_bound for step in OPERATIONS[op_id].steps if step.method is Method.FORWARD_FILL]
        for op_id in ("A-1", "A-2")
    }
    assert bounds == {"A-1": [pd.Timedelta(minutes=59)], "A-2": [pd.Timedelta(minutes=5)]}


def test_the_current_water_level_fill_carries_a_reading_fifty_nine_minutes_and_the_legacy_fill_carries_it_across_the_gap():
    """With one hourly reading missing, the current side leaves its hour missing and the legacy side fills it.

    Class: NEW CAPABILITY -- the bound on the forward fill is the current side's, the unbounded fill the pre-refactor side's.
    Why: a filled hour carries a surge no gauge recorded, and that value reaches surge event selection.
    What kills it: a bound off by one step, or a current side that fills like the legacy one.
    """
    hourly = _water_levels(pd.date_range("2015-06-01 00:00", periods=5, freq="1h").delete(2))
    current = apply(OPERATIONS["A-1"], hourly)
    legacy = apply(OPERATIONS["A-1"], hourly, fill=unbounded_water_level_fill)

    assert current.index.equals(legacy.index)
    assert current.index.freq == RADAR
    reading_hour = current.loc["2015-06-01 01:00":"2015-06-01 01:55", "waterlevel_ft"]
    assert reading_hour.notna().all() and (reading_hour == 2.0).all()
    gap_hour = current.loc["2015-06-01 02:00":"2015-06-01 02:55"]
    assert gap_hour.isna().all().all()
    assert (legacy.loc["2015-06-01 02:00":"2015-06-01 02:55", "waterlevel_ft"] == 2.0).all()
    covered = current.index.difference(gap_hour.index)
    pd.testing.assert_frame_equal(current.loc[covered], legacy.loc[covered])


def test_the_six_minute_water_level_is_carried_five_minutes_and_a_longer_gap_is_missing():
    """A 6-minute record with two readings missing leaves the five-minute step beyond the carried minutes missing.

    Class: NEW CAPABILITY -- the bound is one source step less one minute for the 6-minute record, five one-minute values.
    What kills it: using the hourly bound for every product.
    """
    stamps = pd.date_range("2015-06-01 00:00", periods=6, freq="6min").delete([2, 3])
    table = _water_levels(stamps)
    current = apply(OPERATIONS["A-2"], table)
    legacy = apply(OPERATIONS["A-2"], table, fill=unbounded_water_level_fill)

    assert current.index.equals(legacy.index)
    assert current.loc["2015-06-01 00:10", "waterlevel_ft"] == 2.0
    assert current.loc["2015-06-01 00:15"].isna().all()
    assert legacy.loc["2015-06-01 00:15"].notna().all()


def test_on_a_record_with_no_gap_longer_than_a_step_the_current_and_legacy_fills_agree():
    """A dense hourly record gives the same table on both sides.

    Class: NEW CAPABILITY -- the bound changes only what a gap longer than a source step would have been filled with.
    What kills it: a bound that changes values inside a reading's own step.
    """
    dense = _water_levels(pd.date_range("2015-06-01", periods=30, freq="1h"))

    pd.testing.assert_frame_equal(
        apply(OPERATIONS["A-1"], dense), apply(OPERATIONS["A-1"], dense, fill=unbounded_water_level_fill)
    )


def test_a_missing_reading_inside_a_row_is_not_replaced_by_the_one_before_it():
    """A row whose surge is missing leaves the surge of its own hour missing on the current side.

    Class: NEW CAPABILITY -- the fill bounds the distance a reading is carried, so a missing value stays missing.
    What kills it: filling a missing value from a reading an hour or more earlier.
    """
    hourly = _water_levels(pd.date_range("2015-06-01", periods=4, freq="1h"))
    hourly.loc["2015-06-01 02:00", "surge_ft"] = np.nan

    current = apply(OPERATIONS["A-1"], hourly)

    assert current.loc["2015-06-01 02:00":"2015-06-01 02:55", "surge_ft"].isna().all()
    assert current.loc["2015-06-01 02:00":"2015-06-01 02:55", "tide_ft"].notna().all()


@pytest.mark.parametrize("op_id", ["A-1", "A-2"])
def test_the_pre_refactor_water_level_fill_is_the_legacy_statements(op_id):
    """`unbounded_water_level_fill` equals the legacy resample, unbounded forward fill and resample, written out.

    Class: PRESERVED BEHAVIOUR -- the pre-refactor side is the legacy statements, not a restatement.
    What kills it: a change to the order of the mean and the fill.
    """
    operation = OPERATIONS[op_id]
    stamps = pd.date_range("2015-06-01", periods=40, freq=operation.source_step).delete([3, 4, 5, 20])
    table = _water_levels(stamps)

    legacy = table.loc[:, WATER_LEVEL_COLUMNS].resample("1min").mean().ffill()
    legacy = (
        legacy.loc[:, WATER_LEVEL_COLUMNS].resample(f"{operation.target_step / pd.Timedelta(minutes=1):.0f}min").mean()
    )

    pd.testing.assert_frame_equal(apply(operation, table, fill=unbounded_water_level_fill), legacy)


def _gridded(stamps) -> pd.DataFrame:
    """A one-column rate table named as the gridded rainfall file is."""
    frame = pd.DataFrame(
        {"rain_mean": np.arange(1.0, len(stamps) + 1)}, index=pd.DatetimeIndex(stamps, name="date_time")
    )
    return frame


def test_the_gridded_rainfall_operation_equals_the_legacy_statements_and_leaves_a_missing_hour_missing():
    """`A-3` equals the legacy asfreq and grouped forward fill on a table with a missing hour and a missing reading.

    Class: PRESERVED BEHAVIOUR -- the forward fill within the source step does not fill across a source step with no reading.
    What kills it: an unbounded fill, or a bound that lets a reading reach the next source step.
    """
    stamps = pd.date_range("2015-06-01", periods=10, freq="1h").delete([3, 4])
    table = _gridded(stamps)
    table.iloc[4, 0] = np.nan

    legacy = table.resample("5min").asfreq()
    legacy = legacy.groupby(pd.Grouper(level="date_time", freq=HOUR)).ffill()

    result = apply(OPERATIONS["A-3"], table)

    pd.testing.assert_frame_equal(result, legacy)
    assert result.loc["2015-06-01 03:00":"2015-06-01 04:55"].isna().all().all()
    assert result.loc["2015-06-01 06:00":"2015-06-01 06:55"].isna().all().all()
    assert (result.loc["2015-06-01 02:00":"2015-06-01 02:55", "rain_mean"] == 3.0).all()


def _hourly_gauge_inches(stamps) -> pd.DataFrame:
    """A table of the gauge file's `DATE` and `HPCP` columns, in inches, on local standard time stamps."""
    return pd.DataFrame({"DATE": pd.DatetimeIndex(stamps), "HPCP": np.arange(1.0, len(stamps) + 1) / 100})


def test_the_gauge_operation_with_the_pre_refactor_pad_equals_the_legacy_function():
    """`A-4` on a normalised gauge product, with the legacy pad, equals `process_ncei_data` of the legacy text.

    Class: PRESERVED BEHAVIOUR -- the legacy unit's value is reproduced when the legacy side of the pad is selected.
    Why: the legacy function converts inches to millimetres per hour and local time to UTC, the product's normalisation does
    it before the operation, and both orders agree because the zone is a fixed whole-hour offset.
    What kills it: a different pad stamp, or a normalisation that does not commute with the resample.
    """
    stamps = pd.date_range("2015-06-01 00:00", periods=30, freq="1h").delete([5, 6, 7])
    frame = _hourly_gauge_inches(stamps)
    legacy_rate, _ = _legacy_gauge_function()(frame.set_index("DATE")["HPCP"], 5)

    delivered = to_record_units(adapt_gauge_rainfall(frame, IDENTITY))
    result = apply(OPERATIONS["A-4"], delivered.values["HPCP"], end_handler=pad_with_one_zero_step)

    pd.testing.assert_series_equal(result, legacy_rate, check_names=False, check_freq=False)


def test_the_gauge_operation_drops_the_years_it_is_told_to_exclude():
    """`A-4` with `years_to_exclude` equals the legacy function given the same years, and keeps no stamp of those years.

    Class: PRESERVED BEHAVIOUR -- the exclusion applies to the result in the record's zone, as the legacy function applies it.
    What kills it: dropping the years before the resample, or in the local zone.
    """
    stamps = pd.date_range("2014-12-31 17:00", periods=12, freq="1h")
    frame = _hourly_gauge_inches(stamps)
    legacy_rate, _ = _legacy_gauge_function()(frame.set_index("DATE")["HPCP"], 5, [2014])

    delivered = to_record_units(adapt_gauge_rainfall(frame, IDENTITY))
    result = apply(
        OPERATIONS["A-4"], delivered.values["HPCP"], end_handler=pad_with_one_zero_step, years_to_exclude=[2014]
    )

    pd.testing.assert_series_equal(result, legacy_rate, check_names=False, check_freq=False)
    assert 2014 not in set(result.index.year)
    assert len(result) < len(apply(OPERATIONS["A-4"], delivered.values["HPCP"], end_handler=pad_with_one_zero_step))


def test_the_current_gauge_pad_writes_nothing_after_the_last_source_step_and_the_legacy_pad_writes_a_zero():
    """The current side ends at the last source step holding the last reading; the legacy side adds a zero after it.

    Class: NEW CAPABILITY -- the zero the legacy pad writes is a reading no gauge recorded, so it is the pre-refactor side.
    What kills it: a current side that still appends a zero step, or one that stops at the last reading's own step.
    """
    series = pd.Series([2.0, 4.0], index=pd.date_range("2015-06-01 00:00", periods=2, freq="1h"), name="HPCP")

    current = apply(OPERATIONS["A-4"], series)
    legacy = apply(OPERATIONS["A-4"], series, end_handler=pad_with_one_zero_step)

    assert current.index.max() == pd.Timestamp("2015-06-01 01:55")
    assert (current.loc["2015-06-01 01:00":] == 4.0).all() and len(current) == 24
    assert legacy.index.max() == pd.Timestamp("2015-06-01 02:00")
    assert legacy.iloc[-1] == 0.0 and (legacy.iloc[:-1] == current).all()


def test_a_gauge_series_with_a_missing_last_reading_is_extended_with_missing_values_and_an_empty_one_is_unchanged():
    """The current pad holds the last reading even when it is missing, and leaves an empty series alone.

    Class: NEW CAPABILITY -- the pad invents no reading, so a missing last reading stays missing across its step.
    What kills it: filling the extension from the last valid reading, or raising on an empty series.
    """
    series = pd.Series([2.0, np.nan], index=pd.date_range("2015-06-01", periods=2, freq="1h"), name="HPCP")

    extended = extend_to_last_source_step(series, HOUR, RADAR)

    assert len(extended) == 2 + 11 and extended.iloc[2:].isna().all()
    assert extended.name == "HPCP"
    empty = series.iloc[:0]
    assert extend_to_last_source_step(empty, HOUR, RADAR).empty
    assert extend_to_last_source_step(series, RADAR, RADAR).equals(series)


def _two_dry_runs_two_days_apart() -> pd.Series:
    """Two two-hour runs of five-minute readings, two days apart, as absent rows."""
    first = pd.date_range("2013-01-01 00:00", periods=24, freq="5min")
    second = pd.date_range("2013-01-03 00:00", periods=24, freq="5min")
    stamps = first.append(second)
    return pd.Series(np.arange(len(stamps), dtype=float), index=stamps, name="surge_ft")


def test_the_nearest_hour_is_filled_from_a_reading_within_half_an_hour_and_the_legacy_form_fills_every_hour():
    """Across a two-day gap the current side leaves 45 of 50 hours missing and the legacy side leaves none.

    Class: NEW CAPABILITY -- an hour more than half the target step from any reading is missing.
    Why: the legacy statement fills an hour from the edge of a gap however far away it is.
    What kills it: a tolerance of a whole step, or none.
    """
    surge = _two_dry_runs_two_days_apart()

    current = apply(OPERATIONS["A-5"], surge)
    legacy = apply(OPERATIONS["A-5"], surge, nearest=nearest_at_any_distance)

    assert len(current) == len(legacy) == 50
    assert legacy.notna().all()
    assert current.notna().sum() == 5 and current.isna().sum() == 45
    pd.testing.assert_series_equal(current.dropna(), legacy.loc[current.dropna().index])


def test_the_nearest_reading_exactly_half_a_step_away_is_taken_and_one_further_is_not():
    """A reading half the target step away is within tolerance; a reading a minute further is missing.

    Class: NEW CAPABILITY -- the bound is half the target step, inclusive.
    What kills it: an exclusive bound, or a bound of a quarter step.
    """
    stamps = pd.DatetimeIndex(["2015-06-01 00:00", "2015-06-01 01:30", "2015-06-01 03:31"])
    series = pd.Series([1.0, 2.0, 3.0], index=stamps, name="surge_ft")

    result = nearest_within_half_step(series, HOUR)

    assert result.loc["2015-06-01 00:00"] == 1.0
    assert result.loc["2015-06-01 01:00"] == 2.0
    assert result.loc["2015-06-01 02:00"] == 2.0
    assert np.isnan(result.loc["2015-06-01 03:00"])


def test_the_nearest_operation_equals_the_legacy_statement_where_a_reading_is_within_half_a_step():
    """On a dense surge series both sides give the same hourly series, whose steps are those a resample to an hour makes.

    Class: PRESERVED BEHAVIOUR -- the legacy form `resample('h').nearest()` is the unbounded form of the current side.
    What kills it: a current side whose hourly stamps differ from the legacy resample's.
    """
    dense = pd.Series(np.arange(300, dtype=float), index=pd.date_range("2015-06-01 00:10", periods=300, freq="5min"))

    current = apply(OPERATIONS["A-5"], dense)
    legacy = dense.resample("h").nearest()

    pd.testing.assert_series_equal(current, legacy)


def test_a_missing_value_in_the_nearest_row_stays_missing():
    """When the nearest row holds a missing value the hour is missing, not filled from a farther reading.

    Class: NEW CAPABILITY -- on a dense series a gap is rows of missing values, and the nearest of them is missing.
    What kills it: dropping missing rows before the lookup.
    """
    stamps = pd.date_range("2015-06-01 00:00", periods=25, freq="5min")
    series = pd.Series(1.0, index=stamps)
    series.loc["2015-06-01 00:55":"2015-06-01 01:05"] = np.nan

    assert np.isnan(apply(OPERATIONS["A-5"], series).loc["2015-06-01 01:00"])


def test_the_per_event_mean_equals_the_legacy_groupby_resample():
    """`A-6` over a table indexed by event and time equals the legacy `groupby(level).resample(level=).mean()`.

    Class: PRESERVED BEHAVIOUR -- the mean is taken within each event, never across two events sharing an hour.
    What kills it: a mean over the whole table, or a result indexed differently.
    """
    first = pd.date_range("2015-06-01 00:00", periods=9, freq="5min")
    second = pd.date_range("2015-06-01 00:30", periods=9, freq="5min")
    index = pd.MultiIndex.from_arrays([np.repeat([1, 2], 9), first.append(second)], names=["event_id", "date_time"])
    table = pd.DataFrame({"mm_per_hr_mrms": np.arange(18.0), "mm_per_hr_aorc": np.arange(18.0) * 2}, index=index)

    legacy = table.groupby(level="event_id").resample("1h", level="date_time").mean()

    pd.testing.assert_frame_equal(apply(OPERATIONS["A-6"], table), legacy)


def test_an_operation_outside_the_table_runs_its_own_steps_in_order():
    """A declared operation that is not one of the six runs its steps: a mean over six steps of ten minutes.

    Class: NEW CAPABILITY -- the type is general over the closed methods, the table is the six the legacy code applies.
    What kills it: an `apply` that reads only the table's rows.
    """
    series = pd.Series(np.arange(12.0), index=pd.date_range("2015-06-01", periods=12, freq="5min"))
    operation = DeclaredOperation(
        "X-1", LegacyProduct.RADAR_RAINFALL, RADAR, HOUR, (ResamplingStep(Method.MEAN, HOUR),)
    )

    assert apply(operation, series).iloc[0] == series.mean()


def test_a_nearest_step_cannot_be_run_among_other_steps():
    """An operation outside the table whose step is `NEAREST` is refused by `apply`, whose nearest is a pair of its own.

    Class: NEW CAPABILITY -- one pair decides the nearest reading, so no second statement of it exists.
    What kills it: a generic nearest in the step runner that bypasses the pair.
    """
    operation = DeclaredOperation(
        "X-2", LegacyProduct.RADAR_RAINFALL, RADAR, HOUR, (ResamplingStep(Method.NEAREST, HOUR),)
    )

    with pytest.raises(ValueError):
        apply(operation, pd.Series([1.0], index=pd.DatetimeIndex(["2015-06-01"])))


def test_the_three_pairs_are_registered_with_both_sides_and_the_selection_returns_the_functions():
    """Each pair id holds a `pre_refactor` and a `current` function, and `function_for` returns the one a selection names.

    Class: NEW CAPABILITY -- a run that selects a side receives that side's function, taking the same arguments.
    What kills it: a side registered under another pair, or a pair with one side.
    """
    expected = {
        "observed-record-assembly.water-level-fill": (unbounded_water_level_fill, bounded_water_level_fill),
        "observed-record-assembly.gauge-end-pad": (pad_with_one_zero_step, extend_to_last_source_step),
        "observed-record-assembly.nearest-surge": (nearest_at_any_distance, nearest_within_half_step),
    }
    registry = pairs.registered_pairs()

    for pair, (legacy, current) in expected.items():
        assert registry[pair] == {"pre_refactor": legacy, "current": current}
        assert dispatch.function_for(pair, PRE_REFACTOR) is legacy
        assert dispatch.function_for(pair, dispatch.SideSelection()) is current


def test_the_expected_pair_count_equals_the_pairs_this_chunk_registers_with_the_input_pair():
    """The pairs registered by `source_inputs` and `alignment` are four, and the expected count says so.

    Class: NEW CAPABILITY -- the count is raised in the change that registers a pair.
    What kills it: registering a pair without raising the count, or raising it by more.
    """
    package = Path(pairs.__file__).resolve().parent
    scan = pair_scan.scan_pairs(package)
    for name in pair_scan.scanned_modules(scan, package):
        importlib.import_module(name)

    registered = {pair for pair in pairs.registered_pairs() if pair.startswith("observed-record-assembly.")}

    assert registered >= {
        "observed-record-assembly.gauge-missing-hour",
        "observed-record-assembly.water-level-fill",
        "observed-record-assembly.gauge-end-pad",
        "observed-record-assembly.nearest-surge",
    }
    assert len(pairs.registered_pairs()) == pairs.EXPECTED_PAIR_COUNT


def test_each_pair_has_one_signature_on_both_sides_and_the_default_is_the_current_side():
    """Both sides of each pair are called with the same arguments and return the same type, and `apply` defaults to current.

    Class: NEW CAPABILITY -- a run that selects either side receives the same type.
    What kills it: a side that takes another argument, or a default that is the legacy side.
    """
    hourly = _water_levels(pd.date_range("2015-06-01", periods=4, freq="1h"))
    series = pd.Series([1.0, 2.0], index=pd.date_range("2015-06-01", periods=2, freq="1h"))
    surge = _two_dry_runs_two_days_apart()

    for fill in (bounded_water_level_fill, unbounded_water_level_fill):
        assert isinstance(fill(hourly, HOUR, RADAR), pd.DataFrame)
    for end in (extend_to_last_source_step, pad_with_one_zero_step):
        assert isinstance(end(series, HOUR, RADAR), pd.Series)
    for nearest in (nearest_within_half_step, nearest_at_any_distance):
        assert isinstance(nearest(surge, HOUR), pd.Series)
    defaults = apply.__kwdefaults__
    assert defaults["fill"] is bounded_water_level_fill
    assert defaults["end_handler"] is extend_to_last_source_step
    assert defaults["nearest"] is nearest_within_half_step


def test_the_alignment_module_imports_neither_the_dispatch_module_nor_a_plotting_library():
    """`alignment.py` imports `pandas`, the pair registry and `source_inputs`, and nothing of dispatch or a plotting library.

    Class: NEW CAPABILITY -- the computing modules hold data and the figure module draws it.
    What kills it: an import of `dispatch` for the side selection, or of `matplotlib`.
    """
    tree = ast.parse(ALIGNMENT_SOURCE.read_text())
    imported = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            imported |= {alias.name.split(".")[0] for alias in node.names}
        elif isinstance(node, ast.ImportFrom) and node.module:
            imported.add(node.module)

    assert "multidriver_swg.dispatch" not in imported and "matplotlib" not in imported
    assert imported <= {
        "__future__",
        "enum",
        "collections.abc",
        "dataclasses",
        "types",
        "pandas",
        "multidriver_swg.observed_record_assembly.source_inputs",
        "multidriver_swg.pairs",
    }
    assert pd.Timedelta(minutes=1) == alignment.CARRY_STEP


def test_a_gauge_hour_with_a_missing_reading_is_not_filled_from_the_hour_before_it_on_either_side_of_the_pad():
    """A missing hourly reading leaves its own hour missing, and `A-4` equals the legacy function on such a series.

    Class: PRESERVED BEHAVIOUR -- the legacy grouping stops a fill at the source step's boundary, and the bound reproduces it.
    Why: a marked gauge hour is delivered as a missing value, so this is the series a run on the current side hands `A-4`.
    What kills it: a fill that carries the previous hour's reading into a missing reading's hour.
    """
    stamps = pd.date_range("2015-06-01 00:00", periods=12, freq="1h")
    frame = _hourly_gauge_inches(stamps)
    frame.loc[7, "HPCP"] = np.nan
    legacy_rate, _ = _legacy_gauge_function()(frame.set_index("DATE")["HPCP"], 5)

    delivered = to_record_units(adapt_gauge_rainfall(frame, IDENTITY))
    result = apply(OPERATIONS["A-4"], delivered.values["HPCP"], end_handler=pad_with_one_zero_step)

    pd.testing.assert_series_equal(result, legacy_rate, check_names=False, check_freq=False)
    assert result.loc["2015-06-01 12:00":"2015-06-01 12:55"].isna().all()
