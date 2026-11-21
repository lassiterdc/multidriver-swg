"""Independent tests of the four covered-day calendar registrations on a pre-refactor selection.

The equivalence tests compare each registered callable with its unit's lift on the committed fixtures, where the legacy
and the current form of a calendar agree. These tests check what those cannot: that every pair on a unit's path is
fetched through the dispatcher on a pre-refactor selection and fed to the unit's arithmetic, that no calendar function
is called directly, and that the registered output follows the legacy statements on inputs the fixtures do not hold.
Each expectation is derived from the legacy text or a brute-force reading of it, not from the callable under test.
"""

from __future__ import annotations

import ast
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

from multidriver_swg.dispatch import SideSelection
from tests.equivalence import _support
from tests.registrations import observed_record_assembly as registration

ROOT = Path(__file__).resolve().parents[2]
REGISTRATION_SOURCE = ROOT / "tests" / "registrations" / "observed_record_assembly.py"
PRODUCT_PAIR = "observed-record-assembly.product-calendar"
JOINT_PAIR = "observed-record-assembly.joint-calendar"
UNIT_B2 = "_b2_event_selection.py:88-94"
UNIT_B6_PREAMBLE = "_b6_simulate_from_vincop.py:1-99"
UNIT_B6_PERIODS = "_b6_simulate_from_vincop.py:356-376"
UNIT_B6_ALL = "_b6_simulate_from_vincop.py:377-383"
FIGURE_FOLDER = "sim/plots/event_occurence_simulations/"
SAVE_KEYWORDS = "[('bbox_inches', 'tight')]"
CALENDAR_FUNCTIONS = {
    "product_calendar",
    "joint_calendar",
    "product_calendar_by_index_presence",
    "joint_calendar_by_rainfall_union",
}


def _inputs(unit: str) -> dict:
    """The committed fixtures of `unit`'s lift, freshly loaded."""
    return _support.load_inputs(_support.find_declaration(unit))


def _callable(unit: str):
    """The function the registration module registered for `unit`."""
    return registration._REGISTERED_UNITS[unit]


class _Spy:
    """Stands in for the registration module's `function_for`: records every call and answers with `answers[pair]`."""

    def __init__(self, answers: dict):
        self.answers = answers
        self.calls: list[tuple[str, SideSelection]] = []
        self.arguments: list[tuple] = []

    def __call__(self, pair, selection):
        self.calls.append((pair, selection))

        def answer(*args):
            self.arguments.append((pair, args))
            return self.answers[pair](*args)

        return answer


def _day_calendar(first: str, flags: list[bool]) -> pd.Series:
    """A dense daily calendar starting on `first`."""
    return pd.Series(flags, index=pd.date_range(first, periods=len(flags), freq="D"), name="covered")


# ---- the registration module as text: what it imports and what it calls ----


def _tree() -> ast.Module:
    return ast.parse(REGISTRATION_SOURCE.read_text(encoding="utf-8"))


def test_the_registration_module_names_no_calendar_function_of_either_side():
    """No calendar function is imported or called by name, so no side is chosen outside the dispatcher.

    Killed by: calling `product_calendar` or `joint_calendar` (a current-side run) or importing the pre-refactor
    functions to call them directly.
    """
    tree = _tree()
    imported = {alias.name for node in ast.walk(tree) if isinstance(node, ast.ImportFrom) for alias in node.names}
    called = {
        node.func.id if isinstance(node.func, ast.Name) else node.func.attr
        for node in ast.walk(tree)
        if isinstance(node, ast.Call) and isinstance(node.func, ast.Name | ast.Attribute)
    }
    assert not (imported | called) & CALENDAR_FUNCTIONS


def test_every_dispatcher_lookup_names_a_calendar_pair_and_a_default_pre_refactor_selection():
    """Each `function_for` call of the module names one of the two calendar pairs and passes the pre-refactor selection."""
    tree = _tree()
    selection_constants = {
        target.id
        for node in tree.body
        if isinstance(node, ast.Assign)
        for target in node.targets
        if isinstance(target, ast.Name)
        and isinstance(node.value, ast.Call)
        and getattr(node.value.func, "id", None) == "SideSelection"
        and [(k.arg, getattr(k.value, "value", None)) for k in node.value.keywords]
        == [("default_side", "pre_refactor")]
    }
    lookups = [n for n in ast.walk(tree) if isinstance(n, ast.Call) and getattr(n.func, "id", None) == "function_for"]
    assert lookups, "the module never asks the dispatcher for a function"
    for lookup in lookups:
        selection = lookup.args[1]
        assert isinstance(selection, ast.Name) and selection.id in selection_constants
    assert registration.PRODUCT_CALENDAR_PAIR == PRODUCT_PAIR and registration.JOINT_CALENDAR_PAIR == JOINT_PAIR
    assert SideSelection(default_side="pre_refactor") == registration.PRE_REFACTOR
    assert not dict(registration.PRE_REFACTOR.per_pair)


def test_the_four_units_are_registered_once_each():
    """The registration module holds a callable for each of the four units."""
    for unit in (UNIT_B2, UNIT_B6_PREAMBLE, UNIT_B6_PERIODS, UNIT_B6_ALL):
        assert unit in registration._REGISTERED_UNITS


# ---- _b2:88-94 ----


def test_the_dates_with_data_cell_asks_for_the_product_calendar_pair_only_and_on_the_pre_refactor_selection(
    monkeypatch,
):
    """One lookup, of `product-calendar`, on a default pre-refactor selection; its answer becomes the output."""
    inputs = _inputs(UNIT_B2)
    canned = _day_calendar("2020-05-01", [True, False, True])
    spy = _Spy({PRODUCT_PAIR: lambda values, columns: canned})
    monkeypatch.setattr(registration, "function_for", spy)
    result = _callable(UNIT_B2)(None, inputs)
    assert spy.calls == [(PRODUCT_PAIR, SideSelection(default_side="pre_refactor"))]
    assert list(pd.to_datetime(result["date"].to_numpy())) == list(canned.index)
    assert result["valid"].to_numpy().tolist() == [True, False, True]


def test_the_dates_with_data_cell_reads_a_day_holding_only_missing_values_as_having_data():
    """The legacy predicate reads the index: a day whose only reading is missing is still flagged, and a gap day is not.

    Killed by: running the current side (a day with no reading is not covered) in place of the pre-refactor one.
    """
    stamps = pd.DatetimeIndex(["2016-03-01 05:00", "2016-03-01 17:00", "2016-03-02 08:00", "2016-03-04 09:00"])
    series = pd.Series([1.0, 2.0, np.nan, 3.0], index=stamps)
    result = _callable(UNIT_B2)(None, {"ora_dated_series": series})
    days = list(pd.to_datetime(result["date"].to_numpy()))
    assert days == list(pd.date_range("2016-03-01", "2016-03-04", freq="D"))
    assert result["valid"].to_numpy().tolist() == [True, True, False, True]


@pytest.mark.parametrize("seed", range(5))
def test_the_dates_with_data_cell_matches_the_legacy_function_text_on_random_series(seed):
    """Row-by-row reading of the legacy function: every date from first to last, flagged when the index holds it."""
    rng = np.random.default_rng(seed)
    stamps = pd.DatetimeIndex(
        pd.Timestamp("2018-01-01") + pd.to_timedelta(np.sort(rng.integers(0, 30 * 24 * 60, size=12)), unit="min")
    )
    series = pd.Series(np.where(rng.random(12) < 0.4, np.nan, rng.normal(size=12)), index=stamps)
    result = _callable(UNIT_B2)(None, {"ora_dated_series": series})
    present = {s.date() for s in stamps}
    expected_days = pd.date_range(min(present), max(present))
    assert list(pd.to_datetime(result["date"].to_numpy())) == list(expected_days)
    assert result["valid"].to_numpy().tolist() == [d.date() in present for d in expected_days]


# ---- _b6:1-99 ----


def _preamble_with_canned_calendars(monkeypatch):
    """Run the preamble callable with the dispatcher answering canned calendars, keyed on the table's length."""
    inputs = _inputs(UNIT_B6_PREAMBLE)
    radar_rows = len(inputs["ora_mrms"])
    gridded_rows = len(inputs["ora_aorc"])
    water_level_rows = len(inputs["ora_wl_6min"])
    assert len({radar_rows, gridded_rows, water_level_rows}) == 3
    by_rows = {
        radar_rows: _day_calendar("2015-06-01", [True, False, True, True]),
        gridded_rows: _day_calendar("2015-06-02", [True, True, False, True]),
        water_level_rows: _day_calendar("2015-06-01", [True, True, True, False, True]),
    }
    joint_answer = _day_calendar("2015-06-01", [False, True, False, False, True])
    spy = _Spy(
        {
            PRODUCT_PAIR: lambda values, columns: by_rows[len(values)],
            JOINT_PAIR: lambda rainfall, water_level: joint_answer,
        }
    )
    monkeypatch.setattr(registration, "function_for", spy)
    result = _callable(UNIT_B6_PREAMBLE)(None, inputs)
    return inputs, by_rows, joint_answer, spy, result, (radar_rows, gridded_rows, water_level_rows)


def test_the_preamble_fetches_the_product_pair_three_times_and_the_joint_pair_once_on_the_pre_refactor_selection(
    monkeypatch,
):
    """Three `product-calendar` lookups (radar, gridded, water level) then one `joint-calendar`, all pre-refactor."""
    *_, spy, _, _ = _preamble_with_canned_calendars(monkeypatch)
    selection = SideSelection(default_side="pre_refactor")
    assert sorted(spy.calls, key=lambda c: c[0]) == [(JOINT_PAIR, selection)] + [(PRODUCT_PAIR, selection)] * 3


def test_the_preamble_passes_the_joint_function_the_radar_and_gridded_calendars_and_the_water_level_calendar(
    monkeypatch,
):
    """The joint legacy form receives exactly the three fetched calendars, rainfall ones keyed radar and gridded."""
    _, by_rows, _, spy, _, (radar_rows, gridded_rows, water_level_rows) = _preamble_with_canned_calendars(monkeypatch)
    (rainfall, water_level) = next(args for pair, args in spy.arguments if pair == JOINT_PAIR)
    assert set(rainfall) == {"radar", "gridded"}
    assert rainfall["radar"].equals(by_rows[radar_rows])
    assert rainfall["gridded"].equals(by_rows[gridded_rows])
    assert water_level.equals(by_rows[water_level_rows])


def test_the_preamble_takes_each_day_list_from_the_covered_days_of_its_legacy_calendar(monkeypatch):
    """Each date series holds the covered days of its calendar, labelled and named as the legacy cell names them."""
    *_, result, _ = _preamble_with_canned_calendars(monkeypatch)

    def days(name):
        return [pd.Timestamp(d) for d in result[f"{name}__date"].to_numpy()]

    assert days("mrms_rain_dates") == [
        pd.Timestamp("2015-06-01"),
        pd.Timestamp("2015-06-03"),
        pd.Timestamp("2015-06-04"),
    ]
    assert days("aorc_rain_dates") == [
        pd.Timestamp("2015-06-02"),
        pd.Timestamp("2015-06-03"),
        pd.Timestamp("2015-06-05"),
    ]
    assert days("all_rain_dates") == [pd.Timestamp(f"2015-06-0{d}") for d in (1, 2, 3, 4, 5)]
    assert days("wlevel_dates") == [pd.Timestamp(f"2015-06-0{d}") for d in (1, 2, 3, 5)]
    assert [
        str(result[f"{n}__name"].item())
        for n in ("mrms_rain_dates", "aorc_rain_dates", "all_rain_dates", "wlevel_dates")
    ] == [
        "mrms_rain_data",
        "aorc_rain_data",
        "all_rain_data",
        "wlevel_data",
    ]
    assert set(result["mrms_rain_dates__value"].to_numpy().tolist()) == {"rain"}
    assert set(result["wlevel_dates__value"].to_numpy().tolist()) == {"wlevel"}
    rain_index = [pd.Timestamp(d) for d in result["idx_valid_rainfall__index"].to_numpy()]
    assert rain_index == days("all_rain_dates")


def test_the_preamble_takes_its_valid_dates_from_the_joint_calendar_it_fetched_not_from_its_own_arithmetic(monkeypatch):
    """The valid-date index is the covered days of the joint answer (here unlike any intersection of the canned days)."""
    *_, result, _ = _preamble_with_canned_calendars(monkeypatch)
    valid = [pd.Timestamp(d) for d in result["idx_valid_dates__index"].to_numpy()]
    assert valid == [pd.Timestamp("2015-06-02"), pd.Timestamp("2015-06-05")]


def test_the_preamble_table_of_valid_dates_pairs_the_rain_and_water_level_labels_by_day(monkeypatch):
    """`df_valid_dates` is the outer concatenation of the all-rain and water-level series, one row per day of either."""
    *_, result, _ = _preamble_with_canned_calendars(monkeypatch)
    assert result["df_valid_dates__all_rain_data"].to_numpy().tolist() == ["rain"] * 5
    assert result["df_valid_dates__wlevel_data"].to_numpy().tolist() == ["wlevel", "wlevel", "wlevel", "nan", "wlevel"]


def test_the_preamble_on_the_committed_fixtures_runs_the_real_legacy_pairs_and_agrees_with_the_current_days():
    """With no spy: the real pre-refactor functions run (fixtures hold every day, so legacy and current days agree)."""
    inputs = _inputs(UNIT_B6_PREAMBLE)
    result = _callable(UNIT_B6_PREAMBLE)(None, inputs)
    mrms = {pd.Timestamp(d) for d in result["mrms_rain_dates__date"].to_numpy()}
    assert mrms == {pd.Timestamp(i).normalize() for i in inputs["ora_mrms"].index}
    wlevel = {pd.Timestamp(d) for d in result["wlevel_dates__date"].to_numpy()}
    assert wlevel == {pd.Timestamp(i).normalize() for i in inputs["ora_wl_6min"].index}
    valid = {pd.Timestamp(d) for d in result["idx_valid_dates__index"].to_numpy()}
    assert valid == mrms & wlevel
    assert int(result["n_years_to_simulate"]) == 30
    assert float(result["alpha"]) == 0.05 and int(result["random_seed"]) == 24
    assert str(result["generator_type"].item()) == "RandomState"
    assert str(result["folders"].to_numpy()[0]).startswith("<tmp>/sim/plots/")


# ---- _b6:356-376 ----


def _annual_counts(n_missing: list[int]) -> pd.DataFrame:
    years = list(range(2012, 2012 + len(n_missing)))
    return pd.DataFrame(
        {
            "year": years,
            "n_missing": n_missing,
            "begin_date": [pd.Timestamp(y, 1, 1) for y in years],
            "end_date": [pd.Timestamp(y, 12, 31) for y in years],
        }
    )


def _valid_dates(missing: set[str]) -> pd.Series:
    days = pd.date_range("2012-01-01", "2016-12-31", freq="D")
    kept = [d for d in days if d.strftime("%Y-%m-%d") not in missing]
    return pd.Series(pd.DatetimeIndex(kept).to_numpy(), name="valid_date")


def test_the_rejected_periods_cell_keeps_a_period_at_the_legacy_threshold_of_ten_missing_days_and_drops_one_below_it():
    """The legacy cell skips a row when `n_missing < 10`: ten is kept, nine is not."""
    counts = _annual_counts([10, 9, 11, 0])
    result = _callable(UNIT_B6_PERIODS)(None, {"orb_annual_counts": counts, "orb_valid_dates": _valid_dates(set())})
    assert int(result["n_series"]) == 2 and int(result["n_figures"]) == 2
    assert str(result["fig00__path"].item()) == f"{FIGURE_FOLDER}rejected_time_periods_2012-01-01_to_2012-12-31.png"
    assert str(result["fig01__path"].item()) == f"{FIGURE_FOLDER}rejected_time_periods_2014-01-01_to_2014-12-31.png"


def test_the_rejected_periods_cell_follows_a_row_by_row_reading_of_the_legacy_loop():
    """Each period's series is every day from begin to end, `True` when the day is a valid date; each figure counts by month."""
    missing = {"2012-01-05", "2012-01-06", "2012-03-31", "2014-07-04", "2014-12-31"}
    counts = _annual_counts([12, 3, 21, 0, 9])
    inputs = {"orb_annual_counts": counts, "orb_valid_dates": _valid_dates(missing)}
    result = _callable(UNIT_B6_PERIODS)(None, inputs)
    kept = [row for _, row in counts.iterrows() if row["n_missing"] >= 10]
    assert int(result["n_series"]) == len(kept)
    for number, row in enumerate(kept):
        every_day = pd.date_range(row["begin_date"], row["end_date"])
        flags = [d.strftime("%Y-%m-%d") not in missing for d in every_day]
        assert [pd.Timestamp(d) for d in result[f"series{number}__date"].to_numpy()] == list(every_day)
        assert result[f"series{number}__valid"].to_numpy().tolist() == flags
        assert str(result[f"series{number}__name"].item()) == "valid_date"
        by_month = pd.Series(flags, index=every_day).groupby(every_day.month).sum()
        tag = f"fig{number:02d}"
        assert result[f"{tag}__bars"].to_numpy().tolist() == by_month.astype(float).tolist()
        assert result[f"{tag}__ticks"].to_numpy().tolist() == [str(m) for m in by_month.index]
        assert str(result[f"{tag}__kwargs"].item()) == SAVE_KEYWORDS
        expected_title = (
            f"Valid Date Observation Count by Month\n{row['begin_date'].date()} to {row['end_date'].date()}"
            f" (n_missing = {row['n_missing']})"
        )
        assert str(result[f"{tag}__title"].item()) == expected_title


def test_the_rejected_periods_cell_marks_every_day_of_a_period_valid_when_the_series_holds_them_all():
    """A full-year period whose every day is a valid date has 366 `True` days, its last day included."""
    counts = _annual_counts([15])
    result = _callable(UNIT_B6_PERIODS)(None, {"orb_annual_counts": counts, "orb_valid_dates": _valid_dates(set())})
    assert result["series0__valid"].to_numpy().all()
    assert len(result["series0__valid"]) == 366


# ---- _b6:377-383 ----


def _rejected_frame(flags_by_period: dict[int, tuple[str, list[bool]]]) -> pd.DataFrame:
    frames = []
    for period, (first, flags) in flags_by_period.items():
        stamps = pd.date_range(first, periods=len(flags), freq="D")
        frames.append(pd.DataFrame({"period": period, "date": stamps, "valid": flags}))
    return pd.concat(frames, ignore_index=True)


def test_the_all_periods_cell_charts_the_monthly_count_of_the_valid_days_of_every_period_together():
    """Legacy: concatenate the periods' valid-day series, sum by month, bar-plot; the file name and keywords are fixed."""
    frame = _rejected_frame(
        {
            0: ("2012-01-25", [True, False, True, True, False, True, True, True, True, False]),
            1: ("2014-02-20", [False, True, True, True, False, False, True, True, True, True, True]),
        }
    )
    result = _callable(UNIT_B6_ALL)(None, {"orb_rejected_valid_dates": frame})
    series = pd.Series(frame["valid"].to_numpy(), index=pd.DatetimeIndex(frame["date"]))
    by_month = series.groupby(series.index.month).sum()
    assert result["bars"].to_numpy().tolist() == by_month.astype(float).tolist()
    assert result["ticks"].to_numpy().tolist() == [str(m) for m in by_month.index]
    assert str(result["path"].item()) == f"{FIGURE_FOLDER}rejected_time_periods_all.png"
    assert str(result["kwargs"].item()) == SAVE_KEYWORDS
    assert str(result["title"].item()) == "Valid Date Observation Count by Month\nfor all rejected time periods"


def test_the_all_periods_cell_does_not_let_a_period_count_decide_the_bars():
    """The bars depend on the flagged days only: a period with all days unflagged contributes zero, not a row."""
    frame = _rejected_frame({0: ("2012-01-01", [False] * 31), 1: ("2014-01-01", [True] * 31)})
    result = _callable(UNIT_B6_ALL)(None, {"orb_rejected_valid_dates": frame})
    assert result["bars"].to_numpy().tolist() == [31.0]
