"""Independent tests of the two alignment registrations on a pre-refactor selection.

The equivalence tests compare each registered callable with its unit's lift on the committed fixtures, which hold no
gap in a water-level record, no gap in a rainfall record that carries no marked hour, and no reading in the excluded
year. These tests check what those cannot: that every pair on a unit's path is fetched through the dispatcher on a
pre-refactor selection and handed to the operation that takes it, that no side of a pair is named directly, and that the
registered output equals the legacy statements, run through the unit's own lift, on inputs the fixtures do not hold.
Each expectation is the legacy text's own result or a count of the dispatcher's lookups, never the callable under test.
"""

from __future__ import annotations

import ast
import copy
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

from multidriver_swg import dispatch
from multidriver_swg.dispatch import SideSelection
from tests.correspondence import compare, lift
from tests.equivalence import _support
from tests.registrations import observed_record_assembly as registration

ROOT = Path(__file__).resolve().parents[2]
REGISTRATION_SOURCE = ROOT / "tests" / "registrations" / "observed_record_assembly.py"
LOADING_CELL = "_b2_event_selection.py:25-87"
NCEI_PROCESSOR = "_utils.py:1990-2016"
MARKER_PAIR = "observed-record-assembly.gauge-missing-hour"
FILL_PAIR = "observed-record-assembly.water-level-fill"
PAD_PAIR = "observed-record-assembly.gauge-end-pad"
SIDE_FUNCTIONS = {
    "bounded_water_level_fill",
    "unbounded_water_level_fill",
    "extend_to_last_source_step",
    "pad_with_one_zero_step",
    "nearest_within_half_step",
    "nearest_at_any_distance",
}
CLOSE = compare.Tolerance(rtol=1e-9, atol=0.0)
HOUR = pd.Timedelta(hours=1)
SIX_MINUTES = pd.Timedelta(minutes=6)
RADAR_STEP = pd.Timedelta(minutes=5)


def _callable(unit: str):
    """The function the registration module registered for `unit`."""
    return registration._REGISTERED_UNITS[unit]


def _inputs(unit: str) -> dict:
    """The committed fixtures of `unit`'s lift, freshly loaded."""
    return _support.load_inputs(_support.find_declaration(unit))


def _legacy_on(monkeypatch, unit: str, inputs: dict):
    """The unit's lift value when it is run on `inputs` in place of its committed fixtures."""
    declaration = _support.find_declaration(unit)
    monkeypatch.setattr(lift, "_load", lambda _declaration: copy.deepcopy(inputs))
    return lift.run_lift(declaration)


def _assert_same_as_legacy(monkeypatch, unit: str, inputs: dict) -> None:
    """The registered callable on `inputs` equals the legacy statements on a copy of them, within the suite's tolerance."""
    reference = _legacy_on(monkeypatch, unit, inputs)
    value = _callable(unit)(None, copy.deepcopy(inputs))
    compare.assert_equivalent(value, reference, CLOSE)


class _Recorder:
    """Stands in for the registration module's `function_for`: the real dispatcher, with each lookup and call recorded."""

    def __init__(self):
        self.lookups: list[tuple[str, SideSelection]] = []
        self.calls: list[tuple[str, tuple]] = []

    def __call__(self, pair, selection):
        self.lookups.append((pair, selection))
        real = dispatch.function_for(pair, selection)

        def recorded(*args):
            self.calls.append((pair, args))
            return real(*args)

        return recorded


def _recording(monkeypatch) -> _Recorder:
    recorder = _Recorder()
    monkeypatch.setattr(registration, "function_for", recorder)
    return recorder


# ---- committed inputs ----


def test_the_two_units_are_registered_once_each():
    """The registration module holds a callable for each of the two units."""
    assert LOADING_CELL in registration._REGISTERED_UNITS
    assert NCEI_PROCESSOR in registration._REGISTERED_UNITS


# ---- the registration module as text ----


def _tree() -> ast.Module:
    return ast.parse(REGISTRATION_SOURCE.read_text(encoding="utf-8"))


def test_no_side_of_any_pair_is_imported_or_named_in_the_registration_module():
    """A side function reaches a registered callable only through the dispatcher, so no side is chosen by name here."""
    imported = {alias.name for node in ast.walk(_tree()) if isinstance(node, ast.ImportFrom) for alias in node.names}
    named = {node.id for node in ast.walk(_tree()) if isinstance(node, ast.Name)} | {
        node.attr for node in ast.walk(_tree()) if isinstance(node, ast.Attribute)
    }
    assert not (imported | named) & SIDE_FUNCTIONS


def test_the_registration_module_names_a_product_key_only_under_the_fixture_domain():
    """The module adds no key of an estate: every `PathKey.parse` literal belongs to the fixture domain."""
    keys = [
        node.args[0].value
        for node in ast.walk(_tree())
        if isinstance(node, ast.Call)
        and isinstance(node.func, ast.Attribute)
        and node.func.attr == "parse"
        and isinstance(node.args[0], ast.Constant)
    ]
    assert keys
    assert all(key.startswith("fixture.") for key in keys)


# ---- the pairs on each unit's path ----


def test_the_loading_cell_fetches_three_pairs_through_the_dispatcher_on_the_pre_refactor_selection(monkeypatch):
    """Exactly the marker pair, the fill pair and the pad pair are looked up, each on a default pre-refactor selection."""
    recorder = _recording(monkeypatch)
    _callable(LOADING_CELL)(None, _inputs(LOADING_CELL))
    assert sorted(pair for pair, _ in recorder.lookups) == sorted([MARKER_PAIR, FILL_PAIR, PAD_PAIR])
    for _, selection in recorder.lookups:
        assert selection.default_side == "pre_refactor"
        assert not dict(selection.per_pair)


def test_the_loading_cell_hands_each_fetched_side_to_the_operation_that_takes_it(monkeypatch):
    """The marker side sees the gauge once, the fill side both water-level products, the pad side the gauge once."""
    recorder = _recording(monkeypatch)
    _callable(LOADING_CELL)(None, _inputs(LOADING_CELL))
    by_pair = {}
    for pair, args in recorder.calls:
        by_pair.setdefault(pair, []).append(args)
    assert len(by_pair[MARKER_PAIR]) == 1
    assert isinstance(by_pair[MARKER_PAIR][0][0], pd.Series)
    assert sorted((args[1], args[2]) for args in by_pair[FILL_PAIR]) == sorted(
        [(SIX_MINUTES, RADAR_STEP), (HOUR, RADAR_STEP)]
    )
    assert all(isinstance(args[0], pd.DataFrame) for args in by_pair[FILL_PAIR])
    assert len(by_pair[FILL_PAIR]) == 2
    assert [(args[1], args[2]) for args in by_pair[PAD_PAIR]] == [(HOUR, RADAR_STEP)]


def test_the_ncei_processor_fetches_only_the_pad_pair_and_calls_it_once_per_case(monkeypatch):
    """The processor's path holds one pair: the pad, fetched on a pre-refactor selection, called for each of its two cases."""
    recorder = _recording(monkeypatch)
    _callable(NCEI_PROCESSOR)(None, _inputs(NCEI_PROCESSOR))
    assert [pair for pair, _ in recorder.lookups] == [PAD_PAIR]
    assert recorder.lookups[0][1].default_side == "pre_refactor"
    assert [pair for pair, _ in recorder.calls] == [PAD_PAIR, PAD_PAIR]
    assert all(args[1:] == (HOUR, RADAR_STEP) for _, args in recorder.calls)


# ---- inputs the fixtures do not hold ----


def _hourly_frame(hours: list[str], values: list[float]) -> pd.DataFrame:
    return pd.DataFrame({"DATE": pd.to_datetime(hours), "HPCP": values})


def _wl_hourly_without(hours: list[str]) -> pd.DataFrame:
    frame = _inputs(LOADING_CELL)["ora_wl_hourly"]
    return frame.drop(index=pd.to_datetime(hours))


def test_the_loading_cell_carries_a_water_level_across_a_gap_of_hours_as_the_legacy_cell_does(monkeypatch):
    """A gap of three hours in the hourly record and of an hour and a half in the 6-minute one: the legacy fill is unbounded."""
    inputs = _inputs(LOADING_CELL)
    inputs["ora_wl_hourly"] = _wl_hourly_without(["2015-06-01 02:00", "2015-06-01 03:00", "2015-06-01 04:00"])
    six_minute = inputs["ora_wl_6min"]
    inputs["ora_wl_6min"] = six_minute.loc[
        (six_minute.index < "2015-06-01 01:00") | (six_minute.index >= "2015-06-01 02:30")
    ]
    _assert_same_as_legacy(monkeypatch, LOADING_CELL, inputs)


def test_the_loading_cell_leaves_a_marked_gauge_hour_as_zero_where_the_legacy_cell_does(monkeypatch):
    """The marked hour is a zero in the series the cell returns and in the rates built from it, on a marker in two places."""
    inputs = _inputs(LOADING_CELL)
    inputs["ora_hourly_ncei"] = _hourly_frame(
        [f"2015-06-01 {hour:02d}:00" for hour in range(7)], [0.29, 999.99, 0.0, 0.16, 999.99, 0.21, 0.04]
    )
    value = _callable(LOADING_CELL)(None, copy.deepcopy(inputs))
    assert value["s_rainfall_ncei_hourly_in__HPCP"].to_numpy().tolist() == [0.29, 0.0, 0.0, 0.16, 0.0, 0.21, 0.04]
    _assert_same_as_legacy(monkeypatch, LOADING_CELL, inputs)


def test_the_loading_cell_follows_the_legacy_cell_over_absent_gauge_and_gridded_hours(monkeypatch):
    """With no marked hour a gauge may hold absent rows, and so may the gridded record: no reading is carried over a gap."""
    inputs = _inputs(LOADING_CELL)
    inputs["ora_hourly_ncei"] = _hourly_frame(
        [f"2015-06-01 {hour:02d}:00" for hour in (0, 1, 4, 5, 6)], [0.29, 0.1, 0.16, 0.21, 0.04]
    )
    gridded = inputs["ora_aorc"]
    inputs["ora_aorc"] = gridded.drop(index=pd.to_datetime(["2015-06-01 02:00", "2015-06-01 03:00"]))
    _assert_same_as_legacy(monkeypatch, LOADING_CELL, inputs)


def test_the_loading_cell_follows_the_legacy_cell_on_a_gauge_with_whole_duplicate_rows(monkeypatch):
    """The committed gauge file ends with an earlier hour repeated; a repeat of a whole row is dropped as the legacy cell does."""
    inputs = _inputs(LOADING_CELL)
    inputs["ora_hourly_ncei"] = _hourly_frame(
        [f"2015-06-01 {hour:02d}:00" for hour in (0, 1, 2, 3, 4, 2)], [0.29, 0.1, 0.0, 0.16, 0.04, 0.0]
    )
    _assert_same_as_legacy(monkeypatch, LOADING_CELL, inputs)


def _two_year_hourly() -> pd.DataFrame:
    """Hourly readings from 2013-12-30 to 2014-01-02 at local time, with a day absent in the middle of 2013."""
    hours = pd.date_range("2013-12-30 00:00", "2014-01-02 23:00", freq="h")
    hours = hours[~((hours >= "2013-12-30 12:00") & (hours < "2013-12-31 03:00"))]
    values = np.round(np.abs(np.sin(np.arange(len(hours)))) * 0.3, 2)
    return pd.DataFrame({"DATE": hours, "HPCP": values})


def test_the_ncei_processor_drops_the_excluded_year_of_the_utc_stamps_as_the_legacy_function_does(monkeypatch):
    """Readings in two local years with a gap: the local new year falls in the UTC year before it is reached in local time."""
    _assert_same_as_legacy(monkeypatch, NCEI_PROCESSOR, {"ou_ncei_hourly": _two_year_hourly()})


def test_the_ncei_processor_excluded_case_drops_every_row_of_the_excluded_utc_year():
    """The excluded case holds no stamp of 2014 (UTC), where the included case does."""
    value = _callable(NCEI_PROCESSOR)(None, {"ou_ncei_hourly": _two_year_hourly()})
    included = pd.DatetimeIndex(value["included__rate__index"].to_numpy())
    excluded = pd.DatetimeIndex(value["excluded__rate__index"].to_numpy())
    assert (included.year == 2014).any()
    assert not (excluded.year == 2014).any()
    assert len(excluded) == int((included.year != 2014).sum())


def test_the_ncei_processor_ends_with_a_zero_reading_one_hour_after_the_last_as_the_legacy_function_does():
    """The pre-refactor pad: the last stamp is one source step after the last reading, holding a rate of zero."""
    frame = _hourly_frame([f"2013-06-01 {hour:02d}:00" for hour in range(4)], [0.1, 0.2, 0.3, 0.4])
    value = _callable(NCEI_PROCESSOR)(None, {"ou_ncei_hourly": frame})
    index = pd.DatetimeIndex(value["included__rate__index"].to_numpy())
    rates = value["included__rate__values"].to_numpy()
    assert index[-1] == pd.Timestamp("2013-06-01 09:00")  # the last reading is 03:00 local, 08:00 UTC
    assert rates[-1] == 0.0
    assert rates[-2] == pytest.approx(
        0.4 * 25.4
    )  # the last reading is carried to its hour's last radar step, 08:55 UTC
    assert (np.diff(index.to_numpy()) == np.timedelta64(5, "m")).all()
