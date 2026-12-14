"""A second, independent set of tests of the independence rule and the fit-sample separation.

Nothing here is derived from the first set of tests. Each test states the behaviour in plain words and builds its own
series from literal values, so a reader can check the expected events by counting steps.
"""

from __future__ import annotations

import ast
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd
import pytest

from multidriver_swg import combined_event_identification as package
from multidriver_swg.combined_event_identification import (
    Event,
    fit_sample_separation,
    independent_events,
    read_configuration,
)
from multidriver_swg.combined_event_identification.pairing import COMBINATION_RULES
from tests.combined_event_identification.test_configuration import COMMENSURABILITY_ROUTES, COMMENSURABILITY_TABLE

PACKAGE_DIRECTORY = Path(package.__file__).parent
T0 = pd.Timestamp("2020-01-01 00:00")
NAN = np.nan


def _table(**changes: Any) -> dict[str, Any]:
    """One variable's table with a 12-hour separation, a zero level, whole long events and inactive missing steps."""
    table: dict[str, Any] = {
        "separation": "12h",
        "inactive_level": 0.0,
        "long_event": {"treatment": "none"},
        "missing_step": "inactive",
    }
    table.update(changes)
    return table


def _definition(variable: str = "rain", **changes: Any):
    """The `VariableDefinition` of `variable` read from a complete mapping whose table for it carries `changes`."""
    mapping = {"rain": _table(), "surge": _table()}
    mapping[variable] = _table(**changes)
    configuration = read_configuration(
        {"combination": {"rule": "time_step_overlap"}, "commensurability": COMMENSURABILITY_TABLE, **mapping},
        rain_methods={},
        surge_methods={},
        combination_rules=COMBINATION_RULES,
        **COMMENSURABILITY_ROUTES,
    )
    return getattr(configuration, variable)


def _series(values: list[float], freq: str = "1h", start: pd.Timestamp = T0) -> pd.Series:
    """`values` on an index that begins at `start` and steps by `freq`."""
    return pd.Series(values, index=pd.date_range(start, periods=len(values), freq=freq), dtype=float)


def _hours(first: int, after_last: int) -> Event:
    """The event that starts `first` hours after the origin and ends `after_last` hours after it."""
    return Event(T0 + pd.Timedelta(hours=first), T0 + pd.Timedelta(hours=after_last))


# Where one event ends and the next begins -----------------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("dry_hours", "event_count"),
    [(0, 1), (1, 1), (11, 1), (12, 2), (13, 2), (30, 2)],
)
def test_two_wet_runs_are_one_event_until_the_dry_stretch_reaches_the_separation(dry_hours, event_count):
    """The boundary sits exactly at the separation: 11 dry hours join, 12 split, at a 12-hour separation."""
    series = _series([2.0, 3.0] + [0.0] * dry_hours + [4.0])

    assert len(independent_events(series, _definition())) == event_count


def test_the_events_span_first_active_step_to_the_end_of_the_last_one():
    """Start is the first active step's stamp and end is the instant after the last active step."""
    series = _series([0.0, 0.0, 1.0, 0.0, 2.0, 0.0, 0.0])

    assert independent_events(series, _definition()) == (_hours(2, 5),)


def test_a_series_with_no_active_step_holds_no_event():
    """All steps at or below the level: nothing."""
    assert independent_events(_series([0.0] * 30), _definition()) == ()


def test_a_step_exactly_at_the_inactive_level_is_inactive_and_one_above_it_is_active():
    """Inactive is at or below the level."""
    series = _series([1.5, 1.6, 1.5])

    assert independent_events(series, _definition(inactive_level=1.5)) == (_hours(1, 2),)


def test_each_variable_follows_its_own_separation_in_one_configuration():
    """Rain at 12 hours and surge at 4 hours read the same series into different numbers of events."""
    mapping = {"rain": _table(separation="12h"), "surge": _table(separation="4h")}
    configuration = read_configuration(
        {"combination": {"rule": "time_step_overlap"}, "commensurability": COMMENSURABILITY_TABLE, **mapping},
        rain_methods={},
        surge_methods={},
        combination_rules=COMBINATION_RULES,
        **COMMENSURABILITY_ROUTES,
    )
    series = _series([1.0] + [0.0] * 6 + [1.0])

    assert len(independent_events(series, configuration.rain)) == 1
    assert len(independent_events(series, configuration.surge)) == 2


def test_events_come_back_in_time_order_as_a_tuple_of_events():
    """The return value is a tuple of `Event`, ascending."""
    series = _series([1.0] + [0.0] * 12 + [1.0] + [0.0] * 12 + [1.0])
    result = independent_events(series, _definition())

    assert isinstance(result, tuple)
    assert all(isinstance(event, Event) for event in result)
    assert list(result) == sorted(result, key=lambda event: event.start)
    assert len(result) == 3


# The record's own step ----------------------------------------------------------------------------------------------------


def test_a_gap_the_index_omits_counts_as_missing_steps_not_as_one_step():
    """Two wet stamps 13 hours apart with no stamp between them hold 12 missing steps between them."""
    series = _series([1.0, 1.0] + [0.0] * 12 + [1.0])
    omitted = series.drop(series.index[2:14])

    assert len(omitted) == 3
    assert len(independent_events(omitted, _definition(missing_step="inactive"))) == 2
    assert len(independent_events(omitted, _definition(missing_step="neither"))) == 1


def test_a_half_hourly_series_is_measured_in_its_own_steps():
    """A 12-hour separation over 30-minute steps means 24 dry steps, and 23 do not split."""
    short = _series([1.0] + [0.0] * 23 + [1.0], freq="30min")
    long = _series([1.0] + [0.0] * 24 + [1.0], freq="30min")

    assert len(independent_events(short, _definition())) == 1
    assert len(independent_events(long, _definition())) == 2


def test_a_timezone_aware_index_keeps_its_zone_on_the_events():
    """Events are stamped on the series' own index."""
    series = _series([1.0, 0.0, 0.0, 1.0])
    series.index = series.index.tz_localize("UTC")

    events = independent_events(series, _definition(separation="2h"))

    assert [event.start.tz is not None for event in events] == [True, True]
    assert len(events) == 2


def test_an_index_that_is_not_a_datetime_index_is_refused():
    """No stamps, no bounds."""
    with pytest.raises(ValueError):
        independent_events(pd.Series([1.0, 2.0]), _definition())


def test_a_repeated_stamp_is_refused():
    """The steps are in no order to be read."""
    series = pd.Series([1.0, 1.0], index=pd.DatetimeIndex([T0, T0]))

    with pytest.raises(ValueError):
        independent_events(series, _definition())


def test_the_input_series_is_left_as_it_was():
    """Restoring the grid works on a copy."""
    series = _series([1.0, 1.0, 0.0, 1.0]).drop(T0 + pd.Timedelta(hours=2))
    before = series.copy()

    independent_events(series, _definition(missing_step="neither"))

    pd.testing.assert_series_equal(series, before)


# A long event --------------------------------------------------------------------------------------------------------------


def test_a_sixty_hour_rain_event_is_whole_under_none_and_its_48_hour_largest_window_under_cut():
    """The cut window is the 48 steps whose total is largest; the rest of the event is dropped."""
    values = [1.0] * 60
    values[10:14] = [9.0, 9.0, 9.0, 9.0]  # the heavy part is early, so the best window starts at the event's start
    series = _series([0.0] + values + [0.0])

    whole = independent_events(series, _definition(long_event={"treatment": "none"}))
    cut = independent_events(series, _definition(long_event={"treatment": "cut", "length": "48h"}))

    assert whole == (_hours(1, 61),)
    assert cut == (_hours(1, 49),)


def test_the_cut_window_moves_to_where_the_total_is_largest():
    """With the heavy steps at the end of the event, the window ends there."""
    values = [1.0] * 60
    values[-3:] = [9.0, 9.0, 9.0]
    series = _series([0.0] + values + [0.0])

    cut = independent_events(series, _definition(long_event={"treatment": "cut", "length": "48h"}))

    assert cut == (_hours(13, 61),)


def test_the_earliest_window_is_kept_when_several_total_alike():
    """A flat event of 10 steps cut to 4 keeps the first four."""
    series = _series([0.0] + [2.0] * 10 + [0.0])

    cut = independent_events(series, _definition(long_event={"treatment": "cut", "length": "4h"}))

    assert cut == (_hours(1, 5),)


def test_an_event_no_longer_than_the_cut_length_is_not_changed():
    """Exactly the length, and shorter, both stay whole."""
    series = _series([0.0] + [2.0] * 4 + [0.0] * 20 + [2.0] * 3)

    cut = independent_events(series, _definition(long_event={"treatment": "cut", "length": "4h"}))

    assert cut == (_hours(1, 5), _hours(25, 28))


def test_each_long_event_is_cut_on_its_own():
    """Two long events in one series are each reduced to a window."""
    series = _series([3.0] * 6 + [0.0] * 12 + [4.0] * 6)

    cut = independent_events(series, _definition(long_event={"treatment": "cut", "length": "3h"}))

    assert cut == (_hours(0, 3), _hours(18, 21))


def test_a_cut_length_that_is_not_a_whole_number_of_steps_is_refused():
    """No window of exactly 90 minutes lies in an hourly series."""
    series = _series([1.0] * 6)

    with pytest.raises(ValueError):
        independent_events(series, _definition(long_event={"treatment": "cut", "length": "90min"}))


def test_a_surge_cut_keeps_the_window_of_the_largest_mean():
    """Over steps that are all present, the largest mean is the window the largest total picks."""
    series = _series([0.0, 1.0, 2.0, 5.0, 5.0, 1.0, 1.0, 1.0, 0.0])

    cut = independent_events(
        series, _definition("surge", inactive_level=0.5, long_event={"treatment": "cut", "length": "2h"})
    )

    assert cut == (_hours(3, 5),)


def test_a_surge_cut_ranks_windows_by_the_mean_of_the_readings_they_hold():
    """A window with two readings of 3 and two gaps has mean 3, above a window of four readings of 2."""
    series = _series([0.0, 3.0, 3.0, NAN, NAN, 2.0, 2.0, 2.0, 2.0, 0.0])

    cut = independent_events(
        series,
        _definition(
            "surge", inactive_level=0.5, long_event={"treatment": "cut", "length": "4h"}, missing_step="neither"
        ),
    )

    assert cut == (_hours(1, 5),)


def test_a_one_row_series_holding_one_active_step_is_one_event_under_a_cut_too():
    """The one event a one-row series holds is no longer than any length, so the cut leaves it as it is."""
    events = independent_events(_series([1.0]), _definition(long_event={"treatment": "cut", "length": "48h"}))

    assert len(events) == 1


# The three treatments of a missing step ----------------------------------------------------------------------------------


def _two_runs_with_thirteen_missing_between() -> pd.Series:
    """Two wet steps with 13 steps the record holds no reading for between them, and no observed dry step."""
    return _series([1.0] + [NAN] * 13 + [1.0])


@pytest.mark.parametrize(
    ("treatment", "variable", "event_count"),
    [
        ("inactive", "rain", 2),
        ("inactive", "surge", 2),
        ("neither", "rain", 1),
        ("neither", "surge", 1),
        ("legacy", "rain", 2),
        ("legacy", "surge", 1),
    ],
)
def test_the_three_treatments_read_thirteen_missing_steps_as_their_word_says(treatment, variable, event_count):
    """Inactive splits, neither joins, and legacy splits for rain and joins for surge."""
    events = independent_events(
        _two_runs_with_thirteen_missing_between(), _definition(variable, inactive_level=0.0, missing_step=treatment)
    )

    assert len(events) == event_count


@pytest.mark.parametrize("variable", ["rain", "surge"])
def test_a_shorter_missing_stretch_does_not_split_under_any_treatment(variable):
    """Eleven missing steps are under a 12-hour separation whichever way they are read."""
    series = _series([1.0] + [NAN] * 11 + [1.0])

    for treatment in ("inactive", "neither", "legacy"):
        assert len(independent_events(series, _definition(variable, missing_step=treatment))) == 1


def test_a_missing_step_is_never_an_event_and_never_extends_one():
    """Missing steps at either end of a run of activity are outside the event."""
    series = _series([NAN, NAN, 1.0, NAN, NAN])

    for treatment in ("inactive", "neither", "legacy"):
        assert independent_events(series, _definition(missing_step=treatment)) == (_hours(2, 3),)


def test_under_neither_the_observed_dry_steps_still_count_but_missing_ones_add_nothing():
    """Six dry, thirteen missing, six dry make twelve counted dry steps and split at 12 hours; five dry each do not."""
    split = _series([1.0] + [0.0] * 6 + [NAN] * 13 + [0.0] * 6 + [1.0])
    joined = _series([1.0] + [0.0] * 5 + [NAN] * 13 + [0.0] * 5 + [1.0])

    assert len(independent_events(split, _definition(missing_step="neither"))) == 2
    assert len(independent_events(joined, _definition(missing_step="neither"))) == 1


# The fit-sample separation ------------------------------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("separation", "duration", "expected"),
    [
        ("12h", "24h", "24h"),
        ("24h", "12h", "24h"),
        ("12h", "12h", "12h"),
        ("6h", "1h", "6h"),
        ("2 days", "36h", "2 days"),
    ],
)
def test_the_fit_sample_separation_is_the_larger_of_the_two(separation, duration, expected):
    """Either order, text or duration."""
    result = fit_sample_separation(separation, duration)

    assert result == pd.Timedelta(expected)
    assert isinstance(result, pd.Timedelta)
    assert fit_sample_separation(pd.Timedelta(separation), pd.Timedelta(duration)) == pd.Timedelta(expected)


@pytest.mark.parametrize("value", ["soon", "", 12, 12.0, None, True])
def test_a_separation_or_duration_that_states_no_duration_is_refused(value):
    """Text that does not parse and values of another kind are refused, in either argument."""
    with pytest.raises(ValueError):
        fit_sample_separation(value, "12h")
    with pytest.raises(ValueError):
        fit_sample_separation("12h", value)


def test_a_separation_or_duration_that_is_not_a_time_is_refused():
    """The text `NaT` parses to no instant and states no duration, so it is refused instead of returned."""
    for separation, duration in (("NaT", "24h"), ("12h", "NaT")):
        with pytest.raises(ValueError):
            fit_sample_separation(separation, duration)


# The public surface and the imports ------------------------------------------------------------------------------------------


def test_the_three_names_are_public_and_bound_in_the_package():
    """Each is in `__all__` and resolves to the module that defines it."""
    for name in ("Event", "independent_events", "fit_sample_separation"):
        assert name in package.__all__
        assert getattr(package, name).__module__ == "multidriver_swg.combined_event_identification.independence"
    assert package.__all__ == sorted(package.__all__)


def test_an_event_refuses_bounds_that_are_not_timestamps_or_that_run_backwards():
    """The type holds a start and an end, and the end is not before the start."""
    with pytest.raises(ValueError):
        Event(start="2020-01-01", end=T0)  # type: ignore[arg-type]
    with pytest.raises(ValueError):
        Event(start=T0 + pd.Timedelta(hours=1), end=T0)
    assert Event(T0, T0).start == Event(T0, T0).end


def test_an_event_is_frozen_and_compares_by_its_bounds():
    """Equal bounds, equal events; and no field can be assigned."""
    assert Event(T0, T0 + pd.Timedelta(hours=1)) == Event(T0, T0 + pd.Timedelta(hours=1))
    with pytest.raises(Exception):  # noqa: B017 - FrozenInstanceError is a subclass of AttributeError
        Event(T0, T0).start = T0  # type: ignore[misc]


def test_the_independence_module_imports_no_selection_module_and_no_other_module_of_the_project():
    """Only the configuration module of this package is read, read from the syntax tree."""
    tree = ast.parse((PACKAGE_DIRECTORY / "independence.py").read_text(encoding="utf-8"))
    imported = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            imported.update(alias.name for alias in node.names)
        elif isinstance(node, ast.ImportFrom):
            imported.add(node.module or "")

    project = {name for name in imported if name.startswith("multidriver_swg")}
    assert project == {"multidriver_swg.combined_event_identification.configuration"}


def test_no_other_module_of_the_package_repeats_the_boundary_rule():
    """Nothing else in the package computes a run of active steps; the rule is stated once."""
    others = [path for path in PACKAGE_DIRECTORY.glob("*.py") if path.name not in {"independence.py", "__init__.py"}]
    for path in others:
        assert "def independent_events" not in path.read_text(encoding="utf-8")
