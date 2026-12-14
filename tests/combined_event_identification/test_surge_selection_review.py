"""A second, independent set of tests of the surge selection, each stating one behaviour the selection's contract names.

Every test reads the selection through its public surface: the entry point, the two sides of the surge pair and the
configuration reader. The records are built here, so no test depends on a fixture of another set.
"""

from __future__ import annotations

from typing import Any

import pandas as pd
import pytest

from multidriver_swg import dispatch
from multidriver_swg.combined_event_identification import (
    RAIN_METHODS,
    SURGE_METHODS,
    AnnualCount,
    EventDefinitionConfiguration,
    PeakKernelParameters,
    PeakThreshold,
    UnknownMethodError,
    read_configuration,
    select_surge_events,
)
from multidriver_swg.combined_event_identification.pairing import COMBINATION_RULES
from multidriver_swg.observed_record_assembly.calendar import product_calendar
from tests.combined_event_identification.test_configuration import COMMENSURABILITY_ROUTES, COMMENSURABILITY_TABLE

HOUR = pd.Timedelta(hours=1)
START = pd.Timestamp("2020-01-01 00:00")


def _record(values: list[float], step: str = "1h") -> pd.Series:
    """One surge record in feet, on the stated step, from the first instant of 2020."""
    index = pd.date_range(START, periods=len(values), freq=step, name="date_time")
    return pd.Series(values, index=index, name="surge_ft")


def _mapping(surge_extra: dict[str, Any] | None = None, *, methods: dict[str, Any] | None = None) -> dict[str, Any]:
    """A complete configuration mapping naming `peak_threshold`, with `surge_extra` replacing surge keys."""
    rain = {
        "separation": "1h",
        "inactive_level": 0.0,
        "long_event": {"treatment": "none"},
        "missing_step": "legacy",
    }
    surge: dict[str, Any] = {
        "separation": "12h",
        "inactive_level": 0.0,
        "long_event": {"treatment": "none"},
        "missing_step": "inactive",
        "method": "peak_threshold",
        "methods": methods if methods is not None else {"peak_threshold": {"threshold": 2.5}},
    }
    surge.update(surge_extra or {})
    return {"rain": rain, "surge": surge}


def _read(mapping: dict[str, Any]) -> EventDefinitionConfiguration:
    """The configuration `mapping` states, read against the real registries."""
    return read_configuration(
        {"combination": {"rule": "time_step_overlap"}, "commensurability": COMMENSURABILITY_TABLE, **mapping},
        rain_methods=RAIN_METHODS,
        surge_methods=SURGE_METHODS,
        combination_rules=COMBINATION_RULES,
        **COMMENSURABILITY_ROUTES,
    )


def _three_peaks(peaks: tuple[float, float, float]) -> pd.Series:
    """A ten-day hourly record holding three isolated one-step surges whose peaks are `peaks`."""
    values = [0.0] * 240
    for at, peak in zip((10, 60, 120), peaks, strict=True):
        values[at] = peak
    return _record(values)


def _covered(days: int) -> pd.Series:
    """The covered-day calendar of a product holding a reading on each of `days` days."""
    index = pd.date_range("2019-01-01", periods=days, freq="D")
    return product_calendar(pd.DataFrame({"surge_ft": 1.0}, index=index), ("surge_ft",))


def test_an_annual_count_keeps_exactly_the_number_of_events_it_counts_when_peaks_tie():
    """One event per year over two covered years keeps two events, even when the three peaks are all equal."""
    configuration = _read(_mapping({"method": "annual_rate", "methods": {"annual_rate": {"events_per_year": 1.0}}}))

    selection = select_surge_events(
        _three_peaks((4.0, 4.0, 4.0)), configuration, "gauge", dispatch.SideSelection(), calendar=_covered(731)
    )

    assert len(selection.result.events) == 2, "the count keeps two events, and a tie at its level keeps a third"


def test_a_configuration_naming_a_surge_method_no_registry_holds_is_refused_as_an_unknown_method():
    """A run that names `largest` is refused with `UnknownMethodError`, with its table or without one."""
    with pytest.raises(UnknownMethodError):
        _read(_mapping({"method": "largest"}))


def test_a_configuration_holds_the_surge_method_tables_it_read_as_read_only():
    """The configuration is frozen, so the table of parameters it holds cannot be edited after it is read."""
    configuration = _read(_mapping())

    with pytest.raises(TypeError):
        configuration.surge_method_parameters["peak_threshold"] = PeakKernelParameters(  # type: ignore[index]
            stop_rule=PeakThreshold(1000.0)
        )


def test_a_caller_input_named_parameters_is_neither_dropped_nor_obeyed_by_halves():
    """The parameters a caller hands in are refused, or they are the ones the selection reports it ran with."""
    handed = PeakKernelParameters(stop_rule=PeakThreshold(1000.0))

    try:
        selection = select_surge_events(
            _three_peaks((3.0, 4.0, 2.0)), _read(_mapping()), "gauge", dispatch.SideSelection(), parameters=handed
        )
    except ValueError:
        return

    assert selection.result.parameters == handed


def test_an_event_whose_peak_equals_the_threshold_is_kept():
    """A peak that reaches the level exactly reaches it."""
    configuration = _read(_mapping({"methods": {"peak_threshold": {"threshold": 3.0}}}))

    selection = select_surge_events(_three_peaks((3.0, 4.0, 2.0)), configuration, "gauge", dispatch.SideSelection())

    assert len(selection.result.events) == 2


@pytest.mark.parametrize("side", [dispatch.SideSelection(), dispatch.SideSelection(default_side="pre_refactor")])
def test_a_six_minute_record_selects_its_one_event_on_either_side(side):
    """The legacy record is on a six-minute step, and one surge of it is one event holding its peak."""
    values = [0.0] * 2400
    values[1000:1010] = [1.0, 2.0, 2.6, 3.0, 3.4, 4.0, 3.5, 3.0, 2.5, 1.0]
    record = _record(values, step="6min")

    selection = select_surge_events(record, _read(_mapping()), "gauge", side)

    assert len(selection.result.events) == 1
    (label,) = selection.result.statistics.events
    key = selection.result.statistics.keys[0]
    assert selection.result.statistics.value(label, key) == pytest.approx(4.0)


def test_the_two_sides_agree_on_the_one_event_of_a_record_stating_it_once():
    """The pair's sides are two readings of one selection: on a clean record both keep the same peak."""
    record = _three_peaks((3.0, 4.0, 2.0))
    configuration = _read(_mapping())

    current = select_surge_events(record, configuration, "gauge", dispatch.SideSelection())
    legacy = select_surge_events(record, configuration, "gauge", dispatch.SideSelection(default_side="pre_refactor"))

    def peaks(selection) -> list[float]:
        stats = selection.result.statistics
        return sorted(stats.value(label, stats.keys[0]) for label in stats.events)

    assert peaks(current) == peaks(legacy)


def test_a_covered_day_calendar_is_copied_so_a_caller_cannot_edit_the_count():
    """The count's calendar is its own, so the caller's later edit does not move the years."""
    calendar = _covered(731)
    rule = AnnualCount(1.0, calendar)
    calendar.iloc[:] = False

    assert rule.events() == 2


def test_a_calendar_covering_no_day_is_refused_rather_than_divided_by():
    """A covered-day calendar of days none of which is covered counts no years, and the count says so by name."""
    configuration = _read(_mapping({"method": "annual_rate", "methods": {"annual_rate": {"events_per_year": 1.0}}}))
    calendar = _covered(10)
    calendar[:] = False

    try:
        select_surge_events(
            _three_peaks((3.0, 4.0, 2.0)), configuration, "gauge", dispatch.SideSelection(), calendar=calendar
        )
    except ZeroDivisionError:
        pytest.fail("a calendar with no covered day divided the count by zero years")
    except ValueError:
        return


def test_a_method_named_with_no_table_and_no_registry_entry_is_an_unknown_method():
    """`largest` with no table beside it is refused as an unknown method, the error an absent name draws too."""
    mapping = _mapping({"method": "largest"})
    del mapping["surge"]["methods"]

    with pytest.raises(UnknownMethodError):
        _read(mapping)
