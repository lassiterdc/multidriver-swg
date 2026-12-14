"""A second, independent set of tests of the rain selection, each stating one behaviour the selection's contract names.

Every test reads the selection through its public surface: the entry point, the two sides of the rain pair and the
configuration reader. The records are built here, so no test depends on a fixture of another set.
"""

from __future__ import annotations

from typing import Any

import pandas as pd
import pytest

from multidriver_swg import dispatch
from multidriver_swg.combined_event_identification import (
    RAIN_METHODS,
    EventDefinitionConfiguration,
    SingleDurationParameters,
    Threshold,
    UnknownMethodError,
    read_configuration,
    select_rain_events,
)
from multidriver_swg.combined_event_identification.pairing import COMBINATION_RULES
from tests.combined_event_identification.test_configuration import COMMENSURABILITY_ROUTES, COMMENSURABILITY_TABLE

HOUR = pd.Timedelta(hours=1)
START = pd.Timestamp("2020-01-01 00:00")


def _record(values: list[float], step: str = "1h") -> pd.Series:
    """One rain record in millimetres per hour, on the stated step, from the first instant of 2020."""
    index = pd.date_range(START, periods=len(values), freq=step, name="date_time")
    return pd.Series(values, index=index, name="mm_per_hr")


def _mapping(
    rain_extra: dict[str, Any] | None = None, *, threshold: float = 1.0, duration: str = "1h"
) -> dict[str, Any]:
    """A complete configuration mapping naming the `single_duration` method, with `rain_extra` replacing rain keys."""
    rain: dict[str, Any] = {
        "separation": "1h",
        "inactive_level": 0.0,
        "long_event": {"treatment": "none"},
        "missing_step": "legacy",
        "method": "single_duration",
        "methods": {"single_duration": {"threshold_duration": duration, "threshold": threshold}},
    }
    rain.update(rain_extra or {})
    surge = {
        "separation": "12h",
        "inactive_level": 0.0,
        "long_event": {"treatment": "none"},
        "missing_step": "inactive",
    }
    return {"rain": rain, "surge": surge}


def _read(mapping: dict[str, Any]) -> EventDefinitionConfiguration:
    """The configuration `mapping` states, read against the real rain registry."""
    return read_configuration(
        {"combination": {"rule": "time_step_overlap"}, "commensurability": COMMENSURABILITY_TABLE, **mapping},
        rain_methods=RAIN_METHODS,
        surge_methods={},
        combination_rules=COMBINATION_RULES,
        **COMMENSURABILITY_ROUTES,
    )


def test_an_input_the_method_does_not_name_is_refused_naming_it_whole():
    """The refusal of an undeclared input names the input as the caller wrote it, not its characters one by one."""
    record = _record([0.0] * 10 + [5.0] + [0.0] * 40)

    with pytest.raises(ValueError) as refusal:
        select_rain_events(record, _read(_mapping()), "radar", dispatch.SideSelection(), bogus=1)

    assert "'bogus'" in str(refusal.value), str(refusal.value)


@pytest.mark.parametrize(
    "states_a_table", [False, True], ids=["largest-with-no-table", "largest-beside-the-real-table"]
)
def test_a_configuration_naming_a_method_no_registry_holds_is_refused_as_an_unknown_method(states_a_table):
    """A run that names `largest` is refused with `UnknownMethodError`, whichever step of reading it first fails at."""
    record = _record([0.0] * 10 + [5.0] + [0.0] * 40)
    mapping = _mapping({"method": "largest"})
    if not states_a_table:
        del mapping["rain"]["methods"]

    with pytest.raises(UnknownMethodError):
        select_rain_events(record, _read(mapping), "radar", dispatch.SideSelection())


def test_a_configuration_holds_the_method_tables_it_read_as_read_only():
    """The configuration is frozen, so the table of parameters it holds cannot be edited after it is read."""
    configuration = _read(_mapping())

    with pytest.raises(TypeError):
        configuration.rain_method_parameters["single_duration"] = SingleDurationParameters(
            threshold_duration=HOUR, stop_rule=Threshold(1000.0)
        )  # type: ignore[index]


def test_a_caller_input_named_parameters_is_neither_dropped_nor_obeyed_by_halves():
    """The parameters a caller hands in are refused, or they are the ones the selection reports it ran with."""
    record = _record([0.0] * 10 + [5.0] + [0.0] * 40)
    handed = SingleDurationParameters(threshold_duration=HOUR, stop_rule=Threshold(1000.0))

    try:
        selection = select_rain_events(record, _read(_mapping()), "radar", dispatch.SideSelection(), parameters=handed)
    except ValueError:
        return

    assert selection.result.parameters == handed, (
        "the caller's parameters were accepted and then ignored: the result states the configured ones"
    )


def test_a_half_hour_record_in_millimetres_per_hour_reads_its_window_depth_in_millimetres():
    """One 30-minute step at 10 mm/h is 5 mm, so a 1-hour window over it reads a depth of 5 mm and not 10."""
    values = [0.0] * 200
    values[50] = 10.0
    record = _record(values, step="30min")

    selection = select_rain_events(
        record, _read(_mapping(threshold=1.0, duration="1h")), "radar", dispatch.SideSelection()
    )

    assert len(selection.result.events) == 1
    (label,) = selection.result.statistics.events
    key = next(key for key in selection.result.statistics.keys if key.name == "window_depth")
    assert selection.result.statistics.value(label, key) == pytest.approx(5.0), (
        "the depth of 10 mm/h over half an hour is 5 mm, and the legacy side reads it that way"
    )
