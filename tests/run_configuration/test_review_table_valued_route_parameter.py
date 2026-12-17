"""Reviewer test: a table-valued route parameter read from a configuration reaches the route selection and the route function."""

from __future__ import annotations

import tomllib

import pytest

from multidriver_swg.run_configuration.main_configuration import (
    MainConfigurationError,
    TimeseriesSynthesisDecisionConfiguration,
    _timeseries_synthesis_value,
)
from multidriver_swg.timeseries_synthesis import window
from multidriver_swg.timeseries_synthesis.decisions import DECISIONS

_TOML = """
[window]
route = "legacy_per_type"

[window.parameters]
timeseries_buffer_around_peaks_h = 6.0
timeseries_buffer_before_first_rain_h = 6.0
buffer_window_raindepth_fraction_to_trigger_tserties_extension = 0.1

[window.parameters.max_length_hours_by_type]
coastal = 48.0
pluvial = 72
"""


def _entry() -> TimeseriesSynthesisDecisionConfiguration:
    (entry,) = _timeseries_synthesis_value(tomllib.loads(_TOML)).decisions
    return entry


def test_a_configured_table_valued_parameter_is_selectable_and_reaches_the_route_function() -> None:
    """Property: the reader's held form of `max_length_hours_by_type` passes the selection's declared-type check and the route reads it.

    Class: a reader whose held table is accepted by the reader but refused by the route selection (a read-only proxy is not a `dict`).
    Why it is required: the chunk's purpose is that a run can select `legacy_per_type`, which declares the parameter as `dict`.
    """
    entry = _entry()
    selection = DECISIONS.select("window", entry.route, entry.parameters)
    rule = window.legacy_per_type(selection.parameters)
    assert rule.max_length_hours_by_type == {"coastal": 48.0, "pluvial": 72.0}


def test_the_written_back_table_is_independent_of_the_held_table() -> None:
    """Property: mutating the document a record carries leaves the held read-only table unchanged.

    Class: a writer that hands out the held table itself.
    Why it is required: the record is built from the entry and must not alias configuration state.
    """
    entry = _entry()
    document = entry.to_document()["parameters"]["max_length_hours_by_type"]  # type: ignore[index]
    document["coastal"] = 1.0
    assert entry.parameters["max_length_hours_by_type"]["coastal"] == 48.0  # type: ignore[index]


def test_a_boolean_entry_is_kept_and_a_blank_key_is_refused_in_the_same_table() -> None:
    """Property: scalar entries keep their kind, and one bad key refuses the whole parameter naming the table.

    Class: a table reader that coerces entries or skips keys after the first.
    Why it is required: a silently coerced entry changes a route's setting.
    """
    entry = TimeseriesSynthesisDecisionConfiguration("window", "r", {"t": {"a": True, "b": "x"}})
    assert dict(entry.parameters["t"]) == {"a": True, "b": "x"}  # type: ignore[call-overload]
    with pytest.raises(MainConfigurationError, match=r"t"):
        TimeseriesSynthesisDecisionConfiguration("window", "r", {"t": {"a": 1.0, "": 2.0}})
