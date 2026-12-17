"""A route parameter may be a table of text keys to plain values; the configuration reader holds it read-only and writes it back."""

from __future__ import annotations

import tomllib

import pytest

from multidriver_swg.run_configuration.main_configuration import (
    MainConfigurationError,
    TimeseriesSynthesisDecisionConfiguration,
    _timeseries_synthesis_value,
)

_TOML = """
[window]
route = "legacy_per_type"

[window.parameters]
timeseries_buffer_around_peaks_h = 6.0

[window.parameters.max_length_hours_by_type]
coastal = 48.0
pluvial = 72
"""


def test_a_table_valued_parameter_is_read_held_read_only_and_written_back() -> None:
    """Property: a parameter written as a TOML sub-table is kept as a mapping of its entries and round-trips to a plain table.

    Class: a reader that accepts only scalars and lists for a parameter.
    Why it is required: `legacy_per_type` declares `max_length_hours_by_type: dict`, so no run could select it.
    What kills it: refusing a mapping value, or writing the read-only proxy into the record.
    Second correct implementation: a dedicated field for the table beside the parameters.
    """
    loaded = _timeseries_synthesis_value(tomllib.loads(_TOML))
    (entry,) = loaded.decisions
    table = entry.parameters["max_length_hours_by_type"]
    assert dict(table) == {"coastal": 48.0, "pluvial": 72}  # type: ignore[call-overload]
    with pytest.raises(TypeError):
        table["coastal"] = 1.0  # type: ignore[index]
    written = entry.to_document()["parameters"]["max_length_hours_by_type"]  # type: ignore[index]
    assert written == {"coastal": 48.0, "pluvial": 72}
    assert type(written) is dict


@pytest.mark.parametrize(
    ("table", "fragment"),
    [
        ({"coastal": {"deeper": 1.0}}, "max_length_hours_by_type.coastal"),
        ({"coastal": [1.0]}, "max_length_hours_by_type.coastal"),
        ({"coastal": float("nan")}, "max_length_hours_by_type.coastal"),
        ({" ": 1.0}, "non-empty text"),
        ({1: 1.0}, "non-empty text"),
    ],
)
def test_a_table_valued_parameter_refuses_nesting_lists_and_bad_entries(table: dict, fragment: str) -> None:
    """Property: a table-valued parameter holds scalars under text keys only, one level deep, and names the offending entry.

    Class: a reader that lets an arbitrary structure through once a mapping is admitted.
    Why it is required: the record and the route function read plain values; a nested structure would reach them unchecked.
    What kills it: recursing into the table or skipping the scalar check on its entries.
    Second correct implementation: a typed-table check against the route's declared dict value type.
    """
    with pytest.raises(MainConfigurationError, match=fragment):
        TimeseriesSynthesisDecisionConfiguration("window", "legacy_per_type", {"max_length_hours_by_type": table})


def test_scalar_and_list_parameters_are_unchanged() -> None:
    """Property: admitting tables leaves scalar parameters as scalars and lists as tuples, written back as lists.

    Class: a mapping branch that swallows the other value kinds.
    Why it is required: every existing route's parameters are scalars or lists.
    What kills it: routing all values through the table reader.
    Second correct implementation: one reader dispatching on the value kind in a different order.
    """
    entry = TimeseriesSynthesisDecisionConfiguration("window", "r", {"a": 1.5, "b": [1, 2], "c": "x"})
    assert dict(entry.parameters) == {"a": 1.5, "b": (1, 2), "c": "x"}
    assert entry.to_document() == {"route": "r", "parameters": {"a": 1.5, "b": [1, 2], "c": "x"}}
