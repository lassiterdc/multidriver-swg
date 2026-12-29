"""Reviewer tests of the synthesis files' writers and reader.

Contract under test, from `output_files`: a writer refuses a value its contract rejects before writing anything, and
the series reader refuses a coordinate that is no elapsed time.
"""

from __future__ import annotations

from collections.abc import Callable
from pathlib import Path

import pandas as pd
import pytest
import xarray as xr

from multidriver_swg.timeseries_synthesis.candidate_table import StatisticsTable
from multidriver_swg.timeseries_synthesis.output_files import (
    SynthesisFileError,
    read_series,
    write_diagnostic,
    write_statistics,
)
from multidriver_swg.timeseries_synthesis.publisher import SynthesisOutputs

from .test_output_files import _outputs

Writer = Callable[[Path], None]


def _diagnostic(outputs: SynthesisOutputs) -> pd.DataFrame:
    assert outputs.diagnostic is not None
    return outputs.diagnostic


def _statistics_attribute_of_no_column(outputs: SynthesisOutputs) -> Writer:
    table = StatisticsTable(outputs.statistics, {"no_such_column": {"units": "mm"}})
    return lambda path: write_statistics(table, path)


def _statistics_without_the_default_row_index(outputs: SynthesisOutputs) -> Writer:
    table = StatisticsTable(outputs.statistics.iloc[1:], outputs.statistics_column_attrs)
    return lambda path: write_statistics(table, path)


def _diagnostic_without_the_default_row_index(outputs: SynthesisOutputs) -> Writer:
    return lambda path: write_diagnostic(_diagnostic(outputs).iloc[1:], path)


def _diagnostic_with_a_fractional_integer(outputs: SynthesisOutputs) -> Writer:
    return lambda path: write_diagnostic(_diagnostic(outputs).assign(candidate_index=1.5), path)


def _diagnostic_with_a_text_boolean(outputs: SynthesisOutputs) -> Writer:
    return lambda path: write_diagnostic(_diagnostic(outputs).assign(passed="yes"), path)


@pytest.mark.parametrize(
    "case",
    [
        _statistics_attribute_of_no_column,
        _statistics_without_the_default_row_index,
        _diagnostic_without_the_default_row_index,
        _diagnostic_with_a_fractional_integer,
        _diagnostic_with_a_text_boolean,
    ],
)
def test_a_refused_value_leaves_an_existing_file_untouched(
    tmp_path: Path, case: Callable[[SynthesisOutputs], Writer]
) -> None:
    path = tmp_path / "row_file.nc"
    path.write_bytes(b"previous content")
    write = case(_outputs(diagnostic=True))

    with pytest.raises(SynthesisFileError):
        write(path)

    assert path.read_bytes() == b"previous content"


def test_a_bare_number_coordinate_is_not_read_as_elapsed_time(tmp_path: Path) -> None:
    """A coordinate with no time unit would otherwise be read as nanoseconds."""
    path = tmp_path / "synthetic_forcing.nc"
    xr.Dataset(
        {"K__v": (("time__K",), [1.0, 2.0], {"event_key": "K", "variable": "v"})},
        coords={"time__K": [0, 1]},
    ).to_netcdf(path, engine="netcdf4", format="NETCDF4")

    with pytest.raises(SynthesisFileError, match=r"synthetic_forcing\.nc.*time__K"):
        read_series(path)
