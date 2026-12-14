"""Tables as groups of the publication file: the data frame a table is written from and read back as.

A table is the group `tables/{name}` of the file, and each column is a one-dimensional variable on the group dimension
`row`. `Table` carries a data frame with the attributes each column is written under (`units` and `long_name`), and
`table_dataset` turns it into the dataset the container stores. `read_table` is the inverse: it reads a group back as a
data frame and restores each nullable text column's missing values from its `{column}_is_missing` mask.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any

import pandas as pd
import xarray as xr

from multidriver_swg.boundary_condition_output.projection import MASK_SUFFIX

if TYPE_CHECKING:
    from pathlib import Path

ROW_DIMENSION = "row"
TABLE_GROUP_PREFIX = "tables/"


@dataclass(frozen=True)
class Table:
    """A data frame and the attributes each of its columns is written with."""

    frame: pd.DataFrame
    column_attrs: Mapping[str, Mapping[str, Any]] = field(default_factory=dict)


def group_path(name: str) -> str:
    """The group of the file that holds the table `name`."""
    return f"{TABLE_GROUP_PREFIX}{name}"


def table_dataset(name: str, table: Table) -> xr.Dataset:
    """The dataset of the table `name`: one variable per column, on the dimension `row`."""
    frame = table.frame
    if not isinstance(frame.index, pd.RangeIndex) or frame.index.start != 0 or frame.index.step != 1:
        raise ValueError(
            f"the table {name!r} must have the default row index 0..n-1; reset its index before publishing"
        )
    unknown = sorted(set(table.column_attrs) - set(map(str, frame.columns)))
    if unknown:
        raise ValueError(f"the table {name!r} has attributes for the column(s) {unknown}, which it does not have")
    variables: dict[str, xr.Variable] = {}
    for column in frame.columns:
        if not isinstance(column, str):
            raise ValueError(f"the table {name!r} has the column {column!r}; column names are text")
        variables[column] = xr.Variable(
            (ROW_DIMENSION,), frame[column].to_numpy(), attrs=dict(table.column_attrs.get(column, {}))
        )
    return xr.Dataset(variables)


def read_table(path: Path, name: str) -> pd.DataFrame:
    """The table `name` of the file at `path` as a data frame.

    A `{column}_is_missing` variable is consumed: the column it masks comes back with `None` in each masked position.
    """
    with xr.open_dataset(path, group=group_path(name), engine="netcdf4") as opened:
        loaded = opened.load()
    masks = {
        str(variable)[: -len(MASK_SUFFIX)]: loaded[variable].to_numpy().astype(bool)
        for variable in loaded.data_vars
        if str(variable).endswith(MASK_SUFFIX) and str(variable)[: -len(MASK_SUFFIX)] in loaded.data_vars
    }
    columns: dict[str, Any] = {}
    for variable in loaded.data_vars:
        key = str(variable)
        if key.endswith(MASK_SUFFIX) and key[: -len(MASK_SUFFIX)] in masks:
            continue
        values = loaded[variable].to_numpy()
        if key in masks:
            values = values.astype(object)
            values[masks[key]] = None
        columns[key] = values
    return pd.DataFrame(columns)
