"""The stored-value projection: a dataset as its container stores it.

`project` is the one function both the writer and the content identifier read. A dataset written to a file and the same
dataset digested in memory therefore agree on every value, because both see the stored values and neither sees the
in-memory ones.

Numbers and time go through xarray's CF encoder under the encoding the container states, so a time axis is the integer
offsets the file holds and a floating-point variable carries its fill value attribute. Text is stored as a
one-dimensional netCDF string whatever width numpy infers for it: a `<U32` column and an object column of the same
strings project to the same values, and a byte-string column is decoded to text. A missing text value is refused unless
the column is declared nullable, and a nullable column is stored as its values with `""` in each missing position plus a
`uint8` variable `{column}_is_missing`, so an empty string and a missing value stay distinct.
"""

from __future__ import annotations

from collections.abc import Collection
from typing import TYPE_CHECKING, Any

import numpy as np
import pandas as pd
import xarray as xr
from xarray.conventions import cf_encoder

from multidriver_swg.boundary_condition_output.encoding import encoding_for
from multidriver_swg.boundary_condition_output.registry import attributes_for

if TYPE_CHECKING:
    from multidriver_swg.boundary_condition_output.container import Container

MASK_SUFFIX = "_is_missing"

# The encoding keys a variable carries into the projection from its own encoding: the ones that say how it is encoded
# in the file rather than how it is stored. The container's encoding is applied over them.
_CF_ENCODING_KEYS = ("units", "calendar", "dtype")


class ProjectionError(ValueError):
    """A dataset whose text cannot be stored: not valid UTF-8, missing in a column that is not nullable, or not text."""


def nullable_columns(kind: str) -> frozenset[str]:
    """The columns the registry marks nullable for the artifact kind `kind`."""
    declared = {row.name: row for row in attributes_for(kind)}.get("nullable")
    if declared is None or declared.variables is None:
        return frozenset()
    return frozenset(declared.variables)


def _is_missing(value: object) -> bool:
    """Whether `value` is the missing marker of a text column: `None`, NaN or `pandas.NA`."""
    if value is None or value is pd.NA:
        return True
    return isinstance(value, float) and value != value


def _text_column(name: str, variable: xr.Variable, nullable: bool) -> tuple[xr.Variable, xr.Variable | None]:
    """The text variable `name` as one-dimensional Python strings, and its missing-value mask when it is nullable."""
    if variable.ndim != 1:
        raise ProjectionError(
            f"the text variable {name!r} has {variable.ndim} dimensions; text is stored one-dimensional"
        )
    values = np.asarray(variable.values)
    texts = np.empty(values.shape, dtype=object)
    missing = np.zeros(values.shape, dtype=np.uint8)
    for position, value in enumerate(values.tolist()):
        if _is_missing(value):
            if not nullable:
                raise ProjectionError(
                    f"the text column {name!r} has a missing value at position {position} and is not declared nullable"
                )
            texts[position] = ""
            missing[position] = 1
        elif isinstance(value, bytes):
            try:
                texts[position] = value.decode("utf-8")
            except UnicodeDecodeError as error:
                raise ProjectionError(
                    f"the text column {name!r} holds bytes that are not valid UTF-8 at position {position}: {value!r}"
                ) from error
        elif isinstance(value, str):
            texts[position] = value
        else:
            raise ProjectionError(
                f"the column {name!r} holds {type(value).__name__} {value!r} at position {position}; "
                "a text column holds text only"
            )
    stored = xr.Variable(variable.dims, texts, attrs=variable.attrs, encoding={})
    if not nullable:
        return stored, None
    mask = xr.Variable(
        variable.dims,
        missing,
        attrs={"units": "1", "long_name": f"{name} is missing"},
    )
    return stored, mask


def project(dataset: xr.Dataset, container: Container, *, nullable: Collection[str] = ()) -> xr.Dataset:
    """`dataset` as `container` stores it.

    `nullable` names the text columns that may hold a missing value. The result holds every variable of `dataset`, in
    its stored form, plus a `{column}_is_missing` variable for each nullable text column.
    """
    nullable_names = frozenset(nullable)
    coordinate_names = set(dataset.coords)
    staged: dict[str, xr.Variable] = {}
    for name, variable in dataset.variables.items():
        key = str(name)
        base = variable.to_base_variable()
        if variable.dtype.kind in "USO":
            column, mask = _text_column(key, base, key in nullable_names)
            staged[key] = column
            if mask is not None:
                mask_name = f"{key}{MASK_SUFFIX}"
                if mask_name in dataset.variables:
                    raise ProjectionError(
                        f"the dataset already has a variable {mask_name!r}, which is the missing-value mask of {key!r}"
                    )
                staged[mask_name] = mask
        else:
            staged[key] = base
    data_names = [name for name in staged if name not in coordinate_names]
    coordinates = {name: staged[name] for name in staged if name in coordinate_names}
    arranged = xr.Dataset({name: staged[name] for name in data_names}, coords=coordinates, attrs=dataset.attrs)

    encodings = encoding_for(arranged, container)
    variables: dict[Any, xr.Variable] = {}
    for name, variable in arranged.variables.items():
        encoded = variable.to_base_variable()
        own = dataset.variables[name].encoding if name in dataset.variables else {}
        encoding = {key: value for key, value in own.items() if key in _CF_ENCODING_KEYS and variable.dtype.kind != "O"}
        encoding.update(encodings.get(str(name), {}))
        encoded.encoding = encoding
        variables[name] = encoded
    stored_variables, stored_attrs = cf_encoder(variables, dict(arranged.attrs))
    return xr.Dataset(
        {name: stored_variables[name] for name in stored_variables if name not in coordinate_names},
        coords={name: stored_variables[name] for name in stored_variables if name in coordinate_names},
        attrs=stored_attrs,
    )
