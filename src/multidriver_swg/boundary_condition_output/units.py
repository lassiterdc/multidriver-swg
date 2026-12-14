"""Unit conversion and the registry dtype cast of a publication.

`to_published_units` converts each source-unit variable once, by the registered factor, and records what it converted
from. It then casts every numeric variable to the dtype the registry declares for it (`float64` for a physical
variable, `int64` for `year` and the counts) only when the cast changes no value. A floating-point variable narrower
than declared is refused outright: widening it would publish digits the source never held, and two sources that differ
only in precision would then publish the same bytes.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

import numpy as np

if TYPE_CHECKING:
    import xarray as xr

PUBLISHED_FLOAT_DTYPE = np.dtype("float64")
PUBLISHED_INTEGER_DTYPE = np.dtype("int64")
# The variables published in metres. Each arrives in the source's unit and leaves multiplied by the registered factor.
CONVERTED_VARIABLES = ("water_level", "surge", "tide")
PUBLISHED_LENGTH_UNITS = "m"
# The variables the registry declares int64: the year coordinate and every count.
INTEGER_VARIABLES = ("year",)
INTEGER_SUFFIXES = ("_count", "_counts")


class DtypeRefusal(ValueError):  # noqa: N818 - the published name of this refusal
    """A variable whose dtype cannot be cast to the declared dtype without changing a value or inventing precision."""


def declared_dtype(name: str) -> np.dtype:
    """The dtype the registry declares for variable `name`: int64 for `year` and counts, float64 otherwise."""
    if name in INTEGER_VARIABLES or name.endswith(INTEGER_SUFFIXES):
        return PUBLISHED_INTEGER_DTYPE
    return PUBLISHED_FLOAT_DTYPE


def _refusal(name: str, actual: np.dtype, declared: np.dtype, why: str) -> DtypeRefusal:
    return DtypeRefusal(f"variable {name!r} has dtype {actual} but the registry declares {declared}: {why}")


def _cast(name: str, values: np.ndarray, declared: np.dtype) -> np.ndarray:
    """`values` as `declared`, refusing a floating-point input narrower than `declared` and any cast that moves a value."""
    actual = values.dtype
    if actual == declared:
        return values
    if actual.kind == "f" and declared.kind == "f" and actual.itemsize < declared.itemsize:
        raise _refusal(name, actual, declared, "a narrower floating-point variable is refused, not widened")
    with np.errstate(invalid="ignore", over="ignore"):
        cast = values.astype(declared)
        # Comparing in the wider dtype alone would let an int64 above 2**53 equal its rounded float64, so each cast
        # is also taken back to the source dtype, and the round trip must reproduce every value.
        unchanged = np.array_equal(cast, values, equal_nan=actual.kind == "f") and np.array_equal(
            cast.astype(actual), values, equal_nan=actual.kind == "f"
        )
    if not unchanged:
        raise _refusal(name, actual, declared, "the cast changes at least one value")
    return cast


def to_published_units(dataset: xr.Dataset, factor: float) -> xr.Dataset:
    """`dataset` with each source-unit variable converted once by `factor`, every numeric variable cast to its dtype.

    A converted variable (`CONVERTED_VARIABLES`) has its `units` replaced by `m`, and carries `source_units` (the
    `units` it arrived with) and `source_units_factor`. A variable that already carries `source_units` was converted
    before and is refused, so a second pass cannot multiply by the factor twice. A variable that is not numeric
    (the datetime axis, text) passes unchanged.
    """
    result = dataset.copy()
    for name in CONVERTED_VARIABLES:
        if name not in result.variables:
            continue
        variable = result[name]
        if "source_units" in variable.attrs:
            raise ValueError(f"variable {name!r} already carries source_units and was converted before")
        if "units" not in variable.attrs:
            raise ValueError(f"variable {name!r} has no units attribute to record as its source_units")
        declared = declared_dtype(name)
        if variable.dtype.kind == "f" and variable.dtype.itemsize < declared.itemsize:
            raise _refusal(name, variable.dtype, declared, "a narrower floating-point variable is refused, not widened")
        attrs = dict(variable.attrs)
        converted = variable * factor
        converted.attrs = {
            **attrs,
            "units": PUBLISHED_LENGTH_UNITS,
            "source_units": attrs["units"],
            "source_units_factor": float(factor),
        }
        result[name] = converted
    for name, variable in list(result.variables.items()):
        if variable.dtype.kind not in "fiu":
            continue
        cast = _cast(str(name), variable.values, declared_dtype(str(name)))
        if cast is variable.values:
            continue
        if name in result.coords:
            result = result.assign_coords({name: (variable.dims, cast, variable.attrs)})
        else:
            result[name] = (variable.dims, cast, variable.attrs)
    return result
