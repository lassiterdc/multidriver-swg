"""The timestep axis of a publication as a CF reference-time coordinate.

The epoch, 2025-08-31, is arbitrary: it is chosen so that no stored offset names an event date, and the coordinate's
`comment` says so. The unit is the coarsest of hours, minutes and seconds that holds every offset exactly, so the
same datetimes always encode to the same integers and the decoded axis equals the source axis.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

import numpy as np

if TYPE_CHECKING:
    import xarray as xr

EPOCH = "2025-08-31"
CALENDAR = "proleptic_gregorian"
TIME_DIMENSION = "timestep"
TIME_UNITS = ("hours", "minutes", "seconds")
_NUMPY_UNIT = {"hours": "h", "minutes": "m", "seconds": "s"}
EPOCH_COMMENT = "epoch is arbitrary and carries no event date"
YEAR_UNITS = "1"


def coarsest_unit(timestep: xr.DataArray) -> str:
    """The coarsest of hours, minutes and seconds that divides every offset of `timestep` from the epoch."""
    values = timestep.values
    if values.dtype.kind != "M":
        raise ValueError(f"the {TIME_DIMENSION} coordinate must hold datetimes, not {values.dtype}")
    if np.isnat(values).any():
        raise ValueError(f"the {TIME_DIMENSION} coordinate holds a missing datetime")
    offsets = values - np.datetime64(EPOCH)
    for unit in TIME_UNITS:
        if (offsets % np.timedelta64(1, _NUMPY_UNIT[unit]) == np.timedelta64(0, "ns")).all():
            return unit
    raise ValueError(f"the {TIME_DIMENSION} coordinate holds an offset finer than one second")


def encode_time(dataset: xr.Dataset) -> xr.Dataset:
    """`dataset` with its timestep encoded as int64 `{unit} since 2025-08-31` on the proleptic Gregorian calendar.

    The calendar lives in the encoding, where xarray writes it, and the comment in the attributes. A `year`
    coordinate, where the dataset has one, carries units "1".
    """
    result = dataset.copy()
    unit = coarsest_unit(result[TIME_DIMENSION])
    timestep = result[TIME_DIMENSION]
    timestep.attrs["comment"] = EPOCH_COMMENT
    timestep.encoding.update({"units": f"{unit} since {EPOCH}", "calendar": CALENDAR, "dtype": "int64"})
    if "year" in result.variables:
        result["year"].attrs["units"] = YEAR_UNITS
    return result
