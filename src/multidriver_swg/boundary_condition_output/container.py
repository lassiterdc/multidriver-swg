"""The container seam: where a publication's bytes are stored and how every variable is encoded there.

`Container` is the interface a storage format implements, and `NetCDF4Container` is the one implementation now. This
module is the only one of the package that states an encoding, so a later container (Zarr) replaces the storage and
its encoding in one place and the writer, the projection and the identifier are unchanged.

The encoding is a mapping of variable name to the xarray encoding that variable is stored under. Every data variable
is compressed and chunked as one block of its own shape, because a publication variable is read whole. A floating-point
variable carries NaN as its fill value, so a missing value is stored as the one value the identifier already
canonicalises; a text or integer variable has no fill value, since a text column states a missing value with its own
mask variable and an integer count has none.
"""

from __future__ import annotations

from contextlib import closing
from pathlib import Path
from typing import TYPE_CHECKING, Any, Protocol

import numpy as np
from xarray.backends import NetCDF4DataStore
from xarray.backends.common import ArrayWriter

if TYPE_CHECKING:
    import xarray as xr

# The compression the netCDF-4 container stores every data variable under.
_COMPRESSION_LEVEL = 5


class Container(Protocol):
    """A storage format a publication is written to.

    `encoding` returns, for each data variable of `dataset`, the xarray encoding it is stored under. `write` stores
    `dataset` at `path`: the file's root group when `group` is `None`, and the named group of an existing file
    otherwise.
    """

    def encoding(self, dataset: xr.Dataset) -> dict[str, dict[str, Any]]: ...

    def write(self, dataset: xr.Dataset, path: Path, *, group: str | None = None) -> None: ...


class _DataAfterDefinitions(ArrayWriter):
    """Hold every variable's values back until all variables are defined.

    netCDF-4 rewrites the file's metadata each time a write of values is followed by a definition, so writing each
    variable as it is defined, as `to_netcdf` does, takes time quadratic in the number of variables: a series file
    holds several variables and a dimension for every event.
    """

    def __init__(self) -> None:
        super().__init__()
        self.deferred: list[tuple[Any, Any]] = []

    def add(self, source: Any, target: Any, region: Any = None) -> None:
        self.deferred.append((target, source))


class NetCDF4Container:
    """One netCDF-4 file, written by the `netcdf4` engine in `NETCDF4` format."""

    def encoding(self, dataset: xr.Dataset) -> dict[str, dict[str, Any]]:
        """The encoding of each data variable of `dataset`, the same on every write."""
        encodings: dict[str, dict[str, Any]] = {}
        # Read from `dataset.variables`: `data_vars.items()` builds a DataArray per name, quadratic in the coordinates.
        for name in dataset.data_vars:
            variable = dataset.variables[name]
            encoding: dict[str, Any] = {}
            # A scalar and an empty variable have no block to compress.
            if variable.ndim and all(size > 0 for size in variable.shape):
                encoding.update(
                    zlib=True,
                    complevel=_COMPRESSION_LEVEL,
                    shuffle=True,
                    chunksizes=tuple(variable.shape),
                )
            if variable.dtype.kind == "f":
                encoding["_FillValue"] = variable.dtype.type(np.nan)
            encodings[str(name)] = encoding
        return encodings

    def write(self, dataset: xr.Dataset, path: Path, *, group: str | None = None) -> None:
        """Store `dataset` at `path`, as the root group or, with `group`, appended to the existing file."""
        store = NetCDF4DataStore.open(path, mode="w" if group is None else "a", format="NETCDF4", group=group)
        with closing(store):
            writer = _DataAfterDefinitions()
            dataset.dump_to_store(store, writer=writer)
            for target, source in writer.deferred:
                target[...] = source
