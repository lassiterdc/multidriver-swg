"""The encoding definition: the one place a caller asks how a dataset's variables are stored."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    import xarray as xr

    from multidriver_swg.boundary_condition_output.container import Container


def encoding_for(dataset: xr.Dataset, container: Container) -> dict[str, dict[str, Any]]:
    """The encoding of each data variable of `dataset` under `container`, as the container states it."""
    return container.encoding(dataset)
