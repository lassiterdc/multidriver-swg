"""The Zarr container, and the private-store region protocol a set of parallel writers fills one publication through.

`ZarrContainer` stores a publication as a Zarr store (the root dataset at the root, each table as a group `tables/{name}`)
behind the same `Container` interface `NetCDF4Container` implements, so the writer, the projection and the identifier
are unchanged and the identifier of a store equals the identifier of the netCDF file of the same publication. It stores
Zarr format 2 because the consolidated metadata index a finished store carries is part of that format's specification.

The region protocol lets several workers each write one declared region of one publication and still publish it through
the same checks and the same no-clobber commit as a single-file publication:

1. `allocate(template, staging, regions)` creates the private store `staging` at the template's final shape, with no
   consolidated index, and records the declared region set. The template carries every coordinate, every table and every
   root attribute; a worker writes data variables only. Each region is a box of index ranges along the dataset's
   dimensions, boxes may not overlap, and the store is chunked so that no chunk straddles a region boundary, so two
   workers never write the same chunk.
2. `write_region(staging, region, dataset)` writes one region. It first creates `writers/{region}.active` with
   `O_CREAT | O_EXCL`, which admits one writer per region at a time, and then reads the finalizing marker: a writer that
   finds the marker removes its active file and refuses without writing. Otherwise it refuses a store that already has a
   consolidated index, deletes the region's existing completion record before writing a byte (so a retry of a completed
   region that fails part-way leaves the region uncertified), writes the region, writes the completion record only after
   the write returns, and removes its active file in a `finally` block.
3. `commit_regions(staging, destination, inputs, wait_seconds)` first writes the finalizing marker, then waits until
   `writers/` holds no active file. A writer admitted before the marker is waited for, and a writer that creates its
   active file after the marker sees the marker and refuses, so no write can follow the wait. If an active file remains
   after `wait_seconds` the commit refuses naming it and leaves the staging store in place, because an admitted writer
   that is only paused may still write into it. Once quiescent the commit refuses when a declared region has no
   completion record (a worker that failed or never ran, whose region would otherwise read as allocated fill), opens the
   assembled store, runs every check the publication's kind requires on it, consolidates it where it stands, and commits
   it with the gate's lock-and-no-clobber rename. A refusal or failure after quiescence removes the staging store, and a
   destination that was absent stays absent.

The protocol imports nothing from any other project, so that it could later move to a shared utility. If it is ever
converted to a shared utility, that move is known to have implications, including but not limited to hhemt, whose own
region writer follows the same private-store, admission and quiescence rules.
"""

from __future__ import annotations

import contextlib
import json
import math
import os
import re
import shutil
import time
from collections.abc import Mapping
from itertools import combinations
from pathlib import Path
from typing import TYPE_CHECKING, Any

import numpy as np
import pandas as pd
import xarray as xr

from multidriver_swg.boundary_condition_output.gate import (
    commit_no_clobber,
    load_check_table,
    refuse_if_present,
    remove_path,
    run_checks,
)
from multidriver_swg.boundary_condition_output.projection import MASK_SUFFIX, project
from multidriver_swg.boundary_condition_output.tables import Table, group_path
from multidriver_swg.boundary_condition_output.writer import (
    GateInputs,
    Publication,
    PublicationRefusal,
    write_file,
)

if TYPE_CHECKING:
    from collections.abc import Collection

# The Zarr format every store is written in, and the compression every numeric variable is stored under.
ZARR_FORMAT = 2
_COMPRESSOR = {"id": "zlib", "level": 5}

# The directory of the staging store that holds the protocol's own files, and the names within it.
WRITERS = "writers"
_ALLOCATION = "allocation.json"
_FINALIZING = "finalizing"
_ACTIVE = ".active"
_COMPLETE = ".complete"
_POLL_SECONDS = 0.01
_REGION_NAME = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_-]*$")


class RegionRefusal(PublicationRefusal):
    """A region declaration or a region write the protocol refuses: it names the region and what was wrong."""


class QuiescenceRefusal(PublicationRefusal):
    """A commit that found a writer still active after its wait; the staging store is left in place."""


class IncompleteRegionRefusal(PublicationRefusal):
    """A commit that found a declared region without its completion record."""


class ZarrContainer:
    """One Zarr store (format 2), written by xarray's `zarr` backend.

    `chunks` maps a dimension name to the chunk length every variable having that dimension is stored with; a dimension
    it does not name is stored as one chunk. The region protocol sets it so that no chunk straddles a region boundary.
    """

    def __init__(self, chunks: Mapping[str, int] | None = None) -> None:
        self.chunks = dict(chunks or {})

    def encoding(self, dataset: xr.Dataset) -> dict[str, dict[str, Any]]:
        """The encoding of each data variable of `dataset`, the same on every write."""
        encodings: dict[str, dict[str, Any]] = {}
        for name, variable in dataset.data_vars.items():
            encoding: dict[str, Any] = {}
            # A scalar and an empty variable have no block to chunk or compress.
            if variable.ndim and all(size > 0 for size in variable.shape):
                encoding["chunks"] = tuple(
                    min(self.chunks.get(str(dimension), size), size)
                    for dimension, size in zip(variable.dims, variable.shape, strict=True)
                )
                # Text is stored as variable-length strings, which carry their own encoding.
                if variable.dtype.kind not in "OUS":
                    encoding["compressors"] = (_COMPRESSOR,)
            if variable.dtype.kind == "f":
                encoding["_FillValue"] = variable.dtype.type(np.nan)
            encodings[str(name)] = encoding
        return encodings

    def write(self, dataset: xr.Dataset, path: Path, *, group: str | None = None) -> None:
        """Store `dataset` at `path`, as the root group or, with `group`, added to the existing store."""
        dataset.to_zarr(
            path,
            mode="w" if group is None else "a",
            group=group,
            zarr_format=ZARR_FORMAT,
            consolidated=False,
        )


def _regions(dataset: xr.Dataset, regions: Mapping[str, Mapping[str, slice]]) -> dict[str, dict[str, tuple[int, int]]]:
    """The declared regions as `{name: {dimension: (start, stop)}}`, refusing any declaration the protocol cannot honour."""
    if not regions:
        raise RegionRefusal("no region is declared; a store filled by region writers declares at least one")
    declared: dict[str, dict[str, tuple[int, int]]] = {}
    for name, selection in regions.items():
        if not _REGION_NAME.match(name):
            raise RegionRefusal(
                f"the region name {name!r} must be letters, digits, '_' and '-', starting with a letter or digit"
            )
        if not selection:
            raise RegionRefusal(f"the region {name!r} selects no dimension")
        bounds: dict[str, tuple[int, int]] = {}
        for dimension, window in selection.items():
            if dimension not in dataset.sizes:
                raise RegionRefusal(
                    f"the region {name!r} selects {dimension!r}, which is not a dimension of the template"
                )
            if not isinstance(window, slice) or window.step not in (None, 1):
                raise RegionRefusal(f"the region {name!r} selects {dimension!r} with {window!r}, not a step-1 slice")
            start, stop = window.start, window.stop
            if not isinstance(start, int | np.integer) or not isinstance(stop, int | np.integer):
                raise RegionRefusal(
                    f"the region {name!r} needs integer slice bounds along {dimension!r}, not {window!r}"
                )
            if not 0 <= start < stop <= dataset.sizes[dimension]:
                raise RegionRefusal(
                    f"the region {name!r} selects {start}:{stop} of {dimension!r}, outside 0:{dataset.sizes[dimension]}"
                )
            bounds[str(dimension)] = (int(start), int(stop))
        declared[name] = bounds
    if len({frozenset(bounds) for bounds in declared.values()}) != 1:
        raise RegionRefusal("every region must select the same dimensions")
    for (first, one), (second, other) in combinations(declared.items(), 2):
        if all(
            one[dimension][0] < other[dimension][1] and other[dimension][0] < one[dimension][1] for dimension in one
        ):
            raise RegionRefusal(
                f"the regions {first!r} and {second!r} overlap, so two writers would write the same cells"
            )
    return declared


def _region_chunks(declared: Mapping[str, Mapping[str, tuple[int, int]]]) -> dict[str, int]:
    """The chunk length along each region dimension: the greatest one every region boundary is a multiple of."""
    chunks: dict[str, int] = {}
    for bounds in declared.values():
        for dimension, (start, stop) in bounds.items():
            chunks[dimension] = math.gcd(chunks.get(dimension, 0), start, stop)
    return chunks


def allocate(template: Publication, staging: Path, regions: Mapping[str, Mapping[str, slice]]) -> None:
    """Create the private store `staging` at the final shape of `template` and record the declared `regions`.

    `template` carries the whole publication at its final shape: the coordinates, the tables and the root attributes the
    store keeps, and data variables whose values (typically the fill value) every region writer overwrites. `regions`
    maps a region name to the index range it covers along each dimension, as `{name: {dimension: slice(start, stop)}}`.
    The store has no consolidated index. `staging` must not exist; a failed allocation removes what it created.
    """
    staging = Path(staging)
    if staging.exists():
        raise RegionRefusal(f"the staging store {staging} exists and is not overwritten")
    declared = _regions(template.dataset, regions)
    chunks = _region_chunks(declared)
    try:
        write_file(template, staging, ZarrContainer(chunks))
        writers = staging / WRITERS
        writers.mkdir()
        # A group's metadata makes the directory a recognised member of the store while writers work in it.
        (writers / ".zgroup").write_text(json.dumps({"zarr_format": ZARR_FORMAT}), encoding="utf-8")
        record = {
            "kind": template.kind,
            "nullable": sorted(template.nullable),
            "tables": list(template.tables),
            "chunks": chunks,
            "sizes": {str(dimension): int(size) for dimension, size in template.dataset.sizes.items()},
            "regions": {
                name: {dimension: list(window) for dimension, window in bounds.items()}
                for name, bounds in declared.items()
            },
        }
        (writers / _ALLOCATION).write_text(json.dumps(record, sort_keys=True), encoding="utf-8")
    except BaseException:
        remove_path(staging)
        raise


def _allocation(staging: Path) -> dict[str, Any]:
    """The record `allocate` wrote, refusing a path that is not an allocated staging store."""
    try:
        return json.loads((staging / WRITERS / _ALLOCATION).read_text(encoding="utf-8"))
    except FileNotFoundError:
        raise RegionRefusal(f"{staging} is not an allocated staging store: it has no {WRITERS}/{_ALLOCATION}") from None


def _has_consolidated_index(staging: Path) -> bool:
    """Whether the store at `staging` already carries a consolidated metadata index."""
    return (staging / ".zmetadata").exists()


def write_region(staging: Path, region: str, dataset: xr.Dataset) -> None:
    """Write `dataset` as the declared region `region` of the staging store, and certify the region when it is written.

    `dataset` holds data variables only, each with the dimensions of the template and the extent of the region along
    the region's dimensions; its coordinates and attributes are not written, because the template owns them. Raises a
    `RegionRefusal` for a region that is not declared, one that has an active writer, a store already finalizing and a
    store already consolidated; the first refusal writes nothing and removes only this call's own active file.
    """
    staging = Path(staging)
    record = _allocation(staging)
    if region not in record["regions"]:
        raise RegionRefusal(
            f"the region {region!r} is not declared; the declared regions are {sorted(record['regions'])}"
        )
    writers = staging / WRITERS
    active = writers / f"{region}{_ACTIVE}"
    try:
        os.close(os.open(active, os.O_CREAT | os.O_EXCL | os.O_WRONLY))
    except FileExistsError:
        raise RegionRefusal(
            f"the region {region!r} has an active file {active}: another writer holds it or a crashed writer left it"
        ) from None
    except FileNotFoundError:
        raise RegionRefusal(f"{staging} no longer accepts writers: its {WRITERS} directory is gone") from None
    try:
        if (writers / _FINALIZING).exists():
            raise RegionRefusal(
                f"the store {staging} is finalizing and takes no further write; the region {region!r} was not written"
            )
        if _has_consolidated_index(staging):
            raise RegionRefusal(f"the store {staging} has a consolidated index and takes no further write")
        selection = {dimension: slice(start, stop) for dimension, (start, stop) in record["regions"][region].items()}
        data = dataset.drop_vars(list(dataset.coords))
        data.attrs = {}
        outside = sorted(
            str(name) for name, variable in data.variables.items() if not set(variable.dims) & set(selection)
        )
        if outside:
            raise RegionRefusal(f"the variable(s) {outside} have none of the region dimensions {sorted(selection)}")
        for dimension, size in data.sizes.items():
            window = selection.get(str(dimension))
            expected = window.stop - window.start if window else record["sizes"].get(str(dimension))
            if size != expected:
                raise RegionRefusal(
                    f"the region {region!r} holds {size} along {dimension!r}, but the store expects {expected}"
                )
        complete = writers / f"{region}{_COMPLETE}"
        complete.unlink(missing_ok=True)
        stored = project(data, ZarrContainer(record["chunks"]), nullable=record["nullable"])
        # The store already states each variable's fill value, which xarray reads back to encode the region with.
        for variable in stored.variables.values():
            variable.attrs.pop("_FillValue", None)
        stored.to_zarr(staging, mode="r+", region=selection, zarr_format=ZARR_FORMAT, consolidated=False)

        marker = writers / f"{region}{_COMPLETE}.tmp"
        marker.write_text(json.dumps({"region": region}), encoding="utf-8")
        os.replace(marker, complete)
    finally:
        active.unlink(missing_ok=True)


def _rebuilt(dataset: xr.Dataset, variables: Mapping[str, xr.Variable], dropped: Collection[str] = ()) -> xr.Dataset:
    """`dataset` with the named variables replaced and `dropped` removed, each coordinate still a coordinate."""
    coordinates = {str(name) for name in dataset.coords}
    kept = {str(name): variables.get(str(name), variable) for name, variable in dataset.variables.items()}
    kept = {name: variable for name, variable in kept.items() if name not in dropped}
    return xr.Dataset(
        {name: variable for name, variable in kept.items() if name not in coordinates},
        coords={name: variable for name, variable in kept.items() if name in coordinates},
        attrs=dataset.attrs,
    )


def _stored_time_encoding(variable: xr.Variable) -> xr.Variable:
    """A decoded time variable whose re-encoding reproduces the units text the store holds.

    xarray re-encodes a decoded time with the units it was stored under, and rewrites that text in its short form,
    where a time that carried no encoding was written under the long form it infers. Dropping the stored units, calendar
    and dtype from the encoding gives back the inferred form; the variable keeps whichever encoding reproduces the
    stored text, so the identifier of the store is the identifier of the publication that was written.
    """
    stored = variable.encoding.get("units")
    if stored is None:
        return variable
    if xr.conventions.encode_cf_variable(variable).attrs.get("units") == stored:
        return variable
    inferred = variable.copy(deep=False)
    inferred.encoding = {
        key: value for key, value in variable.encoding.items() if key not in ("units", "calendar", "dtype")
    }
    if xr.conventions.encode_cf_variable(inferred).attrs.get("units") == stored:
        return inferred
    return variable


def _normalised(dataset: xr.Dataset) -> xr.Dataset:
    """`dataset` as the in-memory publication it was written from: text as Python strings, times as they were written."""
    replaced: dict[str, xr.Variable] = {}
    for name, variable in dataset.variables.items():
        base = variable.to_base_variable()
        base.encoding = variable.encoding
        if variable.dtype.kind == "T":
            replaced[str(name)] = xr.Variable(variable.dims, variable.to_numpy().astype(object), attrs=variable.attrs)
        elif variable.dtype.kind == "M":
            replaced[str(name)] = _stored_time_encoding(base)
    return _rebuilt(dataset, replaced)


def _restore_nulls(dataset: xr.Dataset) -> xr.Dataset:
    """`dataset` with each `{column}_is_missing` mask consumed: the column it masks holds `None` where it is set."""
    names = {str(name) for name in dataset.variables}
    masked = [
        name[: -len(MASK_SUFFIX)] for name in names if name.endswith(MASK_SUFFIX) and name[: -len(MASK_SUFFIX)] in names
    ]
    replaced: dict[str, xr.Variable] = {}
    for column in masked:
        mask = dataset[f"{column}{MASK_SUFFIX}"].to_numpy().astype(bool)
        values = dataset[column].to_numpy().astype(object)
        values[mask] = None
        replaced[column] = xr.Variable(dataset[column].dims, values, attrs=dataset[column].attrs)
    return _rebuilt(dataset, replaced, [f"{column}{MASK_SUFFIX}" for column in masked])


def _open(staging: Path, group: str | None) -> xr.Dataset:
    """The group of the staging store read into memory, as the publication that was written would hold it."""
    with xr.open_zarr(staging, group=group, consolidated=False, chunks=None) as opened:
        loaded = opened.load()
    return _normalised(loaded)


def _assembled(staging: Path, record: Mapping[str, Any], inputs: GateInputs) -> Publication:
    """The store at `staging` as the publication it holds, read back the way a file is read back for the gate's checks."""
    nullable: Collection[str] = record["nullable"]
    root = _restore_nulls(_open(staging, None))
    tables: dict[str, Table] = {}
    for name in record["tables"]:
        group = _restore_nulls(_open(staging, group_path(name)))
        frame = pd.DataFrame({str(column): group[column].to_numpy() for column in group.data_vars})
        attrs = {str(column): dict(group[column].attrs) for column in group.data_vars}
        tables[name] = Table(frame, attrs)
    return Publication(root, tables, nullable, kind=record["kind"], inputs=inputs)


def _wait_until_quiescent(staging: Path, wait_seconds: float) -> None:
    """Wait until `writers/` holds no active file, refusing naming the active files once `wait_seconds` has passed."""
    deadline = time.monotonic() + wait_seconds
    writers = staging / WRITERS
    while True:
        active = sorted(path.name for path in writers.glob(f"*{_ACTIVE}"))
        if not active:
            return
        if time.monotonic() >= deadline:
            raise QuiescenceRefusal(
                f"the store {staging} still has active writer(s) {active} after {wait_seconds} s; "
                "the staging store is left in place because a paused writer may still write into it"
            )
        time.sleep(_POLL_SECONDS)


def commit_regions(staging: Path, destination: Path, inputs: GateInputs, wait_seconds: float = 30.0) -> None:
    """Check the assembled store at `staging` and commit it to `destination` with no clobber.

    Writes the finalizing marker, waits up to `wait_seconds` for every admitted writer to finish, refuses naming any
    declared region without its completion record, then runs each check the publication's kind requires on the store as
    assembled, consolidates it and renames it to `destination` under the gate's lock. `inputs` are the run's gate
    inputs (`assembly.gate_inputs`). A refusal while a writer is active leaves the staging store in place; a refusal or
    failure after that removes it, and a destination that was absent stays absent.
    """
    staging, destination = Path(staging), Path(destination)
    record = _allocation(staging)
    writers = staging / WRITERS
    # A commit that timed out waiting is retried against a marker its first attempt wrote.
    with contextlib.suppress(FileExistsError):
        os.close(os.open(writers / _FINALIZING, os.O_CREAT | os.O_EXCL | os.O_WRONLY))
    _wait_until_quiescent(staging, wait_seconds)
    try:
        missing = sorted(name for name in record["regions"] if not (writers / f"{name}{_COMPLETE}").exists())
        if missing:
            raise IncompleteRegionRefusal(
                f"the region(s) {missing} of {staging} have no completion record: the worker failed, never ran, "
                "or a retry did not finish, so the region is uncertified and the allocated fill is not content"
            )
        shutil.rmtree(writers)
        refuse_if_present(destination)
        run_checks(_assembled(staging, record, inputs), load_check_table())
        import zarr  # declared for Python 3.12 and later only, so a 3.11 install imports this module without it

        zarr.consolidate_metadata(str(staging), zarr_format=ZARR_FORMAT)
        commit_no_clobber(staging, destination)
    except BaseException:
        remove_path(staging)
        raise


__all__ = [
    "WRITERS",
    "ZARR_FORMAT",
    "IncompleteRegionRefusal",
    "QuiescenceRefusal",
    "RegionRefusal",
    "ZarrContainer",
    "allocate",
    "commit_regions",
    "write_region",
]
