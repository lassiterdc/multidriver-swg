"""The Zarr container and its private-store region protocol: allocate, write regions, check the assembled store, commit.

Class: NEW CAPABILITY. `zarr_store` does not exist on the pre-change tree, so a pre-change run is a collection error; each
test names the plausible wrong implementation it is red under.

The publication is a generated series of four events, so two workers each own two events. The template handed to
`allocate` already holds the true values, so an omitted worker leaves a store whose every content check still passes:
only a region's completion record tells a certified region from allocated fill.
"""

from __future__ import annotations

import ast
import threading
import time
from collections.abc import Iterator
from dataclasses import dataclass, field
from pathlib import Path

import numpy as np
import pandas as pd
import pytest
import xarray as xr

from multidriver_swg.boundary_condition_output import zarr_store
from multidriver_swg.boundary_condition_output.assembly import gate_inputs
from multidriver_swg.boundary_condition_output.container import NetCDF4Container
from multidriver_swg.boundary_condition_output.gate import DestinationRefusal, publish
from multidriver_swg.boundary_condition_output.identity import identify
from multidriver_swg.boundary_condition_output.reconciliation import ReconciliationRefusal, registered_pair_names
from multidriver_swg.boundary_condition_output.writer import Publication
from multidriver_swg.boundary_condition_output.zarr_store import (
    IncompleteRegionRefusal,
    QuiescenceRefusal,
    RegionRefusal,
    allocate,
    commit_regions,
    write_region,
)
from multidriver_swg.dispatch import SideSelection

SLOTS = [("rain", 0, 1), ("rain", 0, 2), ("surge", 0, 1), ("surge", 0, 2)]
REGIONS = {"first": {"event": slice(0, 2)}, "second": {"event": slice(2, 4)}}


@dataclass
class Tolerances:
    tolerances: dict[str, dict[str, float]] = field(
        default_factory=lambda: {pair: {"rtol": 0.0, "atol": 1e-6} for pair in registered_pair_names()}
    )


@dataclass
class Configuration:
    """The members of `MainConfiguration` that `gate_inputs` reads."""

    selection: SideSelection = field(default_factory=SideSelection)
    reconciliation: Tolerances = field(default_factory=Tolerances)

    def side_selection(self) -> SideSelection:
        return self.selection


INPUTS = gate_inputs(Configuration(), {"n_synthetic_years": 1})


def keys(rows: list[tuple[str, int, int]]) -> pd.DataFrame:
    return pd.DataFrame(
        {
            "event_type": pd.Series([row[0] for row in rows], dtype=object),
            "year": np.array([row[1] for row in rows], dtype="int64"),
            "event_number": np.array([row[2] for row in rows], dtype="int64"),
        }
    )


def series(scale: float = 1.0) -> Publication:
    """A registered generated series; `scale` multiplies the surge, which the statistics table does not follow."""
    frame = keys(SLOTS)
    rain = np.array([[1.0, 1.0], [2.0, 0.0], [0.0, 3.0], [4.0, 4.0]])
    surge = np.array([[0.3048, 0.0], [0.6096, 0.1], [0.9144, 0.2], [1.2192, 0.3]])
    dataset = xr.Dataset(
        {
            "depth": (("event",), np.arange(len(SLOTS), dtype="float64")),
            "rain_intensity": (("event", "timestep"), rain),
            "surge": (("event", "timestep"), surge * scale),
        },
        coords={
            **{column: ("event", frame[column].to_numpy()) for column in frame.columns},
            "timestep": pd.date_range("2025-09-01", periods=rain.shape[1], freq="1h"),
        },
        attrs={
            "Conventions": "CF-1.11, ACDD-1.3",
            "title": "t",
            "summary": "s",
            "source": "x",
            "product_version": "1",
            "naming_authority": "a",
            "id_scheme": "multidriver-swg-id:1.0",
            "scenario_id": "s1",
            "n_synthetic_years": np.int64(1),
        },
    )
    statistics = frame.assign(depth=1.0, precip_depth_mm=rain.sum(axis=1), surge_peak_ft=surge.max(axis=1) / 0.3048)
    tables = {"statistics": statistics, "slots": keys(SLOTS)}
    return Publication(dataset, tables, kind="generated_series", inputs=INPUTS)


def identified(scale: float = 1.0) -> Publication:
    """`series(scale)` carrying the identifier of its own content."""
    pub = series(scale)
    dataset = pub.dataset.copy(deep=False)
    dataset.attrs = {**dataset.attrs, "id": identify(pub)}
    return Publication(dataset, pub.tables, kind=pub.kind, inputs=pub.inputs)


def region_data(pub: Publication, region: str) -> xr.Dataset:
    """The data variables of `pub` over `region`, with the dimensions and extent a worker writes."""
    return pub.dataset[["depth", "rain_intensity", "surge"]].isel(REGIONS[region]).drop_vars(list(pub.dataset.coords))


@pytest.fixture
def staging(tmp_path: Path) -> Path:
    """An allocated staging store of the true publication, beside a destination that does not exist yet."""
    path = tmp_path / "series.zarr.staging-test"
    allocate(identified(), path, REGIONS)
    return path


def destination_of(staging: Path) -> Path:
    return staging.parent / "series.zarr"


def tree(path: Path) -> dict[str, bytes]:
    return {str(p.relative_to(path)): p.read_bytes() for p in sorted(path.rglob("*")) if p.is_file()}


def fill_both(staging: Path) -> None:
    pub = identified()
    for region in REGIONS:
        write_region(staging, region, region_data(pub, region))


# --- a clean pair commits --------------------------------------------------------------------------------------------


def test_both_complete_workers_commit_one_consolidated_store_with_the_netcdf_identifier(
    tmp_path: Path, staging: Path
) -> None:
    """Two workers fill their regions, the commit checks the assembled store, and the destination appears once.

    The identifier read from the store equals the one of the same publication written as netCDF, and the store carries a
    consolidated index. Killed by: a commit that skips the checks or the consolidation, a container whose projection
    differs from the netCDF one (a different identifier), or a commit that leaves the staging store or the lock behind.
    """
    fill_both(staging)
    destination = destination_of(staging)

    commit_regions(staging, destination, INPUTS)

    assert sorted(path.name for path in tmp_path.iterdir()) == ["series.zarr"]
    assert (destination / ".zmetadata").is_file()
    with xr.open_zarr(destination, consolidated=True) as stored:
        zarr_id = stored.attrs["id"]
        assert stored["surge"].to_numpy().tolist() == identified().dataset["surge"].to_numpy().tolist()
    netcdf = tmp_path / "other" / "series.nc"
    netcdf.parent.mkdir()
    publish(identified(), netcdf, NetCDF4Container())
    with xr.open_dataset(netcdf) as stored:
        assert stored.attrs["id"] == zarr_id == identified().dataset.attrs["id"]


def test_a_second_region_that_fails_reconciliation_leaves_the_destination_absent_and_the_staging_removed(
    tmp_path: Path, staging: Path
) -> None:
    """The assembled store is checked as a whole: a region whose surge disagrees with the statistics table is refused.

    Killed by: checking each region on its own (the second region's values are individually well-formed), or removing
    the staging store only on success so a refusal leaves it behind, or committing before the checks.
    """
    write_region(staging, "first", region_data(identified(), "first"))
    write_region(staging, "second", region_data(identified(scale=2.0), "second"))

    with pytest.raises(ReconciliationRefusal):
        commit_regions(staging, destination_of(staging), INPUTS)

    assert list(tmp_path.iterdir()) == []


def test_an_existing_destination_is_refused_and_left_byte_identical(tmp_path: Path, staging: Path) -> None:
    """A destination another publisher owns is refused with its bytes unchanged, and only the staging store is removed.

    Killed by: a rename over (or into) an existing directory, or a refusal that removes the other publisher's store.
    """
    destination = destination_of(staging)
    destination.mkdir()
    (destination / "owned").write_bytes(b"another publisher's bytes")
    fill_both(staging)

    with pytest.raises(DestinationRefusal):
        commit_regions(staging, destination, INPUTS)

    assert tree(destination) == {"owned": b"another publisher's bytes"}
    assert sorted(path.name for path in tmp_path.iterdir()) == ["series.zarr"]


def test_the_region_protocol_imports_nothing_from_hhemt() -> None:
    """No import of `zarr_store` names `hhemt`, so the protocol could move to a shared utility without it.

    Killed by: an import of the sibling project's writer, a dependency this system does not take.
    """
    parsed = ast.parse(Path(zarr_store.__file__).read_text(encoding="utf-8"))
    modules: list[str] = []
    for node in ast.walk(parsed):
        if isinstance(node, ast.Import):
            modules.extend(alias.name for alias in node.names)
        elif isinstance(node, ast.ImportFrom):
            modules.append(node.module or "")

    assert modules
    assert not [name for name in modules if name.split(".")[0] == "hhemt"]


# --- incomplete work -------------------------------------------------------------------------------------------------


def test_incomplete_omitted_worker_is_refused_naming_its_region_though_the_fill_passes_every_check(
    tmp_path: Path, staging: Path
) -> None:
    """A region nobody wrote is refused by name, although the allocated fill is the true content and passes the checks.

    Killed by: a commit that trusts the checks alone (the fill reads as a finished region), or one that does not name
    the region.
    """
    write_region(staging, "first", region_data(identified(), "first"))

    with pytest.raises(IncompleteRegionRefusal, match="second"):
        commit_regions(staging, destination_of(staging), INPUTS)

    assert list(tmp_path.iterdir()) == []


def test_incomplete_worker_raising_before_its_write_is_refused_naming_its_region(tmp_path: Path, staging: Path) -> None:
    """A worker whose write is refused (a region of the wrong extent) leaves its region uncertified.

    Killed by: certifying a region when the write is attempted rather than when it returns.
    """
    pub = identified()
    write_region(staging, "first", region_data(pub, "first"))
    with pytest.raises(RegionRefusal, match="along 'event'"):
        write_region(staging, "second", region_data(pub, "second").isel(event=slice(0, 1)))

    with pytest.raises(IncompleteRegionRefusal, match="second"):
        commit_regions(staging, destination_of(staging), INPUTS)

    assert list(tmp_path.iterdir()) == []


def test_failed_retry_of_a_completed_region_leaves_it_uncertified(
    tmp_path: Path, staging: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A retry of a completed region that writes part of it and raises makes the commit refuse naming that region.

    Killed by: keeping the earlier completion record through the retry, so half-rewritten cells pass as certified.
    """
    fill_both(staging)
    real = xr.Dataset.to_zarr

    def partial(self: xr.Dataset, *args: object, **kwargs: object) -> object:
        real(self[["depth"]], *args, **kwargs)
        raise RuntimeError("the worker died part-way")

    monkeypatch.setattr(xr.Dataset, "to_zarr", partial)
    with pytest.raises(RuntimeError, match="part-way"):
        write_region(staging, "second", region_data(identified(), "second"))
    monkeypatch.undo()

    assert not list((staging / zarr_store.WRITERS).glob("*.active"))
    with pytest.raises(IncompleteRegionRefusal, match="second"):
        commit_regions(staging, destination_of(staging), INPUTS)
    assert list(tmp_path.iterdir()) == []


# --- admission and quiescence ----------------------------------------------------------------------------------------


@dataclass
class PausedWriter:
    """A worker held between creating its active file and writing, released by `release`."""

    thread: threading.Thread
    release: threading.Event
    errors: list[BaseException]


@pytest.fixture
def paused_writer(staging: Path, monkeypatch: pytest.MonkeyPatch) -> Iterator[PausedWriter]:
    """The second region's worker, paused after its active file exists and before it writes a byte."""
    pub = identified()
    write_region(staging, "first", region_data(pub, "first"))
    release = threading.Event()
    real = zarr_store.project

    def held(*args: object, **kwargs: object) -> object:
        release.wait(timeout=30)
        return real(*args, **kwargs)

    monkeypatch.setattr(zarr_store, "project", held)
    errors: list[BaseException] = []

    def work() -> None:
        try:
            write_region(staging, "second", region_data(pub, "second"))
        except BaseException as error:  # noqa: BLE001 -- the worker's outcome is asserted by the test
            errors.append(error)

    thread = threading.Thread(target=work)
    thread.start()
    active = staging / zarr_store.WRITERS / "second.active"
    deadline = time.monotonic() + 10
    while not active.exists() and time.monotonic() < deadline:
        time.sleep(0.005)
    assert active.exists()
    yield PausedWriter(thread, release, errors)
    release.set()
    thread.join(timeout=30)


def test_paused_writer_keeps_the_commit_waiting_and_the_commit_proceeds_once_it_is_released(
    tmp_path: Path, staging: Path, paused_writer: PausedWriter
) -> None:
    """An admitted writer that is only paused is waited for; released, it writes, and the commit then succeeds.

    Killed by: a commit that does not wait for active files (it would refuse the second region as uncertified or commit
    a store a writer is still filling).
    """
    destination = destination_of(staging)
    outcome: list[BaseException] = []

    def commit() -> None:
        try:
            commit_regions(staging, destination, INPUTS, wait_seconds=30)
        except BaseException as error:  # noqa: BLE001 -- the committer's outcome is asserted by the test
            outcome.append(error)

    committer = threading.Thread(target=commit)
    committer.start()
    time.sleep(0.3)
    assert committer.is_alive()
    assert not destination.exists()

    paused_writer.release.set()
    committer.join(timeout=30)
    paused_writer.thread.join(timeout=30)

    assert outcome == []
    assert paused_writer.errors == []
    assert sorted(path.name for path in tmp_path.iterdir()) == ["series.zarr"]


def test_paused_writer_held_past_the_wait_is_named_and_the_staging_store_stays(
    tmp_path: Path, staging: Path, paused_writer: PausedWriter
) -> None:
    """A commit whose wait runs out refuses naming the active writer and keeps the staging store for it to finish into.

    After the writer is released a second commit succeeds. Killed by: removing the staging store on a timeout (the paused
    writer would then write into a store the commit has deleted), or a refusal that does not name the writer.
    """
    destination = destination_of(staging)

    with pytest.raises(QuiescenceRefusal, match=r"second\.active"):
        commit_regions(staging, destination, INPUTS, wait_seconds=0.2)

    assert staging.is_dir()
    assert not destination.exists()
    paused_writer.release.set()
    paused_writer.thread.join(timeout=30)
    assert paused_writer.errors == []

    commit_regions(staging, destination, INPUTS)

    assert sorted(path.name for path in tmp_path.iterdir()) == ["series.zarr"]


def test_finalizing_store_refuses_a_writer_that_arrives_after_the_marker_and_writes_nothing(
    staging: Path, paused_writer: PausedWriter
) -> None:
    """A write_region that creates its active file after the finalizing marker refuses without writing a byte.

    The marker is left by a commit that timed out waiting for the paused writer. Killed by: an admission that does not
    read the marker after creating its active file (a late writer could then write into a store being committed), or a
    refusal that leaves its active file behind and so blocks the commit for good.
    """
    with pytest.raises(QuiescenceRefusal):
        commit_regions(staging, destination_of(staging), INPUTS, wait_seconds=0.1)
    before = tree(staging)

    with pytest.raises(RegionRefusal, match="finalizing"):
        write_region(staging, "first", region_data(identified(), "first"))

    assert tree(staging) == before
    assert not (staging / zarr_store.WRITERS / "first.active").exists()


def test_a_second_writer_of_a_region_with_an_active_file_is_refused_and_leaves_that_file(staging: Path) -> None:
    """One writer per region at a time: the active file of another writer is refused by name and not removed.

    Killed by: an admission that overwrites the active file, or one whose refusal path removes the other writer's file.
    """
    active = staging / zarr_store.WRITERS / "first.active"
    active.write_bytes(b"")

    with pytest.raises(RegionRefusal, match=r"first\.active"):
        write_region(staging, "first", region_data(identified(), "first"))

    assert active.exists()


# --- declarations ----------------------------------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("regions", "message"),
    [
        ({"a": {"event": slice(0, 3)}, "b": {"event": slice(2, 4)}}, "overlap"),
        ({"a": {"event": slice(0, 5)}}, "outside"),
        ({"a": {"nothing": slice(0, 1)}}, "not a dimension"),
        ({"a b": {"event": slice(0, 1)}}, "region name"),
    ],
)
def test_an_unusable_region_declaration_is_refused_and_creates_no_store(
    tmp_path: Path, regions: dict[str, dict[str, slice]], message: str
) -> None:
    """Overlapping, out-of-range, unknown-dimension and unsafe-name declarations are refused before a store exists.

    Killed by: allowing two writers to own the same cells, or building a store a region can never legally fill.
    """
    with pytest.raises(RegionRefusal, match=message):
        allocate(identified(), tmp_path / "staging", regions)

    assert list(tmp_path.iterdir()) == []


def test_a_region_not_declared_at_allocation_is_refused(staging: Path) -> None:
    """A writer naming a region the allocation did not declare is refused and writes nothing.

    Killed by: a write_region that accepts any name, so a worker could cover cells nobody owns.
    """
    before = tree(staging)

    with pytest.raises(RegionRefusal, match="not declared"):
        write_region(staging, "third", region_data(identified(), "first"))

    assert tree(staging) == before
