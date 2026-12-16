"""The container seam, the one encoding and the writer: what a written publication holds on disk.

Class: NEW CAPABILITY. Neither the container nor the writer exists on the pre-change tree, so a pre-change run is a
collection error; each test instead names the plausible wrong implementation it is red under.

Storage is read back through `netCDF4` directly, so a check on the codec, chunks and fill value reads the file and not
what xarray reports about its own encoding.
"""

from __future__ import annotations

import ast
from pathlib import Path

import netCDF4
import numpy as np
import pandas as pd
import pytest
import xarray as xr

import multidriver_swg.boundary_condition_output as package
from multidriver_swg.boundary_condition_output.container import Container, NetCDF4Container
from multidriver_swg.boundary_condition_output.encoding import encoding_for
from multidriver_swg.boundary_condition_output.tables import Table, read_table
from multidriver_swg.boundary_condition_output.writer import GateInputs, Publication, write_file

CONTAINER = NetCDF4Container()
KIND = "generated_series"
INPUTS = GateInputs(occurrence_record={"n_synthetic_years": 1000}, route_side="current")
PACKAGE_DIR = Path(package.__file__).resolve().parent


def series_dataset() -> xr.Dataset:
    """A root dataset with a float series, an integer count and a datetime axis, each with units and long_name."""
    times = pd.date_range("2025-08-31", periods=4, freq="h").to_numpy()
    timestep = xr.Variable(
        ("timestep",),
        times,
        attrs={"long_name": "time"},
        encoding={"units": "hours since 2025-08-31", "dtype": "int64"},
    )
    return xr.Dataset(
        {
            "level": (("timestep",), np.array([0.5, np.nan, 2.0, 3.5]), {"units": "m", "long_name": "water level"}),
            "count": (("timestep",), np.arange(4, dtype="int64"), {"units": "1", "long_name": "count"}),
        },
        coords={"timestep": timestep},
        attrs={"scenario_id": "s1"},
    )


def stats_table() -> Table:
    frame = pd.DataFrame({"name": ["a", "bb", "ccc"], "value": [1.0, np.nan, 3.0], "n": np.arange(3, dtype="int64")})
    return Table(
        frame,
        {
            "name": {"units": "1", "long_name": "name"},
            "value": {"units": "m", "long_name": "value"},
            "n": {"units": "1", "long_name": "n"},
        },
    )


def publication() -> Publication:
    return Publication(
        series_dataset(), {"stats": stats_table(), "bare": pd.DataFrame({"x": [1.0, 2.0]})}, kind=KIND, inputs=INPUTS
    )


def test_netcdf4_container_satisfies_the_container_interface() -> None:
    """The one implementation is usable wherever a `Container` is asked for.

    Killed by: an implementation missing `encoding` or `write`.
    """
    container: Container = NetCDF4Container()
    assert callable(container.encoding)
    assert callable(container.write)


def test_every_data_variable_is_stored_with_the_one_encoding(tmp_path: Path) -> None:
    """Each root and table data variable is zlib level 5, shuffled, one chunk of its shape, NaN fill on floats only.

    Killed by: an encoding applied to the root only, or checked against xarray's report rather than the file; chunks
    that are not the variable's shape; a fill value on an integer variable.
    """
    path = tmp_path / "publication.nc"
    write_file(publication(), path, CONTAINER)

    with netCDF4.Dataset(path) as raw:
        stats = raw.groups["tables"].groups["stats"]
        bare = raw.groups["tables"].groups["bare"]
        stored = [(raw, "level", [4]), (raw, "count", [4]), (stats, "value", [3]), (stats, "n", [3]), (bare, "x", [2])]
        for group, name, shape in stored:
            variable = group.variables[name]
            filters = variable.filters()
            assert filters["zlib"] is True, name
            assert filters["complevel"] == 5, name
            assert filters["shuffle"] is True, name
            assert variable.chunking() == shape, name
            if variable.dtype.kind == "f":
                assert np.isnan(variable._FillValue), name
            else:
                assert "_FillValue" not in variable.ncattrs(), name


def test_publication_is_one_file_with_each_table_a_group_of_row_variables(tmp_path: Path) -> None:
    """The root holds the series, `tables/{name}` holds each table, and every table column is a variable on `row`.

    Killed by: a table written to the root, a group named without the `tables/` prefix, or a column on its own
    dimension.
    """
    path = tmp_path / "publication.nc"
    write_file(publication(), path, CONTAINER)

    with netCDF4.Dataset(path) as raw:
        assert raw.data_model == "NETCDF4"
        assert {"level", "count", "timestep"} <= set(raw.variables)
        assert set(raw.groups) == {"tables"}
        assert set(raw.groups["tables"].groups) == {"stats", "bare"}
        stats = raw.groups["tables"].groups["stats"]
        assert set(stats.variables) == {"name", "value", "n"}
        assert {variable.dimensions for variable in stats.variables.values()} == {("row",)}
        assert stats.variables["value"].units == "m"
        assert stats.variables["value"].long_name == "value"
        assert raw.scenario_id == "s1"


def test_writer_adds_no_attribute_and_drops_none(tmp_path: Path) -> None:
    """The root carries the attributes it was given and each table group none of its own.

    Killed by: a writer that stamps `history`, `date_created` or a conventions attribute, or that loses a given one.
    """
    path = tmp_path / "publication.nc"
    write_file(publication(), path, CONTAINER)

    with netCDF4.Dataset(path) as raw:
        assert raw.ncattrs() == ["scenario_id"]
        assert raw.groups["tables"].groups["stats"].ncattrs() == []
        assert raw.groups["tables"].groups["stats"].variables["n"].units == "1"


@pytest.mark.parametrize("engine", ["netcdf4", "h5netcdf"])
def test_file_reads_back_the_same_values_through_both_engines(tmp_path: Path, engine: str) -> None:
    """Values, attributes and decoded time agree whichever engine reads the file.

    Killed by: a file only the writing engine can open, or one whose time axis decodes differently by engine.
    """
    path = tmp_path / "publication.nc"
    write_file(publication(), path, CONTAINER)

    with xr.open_dataset(path, engine=engine) as root:
        assert root["level"].values.tolist()[0] == 0.5
        assert np.isnan(root["level"].values[1])
        assert root["count"].values.tolist() == [0, 1, 2, 3]
        assert root["level"].attrs["units"] == "m"
        assert root["timestep"].values.tolist() == series_dataset()["timestep"].values.tolist()
        assert root.attrs["scenario_id"] == "s1"
    with xr.open_dataset(path, group="tables/stats", engine=engine) as stats:
        assert stats["name"].values.tolist() == ["a", "bb", "ccc"]
        assert stats["n"].values.tolist() == [0, 1, 2]
        assert np.isnan(stats["value"].values[1])


def test_read_table_returns_the_written_frame(tmp_path: Path) -> None:
    """`read_table` returns each group as the data frame it was written from, columns in order.

    Killed by: a reader that returns the root, reorders or drops columns, or turns text into bytes.
    """
    path = tmp_path / "publication.nc"
    write_file(publication(), path, CONTAINER)

    stats = read_table(path, "stats")
    assert list(stats.columns) == ["name", "value", "n"]
    assert stats["name"].tolist() == ["a", "bb", "ccc"]
    assert stats["n"].tolist() == [0, 1, 2]
    assert stats["value"].tolist()[0] == 1.0
    assert np.isnan(stats["value"].tolist()[1])
    assert read_table(path, "bare")["x"].tolist() == [1.0, 2.0]


def test_writing_again_replaces_the_file(tmp_path: Path) -> None:
    """A second write to the same path leaves only the second publication.

    Killed by: opening the root in append mode, which keeps the first publication's tables and variables.
    """
    path = tmp_path / "publication.nc"
    write_file(publication(), path, CONTAINER)
    second = Publication(
        xr.Dataset({"only": (("timestep",), np.array([1.0]))}),
        {"t": pd.DataFrame({"y": [1.0]})},
        kind=KIND,
        inputs=INPUTS,
    )
    write_file(second, path, CONTAINER)

    with netCDF4.Dataset(path) as raw:
        assert set(raw.variables) == {"only"}
        assert set(raw.groups["tables"].groups) == {"t"}


def test_writing_does_not_change_the_publication(tmp_path: Path) -> None:
    """Writing leaves the caller's dataset as it was, so a second write stores the same values.

    Killed by: a writer that encodes in place, so the second write (or the identifier after it) differs.
    """
    first, second = tmp_path / "a.nc", tmp_path / "b.nc"
    pub = publication()
    write_file(pub, first, CONTAINER)
    write_file(pub, second, CONTAINER)
    with xr.open_dataset(first) as one, xr.open_dataset(second) as two:
        xr.testing.assert_identical(one.load(), two.load())
    assert pub.dataset["level"].encoding == {}
    assert pub.dataset["level"].attrs == {"units": "m", "long_name": "water level"}


def test_encoding_for_is_the_container_encoding() -> None:
    """`encoding_for` returns exactly what the container states, for data variables only.

    Killed by: an `encoding_for` that builds its own encoding, so the two definitions drift.
    """
    dataset = series_dataset()
    encoding = encoding_for(dataset, CONTAINER)
    assert encoding.keys() == {"level", "count"}
    # NaN never equals itself, so the fill value is compared apart from the rest.
    assert {name: {k: v for k, v in each.items() if k != "_FillValue"} for name, each in encoding.items()} == {
        name: {k: v for k, v in each.items() if k != "_FillValue"} for name, each in CONTAINER.encoding(dataset).items()
    }
    level = encoding["level"]
    assert level["zlib"] is True and level["complevel"] == 5 and level["shuffle"] is True
    assert level["chunksizes"] == (4,)
    assert np.isnan(level["_FillValue"])
    assert "_FillValue" not in encoding["count"]


def test_scalar_and_empty_variables_are_stored_rather_than_refused(tmp_path: Path) -> None:
    """A scalar and a zero-length variable are written, rather than refused for want of a chunk.

    Killed by: asking netCDF for chunks of a scalar or of a zero-size dimension, which raises.
    """
    path = tmp_path / "publication.nc"
    dataset = xr.Dataset({"scalar": ((), 2.0), "empty": (("timestep",), np.array([], dtype="float64"))})
    write_file(
        Publication(dataset, {"none": pd.DataFrame({"x": np.array([], dtype="float64")})}, kind=KIND, inputs=INPUTS),
        path,
        CONTAINER,
    )

    with netCDF4.Dataset(path) as raw:
        assert raw.variables["scalar"][()] == 2.0
        assert raw.variables["empty"].shape == (0,)
        assert raw.groups["tables"].groups["none"].variables["x"].shape == (0,)


def test_a_table_with_a_non_default_index_is_refused(tmp_path: Path) -> None:
    """A table is rows 0..n-1; any other index is refused, naming the table, rather than dropped.

    Killed by: silently discarding a meaningful index.
    """
    frame = pd.DataFrame({"x": [1.0, 2.0]}, index=[5, 6])
    with pytest.raises(ValueError, match="'t'"):
        write_file(
            Publication(xr.Dataset(), {"t": frame}, kind=KIND, inputs=INPUTS), tmp_path / "publication.nc", CONTAINER
        )


def test_no_module_but_the_container_states_an_encoding() -> None:
    """Only the two containers, `container.py` and `zarr_store.py`, name an encoding setting, and the legacy zarr compression helper has no counterpart.

    Killed by: a second encoding stated in the writer, the projection or the tables module.
    """
    keywords = {"zlib", "complevel", "shuffle", "chunksizes", "_FillValue"}
    stating = []
    helper_mentions = []
    for source in sorted(PACKAGE_DIR.glob("*.py")):
        text = source.read_text(encoding="utf-8")
        tree = ast.parse(text)
        names = {
            node.value for node in ast.walk(tree) if isinstance(node, ast.Constant) and isinstance(node.value, str)
        }
        names |= {node.arg for node in ast.walk(tree) if isinstance(node, ast.keyword) and node.arg}
        if names & keywords:
            stating.append(source.name)
        if "define_zarr_compression" in text:
            helper_mentions.append(source.name)
    assert stating == ["container.py", "zarr_store.py"]
    assert helper_mentions == []
