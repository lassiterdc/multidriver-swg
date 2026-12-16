"""The stored-value projection: what the container stores, compared on logical fields and never on numpy's dtype string.

Class: NEW CAPABILITY. Neither `project` nor the writer exists on the pre-change tree, so a pre-change run is a
collection error; each test instead names the plausible wrong implementation it is red under.

A text column's numpy dtype is incidental (`<U32` and `object` hold the same strings), so every text check reads the
canonical type token, the Python values and the dimensions, which is what the file and the identifier both see.
"""

from __future__ import annotations

from pathlib import Path

import netCDF4
import numpy as np
import pandas as pd
import pytest
import xarray as xr

from multidriver_swg.boundary_condition_output.container import NetCDF4Container
from multidriver_swg.boundary_condition_output.projection import MASK_SUFFIX, ProjectionError, project
from multidriver_swg.boundary_condition_output.tables import Table, read_table
from multidriver_swg.boundary_condition_output.writer import GateInputs, Publication, write_file

CONTAINER = NetCDF4Container()
KIND = "generated_series"
INPUTS = GateInputs(occurrence_record={"n_synthetic_years": 1000}, route_side="current")

# The text columns the reviewers measured: a fixed-width unicode column of two widths, an object column and a
# byte-string column, each with the strings it must project to.
TEXT_INPUTS = {
    "unicode_32": (np.array(["alpha", "b"], dtype="<U32"), ["alpha", "b"]),
    "unicode_20": (np.array(["wet", "dry"], dtype="<U20"), ["wet", "dry"]),
    "object": (np.array(["alpha", "b"], dtype=object), ["alpha", "b"]),
    "bytes": (np.array([b"wet", b"dry"], dtype="|S3"), ["wet", "dry"]),
}


def token(values: np.ndarray) -> str:
    """The canonical type token of a text column: `str` when every value is a Python string."""
    return "str" if all(isinstance(value, str) for value in values.tolist()) else "other"


def table_file(tmp_path: Path, frame: pd.DataFrame, nullable: tuple[str, ...] = ()) -> Path:
    """Write `frame` as the table `t` of a publication whose root is empty and return the file."""
    path = tmp_path / "publication.nc"
    write_file(Publication(xr.Dataset(), {"t": Table(frame)}, nullable, kind=KIND, inputs=INPUTS), path, CONTAINER)
    return path


@pytest.mark.parametrize("case", sorted(TEXT_INPUTS))
def test_text_projects_and_reads_back_as_one_dimensional_strings(tmp_path: Path, case: str) -> None:
    """A text column of any numpy width or kind is stored as a variable-length string on `row`.

    Killed by: writing a `<U32` or byte column through xarray unprojected, which stores a character array on a second
    dimension, or a projection that keeps the numpy width in the stored values.
    """
    values, expected = TEXT_INPUTS[case]
    frame = pd.DataFrame({"col": values})
    path = table_file(tmp_path, frame)

    projected = project(xr.Dataset({"col": (("row",), values)}), CONTAINER)["col"]
    assert token(projected.values) == "str"
    assert projected.values.tolist() == expected
    assert projected.dims == ("row",)

    with xr.open_dataset(path, group="tables/t", engine="netcdf4", decode_cf=False) as stored:
        read = stored["col"]
        assert token(read.values) == "str"
        assert read.values.tolist() == expected
        assert read.dims == ("row",)
        assert set(stored.variables) == {"col"}

    with netCDF4.Dataset(path) as raw:
        variable = raw.groups["tables"].groups["t"].variables["col"]
        assert variable.dtype is str
        assert variable.dimensions == ("row",)


def test_text_projection_does_not_depend_on_the_numpy_width() -> None:
    """The same strings projected from `<U32`, object and byte columns give equal stored values.

    Killed by: a projection that keeps the source dtype, so the identifier of one column differs by width.
    """
    same = [TEXT_INPUTS[case][0] for case in ("unicode_32", "object")]
    same.append(np.array([b"alpha", b"b"], dtype="|S5"))
    stored = [project(xr.Dataset({"col": (("row",), values)}), CONTAINER)["col"].values.tolist() for values in same]
    assert stored == [["alpha", "b"]] * 3


def test_missing_text_in_a_column_that_is_not_nullable_is_refused() -> None:
    """A missing value is refused, naming the column; it is never stored as a string.

    Killed by: storing `None` as "None" or "nan", or silently dropping the row.
    """
    for missing in (None, float("nan")):
        dataset = xr.Dataset({"label": (("row",), np.array(["a", missing], dtype=object))})
        with pytest.raises(ProjectionError, match="'label'"):
            project(dataset, CONTAINER)


def test_nullable_text_is_stored_as_empty_string_with_a_mask_that_reads_back_equal(tmp_path: Path) -> None:
    """An empty string and a missing value stay distinct on disk and in `read_table`.

    Killed by: a projection that stores a missing value as "" with no mask, so the two collapse.
    """
    values = np.array(["a", "", None, "b"], dtype=object)
    frame = pd.DataFrame({"label": values, "n": np.arange(4, dtype="int64")})
    path = table_file(tmp_path, frame, nullable=("label",))

    projected = project(xr.Dataset({"label": (("row",), values)}), CONTAINER, nullable=("label",))
    assert projected["label"].values.tolist() == ["a", "", "", "b"]
    assert projected[f"label{MASK_SUFFIX}"].values.tolist() == [0, 0, 1, 0]
    assert projected[f"label{MASK_SUFFIX}"].dtype == np.uint8
    assert projected[f"label{MASK_SUFFIX}"].dims == ("row",)

    with xr.open_dataset(path, group="tables/t", engine="netcdf4", decode_cf=False) as stored:
        assert stored["label"].values.tolist() == ["a", "", "", "b"]
        assert stored[f"label{MASK_SUFFIX}"].values.tolist() == [0, 0, 1, 0]

    read = read_table(path, "t")
    assert read["label"].tolist() == ["a", "", None, "b"]
    assert list(read.columns) == ["label", "n"]
    assert read["n"].tolist() == [0, 1, 2, 3]


def test_text_that_is_not_valid_utf8_is_refused() -> None:
    """Undecodable bytes are refused, naming the column, rather than replaced.

    Killed by: decoding with errors="replace" or "ignore".
    """
    dataset = xr.Dataset({"raw": (("row",), np.array([b"ok", b"\xff\xfe"], dtype="|S2"))})
    with pytest.raises(ProjectionError, match="'raw'.*UTF-8"):
        project(dataset, CONTAINER)


def test_numbers_are_stored_with_the_containers_fill_value_and_integers_without() -> None:
    """A float variable carries NaN as its fill value; an integer variable carries none.

    Killed by: omitting the fill from the projection, so the identifier reads a variable the file stores differently.
    """
    dataset = xr.Dataset(
        {
            "level": (("row",), np.array([1.0, np.nan])),
            "count": (("row",), np.array([1, 2], dtype="int64")),
        }
    )
    projected = project(dataset, CONTAINER)
    assert np.isnan(projected["level"].attrs["_FillValue"])
    assert "_FillValue" not in projected["count"].attrs
    assert projected["level"].values.tolist()[0] == 1.0
    assert projected["count"].dtype == np.int64


def test_time_is_projected_to_the_encoded_offsets() -> None:
    """A datetime variable projects to integer offsets with the units its encoding states.

    Killed by: leaving datetimes in the projection, so the identifier digests nanoseconds the file never stores.
    """
    times = pd.date_range("2025-08-31", periods=3, freq="5min").to_numpy()
    time = xr.Variable(("timestep",), times, encoding={"units": "minutes since 2025-08-31", "dtype": "int64"})
    projected = project(xr.Dataset(coords={"timestep": time}), CONTAINER)["timestep"]
    assert projected.dtype == np.int64
    assert projected.values.tolist() == [0, 5, 10]
    assert projected.attrs["units"] == "minutes since 2025-08-31"
    assert projected.attrs["calendar"] == "proleptic_gregorian"


def test_projection_does_not_change_its_input() -> None:
    """Projecting leaves the caller's dataset as it was.

    Killed by: encoding in place, which would make a second projection (the identifier after the writer) differ.
    """
    values = np.array([b"wet", b"dry"], dtype="|S3")
    dataset = xr.Dataset({"col": (("row",), values), "level": (("row",), np.array([1.0, 2.0]))})
    project(dataset, CONTAINER)
    assert dataset["col"].dtype == np.dtype("|S3")
    assert dataset["level"].attrs == {}
    assert dataset["level"].encoding == {}
