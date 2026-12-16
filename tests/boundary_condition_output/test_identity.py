"""The content identifier: one string for one stored content, and a different one for any change a consumer can see.

Class: NEW CAPABILITY. `identity` does not exist on the pre-change tree, so a pre-change run is a collection error;
each test instead names the plausible wrong implementation it is red under.

Files are written through the package writer and read back through `netCDF4` and `h5netcdf`, so the in-memory
identifier is compared with the identifier of what is on disk and not with a second in-memory path.
"""

from __future__ import annotations

import ast
from dataclasses import replace
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd
import pytest
import xarray as xr

import multidriver_swg.boundary_condition_output as package
from multidriver_swg.boundary_condition_output.container import NetCDF4Container
from multidriver_swg.boundary_condition_output.identity import (
    PREFIX,
    SCHEME,
    IdentityError,
    IdentityRefusal,
    check_identity,
    identify,
)
from multidriver_swg.boundary_condition_output.tables import Table
from multidriver_swg.boundary_condition_output.time_axis import encode_time
from multidriver_swg.boundary_condition_output.writer import GateInputs, Publication, write_file

PACKAGE_DIR = Path(package.__file__).resolve().parent
KIND = "generated_series"
INPUTS = GateInputs(occurrence_record={"n_synthetic_years": 1000}, route_side="current")


class UncompressedContainer(NetCDF4Container):
    """The netCDF-4 container with no compression, chunking or shuffle: the same values stored another way."""

    def encoding(self, dataset: xr.Dataset) -> dict[str, dict[str, Any]]:
        return {
            str(name): ({"_FillValue": variable.dtype.type(np.nan)} if variable.dtype.kind == "f" else {})
            for name, variable in dataset.data_vars.items()
        }


def root_dataset(**attrs: object) -> xr.Dataset:
    times = pd.date_range("2025-09-01 00:00", periods=4, freq="5min").to_numpy()
    dataset = xr.Dataset(
        {
            "level": (
                ("timestep",),
                np.array([0.5, np.nan, 2.0, -0.0]),
                {"units": "m", "vertical_datum": "NAVD88", "elevation_meaning": "water surface"},
            ),
            "count": (("timestep",), np.arange(4, dtype="int64"), {"units": "1"}),
            "gauge": (("timestep",), np.array(["wet", "dry", "wet", "dry"]), {"units": "1"}),
        },
        coords={"timestep": times},
        attrs={"scenario_id": "s1", "n_synthetic_years": np.int64(1000), **attrs},
    )
    return encode_time(dataset)


def publication(**attrs: object) -> Publication:
    labels = pd.DataFrame(
        {
            "label": np.array(["alpha", "b"], dtype="<U32"),
            "note": pd.Series(["x", None], dtype=object),
            "value": np.array([1.0, np.nan]),
        }
    )
    return Publication(
        root_dataset(**attrs),
        {"labels": Table(labels, {"value": {"units": "m"}}), "plain": pd.DataFrame({"n": np.arange(3)})},
        nullable=("note",),
        kind=KIND,
        inputs=INPUTS,
    )


def written_tree(pub: Publication, path: Path, container: NetCDF4Container, engine: str) -> xr.DataTree:
    write_file(pub, path, container)
    return xr.open_datatree(path, engine=engine, decode_times=False)


def test_identifier_has_the_scheme_prefix_and_sixty_four_lower_case_hex_digits() -> None:
    """The identifier is `sha256:` and 64 lower-case hex digits, and the scheme token is the one the design names.

    Killed by: a digest in another encoding or case, a truncated digest, or a changed scheme token.
    """
    identifier = identify(publication())

    assert SCHEME == "multidriver-swg-id:1.0"
    assert PREFIX == "sha256:"
    digits = identifier.removeprefix("sha256:")
    assert identifier.startswith("sha256:")
    assert len(digits) == 64
    assert digits == digits.lower()
    assert int(digits, 16) >= 0


@pytest.mark.parametrize("engine", ["netcdf4", "h5netcdf"])
@pytest.mark.parametrize("container", [NetCDF4Container(), UncompressedContainer()], ids=["zlib", "uncompressed"])
def test_identifier_computed_in_memory_equals_the_one_recomputed_from_the_written_file(
    tmp_path: Path, container: NetCDF4Container, engine: str
) -> None:
    """One content is one identifier whether it is digested in memory or read back, under any compression or engine.

    The fixture holds a `<U32` column, a nullable object column, a NaN, a `-0.0` and a reference-time axis.

    Killed by: a digest of the in-memory values (a `<U32` width, an unmasked NaN), of the file's compression, of
    the engine's string or time handling, or of an attribute spelling the file normalises.
    """
    pub = publication()
    in_memory = identify(pub)

    tree = written_tree(pub, tmp_path / "publication.nc", container, engine)
    try:
        assert identify(tree) == in_memory
    finally:
        tree.close()


def test_a_dataset_alone_equals_its_root_group_read_back(tmp_path: Path) -> None:
    """A bare root dataset and the file written from it digest alike when there are no tables.

    Killed by: an identifier that includes something only the tree form carries, such as the group name of the root.
    """
    pub = Publication(root_dataset(), kind=KIND, inputs=INPUTS)
    tree = written_tree(pub, tmp_path / "root.nc", NetCDF4Container(), "netcdf4")
    try:
        assert identify(tree) == identify(root_dataset()) == identify(pub)
    finally:
        tree.close()


def test_the_identifier_equals_the_id_attribute_the_file_carries(tmp_path: Path) -> None:
    """An identifier written into the dataset it names is the one recomputed from the file.

    Killed by: serializing the `id`, `naming_authority` or `id_scheme` attributes, which makes the identifier depend
    on itself.
    """
    pub = publication()
    identifier = identify(pub)
    stamped = replace(
        pub,
        dataset=pub.dataset.assign_attrs(id=identifier, naming_authority="example.org", id_scheme=SCHEME),
    )

    tree = written_tree(stamped, tmp_path / "stamped.nc", NetCDF4Container(), "netcdf4")
    try:
        assert tree.attrs["id"] == identifier
        assert identify(tree) == tree.attrs["id"]
    finally:
        tree.close()


def with_root_attrs(pub: Publication, **attrs: object) -> Publication:
    return replace(pub, dataset=pub.dataset.assign_attrs(**attrs))


def with_variable_attr(pub: Publication, variable: str, **attrs: object) -> Publication:
    dataset = pub.dataset.copy(deep=True)
    dataset[variable].attrs.update(attrs)
    return replace(pub, dataset=dataset)


def with_table_value(pub: Publication, name: str, column: str, row: int, value: object) -> Publication:
    table = pub.tables[name]
    assert isinstance(table, Table)
    frame = table.frame.copy()
    frame[column] = frame[column].astype(object)
    frame.loc[row, column] = value
    return replace(pub, tables={**pub.tables, name: Table(frame, table.column_attrs)})


def with_table_units(pub: Publication, units: str) -> Publication:
    table = pub.tables["labels"]
    assert isinstance(table, Table)
    return replace(pub, tables={**pub.tables, "labels": Table(table.frame, {"value": {"units": units}})})


CHANGES = {
    "units attribute": lambda pub: with_variable_attr(pub, "level", units="ft"),
    "vertical_datum": lambda pub: with_variable_attr(pub, "level", vertical_datum="MSL"),
    "tidal_epoch": lambda pub: with_variable_attr(pub, "level", tidal_epoch="1983-2001"),
    "elevation_meaning": lambda pub: with_variable_attr(pub, "level", elevation_meaning="ground"),
    "scenario_id": lambda pub: with_root_attrs(pub, scenario_id="s2"),
    "n_synthetic_years": lambda pub: with_root_attrs(pub, n_synthetic_years=np.int64(1001)),
    "parent_id": lambda pub: with_root_attrs(pub, parent_id="sha256:" + "0" * 64),
    "text value in a table": lambda pub: with_table_value(pub, "labels", "label", 1, "c"),
    "numeric value": lambda pub: replace(pub, dataset=pub.dataset.assign(count=("timestep", np.array([0, 1, 2, 4])))),
    "missing text value becoming an empty string": lambda pub: with_table_value(pub, "labels", "note", 1, ""),
    "a table column's units": lambda pub: with_table_units(pub, "ft"),
}


@pytest.mark.parametrize("change", sorted(CHANGES))
def test_a_change_a_consumer_can_see_changes_the_identifier(change: str) -> None:
    """Each listed single change to the fixture produces a different identifier.

    Killed by: an identifier that leaves out that attribute, value or table, or that conflates an empty string with a
    missing value.
    """
    base = publication()

    assert identify(CHANGES[change](base)) != identify(base)


def test_numeric_dtype_width_is_part_of_the_identifier() -> None:
    """The same integers stored as `int32` and as `int64` are different stored content.

    Killed by: an identifier that serializes values without their dtype token.
    """
    narrow = Publication(xr.Dataset({"n": (("t",), np.arange(3, dtype="int32"))}), kind=KIND, inputs=INPUTS)
    wide = Publication(xr.Dataset({"n": (("t",), np.arange(3, dtype="int64"))}), kind=KIND, inputs=INPUTS)

    assert identify(narrow) != identify(wide)


def test_negative_zero_and_every_nan_pattern_are_one_value() -> None:
    """`-0.0` equals `+0.0`, and a NaN with a payload or a sign equals a quiet NaN.

    Killed by: hashing the raw bytes of a float array without canonicalising them.
    """
    signalling = np.array([0x7FF0000000000001], dtype=np.uint64).view(np.float64)[0]
    negative_nan = np.array([0xFFF8000000000000], dtype=np.uint64).view(np.float64)[0]
    plain = xr.Dataset({"x": (("t",), np.array([0.0, np.nan, 1.0]))})
    variants = xr.Dataset({"x": (("t",), np.array([-0.0, signalling, 1.0]))})
    other = xr.Dataset({"x": (("t",), np.array([0.0, negative_nan, 1.0]))})

    assert identify(plain) == identify(variants) == identify(other)


def test_a_float32_nan_and_negative_zero_are_canonicalised_at_their_own_width() -> None:
    """The canonical NaN and zero hold for a float32 variable as they do for a float64 one.

    Killed by: a canonicalisation written for eight-byte floats only.
    """
    odd_nan = np.array([0xFFC00001], dtype=np.uint32).view(np.float32)[0]
    plain = xr.Dataset({"x": (("t",), np.array([0.0, np.nan], dtype="float32"))})
    variants = xr.Dataset({"x": (("t",), np.array([-0.0, odd_nan], dtype="float32"))})

    assert identify(plain) == identify(variants)


def test_text_values_are_length_prefixed_so_a_boundary_moved_changes_the_identifier() -> None:
    """`["ab", "c"]` and `["a", "bc"]` are different content.

    Killed by: concatenating text values with no length or separator.
    """
    left = Publication(xr.Dataset(), {"t": pd.DataFrame({"s": ["ab", "c"]})}, kind=KIND, inputs=INPUTS)
    right = Publication(xr.Dataset(), {"t": pd.DataFrame({"s": ["a", "bc"]})}, kind=KIND, inputs=INPUTS)

    assert identify(left) != identify(right)


def test_text_width_and_bytes_do_not_change_the_identifier() -> None:
    """A `<U32` column, an object column and a UTF-8 byte-string column of the same text are one content.

    Killed by: serializing the numpy text dtype, or the bytes column as a different type.
    """
    values = ["alpha", "b"]
    wide = Publication(
        xr.Dataset(), {"t": pd.DataFrame({"s": np.array(values, dtype="<U32")})}, kind=KIND, inputs=INPUTS
    )
    objects = Publication(
        xr.Dataset(), {"t": pd.DataFrame({"s": pd.Series(values, dtype=object)})}, kind=KIND, inputs=INPUTS
    )
    raw = pd.DataFrame({"s": pd.Series([v.encode() for v in values], dtype=object)})
    encoded = Publication(xr.Dataset(), {"t": raw}, kind=KIND, inputs=INPUTS)

    assert identify(wide) == identify(objects) == identify(encoded)


def test_variable_order_does_not_change_the_identifier() -> None:
    """Variables are serialized in name order, so the order a dataset was assembled in is not content.

    Killed by: iterating variables in insertion order.
    """
    forward = Publication(xr.Dataset({"a": (("t",), [1.0]), "b": (("t",), [2.0])}), kind=KIND, inputs=INPUTS)
    backward = Publication(xr.Dataset({"b": (("t",), [2.0]), "a": (("t",), [1.0])}), kind=KIND, inputs=INPUTS)

    assert identify(forward) == identify(backward)


def test_bound_to_is_the_parent_the_identifier_chains_to() -> None:
    """Passing `bound_to` equals carrying that value as `parent_id`, and a different parent is a different identifier.

    Killed by: an identifier that ignores `bound_to`, or that reads `parent_id` only from the attribute.
    """
    parent = "sha256:" + "a" * 64
    other = "sha256:" + "b" * 64
    unbound = identify(publication())

    assert identify(publication(), bound_to=parent) == identify(publication(parent_id=parent))
    assert identify(publication(), bound_to=parent) != unbound
    assert identify(publication(), bound_to=parent) != identify(publication(), bound_to=other)


def test_a_bound_to_that_contradicts_the_carried_parent_is_refused() -> None:
    """A `bound_to` different from the dataset's own `parent_id` raises and names both.

    Killed by: letting the argument silently override the attribute.
    """
    carried = "sha256:" + "a" * 64
    other = "sha256:" + "b" * 64

    with pytest.raises(IdentityError) as refusal:
        identify(publication(parent_id=carried), bound_to=other)

    assert carried in str(refusal.value)
    assert other in str(refusal.value)
    assert identify(publication(parent_id=carried), bound_to=carried) == identify(publication(parent_id=carried))


def test_a_non_integer_year_count_is_refused() -> None:
    """A float or boolean `n_synthetic_years` raises instead of being digested as text.

    Killed by: stringifying whatever the attribute holds, so `1000.0` and `1000` become two contents.
    """
    for bad in (1000.0, True):
        with pytest.raises(IdentityError):
            identify(publication(n_synthetic_years=bad))


def test_a_variable_the_identifier_cannot_serialize_is_refused() -> None:
    """A complex variable raises naming it, and does not digest to a value.

    Killed by: coercing an unsupported dtype to bytes.
    """
    with pytest.raises(IdentityError, match="'z'"):
        identify(Publication(xr.Dataset({"z": (("t",), np.array([1 + 2j]))}), kind=KIND, inputs=INPUTS))


def test_the_package_defines_no_function_comparing_two_identifiers() -> None:
    """No function of the package takes two identifiers: a consumer recomputes and compares for itself.

    Killed by: adding a `same_dataset(a, b)` or `matches(identifier, other)` helper to the package.
    """
    offenders: list[str] = []
    for source in sorted(PACKAGE_DIR.glob("*.py")):
        for node in ast.walk(ast.parse(source.read_text(encoding="utf-8"))):
            if isinstance(node, ast.FunctionDef | ast.AsyncFunctionDef):
                names = [a.arg for a in (*node.args.posonlyargs, *node.args.args, *node.args.kwonlyargs)]
                identifiers = [name for name in names if "identifier" in name or name in {"id", "parent", "bound_to"}]
                comparing = any(word in node.name for word in ("equal", "match", "same", "compare", "verify"))
                if len(identifiers) >= 2 or (comparing and identifiers):
                    offenders.append(f"{source.name}:{node.name}")

    assert offenders == []


def test_check_identity_passes_a_publication_carrying_the_identifier_of_its_content() -> None:
    """A publication whose root `id` is the identifier of its content passes the gate check.

    Killed by: a check that refuses every publication, or compares against a different serialization.
    """
    pub = publication()
    carried = with_root_attrs(pub, id=identify(pub))

    check_identity(carried, INPUTS)


def test_check_identity_refuses_a_stale_or_absent_identifier() -> None:
    """A carried `id` that is not the content's identifier, and a publication carrying none, are each refused.

    Killed by: comparing only when an `id` is present, or checking that the text has the identifier's shape.
    """
    pub = publication()
    stale = with_root_attrs(pub, id=identify(pub))
    changed = replace(stale, tables={**stale.tables, "plain": pd.DataFrame({"n": np.arange(4)})})

    with pytest.raises(IdentityRefusal, match="identifies as"):
        check_identity(changed, INPUTS)
    with pytest.raises(IdentityRefusal, match="carries no"):
        check_identity(pub, INPUTS)
