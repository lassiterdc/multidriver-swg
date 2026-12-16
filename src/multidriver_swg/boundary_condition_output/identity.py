"""The binding identifier of a published dataset: a digest of its stored values and semantic attributes.

`identify` returns `sha256:` followed by the 64 lower-case hexadecimal digits of the SHA-256 of one canonical
serialization, under the scheme token `multidriver-swg-id:1.0`. What it digests is the stored-value projection
(`projection.project`), the same function the writer calls, so a dataset digested in memory and the file written from it
agree on every value: a compression setting, a numpy text width or the engine that reads the file changes nothing.

The serialization is, in order:

1. the scheme token;
2. for each group in name order (the root is the empty name, a table is `tables/{name}`), the group name, and for each
   data variable and coordinate in name order: its name, its dimension names, its dimension sizes, its dtype token, its
   `units`, `calendar`, `vertical_datum`, `tidal_epoch` and `elevation_meaning` attributes (empty when absent) and its
   values in C order and little-endian, with `-0.0` written as `+0.0` and every NaN as one quiet-NaN bit pattern;
3. the root attribute `scenario_id` (empty when absent);
4. the decimal root attribute `n_synthetic_years` (empty when absent);
5. the identifier of the dataset it is bound to (empty when none).

A text variable's dtype token is `str`, whatever width numpy infers for it, and every text field and value is its UTF-8
bytes prefixed by their byte length. The attributes `id`, `naming_authority`, `id_scheme` and `parent_id` are never
serialized, so an identifier can be written into the dataset it names; `parent_id` enters only as the identifier of the
dataset it is bound to. The package holds no function comparing two identifiers: a consumer recomputes an identifier
from the artifact and compares it with the one it holds.
"""

from __future__ import annotations

import hashlib
import struct
from collections.abc import Collection, Iterable

import numpy as np
import xarray as xr

from multidriver_swg.boundary_condition_output.container import Container, NetCDF4Container
from multidriver_swg.boundary_condition_output.projection import project
from multidriver_swg.boundary_condition_output.tables import Table, group_path, table_dataset
from multidriver_swg.boundary_condition_output.writer import GateInputs, Publication, PublicationRefusal

SCHEME = "multidriver-swg-id:1.0"
PREFIX = "sha256:"
PARENT_ATTRIBUTE = "parent_id"

# The variable attributes the identifier serializes, in the order it serializes them.
_VARIABLE_ATTRIBUTES = ("units", "calendar", "vertical_datum", "tidal_epoch", "elevation_meaning")

# One quiet-NaN bit pattern per floating-point width, and the unsigned integer type that carries it.
_QUIET_NAN = {2: (np.uint16, 0x7E00), 4: (np.uint32, 0x7FC00000), 8: (np.uint64, 0x7FF8000000000000)}


class IdentityError(ValueError):
    """A dataset the identifier cannot serialize, or a parent identifier that contradicts the dataset's own."""


class IdentityRefusal(PublicationRefusal):
    """A publication whose carried identifier is absent or differs from the identifier of its content."""


def _text(value: str) -> bytes:
    """`value` as UTF-8 prefixed by its byte length."""
    encoded = value.encode("utf-8")
    return struct.pack("<Q", len(encoded)) + encoded


def _attribute_text(value: object) -> str:
    """An attribute value as the text the identifier serializes."""
    if value is None:
        return ""
    if isinstance(value, bytes):
        return value.decode("utf-8")
    if isinstance(value, np.generic):
        return str(value.item())
    return str(value)


def _numbers(name: str, values: np.ndarray) -> tuple[str, bytes]:
    """The dtype token and the canonical little-endian bytes of a numeric variable."""
    kind = values.dtype.kind
    if kind not in "biuf":
        raise IdentityError(f"the variable {name!r} has dtype {values.dtype}, which the identifier does not serialize")
    token = f"{kind}{values.dtype.itemsize}"
    little = np.ascontiguousarray(values, dtype=values.dtype.newbyteorder("<"))
    if kind == "f":
        # `+ 0.0` turns -0.0 into +0.0 and leaves every other value as it is.
        little = np.ascontiguousarray(little + little.dtype.type(0.0), dtype=little.dtype)
        unsigned, pattern = _QUIET_NAN[values.dtype.itemsize]
        stored = np.dtype(unsigned).newbyteorder("<")
        bits = np.where(np.isnan(little), unsigned(pattern), little.view(stored)).astype(stored)
        return token, bits.tobytes(order="C")
    return token, little.tobytes(order="C")


def _texts(name: str, values: np.ndarray) -> bytes:
    """The canonical bytes of a text variable: each value as UTF-8 prefixed by its byte length, in C order."""
    out = bytearray()
    for value in values.ravel(order="C").tolist():
        if not isinstance(value, str):
            raise IdentityError(f"the text variable {name!r} holds {type(value).__name__} {value!r} after projection")
        out += _text(value)
    return bytes(out)


def _variable(name: str, variable: xr.Variable) -> bytes:
    """The canonical record of one stored variable."""
    out = bytearray(_text(name))
    out += struct.pack("<Q", variable.ndim)
    for dimension in variable.dims:
        out += _text(str(dimension))
    for size in variable.shape:
        out += struct.pack("<Q", size)
    values = np.asarray(variable.values)
    if values.dtype.kind in "USO":
        token, body = "str", _texts(name, values)
    else:
        token, body = _numbers(name, values)
    out += _text(token)
    for attribute in _VARIABLE_ATTRIBUTES:
        out += _text(_attribute_text(variable.attrs.get(attribute)))
    out += body
    return bytes(out)


def _group(path: str, dataset: xr.Dataset) -> bytes:
    """The canonical record of one group: its name and each of its variables in name order."""
    variables = sorted((str(name), variable) for name, variable in dataset.variables.items())
    out = bytearray(_text(path))
    out += struct.pack("<Q", len(variables))
    for name, variable in variables:
        out += _variable(name, variable)
    return bytes(out)


def _count(root: xr.Dataset) -> str:
    """The decimal `n_synthetic_years` the root carries, or the empty text when it carries none."""
    value = root.attrs.get("n_synthetic_years")
    if value is None:
        return ""
    if isinstance(value, bool) or not isinstance(value, int | np.integer):
        raise IdentityError(f"n_synthetic_years must be an integer, not {value!r}")
    return str(int(value))


def _groups(source: xr.Dataset | xr.DataTree | Publication) -> Iterable[tuple[str, xr.Dataset]]:
    """The groups of `source` as `(group name, dataset)`, before projection."""
    if isinstance(source, Publication):
        yield "", source.dataset
        for name, table in source.tables.items():
            yield group_path(name), table_dataset(name, table if isinstance(table, Table) else Table(table))
    elif isinstance(source, xr.DataTree):
        for node in source.subtree:
            yield node.path.strip("/"), node.to_dataset(inherit=False)
    else:
        yield "", source


def identify(
    dataset: xr.Dataset | xr.DataTree | Publication,
    bound_to: str | None = None,
    container: Container | None = None,
    *,
    nullable: Collection[str] = (),
) -> str:
    """The binding identifier of `dataset`, chained to the dataset `bound_to` names.

    `dataset` is the root dataset alone, a `Publication` (its root and each table, as the writer stores them), or the
    `xarray.DataTree` of a file opened with time decoding disabled (`xarray.open_datatree(path, decode_times=False)`); all three
    digest to the same identifier for the same stored content. `nullable` names the text columns that may be missing,
    as `Publication.nullable` does, and applies to a bare dataset or tree; a `Publication` carries its own.

    `bound_to` defaults to the root attribute `parent_id` when the dataset carries one. A `bound_to` that differs from
    a `parent_id` the dataset carries is refused.
    """
    stored_container = NetCDF4Container() if container is None else container
    nullable_names = dataset.nullable if isinstance(dataset, Publication) else nullable
    projected: dict[str, xr.Dataset] = {}
    for path, group in _groups(dataset):
        if path in projected:
            raise IdentityError(f"the group {path!r} occurs twice")
        projected[path] = project(group, stored_container, nullable=nullable_names)
    root = projected.get("")
    if root is None:
        raise IdentityError("the dataset has no root group")

    carried_parent = root.attrs.get(PARENT_ATTRIBUTE)
    carried_text = "" if carried_parent is None else _attribute_text(carried_parent)
    if bound_to is not None and carried_text and bound_to != carried_text:
        raise IdentityError(f"bound_to {bound_to!r} differs from the dataset's own parent_id {carried_text!r}")
    parent = bound_to if bound_to is not None else carried_text

    digest = hashlib.sha256()
    digest.update(_text(SCHEME))
    # A group holding no variable (the `tables` parent of the table groups) states nothing and is not serialized.
    for path in sorted(path for path, group in projected.items() if group.variables):
        digest.update(_group(path, projected[path]))
    digest.update(_text(_attribute_text(root.attrs.get("scenario_id"))))
    digest.update(_text(_count(root)))
    digest.update(_text(parent))
    return PREFIX + digest.hexdigest()


ID_ATTRIBUTE = "id"


def check_identity(publication: Publication, inputs: GateInputs) -> None:
    """The gate's identity check: the root attribute `id` the publication carries equals `identify` of the publication.

    Raises `IdentityRefusal` naming both identifiers when they differ, and when the publication carries no `id`.
    """
    del inputs
    carried = publication.dataset.attrs.get(ID_ATTRIBUTE)
    computed = identify(publication)
    if carried is None:
        raise IdentityRefusal(f"the publication carries no {ID_ATTRIBUTE!r}; its identifier is {computed}")
    carried_text = _attribute_text(carried)
    if carried_text != computed:
        raise IdentityRefusal(
            f"the publication carries {ID_ATTRIBUTE} {carried_text!r}, but its content identifies as {computed}"
        )


__all__ = ["ID_ATTRIBUTE", "PREFIX", "SCHEME", "IdentityError", "IdentityRefusal", "check_identity", "identify"]
