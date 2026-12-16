"""The label-table contract: the key of each label table, the gate's duplicate-key check and the long-table reader.

`event-frequency-assessment` publishes two label tables, `labels_univariate` and `labels_multivariate`, in long form
(one row per key, no wide pivot). `label_tables.toml` declares, per table, its key columns in order, its other columns,
and per row class the columns a row of that class does not carry; `load_label_contracts` reads it and refuses a key it
does not know.

`check_label_keys` is the required check of the artifact kind `label_tables`. It refuses a publication that carries no
label table, a label table missing a key column or holding a missing key value, and a table whose key columns do not
identify each row once, naming the table and the first repeated key (the first row, in table order, whose key an earlier
row already holds).

`read_label_table` returns a published label table as written, with its declared key columns first and in their declared
order, and its nullable columns restored by `tables.read_table`. It is the fixture `event-frequency-assessment`'s `T-21`
tests against.
"""

from __future__ import annotations

import tomllib
from dataclasses import dataclass
from functools import cache
from typing import TYPE_CHECKING, Any

import pandas as pd

from multidriver_swg.boundary_condition_output.registry import PACKAGE_DIR
from multidriver_swg.boundary_condition_output.tables import Table, read_table
from multidriver_swg.boundary_condition_output.writer import PublicationRefusal

if TYPE_CHECKING:
    from collections.abc import Mapping
    from pathlib import Path

    from multidriver_swg.boundary_condition_output.writer import GateInputs, Publication

LABEL_TABLES_PATH = PACKAGE_DIR / "label_tables.toml"

_TABLE_KEYS = {"key", "columns", "conditional", "row_classes"}
_REQUIRED_TABLE_KEYS = {"key", "columns", "row_classes"}
_ROW_CLASS_KEYS = {"absent"}


class LabelTableError(ValueError):
    """A label-table contract file that cannot be read, or a table name the contract does not declare."""


class LabelKeyRefusal(PublicationRefusal):
    """A label table whose key columns do not identify each row once; `table` and `key` name the first repeated key."""

    def __init__(self, message: str, table: str | None = None, key: tuple[Any, ...] | None = None):
        self.table = table
        self.key = key
        super().__init__(message)


@dataclass(frozen=True)
class LabelContract:
    """One label table's declared shape: key columns in order, other columns, and the columns each row class lacks."""

    name: str
    key: tuple[str, ...]
    columns: tuple[str, ...]
    conditional: tuple[str, ...]
    absent_by_class: Mapping[str, tuple[str, ...]]

    def nullable_columns(self, row_class: str | None = None) -> tuple[str, ...]:
        """The columns that are missing in some row: those of `row_class` alone, or of every class when it is `None`.

        A conditional column (carried by a row's own value, such as the exceedance rate of a peaks-over-threshold fit) is
        always nullable. Columns come back in table order.
        """
        if row_class is None:
            absent = {column for columns in self.absent_by_class.values() for column in columns}
        elif row_class in self.absent_by_class:
            absent = set(self.absent_by_class[row_class])
        else:
            raise LabelTableError(f"the label table {self.name!r} declares no row class {row_class!r}")
        absent |= set(self.conditional)
        return tuple(column for column in self.columns if column in absent)


def _text_list(path: Path, owner: str, key: str, value: object) -> tuple[str, ...]:
    """`value` as a tuple of text, refusing anything that is not a list of text."""
    if not isinstance(value, list) or not all(isinstance(item, str) for item in value):
        raise LabelTableError(f"{path.name}: {owner} {key!r} must be a list of text")
    return tuple(value)


def _contract(path: Path, name: str, row: object) -> LabelContract:
    """The contract of the table `name` from its parsed row, validated whole."""
    if not isinstance(row, dict):
        raise LabelTableError(f"{path.name}: table {name!r} is not a table")
    unknown = sorted(set(row) - _TABLE_KEYS)
    if unknown or not set(row) >= _REQUIRED_TABLE_KEYS:
        raise LabelTableError(
            f"{path.name}: table {name!r} must hold {sorted(_REQUIRED_TABLE_KEYS)} and may hold 'conditional'; "
            f"unknown key(s) {unknown}"
        )
    owner = f"table {name!r}"
    key = _text_list(path, owner, "key", row["key"])
    columns = _text_list(path, owner, "columns", row["columns"])
    conditional = _text_list(path, owner, "conditional", row.get("conditional", []))
    if not key:
        raise LabelTableError(f"{path.name}: {owner} declares no key column")
    everything = key + columns
    if len(set(everything)) != len(everything):
        raise LabelTableError(f"{path.name}: {owner} repeats a column among its key and columns")
    if set(conditional) - set(columns):
        raise LabelTableError(f"{path.name}: {owner} 'conditional' names a column outside 'columns'")
    classes = row["row_classes"]
    if not isinstance(classes, dict) or not classes:
        raise LabelTableError(f"{path.name}: {owner} declares no row classes")
    absent_by_class: dict[str, tuple[str, ...]] = {}
    for class_name, class_row in classes.items():
        if not isinstance(class_row, dict) or set(class_row) != _ROW_CLASS_KEYS:
            raise LabelTableError(f"{path.name}: {owner} row class {class_name!r} must hold exactly the key 'absent'")
        absent = _text_list(path, f"{owner} row class {class_name!r}", "absent", class_row["absent"])
        if set(absent) - set(columns):
            raise LabelTableError(
                f"{path.name}: {owner} row class {class_name!r} 'absent' names a column outside 'columns'"
            )
        absent_by_class[class_name] = absent
    return LabelContract(name, key, columns, conditional, absent_by_class)


@cache
def _load(path: Path) -> dict[str, LabelContract]:
    """The contracts of the file at `path`, validated whole."""
    with path.open("rb") as handle:
        document = tomllib.load(handle)
    unknown = sorted(set(document) - {"tables"})
    if unknown:
        raise LabelTableError(f"{path.name} has the unknown top-level key(s) {unknown}; it holds [tables]")
    tables = document.get("tables")
    if not isinstance(tables, dict) or not tables:
        raise LabelTableError(f"{path.name}: declares no rows under [tables]")
    return {name: _contract(path, name, row) for name, row in tables.items()}


def load_label_contracts(path: Path | None = None) -> dict[str, LabelContract]:
    """Each declared label table's contract, from `path` (`LABEL_TABLES_PATH` when omitted)."""
    return dict(_load(LABEL_TABLES_PATH if path is None else path))


def _frame(table: Table | pd.DataFrame) -> pd.DataFrame:
    """The data frame of a table that is a `Table` or a bare frame."""
    return table.frame if isinstance(table, Table) else table


def _native(value: Any) -> Any:
    """`value` as a plain Python scalar where it is a numpy one, so a key prints as written."""
    return value.item() if hasattr(value, "item") else value


def check_table_keys(contract: LabelContract, frame: pd.DataFrame) -> None:
    """Refuse `frame` when it misses a key column, holds a missing key value, or repeats a key.

    The refusal names the table and, for a repeat, the first row (in table order) whose key an earlier row holds.
    """
    absent = [column for column in contract.key if column not in frame.columns]
    if absent:
        raise LabelKeyRefusal(
            f"the label table {contract.name!r} has no key column {', '.join(absent)}; its key is {list(contract.key)}",
            table=contract.name,
        )
    keys = frame.loc[:, list(contract.key)]
    missing = keys.isna().any(axis=1)
    if missing.any():
        position = int(missing.to_numpy().argmax())
        row = [_native(value) for value in keys.iloc[position]]
        raise LabelKeyRefusal(
            f"the label table {contract.name!r} has a missing key value in row {position}: "
            f"{dict(zip(contract.key, row, strict=True))}",
            table=contract.name,
        )
    repeated = keys.duplicated(keep="first")
    if repeated.any():
        position = int(repeated.to_numpy().argmax())
        row = tuple(_native(value) for value in keys.iloc[position])
        raise LabelKeyRefusal(
            f"the label table {contract.name!r} repeats the key {dict(zip(contract.key, row, strict=True))} "
            f"(row {position}); its key columns {list(contract.key)} must identify each row once",
            table=contract.name,
            key=row,
        )


def check_label_keys(publication: Publication, inputs: GateInputs) -> None:  # noqa: ARG001 -- the gate's check signature
    """The gate's label-table check: every label table of the publication is identified once by its declared key.

    Refuses a publication that carries no declared label table, and any declared label table that `check_table_keys`
    refuses, in the order the contract declares the tables.
    """
    contracts = load_label_contracts()
    carried = [name for name in contracts if name in publication.tables]
    if not carried:
        raise LabelKeyRefusal(
            f"the publication carries none of the label tables {sorted(contracts)}; its tables are "
            f"{sorted(publication.tables)}"
        )
    for name in carried:
        check_table_keys(contracts[name], _frame(publication.tables[name]))


def read_label_table(path: Path, name: str) -> pd.DataFrame:
    """The label table `name` of the file at `path`, as written, with its declared key columns first and in order.

    Missing values come back as `tables.read_table` restores them. Raises `LabelTableError` for a name the contract
    does not declare and for a table that lacks a declared key column. The key is not checked here; the gate does it.
    """
    contracts = load_label_contracts()
    if name not in contracts:
        raise LabelTableError(f"{name!r} is not a label table; the label tables are {sorted(contracts)}")
    contract = contracts[name]
    frame = read_table(path, name)
    absent = [column for column in contract.key if column not in frame.columns]
    if absent:
        raise LabelTableError(f"the label table {name!r} in {path.name} has no key column {', '.join(absent)}")
    rest = [column for column in frame.columns if column not in contract.key]
    return frame.loc[:, [*contract.key, *rest]]
