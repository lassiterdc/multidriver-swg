"""The one writer and one reader of the synthesis files: the series, the statistics table and the diagnostic record.

Every file `timeseries-synthesis` passes to another row has its one writer and its one reader here, for the
generator branch and the design branch alike, which differ only in the file name a caller gives:

- the series file (`synthetic_forcing.nc`; `design_storm_forcing.nc` on the design branch) holds the root dataset
  `publisher.build_series` builds: for each event key `K` its variable `K__V` on its own elapsed-time dimension
  `time__K`, with the event key, form, arm, published variable and not-applicable attributes on the variable and the
  run-wide attributes on the dataset;
- the statistics file (`synthesis_statistics.nc`; `design_storm_synthesis_statistics.nc` on the design branch) holds
  group `tables/statistics` of one file: the frame `candidate_table.build_table` builds, one variable per column on
  the group dimension `row`, each statistic column carrying its `units`, and each text column stored with its missing
  mask;
- the diagnostic file (`synthesis_diagnostic.nc`, written only when `diagnostic_record` is on) holds group
  `tables/diagnostic`: the frame `publisher.build_diagnostic` builds.

The files are stored through `boundary_condition_output`'s publication container and encoding definition, so one
encoding governs every netCDF-4 file the toolkit writes; they are row files and not gate publications, so the gate's
checks do not run on them.

A reader refuses a malformed file and names the file and the field at fault: a series variable naming no event key and
variable as `K__V` or on other than one dimension, a variable whose dimension lacks its elapsed-time coordinate, a
variable whose values and coordinate differ in length or have none, a non-uniform or non-increasing step, two
variables of one event with different elapsed coordinates, a repeated variable of one event, a statistics table that is
not `candidate_table.read_table`'s, a statistics or diagnostic column whose stored values do not match its contract,
and any file that opens as no such group or dataset. A writer refuses a value its contract rejects before writing
anything.
"""

from __future__ import annotations

from collections.abc import Mapping
from pathlib import Path
from typing import Any

import numpy
import pandas
import xarray

# The statistics table's own integer-column contract and the diagnostic record's schema: read from the modules that
# state them, so the file form never keeps a second copy that can go stale.
from multidriver_swg.boundary_condition_output.container import NetCDF4Container
from multidriver_swg.boundary_condition_output.projection import MASK_SUFFIX
from multidriver_swg.boundary_condition_output.tables import Table, group_path
from multidriver_swg.boundary_condition_output.writer import GateInputs, Publication, write_file
from multidriver_swg.pairs import CURRENT
from multidriver_swg.timeseries_synthesis import candidate_table
from multidriver_swg.timeseries_synthesis.candidate_table import _INTEGER_COLUMNS as STATISTICS_INTEGER_COLUMNS
from multidriver_swg.timeseries_synthesis.candidate_table import CandidateTableError, StatisticsTable
from multidriver_swg.timeseries_synthesis.publisher import (
    _DIAGNOSTIC_COLUMNS as DIAGNOSTIC_COLUMNS,
)
from multidriver_swg.timeseries_synthesis.publisher import (
    _DIAGNOSTIC_FLOATS as DIAGNOSTIC_FLOATS,
)
from multidriver_swg.timeseries_synthesis.publisher import (
    _DIAGNOSTIC_INTEGERS as DIAGNOSTIC_INTEGER_COLUMNS,
)

__all__ = [
    "DIAGNOSTIC_TABLE",
    "STATISTICS_TABLE",
    "SynthesisFileError",
    "read_diagnostic",
    "read_series",
    "read_statistics",
    "series_by_event",
    "write_diagnostic",
    "write_series",
    "write_statistics",
]

STATISTICS_TABLE = "statistics"
DIAGNOSTIC_TABLE = "diagnostic"

_EVENT_KEY = "event_key"
_PUBLISHED_VARIABLE = "variable"
_SEPARATOR = "__"
# The artifact kinds these row files are shaped as; `write_file` reads neither `kind` nor `inputs`.
_SERIES_KIND = "generated_series"
_TABLE_KIND = "statistics_table"
# The inputs a row file carries inertly; the gate's checks do not run on a row file.
_ROW_INPUTS = GateInputs(occurrence_record=None, route_side=CURRENT)
_STATISTIC_SUFFIXES = ("__target", "__realized", "__residual")
# The diagnostic's nullable boolean column, stored as 1.0, 0.0 and NaN.
_PASSED_COLUMN = "passed"


def _is_missing_scalar(value: object) -> bool:
    """Whether one column value is the missing marker: `None`, `pandas.NA` or NaN."""
    if value is None or value is pandas.NA:
        return True
    return isinstance(value, float | numpy.floating) and numpy.isnan(value)


class SynthesisFileError(ValueError):
    """A synthesis series, statistics or diagnostic value the writer refuses, or a file the reader refuses."""


def _where(path: Path | None) -> str:
    """The subject of a series refusal: the file named when the reader has one, the series otherwise."""
    return "the series" if path is None else f"the series file {str(path)!r}"


def _series_dataset(series: object) -> xarray.Dataset:
    if not isinstance(series, xarray.Dataset):
        raise SynthesisFileError(f"the series is an xarray.Dataset, not {type(series).__name__}")
    return series


def _event_and_variable(raw_name: str, variable: xarray.Variable, where: str) -> tuple[str, str]:
    """The event key and published variable name the data variable `raw_name` states, refusing one that names none."""
    declared_key = variable.attrs.get(_EVENT_KEY)
    declared_variable = variable.attrs.get(_PUBLISHED_VARIABLE)
    if isinstance(declared_key, str) and isinstance(declared_variable, str):
        key, name = declared_key, declared_variable
    else:
        parts = str(raw_name).rsplit(_SEPARATOR, 1)
        if len(parts) != 2 or not parts[0].strip() or not parts[1].strip():  # noqa: PLR2004 -- key and variable
            raise SynthesisFileError(
                f"{where} carries the variable {str(raw_name)!r} in field 'variable', "
                "which names no event key and variable as `K__V`"
            )
        key, name = parts
    if not key.strip() or not name.strip():
        raise SynthesisFileError(
            f"{where} carries the variable {str(raw_name)!r} with an empty event key or variable name in field "
            "'variable'"
        )
    return key, name


def _elapsed(dataset: xarray.Dataset, dimension: str, raw_name: str, where: str) -> pandas.TimedeltaIndex:
    """The elapsed-time coordinate of `dimension`, refusing one the file does not hold or that is no elapsed time."""
    if dimension not in dataset.coords:
        raise SynthesisFileError(
            f"{where} carries {raw_name!r} on dimension {dimension!r} with no elapsed-time coordinate in field "
            f"'time__K'"
        )
    values = dataset.variables[dimension].to_numpy()
    if values.dtype.kind != "m":
        raise SynthesisFileError(
            f"{where} carries the coordinate {dimension!r} of {raw_name!r} with dtype {values.dtype} in field "
            "'time__K': an elapsed-time coordinate (timedelta64)"
        )
    return pandas.TimedeltaIndex(values)


def _uniform_step(elapsed: pandas.TimedeltaIndex, dimension: str, key: str, where: str) -> None:
    """Refuse an elapsed coordinate of one event that is non-uniform or not strictly increasing."""
    if len(elapsed) < 2:  # noqa: PLR2004 -- one sample states no step
        return
    steps = numpy.diff(elapsed.to_numpy())
    step = pandas.Timedelta(steps[0])
    if step <= pandas.Timedelta(0) or any(pandas.Timedelta(value) != step for value in steps[1:]):
        raise SynthesisFileError(f"{where} carries event {key!r} on a non-uniform step under coordinate {dimension!r}")


def series_by_event(
    dataset: xarray.Dataset, path: Path | None = None
) -> dict[str, dict[str, tuple[pandas.TimedeltaIndex, numpy.ndarray]]]:
    """The series `dataset` holds, as one mapping per event key of its published variables' elapsed values.

    Each variable is named by its `event_key` and `variable` attributes, or by its name `K__V` when it carries none;
    it is one-dimensional on an elapsed-time coordinate whose length equals its own and is at least one. The step of
    an event's coordinate is uniform and increasing, and every variable of one event shares the same coordinate. Any
    refusal names the file (when `path` is given) and the variable, event key or field at fault.
    """
    dataset = _series_dataset(dataset)
    where = _where(path)
    grouped: dict[str, dict[str, tuple[pandas.TimedeltaIndex, numpy.ndarray]]] = {}
    elapsed_by_event: dict[str, tuple[str, pandas.TimedeltaIndex]] = {}
    # `dataset.variables`, not `dataset[name]`: a DataArray built per name walks every coordinate of the dataset, which
    # is quadratic in the number of events.
    for raw_name in dataset.data_vars:
        raw = str(raw_name)
        variable = dataset.variables[raw_name]
        key, name = _event_and_variable(raw, variable, where)
        if len(variable.dims) != 1:
            raise SynthesisFileError(
                f"{where} carries {raw!r} on {len(variable.dims)} dimensions; a series variable is one variable of one "
                "event on its time dimension"
            )
        dimension = str(variable.dims[0])
        elapsed = _elapsed(dataset, dimension, raw, where)
        try:
            values = numpy.asarray(variable.values, dtype=float)
        except (TypeError, ValueError) as error:
            raise SynthesisFileError(
                f"{where} carries {raw!r} with values that are no forcing series in field 'value': {error}"
            ) from error
        if len(elapsed) != len(values) or len(elapsed) < 1:
            raise SynthesisFileError(
                f"{where} carries event {key!r} variable {name!r} with {len(values)} value(s) for {len(elapsed)} "
                "elapsed stamp(s) in field 'value'; an event states at least one sample"
            )
        by_event = grouped.setdefault(key, {})
        if name in by_event:
            raise SynthesisFileError(f"{where} repeats variable {name!r} for event {key!r} in field 'variable'")
        earlier = elapsed_by_event.get(key)
        if earlier is None:
            elapsed_by_event[key] = (dimension, elapsed)
            _uniform_step(elapsed, dimension, key, where)
        else:
            earlier_dimension, earlier_elapsed = earlier
            if not elapsed.equals(earlier_elapsed):
                raise SynthesisFileError(
                    f"{where} gives event {key!r} variables on dimensions {earlier_dimension!r} and {dimension!r} "
                    "different elapsed coordinates in field 'time__K'"
                )
        by_event[name] = (elapsed, values)
    return grouped


def _write_publication(publication: Publication, path: Path | str) -> None:
    write_file(publication, Path(path), NetCDF4Container())


def _statistics_text_columns(frame: pandas.DataFrame) -> list[str]:
    """The text columns of a statistics frame: neither an integer column nor a statistic column."""
    return [
        str(column)
        for column in frame.columns
        if column not in STATISTICS_INTEGER_COLUMNS and not str(column).endswith(_STATISTIC_SUFFIXES)
    ]


def _diagnostic_text_columns(frame: pandas.DataFrame) -> list[str]:
    """The text columns of a diagnostic frame: not an integer, number or boolean column."""
    non_text = {*DIAGNOSTIC_INTEGER_COLUMNS, *DIAGNOSTIC_FLOATS, _PASSED_COLUMN}
    return [str(column) for column in frame.columns if column not in non_text]


def _table_frame(frame: object, role: str) -> pandas.DataFrame:
    """`frame` as a table group stores it, refusing a non-frame, a reset-less row index or a non-text column name."""
    if not isinstance(frame, pandas.DataFrame):
        raise SynthesisFileError(f"{role} is a DataFrame, not {type(frame).__name__}")
    if not (isinstance(frame.index, pandas.RangeIndex) and frame.index.start == 0 and frame.index.step == 1):
        raise SynthesisFileError(f"{role} must have the default row index 0..n-1; reset its index before writing")
    non_text = [column for column in frame.columns if not isinstance(column, str)]
    if non_text:
        raise SynthesisFileError(f"{role} holds the non-text column(s) {non_text!r}; column names are text")
    return frame


def _checked_statistics_table(table: object) -> tuple[pandas.DataFrame, Mapping[str, Mapping[str, Any]]]:
    """The validated frame and column attributes of the statistics `table`, refused before anything is written."""
    if not isinstance(table, StatisticsTable):
        raise SynthesisFileError(f"the statistics table is a StatisticsTable, not {type(table).__name__}")
    role = "the statistics table"
    frame = _table_frame(table.frame, role)
    unknown = sorted(set(table.column_attrs) - set(frame.columns))
    if unknown:
        raise SynthesisFileError(f"{role} carries attributes for the column(s) {unknown}, which its frame lacks")
    for column, column_attrs in table.column_attrs.items():
        if not isinstance(column_attrs, Mapping):
            raise SynthesisFileError(
                f"{role} carries attributes of column {column!r} that are no mapping: {type(column_attrs).__name__}"
            )
    for column in frame.columns:
        raw = frame[column].to_numpy()
        if column in STATISTICS_INTEGER_COLUMNS:
            _integral_values(raw, column, role)
        elif column.endswith(_STATISTIC_SUFFIXES):
            _float_values(raw, column, role)
        else:
            _text_values(raw, column, role)
    try:
        candidate_table.read_table(frame)
    except CandidateTableError as error:
        raise SynthesisFileError(f"{role} is refused before writing: {error}") from error
    return frame, table.column_attrs


def write_series(series: xarray.Dataset, path: Path | str) -> None:
    """Write the series dataset `series` to the NetCDF-4 file `path` through the publication container."""
    dataset = _series_dataset(series)
    series_by_event(dataset)
    _write_publication(
        Publication(dataset, kind=_SERIES_KIND, inputs=_ROW_INPUTS),
        path,
    )


def read_series(path: Path | str) -> xarray.Dataset:
    """The series dataset the series file `path` holds, refusing one that is no series dataset and naming the field."""
    file = Path(path)
    try:
        with xarray.open_dataset(file, engine="netcdf4") as opened:
            dataset = opened.load()
    except Exception as error:  # noqa: BLE001 -- xarray and netCDF4 raise several file-format errors, named below
        raise SynthesisFileError(f"the series file {str(file)!r} cannot be read as a series dataset: {error}") from None
    series_by_event(dataset, file)
    return dataset


def _write_statistics_publication(
    frame: pandas.DataFrame, column_attrs: Mapping[str, Mapping[str, Any]], path: Path | str
) -> None:
    _write_publication(
        Publication(
            xarray.Dataset(),
            {STATISTICS_TABLE: Table(frame, column_attrs)},
            _statistics_text_columns(frame),
            kind=_TABLE_KIND,
            inputs=_ROW_INPUTS,
        ),
        path,
    )


def write_statistics(table: StatisticsTable, path: Path | str) -> None:
    """Write the statistics `table` (its frame and per-column attributes) to the NetCDF-4 statistics file `path`.

    The table is refused with a `SynthesisFileError` before anything is written when its row index is not the default
    one, its column attributes name no column of its frame, a column holds a value its contract rejects, or
    `candidate_table.read_table` refuses it.
    """
    frame, column_attrs = _checked_statistics_table(table)
    _write_statistics_publication(frame, column_attrs, path)


def _read_group(path: Path, name: str, role: str) -> tuple[dict[str, numpy.ndarray], dict[str, dict[str, Any]]]:
    """The raw columns and per-column attributes of group `tables/{name}` in the file `path`.

    A text column's missing values come back as `None` from its `{column}_is_missing` mask, or from the empty string
    a file written without the mask stores, and the mask variables are left out of the columns.
    """
    group = group_path(name)
    try:
        with xarray.open_dataset(path, group=group, engine="netcdf4") as opened:
            loaded = opened.load()
    except Exception as error:  # noqa: BLE001 -- xarray and netCDF4 raise several file-format errors, named below
        raise SynthesisFileError(f"the {role} file {str(path)!r} cannot be read as group {group!r}: {error}") from None
    masks = {
        str(variable)[: -len(MASK_SUFFIX)]: loaded[variable].to_numpy().astype(bool)
        for variable in loaded.data_vars
        if str(variable).endswith(MASK_SUFFIX) and str(variable)[: -len(MASK_SUFFIX)] in loaded.data_vars
    }
    columns: dict[str, numpy.ndarray] = {}
    attrs: dict[str, dict[str, Any]] = {}
    for variable in loaded.data_vars:
        key = str(variable)
        if key.endswith(MASK_SUFFIX) and key[: -len(MASK_SUFFIX)] in masks:
            continue
        values = loaded[variable].to_numpy()
        if key in masks:
            values = values.astype(object)
            values[masks[key]] = None
        columns[key] = values
        attrs[key] = dict(loaded[variable].attrs)
    return columns, attrs


def _text_values(raw: numpy.ndarray, column: str, where: str) -> numpy.ndarray:
    """The text column `column` as an object array of text with `None` for missing, refusing another stored kind."""
    texts = numpy.empty(len(raw), dtype=object)
    for position, value in enumerate(raw.tolist()):
        if _is_missing_scalar(value):
            texts[position] = None
        elif isinstance(value, str):
            texts[position] = None if value == "" else value
        else:
            raise SynthesisFileError(
                f"{where} holds {type(value).__name__} {value!r} in text column {column!r} at row {position}"
            )
    return texts


def _integral_values(raw: numpy.ndarray, column: str, where: str) -> numpy.ndarray:
    """The integer column `column` as a nullable `Int64` array, refusing a non-integral or non-finite stored value."""
    numbers: list[int | None] = []
    for position, value in enumerate(raw.tolist()):
        if _is_missing_scalar(value):
            numbers.append(None)
            continue
        if isinstance(value, bool | numpy.bool_) or not isinstance(value, int | float | numpy.integer | numpy.floating):
            raise SynthesisFileError(
                f"{where} holds {value!r} in integer column {column!r} at row {position}: a whole number"
            )
        number = float(value)
        if not numpy.isfinite(number) or number != int(number):
            raise SynthesisFileError(
                f"{where} holds {value!r} in integer column {column!r} at row {position}: a whole number"
            )
        numbers.append(int(number))
    return pandas.array(numbers, dtype="Int64")


def _float_values(raw: numpy.ndarray, column: str, where: str) -> numpy.ndarray:
    """The number column `column` as float64, refusing a stored value that is no number."""
    try:
        return numpy.asarray(raw, dtype=float)
    except (TypeError, ValueError) as error:
        raise SynthesisFileError(f"{where} holds a non-number in number column {column!r}: {error}") from error


def _boolean_values(raw: numpy.ndarray, column: str, where: str) -> numpy.ndarray:
    """The nullable boolean column `column` as a boolean array, refusing any value that is not true, false or missing."""
    values: list[bool | None] = []
    for position, value in enumerate(raw.tolist()):
        if _is_missing_scalar(value):
            values.append(None)
        elif (
            isinstance(value, bool | numpy.bool_)
            or isinstance(value, int | float | numpy.integer | numpy.floating)
            and value in (0, 1)
        ):
            values.append(bool(value))
        else:
            raise SynthesisFileError(
                f"{where} holds {value!r} in boolean column {column!r} at row {position}: a boolean or missing"
            )
    return pandas.array(values, dtype="boolean")


def read_statistics(path: Path | str) -> StatisticsTable:
    """The statistics table group `tables/statistics` of the file `path` as its frame and per-column attributes.

    The frame is restored to `candidate_table.build_table`'s dtypes (its integer columns nullable `Int64`, its
    statistic columns `float64`, its text columns objects with `None` for missing), each statistic column keeping the
    attributes (its `units`) it was written under, and the table is refused when `candidate_table.read_table` refuses
    it. A refusal names the file and the field.
    """
    file = Path(path)
    raw_columns, attrs = _read_group(file, STATISTICS_TABLE, "statistics")
    where = f"the statistics file {str(file)!r}"
    columns: dict[str, Any] = {}
    column_attrs: dict[str, dict[str, Any]] = {}
    for column, raw in raw_columns.items():
        if column in STATISTICS_INTEGER_COLUMNS:
            columns[column] = _integral_values(raw, column, where)
        elif column.endswith(_STATISTIC_SUFFIXES):
            columns[column] = _float_values(raw, column, where)
        else:
            columns[column] = _text_values(raw, column, where)
        if attrs.get(column):
            column_attrs[column] = attrs[column]
    frame = pandas.DataFrame(columns)
    try:
        candidate_table.read_table(frame)
    except CandidateTableError as error:
        raise SynthesisFileError(f"{where} holds an unreadable {STATISTICS_TABLE!r} table: {error}") from error
    return StatisticsTable(frame, column_attrs)


def _diagnostic_frame(frame: object) -> pandas.DataFrame:
    """The diagnostic frame `frame`, refused unless it holds exactly the diagnostic columns."""
    if not isinstance(frame, pandas.DataFrame):
        raise SynthesisFileError(f"the diagnostic record is a DataFrame, not {type(frame).__name__}")
    missing = [column for column in DIAGNOSTIC_COLUMNS if column not in frame.columns]
    if missing:
        raise SynthesisFileError(f"the diagnostic record lacks the columns {missing}")
    extra = [str(column) for column in frame.columns if column not in DIAGNOSTIC_COLUMNS]
    if extra:
        raise SynthesisFileError(f"the diagnostic record holds the unknown columns {extra}")
    return frame


def _checked_diagnostic_frame(frame: object) -> pandas.DataFrame:
    """The diagnostic `frame`, refused unless its columns, row index and values are what the file stores."""
    record = _table_frame(_diagnostic_frame(frame), "the diagnostic record")
    role = "the diagnostic record"
    for column in record.columns:
        raw = record[column].to_numpy()
        if column in DIAGNOSTIC_INTEGER_COLUMNS:
            _integral_values(raw, column, role)
        elif column in DIAGNOSTIC_FLOATS:
            _float_values(raw, column, role)
        elif column == _PASSED_COLUMN:
            _boolean_values(raw, column, role)
        else:
            _text_values(raw, column, role)
    return record


def _diagnostic_stored(frame: pandas.DataFrame) -> pandas.DataFrame:
    """`frame` as the diagnostic file stores it: the nullable boolean `passed` as 1.0, 0.0 and NaN."""
    stored = frame.copy()
    passed = _boolean_values(stored[_PASSED_COLUMN].to_numpy(), _PASSED_COLUMN, "the diagnostic record")
    stored[_PASSED_COLUMN] = pandas.Series(passed).astype("float64")
    return stored


def write_diagnostic(frame: pandas.DataFrame, path: Path | str) -> None:
    """Write the diagnostic record `frame` to the NetCDF-4 file `path` as group `tables/diagnostic`.

    The record is refused with a `SynthesisFileError` before anything is written when its columns, row index or a
    column's value is not what `publisher.build_diagnostic` states.
    """
    record = _checked_diagnostic_frame(frame)
    stored = _diagnostic_stored(record)
    _write_publication(
        Publication(
            xarray.Dataset(),
            {DIAGNOSTIC_TABLE: Table(stored)},
            _diagnostic_text_columns(stored),
            kind=_TABLE_KIND,
            inputs=_ROW_INPUTS,
        ),
        path,
    )


def read_diagnostic(path: Path | str) -> pandas.DataFrame:
    """The diagnostic record group `tables/diagnostic` of the file `path` as the frame `publisher.build_diagnostic` builds.

    The frame is restored to `build_diagnostic`'s dtypes (integer columns nullable `Int64`, number columns `float64`,
    `passed` the nullable boolean, the remaining columns objects with `None` for missing). A refusal names the file
    and the column.
    """
    file = Path(path)
    raw_columns, _ = _read_group(file, DIAGNOSTIC_TABLE, "diagnostic record")
    where = f"the diagnostic record file {str(file)!r}"
    missing = [column for column in DIAGNOSTIC_COLUMNS if column not in raw_columns]
    if missing:
        raise SynthesisFileError(f"{where} lacks the columns {missing}")
    extra = sorted(set(raw_columns) - set(DIAGNOSTIC_COLUMNS))
    if extra:
        raise SynthesisFileError(f"{where} holds the unknown columns {extra}")
    columns: dict[str, Any] = {}
    for column in DIAGNOSTIC_COLUMNS:
        raw = raw_columns[column]
        if column in DIAGNOSTIC_INTEGER_COLUMNS:
            columns[column] = _integral_values(raw, column, where)
        elif column in DIAGNOSTIC_FLOATS:
            columns[column] = _float_values(raw, column, where)
        elif column == _PASSED_COLUMN:
            columns[column] = _boolean_values(raw, column, where)
        else:
            columns[column] = _text_values(raw, column, where)
    frame = pandas.DataFrame(columns, columns=list(DIAGNOSTIC_COLUMNS))
    return _diagnostic_frame(frame)
