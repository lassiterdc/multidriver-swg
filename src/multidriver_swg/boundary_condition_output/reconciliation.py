"""The reconciliation: a publication's statistics table agrees with a recomputation from the series it publishes.

`reconcile(publication, tolerances, route_side)` takes each registered pair (`reconciliation.toml`: a statistics-table
column, a series variable, the `timeseries_synthesis` function that recomputes the statistic from one event's series, and
the unit conversion the two are compared under) and refuses a publication in which any event's table value lies outside
its configured tolerance of the recomputation, before anything is written. A pair passes for an event when
`|table - series| <= atol + rtol * |series|`, `numpy.isclose`'s rule, stated so the tolerance has one meaning; two
missing values agree and one missing value does not.

`ReconciliationRefusal` names, for every failing event rather than the first, the event key, the statistic, both values,
their difference, both tolerances and the stored dtypes, and it carries the same lines as `findings`. A table or series
event the other side lacks, a column or variable the publication does not hold and a pair with no configured tolerance
are each refused: a smaller comparison is never the silent outcome.

The comparison runs on the in-memory publication. The unit conversion is one factor applied to the table value, selected by
the run's route side, so the factor is tested separately (the conversion pair of `units`), not here.

`check_reconciliation(publication, inputs)` is the gate-facing check: it reads the tolerances from the publication's
`GateInputs`.
"""

from __future__ import annotations

import importlib
import tomllib
from dataclasses import dataclass
from functools import cache
from pathlib import Path
from typing import TYPE_CHECKING, Any

import numpy as np
import pandas as pd

from multidriver_swg import pairs
from multidriver_swg.boundary_condition_output.registry import PACKAGE_DIR
from multidriver_swg.boundary_condition_output.tables import Table
from multidriver_swg.boundary_condition_output.time_axis import TIME_DIMENSION
from multidriver_swg.boundary_condition_output.writer import PublicationRefusal

if TYPE_CHECKING:
    from collections.abc import Callable, Mapping

    from multidriver_swg.boundary_condition_output.writer import GateInputs, Publication

RECONCILIATION_PATH = PACKAGE_DIR / "reconciliation.toml"
STATISTICS_TABLE = "statistics"
# The event key of a series event and of a statistics-table row: the slot columns of event-occurrence-modelling.
EVENT_KEY = ("event_type", "year", "event_number")

# The factor applied to a table value under each conversion, per route side. The length conversion is the registered
# source-to-metres pair's: the current side multiplies by 0.3048 and the pre-refactor side divides by 3.28084.
CONVERSIONS: dict[str, dict[str, float]] = {
    "identity": {pairs.CURRENT: 1.0, pairs.PRE_REFACTOR: 1.0},
    "feet_to_metres": {pairs.CURRENT: 0.3048, pairs.PRE_REFACTOR: 1 / 3.28084},
}

_TOP_LEVEL_KEYS = {"pairs"}
_PAIR_KEYS = {"table_column", "series_variable", "function", "takes_step_hours", "conversion"}


class ReconciliationRefusal(PublicationRefusal):
    """A publication whose statistics table and series disagree, or a reconciliation it cannot make.

    `findings` lists every failing event, one line each.
    """

    def __init__(self, message: str, findings: tuple[str, ...] = ()):
        self.findings = tuple(findings)
        super().__init__(message)


class ReconciliationTableError(PublicationRefusal):
    """A reconciliation registry the gate cannot use."""


@dataclass(frozen=True)
class ReconciliationPair:
    """One registry row: the statistic, where the table and the series hold it, and how the two are compared."""

    name: str
    table_column: str
    series_variable: str
    function: Callable[..., float]
    takes_step_hours: bool
    conversion: str


def _text(path: Path, name: str, row: Mapping[str, Any], key: str) -> str:
    value = row[key]
    if not isinstance(value, str) or not value.strip():
        raise ReconciliationTableError(f"{path.name}: pair {name!r} key {key!r} must be non-empty text, not {value!r}")
    return value


def _resolve(path: Path, name: str, spec: str) -> Callable[..., float]:
    """The function `module:attribute` names, refusing text that is not of that form or does not import."""
    if spec.count(":") != 1 or not all(spec.split(":")):
        raise ReconciliationTableError(f"{path.name}: pair {name!r} function must be 'module:attribute', not {spec!r}")
    module_name, attribute = spec.split(":")
    try:
        function = getattr(importlib.import_module(module_name), attribute)
    except (ImportError, AttributeError) as error:
        raise ReconciliationTableError(
            f"{path.name}: pair {name!r} function {spec!r} does not import: {error}"
        ) from error
    if not callable(function):
        raise ReconciliationTableError(f"{path.name}: pair {name!r} function {spec!r} is not callable")
    return function


def load_reconciliation_pairs(path: Path | None = None) -> dict[str, ReconciliationPair]:
    """The registered pairs of the registry at `path` (`RECONCILIATION_PATH` when omitted), validated whole.

    Refuses an unknown key, a pair with a missing key, a conversion outside `CONVERSIONS`, a function that does not
    import and two pairs that compare one table column.
    """
    path = RECONCILIATION_PATH if path is None else path
    with path.open("rb") as handle:
        document = tomllib.load(handle)
    unknown = sorted(set(document) - _TOP_LEVEL_KEYS)
    if unknown:
        raise ReconciliationTableError(f"{path.name} has the unknown top-level key(s) {unknown}; it holds [pairs]")
    rows = document.get("pairs")
    if not isinstance(rows, dict) or not rows:
        raise ReconciliationTableError(f"{path.name}: declares no rows under [pairs]")
    registered: dict[str, ReconciliationPair] = {}
    columns: dict[str, str] = {}
    for name, row in rows.items():
        if not isinstance(row, dict):
            raise ReconciliationTableError(f"{path.name}: pair {name!r} is not a table")
        if set(row) != _PAIR_KEYS:
            raise ReconciliationTableError(
                f"{path.name}: pair {name!r} must hold exactly the keys {sorted(_PAIR_KEYS)}, not {sorted(row)}"
            )
        takes_step = row["takes_step_hours"]
        if not isinstance(takes_step, bool):
            raise ReconciliationTableError(f"{path.name}: pair {name!r} takes_step_hours must be true or false")
        conversion = _text(path, name, row, "conversion")
        if conversion not in CONVERSIONS:
            raise ReconciliationTableError(
                f"{path.name}: pair {name!r} conversion {conversion!r} is not one of {sorted(CONVERSIONS)}"
            )
        column = _text(path, name, row, "table_column")
        if column in columns:
            raise ReconciliationTableError(
                f"{path.name}: pairs {columns[column]!r} and {name!r} both compare {column!r}"
            )
        columns[column] = name
        registered[name] = ReconciliationPair(
            name=name,
            table_column=column,
            series_variable=_text(path, name, row, "series_variable"),
            function=_resolve(path, name, _text(path, name, row, "function")),
            takes_step_hours=takes_step,
            conversion=conversion,
        )
    return registered


@cache
def _shipped_pairs() -> dict[str, ReconciliationPair]:
    return load_reconciliation_pairs()


def registered_pair_names() -> tuple[str, ...]:
    """The names of the registered pairs, in registry order: the keys the run configuration's tolerances are stated under."""
    return tuple(_shipped_pairs())


def _tolerance(pair: str, tolerances: Mapping[str, Any]) -> tuple[float, float]:
    """The `(rtol, atol)` configured for `pair`, given as an object with those attributes or a mapping with those keys."""
    try:
        value = tolerances[pair]
    except KeyError:
        raise ReconciliationRefusal(
            f"no reconciliation tolerance is configured for the pair {pair!r}; the configured pairs are {sorted(tolerances)}"
        ) from None
    try:
        rtol, atol = (value.rtol, value.atol) if hasattr(value, "rtol") else (value["rtol"], value["atol"])
    except (KeyError, TypeError, AttributeError):
        raise ReconciliationRefusal(
            f"the tolerance of the pair {pair!r} must state rtol and atol, not {value!r}"
        ) from None
    return float(rtol), float(atol)


def _frame(table: Table | pd.DataFrame) -> pd.DataFrame:
    return table.frame if isinstance(table, Table) else table


def _event_dimension(publication: Publication) -> str:
    """The one dimension the series' event-key coordinates run along, refusing a dataset that lacks or splits them."""
    dataset = publication.dataset
    absent = [column for column in EVENT_KEY if column not in dataset.variables]
    if absent:
        raise ReconciliationRefusal(f"the series holds no event-key coordinate {', '.join(absent)} to reconcile by")
    dimensions = {dataset[column].dims for column in EVENT_KEY}
    if len(dimensions) != 1 or len(next(iter(dimensions))) != 1:
        raise ReconciliationRefusal(
            f"the series' event-key coordinates do not share one dimension: {sorted(dimensions)}"
        )
    return next(iter(dimensions))[0]


def _step_hours(publication: Publication) -> float:
    """The uniform step of the series' timestep axis in hours, refusing an axis that is absent, short or uneven."""
    dataset = publication.dataset
    if TIME_DIMENSION not in dataset.variables:
        raise ReconciliationRefusal(f"the series holds no {TIME_DIMENSION!r} axis to take the step from")
    steps = np.diff(dataset[TIME_DIMENSION].to_numpy())
    if len(steps) == 0 or (steps <= np.timedelta64(0, "ns")).any() or (steps != steps[0]).any():
        raise ReconciliationRefusal(
            f"the series' {TIME_DIMENSION!r} axis is not uniformly increasing over two or more steps"
        )
    return float(steps[0] / np.timedelta64(1, "h"))


def _reconcile_pair(
    publication: Publication,
    pair: ReconciliationPair,
    tolerance: tuple[float, float],
    factor: float,
    event_dimension: str,
    step_hours: float | None,
) -> list[str]:
    """The findings of one pair over every event of the publication."""
    dataset = publication.dataset
    if pair.series_variable not in dataset.variables:
        raise ReconciliationRefusal(f"the series holds no variable {pair.series_variable!r} for the pair {pair.name!r}")
    variable = dataset[pair.series_variable]
    if set(variable.dims) != {event_dimension, TIME_DIMENSION} or variable.ndim != 2:  # noqa: PLR2004 -- (event, timestep)
        raise ReconciliationRefusal(
            f"the series variable {pair.series_variable!r} has dimensions {variable.dims}; it must run over "
            f"({event_dimension!r}, {TIME_DIMENSION!r})"
        )
    statistics = publication.tables.get(STATISTICS_TABLE)
    if statistics is None:
        raise ReconciliationRefusal(
            f"the publication carries no {STATISTICS_TABLE!r} table to reconcile the series against"
        )
    frame = _frame(statistics)
    absent = [column for column in (*EVENT_KEY, pair.table_column) if column not in frame.columns]
    if absent:
        raise ReconciliationRefusal(f"the {STATISTICS_TABLE!r} table holds no column {', '.join(absent)}")
    if frame.duplicated(list(EVENT_KEY)).any():
        raise ReconciliationRefusal(f"the {STATISTICS_TABLE!r} table repeats an event key, so a row cannot be matched")

    table_values = dict(
        zip(
            zip(*(frame[column].tolist() for column in EVENT_KEY), strict=True),
            frame[pair.table_column].tolist(),
            strict=True,
        )
    )
    series_keys = list(zip(*(dataset[column].to_numpy().tolist() for column in EVENT_KEY), strict=True))
    values = variable.transpose(event_dimension, TIME_DIMENSION).to_numpy()
    index = dataset[TIME_DIMENSION].to_numpy()
    rtol, atol = tolerance
    stored = f"series {variable.dtype}, table {frame[pair.table_column].dtype}"
    findings: list[str] = []
    for position, key in enumerate(series_keys):
        label = ", ".join(f"{name}={value!r}" for name, value in zip(EVENT_KEY, key, strict=True))
        if key not in table_values:
            findings.append(f"event {label}: {pair.name}: the series has this event and the table has no row for it")
            continue
        event_series = pd.Series(values[position], index=index)
        recomputed = pair.function(event_series, step_hours) if pair.takes_step_hours else pair.function(event_series)
        table_value = float(table_values[key]) * factor
        if not np.isclose(table_value, recomputed, rtol=rtol, atol=atol, equal_nan=True):
            findings.append(
                f"event {label}: {pair.name} ({pair.table_column} against {pair.series_variable}): "
                f"table {table_values[key]!r} (compared as {table_value!r}), series {recomputed!r}, "
                f"difference {abs(table_value - recomputed)!r}, rtol {rtol!r}, atol {atol!r}, stored dtype {stored}"
            )
    seen = set(series_keys)
    findings.extend(
        f"event {', '.join(f'{name}={value!r}' for name, value in zip(EVENT_KEY, key, strict=True))}: {pair.name}: "
        "the table has this row and the series has no event for it"
        for key in table_values
        if key not in seen
    )
    return findings


def reconcile(publication: Publication, tolerances: Mapping[str, Any], route_side: str) -> None:
    """Refuse `publication` if any registered pair's table value lies outside its tolerance of the series recomputation.

    `tolerances` maps each registered pair name to its `rtol` and `atol`; `route_side` selects the conversion factor.
    Raises `ReconciliationRefusal` listing every failing event of every pair.
    """
    registered = _shipped_pairs()
    event_dimension = _event_dimension(publication)
    step_hours = _step_hours(publication) if any(pair.takes_step_hours for pair in registered.values()) else None
    findings: list[str] = []
    for pair in registered.values():
        factor = CONVERSIONS[pair.conversion][route_side]
        findings.extend(
            _reconcile_pair(publication, pair, _tolerance(pair.name, tolerances), factor, event_dimension, step_hours)
        )
    if findings:
        raise ReconciliationRefusal(
            f"the statistics table and the series disagree beyond tolerance in {len(findings)} case(s): "
            + "; ".join(findings),
            tuple(findings),
        )


def check_reconciliation(publication: Publication, inputs: GateInputs) -> None:
    """The gate's reconciliation check: `reconcile` under the tolerances and route side the publication's inputs carry."""
    reconcile(publication, inputs.reconciliation_tolerances, inputs.route_side)


__all__ = [
    "CONVERSIONS",
    "RECONCILIATION_PATH",
    "ReconciliationPair",
    "ReconciliationRefusal",
    "ReconciliationTableError",
    "check_reconciliation",
    "load_reconciliation_pairs",
    "reconcile",
    "registered_pair_names",
]
