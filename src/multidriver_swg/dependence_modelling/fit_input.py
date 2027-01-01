"""The input of a joint-model fit: each class's copula input table, its accepted marginals and its fit setting.

A class's vine is fitted to the copula input table that the marginal-fitting system publishes, in the row order that
system states, under the fit setting the run's selection document carries for the class. This module reads the two
published files, `accepted_marginals.json` and `copula_input.json`, and joins them with the modelled statistics of each
class and the selection's dependence entries into one value per class. It reads, restricts and checks; it fits nothing
and calls no vine library, so every refusal below happens before a library call could.

THE FILES. `copula_input.json` is `{"classes": {class: {"route", "count", "columns", "events", "rows"}}}`: the route
value that built the table, the number of events the producer states, the statistics naming the columns, the identifier
of the event of each row, and the rows of numbers. `accepted_marginals.json` is `{"classes": {class: {"accepted":
{statistic: {"fit_identifier": ...}}}}}`. A reader takes the keys it needs from a file another system writes and leaves
the rest alone, so a producer that adds a key does not break this read.

WHAT IS REFUSED, with the class, the statistic or the row named:
- a class the selection names that a file lacks, a table with no stated count, and a count that is not the number of
  rows, because the count is the producer's statement and a table whose rows disagree with it was cut or padded;
- a statistic that a class's selection entry, its modelled statistics, its columns and its accepted marginals do not all
  hold, because a column nothing selects and a selection nothing fills are both dangling;
- a conditioning statistic that is not one of the class's statistics, because the setting could not be fitted;
- a cell that is missing, not a plain number, or not finite, naming the row and the statistic, because the vine library
  would fail on it or, worse, fit around it.

WHAT IS NOT DECIDED HERE. The table is the complete-event copula input and is used as published: no row is dropped and no
value is imputed. The order of the columns is the order of the class's modelled statistics, whatever order the file
writes them in, so a fit never depends on a producer's column order.
"""

from __future__ import annotations

import json
import math
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import numpy as np

from multidriver_swg.run_configuration import DependenceSelection, FitSetting

# The route values a copula input table may state; the marginal-fitting system builds the table under one of them.
ROUTES = ("fitted-marginal", "rank")


class FitInputError(ValueError):
    """A fit input that cannot be read or used, with the file, class, statistic or row in its message."""


@dataclass(frozen=True)
class ClassFitInput:
    """Everything one class's fit reads: its table, the events of its rows, its accepted marginals and its fit setting.

    - `statistics` — the class's modelled statistics, in the order of the table's columns.
    - `table` — the copula input, one row per complete event and one column per statistic, read-only.
    - `events` — the identifier of the event of each row, in row order.
    - `count` — the number of events the producer states, equal to the number of rows.
    - `route` — the route value the producer built the table under.
    - `accepted` — the fit identifier of each statistic's accepted marginal, as the producer spells it.
    - `fit_setting` — the setting the run's selection carries for the class.
    - `accepted_fits` — each statistic's accepted marginal entry as the producer states it.
    - `clipped` — whether the producer clipped the table's cells, which it states by publishing its clipped-cell counts.
    """

    event_class: str
    statistics: tuple[str, ...]
    table: np.ndarray
    events: tuple[str, ...]
    count: int
    route: str
    accepted: Mapping[str, str]
    fit_setting: FitSetting
    accepted_fits: Mapping[str, Mapping[str, Any]] = field(default_factory=dict)
    clipped: bool = False


def _read_json(path: Path, role: str) -> Mapping[str, Any]:
    try:
        document = json.loads(Path(path).read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as error:
        raise FitInputError(f"{role} {str(path)!r} cannot be read as JSON: {error}") from error
    if not isinstance(document, dict) or not isinstance(document.get("classes"), dict):
        raise FitInputError(
            f"{role} {str(path)!r} holds no 'classes' table: it is one object of that name keyed by class"
        )
    return document["classes"]


def _class_entry(classes: Mapping[str, Any], event_class: str, role: str) -> Mapping[str, Any]:
    entry = classes.get(event_class)
    if not isinstance(entry, dict):
        raise FitInputError(f"{role} holds no entry for the class {event_class!r} that the selection names")
    return entry


def _statement(statistics: Iterable[str]) -> str:
    return ", ".join(repr(name) for name in statistics)


def _same_statistics(event_class: str, role: str, held: Sequence[str], expected: Sequence[str]) -> None:
    """Refuse a statistic one side holds and the modelled statistics do not, and one the modelled statistics hold and it does not."""
    if len(set(held)) != len(held):
        raise FitInputError(f"class {event_class!r}: {role} names a statistic more than once: {_statement(held)}")
    extra = [name for name in held if name not in expected]
    lacking = [name for name in expected if name not in held]
    if extra or lacking:
        raise FitInputError(
            f"class {event_class!r}: {role} and the modelled statistics disagree; "
            f"it holds {_statement(extra) or 'nothing extra'} that no modelled statistic is, "
            f"and lacks {_statement(lacking) or 'nothing'} that a modelled statistic is"
        )


def _cell(value: object, event_class: str, row: int, event: str, statistic: str) -> float:
    where = f"class {event_class!r}, row {row} (event {event!r}), statistic {statistic!r}"
    if value is None:
        raise FitInputError(f"{where}: the cell is missing; the copula input holds complete events only")
    if isinstance(value, bool) or not isinstance(value, int | float):
        raise FitInputError(f"{where}: the cell is {value!r}, which is not a number")
    if not math.isfinite(value):
        raise FitInputError(f"{where}: the cell is {value!r}, which is not finite")
    return float(value)


def _table(
    event_class: str, entry: Mapping[str, Any], statistics: Sequence[str]
) -> tuple[np.ndarray, tuple[str, ...], int]:
    count = entry.get("count")
    if count is None:
        raise FitInputError(
            f"class {event_class!r}: copula_input states no count; the producer states how many events the table holds "
            "and the fit does not infer it from the rows"
        )
    if isinstance(count, bool) or not isinstance(count, int) or count < 1:
        raise FitInputError(
            f"class {event_class!r}: copula_input states the count {count!r}, which is not a positive whole number"
        )
    columns, rows, events = entry.get("columns"), entry.get("rows"), entry.get("events")
    if not isinstance(columns, list) or not isinstance(rows, list) or not isinstance(events, list):
        raise FitInputError(f"class {event_class!r}: copula_input holds no 'columns', 'rows' and 'events' lists")
    _same_statistics(event_class, "the columns of copula_input", columns, statistics)
    if len(rows) != count or len(events) != count:
        raise FitInputError(
            f"class {event_class!r}: copula_input states the count {count} but holds {len(rows)} rows and "
            f"{len(events)} event identifiers; the count is the producer's statement of the table's rows"
        )
    if len(set(events)) != len(events) or not all(isinstance(name, str) and name for name in events):
        raise FitInputError(f"class {event_class!r}: copula_input names its events by non-empty identifiers, each once")
    order = [columns.index(name) for name in statistics]
    table = np.empty((count, len(statistics)), dtype=float)
    for row, (event, cells) in enumerate(zip(events, rows, strict=True)):
        if not isinstance(cells, list) or len(cells) != len(columns):
            raise FitInputError(
                f"class {event_class!r}: row {row} (event {event!r}) holds {cells!r}, not one cell per column of "
                f"{len(columns)}"
            )
        for position, source in enumerate(order):
            table[row, position] = _cell(cells[source], event_class, row, event, statistics[position])
    table.flags.writeable = False
    return table, tuple(events), count


def _accepted(event_class: str, entry: Mapping[str, Any], statistics: Sequence[str]) -> dict[str, str]:
    accepted = entry.get("accepted")
    if not isinstance(accepted, dict):
        raise FitInputError(f"class {event_class!r}: accepted_marginals holds no 'accepted' table")
    _same_statistics(event_class, "accepted_marginals", list(accepted), statistics)
    identifiers = {}
    for statistic in statistics:
        fit = accepted[statistic]
        identifier = fit.get("fit_identifier") if isinstance(fit, dict) else None
        if not isinstance(identifier, str) or not identifier:
            raise FitInputError(f"class {event_class!r}: the accepted fit of {statistic!r} names no 'fit_identifier'")
        identifiers[statistic] = identifier
    return identifiers


def _setting(selection: DependenceSelection, statistics: Sequence[str]) -> FitSetting:
    """The entry's fit setting, refused when it names a statistic or leaves the class too small to condition."""
    event_class = selection.event_class
    _same_statistics(event_class, "the selection's marginals", [m.statistic for m in selection.marginals], statistics)
    conditioning = selection.fit_setting.conditioning_set
    unknown = [name for name in conditioning if name not in statistics]
    if unknown:
        raise FitInputError(
            f"class {event_class!r}: the fit setting conditions on {_statement(unknown)}, which "
            f"{'is' if len(unknown) == 1 else 'are'} not among the class's statistics {_statement(statistics)}"
        )
    if conditioning and len(conditioning) >= len(statistics):
        raise FitInputError(
            f"class {event_class!r}: the fit setting conditions on all {len(statistics)} statistics, "
            "which leaves none to draw"
        )
    return selection.fit_setting


def read_fit_input(
    accepted_marginals: str | Path,
    copula_input: str | Path,
    vocabulary: Mapping[str, Sequence[str]],
    dependence: Iterable[DependenceSelection],
) -> dict[str, ClassFitInput]:
    """The fit input of every class the selection's dependence entries name, keyed by class.

    `vocabulary` maps each class to its ordered modelled statistics, as the run's modelled-statistic artifact states
    them. A class a file holds and the selection does not name is left unread: the selection is what a run fits.
    """
    accepted_classes = _read_json(Path(accepted_marginals), "accepted_marginals")
    copula_classes = _read_json(Path(copula_input), "copula_input")
    inputs: dict[str, ClassFitInput] = {}
    for selection in dependence:
        event_class = selection.event_class
        if event_class in inputs:
            raise FitInputError(f"the selection names the class {event_class!r} more than once")
        if event_class not in vocabulary:
            raise FitInputError(
                f"the selection names the class {event_class!r}, which the modelled statistics do not hold"
            )
        statistics = tuple(vocabulary[event_class])
        setting = _setting(selection, statistics)
        copula_entry = _class_entry(copula_classes, event_class, "copula_input")
        route = copula_entry.get("route")
        if route not in ROUTES:
            raise FitInputError(
                f"class {event_class!r}: copula_input states the route {route!r}; it is one of {_statement(ROUTES)}"
            )
        accepted_entry = _class_entry(accepted_classes, event_class, "accepted_marginals")
        accepted = _accepted(event_class, accepted_entry, statistics)
        table, events, count = _table(event_class, copula_entry, statistics)
        inputs[event_class] = ClassFitInput(
            event_class,
            statistics,
            table,
            events,
            count,
            route,
            accepted,
            setting,
            accepted_fits={name: accepted_entry["accepted"][name] for name in statistics},
            clipped=copula_entry.get("clipped_cells") is not None,
        )
    return inputs
