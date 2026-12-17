"""The copula input: the table of values one event class's joint model is fitted to, built under a registered route.

A class's copula input has one row per COMPLETE event, an event of the class that observes every modelled statistic,
in event-set order, and one column per modelled statistic in the order the caller names them. That is the population
`dependence_modelling/census.py` checks the table against, so no event is imputed or reweighted here: an event that
misses a modelled statistic (a listed null, a NaN, or an unlisted statistic) is left out, and the rule is published with
the table as `MISSING_VALUE_RULE`. A statistic's own fit sample is a separate matter and keeps every event that observed
that statistic (it is the fitting system's, not this table's).

THE ROUTE. The route `copula-input-values` is the decision that names what fills a cell. It has two values and no
default, and it declares the selection policy `SELECTION_POLICY` (`COPULA_INPUT_ROUTES`):

- `fitted-marginal`: the cell holds the accepted fit's truncated CDF at the observation (`ChainMap.forward`).
  On the current side each cell is clipped to `[0.5/n, 1 - 0.5/n]`, n the table's row count, the smallest Hazen
  plotting position, and the count of cells the clip moved is published. A fit with a location fixed at the sample
  minimum puts an exact 0 in the table; the clip is what keeps it out of the copula fit.
- `rank`: the cell holds the observation's rank among the class's complete events divided by n + 1, from the
  vendored empirical CDF with `alpha = beta = 0` and the `average` tie rule, so tied observations take their average
  rank and no cell is 0 or 1.

THE PAIR. The decision is the one registered pair `marginal-distribution-fitting.copula-input-values`. Its pre-refactor
side, `legacy_unclipped_table`, is the `fitted-marginal` table with no clip, as the legacy reader wrote it
(`_utils.py:410-420`): a cell of exactly 0 or 1 passes through unchanged. Its current side, `copula_input_table`, is
one function that branches on the route value. The route is a choice on the current side only; the check that refuses
a run selecting the pre-refactor side and naming `rank` is `chain_maps.refuse_rank_on_pre_refactor_side`.

WHAT IS PUBLISHED, per class (`CopulaInput.to_document`): the keys `dependence_modelling/fit_input.py` reads (`route`,
`count`, `columns`, `events`, `rows`), with `count` the number of rows, and beside them the tied-cell count per column
(the cells whose OBSERVATION equals another cell's in the same column, under either route), the count of cells equal to
0 or 1 per column under `fitted-marginal`, the clipped-cell count per column and in total where the route clips, and
the missing-value rule.

Not established: that the table's marginals are adequate or that either route is the better input to the copula fit;
this module builds the table the selection names and states what it did.
"""

from __future__ import annotations

import math
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Any, Protocol

import numpy as np

from multidriver_swg.event_frequency_assessment.empirical import empirical_cdf
from multidriver_swg.marginal_distribution_fitting.chain_maps import (
    FITTED_MARGINAL_ROUTE,
    RANK_ROUTE,
    ChainMap,
)
from multidriver_swg.pairs import pair_side
from multidriver_swg.run_configuration.routes import RouteEntry

COPULA_INPUT_DECISION = "copula_input_values"
SELECTION_POLICY = "requires explicit selection"
MISSING_VALUE_RULE = (
    "complete events only: an event enters the table when it observes every modelled statistic, in event-set order; "
    "no missing value is imputed"
)
CLIP_LEVEL_PER_N = 0.5


class CopulaInputError(ValueError):
    """An event set, a statistic, a fit or a route value the copula input cannot be built from, named in the message."""


class CopulaInputEvent(Protocol):
    """One event of the event set: its identifier, its class and the value or absence of each statistic it names."""

    @property
    def identifier(self) -> str:
        """The event's identifier."""
        ...

    @property
    def event_class(self) -> str:
        """The event class the event belongs to."""
        ...

    @property
    def values(self) -> Mapping[str, float | None]:
        """Each listed statistic's value, `None` (or NaN) for one the event missed; an unlisted statistic is missing too."""
        ...


@dataclass(frozen=True)
class CopulaInput:
    """One class's copula input table, in the form `dependence_modelling/fit_input.py` reads, with its published counts.

    `columns` are the statistics, `events` the identifier of the event of each row and `rows` the cells, one list per
    event in event-set order. `count` is the number of rows. `tied_cells` is, per column, the number of cells whose
    observation equals another cell's in that column. `zero_or_one_cells` is, per column, the number of cells equal
    to 0 or 1 and is `None` under `rank`, which has none by construction. `clipped_cells` is, per column, the number
    of cells the clip moved, `None` for a route that does not clip. `clipped_count` is their total.
    """

    route: str
    count: int
    columns: tuple[str, ...]
    events: tuple[str, ...]
    rows: tuple[tuple[float, ...], ...]
    tied_cells: Mapping[str, int]
    zero_or_one_cells: Mapping[str, int] | None
    clipped_cells: Mapping[str, int] | None
    clipped_count: int | None
    missing_value_rule: str = MISSING_VALUE_RULE

    def to_document(self) -> dict[str, Any]:
        """Return the table as the JSON-ready object a class carries in `copula_input.json`; a count that does not apply is omitted."""
        document: dict[str, Any] = {
            "route": self.route,
            "count": self.count,
            "columns": list(self.columns),
            "events": list(self.events),
            "rows": [list(row) for row in self.rows],
            "tied_cells": dict(self.tied_cells),
            "missing_value_rule": self.missing_value_rule,
        }
        if self.zero_or_one_cells is not None:
            document["zero_or_one_cells"] = dict(self.zero_or_one_cells)
        if self.clipped_cells is not None:
            document["clipped_cells"] = dict(self.clipped_cells)
            document["clipped_count"] = self.clipped_count
        return document


def _observed(value: object) -> bool:
    """Whether `value` is an observation: not `None` and not NaN."""
    return value is not None and not (isinstance(value, float) and math.isnan(value))


def _complete_events(
    events: Sequence[CopulaInputEvent], event_class: str, statistics: Sequence[str]
) -> tuple[CopulaInputEvent, ...]:
    """The events of `event_class` that observe every statistic, in the order given, refusing a class with none."""
    if isinstance(statistics, str) or not statistics or len(set(statistics)) != len(statistics):
        raise CopulaInputError(
            f"the modelled statistics of class {event_class!r} are {statistics!r}: they are a non-empty list of distinct names"
        )
    own = [event for event in events if event.event_class == event_class]
    complete = tuple(event for event in own if all(_observed(event.values.get(name)) for name in statistics))
    if not complete:
        raise CopulaInputError(
            f"class {event_class!r}: the event set holds {len(own)} events and none observes every modelled "
            f"statistic ({', '.join(statistics)}), so there is no copula input"
        )
    return complete


def _observation_matrix(
    complete: Sequence[CopulaInputEvent], event_class: str, statistics: Sequence[str]
) -> np.ndarray:
    """The complete events' observations, one row per event and one column per statistic, refusing a value that is not a finite number."""
    matrix = np.empty((len(complete), len(statistics)), dtype=float)
    for row, event in enumerate(complete):
        for column, name in enumerate(statistics):
            value = event.values[name]
            if isinstance(value, bool) or not isinstance(value, int | float | np.integer | np.floating):
                raise CopulaInputError(
                    f"class {event_class!r} event {event.identifier!r} statistic {name!r} is {value!r}: it is a number"
                )
            if not math.isfinite(value):
                raise CopulaInputError(
                    f"class {event_class!r} event {event.identifier!r} statistic {name!r} is {value!r}: it is finite"
                )
            matrix[row, column] = value
    return matrix


def _tied_cells(column: np.ndarray) -> int:
    """The number of cells of `column` whose value another cell holds too."""
    _, counts = np.unique(column, return_counts=True)
    return int(counts[counts > 1].sum())


def _fitted_probabilities(
    observations: np.ndarray, event_class: str, statistics: Sequence[str], fits: Mapping[str, ChainMap] | None
) -> np.ndarray:
    """The accepted fit's truncated CDF at each observation, one column per statistic, refusing a statistic with no fit."""
    if fits is None:
        raise CopulaInputError(
            f"class {event_class!r}: the route {FITTED_MARGINAL_ROUTE!r} reads each statistic's accepted fit and none was given"
        )
    probabilities = np.empty_like(observations)
    for column, name in enumerate(statistics):
        fit = fits.get(name)
        if not isinstance(fit, ChainMap):
            raise CopulaInputError(
                f"class {event_class!r} statistic {name!r} has no accepted fit ({fit!r}): "
                f"the route {FITTED_MARGINAL_ROUTE!r} needs a ChainMap for every modelled statistic"
            )
        probabilities[:, column] = fit.forward(observations[:, column])
    return probabilities


def _table(
    route: str,
    complete: Sequence[CopulaInputEvent],
    statistics: Sequence[str],
    observations: np.ndarray,
    cells: np.ndarray,
    unclipped: np.ndarray | None,
    clips: bool,
) -> CopulaInput:
    """Assemble `cells` (built under `route`) with the published counts.

    `unclipped` is the fitted CDF before any clip, `None` under `rank`, and the 0-or-1 count reads it, so the count
    states how many cells the fit put on the boundary whether or not a clip then moved them. `clips` says whether
    `cells` were clipped, and the clipped count is the cells that differ from `unclipped`.
    """
    columns = tuple(statistics)
    zero_or_one = None
    if unclipped is not None:
        hits = (unclipped == 0.0) | (unclipped == 1.0)
        zero_or_one = {name: int(hits[:, column].sum()) for column, name in enumerate(columns)}
    clipped_cells = clipped_count = None
    if clips and unclipped is not None:
        clipped = cells != unclipped
        clipped_cells = {name: int(clipped[:, column].sum()) for column, name in enumerate(columns)}
        clipped_count = int(clipped.sum())
    return CopulaInput(
        route=route,
        count=len(complete),
        columns=columns,
        events=tuple(event.identifier for event in complete),
        rows=tuple(tuple(float(cell) for cell in row) for row in cells),
        tied_cells={name: _tied_cells(observations[:, column]) for column, name in enumerate(columns)},
        zero_or_one_cells=zero_or_one,
        clipped_cells=clipped_cells,
        clipped_count=clipped_count,
    )


@pair_side(pair="marginal-distribution-fitting.copula-input-values", side="pre_refactor")
def legacy_unclipped_table(
    events: Sequence[CopulaInputEvent],
    event_class: str,
    statistics: Sequence[str],
    fits: Mapping[str, ChainMap],
) -> CopulaInput:
    """Return the `fitted-marginal` table with no clip, as the legacy reader wrote it: a cell of exactly 0 or 1 passes through unchanged.

    The rows are the class's complete events in event-set order and each cell is the accepted fit's CDF at the
    observation; the legacy reader dropped every event lacking a statistic and clipped nothing.
    """
    complete = _complete_events(events, event_class, statistics)
    observations = _observation_matrix(complete, event_class, statistics)
    cells = _fitted_probabilities(observations, event_class, statistics, fits)
    return _table(FITTED_MARGINAL_ROUTE, complete, statistics, observations, cells, cells, False)


@pair_side(pair="marginal-distribution-fitting.copula-input-values", side="current")
def copula_input_table(
    events: Sequence[CopulaInputEvent],
    event_class: str,
    statistics: Sequence[str],
    route: str,
    fits: Mapping[str, ChainMap] | None = None,
) -> CopulaInput:
    """Return the class's copula input under the route value `route`, `fitted-marginal` clipped or `rank`.

    `fitted-marginal` reads `fits`, the accepted fit of each statistic, and clips each cell to `[0.5/n, 1 - 0.5/n]`;
    `rank` reads no fit and takes each observation's rank among the complete events over n + 1, ties averaged.
    A route value that is neither is refused naming the value and the decision's selection policy.
    """
    select_copula_input_route(route)
    complete = _complete_events(events, event_class, statistics)
    observations = _observation_matrix(complete, event_class, statistics)
    if route == RANK_ROUTE:
        cells = np.column_stack(
            [empirical_cdf(observations[:, j], 0.0, 0.0, "average") for j in range(len(statistics))]
        )
        return _table(route, complete, statistics, observations, cells, None, False)
    raw = _fitted_probabilities(observations, event_class, statistics, fits)
    low = CLIP_LEVEL_PER_N / len(complete)
    cells = np.clip(raw, low, 1.0 - low)
    return _table(route, complete, statistics, observations, cells, raw, True)


COPULA_INPUT_ROUTES: Mapping[str, RouteEntry] = {
    FITTED_MARGINAL_ROUTE: RouteEntry(COPULA_INPUT_DECISION, FITTED_MARGINAL_ROUTE, copula_input_table),
    RANK_ROUTE: RouteEntry(COPULA_INPUT_DECISION, RANK_ROUTE, copula_input_table),
}


def select_copula_input_route(value: str) -> RouteEntry:
    """Return the route entry named by `value`, refusing a value that is not `fitted-marginal` or `rank`."""
    if value not in COPULA_INPUT_ROUTES:
        raise CopulaInputError(
            f"copula_input_values is {value!r}: it is one of {', '.join(COPULA_INPUT_ROUTES)}; "
            f"the decision {COPULA_INPUT_DECISION!r} has the selection policy {SELECTION_POLICY!r}"
        )
    return COPULA_INPUT_ROUTES[value]
