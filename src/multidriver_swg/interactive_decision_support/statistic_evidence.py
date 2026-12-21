"""The statistic evidence: what each event class's statistics look like against one another, from the event set alone.

`build_statistic_evidence` reads the events of an event set and returns the document `statistic_evidence.json` holds;
`write_statistic_evidence` writes it. Nothing here draws a random number: every value is a function of the events.

Where a hydrologist has more than one defensible option, the tree's named options are rows of three tables and the next
option is one more row:

    PLOTTING_POSITIONS   convention name -> `(alpha, beta)` of the generalized Hazen family
                         `F_i = (i - alpha) / (n + 1 - alpha - beta)`
    TIE_RULES            rule name -> how the members of a tie group take a position
    CORRELATION_METHODS  method name -> coefficient function, positions convention, tie rule and missing-data mask

The document carries every row's output keyed by the row's name, and each row's definition under `registries`, so a
reader knows what each value is. Its shape:

    {schema, registries, classes: {event class: {statistics, positions, complete_case_events, pairs}}}

* `statistics`: every statistic identifier of the class, the all-null ones included; each is a candidate for the
  selection document's `statistics` table;
* `positions`: `{convention: {tie rule: {statistic: {event id: position}}}}`, the position of each value among the
  statistic's own non-missing values, for every convention and tie rule of the tables;
* `complete_case_events`: the identifiers of the events holding a value for every statistic of the frame, the frame being
  the statistics of the class with at least one non-missing value (an all-null statistic has no positions, so it is a
  candidate and appears in no pair);
* `pairs`: one row per unordered pair of frame statistics, `{statistics: [a, b], coefficients: {method: value or null},
  events: {method: count}}`; a coefficient is null where it is undefined (fewer than two events, or a constant series).

A `complete-case` method takes every pair's coefficient over the complete-case events, a `pairwise` method over the events
holding the pair. The `legacy` row is the Pearson correlation of Cunnane positions, tie order as scipy gives it,
complete-case; it is the correlation the legacy code computed, and the other rows are the options beside it.
"""

from __future__ import annotations

import json
import math
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from itertools import combinations
from pathlib import Path
from typing import Any, Protocol

import numpy as np
from scipy.stats import kendalltau, rankdata, spearmanr
from scipy.stats.mstats import plotting_positions

SCHEMA = 1
COMPLETE_CASE = "complete-case"
PAIRWISE = "pairwise"
MASKS: tuple[str, ...] = (COMPLETE_CASE, PAIRWISE)

PLOTTING_POSITIONS: dict[str, tuple[float, float]] = {
    "weibull": (0.0, 0.0),
    "hazen": (0.5, 0.5),
    "cunnane": (0.4, 0.4),
    "gringorten": (0.44, 0.44),
    "blom": (0.375, 0.375),
}
"""Convention name to the `(alpha, beta)` of its generalized Hazen position. `cunnane` is the legacy convention."""

Positions = Callable[[np.ndarray, float, float], np.ndarray]
Coefficient = Callable[[np.ndarray, np.ndarray], float]


@dataclass(frozen=True)
class TieRule:
    """How the members of a tie group take a position: `positions(values, alpha, beta)` in the input's order."""

    definition: str
    positions: Positions


@dataclass(frozen=True)
class CorrelationMethod:
    """A correlation: `coefficient` over the positions of `positions` convention under `ties`, taken over `mask` events."""

    definition: str
    coefficient: Coefficient
    positions: str
    ties: str
    mask: str


def _scipy_positions(values: np.ndarray, alpha: float, beta: float) -> np.ndarray:
    # scipy's own order for tied values is the legacy behaviour; it is never replaced by a stable or input-order rank.
    return np.asarray(plotting_positions(values, alpha=alpha, beta=beta), dtype=float)


def _ranked_positions(method: str) -> Positions:
    def positions(values: np.ndarray, alpha: float, beta: float) -> np.ndarray:
        ranks = rankdata(values, method=method)
        return (ranks - alpha) / (values.size + 1.0 - alpha - beta)

    return positions


def _first_occupant_positions(values: np.ndarray, alpha: float, beta: float) -> np.ndarray:
    positions = _scipy_positions(values, alpha, beta)
    _, inverse = np.unique(values, return_inverse=True)
    reduced = np.full(int(inverse.max()) + 1, np.inf, dtype=float)
    np.minimum.at(reduced, inverse, positions)
    return reduced[inverse]


TIE_RULES: dict[str, TieRule] = {
    "scipy": TieRule(
        "the order scipy.stats.mstats.plotting_positions gives tied values",
        _scipy_positions,
    ),
    "average": TieRule("the generalized Hazen position of the mid-rank of the tie group", _ranked_positions("average")),
    "max": TieRule(
        "the position the first occupant of the tie group takes in ascending order: the group's smallest position, "
        "as event_frequency_assessment.empirical.empirical_cdf's max rule gives it",
        _first_occupant_positions,
    ),
}
"""Rule name to rank behaviour."""


def _defined(x: np.ndarray, y: np.ndarray) -> bool:
    return x.size >= 2 and bool(np.ptp(x) > 0) and bool(np.ptp(y) > 0)


def _pearson(x: np.ndarray, y: np.ndarray) -> float:
    return float(np.corrcoef(x, y)[0, 1])


def _spearman(x: np.ndarray, y: np.ndarray) -> float:
    return float(spearmanr(x, y).statistic)


def _kendall(x: np.ndarray, y: np.ndarray) -> float:
    return float(kendalltau(x, y).statistic)


CORRELATION_METHODS: dict[str, CorrelationMethod] = {
    "legacy": CorrelationMethod(
        "Pearson over cunnane/scipy positions, complete-case", _pearson, "cunnane", "scipy", COMPLETE_CASE
    ),
    "spearman": CorrelationMethod(
        "scipy.stats.spearmanr over cunnane/average positions, complete-case",
        _spearman,
        "cunnane",
        "average",
        COMPLETE_CASE,
    ),
    "kendall": CorrelationMethod(
        "scipy.stats.kendalltau over cunnane/average positions, complete-case",
        _kendall,
        "cunnane",
        "average",
        COMPLETE_CASE,
    ),
}
"""Method name to coefficient function, positions convention, tie rule and missing-data mask."""


class _Event(Protocol):
    identifier: str
    event_class: str
    statistics: Mapping[str, float | None]


class _EventSet(Protocol):
    events: Sequence[_Event]


class StatisticEvidenceError(ValueError):
    """A registry or event set the evidence cannot be built from, with the reason in its message."""


def _check_registries(
    conventions: Mapping[str, tuple[float, float]],
    tie_rules: Mapping[str, TieRule],
    methods: Mapping[str, CorrelationMethod],
) -> None:
    for name, method in methods.items():
        if method.positions not in conventions:
            raise StatisticEvidenceError(
                f"correlation method {name!r} names the positions convention {method.positions!r}, "
                f"and the conventions are {', '.join(conventions)}"
            )
        if method.ties not in tie_rules:
            raise StatisticEvidenceError(
                f"correlation method {name!r} names the tie rule {method.ties!r}, and the rules are {', '.join(tie_rules)}"
            )
        if method.mask not in MASKS:
            raise StatisticEvidenceError(
                f"correlation method {name!r} names the missing-data mask {method.mask!r}, and the masks are {', '.join(MASKS)}"
            )


def _registries(
    conventions: Mapping[str, tuple[float, float]],
    tie_rules: Mapping[str, TieRule],
    methods: Mapping[str, CorrelationMethod],
) -> dict[str, Any]:
    return {
        "plotting_positions": {
            name: {"alpha": alpha, "beta": beta, "definition": f"({alpha}, {beta})"}
            for name, (alpha, beta) in conventions.items()
        },
        "tie_rules": {name: {"definition": rule.definition} for name, rule in tie_rules.items()},
        "correlation_methods": {
            name: {
                "definition": method.definition,
                "positions": method.positions,
                "ties": method.ties,
                "mask": method.mask,
            }
            for name, method in methods.items()
        },
    }


def _class_evidence(
    events: Sequence[_Event],
    conventions: Mapping[str, tuple[float, float]],
    tie_rules: Mapping[str, TieRule],
    methods: Mapping[str, CorrelationMethod],
) -> dict[str, Any]:
    statistics: list[str] = []
    for event in events:
        for name in event.statistics:
            if name not in statistics:
                statistics.append(name)
    held: dict[str, list[str]] = {
        name: [event.identifier for event in events if event.statistics.get(name) is not None] for name in statistics
    }
    values: dict[str, dict[str, float]] = {
        name: {
            event.identifier: float(event.statistics[name])  # type: ignore[arg-type]
            for event in events
            if event.statistics.get(name) is not None
        }
        for name in statistics
    }
    frame = [name for name in statistics if held[name]]
    complete = (
        [event.identifier for event in events if all(event.statistics.get(name) is not None for name in frame)]
        if frame
        else []
    )

    positions: dict[str, dict[str, dict[str, dict[str, float]]]] = {}
    for convention, (alpha, beta) in conventions.items():
        positions[convention] = {}
        for rule_name, rule in tie_rules.items():
            by_statistic: dict[str, dict[str, float]] = {}
            for name in frame:
                identifiers = held[name]
                column = np.array([values[name][identifier] for identifier in identifiers], dtype=float)
                by_statistic[name] = dict(
                    zip(identifiers, (float(item) for item in rule.positions(column, alpha, beta)), strict=True)
                )
            positions[convention][rule_name] = by_statistic

    pairs: list[dict[str, Any]] = []
    for first, second in combinations(frame, 2):
        coefficients: dict[str, float | None] = {}
        counts: dict[str, int] = {}
        for method_name, method in methods.items():
            table = positions[method.positions][method.ties]
            if method.mask == COMPLETE_CASE:
                rows = complete
            else:
                rows = [identifier for identifier in held[first] if identifier in values[second]]
            x = np.array([table[first][identifier] for identifier in rows], dtype=float)
            y = np.array([table[second][identifier] for identifier in rows], dtype=float)
            counts[method_name] = len(rows)
            if not _defined(x, y):
                coefficients[method_name] = None
                continue
            coefficient = method.coefficient(x, y)
            coefficients[method_name] = None if math.isnan(coefficient) else coefficient
        pairs.append({"statistics": [first, second], "coefficients": coefficients, "events": counts})

    return {"statistics": statistics, "positions": positions, "complete_case_events": complete, "pairs": pairs}


def build_statistic_evidence(
    event_set: _EventSet,
    *,
    plotting_positions_table: Mapping[str, tuple[float, float]] = PLOTTING_POSITIONS,
    tie_rules: Mapping[str, TieRule] = TIE_RULES,
    methods: Mapping[str, CorrelationMethod] = CORRELATION_METHODS,
) -> dict[str, Any]:
    """The statistic evidence of `event_set`: every registry row's output, keyed by row name, for each event class.

    `event_set` is anything with `events`, each holding `identifier`, `event_class` and a `statistics` mapping of
    statistic identifier to a number or None (an `EventSetDocument` is one). The three tables are keyword arguments so a
    further row is a table entry and no change here.
    """
    _check_registries(plotting_positions_table, tie_rules, methods)
    by_class: dict[str, list[_Event]] = {}
    for event in event_set.events:
        by_class.setdefault(event.event_class, []).append(event)
    return {
        "schema": SCHEMA,
        "registries": _registries(plotting_positions_table, tie_rules, methods),
        "classes": {
            event_class: _class_evidence(events, plotting_positions_table, tie_rules, methods)
            for event_class, events in by_class.items()
        },
    }


def write_statistic_evidence(path: str | Path, evidence: Mapping[str, Any]) -> None:
    """Write `evidence` as `statistic_evidence.json`, refusing NaN and infinity."""
    try:
        text = json.dumps(evidence, indent=2, allow_nan=False)
    except (TypeError, ValueError) as error:
        raise StatisticEvidenceError(f"the statistic evidence cannot be written as JSON: {error}") from error
    Path(path).write_text(text + "\n", encoding="utf-8")


__all__ = [
    "CORRELATION_METHODS",
    "PLOTTING_POSITIONS",
    "TIE_RULES",
    "CorrelationMethod",
    "StatisticEvidenceError",
    "TieRule",
    "build_statistic_evidence",
    "write_statistic_evidence",
]
