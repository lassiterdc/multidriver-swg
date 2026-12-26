"""The pooling row's adapter: `pool` or `do-not-pool` for each statistic the licence rejects.

The row's evidence is `licence.json` and `licence_pairs.json`. Each statistic in the licence's `required_entries` has two
candidates, and both carry the statistic's two-sample results: per product pair and test, the full-sample p-value and
verdict of the licence's `tests` rows and the rejection fraction of its `draws` rows. A licence that states no row for a
statistic (a stub writes the required entries alone) gives candidates with no result.

Each candidate is also one comparison unit, naming the source scatter figure of the radar against the gridded rainfall
rate. The paired rates hold rainfall alone, so the unit of a surge statistic, or of a run whose record holds no pair,
carries the reason it has no figure instead.

The record readers here are public because the renderer reads the same record forms and shares them.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from typing import Any

from multidriver_swg.interactive_decision_support.candidates import POOLING_DECISIONS
from multidriver_swg.interactive_decision_support.figure_names import candidate_figure_name
from multidriver_swg.interactive_decision_support.judgements import Candidate, ComparisonUnit

LICENCE_RECORD = "licence.json"
PAIRS_RECORD = "licence_pairs.json"
PANELS = ("hourly", "event")
FIGURES_PATH = "figures"
SCATTER = "source_scatter"
SCATTER_FILE = candidate_figure_name("pooling", (), SCATTER)
PAIRED_VARIABLE = "rain"
NO_PAIRS_REASON = "no paired source rates are published for this statistic"


class PoolingViewError(ValueError):
    """A record the pooling view cannot be drawn from, with what it expected in the message."""


def _record(records: Mapping[str, object], name: str) -> Mapping[str, Any]:
    if name not in records:
        raise PoolingViewError(f"the pooling view is drawn from {name}, which no input supplied")
    record = records[name]
    if not isinstance(record, Mapping):
        raise PoolingViewError(f"{name} holds {record!r}: it is an object")
    return record


def _rows(record: Mapping[str, Any], name: str, key: str) -> list[Mapping[str, Any]]:
    rows = record.get(key, [])
    if not isinstance(rows, list) or not all(isinstance(row, Mapping) for row in rows):
        raise PoolingViewError(f"{name} {key} holds {rows!r}: it is a list of objects")
    return rows


def rejected_statistics(records: Mapping[str, object]) -> list[tuple[str, str]]:
    """Each rejected statistic of the licence as `(variable, statistic)`, in the licence's order.

    An empty licence (an upstream stub writes a zero-byte record) rejects nothing.
    """
    entries = _record(records, LICENCE_RECORD).get("required_entries", [])
    if not isinstance(entries, list) or not all(isinstance(entry, str) and "." in entry for entry in entries):
        raise PoolingViewError(
            f"{LICENCE_RECORD} required_entries holds {entries!r}: it is a list of '{{variable}}.{{statistic}}' strings"
        )
    return [(variable, statistic) for variable, _, statistic in (entry.partition(".") for entry in entries)]


def paired_rates(records: Mapping[str, object]) -> Mapping[str, list[Mapping[str, Any]]]:
    """The hourly and the event pairs of radar and gridded rate, each empty where the run published none."""
    record = _record(records, PAIRS_RECORD)
    return {panel: _rows(record, PAIRS_RECORD, panel) for panel in PANELS}


def has_scatter(variable: str, pairs: Mapping[str, list[Mapping[str, Any]]]) -> bool:
    """Whether a statistic of `variable` has a source scatter: the pairs hold rainfall and at least one point."""
    return variable == PAIRED_VARIABLE and any(pairs.values())


def _results(records: Mapping[str, object], statistic: str) -> list[dict[str, object]]:
    """The statistic's two-sample results, one per product pair and test, in the licence's order."""
    licence = _record(records, LICENCE_RECORD)

    def identity(row: Mapping[str, Any]) -> tuple[tuple[str, ...], str]:
        return tuple(row.get("products", ())), str(row.get("test"))

    fractions = {
        identity(row): row.get("rejection_fraction")
        for row in _rows(licence, LICENCE_RECORD, "draws")
        if row.get("pooling_key") == statistic
    }
    return [
        {
            "products": list(identity(row)[0]),
            "test": row.get("test"),
            "p_value": row.get("p_value"),
            "verdict": row.get("verdict"),
            "rejection_fraction": fractions.get(identity(row)),
        }
        for row in _rows(licence, LICENCE_RECORD, "tests")
        if row.get("pooling_key") == statistic
    ]


class PoolingAdapter:
    """The adapter of the `pooling` row."""

    def candidates(self, records: Mapping[str, object]) -> Sequence[Candidate]:
        """`pool` and `do-not-pool` for each rejected statistic, each with that statistic's two-sample results."""
        found: list[Candidate] = []
        for _, statistic in rejected_statistics(records):
            results = _results(records, statistic)
            found += [
                Candidate(key=(statistic,), identifier=decision, metrics={"results": results}, figure_inputs={})
                for decision in POOLING_DECISIONS
            ]
        return found

    def comparison_units(self, records: Mapping[str, object]) -> Sequence[ComparisonUnit]:
        """One unit per candidate, naming the source scatter or the reason the statistic has none."""
        statistics = rejected_statistics(records)
        if not statistics:
            return []
        pairs = paired_rates(records)
        units: list[ComparisonUnit] = []
        for variable, statistic in statistics:
            inputs: Mapping[str, object] = (
                {"variants": {SCATTER: f"{FIGURES_PATH}/{SCATTER_FILE}"}, "default_variant": SCATTER}
                if has_scatter(variable, pairs)
                else {"reason": NO_PAIRS_REASON}
            )
            units += [
                ComparisonUnit(members=(decision,), key=(statistic,), figure_inputs=inputs)
                for decision in POOLING_DECISIONS
            ]
        return units


ADAPTER = PoolingAdapter()

__all__ = [
    "ADAPTER",
    "LICENCE_RECORD",
    "NO_PAIRS_REASON",
    "PAIRS_RECORD",
    "PANELS",
    "SCATTER_FILE",
    "PoolingAdapter",
    "PoolingViewError",
    "has_scatter",
    "paired_rates",
    "rejected_statistics",
]
