"""The thresholds row's adapter: one candidate per threshold of a variable, with each source's counts as its evidence.

The row's evidence is `threshold_sweep.json`: variable, then source, then one `{threshold, events, events_per_year}`
entry per candidate threshold. A candidate has the choice key `(variable,)` and applies to every source, so no candidate
names a source: the sources are metric columns, `events ({source})` and `events per year ({source})`, and a source with
no entry at a threshold has None in both. The identifier is the threshold in `candidates.number_text`'s spelling.

A comparison unit names a candidate's figure through `figure_names`, and the row's renderer
(`figures.threshold_sweep.render_threshold_sweep`) draws it; nothing here draws. A record that is an empty mapping (an
upstream rule that is still a stub writes a zero-byte record) gives no candidate and no unit.
"""

from __future__ import annotations

import math
from collections.abc import Mapping, Sequence
from typing import Any

from multidriver_swg.interactive_decision_support.candidates import number_text
from multidriver_swg.interactive_decision_support.figure_names import candidate_figure_name
from multidriver_swg.interactive_decision_support.judgements import Candidate, ComparisonUnit

EVIDENCE_RECORD = "threshold_sweep.json"
ROW_KEY = "thresholds"
FIGURES_PATH = "figures"
FIGURE_VARIANT = "events per year"
_FIELDS = ("threshold", "events", "events_per_year")


class ThresholdViewError(ValueError):
    """A record the thresholds view cannot be drawn from, with what it expected in the message."""


def _mapping(value: object, where: str) -> Mapping[str, Any]:
    if not isinstance(value, Mapping):
        raise ThresholdViewError(f"{where} holds {value!r}: it is an object")
    return value


def _entry(value: object, where: str) -> Mapping[str, float]:
    entry = _mapping(value, where)
    for field in _FIELDS:
        number = entry.get(field)
        if isinstance(number, bool) or not isinstance(number, int | float) or not math.isfinite(number):
            raise ThresholdViewError(f"{where}.{field} holds {number!r}: it is a finite number")
    return entry


def sweep(records: Mapping[str, object]) -> dict[str, dict[str, list[Mapping[str, float]]]]:
    """The record's entries by variable and source, each source's in ascending threshold; empty for a stub's record."""
    if EVIDENCE_RECORD not in records:
        raise ThresholdViewError(f"the thresholds view is drawn from {EVIDENCE_RECORD}, which no input supplied")
    found: dict[str, dict[str, list[Mapping[str, float]]]] = {}
    for variable, sources in _mapping(records[EVIDENCE_RECORD], EVIDENCE_RECORD).items():
        found[variable] = {}
        for source, rows in _mapping(sources, f"{EVIDENCE_RECORD} {variable}").items():
            where = f"{EVIDENCE_RECORD} {variable}.{source}"
            if not isinstance(rows, list):
                raise ThresholdViewError(f"{where} holds {rows!r}: it is a list")
            entries = [_entry(row, f"{where}[{position}]") for position, row in enumerate(rows)]
            found[variable][source] = sorted(entries, key=lambda entry: entry["threshold"])
    return found


def thresholds(sources: Mapping[str, Sequence[Mapping[str, float]]]) -> dict[str, float]:
    """The thresholds any source of one variable has an entry at, ascending, by identifier."""
    values = sorted({entry["threshold"] for entries in sources.values() for entry in entries})
    return {number_text(repr(value)): value for value in values}


def figure_file(variable: str, identifier: str) -> str:
    """The file name of the figure of the threshold `identifier` of `variable`."""
    return candidate_figure_name(ROW_KEY, variable, identifier)


class ThresholdsAdapter:
    """The adapter of the `thresholds` row."""

    def candidates(self, records: Mapping[str, object]) -> Sequence[Candidate]:
        """One candidate per threshold of each variable."""
        found: list[Candidate] = []
        for variable, sources in sweep(records).items():
            counted = {
                source: {number_text(repr(entry["threshold"])): entry for entry in entries}
                for source, entries in sources.items()
            }
            for identifier in thresholds(sources):
                metrics: dict[str, object] = {}
                for source, entries in counted.items():
                    entry = entries.get(identifier)
                    metrics[f"events ({source})"] = None if entry is None else entry["events"]
                    metrics[f"events per year ({source})"] = None if entry is None else entry["events_per_year"]
                found.append(Candidate(key=(variable,), identifier=identifier, metrics=metrics, figure_inputs={}))
        return found

    def comparison_units(self, records: Mapping[str, object]) -> Sequence[ComparisonUnit]:
        """One unit per candidate, naming its figure."""
        return [
            ComparisonUnit(
                members=(identifier,),
                key=(variable,),
                figure_inputs={
                    "variants": {FIGURE_VARIANT: f"{FIGURES_PATH}/{figure_file(variable, identifier)}"},
                    "default_variant": FIGURE_VARIANT,
                },
            )
            for variable, sources in sweep(records).items()
            for identifier in thresholds(sources)
        ]


ADAPTER = ThresholdsAdapter()

__all__ = [
    "ADAPTER",
    "EVIDENCE_RECORD",
    "ThresholdViewError",
    "ThresholdsAdapter",
    "figure_file",
    "sweep",
    "thresholds",
]
