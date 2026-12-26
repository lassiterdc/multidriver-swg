"""The adapter of the two fit rows, `marginals` and `lag-supports`: one candidate per published candidate fit.

Both rows read `candidate_marginals.json` and `event_set.json`. A candidate is one fit of one statistic of one event
class, under the choice key `(event class, statistic)` and the identifier `fit_identifier`. Its metric columns are the
record's `metrics` entries, the calibration p-values, `m_out` and `sample_size`. The `lag-supports` row offers only
the statistics the event set declares in its `lag_declarations` table, the same filter the apply command's candidate
reader applies, so a class that declares none offers no candidate. A record that is an empty mapping (an upstream rule
that is still a stub writes a zero-byte record) gives nothing.

Every candidate has one comparison unit, itself, whose figure the row's renderer (`figures.marginal`) draws under the
name `figure_names.candidate_figure_name` gives it. The adapter draws nothing.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Any

from multidriver_swg.interactive_decision_support.figure_names import candidate_figure_name
from multidriver_swg.interactive_decision_support.judgements import Candidate, ComparisonUnit

CANDIDATE_RECORD = "candidate_marginals.json"
EVENT_SET_RECORD = "event_set.json"
FIGURES_PATH = "figures"
FIGURE_VARIANT = "fit"
LAG_ROW = "lag-supports"
# The fields of a candidate that the record's writer states and a figure is drawn from.
DRAWN_FIELDS = ("family", "chain", "parameters", "bound")


class FitsViewError(ValueError):
    """A record the fit views cannot be drawn from, with what it expected in the message."""


@dataclass(frozen=True)
class Fit:
    """One published candidate fit: the choice key `(event class, statistic)`, its identifier and its record entry."""

    key: tuple[str, str]
    identifier: str
    record: Mapping[str, Any]


def _object(value: object, where: str) -> Mapping[str, Any]:
    if not isinstance(value, Mapping):
        raise FitsViewError(f"{where} holds {value!r}: it is an object")
    return value


def _record(records: Mapping[str, object], name: str) -> Mapping[str, Any]:
    if name not in records:
        raise FitsViewError(f"the fit views are drawn from {name}, which no input supplied")
    return _object(records[name], name)


def fits_of(records: Mapping[str, object], row_key: str) -> list[Fit]:
    """The candidate fits the row `row_key` offers, in the record's order."""
    document = _record(records, CANDIDATE_RECORD)
    if not document:
        return []
    declared: Mapping[str, Any] | None = None
    if row_key == LAG_ROW:
        event_set = _record(records, EVENT_SET_RECORD)
        declared = _object(event_set.get("lag_declarations") or {}, f"{EVENT_SET_RECORD} lag_declarations")
    found: list[Fit] = []
    for event_class, body in _object(document.get("classes"), f"{CANDIDATE_RECORD} classes").items():
        where = f"{CANDIDATE_RECORD} classes.{event_class}"
        for statistic, entry in _object(_object(body, where).get("statistics"), f"{where}.statistics").items():
            if declared is not None and statistic not in declared.get(event_class, {}):
                continue
            candidates = _object(entry, f"{where}.statistics.{statistic}").get("candidates")
            if not isinstance(candidates, list):
                raise FitsViewError(f"{where}.statistics.{statistic}.candidates holds {candidates!r}: it is a list")
            for item in candidates:
                record = _object(item, f"{where}.statistics.{statistic}.candidates")
                identifier = record.get("fit_identifier")
                if not isinstance(identifier, str) or not identifier:
                    raise FitsViewError(f"{where}.statistics.{statistic} holds a candidate with no fit_identifier")
                found.append(Fit((event_class, statistic), identifier, record))
    return found


def _column(columns: dict[str, object], name: str, value: object) -> None:
    """Add the entry `value` of a metrics record under `name`, one column per leaf.

    A `{value, scale}` metric and a `{statistic, label}` screen are one column holding the number; the text that names
    its scale annotates it.
    """
    if isinstance(value, Mapping):
        for leaf, note in (("value", "scale"), ("statistic", "label")):
            if set(value) == {leaf, note}:
                columns[name] = value[leaf]
                return
        for part, item in value.items():
            _column(columns, f"{name}.{part}", item)
    elif isinstance(value, list):
        columns[name] = ", ".join(str(item) for item in value)
    else:
        columns[name] = value


def metric_columns(candidate: Mapping[str, Any]) -> dict[str, object]:
    """The page's columns of one candidate: every metrics entry, the calibration p-values, `m_out` and `sample_size`."""
    columns: dict[str, object] = {}
    for name, value in (candidate.get("metrics") or {}).items():
        _column(columns, name, value)
    calibration = candidate.get("calibration") or {}
    # The legacy-screen route nests its p-values under `p_values`, which is null where the screen gave no row.
    for name, value in {**calibration, **(calibration.get("p_values") or {})}.items():
        if name.endswith(("p_value", "pvalue")):
            columns[name] = value
    columns["m_out"] = candidate.get("m_out")
    columns["sample_size"] = candidate.get("sample_size")
    return columns


class FitAdapter:
    """The adapter of one of the two fit rows."""

    def __init__(self, row_key: str) -> None:
        """Hold the key of the row, which names its figures and decides the lag filter."""
        self.row_key = row_key

    def candidates(self, records: Mapping[str, object]) -> Sequence[Candidate]:
        """One candidate per candidate fit the row offers."""
        return [
            Candidate(
                key=fit.key,
                identifier=fit.identifier,
                metrics=metric_columns(fit.record),
                figure_inputs={name: fit.record.get(name) for name in DRAWN_FIELDS},
            )
            for fit in fits_of(records, self.row_key)
        ]

    def comparison_units(self, records: Mapping[str, object]) -> Sequence[ComparisonUnit]:
        """One unit per candidate fit, naming its figure."""
        return [
            ComparisonUnit(
                members=(fit.identifier,),
                key=fit.key,
                figure_inputs={
                    "variants": {
                        FIGURE_VARIANT: f"{FIGURES_PATH}/{candidate_figure_name(self.row_key, fit.key, fit.identifier)}"
                    },
                    "default_variant": FIGURE_VARIANT,
                },
            )
            for fit in fits_of(records, self.row_key)
        ]


MARGINALS = FitAdapter("marginals")
LAG_SUPPORTS = FitAdapter(LAG_ROW)

__all__ = [
    "CANDIDATE_RECORD",
    "EVENT_SET_RECORD",
    "LAG_SUPPORTS",
    "MARGINALS",
    "Fit",
    "FitAdapter",
    "FitsViewError",
    "fits_of",
    "metric_columns",
]
