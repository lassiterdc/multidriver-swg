"""The dependence row's adapter: one candidate per fit setting of each event class, and one figure unit per candidate.

The row's evidence is `dependence_diagnostics.json`, the classes' records in the candidate grid's order. A candidate's
choice key is its event class and its identifier is the record's `key`. Its metric columns are the log-likelihood, AIC
and BIC, the Cramér-von Mises statistic, p-value and verdict, the count of margin-screen results at or below
SIGNIFICANCE (none where the screen did not run), the p-value and result of the Kendall's tau test of each pair of
statistics, and the other settings that gave the same model, so a person sees that two settings gave one model.

A comparison unit names one candidate's goodness-of-fit figure through `figure_names`; the row's renderer
(`figures.vine_gof.render_vine_gof`) draws it, and nothing here draws. A record that is an empty mapping (an upstream
rule that is still a stub writes a zero-byte record) gives no candidate and no unit; a record of any other malformed
form is refused by name.

The record readers here are public because the renderer reads the same record forms and shares them.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from typing import Any

from multidriver_swg.interactive_decision_support.figure_names import candidate_figure_name
from multidriver_swg.interactive_decision_support.judgements import Candidate, ComparisonUnit

EVIDENCE_RECORD = "dependence_diagnostics.json"
ROW_KEY = "dependence"
FIGURES_PATH = "figures"
FIGURE_VARIANT = "goodness of fit"
SIGNIFICANCE = 0.05


class DependenceViewError(ValueError):
    """A record the dependence view cannot be drawn from, with what it expected in the message."""


def as_mapping(value: object, where: str) -> Mapping[str, Any]:
    """`value` as a mapping, refusing any other form under the name `where`."""
    if not isinstance(value, Mapping):
        raise DependenceViewError(f"{where} holds {value!r}: it is an object")
    return value


def as_list(value: object, where: str) -> list[Any]:
    """`value` as a list, refusing any other form under the name `where`."""
    if not isinstance(value, list):
        raise DependenceViewError(f"{where} holds {value!r}: it is a list")
    return value


def field(record: Mapping[str, Any], name: str, where: str) -> Any:
    """The value of `name` in `record`, refusing a record that does not hold it."""
    if name not in record:
        raise DependenceViewError(f"{where} holds no {name!r}")
    return record[name]


def class_records(records: Mapping[str, object]) -> dict[str, list[Mapping[str, Any]]]:
    """The diagnostic records of each event class; no class for a stub's empty record."""
    if EVIDENCE_RECORD not in records:
        raise DependenceViewError(f"the dependence view is drawn from {EVIDENCE_RECORD}, which no input supplied")
    document = as_mapping(records[EVIDENCE_RECORD], EVIDENCE_RECORD)
    return {
        name: [as_mapping(item, f"{EVIDENCE_RECORD} {name}") for item in as_list(body, f"{EVIDENCE_RECORD} {name}")]
        for name, body in document.items()
    }


def tau_pairs(record: Mapping[str, Any], where: str) -> list[Mapping[str, Any]]:
    """The pairwise tau results of one diagnostic record, one per pair of statistics."""
    tau = as_mapping(field(record, "pairwise_tau", where), f"{where} pairwise_tau")
    return [as_mapping(pair, f"{where} pairwise_tau.pairs") for pair in as_list(tau.get("pairs"), f"{where} pairs")]


def pair_columns(pair: Mapping[str, Any], where: str) -> tuple[str, str]:
    """The two statistic names of one pairwise tau result."""
    columns = pair.get("columns")
    if not isinstance(columns, list) or len(columns) != 2 or not all(isinstance(item, str) for item in columns):
        raise DependenceViewError(f"{where} holds the columns {columns!r}: a pair names two statistics")
    return columns[0], columns[1]


def figure_file(event_class: str, identifier: str) -> str:
    """The file name of the goodness-of-fit figure of the setting `identifier` of `event_class`."""
    return candidate_figure_name(ROW_KEY, event_class, identifier)


def _margins_rejected(record: Mapping[str, Any], where: str) -> int | None:
    """How many margin-screen results have a p-value at or below SIGNIFICANCE, or None where the screen has no result."""
    screen = as_mapping(field(record, "margin_screen", where), f"{where} margin_screen")
    results = as_list(screen.get("results"), f"{where} margin_screen.results")
    if not results:
        return None
    p_values = [as_mapping(result, f"{where} margin_screen.results").get("p_value") for result in results]
    return sum(1 for value in p_values if value is not None and value <= SIGNIFICANCE)


def _metrics(record: Mapping[str, Any], where: str) -> dict[str, object]:
    """The metric columns of one diagnostic record."""
    cvm = as_mapping(field(record, "cvm", where), f"{where} cvm")
    metrics: dict[str, object] = {
        "log-likelihood": field(record, "log_likelihood", where),
        "AIC": field(record, "aic", where),
        "BIC": field(record, "bic", where),
        "CVM statistic": field(cvm, "statistic", f"{where} cvm"),
        "CVM p-value": field(cvm, "p_value", f"{where} cvm"),
        "CVM verdict": field(cvm, "verdict", f"{where} cvm"),
        f"margin results at or below {SIGNIFICANCE}": _margins_rejected(record, where),
    }
    for pair in tau_pairs(record, where):
        first, second = pair_columns(pair, where)
        metrics[f"tau p-value {first} ~ {second}"] = field(pair, "p_value", where)
        metrics[f"tau result {first} ~ {second}"] = field(pair, "result", where)
    metrics["same model settings"] = "; ".join(
        as_list(field(record, "same_model_settings", where), f"{where} same_model_settings")
    )
    return metrics


def _identifier(record: Mapping[str, Any], where: str) -> str:
    return str(field(record, "key", where))


class DependenceAdapter:
    """The adapter of the `dependence` row."""

    def candidates(self, records: Mapping[str, object]) -> Sequence[Candidate]:
        """One candidate per fit setting per event class, in the record's order."""
        found: list[Candidate] = []
        for event_class, items in class_records(records).items():
            where = f"{EVIDENCE_RECORD} {event_class}"
            found += [
                Candidate(
                    key=(event_class,),
                    identifier=_identifier(record, where),
                    metrics=_metrics(record, where),
                    figure_inputs={},
                )
                for record in items
            ]
        return found

    def comparison_units(self, records: Mapping[str, object]) -> Sequence[ComparisonUnit]:
        """One unit per candidate, naming its goodness-of-fit figure."""
        units: list[ComparisonUnit] = []
        for event_class, items in class_records(records).items():
            for record in items:
                identifier = _identifier(record, f"{EVIDENCE_RECORD} {event_class}")
                path = f"{FIGURES_PATH}/{figure_file(event_class, identifier)}"
                units.append(
                    ComparisonUnit(
                        members=(identifier,),
                        key=(event_class,),
                        figure_inputs={"variants": {FIGURE_VARIANT: path}, "default_variant": FIGURE_VARIANT},
                    )
                )
        return units


ADAPTER = DependenceAdapter()

__all__ = [
    "ADAPTER",
    "EVIDENCE_RECORD",
    "DependenceAdapter",
    "DependenceViewError",
    "as_list",
    "as_mapping",
    "class_records",
    "field",
    "figure_file",
    "pair_columns",
    "tau_pairs",
]
