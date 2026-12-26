"""The frequency row's adapter: the families and methods fitted to one statistic and duration, side by side.

The row's evidence is `exceedance_fits.json`. A candidate's choice key is `(statistic, duration)` and its identifier is
the family, or `{method}:{family}` where the statistic is fitted by more than one method, as
`candidates.read_candidates` spells the domain. Its metric columns are the fit's published `measures`, the estimator,
the sample size and one column per published return level. A statistic with no duration offers nothing, because the fit
row fits none. A record that is an empty mapping (an upstream rule that is still a stub writes a zero-byte record) gives
nothing.

Every candidate has one comparison unit, itself, whose figure `figures.frequency` draws under the name
`figure_names.candidate_figure_name` gives it. The adapter draws nothing.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Any

from multidriver_swg.interactive_decision_support.candidates import FREQUENCY_JOIN, frequency_choice_key
from multidriver_swg.interactive_decision_support.figure_names import candidate_figure_name
from multidriver_swg.interactive_decision_support.judgements import Candidate, ComparisonUnit

EVIDENCE_RECORD = "exceedance_fits.json"
ROW_KEY = "frequency"
FIGURES_PATH = "figures"
FIGURE_VARIANT = "fit"
# The members of a fit's entry that the adapter and the figure read.
READ_MEMBERS = ("statistic", "method", "family", "estimator", "fit", "fitted_sample", "measures", "return_levels")


class FrequencyViewError(ValueError):
    """A record the frequency view cannot be drawn from, with what it expected in the message."""


@dataclass(frozen=True)
class PublishedFit:
    """One published fit: the choice key `(statistic, duration)`, its identifier and its record entry."""

    key: tuple[str, str]
    identifier: str
    entry: Mapping[str, Any]


def published_fits(records: Mapping[str, object]) -> list[PublishedFit]:
    """The fits the row offers, in the record's order; a fit of a statistic with no duration is none of them."""
    if EVIDENCE_RECORD not in records:
        raise FrequencyViewError(f"the frequency view is drawn from {EVIDENCE_RECORD}, which no input supplied")
    document = records[EVIDENCE_RECORD]
    if not isinstance(document, Mapping):
        raise FrequencyViewError(f"{EVIDENCE_RECORD} holds {document!r}: it is an object")
    if not document:
        return []
    fits = document.get("fits")
    if not isinstance(fits, list):
        raise FrequencyViewError(f"{EVIDENCE_RECORD} fits holds {fits!r}: it is a list")
    entries: list[tuple[tuple[str, str], Mapping[str, Any]]] = []
    methods: dict[tuple[str, str], set[str]] = {}
    for position, entry in enumerate(fits):
        where = f"{EVIDENCE_RECORD} fits[{position}]"
        if not isinstance(entry, Mapping):
            raise FrequencyViewError(f"{where} holds {entry!r}: it is an object")
        missing = [member for member in READ_MEMBERS if member not in entry]
        if missing:
            raise FrequencyViewError(f"{where} holds no {', '.join(missing)}")
        try:
            address = frequency_choice_key(entry["statistic"])
        except ValueError as error:
            raise FrequencyViewError(f"{where} holds statistic {entry['statistic']!r}: {error}") from error
        if address is None:
            continue
        entries.append((address, entry))
        methods.setdefault(address, set()).add(entry["method"])
    return [
        PublishedFit(
            key=key,
            identifier=entry["family"]
            if len(methods[key]) == 1
            else f"{entry['method']}{FREQUENCY_JOIN}{entry['family']}",
            entry=entry,
        )
        for key, entry in entries
    ]


def figure_file(key: tuple[str, str], identifier: str) -> str:
    """The file name of the figure of the fit `identifier` of the statistic and duration `key`."""
    return candidate_figure_name(ROW_KEY, key, identifier)


def _metrics(entry: Mapping[str, Any]) -> dict[str, object]:
    """The page's columns of one fit."""
    return {
        **entry["measures"],
        "estimator": entry["estimator"],
        "sample_size": len(entry["fitted_sample"]),
        **{f"return_level_{item['period']}": item["level"] for item in entry["return_levels"]},
    }


class FrequencyAdapter:
    """The adapter of the frequency row."""

    def candidates(self, records: Mapping[str, object]) -> Sequence[Candidate]:
        """One candidate per published fit of a statistic at a duration."""
        return [
            Candidate(
                key=fit.key,
                identifier=fit.identifier,
                metrics=_metrics(fit.entry),
                figure_inputs={
                    "family": fit.entry["family"],
                    "parameters": fit.entry["fit"]["parameters"],
                    "fitted_sample": fit.entry["fitted_sample"],
                },
            )
            for fit in published_fits(records)
        ]

    def comparison_units(self, records: Mapping[str, object]) -> Sequence[ComparisonUnit]:
        """One unit per candidate, naming its figure."""
        return [
            ComparisonUnit(
                members=(fit.identifier,),
                key=fit.key,
                figure_inputs={
                    "variants": {FIGURE_VARIANT: f"{FIGURES_PATH}/{figure_file(fit.key, fit.identifier)}"},
                    "default_variant": FIGURE_VARIANT,
                },
            )
            for fit in published_fits(records)
        ]


ADAPTER = FrequencyAdapter()

__all__ = [
    "ADAPTER",
    "EVIDENCE_RECORD",
    "FrequencyAdapter",
    "FrequencyViewError",
    "PublishedFit",
    "figure_file",
    "published_fits",
]
