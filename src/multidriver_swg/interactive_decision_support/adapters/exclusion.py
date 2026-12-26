"""The exclusion row's adapter: percent candidates, event candidates, and one figure unit per percent candidate.

The row's evidence is `event_set.json`, and what an exclusion is chosen from is its `missing_data.selections`: for each
variable, every event a selection returned with the missing and span step counts of its widened span. Every candidate
has the choice key `(run,)`, because a run holds one exclusions table. The percent candidates are `PERCENT_CANDIDATES`,
and there is one candidate per event identifier. The metrics of a candidate say what choosing it alone does: how many
events are kept, how many are excluded, and the largest missing fraction among the kept ones.

A percent is compared with a measure as the selection compares it, in exact arithmetic over the step counts, so an event
at the threshold is kept. An event candidate carries its counts in `figure_inputs`, from which the page's controller
computes the same three figures for the choice composed on the page.

A comparison unit names a percent candidate's figure through `figure_names`. The figure of a list of events cannot be a
file, because the list is composed on the page: `inline_figure` names the renderer's one SVG that the page holds inline.
The row's renderer (`figures.missing_fraction.render_missing_fraction`) draws them all, and nothing here draws. A record
that is an empty mapping (an upstream rule that is still a stub writes a zero-byte record) gives no candidate and no unit.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from decimal import Decimal
from fractions import Fraction
from typing import Any

from multidriver_swg.interactive_decision_support.figure_names import candidate_figure_name
from multidriver_swg.interactive_decision_support.judgements import Candidate, ComparisonUnit

EVIDENCE_RECORD = "event_set.json"
ROW_KEY = "exclusion"
#: The one choice-key value of the row, spelled as the apply command's candidate reader spells it.
RUN_CHOICE = "run"
PERCENT_CANDIDATES = (0, 5, 10, 20, 50)
FIGURES_PATH = "figures"
FIGURE_VARIANT = "missing fraction"
INLINE_FIGURE = "missing-fraction-events.svg"


class ExclusionViewError(ValueError):
    """A record the exclusion view cannot be drawn from, with what it expected in the message."""


@dataclass(frozen=True)
class EventMeasure:
    """One selection event: its identifier, its variable, and the missing and span step counts of its widened span."""

    identifier: str
    variable: str
    missing_steps: int
    span_steps: int

    @property
    def fraction(self) -> float:
        """The missing steps as the fraction of the span's steps they are."""
        return self.missing_steps / self.span_steps

    def above(self, percent: float) -> bool:
        """Whether the measure is above `percent`, in exact arithmetic over the decimal `percent` was written as."""
        return 100 * self.missing_steps > Fraction(Decimal(repr(percent))) * self.span_steps


def _mapping(value: object, where: str) -> Mapping[str, Any]:
    if not isinstance(value, Mapping):
        raise ExclusionViewError(f"{where} holds {value!r}: it is an object")
    return value


def event_measures(records: Mapping[str, object]) -> list[EventMeasure] | None:
    """The measure of every event of every selection, in the record's order, or None for a stub's empty record."""
    if EVIDENCE_RECORD not in records:
        raise ExclusionViewError(f"the exclusion view is drawn from {EVIDENCE_RECORD}, which no input supplied")
    document = _mapping(records[EVIDENCE_RECORD], EVIDENCE_RECORD)
    if not document:
        return None
    section = _mapping(document.get("missing_data"), f"{EVIDENCE_RECORD} missing_data")
    where = f"{EVIDENCE_RECORD} missing_data.selections"
    found: list[EventMeasure] = []
    for variable, events in _mapping(section.get("selections"), where).items():
        for identifier, body in _mapping(events, f"{where}.{variable}").items():
            counts = _mapping(body, f"{where}.{variable}.{identifier}")
            missing, span = counts.get("missing_steps"), counts.get("span_steps")
            if type(missing) is not int or type(span) is not int or not 0 <= missing <= span or span == 0:
                raise ExclusionViewError(
                    f"{where}.{variable}.{identifier} holds missing_steps {missing!r} of span_steps {span!r}: they are "
                    "step counts with the missing ones among the span's"
                )
            found.append(EventMeasure(identifier, variable, missing, span))
    return found


def figure_file(identifier: str) -> str:
    """The file name of the figure of the percent candidate `identifier`."""
    return candidate_figure_name(ROW_KEY, RUN_CHOICE, identifier)


def _metrics(events: Sequence[EventMeasure], excluded: Sequence[bool]) -> dict[str, object]:
    kept = [event.fraction for event, gone in zip(events, excluded, strict=True) if not gone]
    return {
        "events kept": len(kept),
        "events excluded": len(events) - len(kept),
        "largest missing fraction kept": max(kept, default=None),
    }


class ExclusionAdapter:
    """The adapter of the `exclusion` row."""

    inline_figure = INLINE_FIGURE

    def candidates(self, records: Mapping[str, object]) -> Sequence[Candidate]:
        """The percent candidates, then one candidate per selection event."""
        events = event_measures(records)
        if events is None:
            return []
        found = [
            Candidate(
                key=(RUN_CHOICE,),
                identifier=str(percent),
                metrics=_metrics(events, [event.above(percent) for event in events]),
                figure_inputs={},
            )
            for percent in PERCENT_CANDIDATES
        ]
        found += [
            Candidate(
                key=(RUN_CHOICE,),
                identifier=chosen.identifier,
                metrics=_metrics(events, [event.identifier == chosen.identifier for event in events]),
                figure_inputs={"missing_steps": chosen.missing_steps, "span_steps": chosen.span_steps},
            )
            for chosen in events
        ]
        return found

    def comparison_units(self, records: Mapping[str, object]) -> Sequence[ComparisonUnit]:
        """One unit per percent candidate, naming its figure."""
        if event_measures(records) is None:
            return []
        return [
            ComparisonUnit(
                members=(str(percent),),
                key=(RUN_CHOICE,),
                figure_inputs={
                    "variants": {FIGURE_VARIANT: f"{FIGURES_PATH}/{figure_file(str(percent))}"},
                    "default_variant": FIGURE_VARIANT,
                },
            )
            for percent in PERCENT_CANDIDATES
        ]


ADAPTER = ExclusionAdapter()

__all__ = [
    "ADAPTER",
    "EVIDENCE_RECORD",
    "INLINE_FIGURE",
    "PERCENT_CANDIDATES",
    "EventMeasure",
    "ExclusionAdapter",
    "ExclusionViewError",
    "event_measures",
    "figure_file",
]
