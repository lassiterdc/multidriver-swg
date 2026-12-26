"""The statistics row's adapter: its candidates and its pair comparison units.

The row's evidence is `statistic_evidence.json`. Each event class's statistics are the row's candidates, one per statistic
identifier, the all-null ones included. A comparison unit is one pair row of the evidence, so a class with fewer than two
statistics that hold a value has no unit and the page says `no pair to compare`. A record that is an empty mapping (an
upstream rule that is still a stub writes a zero-byte record) gives no candidate and no unit; a record of any other
malformed form is refused by name.

A unit's figure inputs carry `variants`, the plotting-positions convention name to the relative path of that convention's
figure, `default_variant`, the convention the page shows first, and `coefficients`, the pair's coefficient under each
correlation method. The conventions are the evidence's own registry rows, so a further convention is a row of
`PLOTTING_POSITIONS` and no change here. The adapter names the figures through `figure_names` and draws none: the row's
renderer (`figures.statistic_pair.render_statistics`) writes them from the evidence's positions and from the values of
`event_set.json`, which the adapter lists in `auxiliary_records` so the engine parses it for the renderer without listing
it as evidence: the page's evidence is the statistic evidence alone, the record the selection fragment names.

The record readers here are public because the renderer reads the same record forms and shares them.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from typing import Any

from multidriver_swg.interactive_decision_support.figure_names import figure_name
from multidriver_swg.interactive_decision_support.judgements import Candidate, ComparisonUnit

EVIDENCE_RECORD = "statistic_evidence.json"
EVENT_SET_RECORD = "event_set.json"
FIGURES_PATH = "figures"
INITIAL_CONVENTION = "cunnane"


class StatisticsViewError(ValueError):
    """A record the statistics view cannot be drawn from, with what it expected in the message."""


def as_mapping(value: object, where: str) -> Mapping[str, Any]:
    """`value` as a mapping, refusing any other form under the name `where`."""
    if not isinstance(value, Mapping):
        raise StatisticsViewError(f"{where} holds {value!r}: it is an object")
    return value


def evidence_record(records: Mapping[str, object]) -> Mapping[str, Any]:
    """The statistic evidence record of `records`, refusing a missing one and one that is not an object."""
    if EVIDENCE_RECORD not in records:
        raise StatisticsViewError(f"the statistics view is drawn from {EVIDENCE_RECORD}, which no input supplied")
    return as_mapping(records[EVIDENCE_RECORD], EVIDENCE_RECORD)


def is_stub_record(records: Mapping[str, object]) -> bool:
    """Whether the statistic evidence record is an empty mapping, which a stub upstream rule writes."""
    return not evidence_record(records)


def evidence_classes(records: Mapping[str, object]) -> Mapping[str, Mapping[str, Any]]:
    """The evidence's classes by name."""
    classes = as_mapping(evidence_record(records).get("classes"), f"{EVIDENCE_RECORD} classes")
    return {name: as_mapping(body, f"{EVIDENCE_RECORD} classes.{name}") for name, body in classes.items()}


def evidence_conventions(records: Mapping[str, object]) -> list[str]:
    """The plotting-positions convention names of the evidence's registry, in its order."""
    registries = as_mapping(evidence_record(records).get("registries"), f"{EVIDENCE_RECORD} registries")
    return list(as_mapping(registries.get("plotting_positions"), f"{EVIDENCE_RECORD} registries.plotting_positions"))


def evidence_tie_rule(records: Mapping[str, object]) -> str:
    """The first tie rule of the evidence's registry."""
    registries = as_mapping(evidence_record(records).get("registries"), f"{EVIDENCE_RECORD} registries")
    rules = list(as_mapping(registries.get("tie_rules"), f"{EVIDENCE_RECORD} registries.tie_rules"))
    if not rules:
        raise StatisticsViewError(f"{EVIDENCE_RECORD} registries.tie_rules holds no rule")
    return rules[0]


def evidence_pairs(body: Mapping[str, Any], event_class: str) -> list[Mapping[str, Any]]:
    """The pair rows of one class of the evidence."""
    pairs = body.get("pairs")
    if not isinstance(pairs, list):
        raise StatisticsViewError(f"{EVIDENCE_RECORD} classes.{event_class}.pairs holds {pairs!r}: it is a list")
    return [as_mapping(pair, f"{EVIDENCE_RECORD} classes.{event_class}.pairs") for pair in pairs]


def pair_members(pair: Mapping[str, Any], event_class: str) -> tuple[str, str]:
    """The two statistic names of one pair row."""
    members = pair.get("statistics")
    if not isinstance(members, list) or len(members) != 2 or not all(isinstance(item, str) for item in members):
        raise StatisticsViewError(
            f"{EVIDENCE_RECORD} classes.{event_class}.pairs holds the statistics {members!r}: a pair names two statistics"
        )
    return members[0], members[1]


def event_values(records: Mapping[str, object]) -> dict[str, dict[str, dict[str, float]]]:
    """The event set's statistic values as event class, then statistic, then event identifier to number."""
    if EVENT_SET_RECORD not in records:
        raise StatisticsViewError(
            f"the statistics figures draw the events' values from {EVENT_SET_RECORD}, which no input supplied"
        )
    events = as_mapping(records[EVENT_SET_RECORD], EVENT_SET_RECORD).get("events")
    if not isinstance(events, list):
        raise StatisticsViewError(f"{EVENT_SET_RECORD} holds no 'events' list")
    values: dict[str, dict[str, dict[str, float]]] = {}
    for event in events:
        item = as_mapping(event, f"{EVENT_SET_RECORD} events")
        statistics = as_mapping(item.get("statistics"), f"{EVENT_SET_RECORD} event {item.get('id')!r} statistics")
        by_statistic = values.setdefault(str(item.get("class")), {})
        for name, value in statistics.items():
            if value is not None:
                by_statistic.setdefault(name, {})[str(item.get("id"))] = float(value)
    return values


class StatisticsAdapter:
    """The adapter of the `statistics` row."""

    auxiliary_records: tuple[str, ...] = (EVENT_SET_RECORD,)

    def candidates(self, records: Mapping[str, object]) -> Sequence[Candidate]:
        """One candidate per statistic identifier per event class, with the events that hold it and the pairs it is in."""
        if is_stub_record(records):
            return []
        conventions = evidence_conventions(records)
        ties = evidence_tie_rule(records)
        found: list[Candidate] = []
        for event_class, body in evidence_classes(records).items():
            statistics = body.get("statistics")
            if not isinstance(statistics, list):
                raise StatisticsViewError(
                    f"{EVIDENCE_RECORD} classes.{event_class}.statistics holds {statistics!r}: it is a list"
                )
            positions = as_mapping(body.get("positions"), f"{EVIDENCE_RECORD} classes.{event_class}.positions")
            held = as_mapping(
                as_mapping(positions.get(conventions[0]), "positions").get(ties) if conventions else {},
                "positions",
            )
            pairs = [pair_members(pair, event_class) for pair in evidence_pairs(body, event_class)]
            for statistic in statistics:
                column = held.get(statistic, {})
                found.append(
                    Candidate(
                        key=(event_class,),
                        identifier=statistic,
                        metrics={
                            "events": len(column),
                            "pairs": sum(1 for members in pairs if statistic in members),
                        },
                        figure_inputs={},
                    )
                )
        return found

    def comparison_units(self, records: Mapping[str, object]) -> Sequence[ComparisonUnit]:
        """One unit per pair row of the evidence, naming each convention's figure and the pair's coefficients."""
        if is_stub_record(records):
            return []
        conventions = evidence_conventions(records)
        initial = INITIAL_CONVENTION if INITIAL_CONVENTION in conventions else (conventions[0] if conventions else "")
        units: list[ComparisonUnit] = []
        for event_class, body in evidence_classes(records).items():
            for pair in evidence_pairs(body, event_class):
                first, second = pair_members(pair, event_class)
                units.append(
                    ComparisonUnit(
                        members=(first, second),
                        key=(event_class,),
                        figure_inputs={
                            "variants": {
                                convention: f"{FIGURES_PATH}/{figure_name(event_class, first, second, convention)}"
                                for convention in conventions
                            },
                            "default_variant": initial,
                            "coefficients": dict(as_mapping(pair.get("coefficients"), "pair coefficients")),
                        },
                    )
                )
        return units


ADAPTER = StatisticsAdapter()

__all__ = [
    "ADAPTER",
    "EVENT_SET_RECORD",
    "EVIDENCE_RECORD",
    "StatisticsAdapter",
    "StatisticsViewError",
    "as_mapping",
    "event_values",
    "evidence_classes",
    "evidence_conventions",
    "evidence_pairs",
    "evidence_record",
    "evidence_tie_rule",
    "is_stub_record",
    "pair_members",
]
