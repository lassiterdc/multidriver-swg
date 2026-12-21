"""The statistics row's adapter: its candidates, its pair comparison units and the figures of its pairs.

The row's evidence is `statistic_evidence.json`. Each event class's statistics are the row's candidates, one per statistic
identifier, the all-null ones included. A comparison unit is one pair row of the evidence, so a class with fewer than two
statistics that hold a value has no unit and the page says `no pair to compare`.

A unit's figure inputs carry `variants`, the plotting-positions convention name to the relative path of that convention's
figure, `default_variant`, the convention the page shows first, and `coefficients`, the pair's coefficient under each
correlation method. The conventions are the evidence's own registry rows, so a further convention is a row of
`PLOTTING_POSITIONS` and no change here. The figures are drawn from the evidence's positions and from the values of
`event_set.json`, which the adapter reads only for the figures (`auxiliary_records`): the page's evidence is the
statistic evidence alone, the record the selection fragment names.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from typing import Any

from multidriver_swg.interactive_decision_support.figures import figure_name, statistic_pair
from multidriver_swg.interactive_decision_support.judgements import Candidate, ComparisonUnit

EVIDENCE_RECORD = "statistic_evidence.json"
EVENT_SET_RECORD = "event_set.json"
FIGURES_PATH = "figures"
INITIAL_CONVENTION = "cunnane"


class StatisticsViewError(ValueError):
    """A record the statistics view cannot be drawn from, with what it expected in the message."""


def _mapping(value: object, where: str) -> Mapping[str, Any]:
    if not isinstance(value, Mapping):
        raise StatisticsViewError(f"{where} holds {value!r}: it is an object")
    return value


def _evidence(records: Mapping[str, object]) -> Mapping[str, Any]:
    if EVIDENCE_RECORD not in records:
        raise StatisticsViewError(f"the statistics view is drawn from {EVIDENCE_RECORD}, which no input supplied")
    return _mapping(records[EVIDENCE_RECORD], EVIDENCE_RECORD)


def _classes(records: Mapping[str, object]) -> Mapping[str, Mapping[str, Any]]:
    classes = _mapping(_evidence(records).get("classes"), f"{EVIDENCE_RECORD} classes")
    return {name: _mapping(body, f"{EVIDENCE_RECORD} classes.{name}") for name, body in classes.items()}


def _conventions(records: Mapping[str, object]) -> list[str]:
    registries = _mapping(_evidence(records).get("registries"), f"{EVIDENCE_RECORD} registries")
    return list(_mapping(registries.get("plotting_positions"), f"{EVIDENCE_RECORD} registries.plotting_positions"))


def _tie_rule(records: Mapping[str, object]) -> str:
    registries = _mapping(_evidence(records).get("registries"), f"{EVIDENCE_RECORD} registries")
    rules = list(_mapping(registries.get("tie_rules"), f"{EVIDENCE_RECORD} registries.tie_rules"))
    if not rules:
        raise StatisticsViewError(f"{EVIDENCE_RECORD} registries.tie_rules holds no rule")
    return rules[0]


def _pairs(body: Mapping[str, Any], event_class: str) -> list[Mapping[str, Any]]:
    pairs = body.get("pairs")
    if not isinstance(pairs, list):
        raise StatisticsViewError(f"{EVIDENCE_RECORD} classes.{event_class}.pairs holds {pairs!r}: it is a list")
    return [_mapping(pair, f"{EVIDENCE_RECORD} classes.{event_class}.pairs") for pair in pairs]


def _pair_members(pair: Mapping[str, Any], event_class: str) -> tuple[str, str]:
    members = pair.get("statistics")
    if not isinstance(members, list) or len(members) != 2 or not all(isinstance(item, str) for item in members):
        raise StatisticsViewError(
            f"{EVIDENCE_RECORD} classes.{event_class}.pairs holds the statistics {members!r}: a pair names two statistics"
        )
    return members[0], members[1]


class StatisticsAdapter:
    """The adapter of the `statistics` row."""

    auxiliary_records: tuple[str, ...] = (EVENT_SET_RECORD,)

    def candidates(self, records: Mapping[str, object]) -> Sequence[Candidate]:
        """One candidate per statistic identifier per event class, with the events that hold it and the pairs it is in."""
        conventions = _conventions(records)
        ties = _tie_rule(records)
        found: list[Candidate] = []
        for event_class, body in _classes(records).items():
            statistics = body.get("statistics")
            if not isinstance(statistics, list):
                raise StatisticsViewError(
                    f"{EVIDENCE_RECORD} classes.{event_class}.statistics holds {statistics!r}: it is a list"
                )
            positions = _mapping(body.get("positions"), f"{EVIDENCE_RECORD} classes.{event_class}.positions")
            held = _mapping(
                _mapping(positions.get(conventions[0]), "positions").get(ties) if conventions else {},
                "positions",
            )
            pairs = [_pair_members(pair, event_class) for pair in _pairs(body, event_class)]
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
        conventions = _conventions(records)
        initial = INITIAL_CONVENTION if INITIAL_CONVENTION in conventions else (conventions[0] if conventions else "")
        units: list[ComparisonUnit] = []
        for event_class, body in _classes(records).items():
            for pair in _pairs(body, event_class):
                first, second = _pair_members(pair, event_class)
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
                            "coefficients": dict(_mapping(pair.get("coefficients"), "pair coefficients")),
                        },
                    )
                )
        return units

    def figures(self, records: Mapping[str, object]) -> Mapping[str, str]:
        """The SVG of every pair under every convention, by file name, drawn from the evidence and the event set's values."""
        conventions = _conventions(records)
        ties = _tie_rule(records)
        values = self._values(records)
        drawn: dict[str, str] = {}
        for event_class, body in _classes(records).items():
            positions = _mapping(body.get("positions"), f"{EVIDENCE_RECORD} classes.{event_class}.positions")
            for pair in _pairs(body, event_class):
                first, second = _pair_members(pair, event_class)
                coefficients = _mapping(pair.get("coefficients"), "pair coefficients")
                column = values.get(event_class, {})
                for convention in conventions:
                    table = _mapping(
                        _mapping(positions.get(convention), f"positions.{convention}").get(ties),
                        f"positions.{convention}.{ties}",
                    )
                    drawn[figure_name(event_class, first, second, convention)] = statistic_pair(
                        first,
                        second,
                        convention=convention,
                        ties=ties,
                        positions=(table.get(first, {}), table.get(second, {})),
                        values=(column.get(first, {}), column.get(second, {})),
                        coefficients=coefficients,
                    )
        return drawn

    @staticmethod
    def _values(records: Mapping[str, object]) -> dict[str, dict[str, dict[str, float]]]:
        """The event set's statistic values as event class, then statistic, then event identifier to number."""
        if EVENT_SET_RECORD not in records:
            raise StatisticsViewError(
                f"the statistics figures draw the events' values from {EVENT_SET_RECORD}, which no input supplied"
            )
        events = _mapping(records[EVENT_SET_RECORD], EVENT_SET_RECORD).get("events")
        if not isinstance(events, list):
            raise StatisticsViewError(f"{EVENT_SET_RECORD} holds no 'events' list")
        values: dict[str, dict[str, dict[str, float]]] = {}
        for event in events:
            item = _mapping(event, f"{EVENT_SET_RECORD} events")
            statistics = _mapping(item.get("statistics"), f"{EVENT_SET_RECORD} event {item.get('id')!r} statistics")
            by_statistic = values.setdefault(str(item.get("class")), {})
            for name, value in statistics.items():
                if value is not None:
                    by_statistic.setdefault(name, {})[str(item.get("id"))] = float(value)
        return values


ADAPTER = StatisticsAdapter()

__all__ = ["ADAPTER", "StatisticsAdapter", "StatisticsViewError"]
