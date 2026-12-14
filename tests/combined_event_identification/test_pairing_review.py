"""Contracts of the event-combination pair: the legacy join rule is a registered combination route, the combination is
extensible by configuration, current-side names say `combined`, and the pre-refactor side reproduces the legacy text
including the earliest-end merge.
"""

from __future__ import annotations

import dataclasses
import random
import warnings
from typing import Any

import pandas as pd
import pytest

import multidriver_swg.combined_event_identification as package
from multidriver_swg.combined_event_identification import (
    COMBINATION_RULES,
    CombinedEvent,
    CombinedEvents,
    ConfigurationError,
    EventType,
    combine_events,
    legacy_event_combination,
    pairing,
    read_configuration,
)
from multidriver_swg.combined_event_identification.criterion import MethodRegistry, register_method
from tests.combined_event_identification.test_configuration import (
    COMMENSURABILITY_ROUTES,
    COMMENSURABILITY_TABLE,
    _configuration,
)
from tests.combined_event_identification.test_pairing import _at, _frames, _legacy, _result, _spans

RULES = ("time_step_overlap", "surge_peak_within")


def _members(combined: CombinedEvents) -> list[str]:
    """Every member identifier of every output event."""
    return [name for event in combined for name in (*event.rain_events, *event.surge_events)]


def _disjoint(rng: random.Random, count: int) -> list[tuple[int, int]]:
    """`count` spans within the 60-hour test record, each an hour or more long and an hour or more from the next."""
    cuts = sorted(rng.sample(range(0, 58), 2 * count))
    return [(cuts[i], cuts[i + 1]) for i in range(0, 2 * count, 2)]


def _random_case(seed: int):
    """One rain result and one surge result built from seeded disjoint spans, each surge peak inside its span."""
    rng = random.Random(seed)
    rain = _disjoint(rng, rng.randint(1, 4))
    surge = _disjoint(rng, rng.randint(1, 4))
    peaks = [rng.randint(a, b - 1) for a, b in surge]
    return _result("rain", rain), _result("surge", surge, peaks=peaks)


@pytest.mark.parametrize("rule", RULES)
@pytest.mark.parametrize("seed", range(40))
def test_every_input_event_is_a_member_of_exactly_one_output_event_spanning_its_members(rule, seed):
    """Whatever the rule, the output partitions the input events and each output spans the union of its members."""
    rain, surge = _random_case(seed)
    combined = combine_events(rain, surge, rule=rule)
    spans = {identifier: (start, end) for identifier, start, end in (*rain.events, *surge.events)}
    assert sorted(_members(combined)) == sorted(spans)
    for event in combined:
        names = (*event.rain_events, *event.surge_events)
        assert event.start == min(spans[name][0] for name in names)
        assert event.end == max(spans[name][1] for name in names)
        assert set(event.rain_events) <= {identifier for identifier, _, _ in rain.events}
        assert set(event.surge_events) <= {identifier for identifier, _, _ in surge.events}
    starts = [event.start for event in combined]
    assert starts == sorted(starts)


@pytest.mark.parametrize("seed", range(40))
def test_time_step_overlap_output_events_neither_overlap_nor_touch_each_other(seed):
    """Joining is transitive, so no two output events of the overlap rule share or abut a time step."""
    rain, surge = _random_case(seed)
    events = combine_events(rain, surge, rule="time_step_overlap").events
    for earlier, later in zip(events, events[1:], strict=False):
        assert later.start > earlier.end


def test_surge_peak_within_output_events_do_not_share_time_steps():
    """Rain 0-10 and 15-25 with surge 6-20 peaking at 8 must not yield output events 0-20 and 15-25."""
    combined = combine_events(
        _result("rain", [(0, 10), (15, 25)]), _result("surge", [(6, 20)], peaks=[8]), rule="surge_peak_within"
    )
    spans = _spans(combined)
    assert all(later[0] > earlier[1] for earlier, later in zip(spans, spans[1:], strict=False)), spans


def test_time_step_overlap_chains_joins_through_alternating_events():
    """Rain 0-10, surge 8-20, rain 18-30 and surge 28-40 are one event with two members of each variable."""
    combined = combine_events(
        _result("rain", [(0, 10), (18, 30)]), _result("surge", [(8, 20), (28, 40)]), rule="time_step_overlap"
    )
    assert _spans(combined) == [(0, 40)]
    (event,) = combined.events
    assert (len(event.rain_events), len(event.surge_events)) == (2, 2)


@pytest.mark.parametrize("rule", RULES)
def test_output_does_not_depend_on_the_order_the_selection_lists_its_events(rule):
    """A pre-refactor selection lists events in selection order, and the current rules must not read that order."""
    rain = _result("rain", [(0, 10), (15, 25), (40, 45)])
    surge = _result("surge", [(6, 20), (42, 50)], peaks=[8, 43])
    reversed_rain = dataclasses.replace(rain, events=tuple(reversed(rain.events)))
    reversed_surge = dataclasses.replace(surge, events=tuple(reversed(surge.events)))
    assert combine_events(reversed_rain, reversed_surge, rule=rule) == combine_events(rain, surge, rule=rule)


@pytest.mark.parametrize("rule", RULES)
def test_a_product_with_no_rain_or_no_surge_events_gives_events_of_one_driver(rule):
    """With one variable's selection empty, every output event is a lone event of the other."""
    rain, surge = _result("rain", [(0, 10), (20, 30)]), _result("surge", [(0, 10), (20, 30)])
    no_rain, no_surge = _result("rain", [], peaks=[]), _result("surge", [], peaks=[])
    assert [event.type for event in combine_events(rain, no_surge, rule=rule)] == [EventType.RAIN] * 2
    assert [event.type for event in combine_events(no_rain, surge, rule=rule)] == [EventType.SURGE] * 2
    assert len(combine_events(no_rain, no_surge, rule=rule)) == 0


@pytest.mark.parametrize("rule", RULES)
def test_a_rule_refuses_arguments_that_are_not_selection_results(rule):
    """A rule reads a `SelectionResult`, and a table of events is refused rather than read as if it were one."""
    with pytest.raises(ValueError, match="SelectionResult"):
        combine_events(pd.DataFrame(), _result("surge", [(0, 5)]), rule=rule)


def test_the_combination_rule_is_a_route_the_configuration_reads_by_the_registry_it_is_handed():
    """A rule registered in another registry is accepted by `read_configuration` handed it, and refused by the shipped one."""
    registry = MethodRegistry()

    @register_method(registry, name="never_join", parameters=pairing.RuleParameters, statistics=lambda parameters: ())
    def never_join(rain, surge):
        return CombinedEvents(rule="never_join", events=())

    document = {"commensurability": COMMENSURABILITY_TABLE, **_configuration(combination={"rule": "never_join"})}
    kwargs: dict[str, Any] = {"rain_methods": {}, "surge_methods": {}, **COMMENSURABILITY_ROUTES}
    assert read_configuration(document, combination_rules=registry, **kwargs).combination_rule == "never_join"
    with pytest.raises(ConfigurationError, match="never_join"):
        read_configuration(document, combination_rules=COMBINATION_RULES, **kwargs)
    assert registry.method("never_join").function is never_join


def test_the_vocabulary_of_the_current_side_says_combined_never_the_flooding_word():
    """No public name, member, enum value or key of the current side carries the flooding qualifier."""
    names = [
        *package.__all__,
        *pairing.__all__,
        *(member.name for member in EventType),
        *(member.value for member in EventType),
        *dir(CombinedEvent),
        *dir(CombinedEvents),
        *COMBINATION_RULES,
        *(field.name for field in dataclasses.fields(CombinedEvent)),
    ]
    assert [name for name in names if "compound" in name.lower()] == []
    assert EventType.COMBINED.value == "combined"


def test_the_pre_refactor_side_keeps_the_earliest_end_of_the_legacy_merge():
    """A surge event overlapping a combined event ends later than it, and the legacy merge keeps the EARLIEST end.

    Rain 0-10 combines with surge 6-20 (peak 8) into 0-20; surge 18-30 (peak 25) stays a surge event overlapping it. The
    legacy merge returns 0-20, cutting the merged event short of the surge event it absorbed (`_utils.py:1765`).
    """
    assert _legacy([(0, 10), (40, 45)], [(6, 20, 8), (18, 30, 25)]) == [(0, 20), (40, 45)]


def test_the_pre_refactor_side_returns_the_legacy_table_with_the_legacy_column_names():
    """The legacy table keeps its columns, its flags and its data sources, and a merged event of both drivers is flagged."""
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        result = legacy_event_combination(*_frames([(0, 10), (15, 25), (40, 45)], [(6, 20, 8)]))
    assert list(result.columns) == [
        "event_start",
        "event_end",
        "compound",  # legacy column name (G1Q1)
        "rain_event",
        "surge_event",
        "rain_data_source",
        "wlevel_data_source",
    ]
    both, rain_only = result.iloc[0], result.iloc[1]
    assert (both.event_start, both.event_end) == (_at(0), _at(25))
    assert [bool(both[c]) for c in ("compound", "rain_event", "surge_event")] == [
        True,
        True,
        True,
    ]  # legacy column name (G1Q1)
    assert [bool(rain_only[c]) for c in ("compound", "rain_event", "surge_event")] == [
        False,
        True,
        False,
    ]  # legacy column name (G1Q1)
    assert set(result.rain_data_source) == {"radar"}
    assert set(result.wlevel_data_source) == {"gauge"}
