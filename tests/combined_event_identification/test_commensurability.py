"""Tests of the commensurability test: the matrix, its intervals, the two counts, the failure fraction and the invariant.

The observed events below carry the label the observed labelling gave them and one statistic vector per variable; the
simulated side types each vector by the two resolved criteria, so a test states the typing it expects by the vectors it
builds, not by a number it copies from a run.
"""

from __future__ import annotations

import dataclasses
import pathlib
import random
from typing import Any

import pandas as pd
import pytest
from scipy import stats

import multidriver_swg.combined_event_identification.commensurability as commensurability_module
import multidriver_swg.combined_event_identification.criterion as criterion_module
import multidriver_swg.combined_event_identification.predicates as predicates_module
from multidriver_swg.combined_event_identification import (
    INTERVAL_ROUTES,
    UNMODELLED_COUNT_ROUTES,
    AllOf,
    AnyOf,
    CommensurabilityInvariantError,
    ConfigurationError,
    DurationCriteria,
    EventDefinitionConfiguration,
    EventType,
    EventVectors,
    ObservedEvent,
    Pair,
    StatisticKey,
    UnknownMethodError,
    commensurability_test,
    modelled_statistics,
)
from multidriver_swg.combined_event_identification.criterion import MethodRegistry, register_method
from multidriver_swg.run_configuration.selection_artifact import SelectionArtifact
from tests.combined_event_identification.test_configuration import _configuration, _read

ONE_HOUR = StatisticKey("trailing_mean", "1h")
FOUR_HOURS = StatisticKey("trailing_mean", "4h")
EIGHT_HOURS = StatisticKey("trailing_mean", "8h")
PEAK = StatisticKey("peak")

RAIN_CRITERION = AnyOf(
    (Pair(ONE_HOUR, 10.0, "configured"), Pair(FOUR_HOURS, 6.0, "configured"), Pair(EIGHT_HOURS, 4.0, "configured"))
)
SURGE_CRITERION = AnyOf((Pair(PEAK, 2.0, "configured"),))

RAIN_HIT = {ONE_HOUR: 12.0, FOUR_HOURS: 5.0, EIGHT_HOURS: 3.0}
RAIN_MISS = {ONE_HOUR: 1.0, FOUR_HOURS: 1.0, EIGHT_HOURS: 1.0}
SURGE_HIT = {PEAK: 3.0}
SURGE_MISS = {PEAK: 0.5}

NO_UNMODELLED = {
    "rain": DurationCriteria(RAIN_CRITERION),
    "surge": DurationCriteria(SURGE_CRITERION),
}


def _event(identifier: str, label: EventType, rain: dict, surge: dict) -> ObservedEvent:
    """One observed event labelled `label`, with the rain and surge statistic vectors given."""
    return ObservedEvent(identifier, label, EventVectors(rain, surge))


def _configuration_read() -> EventDefinitionConfiguration:
    """The configuration of the shared complete document: the `exact` route, level 0.95 and `re_resolve`."""
    return _read(_configuration())


def _run(
    observed, simulated=(), *, configuration=None, rain=RAIN_CRITERION, surge=SURGE_CRITERION, unmodelled=None, **routes
):
    """The commensurability test of `observed` and `simulated` under the shared configuration and criteria."""
    return commensurability_test(
        observed,
        list(simulated),
        rain_criterion=rain,
        surge_criterion=surge,
        unmodelled=NO_UNMODELLED if unmodelled is None else unmodelled,
        configuration=_configuration_read() if configuration is None else configuration,
        **routes,
    )


def _mixed_observed() -> list[ObservedEvent]:
    """Two rain events (one typed combined by the simulated side), three surge events (one typed combined), no combined."""
    return [
        _event("r1", EventType.RAIN, RAIN_HIT, SURGE_MISS),
        _event("r2", EventType.RAIN, RAIN_HIT, SURGE_HIT),
        _event("s1", EventType.SURGE, RAIN_MISS, SURGE_HIT),
        _event("s2", EventType.SURGE, RAIN_MISS, SURGE_HIT),
        _event("s3", EventType.SURGE, RAIN_HIT, SURGE_HIT),
    ]


def test_matrix_is_three_by_four_and_its_row_totals_are_the_observed_class_counts():
    """The rows are the observed classes, the columns the simulated-side types and none, and each row sums to its class."""
    result = _run(_mixed_observed())

    assert list(result.matrix.index) == ["rain", "surge", "combined"]
    assert list(result.matrix.columns) == ["rain", "surge", "combined", "none"]
    expected = pd.DataFrame(
        [[1, 0, 1, 0], [0, 2, 1, 0], [0, 0, 0, 0]], index=result.matrix.index, columns=result.matrix.columns
    )
    pd.testing.assert_frame_equal(result.matrix, expected, check_names=False)
    assert result.matrix.sum(axis=1).tolist() == [2, 3, 0]


def test_matrix_rows_carry_the_configured_interval_and_a_row_with_no_event_carries_none():
    """The diagonal proportion of a row has the interval the configured route computes; an empty row publishes none."""
    result = _run(_mixed_observed())

    rain, surge = result.intervals[EventType.RAIN], result.intervals[EventType.SURGE]
    assert (rain.successes, rain.trials) == (1, 2)
    assert (surge.successes, surge.trials) == (2, 3)
    low, high = stats.binomtest(1, 2).proportion_ci(confidence_level=0.95, method="exact")
    assert (rain.lower, rain.upper) == pytest.approx((low, high))
    assert rain.proportion == 0.5
    assert result.intervals[EventType.COMBINED] is None


def test_matrix_interval_of_an_empty_row_is_none_by_a_branch_that_never_asks_the_route():
    """A route that fails on zero trials is never called for a row with no event."""
    registry = MethodRegistry()
    asked: list[tuple[int, int, float]] = []

    @register_method(
        registry, name="recording", parameters=commensurability_module.RouteParameters, statistics=lambda parameters: ()
    )
    def recording(successes, trials, confidence_level):
        assert trials > 0, "a row with no event is never sent to the interval route"
        asked.append((successes, trials, confidence_level))
        return 0.0, 1.0

    configuration = dataclasses.replace(_configuration_read(), interval_route="recording")
    result = _run(_mixed_observed(), configuration=configuration, interval_routes=registry)

    assert asked == [(1, 2, 0.95), (2, 3, 0.95)]
    assert result.intervals[EventType.COMBINED] is None
    assert result.interval_route == "recording"


@pytest.mark.parametrize("route", ["exact", "wilson", "wilsoncc"])
def test_matrix_interval_routes_each_state_scipys_interval_of_their_own_name(route):
    """Each shipped route is scipy's binomial proportion interval under the method of the route's name."""
    found = INTERVAL_ROUTES.method(route).function(7, 20, 0.9)
    expected = stats.binomtest(7, 20).proportion_ci(confidence_level=0.9, method=route)
    assert found == pytest.approx((expected.low, expected.high))


def test_matrix_names_a_route_its_registry_does_not_hold_as_unknown():
    """A configuration naming an interval route the registry passed lacks is refused, with no default route applied."""
    configuration = dataclasses.replace(_configuration_read(), interval_route="not_a_route")
    with pytest.raises(UnknownMethodError, match="not_a_route"):
        _run(_mixed_observed(), configuration=configuration)


def _all_of_criteria() -> tuple[AllOf, AllOf]:
    """`all_of(d1, d2, d3)` over the one-hour, four-hour and eight-hour statistics, and `all_of(d1, d3)` without the second."""
    first, second, third = (
        Pair(ONE_HOUR, 10.0, "configured"),
        Pair(FOUR_HOURS, 6.0, "configured"),
        Pair(EIGHT_HOURS, 4.0, "configured"),
    )
    return AllOf((first, second, third)), AllOf((first, third))


def test_unmodelled_routes_count_a_vector_reaching_the_unmodelled_duration_only_under_any_unmodelled():
    """With the four-hour duration unmodelled and a vector reaching the one- and four-hour pairs, the routes disagree."""
    full, modelled = _all_of_criteria()
    unmodelled_pair = full.members[1]
    criteria = DurationCriteria(full, (unmodelled_pair,))
    vector = {ONE_HOUR: 12.0, FOUR_HOURS: 7.0, EIGHT_HOURS: 1.0}

    assert not _verdict(modelled, vector)
    assert (
        UNMODELLED_COUNT_ROUTES.method("re_resolve").function(vector, modelled_selected=False, criteria=criteria)
        is False
    )
    assert (
        UNMODELLED_COUNT_ROUTES.method("any_unmodelled").function(vector, modelled_selected=False, criteria=criteria)
        is True
    )


def _verdict(criterion, vector) -> bool:
    """Whether `criterion` selects `vector`, through the package's own evaluation."""
    return criterion_module.evaluate(criterion, vector).selected


def test_unmodelled_count_of_the_test_follows_the_configured_route():
    """The published count is the one the configured route counts, once per observed event, whichever variable states it."""
    full, modelled = _all_of_criteria()
    unmodelled = {
        "rain": DurationCriteria(full, (full.members[1],)),
        "surge": DurationCriteria(SURGE_CRITERION),
    }
    observed = [_event("s1", EventType.SURGE, {ONE_HOUR: 12.0, FOUR_HOURS: 7.0, EIGHT_HOURS: 1.0}, SURGE_HIT)]
    by_route = {}
    for route in ("re_resolve", "any_unmodelled"):
        configuration = dataclasses.replace(_configuration_read(), unmodelled_count_route=route)
        by_route[route] = _run(
            observed, configuration=configuration, rain=modelled, unmodelled=unmodelled
        ).unmodelled_duration_count

    assert by_route == {"re_resolve": 0, "any_unmodelled": 1}


def test_unmodelled_count_counts_an_event_once_when_both_variables_state_it():
    """An observed event whose rain and surge routes both say yes adds one to the count, not two."""
    full, modelled = _all_of_criteria()
    surge_full = AllOf((Pair(PEAK, 2.0, "configured"), Pair(StatisticKey("trailing_mean", "2h"), 1.0, "configured")))
    surge_modelled = AllOf((surge_full.members[0],))
    unmodelled = {
        "rain": DurationCriteria(full, (full.members[1],)),
        "surge": DurationCriteria(surge_full, (surge_full.members[1],)),
    }
    two_hours = StatisticKey("trailing_mean", "2h")
    observed = [
        _event("x", EventType.RAIN, {ONE_HOUR: 12.0, FOUR_HOURS: 7.0, EIGHT_HOURS: 1.0}, {PEAK: None, two_hours: 3.0}),
        # this one reaches its modelled rain criterion and no unmodelled surge pair, so no route counts it
        _event("y", EventType.RAIN, {ONE_HOUR: 12.0, FOUR_HOURS: 7.0, EIGHT_HOURS: 5.0}, {PEAK: 0.5, two_hours: 0.5}),
    ]
    configuration = dataclasses.replace(_configuration_read(), unmodelled_count_route="any_unmodelled")
    result = _run(observed, configuration=configuration, rain=modelled, surge=surge_modelled, unmodelled=unmodelled)
    assert result.unmodelled_duration_count == 1


def test_undefined_entries_count_an_event_missing_two_statistics_that_still_reaches_its_third():
    """An event missing its 1-hour and 4-hour values and reaching its 8-hour threshold is counted and stays selected."""
    observed = [_event("e", EventType.RAIN, {ONE_HOUR: None, EIGHT_HOURS: 5.0}, SURGE_MISS)]
    result = _run(observed)

    assert result.undefined_entry_count == 1
    assert result.matrix.loc["rain", "rain"] == 1


def test_undefined_entries_count_once_per_event_whatever_its_label_or_selection():
    """Two unevaluated pairs in one event, a missing statistic of a surge-only event and a complete event count 1, 1 and 0."""
    observed = [
        _event("two_gaps", EventType.RAIN, {ONE_HOUR: None, FOUR_HOURS: None, EIGHT_HOURS: 5.0}, SURGE_MISS),
        _event("surge_gap", EventType.SURGE, RAIN_MISS, {PEAK: None}),
        _event("complete", EventType.RAIN, RAIN_HIT, SURGE_MISS),
    ]
    result = _run(observed)

    assert result.undefined_entry_count == 2


def test_undefined_entries_let_an_unselected_event_with_a_gap_into_the_none_column():
    """An observed event reaching nothing it could read, with a pair unevaluated, is typed none and counted, not refused."""
    observed = [_event("gap", EventType.SURGE, {ONE_HOUR: 1.0, FOUR_HOURS: None, EIGHT_HOURS: 1.0}, SURGE_MISS)]
    result = _run(observed)

    assert result.matrix.loc["surge", "none"] == 1
    assert result.undefined_entry_count == 1


def test_invariant_an_observed_event_reaching_neither_criterion_with_every_pair_evaluated_is_refused_by_name():
    """The event that meets no classification threshold cannot enter the matrix: the test names it and publishes nothing."""
    observed = [
        _event("ok", EventType.RAIN, RAIN_HIT, SURGE_MISS),
        _event("nothing", EventType.SURGE, RAIN_MISS, SURGE_MISS),
    ]

    with pytest.raises(CommensurabilityInvariantError, match="'nothing'"):
        _run(observed)


def test_invariant_holds_over_generated_events_and_every_admitted_event_is_in_the_matrix_by_a_met_threshold():
    """Over random vectors, an event is refused exactly when nothing it states reaches and nothing is left unevaluated."""
    rng = random.Random(20260101)
    for index in range(300):
        rain = {key: rng.choice([None, 0.0, 20.0]) for key in (ONE_HOUR, FOUR_HOURS, EIGHT_HOURS)}
        surge = {PEAK: rng.choice([None, 0.0, 5.0])}
        label = rng.choice([EventType.RAIN, EventType.SURGE, EventType.COMBINED])
        reaches = any(value == 20.0 for value in rain.values()) or surge[PEAK] == 5.0
        gap = any(value is None for value in rain.values()) or surge[PEAK] is None
        event = _event(f"e{index}", label, rain, surge)
        if reaches or gap:
            result = _run([event])
            assert int(result.matrix.to_numpy().sum()) == 1
        else:
            with pytest.raises(CommensurabilityInvariantError):
                _run([event])


def test_failure_fraction_is_the_share_of_simulated_events_typed_none_and_reads_the_simulated_side_alone():
    """One qualifying observed event, one qualifying and one failing simulated event: the fraction is 1/2, the matrix has one."""
    observed = [_event("o", EventType.RAIN, RAIN_HIT, SURGE_MISS)]
    simulated = [EventVectors(RAIN_HIT, SURGE_MISS), EventVectors(RAIN_MISS, SURGE_MISS)]
    result = _run(observed, simulated)

    assert result.criterion_failure_fraction == 0.5
    assert int(result.matrix.to_numpy().sum()) == 1
    assert _run(observed).criterion_failure_fraction is None


def test_evaluate_once_each_criterion_is_evaluated_once_per_observed_vector(monkeypatch):
    """With the evaluation wrapped by a counter, two evaluations per observed event are made and no more."""
    calls = []
    real = criterion_module.evaluate

    def counting(criterion, vector):
        calls.append(criterion)
        return real(criterion, vector)

    monkeypatch.setattr(criterion_module, "evaluate", counting)
    monkeypatch.setattr(predicates_module, "evaluate", counting)
    monkeypatch.setattr(commensurability_module, "evaluate", counting, raising=False)
    full, modelled = _all_of_criteria()
    unmodelled = {"rain": DurationCriteria(full, (full.members[1],)), "surge": DurationCriteria(SURGE_CRITERION)}
    observed = _mixed_observed()
    for route in ("re_resolve", "any_unmodelled"):
        calls.clear()
        configuration = dataclasses.replace(_configuration_read(), unmodelled_count_route=route)
        _run(observed, configuration=configuration, unmodelled=unmodelled)
        assert len(calls) == 2 * len(observed)


def test_confidence_level_is_the_configured_one_and_reaches_the_route():
    """The level the route receives is the configuration's, so the run configuration alone sets it."""
    seen = []
    registry = MethodRegistry()

    @register_method(
        registry, name="level", parameters=commensurability_module.RouteParameters, statistics=lambda parameters: ()
    )
    def level(successes, trials, confidence_level):
        seen.append(confidence_level)
        return 0.0, 1.0

    configuration = dataclasses.replace(_configuration_read(), interval_route="level", confidence_level=0.8)
    _run(_mixed_observed(), configuration=configuration, interval_routes=registry)
    assert set(seen) == {0.8}


def test_an_observed_event_must_carry_one_of_the_three_observed_labels():
    """An event of no type is not an observed event, so no row of the matrix could hold it."""
    with pytest.raises(ValueError, match="observed event"):
        ObservedEvent("e", None, EventVectors(RAIN_HIT, SURGE_HIT))  # type: ignore[arg-type]


def test_the_unmodelled_mapping_must_state_both_variables():
    """A mapping naming one variable is refused rather than read as no unmodelled duration for the other."""
    with pytest.raises(ValueError, match="DurationCriteria"):
        _run(_mixed_observed(), unmodelled={"rain": DurationCriteria(RAIN_CRITERION)})


def test_vocabulary_the_module_never_says_the_flooding_qualifier():
    """The word that qualifies flooding appears nowhere in the module, as an identifier, a string or a docstring."""
    source = pathlib.Path(commensurability_module.__file__).read_text(encoding="utf-8").lower()
    assert "compound" not in source


def _artifact(frequency: dict[str, Any]) -> SelectionArtifact:
    """A modelled-selection document holding only a frequency table, with the stamp such a document carries."""
    return SelectionArtifact(
        {
            "rule": "modelled-selection:4",
            "frequency": frequency,
            "stamp": {
                "inputs": {"mrms": "mrms-2020"},
                "seeds": {},
                "identities": {
                    "swg": {
                        "system": "swg",
                        "implementation": "frequency",
                        "code_version": "0.2.0.dev0",
                        "package_versions": {"numpy": "2.4.6"},
                    }
                },
            },
        }
    )


def test_modelled_statistics_reads_each_variables_statistics_from_a_selection_document():
    """The statistic segment names the variable and the statistic, the duration segment the duration; peak states `step`."""
    artifact = _artifact(
        {
            "rain_trailing_mean": {"1h": {"family": "gev"}, "24h": {"family": "gev"}},
            "surge_peak": {"step": {"family": "gev"}},
            "rainfall_depth": {"1h": {"family": "gamma"}},
        }
    )
    modelled = modelled_statistics(artifact.frequency)

    assert modelled["rain"] == {StatisticKey("trailing_mean", "1h"), StatisticKey("trailing_mean", "24h")}
    assert modelled["surge"] == {StatisticKey("peak")}


def test_modelled_statistics_refuses_a_statistic_name_outside_the_closed_set():
    """A segment that spells a variable and no statistic name is refused naming the segment."""
    artifact = _artifact({"rain_total": {"1h": {"family": "gev"}}})
    with pytest.raises(ConfigurationError, match="rain_total"):
        modelled_statistics(artifact.frequency)
