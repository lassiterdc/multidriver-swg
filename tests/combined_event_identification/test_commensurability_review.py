"""Boundary tests of the commensurability test: what enters the matrix, the interval's level, and the two registered routes.

Each test states its expectation from the vectors it builds or from the thing counted, never from a number copied out of a run.
"""

from __future__ import annotations

import collections
import inspect
import random
from typing import Any

import pytest

from multidriver_swg.combined_event_identification import (
    INTERVAL_ROUTES,
    RAIN_METHODS,
    SURGE_METHODS,
    UNMODELLED_COUNT_ROUTES,
    AnyOf,
    CommensurabilityInvariantError,
    ConfigurationError,
    DurationCriteria,
    EventType,
    Pair,
    StatisticKey,
    commensurability_test,
    read_configuration,
)
from multidriver_swg.combined_event_identification.pairing import COMBINATION_RULES
from tests.combined_event_identification.test_commensurability import (
    EIGHT_HOURS,
    FOUR_HOURS,
    ONE_HOUR,
    PEAK,
    RAIN_CRITERION,
    RAIN_HIT,
    RAIN_MISS,
    SURGE_CRITERION,
    SURGE_HIT,
    SURGE_MISS,
    _event,
    _run,
)
from tests.combined_event_identification.test_configuration import (
    _EVERY_STATISTIC,
    COMMENSURABILITY_ROUTES,
    COMMENSURABILITY_TABLE,
    _commensurability,
    _configuration,
    _read,
)

LABELS = (EventType.RAIN, EventType.SURGE, EventType.COMBINED)


@pytest.mark.parametrize("label", LABELS)
def test_an_event_meeting_no_threshold_is_refused_by_name_whatever_its_label_and_whatever_precedes_it(label):
    """The refusal names the offending event, in any row, even when admitted events come before and after it."""
    observed = [
        _event("before", EventType.RAIN, RAIN_HIT, SURGE_MISS),
        _event("offender", label, RAIN_MISS, SURGE_MISS),
        _event("after", EventType.SURGE, RAIN_MISS, SURGE_HIT),
    ]

    with pytest.raises(CommensurabilityInvariantError, match="offender"):
        _run(observed)


@pytest.mark.parametrize(
    ("rain", "surge", "in_none_column"),
    [
        pytest.param({ONE_HOUR: 1.0, FOUR_HOURS: None, EIGHT_HOURS: 1.0}, SURGE_MISS, True, id="rain-gap"),
        pytest.param(RAIN_MISS, {}, True, id="surge-statistic-absent"),
        pytest.param({ONE_HOUR: None, FOUR_HOURS: None, EIGHT_HOURS: None}, {PEAK: None}, True, id="both-all-gaps"),
        pytest.param({ONE_HOUR: None, FOUR_HOURS: None, EIGHT_HOURS: 5.0}, SURGE_MISS, False, id="gap-but-reaches"),
    ],
)
def test_an_event_reaching_nothing_is_admitted_only_through_a_gap_and_then_only_in_the_none_column(
    rain, surge, in_none_column
):
    """With a pair unevaluated nothing is contradicted: the event is typed none (or by what it reaches) and counted undefined."""
    result = _run([_event("e", EventType.RAIN, rain, surge)])

    assert result.undefined_entry_count == 1
    assert result.matrix.loc["rain", "none"] == int(in_none_column)
    assert int(result.matrix.to_numpy().sum()) == 1


def test_every_row_total_is_the_observed_class_count_over_random_events_and_no_event_is_added_or_lost():
    """Over random vectors (gaps included), the matrix holds exactly the admitted events, row by row."""
    generator = random.Random(20261214)
    rain_statistics = (ONE_HOUR, FOUR_HOURS, EIGHT_HOURS)

    def draw(keys, scale):
        return {key: generator.choice([None, 0.0, generator.uniform(0.0, scale)]) for key in keys}

    admitted = []
    for index in range(400):
        event = _event(f"e{index}", generator.choice(LABELS), draw(rain_statistics, 14.0), draw((PEAK,), 4.0))
        try:
            _run([event])
        except CommensurabilityInvariantError:
            continue
        admitted.append(event)

    assert admitted, "the generator must admit events or the test says nothing"
    result = _run(admitted)

    counted = collections.Counter(event.label.value for event in admitted)
    for label in LABELS:
        assert int(result.matrix.loc[label.value].sum()) == counted[label.value]
        interval = result.intervals[label]
        assert (interval is None) == (counted[label.value] == 0)
        assert interval is None or interval.trials == counted[label.value]


def test_an_event_refused_alone_stays_refused_inside_a_larger_population():
    """Admission does not depend on the company an event keeps: a refused event stays refused beside admitted ones."""
    offender = _event("offender", EventType.COMBINED, RAIN_MISS, SURGE_MISS)
    admitted = [_event(f"ok{index}", EventType.RAIN, RAIN_HIT, SURGE_MISS) for index in range(5)]

    with pytest.raises(CommensurabilityInvariantError):
        _run([*admitted, offender, *admitted])


def test_the_interval_width_follows_the_configured_confidence_level_and_nothing_else():
    """The same observed events give a wider interval at 0.99 than at 0.80, so the level is the configuration's."""
    observed = [
        _event(f"r{index}", EventType.RAIN, RAIN_HIT, SURGE_HIT if index % 2 else SURGE_MISS) for index in range(6)
    ]
    widths = {}
    for level in (0.8, 0.99):
        configuration = _read(_commensurability(confidence_level=level))
        interval = _run(observed, configuration=configuration).intervals[EventType.RAIN]
        widths[level] = interval.upper - interval.lower
        assert interval.lower <= interval.proportion <= interval.upper

    assert widths[0.99] > widths[0.8]


@pytest.mark.parametrize("route", ["exact", "wilson", "wilsoncc"])
def test_each_shipped_route_publishes_an_interval_that_contains_the_proportion_inside_the_unit_interval(route):
    """Every route, at every row it is asked about, bounds its own proportion within 0 and 1."""
    observed = [
        _event("a", EventType.RAIN, RAIN_HIT, SURGE_MISS),
        _event("b", EventType.RAIN, RAIN_HIT, SURGE_MISS),
        _event("c", EventType.SURGE, RAIN_MISS, SURGE_HIT),
    ]
    result = _run(observed, configuration=_read(_commensurability(interval=route)))

    for member in (EventType.RAIN, EventType.SURGE):
        interval = result.intervals[member]
        assert 0.0 <= interval.lower <= interval.proportion <= interval.upper <= 1.0
    assert result.intervals[EventType.COMBINED] is None


def test_the_test_takes_neither_a_route_name_nor_a_level_of_its_own():
    """The interval route and the level are decisions the run's configuration makes, so the function states no parameter for them."""
    parameters = set(inspect.signature(commensurability_test).parameters)

    assert not parameters & {"interval", "interval_route", "confidence_level", "level", "alpha", "method"}


def test_a_configuration_without_a_confidence_level_is_refused_and_no_level_is_assumed():
    """A table that names its routes and no level is refused naming the key, with no 0.95 stood in."""
    table = {key: value for key, value in COMMENSURABILITY_TABLE.items() if key != "confidence_level"}

    with pytest.raises(ConfigurationError, match="confidence_level"):
        _read(_configuration(commensurability=table))


@pytest.mark.parametrize("level", [True, False, "0.95", None, float("nan"), 0, 1, -0.5, 95])
def test_a_confidence_level_that_is_not_a_number_strictly_between_zero_and_one_is_refused(level):
    """A boolean, text, a NaN and the closed ends of the unit interval name no confidence level."""
    with pytest.raises(ConfigurationError, match="confidence_level"):
        _read(_commensurability(confidence_level=level))


def test_the_registered_routes_are_the_ones_the_design_ships():
    """The interval routes are exact, wilson and wilsoncc; the count routes are re_resolve and any_unmodelled."""
    assert set(INTERVAL_ROUTES) == {"exact", "wilson", "wilsoncc"}
    assert set(UNMODELLED_COUNT_ROUTES) == {"re_resolve", "any_unmodelled"}


def _unmodelled_criteria() -> DurationCriteria:
    """A rain criterion over three durations whose four-hour pair is the one the fit does not model."""
    first = Pair(ONE_HOUR, 10.0, "configured")
    second = Pair(FOUR_HOURS, 6.0, "configured")
    third = Pair(EIGHT_HOURS, 4.0, "configured")
    return DurationCriteria(AnyOf((first, second, third)), (second,))


def test_an_event_the_modelled_criterion_selects_is_never_counted_by_either_route():
    """The count is of events selected only through an unmodelled duration, so a modelled selection is not one."""
    modelled = AnyOf((Pair(ONE_HOUR, 10.0, "configured"), Pair(EIGHT_HOURS, 4.0, "configured")))
    unmodelled = {"rain": _unmodelled_criteria(), "surge": DurationCriteria(SURGE_CRITERION)}
    observed = [
        _event("modelled", EventType.RAIN, {ONE_HOUR: 12.0, FOUR_HOURS: 9.0, EIGHT_HOURS: 0.0}, SURGE_MISS),
        _event("unmodelled-only", EventType.RAIN, {ONE_HOUR: 0.0, FOUR_HOURS: 9.0, EIGHT_HOURS: 0.0}, SURGE_HIT),
    ]

    for route in ("re_resolve", "any_unmodelled"):
        configuration = _read(_commensurability(unmodelled_count=route))
        result = _run(observed, rain=modelled, unmodelled=unmodelled, configuration=configuration)
        assert result.unmodelled_duration_count == 1, route
        assert result.unmodelled_count_route == route


def test_an_event_selected_only_through_an_unmodelled_duration_of_the_surge_side_is_counted():
    """The count is not rain-only: a surge pair over an unmodelled duration counts its event once."""
    six_hours = StatisticKey("trailing_mean", "6h")
    modelled = AnyOf((Pair(PEAK, 2.0, "configured"),))
    unmodelled_pair = Pair(six_hours, 1.0, "configured")
    unmodelled = {
        "rain": DurationCriteria(RAIN_CRITERION),
        "surge": DurationCriteria(AnyOf((Pair(PEAK, 2.0, "configured"), unmodelled_pair)), (unmodelled_pair,)),
    }
    observed = [_event("s", EventType.COMBINED, RAIN_HIT, {PEAK: 0.5, six_hours: 2.0})]

    for route in ("re_resolve", "any_unmodelled"):
        configuration = _read(_commensurability(unmodelled_count=route))
        result = _run(observed, surge=modelled, unmodelled=unmodelled, configuration=configuration)
        assert result.unmodelled_duration_count == 1, route


def _read_with_method(variable: str, modelled: dict[str, Any]) -> Any:
    """Read a configuration whose `variable` names the multi-duration method over one-hour and six-hour durations."""
    table = {
        "separation": "12h",
        "inactive_level": 0.0,
        "long_event": {"treatment": "none"},
        "missing_step": "inactive",
        "method": "multi_duration_return_period",
        "methods": {
            "multi_duration_return_period": {
                "durations": ["1h", "6h"],
                "return_period": 2.0,
                "threshold_sources": {"trailing_mean@1h": "fitted", "trailing_mean@6h": "fitted"},
                "candidate_floor": 0.5,
            }
        },
    }
    document = {
        "combination": {"rule": "time_step_overlap"},
        "commensurability": COMMENSURABILITY_TABLE,
        **_configuration(**{variable: table}),
    }
    routes = {**COMMENSURABILITY_ROUTES, "modelled": modelled}
    return read_configuration(
        document, rain_methods=RAIN_METHODS, surge_methods=SURGE_METHODS, combination_rules=COMBINATION_RULES, **routes
    )


@pytest.mark.parametrize("variable", ["rain", "surge"])
def test_a_criterion_over_a_duration_its_variables_fit_does_not_model_is_refused_at_the_read(variable):
    """Either variable's method is refused by variable and key when its own fit lacks a declared duration."""
    six_hours = StatisticKey("trailing_mean", "6h")
    other = "surge" if variable == "rain" else "rain"
    modelled = {variable: _EVERY_STATISTIC - {six_hours}, other: _EVERY_STATISTIC}

    with pytest.raises(ConfigurationError) as refusal:
        _read_with_method(variable, modelled)

    message = str(refusal.value)
    assert variable in message
    assert "trailing_mean@6h" in message


@pytest.mark.parametrize("variable", ["rain", "surge"])
def test_the_other_variables_fit_modelling_the_duration_does_not_admit_it(variable):
    """A key carries no variable, so a duration modelled for only the other variable is still refused."""
    six_hours = StatisticKey("trailing_mean", "6h")
    other = "surge" if variable == "rain" else "rain"
    modelled = {variable: frozenset({StatisticKey("peak")}), other: _EVERY_STATISTIC | {six_hours}}

    with pytest.raises(ConfigurationError, match=variable):
        _read_with_method(variable, modelled)


@pytest.mark.parametrize("variable", ["rain", "surge"])
def test_the_same_methods_are_read_when_both_fits_model_every_declared_duration(variable):
    """The refusal is the modelled set's: the same document is read when each variable's fit states the durations."""
    read = _read_with_method(variable, {"rain": _EVERY_STATISTIC, "surge": _EVERY_STATISTIC})

    assert getattr(read, f"{variable}_method") == "multi_duration_return_period"
