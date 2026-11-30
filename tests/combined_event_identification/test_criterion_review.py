"""Checks of the criterion module against the contract it is written to, beyond the module's own tests.

The first test states a contract the module does not meet: the multi-duration parameter object admits one threshold
source, the fitted one, and every other word is refused. The remaining tests pin behaviour the contract states that a
reader could otherwise break unnoticed: the order and the completeness of what `evaluate` returns, the boundary at which
`check_floor` refuses, the figures `RateRecord.over` derives, and the registry's two refusals.
"""

from __future__ import annotations

import pandas as pd
import pytest

from multidriver_swg.combined_event_identification import (
    AllOf,
    AnyOf,
    ConfigurationError,
    DuplicateMethodRegistration,
    LevelMap,
    MethodRegistry,
    Pair,
    RateRecord,
    ReturnPeriodParameters,
    StatisticKey,
    UnknownMethodError,
    check_floor,
    evaluate,
    keep,
    register_method,
)

HOUR = pd.Timedelta(hours=1)
ONE_HOUR = StatisticKey("trailing_mean", "1h")
SIX_HOURS = StatisticKey("trailing_mean", "6h")
DAY = StatisticKey("trailing_mean", "24h")
PEAK = StatisticKey("peak")


def _parameters(source: str) -> ReturnPeriodParameters:
    """Parameters over one and twenty-four hours, both statistics naming `source` as where their threshold comes from."""
    return ReturnPeriodParameters(
        durations=[HOUR, 24 * HOUR],
        return_period=10,
        threshold_sources={ONE_HOUR: source, DAY: source},
        candidate_floor=1.0,
    )


def test_the_fitted_source_is_the_one_a_multi_duration_parameter_object_admits() -> None:
    """The one admitted threshold source is the fitted one, so a parameter object naming the configured word is refused."""
    assert _parameters("fitted").threshold_source_for(DAY) == "fitted"
    with pytest.raises(ConfigurationError, match="configured"):
        _parameters("configured")


def test_a_nested_branch_that_cannot_be_read_is_returned_whether_or_not_the_node_selects() -> None:
    """A pair a vector states no value for is returned beside a selecting node as it is beside a refusing one."""
    reaches = Pair(ONE_HOUR, 1.0, "fitted")
    unread = Pair(DAY, 1.0, "fitted")
    nested = AnyOf((AllOf((reaches, unread)), reaches))
    verdict = evaluate(nested, {ONE_HOUR: 5.0, DAY: None})
    assert verdict.selected is True
    assert verdict.unevaluated == (unread,)
    refused = evaluate(AllOf((reaches, unread)), {ONE_HOUR: 5.0})
    assert refused.selected is False
    assert refused.unevaluated == (unread,)


def test_a_value_at_its_threshold_is_reached_and_a_nan_is_evaluated_and_not_reached() -> None:
    """Reaching a threshold includes equality, and a NaN is a value that fails the comparison and is not unevaluated."""
    pair = Pair(ONE_HOUR, 2.0, "fitted")
    assert evaluate(pair, {ONE_HOUR: 2.0}).selected is True
    nan = evaluate(pair, {ONE_HOUR: float("nan")})
    assert nan.selected is False
    assert nan.unevaluated == ()


def test_keep_returns_the_events_it_was_given_in_the_order_it_was_given() -> None:
    """The filter keeps the selecting events in the caller's order, not in the order the vectors are stored."""
    pair = Pair(ONE_HOUR, 1.0, "fitted")
    vectors = {"a": {ONE_HOUR: 5.0}, "b": {ONE_HOUR: 0.0}, "c": {ONE_HOUR: 9.0}, "d": {ONE_HOUR: None}}
    assert keep(["c", "d", "b", "a"], vectors, pair) == ("c", "a")


def test_a_rain_level_is_refused_at_the_floor_and_passes_above_it_in_the_floors_own_quantity() -> None:
    """A level whose depth over its duration equals the floor is refused, and one above it passes."""
    with pytest.raises(ConfigurationError, match=r"trailing_mean@24h"):
        check_floor({DAY: 0.75}, variable="rain", floor=18.0)
    check_floor({DAY: 0.76}, variable="rain", floor=18.0)
    with pytest.raises(ConfigurationError, match="peak"):
        check_floor({PEAK: 5.0}, variable="rain", floor=5.0)
    with pytest.raises(ConfigurationError, match=r"trailing_mean@24h"):
        check_floor({DAY: 3.0}, variable="surge", floor=3.0)
    check_floor({DAY: 3.01}, variable="surge", floor=3.0)


def test_a_rate_record_counts_each_statistics_additions_against_the_one_step_statistic_alone() -> None:
    """The additions of a statistic are the events it selects that the peak does not, and the peak adds none."""
    first = LevelMap({PEAK: 1.0, ONE_HOUR: 2.0, SIX_HOURS: 3.0}, "fits-1")
    second = LevelMap({PEAK: 1.0, ONE_HOUR: 2.5, SIX_HOURS: 3.5}, "fits-2")
    record = RateRecord.over(
        years=4,
        candidate_count=40,
        level_maps=[first, second],
        kept_counts=[8, 12],
        kept_by_statistic={
            PEAK: {"e1", "e2"},
            ONE_HOUR: {"e1", "e3"},
            SIX_HOURS: {"e1", "e2", "e3", "e4"},
        },
        peak=PEAK,
    )
    assert record.additions[PEAK] == 0
    assert record.additions[ONE_HOUR] == 1
    assert record.additions[SIX_HOURS] == 2
    assert record.realized_rate == 2.0
    assert record.band == (2.0, 3.0)
    assert record.candidate_events_per_year == 10.0
    assert record.fits_identity == "fits-1"


def test_a_registry_refuses_a_name_it_does_not_hold_and_keeps_the_first_of_two_registrations() -> None:
    """A lookup of an unregistered name names the names held, and the second registration of one name changes nothing."""
    registry = MethodRegistry()

    @register_method(registry, name="first", parameters=dict, statistics=lambda parameters: ())
    def first() -> int:
        return 1

    with pytest.raises(DuplicateMethodRegistration, match="first"):
        register_method(registry, name="first", parameters=dict, statistics=lambda parameters: ())(lambda: 2)
    assert registry.method("first").function is first
    with pytest.raises(UnknownMethodError, match="'first'"):
        registry.method("second")
