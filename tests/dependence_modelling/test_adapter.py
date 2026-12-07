"""Tests of the coordinate adapter: a map without a direction is refused, a draw keeps every row with a mask, and a
real-space exceedance is the copula inequality its map's direction implies."""

from __future__ import annotations

import numpy as np
import pytest
from scipy.stats import expon

from multidriver_swg.dependence_modelling.adapter import (
    CopulaInequality,
    MapError,
    MarginalMap,
    exceedance_inequalities,
    to_real_space,
)

UPPER_BOUND = 10.0


def _increasing(statistic="peak", interval=(0.0, 5.0)) -> MarginalMap:
    return MarginalMap(statistic, expon.ppf, expon.cdf, interval, "increasing")


def _reflected(statistic="lag", interval=(5.0, UPPER_BOUND)) -> MarginalMap:
    """A statistic whose upper bound was reflected: its units fall as its copula coordinate rises."""
    return MarginalMap(
        statistic,
        lambda u: UPPER_BOUND - expon.ppf(u),
        lambda x: expon.cdf(UPPER_BOUND - x),
        interval,
        "decreasing",
    )


@pytest.fixture
def maps():
    return {"peak": _increasing(), "lag": _reflected()}


@pytest.mark.parametrize("direction", [None, "", "up", "Increasing", 1, True])
def test_a_map_that_states_no_direction_or_an_unknown_one_is_refused_and_never_inferred(direction):
    with pytest.raises(MapError, match="direction"):
        MarginalMap("peak", expon.ppf, expon.cdf, (0.0, 5.0), direction)


@pytest.mark.parametrize("interval", [(1.0, 1.0), (2.0, 1.0), (float("nan"), 1.0)])
def test_a_map_with_an_empty_interval_is_refused(interval):
    with pytest.raises(MapError, match="interval"):
        MarginalMap("peak", expon.ppf, expon.cdf, interval, "increasing")


def test_a_draw_is_sent_through_the_inverse_map_of_each_columns_statistic(maps):
    draw = np.array([[0.2, 0.2], [0.5, 0.9]])
    out = to_real_space(draw, ("peak", "lag"), maps)
    assert out.valid.all()
    assert out.invalid_share == 0.0
    assert np.array_equal(out.values[:, 0], expon.ppf(draw[:, 0]))
    assert np.array_equal(out.values[:, 1], UPPER_BOUND - expon.ppf(draw[:, 1]))


def test_the_columns_follow_the_statistics_named_not_the_order_of_the_maps(maps):
    draw = np.array([[0.2, 0.7]])
    forward = to_real_space(draw, ("peak", "lag"), maps)
    swapped = to_real_space(draw[:, ::-1], ("lag", "peak"), {"lag": maps["lag"], "peak": maps["peak"]})
    assert np.array_equal(forward.values[:, ::-1], swapped.values)


def test_a_coordinate_outside_the_interval_is_missing_with_its_mask_false_and_no_row_is_dropped(maps):
    draw = np.array([[0.5, 0.5], [0.999, 0.5], [0.5, 0.999], [0.5, 0.5]])
    out = to_real_space(draw, ("peak", "lag"), maps)
    assert out.values.shape == draw.shape
    assert out.valid.tolist() == [[True, True], [False, True], [True, False], [True, True]]
    assert np.isnan(out.values[~out.valid]).all()
    assert not np.isnan(out.values[out.valid]).any()
    assert out.invalid_share == 0.5
    assert out.invalid_share_by_statistic == {"peak": 0.25, "lag": 0.25}


def test_the_invalid_share_counts_a_row_once_however_many_of_its_coordinates_are_invalid(maps):
    out = to_real_space(np.array([[0.999, 0.999], [0.5, 0.5]]), ("peak", "lag"), maps)
    assert out.invalid_share == 0.5
    assert out.invalid_share_by_statistic == {"peak": 0.5, "lag": 0.5}


@pytest.mark.parametrize("bad", [0.0, 1.0, -0.1, 1.5, float("nan"), float("inf")])
def test_a_copula_coordinate_outside_the_open_unit_interval_is_invalid(bad):
    out = to_real_space(np.array([[bad], [0.5]]), ("peak",), {"peak": _increasing(interval=(0.0, np.inf))})
    assert out.valid[:, 0].tolist() == [False, True]


def test_an_inverse_that_is_not_finite_is_invalid():
    broken = MarginalMap("peak", lambda u: np.where(u > 0.5, np.inf, u), expon.cdf, (0.0, np.inf), "increasing")
    out = to_real_space(np.array([[0.4], [0.6]]), ("peak",), {"peak": broken})
    assert out.valid[:, 0].tolist() == [True, False]


def test_a_draw_whose_columns_do_not_match_the_statistics_or_a_statistic_with_no_map_is_refused(maps):
    with pytest.raises(MapError, match="columns"):
        to_real_space(np.full((3, 3), 0.5), ("peak", "lag"), maps)
    with pytest.raises(MapError, match="no map"):
        to_real_space(np.full((3, 1), 0.5), ("volume",), maps)


def test_an_empty_draw_has_no_invalid_share(maps):
    out = to_real_space(np.empty((0, 2)), ("peak", "lag"), maps)
    assert out.values.shape == (0, 2) and out.invalid_share == 0.0


def test_an_increasing_statistics_exceedance_is_the_coordinate_above_the_forward_value(maps):
    (found,) = exceedance_inequalities({"peak": 1.5}, maps)
    assert found == CopulaInequality("peak", float(expon.cdf(1.5)), "above")


def test_a_reflected_statistics_exceedance_is_the_opposite_copula_inequality(maps):
    (found,) = exceedance_inequalities({"lag": 8.0}, maps)
    assert found == CopulaInequality("lag", float(expon.cdf(UPPER_BOUND - 8.0)), "below")


def test_each_inequality_selects_exactly_the_rows_whose_real_space_value_exceeds_the_threshold():
    """On one draw the copula event and the physical event agree row by row, for both orientations."""
    wide = {"peak": _increasing(interval=(0.0, np.inf)), "lag": _reflected(interval=(-np.inf, UPPER_BOUND))}
    draw = np.random.default_rng(3).uniform(size=(4000, 2))
    real = to_real_space(draw, ("peak", "lag"), wide)
    thresholds = {"peak": 1.2, "lag": 8.5}
    for column, inequality in enumerate(exceedance_inequalities(thresholds, wide)):
        physical = real.values[:, column] > thresholds[inequality.statistic]
        assert 0 < physical.sum() < len(physical)
        assert np.array_equal(inequality.holds(draw[:, column]), physical)


def test_the_two_orientations_give_opposite_inequalities_for_the_same_forward_value():
    increasing = MarginalMap("a", expon.ppf, expon.cdf, (0.0, np.inf), "increasing")
    decreasing = MarginalMap("a", expon.ppf, expon.cdf, (0.0, np.inf), "decreasing")
    (up,) = exceedance_inequalities({"a": 1.0}, {"a": increasing})
    (down,) = exceedance_inequalities({"a": 1.0}, {"a": decreasing})
    assert up.threshold == down.threshold
    assert (up.side, down.side) == ("above", "below")


def test_thresholds_are_returned_in_the_order_given(maps):
    found = exceedance_inequalities({"lag": 8.0, "peak": 1.5}, maps)
    assert [item.statistic for item in found] == ["lag", "peak"]


@pytest.mark.parametrize("forward_value", [-0.1, 1.5, float("nan"), float("inf")])
def test_a_threshold_the_forward_map_does_not_send_to_a_copula_coordinate_is_refused(forward_value):
    odd = MarginalMap("peak", expon.ppf, lambda x: np.full_like(x, forward_value), (0.0, np.inf), "increasing")
    with pytest.raises(MapError, match="threshold"):
        exceedance_inequalities({"peak": 1.0}, {"peak": odd})


def test_a_threshold_for_a_statistic_with_no_map_is_refused(maps):
    with pytest.raises(MapError, match="no map"):
        exceedance_inequalities({"volume": 1.0}, maps)
