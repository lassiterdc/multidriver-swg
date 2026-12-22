"""Tests of the placement of attempted points on a fitted level set: the placed law (T-3) and the forward check (T-4).

THE PLACED LAW is checked against laws derived without the placement code. On the independence copula the thin-band law
along `uv = c` has the closed-form chart density `1/u`, so the share of mass below `u0` is `ln(u0/c)/ln(1/c)`; the
density-times-arc-length law is integrated by `scipy.integrate.quad`; and a fitted asymmetric (Gumbel) copula is compared
with unconditional draws of the same vine kept in bands of two widths around the level, with both sample sizes and the
acceptance counts held. The mass share is judged by a two-sided 99% exact binomial band, which must contain the true
share and exclude the share of the law it could be mistaken for.

THE FORWARD CHECK. Every attempted vector is evaluated through the one forward function of
`event_frequency_assessment.multivariate`, with the poisson annual conversion, and its return period must equal the
configured one within the evaluator's error bound plus the solver tolerance; the counted query of
`dependence_modelling.query` agrees within three of its standard errors. A level that is not regular is refused as
`placement_refused`, and a subset no evaluator admits is refused before any evaluation.
"""

from __future__ import annotations

import ast
import math
from pathlib import Path

import numpy as np
import pytest
from scipy import integrate, stats

from multidriver_swg.dependence_modelling import query, regular_exceedance, sampling
from multidriver_swg.dependence_modelling.regular_exceedance import AND, OR, Evaluator, RegularExceedanceError
from multidriver_swg.event_frequency_assessment import conversions, multivariate
from multidriver_swg.monte_carlo_design_storms import placement, routes
from multidriver_swg.monte_carlo_design_storms.placement import (
    PLACEMENT_REFUSED,
    PlacementRefusedError,
    forward_check,
    solve_level_set,
)
from tests.monte_carlo_design_storms import (
    NTR,
    RAIN,
    RATE,
    VOLUME,
    artifact,
    design_triple,
    gumbel,
    independent_pair,
    pair_vine,
)

SUBSET = (RAIN, NTR)
CONFIDENCE = 0.99


def _place(name, level, count, seed):
    law = routes.PLACEMENT_LAWS.get(name)
    rng = np.random.default_rng(seed)
    return [law.place(level, rng) for _ in range(count)]


def _share_band(hits, count):
    """The two-sided 99% exact binomial band of a share of `hits` in `count`."""
    return stats.binomtest(hits, count).proportion_ci(confidence_level=CONFIDENCE, method="exact")


def _share_below(points, threshold):
    return sum(point.u[0] < threshold for point in points)


def test_thin_band_places_the_independence_or_level_set_uv_0_10_with_the_exact_share_below_u_0_55():
    """T-3: 20,000 points put a share at u < 0.55 whose 99% band contains 0.7404 and excludes 0.6863."""
    level = solve_level_set(independent_pair(), SUBSET, OR, 0.9)
    points = _place(routes.CONDITIONAL_THIN_BAND, level, 20_000, seed=3)
    band = _share_band(_share_below(points, 0.55), len(points))
    assert band.low <= math.log(5.5) / math.log(10.0) <= band.high
    assert band.low <= 0.7404 <= band.high
    assert not band.low <= 0.6863 <= band.high


def test_thin_band_at_uv_0_75_and_on_an_and_level_set_matches_the_closed_form_shares():
    """T-3: at uv = 0.75 the share at u < 0.875 is 0.5358, and the AND level set mirrors the OR one."""
    level = solve_level_set(independent_pair(), SUBSET, OR, 0.25)
    points = _place(routes.CONDITIONAL_THIN_BAND, level, 10_000, seed=5)
    band = _share_band(_share_below(points, 0.875), len(points))
    assert band.low <= 0.5358 <= band.high
    # (1 - u)(1 - v) = 0.1: the share at u < 0.45 is the OR share at a > 0.55, that is 1 - 0.7404.
    level = solve_level_set(independent_pair(), SUBSET, AND, 0.1)
    points = _place(routes.CONDITIONAL_THIN_BAND, level, 10_000, seed=6)
    band = _share_band(_share_below(points, 0.45), len(points))
    assert band.low <= 1.0 - math.log(5.5) / math.log(10.0) <= band.high


@pytest.mark.parametrize(("kind", "p_star"), [(OR, 0.55), (AND, 0.25)])
def test_thin_band_on_an_asymmetric_copula_agrees_with_unconditional_draws_kept_in_two_bands(kind, p_star):
    """T-3: a Gumbel level set, placed, against the same vine's unconditional draws with g within a band of the level."""
    fitted = artifact(SUBSET, pair_vine(gumbel(3.0)))
    draws = sampling.sample(fitted, 1_500_000, np.random.default_rng(11))
    cdf = gumbel(3.0).cdf(draws)
    g = 1.0 - cdf if kind == OR else 1.0 - draws.sum(axis=1) + cdf
    level = solve_level_set(fitted, SUBSET, kind, p_star)
    points = _place(routes.CONDITIONAL_THIN_BAND, level, 12_000, seed=12)
    placed = np.array([point.u[0] for point in points]) < 0.5
    for width in (0.01, 0.005):
        kept = np.abs(g - p_star) < width
        accepted = int(kept.sum())
        assert accepted > 7_000, "the band must resolve the share: too few unconditional draws were accepted"
        reference = float((draws[kept, 0] < 0.5).mean())
        share = float(placed.mean())
        spread = math.sqrt(reference * (1 - reference) / accepted + share * (1 - share) / len(points))
        assert abs(share - reference) < 4.0 * spread, (width, accepted, share, reference)


def test_density_arc_length_places_by_the_density_times_arc_length_law_computed_by_quadrature():
    """The arc-length law's own weight along uv = 0.1, integrated by quad, gives its share below u = 0.55."""
    c = 0.1

    def weight(u):
        return math.sqrt(1.0 + (c / u**2) ** 2)

    expected = integrate.quad(weight, c, 0.55)[0] / integrate.quad(weight, c, 1.0)[0]
    level = solve_level_set(independent_pair(), SUBSET, OR, 0.9)
    arc = _place(routes.DENSITY_ARC_LENGTH, level, 10_000, seed=7)
    band = _share_band(_share_below(arc, 0.55), len(arc))
    assert band.low <= expected <= band.high
    thin = _place(routes.CONDITIONAL_THIN_BAND, level, 10_000, seed=7)
    assert (
        not _share_band(_share_below(thin, 0.55), len(thin)).low
        <= expected
        <= _share_band(_share_below(thin, 0.55), len(thin)).high
    )


@pytest.mark.parametrize("name", [routes.CONDITIONAL_THIN_BAND, routes.DENSITY_ARC_LENGTH])
def test_every_attempted_vector_returns_the_target_through_the_one_forward_function(name):
    """T-4: the period of each placed vector is T within the error bound plus the solver tolerance, recorded as a residual."""
    fitted = artifact(SUBSET, pair_vine(gumbel(3.0)))
    period = 50.0
    p_star = conversions.inverse(conversions.POISSON_ANNUAL, period, RATE)
    level = solve_level_set(fitted, SUBSET, OR, p_star)
    bound = regular_exceedance.select(fitted, SUBSET).error_bound + level.tolerance
    allowed = max(
        abs(conversions.forward(conversions.POISSON_ANNUAL, p_star + sign * bound, RATE) - period)
        for sign in (-1.0, 1.0)
    )
    for point in _place(name, level, 300, seed=21):
        assert abs(point.residual) <= level.tolerance
        checked = forward_check(level, point, conversions.POISSON_ANNUAL, RATE)
        assert abs(checked.period - period) <= allowed
        assert abs(checked.probability - p_star) <= bound
        assert point.residual == pytest.approx(checked.probability - p_star, abs=1e-12)


def test_the_counted_query_agrees_with_the_target_within_three_standard_errors():
    """T-4: the counted joint exceedance of a placed vector is `p*` within three of its standard errors."""
    fitted = artifact(SUBSET, pair_vine(gumbel(3.0)))
    p_star = 0.2
    for kind, name in ((OR, "joint_or"), (AND, "joint_and")):
        level = solve_level_set(fitted, SUBSET, kind, p_star)
        for point in _place(routes.CONDITIONAL_THIN_BAND, level, 3, seed=31):
            result = query.exceedance(
                fitted, dict(zip(SUBSET, point.u, strict=True)), 100_000, 8, np.random.default_rng(32)
            )
            estimate = getattr(result, name)
            assert abs(estimate.mean - p_star) <= 3.0 * estimate.standard_error


def test_the_solver_evaluates_only_through_the_forward_function_and_never_falls_back_to_the_counted_query(monkeypatch):
    """Every evaluation of the solve and of each placement goes through `joint_exceedance_probability`; none counts."""
    calls = []
    original = multivariate.joint_exceedance_probability

    def spy(*args, **kwargs):
        calls.append(kwargs.get("evaluator"))
        return original(*args, **kwargs)

    monkeypatch.setattr(multivariate, "joint_exceedance_probability", spy)
    level = solve_level_set(independent_pair(), SUBSET, OR, 0.9, nodes=65)
    _place(routes.CONDITIONAL_THIN_BAND, level, 5, seed=1)
    assert len(calls) == level.evaluations > 0
    imports = {
        node.module
        for node in ast.walk(ast.parse(Path(placement.__file__).read_text(encoding="utf-8")))
        if isinstance(node, ast.ImportFrom) and node.module
    }
    assert "multidriver_swg.dependence_modelling.query" not in imports


def test_placement_is_reproducible_from_its_generator_and_every_point_lies_on_the_level_set():
    """The same stream places the same points, and each point's residual is within the tolerance."""
    level = solve_level_set(independent_pair(), SUBSET, OR, 0.9, nodes=129)
    first = _place(routes.CONDITIONAL_THIN_BAND, level, 20, seed=9)
    again = _place(routes.CONDITIONAL_THIN_BAND, level, 20, seed=9)
    assert [point.u for point in first] == [point.u for point in again]
    for point in first:
        assert point.u[0] * point.u[1] == pytest.approx(0.1, abs=level.tolerance * 2)
        assert 0.0 < point.u[0] < 1.0 and 0.0 < point.u[1] < 1.0
    assert level.cumulative(routes.CONDITIONAL_THIN_BAND, placement.thin_band_weight(level))[-1] == pytest.approx(1.0)


def test_a_subset_no_evaluator_admits_is_refused_before_any_evaluation():
    """T-4: a pair that is no first-tree edge, and a three-statistic subset, are refused by name with nothing evaluated."""
    triple = design_triple()
    with pytest.raises(RegularExceedanceError, match="no registered evaluator admits"):
        solve_level_set(triple, (RAIN, VOLUME), OR, 0.5)
    with pytest.raises(RegularExceedanceError, match="pair of statistics"):
        solve_level_set(triple, (RAIN, NTR, VOLUME), OR, 0.5)
    assert solve_level_set(triple, SUBSET, OR, 0.5, nodes=33).subset == SUBSET


def _register(name, evaluate):
    evaluator = Evaluator(name=name, admits=lambda artifact, subset: True, error_bound=0.0, evaluate=evaluate)
    regular_exceedance.register(evaluator)
    return name


@pytest.mark.parametrize(
    ("label", "evaluate", "match"),
    [
        ("flat", lambda a, s, k, u: (1.0 - u[0] * u[1], np.zeros(2)), "flat or singular"),
        ("empty", lambda a, s, k, u: (0.5, np.array([-1.0, -1.0])), "not bracketed"),
        ("nonfinite", lambda a, s, k, u: (math.nan, np.array([-1.0, -1.0])), "not bracketed|not finite"),
    ],
)
def test_a_level_that_is_not_regular_is_refused_as_placement_refused(label, evaluate, match):
    """A flat gradient, an empty level set and a value that is not finite are each refused, never snapped."""
    name = _register(f"irregular_{label}", evaluate)
    try:
        with pytest.raises(PlacementRefusedError, match=match) as refused:
            solve_level_set(independent_pair(), SUBSET, OR, 0.9, evaluator=name, nodes=33)
        assert refused.value.reason == PLACEMENT_REFUSED
    finally:
        regular_exceedance.unregister(name)


@pytest.mark.parametrize("p_star", [0.0, 1.0, -0.1, 1.5, math.nan])
def test_a_per_event_probability_outside_the_open_unit_interval_is_refused(p_star):
    """No endpoint stands in for a probability outside (0, 1)."""
    with pytest.raises(PlacementRefusedError, match="strictly inside"):
        solve_level_set(independent_pair(), SUBSET, OR, p_star)
