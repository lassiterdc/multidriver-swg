"""Check the chain maps: the interval, `m_out`, the two maps, the legacy inverse and the two refusals.

Every check builds a synthetic fit (a frozen `scipy.stats` family and a chain) and asks the property the target
outcome T-2 and theme T-6 of the chain-maps plan state. Every check names the wrong implementation it is red under.
"""

from __future__ import annotations

import math

import numpy as np
import pytest
from scipy import stats

from multidriver_swg.dispatch import SideSelection
from multidriver_swg.marginal_distribution_fitting.chain_maps import (
    COPULA_INPUT_PAIR,
    TRUNCATED_INVERSE_PAIR,
    BoxCox,
    ChainMap,
    ChainMapsError,
    Reflect,
    Shift,
    Standardize,
    legacy_inverse,
    refuse_rank_on_pre_refactor_side,
    require_m_out_within,
    truncated_inverse,
)
from multidriver_swg.pairs import PRE_REFACTOR

PROBABILITIES = np.array([0.0, 1e-6, 0.01, 0.2, 0.5, 0.8, 0.99, 0.999, 1.0])

CHAINS = {
    "empty": (),
    "shift": (Shift(2.5),),
    "standardize": (Standardize(3.0, 2.0),),
    "boxcox_above": (BoxCox(0.5, 0.0),),
    "boxcox_zero": (BoxCox(0.0, 0.0),),
    "boxcox_below": (BoxCox(-0.5, 0.0),),
    "reflect_shift": (Reflect(10.0), Shift(0.5)),
    "composite": (Reflect(80.0), Shift(1.5), Standardize(20.0, 12.0), BoxCox(0.3, 0.2)),
}
FAMILIES = {
    "norm": stats.norm(0.0, 1.5),
    "gamma": stats.gamma(2.0, loc=-0.5, scale=1.2),
}


def _fit(chain_name: str, family_name: str = "norm") -> ChainMap:
    return ChainMap(FAMILIES[family_name], CHAINS[chain_name])


@pytest.mark.parametrize("family_name", sorted(FAMILIES))
@pytest.mark.parametrize("chain_name", sorted(CHAINS))
def test_inverse_then_forward_returns_the_probability_under_every_chain_step(chain_name: str, family_name: str) -> None:
    """Property: forward(inverse(p)) equals p to 1e-9 for every probability in [0, 1], under each chain step and a composite.

    Class: each step of the chain on its own and the four-step chain, on a family with support on the whole line and one
    with a lower bound.
    Why it is required: the maps are the one pair the whole system draws and scores through; one that does not round-trip
    silently moves every simulated value.
    What kills it: inverting on the untruncated family, reading a decreasing chain's probability from the wrong tail, or
    a clip that moves the end probabilities.
    Second correct implementation: truncating by rejection sampling on a fine grid; the same round trip to the grid's tolerance.
    """
    fit = _fit(chain_name, family_name)

    values = fit.inverse(PROBABILITIES)

    assert not np.any(np.isnan(values))
    assert np.allclose(fit.forward(values), PROBABILITIES, atol=1e-9, rtol=0.0)


@pytest.mark.parametrize("chain_name", sorted(CHAINS))
def test_forward_is_increasing_in_the_value_for_every_chain(chain_name: str) -> None:
    """Property: the inverse is increasing in the probability, so forward is increasing in the real value, a reflected chain included.

    Class: every chain, including the two holding a reflection, which reverses the order of the transformed values.
    Why it is required: a reflected margin whose probability ran against the order of its value would reverse that
    margin's dependence sign against the rank route.
    What kills it: reading a reflected chain's probability as the transformed value's own.
    Second correct implementation: reflecting the probability in the forward map and not in the inverse; the same order.
    """
    fit = _fit(chain_name)

    values = fit.inverse(np.linspace(0.0, 1.0, 41))

    assert np.all(np.diff(values) > 0.0)


@pytest.mark.parametrize(
    ("chain", "lower", "upper"),
    [
        ((), -math.inf, math.inf),
        ((Shift(2.5),), -math.inf, math.inf),
        ((Standardize(3.0, 2.0),), -math.inf, math.inf),
        ((Reflect(10.0),), 0.0, math.inf),
        ((Reflect(10.0), Shift(0.5)), 0.5, math.inf),
        ((BoxCox(0.5, 0.0),), -2.0, math.inf),
        ((BoxCox(0.0, 0.0),), -math.inf, math.inf),
        ((BoxCox(-0.5, 0.0),), -math.inf, 2.0),
        ((Shift(1.0), BoxCox(2.0, 0.0)), -0.5, math.inf),
    ],
)
def test_the_interval_is_the_one_the_chain_steps_state(chain, lower: float, upper: float) -> None:
    """Property: the published interval is the lower bound s after a reflection and shift s, the half-line above -1/lambda for lambda above 0, below -1/lambda for lambda below 0, unbounded at lambda 0, and unbounded for a shift or a standardization.

    Class: each step of the design's step list and a composite.
    Why it is required: `m_out` and the truncation are read from this interval; a wrong end changes both.
    What kills it: a Box-Cox interval that ignores the sign of lambda, or a reflection whose interval keeps its pre-reflection end.
    Second correct implementation: deriving the interval by mapping the real line's two ends through the chain; the same ends.
    """
    fit = ChainMap(stats.norm(0.0, 1.5), chain)

    assert (fit.interval.lower, fit.interval.upper) == pytest.approx((lower, upper))


@pytest.mark.parametrize("chain_name", sorted(CHAINS))
def test_m_out_is_the_family_mass_outside_the_interval(chain_name: str) -> None:
    """Property: the published `m_out` equals the family's CDF below the interval plus its survival above it.

    Class: every chain, on a family that puts mass outside the interval for the bounded ones.
    Why it is required: the acceptance rule refuses a fit on this number.
    What kills it: counting the truncated family's mass, or counting only one tail.
    Second correct implementation: `1 - (cdf(upper) - cdf(lower))` to rounding error.
    """
    fit = _fit(chain_name)
    low, high = fit.interval.lower, fit.interval.upper

    expected = fit.distribution.cdf(low) + fit.distribution.sf(high)

    assert fit.m_out == pytest.approx(float(expected), abs=1e-12)
    if chain_name in {"empty", "shift", "standardize", "boxcox_zero"}:
        assert fit.m_out == 0.0
    if chain_name in {"reflect_shift", "boxcox_above", "boxcox_below"}:
        assert fit.m_out > 0.0


def test_a_probability_in_m_out_maps_to_a_value_inside_the_interval() -> None:
    """Property: every probability, those the untruncated family would place outside the interval included, maps inside the real interval.

    Class: a Box-Cox chain whose family puts a visible mass below the domain, probabilities chosen below and above `m_out`.
    Why it is required: this is what the truncation is for; the legacy inverse returned an undefined value there.
    What kills it: the legacy inverse, or a clip that returns the interval's end for a probability inside `m_out` only.
    Second correct implementation: renormalising the probability onto the family's mass inside the interval; the same values.
    """
    fit = ChainMap(stats.norm(0.0, 1.5), (BoxCox(0.5, 0.0),))
    probabilities = np.array([1e-9, fit.m_out / 2.0, fit.m_out, fit.m_out * 2.0, 0.5, 1.0 - 1e-9])

    values = fit.inverse(probabilities)

    assert fit.m_out > 0.05
    assert np.all(np.isfinite(values))
    assert np.all(values >= fit.real_interval.lower)
    assert np.all(values <= fit.real_interval.upper)
    assert np.array_equal(fit.in_m_out(probabilities), probabilities < fit.m_out)


def test_the_legacy_inverse_returns_undefined_for_a_boxcox_probability_outside_the_domain() -> None:
    """Property: on the pre-refactor side a Box-Cox probability whose quantile lies outside the domain returns nan, and the truncated side does not.

    Class: lambda above 0 and lambda below 0, each on a probability whose untruncated quantile is outside the power's range.
    Why it is required: the pre-refactor side must reproduce the legacy value, nan included, for the pair to be a divergence.
    What kills it: a legacy side that truncates, clips or raises.
    Second correct implementation: calling the legacy `inverse_boxcox` on the quantile; the same nan.
    """
    family = stats.norm(0.0, 1.5)
    above = (BoxCox(0.4, 0.0),)
    below = (BoxCox(-0.4, 0.0),)

    low_probability = np.array([0.01])
    high_probability = np.array([0.99])

    assert np.isnan(legacy_inverse(family, above, low_probability)).all()
    assert np.isnan(legacy_inverse(family, below, high_probability)).all()
    assert np.isfinite(truncated_inverse(family, above, low_probability)).all()
    assert np.isfinite(truncated_inverse(family, below, high_probability)).all()


def test_the_legacy_inverse_matches_the_legacy_arithmetic_and_leaves_a_reflection_decreasing() -> None:
    """Property: the legacy inverse is the quantile back-transformed step by step, and under a reflection it decreases in the real value as the probability rises.

    Class: the legacy `inverse_boxcox`, unshift, unstandardize and flip arithmetic on a four-step chain.
    Why it is required: the pre-refactor side is the legacy reproduction; any drift is a change the pair does not record.
    What kills it: applying the steps in forward order, or flipping the reflection's sign.
    Second correct implementation: a hand-written loop over the same four formulas; the same values.
    """
    family = stats.norm(0.0, 1.0)
    chain = (Reflect(80.0), Shift(1.5), Standardize(20.0, 12.0), BoxCox(0.3, 0.2))
    probabilities = np.array([0.6, 0.7, 0.9])

    values = legacy_inverse(family, chain, probabilities)

    y = family.ppf(probabilities)
    y = np.power(y * 0.3 + 1.0, 1.0 / 0.3) - 0.2
    y = y * 12.0 + 20.0
    y = y - 1.5
    expected = y * -1 + 80.0
    assert np.allclose(values, expected)
    assert np.all(np.diff(values) < 0.0)


def test_the_two_sides_agree_where_no_probability_leaves_the_interval() -> None:
    """Property: with no mass outside the interval, and no reflection, the truncated and legacy inverses return the same values.

    Class: a shift and standardization chain on a normal family.
    Why it is required: the pair's divergence is confined to `m_out` and to reflection; elsewhere a difference is a bug.
    What kills it: a truncated inverse that renormalises when `m_out` is 0.
    Second correct implementation: the legacy inverse itself on a chain without a bound.
    """
    family = stats.norm(0.0, 1.5)
    chain = (Shift(2.5), Standardize(3.0, 2.0))
    probabilities = np.linspace(0.01, 0.99, 25)

    assert np.allclose(truncated_inverse(family, chain, probabilities), legacy_inverse(family, chain, probabilities))


def test_the_published_log_derivative_is_the_chain_rule_value_at_each_observation() -> None:
    """Property: the log-absolute-derivative equals the finite-difference derivative of the forward transformation, at each observation of a composite chain.

    Class: the four-step chain at observations inside its domain, and nan outside it.
    Why it is required: the real-space likelihood adds this term and no consumer derives it.
    What kills it: reading each step's derivative at the original value and not at the value entering it, or omitting a step.
    Second correct implementation: differentiating `to_fit_domain` numerically; the same values to the difference's error.
    """
    fit = _fit("composite")
    observations = np.array([20.0, 35.0, 50.0, 60.0])
    step = 1e-6

    numeric = np.log(
        np.abs((fit.to_fit_domain(observations + step) - fit.to_fit_domain(observations - step)) / (2 * step))
    )

    assert np.allclose(fit.log_abs_derivative(observations), numeric, atol=1e-4)
    assert np.isnan(fit.log_abs_derivative(np.array([200.0]))).all()


def test_fitted_constants_list_the_constants_the_chain_fits_and_none_it_chooses() -> None:
    """Property: the constants are the Box-Cox exponent and shift and the standardization mean and deviation, in step order, and a shift or reflection lists none.

    Class: the composite chain, a reflection with a shift, and the empty chain.
    Why it is required: the parameter count k of a candidate fit adds these to the family's own.
    What kills it: listing a reflection's bound or a shift's amount, or omitting a Box-Cox shift.
    Second correct implementation: returning a dict of the same names and values; the same content.
    """
    assert _fit("composite").fitted_constants() == (
        ("mean", 20.0),
        ("std", 12.0),
        ("boxcox_exponent", 0.3),
        ("boxcox_shift", 0.2),
    )
    assert _fit("reflect_shift").fitted_constants() == ()
    assert _fit("empty").fitted_constants() == ()


def test_the_inverse_refuses_a_probability_outside_zero_one() -> None:
    """Property: a probability below 0 or above 1 raises `ChainMapsError`; nan stays nan.

    Class: the two sides of [0, 1] and nan.
    Why it is required: a quantile of a probability that is not one has no meaning, and a clip would hide the upstream bug.
    What kills it: clipping the probability, or returning nan for it.
    Second correct implementation: validating in the caller; the same refusal at the caller.
    """
    fit = _fit("shift")

    with pytest.raises(ChainMapsError):
        fit.inverse(np.array([-0.01]))
    with pytest.raises(ChainMapsError):
        fit.inverse(np.array([1.01]))
    assert np.isnan(fit.inverse(np.array([np.nan]))).all()


def test_a_fit_with_no_mass_inside_the_interval_is_refused() -> None:
    """Property: a family wholly outside the chain's interval raises `ChainMapsError`.

    Class: a uniform family placed below a Box-Cox domain.
    Why it is required: a map on a family with no mass inside cannot be normalised and would return nan everywhere.
    What kills it: dividing by a mass of 0 without refusing.
    Second correct implementation: refusing at the first call of a map and not at construction; the same refusal.
    """
    with pytest.raises(ChainMapsError):
        ChainMap(stats.uniform(-10.0, 5.0), (BoxCox(1.0, 0.0),))


def test_require_m_out_within_refuses_only_a_fit_above_the_bound_and_names_it() -> None:
    """Property: a fit whose `m_out` exceeds the bound is refused with the fit, its `m_out` and the bound named; one at or below it is not.

    Class: below, equal to and above the bound.
    Why it is required: the acceptance rule applies this refusal to every selected fit.
    What kills it: a strict comparison the wrong way round, or a message that omits the identifier.
    Second correct implementation: raising from the acceptance rule itself; the same refusal text.
    """
    require_m_out_within("lag__gamma", 0.01, 0.05)
    require_m_out_within("lag__gamma", 0.05, 0.05)

    with pytest.raises(ChainMapsError, match=r"lag__gamma.*0\.2.*0\.05"):
        require_m_out_within("lag__gamma", 0.2, 0.05)


def test_the_rank_refusal_binds_the_pre_refactor_side_of_the_copula_input_pair_only() -> None:
    """Property: `rank` with the copula-input pair on its pre-refactor side is refused naming `rank`; any other combination is not.

    Class: the combinations of side and route value, a selection that names no route value, and the truncated-inverse pair alone on its pre-refactor side.
    Why it is required: the pre-refactor side offers only the legacy table; refusing on the side alone would stop the legacy replay.
    What kills it: refusing on side alone, on route alone, or on the truncated-inverse pair's side.
    Second correct implementation: comparing the route against the pair's offered set; the same results.
    """
    pre_refactor = SideSelection(default_side=PRE_REFACTOR)
    current = SideSelection()
    copula_pair_only = SideSelection(per_pair={COPULA_INPUT_PAIR: PRE_REFACTOR})
    inverse_pair_only = SideSelection(per_pair={TRUNCATED_INVERSE_PAIR: PRE_REFACTOR})

    with pytest.raises(ChainMapsError, match="'rank'"):
        refuse_rank_on_pre_refactor_side(pre_refactor, "rank")
    with pytest.raises(ChainMapsError, match="'rank'"):
        refuse_rank_on_pre_refactor_side(copula_pair_only, "rank")
    refuse_rank_on_pre_refactor_side(pre_refactor, "fitted-marginal")
    refuse_rank_on_pre_refactor_side(pre_refactor, None)
    refuse_rank_on_pre_refactor_side(current, "rank")
    refuse_rank_on_pre_refactor_side(inverse_pair_only, "rank")
