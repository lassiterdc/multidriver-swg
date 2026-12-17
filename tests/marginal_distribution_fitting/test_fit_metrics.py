"""Check the fit metrics: one scale across chains, every fitted constant counted, undefined where the density is, labelled screens.

Every check builds a synthetic fit (a frozen `scipy.stats` family, a chain and a sample) and asks one property of the
real-space metric set. Every check names the wrong implementation it is red under.
"""

from __future__ import annotations

import math
from itertools import combinations

import numpy as np
import pytest
from scipy import stats

from multidriver_swg.marginal_distribution_fitting.chain_maps import BoxCox, ChainMap, Reflect, Shift, Standardize
from multidriver_swg.marginal_distribution_fitting.fit_metrics import (
    FIT_METRIC_SET_PAIR,
    FIT_METRIC_SET_ROUTES,
    L_MOMENT_RATIOS,
    LEGACY_SCALES,
    REAL_SPACE_LIKELIHOOD,
    SCREEN_LABEL,
    SELECTION_POLICY,
    FitMetricsError,
    legacy_metrics,
    real_space_metrics,
    screens_labelled,
    select_metric_set,
)
from multidriver_swg.pairs import CURRENT, PRE_REFACTOR, registered_pairs

RNG = np.random.default_rng(20260701)
SAMPLE = RNG.normal(20.0, 3.0, size=60)


def _normal_fit(chain: tuple, sample: np.ndarray) -> ChainMap:
    """The normal family fitted by maximum likelihood to the sample as the chain transforms it."""
    transformed = ChainMap(stats.norm(), chain).to_fit_domain(sample)
    mean, std = stats.norm.fit(transformed)
    return ChainMap(stats.norm(mean, std), chain)


@pytest.mark.parametrize(
    "chain",
    [(Shift(-1.0),), (Reflect(30.0),), (Reflect(30.0), Shift(2.0))],
    ids=["shift", "reflection", "reflection_and_shift"],
)
def test_aic_is_one_value_for_a_sample_shifted_or_reflected(chain: tuple) -> None:
    """Property: a normal fitted to x, to x - 1 and to 30 - x (a shift, a reflection with a shift) has one AIC.

    Class: a location-scale change of one sample that carries no information about the fit.
    Red under: a log-likelihood taken at the transformed observation without the chain's log-derivative (a scale
    change would alter it), and a count of k that treats a shift or reflection as a fitted constant.
    """
    base = real_space_metrics(_normal_fit((), SAMPLE), SAMPLE)
    moved = real_space_metrics(_normal_fit(chain, SAMPLE), SAMPLE)
    assert moved.aic == pytest.approx(base.aic, rel=1e-12)
    assert moved.bic == pytest.approx(base.bic, rel=1e-12)
    assert moved.k == base.k


def test_a_standardized_normal_has_the_log_likelihood_of_the_plain_normal_and_two_more_constants() -> None:
    """Property: standardizing the sample changes no log-likelihood once the chain's derivative is carried, but adds two constants to k.

    Class: a scale change (the chain's derivative is not 0). Red under: omitting the log-derivative, which would
    shift the log-likelihood by n log(std); counting no standardization constant.
    """
    plain = real_space_metrics(_normal_fit((), SAMPLE), SAMPLE)
    chain = (Standardize(float(np.mean(SAMPLE)), float(np.std(SAMPLE))),)
    scaled = real_space_metrics(_normal_fit(chain, SAMPLE), SAMPLE)
    assert scaled.log_likelihood == pytest.approx(plain.log_likelihood, rel=1e-9)
    assert scaled.chain_constants == 2
    assert scaled.k == plain.k + 2
    assert scaled.aic == pytest.approx(plain.aic + 4.0, rel=1e-9)


def test_a_boxcox_candidate_is_on_the_scale_of_the_density_it_matches() -> None:
    """Property: a log Box-Cox normal has the log-likelihood of the lognormal fitted to the same sample, and counts its exponent and shift.

    Class: a transformation that changes scale non-linearly. Red under: a log-likelihood without the Box-Cox
    log-derivative (differs by the sum of -log x), and a k that leaves the exponent and the shift out.
    """
    sample = RNG.lognormal(1.0, 0.5, size=80)
    mean, std = stats.norm.fit(np.log(sample))
    boxcox = real_space_metrics(ChainMap(stats.norm(mean, std), (BoxCox(0.0, 0.0),)), sample)
    shape, _, scale = stats.lognorm.fit(sample, floc=0.0)
    lognormal = real_space_metrics(ChainMap(stats.lognorm(shape, 0.0, scale)), sample)
    assert boxcox.log_likelihood == pytest.approx(lognormal.log_likelihood, rel=1e-9)
    assert boxcox.chain_constants == 2
    assert boxcox.family_parameters == 2
    assert boxcox.k == 4
    assert boxcox.aic == pytest.approx(2 * 4 - 2 * boxcox.log_likelihood)
    assert boxcox.bic == pytest.approx(4 * math.log(sample.size) - 2 * boxcox.log_likelihood)
    assert boxcox.n == sample.size


def test_log_likelihood_is_the_sum_of_the_family_log_density_and_the_chain_log_derivative() -> None:
    """Property: the log-likelihood of a composite chain equals the sum of logpdf(y) + log|dy/dx| computed from the chain rule by hand.

    Class: a composite chain with a Box-Cox step after a standardization. Red under: a derivative read at the
    wrong step's input (the standardization's derivative is a constant, the Box-Cox one is not).
    """
    sample = RNG.gamma(4.0, 2.0, size=50) + 1.0
    mean, std = float(np.mean(sample)), float(np.std(sample))
    chain = (Standardize(mean, std), BoxCox(0.7, 5.0))
    chain_map = ChainMap(stats.norm(0.3, 1.1), chain)
    z = (sample - mean) / std
    y = ((z + 5.0) ** 0.7 - 1.0) / 0.7
    expected = float(np.sum(stats.norm(0.3, 1.1).logpdf(y) - math.log(std) + (0.7 - 1.0) * np.log(z + 5.0)))
    assert real_space_metrics(chain_map, sample).log_likelihood == pytest.approx(expected, rel=1e-12)


def test_family_parameters_default_to_shape_plus_location_and_scale_and_accept_a_stated_count() -> None:
    """Property: the family count is numargs + 2 unless the caller states one; a stated count replaces it in k.

    Red under: a default that ignores shape parameters, and a stated count that is ignored.
    """
    sample = RNG.gamma(3.0, 1.5, size=70)
    chain_map = ChainMap(stats.gamma(*stats.gamma.fit(sample)))
    default = real_space_metrics(chain_map, sample)
    stated = real_space_metrics(chain_map, sample, family_parameters=2)
    assert default.family_parameters == 3
    assert default.k == 3
    assert stated.family_parameters == 2
    assert stated.k == 2
    assert stated.aic == pytest.approx(default.aic - 2.0)


@pytest.mark.parametrize("bad", [0, -1, 1.5, True, "3"])
def test_a_family_parameter_count_that_is_not_a_positive_integer_is_refused(bad: object) -> None:
    """Property: a family_parameters value that is not a positive integer raises FitMetricsError.

    Red under: accepting a bool (an int subclass), a float or zero, any of which makes k meaningless.
    """
    with pytest.raises(FitMetricsError):
        real_space_metrics(_normal_fit((), SAMPLE), SAMPLE, family_parameters=bad)  # type: ignore[arg-type]


def test_aic_and_bic_are_undefined_with_a_reason_where_a_fixed_location_makes_the_density_vanish() -> None:
    """Property: a gamma with shape above 1 and its location at the sample minimum has density 0 there, so the log-likelihood, AIC and BIC are None and the reason names the bound.

    Red under: a finite AIC computed by clipping the log-density, and an undefined value with no stated reason.
    """
    sample = RNG.gamma(3.0, 1.0, size=40) + 2.0
    chain_map = ChainMap(stats.gamma(3.0, loc=float(sample.min()), scale=1.0))
    metrics = real_space_metrics(chain_map, sample, fixed_location=True)
    assert metrics.log_likelihood is None
    assert metrics.aic is None
    assert metrics.bic is None
    assert metrics.undefined_reason is not None
    assert "lower bound" in metrics.undefined_reason
    assert metrics.k == 3


def test_aic_and_bic_are_undefined_where_the_density_diverges_at_the_bound() -> None:
    """Property: a gamma with shape below 1 and its location at the sample minimum has infinite density there, so AIC and BIC are None.

    Red under: a log-likelihood of +inf reported as a finite or infinite AIC (an infinitely good fit).
    """
    sample = RNG.gamma(0.6, 1.0, size=40) + 2.0
    chain_map = ChainMap(stats.gamma(0.6, loc=float(sample.min()), scale=1.0))
    metrics = real_space_metrics(chain_map, sample, fixed_location=True)
    assert metrics.log_likelihood is None
    assert metrics.aic is None
    assert metrics.bic is None
    assert metrics.undefined_reason


def test_a_defined_fit_states_no_undefined_reason() -> None:
    """Property: a fit with a finite log-likelihood carries no undefined_reason and a defined AIC and BIC.

    Red under: a reason left set on every fit.
    """
    metrics = real_space_metrics(_normal_fit((), SAMPLE), SAMPLE)
    assert metrics.undefined_reason is None
    assert metrics.aic is not None
    assert metrics.bic is not None
    assert metrics.route == REAL_SPACE_LIKELIHOOD


def test_a_chain_that_does_not_map_an_observation_leaves_the_metrics_undefined() -> None:
    """Property: an observation outside a Box-Cox domain (x + shift <= 0) gives an undefined log-likelihood, AIC and BIC, and the call still returns.

    Red under: a nan log-likelihood published as a number, or a raise for a fit the screens can still describe.
    """
    sample = np.array([-3.0, 1.0, 2.0, 4.0, 5.0, 6.0])
    metrics = real_space_metrics(ChainMap(stats.norm(2.0, 1.0), (BoxCox(0.5, 0.0),)), sample)
    assert metrics.log_likelihood is None
    assert metrics.aic is None
    assert metrics.undefined_reason


@pytest.mark.parametrize(
    "sample",
    [[], [[1.0, 2.0], [3.0, 4.0]], [1.0, math.nan, 2.0], [1.0, math.inf, 2.0]],
    ids=["empty", "two_dimensional", "nan", "inf"],
)
def test_a_sample_that_is_empty_not_flat_or_not_finite_is_refused(sample: object) -> None:
    """Property: an empty, two-dimensional or non-finite sample raises FitMetricsError.

    Red under: metrics computed from a nan sample (every sum is nan, which the log-likelihood check would then mislabel as a density problem).
    """
    with pytest.raises(FitMetricsError):
        real_space_metrics(ChainMap(stats.norm()), sample)


def _reference_screens(cdf: np.ndarray) -> tuple[float, float, float]:
    """Cramer-von Mises, Anderson-Darling and Kolmogorov-Smirnov of CDF values against the uniform, by their definitions with loops."""
    values = sorted(float(v) for v in cdf)
    n = len(values)
    cvm = 1.0 / (12 * n) + sum((values[i] - (2 * (i + 1) - 1) / (2 * n)) ** 2 for i in range(n))
    anderson = (
        -n - sum((2 * (i + 1) - 1) * (math.log(values[i]) + math.log(1.0 - values[n - 1 - i])) for i in range(n)) / n
    )
    ks = max(max((i + 1) / n - values[i], values[i] - i / n) for i in range(n))
    return cvm, anderson, ks


def test_screens_equal_their_definitions_and_scipy_and_each_carries_the_label() -> None:
    """Property: the three screens equal the textbook statistics of the fitted CDF values, agree with scipy where it computes them, and every one carries SCREEN_LABEL.

    Red under: an Anderson-Darling that pairs the tails in the wrong order, a Kolmogorov-Smirnov taken one-sided, a screen
    published with no label, or a screen computed on the real-space values with the transformed family.
    """
    sample = RNG.gamma(3.0, 2.0, size=45) + 1.0
    chain = (Shift(0.0), BoxCox(0.4, 0.0))
    transformed = ChainMap(stats.norm(), chain).to_fit_domain(sample)
    mean, std = stats.norm.fit(transformed)
    chain_map = ChainMap(stats.norm(mean, std), chain)
    metrics = real_space_metrics(chain_map, sample)
    cvm, anderson, ks = _reference_screens(stats.norm(mean, std).cdf(transformed))
    assert metrics.screens["cramer_von_mises"].statistic == pytest.approx(cvm, rel=1e-12)
    assert metrics.screens["anderson_darling"].statistic == pytest.approx(anderson, rel=1e-12)
    assert metrics.screens["kolmogorov_smirnov"].statistic == pytest.approx(ks, rel=1e-12)
    scipy_cvm = stats.cramervonmises(transformed, stats.norm(mean, std).cdf).statistic
    scipy_ks = stats.kstest(transformed, stats.norm(mean, std).cdf).statistic
    assert metrics.screens["cramer_von_mises"].statistic == pytest.approx(scipy_cvm, rel=1e-9)
    assert metrics.screens["kolmogorov_smirnov"].statistic == pytest.approx(scipy_ks, rel=1e-9)
    assert set(metrics.screens) == {"cramer_von_mises", "anderson_darling", "kolmogorov_smirnov"}
    assert all(screen.label == SCREEN_LABEL for screen in metrics.screens.values())
    assert SCREEN_LABEL == "screen, uncalibrated, not comparable across parameter counts"
    assert screens_labelled(metrics) == tuple(metrics.screens)


def _reference_lmoments(values: np.ndarray) -> tuple[float, float, float, float]:
    """The first four sample L-moments from their definition as expectations of order-statistic contrasts over subsets."""
    ordered = sorted(float(v) for v in values)
    n = len(ordered)
    l1 = sum(ordered) / n
    l2 = sum(b - a for a, b in combinations(ordered, 2)) / math.comb(n, 2) / 2
    l3 = sum(c - 2 * b + a for a, b, c in combinations(ordered, 3)) / math.comb(n, 3) / 3
    l4 = sum(d - 3 * c + 3 * b - a for a, b, c, d in combinations(ordered, 4)) / math.comb(n, 4) / 4
    return l1, l2, l3, l4


def test_sample_l_moment_ratios_and_jackknife_errors_equal_their_definitions() -> None:
    """Property: the sample L-CV, L-skewness and L-kurtosis equal the subset-definition values, and each standard error is the leave-one-out jackknife of that ratio.

    Red under: biased (V-statistic) probability-weighted moments, a ratio of l2 to l2 in place of l2 to l1 for L-CV, and a jackknife
    divided by n rather than scaled by (n - 1) / n.
    """
    sample = RNG.gamma(2.5, 3.0, size=14) + 1.0
    metrics = real_space_metrics(ChainMap(stats.gamma(*stats.gamma.fit(sample))), sample)
    l1, l2, l3, l4 = _reference_lmoments(sample)
    assert metrics.l_moments.sample["l_cv"] == pytest.approx(l2 / l1, rel=1e-10)
    assert metrics.l_moments.sample["l_skewness"] == pytest.approx(l3 / l2, rel=1e-10)
    assert metrics.l_moments.sample["l_kurtosis"] == pytest.approx(l4 / l2, rel=1e-10)
    n = sample.size
    for name, ratio in zip(L_MOMENT_RATIOS, ("cv", "skew", "kurt"), strict=True):
        loo = []
        for i in range(n):
            a, b, c, d = _reference_lmoments(np.delete(sample, i))
            loo.append({"cv": b / a, "skew": c / b, "kurt": d / b}[ratio])
        loo_array = np.array(loo)
        expected = math.sqrt((n - 1) / n * np.sum((loo_array - loo_array.mean()) ** 2))
        assert metrics.l_moments.sample_standard_error[name] == pytest.approx(expected, rel=1e-9)


def test_implied_l_moment_ratios_equal_the_known_values_of_the_family() -> None:
    """Property: the implied ratios of an exponential and of a normal equal their closed forms.

    Exponential: L-CV 1/2, L-skewness 1/3, L-kurtosis 1/6. Normal(10, 2): L-CV 2 / (10 sqrt(pi)), L-skewness 0, L-kurtosis 30 atan(sqrt(2)) / pi - 9 (0.1226).
    Red under: a quadrature that weights the unit interval uniformly (the quantile function has an integrable singularity at 1 for the
    exponential) or one that uses the unshifted Legendre polynomials.
    """
    sample = RNG.exponential(2.0, size=30)
    exponential = real_space_metrics(ChainMap(stats.expon(0.0, 2.0)), sample).l_moments.implied
    assert exponential["l_cv"] == pytest.approx(0.5, abs=1e-6)
    assert exponential["l_skewness"] == pytest.approx(1.0 / 3.0, abs=1e-6)
    assert exponential["l_kurtosis"] == pytest.approx(1.0 / 6.0, abs=1e-6)
    normal = real_space_metrics(ChainMap(stats.norm(10.0, 2.0)), SAMPLE).l_moments.implied
    assert normal["l_cv"] == pytest.approx(2.0 / (10.0 * math.sqrt(math.pi)), abs=1e-6)
    assert normal["l_skewness"] == pytest.approx(0.0, abs=1e-6)
    assert normal["l_kurtosis"] == pytest.approx(30.0 * math.atan(math.sqrt(2.0)) / math.pi - 9.0, abs=1e-6)


def test_implied_l_moment_ratios_are_those_of_the_real_space_law_not_the_transformed_one() -> None:
    """Property: a log Box-Cox normal has the L-skewness of the lognormal, a positive number, where the transformed normal has 0.

    Red under: implied ratios of the family in the transformed domain, which would show a symmetric law for a skewed candidate.
    """
    sample = RNG.lognormal(1.0, 0.6, size=40)
    chain_map = ChainMap(stats.norm(1.0, 0.6), (BoxCox(0.0, 0.0),))
    implied = real_space_metrics(chain_map, sample).l_moments.implied
    assert implied["l_skewness"] > 0.1
    reference = real_space_metrics(ChainMap(stats.lognorm(0.6, 0.0, math.e)), sample).l_moments.implied
    assert implied["l_skewness"] == pytest.approx(reference["l_skewness"], abs=1e-6)


def test_l_moment_ratios_are_undefined_where_the_sample_is_too_small_for_them() -> None:
    """Property: with three observations the sample ratios are None, and with four the errors are still None.

    Red under: a fourth L-moment computed from fewer than four values (a division by zero or a spurious number), a
    jackknife from a sample that leaves fewer than four values.
    """
    chain_map = ChainMap(stats.norm(2.0, 1.0))
    three = real_space_metrics(chain_map, np.array([1.0, 2.0, 4.0])).l_moments
    assert all(three.sample[name] is None for name in L_MOMENT_RATIOS)
    assert all(three.sample_standard_error[name] is None for name in L_MOMENT_RATIOS)
    four = real_space_metrics(chain_map, np.array([1.0, 2.0, 4.0, 7.0])).l_moments
    assert all(four.sample[name] is not None for name in L_MOMENT_RATIOS)
    assert all(four.sample_standard_error[name] is None for name in L_MOMENT_RATIOS)


def test_metrics_carry_no_rank() -> None:
    """Property: FitMetrics and LMomentData expose no rank, score or p-value field a selection could read.

    Red under: a published p-value or rank (the choice among candidates is not calibrated here).
    """
    metrics = real_space_metrics(_normal_fit((), SAMPLE), SAMPLE)
    for name in ("rank", "score", "p_value", "pvalue", "best"):
        assert not hasattr(metrics, name)
        assert not hasattr(metrics.l_moments, name)


LEGACY_ROW = {"aic": 123.4, "msdi": 0.012, "madi": 0.08, "n_params": 3, "extra": "kept out"}


def test_legacy_metrics_pass_the_row_through_unchanged_each_on_a_labelled_scale() -> None:
    """Property: the legacy side publishes the row's aic, msdi, madi and n_params as returned, each with a scale label, and no other key.

    Red under: a legacy AIC recomputed on the real-space scale, an unlabelled value, and a published key the row's
    function did not return.
    """
    legacy = legacy_metrics(LEGACY_ROW)
    assert legacy.route == LEGACY_SCALES
    assert set(legacy.metrics) == {"aic", "msdi", "madi", "n_params"}
    for name in legacy.metrics:
        assert legacy.metrics[name].value == LEGACY_ROW[name]
        assert legacy.metrics[name].scale.startswith("legacy scale:")
    assert "TRANSFORMED" in legacy.metrics["aic"].scale


@pytest.mark.parametrize("missing", ["aic", "msdi", "madi", "n_params"])
def test_a_legacy_row_without_a_metric_is_refused_naming_it(missing: str) -> None:
    """Property: a legacy row lacking one of the four keys raises FitMetricsError that names the key.

    Red under: a silent default of nan or 0 for a metric the legacy function did not return.
    """
    row = {k: v for k, v in LEGACY_ROW.items() if k != missing}
    with pytest.raises(FitMetricsError, match=missing):
        legacy_metrics(row)


def test_the_route_names_two_values_with_the_selection_policy_and_refuses_any_other() -> None:
    """Property: select_metric_set returns the legacy entry and the real-space entry by name, refuses an unknown value naming the choices, and the legacy entry states its known issue.

    Red under: a default value for an unnamed selection (the policy is that a run states its choice), a legacy route with no
    known issue, and a route whose function is not the pair side it names.
    """
    assert set(FIT_METRIC_SET_ROUTES) == {LEGACY_SCALES, REAL_SPACE_LIKELIHOOD}
    legacy = select_metric_set(LEGACY_SCALES)
    current = select_metric_set(REAL_SPACE_LIKELIHOOD)
    assert legacy.function is legacy_metrics
    assert current.function is real_space_metrics
    assert legacy.decision == current.decision == "fit_metric_set"
    assert legacy.known_issues
    assert current.known_issues == ()
    with pytest.raises(FitMetricsError, match=SELECTION_POLICY) as error:
        select_metric_set("aic")
    assert LEGACY_SCALES in str(error.value)
    assert REAL_SPACE_LIKELIHOOD in str(error.value)


def test_the_fit_metric_set_pair_registers_both_sides() -> None:
    """Property: the pair marginal-distribution-fitting.fit-metric-set has the legacy function as its pre-refactor side and the real-space one as its current side.

    Red under: a swapped side registration, which would run the defective scale as the current behaviour.
    """
    sides = registered_pairs()[FIT_METRIC_SET_PAIR]
    assert sides[PRE_REFACTOR] is legacy_metrics
    assert sides[CURRENT] is real_space_metrics
