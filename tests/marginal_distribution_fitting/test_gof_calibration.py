"""Check the calibrated Cramér-von Mises p-value: the statistic, the bootstrap's validity, its failure counting and its inputs.

Every check builds a synthetic fit (a frozen `scipy.stats` family and a chain) and a refit function that fits it back,
and asks a property of the p-value a consumer reads. Every check names the wrong implementation it is red under.
"""

from __future__ import annotations

import math

import numpy as np
import pytest
from scipy import stats

from multidriver_swg.marginal_distribution_fitting.chain_maps import BoxCox, ChainMap, ChainMapsError
from multidriver_swg.marginal_distribution_fitting.gof_calibration import (
    GOF_PVALUE_ROUTES,
    LEGACY_SCREEN_ROUTE,
    PARAMETRIC_BOOTSTRAP_ROUTE,
    GofCalibrationError,
    Quantizer,
    calibrate_pvalue,
    cramer_von_mises,
    legacy_screen_pvalues,
)


def _fit_normal(values: np.ndarray) -> ChainMap:
    """The deterministic single-sample fit: a normal family fitted to the values, no chain."""
    return ChainMap(stats.norm(float(np.mean(values)), float(np.std(values, ddof=1))), ())


def _fit_boxcox_normal(values: np.ndarray) -> ChainMap:
    """A normal family fitted to the square-root-type Box-Cox transform of the values."""
    step = BoxCox(0.5, 0.0)
    transformed = step.forward(values)
    return ChainMap(stats.norm(float(np.mean(transformed)), float(np.std(transformed, ddof=1))), (step,))


def _fit_normal_or_none(values: np.ndarray) -> ChainMap | None:
    spread = float(np.std(values, ddof=1))
    return _fit_normal(values) if spread > 0.0 else None


def _calibrate(sample: np.ndarray, refit=_fit_normal, *, replicates: int = 99, seed: int = 7, **kwargs):
    return calibrate_pvalue(
        refit(sample), sample, refit, np.random.default_rng(seed), seed, replicates=replicates, **kwargs
    )


def test_statistic_equals_its_closed_form_on_known_samples() -> None:
    """Property: the statistic is 1/(12 n) at the evenly spaced midpoints and 1/12 + 1/4 at the single value 0.

    Class: a sample of midpoints, a one-value sample, and an unsorted input. Red under an implementation that omits the
    1/(12 n) term, that uses `i / n` ranks, or that does not sort its input.
    """
    n = 10
    midpoints = (2.0 * np.arange(1, n + 1) - 1.0) / (2.0 * n)
    assert cramer_von_mises(midpoints) == pytest.approx(1.0 / (12.0 * n))
    assert cramer_von_mises(midpoints[::-1]) == pytest.approx(1.0 / (12.0 * n))
    assert cramer_von_mises([0.0]) == pytest.approx(1.0 / 12.0 + 0.25)


def test_statistic_refuses_an_empty_sample_and_propagates_nan() -> None:
    """Property: an empty sample is refused and a nan among the probabilities gives nan.

    Class: the two degenerate inputs. Red under an implementation that returns a number for an empty sample or drops nan.
    """
    with pytest.raises(GofCalibrationError):
        cramer_von_mises([])
    assert math.isnan(cramer_von_mises([0.2, float("nan"), 0.7]))


def test_one_seed_returns_one_result_and_the_document_states_every_field() -> None:
    """Property: two calls with generators of one seed return equal results, whichever call came between them.

    Class: a candidate whose generator is its own. Red under an implementation that draws from a shared or global stream.
    """
    sample = stats.norm(0.0, 1.0).rvs(40, random_state=np.random.default_rng(1))
    first = _calibrate(sample, seed=11)
    _calibrate(sample, seed=12)  # another candidate runs in between
    second = _calibrate(sample, seed=11)
    assert first == second
    document = first.to_document()
    assert document["seed"] == 11
    assert document["replicates"] == 99
    assert document["observation_mode"] == "continuous"
    assert document["resolution"] is None and document["resolution_ratio"] is None
    assert set(document) == {
        "p_value",
        "statistic",
        "replicates",
        "exceedances",
        "failures",
        "standard_error",
        "seed",
        "observation_mode",
        "resolution",
        "resolution_ratio",
    }


def test_p_value_and_standard_error_follow_the_published_formulas() -> None:
    """Property: p = (1 + exceedances) / (B + 1) and the standard error is sqrt(p (1 - p) / B).

    Class: an ordinary calibration. Red under an implementation that uses exceedances / B (p can reach 0) or B + 1 in the error.
    """
    sample = stats.norm(0.0, 1.0).rvs(30, random_state=np.random.default_rng(2))
    result = _calibrate(sample, replicates=199)
    assert result.p_value == pytest.approx((1 + result.exceedances) / 200)
    assert result.standard_error == pytest.approx(math.sqrt(result.p_value * (1 - result.p_value) / 199))
    assert 0 <= result.failures <= result.exceedances <= 199


def test_true_model_samples_are_rejected_at_about_the_threshold_rate() -> None:
    """Property: under the true family, with refitting, the rejection rate at 0.10 is near 0.10 and not near 0.

    Class: 150 normal samples of 25 values. The uncalibrated p-value (parameters held fixed) is too large, so it rejects
    almost never; red under a bootstrap that does not refit each replicate.
    """
    rng = np.random.default_rng(2024)
    rejections = 0
    trials = 150
    for trial in range(trials):
        sample = rng.normal(5.0, 2.0, size=25)
        result = _calibrate(sample, replicates=99, seed=trial)
        rejections += result.p_value <= 0.10
    rate = rejections / trials
    assert 0.03 <= rate <= 0.20


def test_a_wrong_family_is_rejected() -> None:
    """Property: exponential data tested against a fitted normal gets a small p-value.

    Class: a skewed sample of 200 values. Red under a p-value that is constant or inverted.
    """
    sample = np.random.default_rng(5).exponential(1.0, size=200)
    assert _calibrate(sample, replicates=199).p_value <= 0.05


def test_replicates_lie_inside_the_chain_interval_and_the_refit_sees_each_once() -> None:
    """Property: under a Box-Cox chain every replicate handed to the refit is a value the chain can map, and B of them are drawn.

    Class: a normal family on the Box-Cox transform at exponent 0.5, whose real interval starts above 0. Red under a
    replicate drawn from the untruncated family and back-transformed (nan or negative values) or under a loop of another length.
    """
    sample = np.random.default_rng(3).gamma(4.0, 2.0, size=30)
    seen: list[np.ndarray] = []

    def refit(values: np.ndarray) -> ChainMap:
        seen.append(values.copy())
        return _fit_boxcox_normal(values)

    result = _calibrate(sample, refit, replicates=60)
    assert len(seen) == 61  # the observed fit, then B replicates
    lower = _fit_boxcox_normal(sample).real_interval.lower
    assert all(np.all(np.isfinite(values)) and np.all(values >= lower) and values.size == 30 for values in seen[1:])
    assert result.failures == 0


@pytest.mark.parametrize("failure", ["none", "chain-error", "value-error", "arithmetic-error", "nan-statistic"])
def test_a_failed_refit_counts_as_an_exceedance_and_is_not_redrawn(failure: str) -> None:
    """Property: every replicate whose refit fails is a failure and an exceedance, so p = 1 and the refit is called B times.

    Class: a refit that fails every time, by each admitted route. Red under an implementation that drops the replicate,
    redraws it, or lets the exception escape.
    """
    sample = np.random.default_rng(4).normal(size=20)
    fit = _fit_normal(sample)
    calls = 0

    def refit(values: np.ndarray) -> ChainMap | None:
        nonlocal calls
        calls += 1
        if failure == "none":
            return None
        if failure == "chain-error":
            raise ChainMapsError("no value to map")
        if failure == "value-error":
            raise ValueError("bad")
        if failure == "arithmetic-error":
            raise ZeroDivisionError("zero")
        return ChainMap(stats.norm(float("nan"), 1.0), ())

    result = calibrate_pvalue(fit, sample, refit, np.random.default_rng(0), 0, replicates=25)
    assert calls == 25
    assert result.failures == 25 and result.exceedances == 25
    assert result.p_value == 1.0
    assert result.standard_error == 0.0


def test_a_fit_function_returning_the_wrong_type_is_refused_not_counted() -> None:
    """Property: a refit that returns something that is neither a ChainMap nor None is a defect of the caller and raises.

    Class: a refit returning a dict. Red under an implementation that counts every bad return as a failed fit.
    """
    sample = np.random.default_rng(4).normal(size=20)
    with pytest.raises(GofCalibrationError, match="ChainMap"):
        calibrate_pvalue(
            _fit_normal(sample), sample, lambda values: {"fit": 1}, np.random.default_rng(0), 0, replicates=3
        )


@pytest.mark.parametrize(
    ("rounding", "expected"),
    [("nearest", [0.0, 0.5, 0.5, 1.0]), ("floor", [0.0, 0.0, 0.0, 0.5]), ("ceil", [0.0, 0.5, 0.5, 1.0])],
)
def test_the_quantizer_measures_on_its_lattice_under_each_rounding(rounding: str, expected: list[float]) -> None:
    """Property: values 0.0, 0.25, 0.3, 0.75 on a 0.5 lattice become the stated lattice points, half rounding up under nearest.

    Class: the three conventions at a half-step tie. Red under banker's rounding (0.25 -> 0.0 under nearest) or a swapped floor and ceil.
    """
    quantized = Quantizer(0.5, rounding=rounding).apply(np.array([0.0, 0.25, 0.3, 0.75]))
    assert quantized.tolist() == expected


def test_the_quantizer_honours_its_origin() -> None:
    """Property: a lattice with origin 0.1 and step 0.2 measures 0.29 as 0.3, not 0.1 or 0.5.

    Class: a non-zero origin. Red under an implementation that ignores the origin.
    """
    assert Quantizer(0.2, origin=0.1).apply(np.array([0.29]))[0] == pytest.approx(0.3)


@pytest.mark.parametrize(
    "kwargs",
    [
        {"step": 0.0},
        {"step": -1.0},
        {"step": float("inf")},
        {"step": float("nan")},
        {"step": True},
        {"step": "1"},
        {"step": 1.0, "origin": float("nan")},
        {"step": 1.0, "rounding": "banker"},
    ],
)
def test_the_quantizer_refuses_an_undeclarable_lattice(kwargs: dict) -> None:
    """Property: a step that is not a finite positive number, a non-finite origin and an unknown rounding are refused.

    Class: each undeclarable field. Red under an implementation that infers or defaults the offending field.
    """
    with pytest.raises(GofCalibrationError):
        Quantizer(**kwargs)


def test_a_declared_quantizer_puts_every_replicate_on_the_lattice_and_publishes_the_resolution() -> None:
    """Property: each replicate handed to the refit lies on the declared lattice, and mode, resolution and ratio are published.

    Class: a normal sample measured to 0.5 against a fit whose spread is about 2. Red under a bootstrap that refits
    continuous replicates (values off the lattice), or that publishes the step in place of the ratio.
    """
    sample = Quantizer(0.5).apply(np.random.default_rng(6).normal(10.0, 2.0, size=60))
    seen: list[np.ndarray] = []

    def refit(values: np.ndarray) -> ChainMap:
        seen.append(values.copy())
        return _fit_normal(values)

    result = _calibrate(sample, refit, replicates=30, quantizer=Quantizer(0.5))
    for values in seen[1:]:
        assert np.allclose(values / 0.5, np.round(values / 0.5))
    assert result.observation_mode == "quantized"
    assert result.resolution == 0.5
    assert result.resolution_ratio == pytest.approx(0.5 / float(np.std(sample, ddof=1)))


def test_a_constant_sample_has_no_resolution_ratio() -> None:
    """Property: a sample with zero spread under a declared quantizer publishes the resolution and an undefined ratio.

    Class: the unavailable-spread case. Red under a division by zero or a ratio of infinity.
    """
    sample = np.full(10, 3.0)
    fit = ChainMap(stats.norm(3.0, 1.0), ())
    result = calibrate_pvalue(
        fit, sample, _fit_normal_or_none, np.random.default_rng(0), 0, replicates=5, quantizer=Quantizer(1.0)
    )
    assert result.resolution == 1.0 and result.resolution_ratio is None


@pytest.mark.parametrize("seed", [(1, 2, 3), [4, 5], np.int64(9), 0])
def test_the_published_seed_is_the_integers_given(seed) -> None:
    """Property: an integer or a sequence of integers is published as an int or a tuple of ints, the document listing a tuple.

    Class: the accepted seed forms. Red under an implementation that publishes a numpy scalar or the sequence's own type.
    """
    sample = np.random.default_rng(1).normal(size=15)
    result = calibrate_pvalue(_fit_normal(sample), sample, _fit_normal, np.random.default_rng(0), seed, replicates=3)
    if isinstance(seed, int | np.integer):
        assert type(result.seed) is int and result.seed == int(seed)
    else:
        assert result.seed == tuple(seed)
        assert result.to_document()["seed"] == list(seed)


@pytest.mark.parametrize(
    "kwargs",
    [
        {"seed": "7"},
        {"seed": 1.5},
        {"seed": True},
        {"seed": []},
        {"seed": [1, 2.5]},
        {"replicates": 0},
        {"replicates": True},
        {"replicates": 10.0},
        {"quantizer": 0.5},
    ],
)
def test_an_input_the_bootstrap_cannot_calibrate_is_refused(kwargs: dict) -> None:
    """Property: a malformed seed, replicate count or quantizer is refused with the module's error before any replicate runs.

    Class: each malformed input. Red under an implementation that coerces a float count or a string seed.
    """
    sample = np.random.default_rng(1).normal(size=15)
    arguments = {"seed": 1, "replicates": 3} | kwargs
    with pytest.raises(GofCalibrationError):
        calibrate_pvalue(_fit_normal(sample), sample, _fit_normal, np.random.default_rng(0), **arguments)


@pytest.mark.parametrize(
    "sample", [[1.0], [[1.0, 2.0], [3.0, 4.0]], [1.0, float("nan"), 2.0], [1.0, float("inf"), 2.0]]
)
def test_a_sample_that_cannot_be_calibrated_against_is_refused(sample) -> None:
    """Property: a one-value, two-dimensional or non-finite sample is refused.

    Class: each unusable sample. Red under an implementation that lets nan reach the statistic and publishes a p-value of 1.
    """
    fit = ChainMap(stats.norm(0.0, 1.0), ())
    with pytest.raises(GofCalibrationError):
        calibrate_pvalue(fit, sample, _fit_normal, np.random.default_rng(0), 0, replicates=3)


def test_legacy_screen_reads_the_two_legacy_values_unchanged_and_labels_them() -> None:
    """Property: the pre-refactor side returns the legacy p-values untouched, labelled screen, recomputing nothing.

    Class: a legacy series with extra columns. Red under a recomputation, a swapped pair, or a missing label.
    """
    legacy = {"cvm_pval": 0.62, "ks_pval": 0.31, "other": 5}
    assert legacy_screen_pvalues(legacy) == {"cvm_pvalue": 0.62, "ks_pvalue": 0.31, "label": "screen"}


def test_the_routes_name_both_sides_with_their_functions() -> None:
    """Property: the registry offers exactly the legacy-screen and parametric-bootstrap routes, each calling its own side.

    Class: the route table a run selects from. Red under a swapped function or a third route.
    """
    assert set(GOF_PVALUE_ROUTES) == {LEGACY_SCREEN_ROUTE, PARAMETRIC_BOOTSTRAP_ROUTE}
    assert GOF_PVALUE_ROUTES[LEGACY_SCREEN_ROUTE].function is legacy_screen_pvalues
    assert GOF_PVALUE_ROUTES[PARAMETRIC_BOOTSTRAP_ROUTE].function is calibrate_pvalue
    assert {entry.name for entry in GOF_PVALUE_ROUTES.values()} == set(GOF_PVALUE_ROUTES)
