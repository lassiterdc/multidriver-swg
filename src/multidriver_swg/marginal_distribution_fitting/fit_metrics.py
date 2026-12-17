"""The fit metrics: what is published beside one candidate fit, on one scale, with every fitted constant counted.

A candidate fit is a `ChainMap` (the transformation chain and the frozen family fitted to the transformed sample,
from `chain_maps`) and the fit sample, the real-space observations it was fitted to. The metric set is the registered
route `fit-metric-set`, whose two values name the two sides of the pair `marginal-distribution-fitting.fit-metric-set`:
`legacy-scales` is the pre-refactor side, `legacy_metrics`, and `real-space-likelihood` is the current side,
`real_space_metrics`.

The current side publishes, in `FitMetrics`:

- `log_likelihood`: the real-space log-likelihood of the observations, the sum over the sample of the fitted family's
  log-density at the transformed observation plus the logarithm of the absolute derivative of the chain's forward
  transformation there, which `ChainMap.log_abs_derivative` publishes and this module never derives. The density is
  that of the family as fitted, untruncated, which is the density the estimator maximised.
- `k`: the family's fitted parameters (`family_parameters`) plus the number of constants the chain fits to the
  sample (`chain_constants`: the Box-Cox exponent and its shift, the standardization mean and deviation). A location
  fixed at the sample minimum counts as fitted, because the sample sets it. `family_parameters` is the family's shape
  parameters plus its location and scale unless the caller states another count.
- `aic` = 2k - 2 log L and `bic` = k ln n - 2 log L, n the fit sample's size. Both are `None`, with
  `undefined_reason` stating why, when `log L` is not a finite number: the fit's density at an observation vanishes or
  diverges, which is what a location fixed at the sample minimum does when the family's density is 0 or infinite at
  its lower bound.
- `screens`: the Cramer-von Mises, Anderson-Darling and Kolmogorov-Smirnov statistics of the fitted family's CDF
  values of the transformed sample against the uniform distribution, each a `Screen` carrying `SCREEN_LABEL`. They
  are uncalibrated: they ignore the parameters fitted to the sample and are not a rank.
- `l_moments`: the sample's L-moment ratios with a leave-one-out (jackknife) standard error of each and the
  candidate's implied real-space ratios, as diagram data (`LMomentData`); no field of it ranks a candidate.

Real-space values are x, the observation, and the transformed value is y = chain(x). Because the density is
carried through the chain's log-derivative, a normal fitted to x, to x - 1 and to 30 - x (a shift, and a reflection
with a shift) gives one AIC, and a Box-Cox candidate's AIC sits on the same scale as an untransformed one.

The pre-refactor side, `legacy_metrics`, publishes the legacy fit function's metrics as that function returned them,
passed in and never recomputed, each labelled with the legacy scale it is on. The legacy AIC is the log-likelihood of the
TRANSFORMED sample, taken as the logarithm of a product of densities, with a penalty of twice the family's parameter
count and no chain term and no chain constants; that is the defect the current side removes.

`FIT_METRIC_SET_ROUTES` holds the two `RouteEntry` values of the route, keyed by value name, as the run's
dispatch reads them; both declare the selection policy `SELECTION_POLICY`.

Not established: that a metric measures the fit's adequacy. The log-likelihood, AIC and BIC compare candidates of one
statistic fitted to the same sample; the screens are not calibrated and the L-moment ratios are not a ranking.
A fit whose chain maps an observation outside its domain has an undefined log-likelihood.
"""

from __future__ import annotations

import math
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Any

import numpy as np

from multidriver_swg.marginal_distribution_fitting.chain_maps import ChainMap
from multidriver_swg.pairs import pair_side
from multidriver_swg.run_configuration.routes import RouteEntry

FIT_METRIC_SET_PAIR = "marginal-distribution-fitting.fit-metric-set"
FIT_METRIC_SET_DECISION = "fit_metric_set"
LEGACY_SCALES = "legacy-scales"
REAL_SPACE_LIKELIHOOD = "real-space-likelihood"
SELECTION_POLICY = "requires explicit selection"
SCREEN_LABEL = "screen, uncalibrated, not comparable across parameter counts"
L_MOMENT_RATIOS = ("l_cv", "l_skewness", "l_kurtosis")

_QUADRATURE_NODES = 400


class FitMetricsError(ValueError):
    """A fit or sample the metrics cannot be computed for, named in the message."""


@dataclass(frozen=True)
class Screen:
    """One uncalibrated goodness-of-fit statistic and the label it is published with."""

    statistic: float
    label: str = SCREEN_LABEL


@dataclass(frozen=True)
class LMomentData:
    """L-moment ratio diagram data: the sample's ratios, their standard errors and the candidate's implied ratios.

    Each mapping is keyed by `L_MOMENT_RATIOS` (L-CV, L-skewness, L-kurtosis); a value is `None` where it is
    undefined (a sample of fewer than four values for the fourth L-moment, a zero first L-moment for L-CV, an
    implied moment that is not a finite number). `sample_standard_error` is the leave-one-out jackknife standard
    error of the sample ratio. Nothing here is a rank.
    """

    sample: Mapping[str, float | None]
    sample_standard_error: Mapping[str, float | None]
    implied: Mapping[str, float | None]


@dataclass(frozen=True)
class FitMetrics:
    """The current side's metrics of one candidate fit, with the route value that names them."""

    route: str
    n: int
    log_likelihood: float | None
    family_parameters: int
    chain_constants: int
    k: int
    aic: float | None
    bic: float | None
    undefined_reason: str | None
    screens: Mapping[str, Screen]
    l_moments: LMomentData


@dataclass(frozen=True)
class LegacyMetric:
    """One legacy metric as the legacy fit function returned it, with the scale it is on."""

    value: Any
    scale: str


@dataclass(frozen=True)
class LegacyMetrics:
    """The pre-refactor side's metrics, each on its labelled legacy scale, with the route value that names them."""

    route: str
    metrics: Mapping[str, LegacyMetric]


_LEGACY_SCALES: dict[str, str] = {
    "aic": (
        "legacy scale: 2 * n_params - 2 * log(product of densities) of the TRANSFORMED sample, with no term for the "
        "transformation and no count of the chain's fitted constants"
    ),
    "msdi": "legacy scale: mean squared relative deviation of the fitted quantiles from the observations, real space",
    "madi": "legacy scale: mean absolute relative deviation of the fitted quantiles from the observations, real space",
    "n_params": "legacy scale: the family's parameters only, a fixed location counted",
}


def _sample(values: Any) -> np.ndarray:
    """Return `values` as a one-dimensional float array of finite numbers, refusing an empty or non-finite sample."""
    sample = np.asarray(values, dtype=float)
    if sample.ndim != 1 or sample.size == 0:
        raise FitMetricsError(f"the fit sample has shape {sample.shape}: it is a non-empty one-dimensional sample")
    if not np.all(np.isfinite(sample)):
        raise FitMetricsError("the fit sample holds a value that is not a finite number")
    return sample


def _family_parameters(chain_map: ChainMap, family_parameters: int | None) -> int:
    """The family's fitted parameter count: the one stated, else its shape parameters plus location and scale."""
    if family_parameters is not None:
        if isinstance(family_parameters, bool) or not isinstance(family_parameters, int) or family_parameters < 1:
            raise FitMetricsError(f"family_parameters is {family_parameters!r}: it is a positive integer")
        return family_parameters
    return int(chain_map.distribution.dist.numargs) + 2


def _log_likelihood(chain_map: ChainMap, sample: np.ndarray, transformed: np.ndarray) -> float | None:
    """The real-space log-likelihood, or `None` when it is not a finite number."""
    with np.errstate(all="ignore"):
        log_density = chain_map.distribution.logpdf(transformed) + chain_map.log_abs_derivative(sample)
        total = float(np.sum(log_density))
    return total if math.isfinite(total) else None


def _screens(chain_map: ChainMap, transformed: np.ndarray) -> dict[str, Screen]:
    """The three screening statistics of the fitted CDF values of the transformed sample against the uniform."""
    with np.errstate(all="ignore"):
        cdf = np.sort(np.asarray(chain_map.distribution.cdf(transformed), dtype=float))
    n = cdf.size
    if not np.all(np.isfinite(cdf)):
        return {name: Screen(math.nan) for name in ("cramer_von_mises", "anderson_darling", "kolmogorov_smirnov")}
    ranks = np.arange(1, n + 1)
    cvm = 1.0 / (12.0 * n) + float(np.sum((cdf - (2.0 * ranks - 1.0) / (2.0 * n)) ** 2))
    with np.errstate(divide="ignore"):
        tails = np.log(cdf) + np.log1p(-cdf[::-1])
    anderson = -n - float(np.sum((2.0 * ranks - 1.0) * tails)) / n
    ks = float(max(np.max(ranks / n - cdf), np.max(cdf - (ranks - 1) / n)))
    return {
        "cramer_von_mises": Screen(cvm),
        "anderson_darling": Screen(anderson),
        "kolmogorov_smirnov": Screen(ks),
    }


def _lmoments_from_sorted(sorted_values: np.ndarray) -> tuple[float, float, float, float] | None:
    """The first four sample L-moments (unbiased probability-weighted-moment estimators), `None` below four values."""
    n = sorted_values.size
    if n < 4:
        return None
    index = np.arange(1, n + 1, dtype=float)
    b0 = float(np.mean(sorted_values))
    b1 = float(np.sum((index - 1.0) / (n - 1.0) * sorted_values) / n)
    b2 = float(np.sum((index - 1.0) * (index - 2.0) / ((n - 1.0) * (n - 2.0)) * sorted_values) / n)
    b3 = float(
        np.sum((index - 1.0) * (index - 2.0) * (index - 3.0) / ((n - 1.0) * (n - 2.0) * (n - 3.0)) * sorted_values) / n
    )
    return b0, 2.0 * b1 - b0, 6.0 * b2 - 6.0 * b1 + b0, 20.0 * b3 - 30.0 * b2 + 12.0 * b1 - b0


def _ratios(moments: tuple[float, float, float, float] | None) -> dict[str, float | None]:
    """L-CV, L-skewness and L-kurtosis of four L-moments, each `None` where undefined."""
    undefined: dict[str, float | None] = dict.fromkeys(L_MOMENT_RATIOS)
    if moments is None or not all(math.isfinite(m) for m in moments):
        return undefined
    l1, l2, l3, l4 = moments
    if l2 == 0.0:
        return undefined
    return {"l_cv": l2 / l1 if l1 != 0.0 else None, "l_skewness": l3 / l2, "l_kurtosis": l4 / l2}


def _sample_ratios(sample: np.ndarray) -> tuple[dict[str, float | None], dict[str, float | None]]:
    """The sample's L-moment ratios and the jackknife standard error of each."""
    ordered = np.sort(sample)
    ratios = _ratios(_lmoments_from_sorted(ordered))
    errors: dict[str, float | None] = dict.fromkeys(L_MOMENT_RATIOS)
    if sample.size < 5:
        return ratios, errors
    leave_one_out = [_ratios(_lmoments_from_sorted(np.delete(ordered, i))) for i in range(ordered.size)]
    n = ordered.size
    for name in L_MOMENT_RATIOS:
        values = [entry[name] for entry in leave_one_out]
        if any(v is None for v in values):
            continue
        array = np.asarray(values, dtype=float)
        errors[name] = float(math.sqrt((n - 1.0) / n * np.sum((array - array.mean()) ** 2)))
    return ratios, errors


def _implied_ratios(chain_map: ChainMap) -> dict[str, float | None]:
    """The L-moment ratios of the candidate's real-space law, by quadrature of its quantile function.

    The law is the one `ChainMap.inverse` maps through, the family truncated to the chain's interval, and
    lambda_r = integral over (0, 1) of Q(u) P*_{r-1}(u) du with the shifted Legendre polynomials P*.
    """
    nodes, weights = np.polynomial.legendre.leggauss(_QUADRATURE_NODES)
    s = (nodes + 1.0) / 2.0
    u = (1.0 - np.cos(math.pi * s)) / 2.0
    w = weights / 2.0 * (math.pi / 2.0) * np.sin(math.pi * s)
    with np.errstate(all="ignore"):
        quantiles = chain_map.inverse(u)
    if not np.all(np.isfinite(quantiles)):
        return dict.fromkeys(L_MOMENT_RATIOS)
    legendre = (
        np.ones_like(u),
        2.0 * u - 1.0,
        6.0 * u**2 - 6.0 * u + 1.0,
        20.0 * u**3 - 30.0 * u**2 + 12.0 * u - 1.0,
    )
    moments = tuple(float(np.sum(w * quantiles * p)) for p in legendre)
    return _ratios(moments)  # type: ignore[arg-type]


def _lmoment_data(chain_map: ChainMap, sample: np.ndarray) -> LMomentData:
    """The L-moment ratio diagram data of one candidate fit and its sample."""
    ratios, errors = _sample_ratios(sample)
    return LMomentData(sample=ratios, sample_standard_error=errors, implied=_implied_ratios(chain_map))


@pair_side(pair="marginal-distribution-fitting.fit-metric-set", side="current")
def real_space_metrics(
    chain_map: ChainMap, sample: Any, fixed_location: bool = False, family_parameters: int | None = None
) -> FitMetrics:
    """Return the real-space metrics of the candidate `chain_map` fitted to the real-space observations `sample`.

    `fixed_location` states that the family's location was fixed at the sample minimum; it is counted as fitted in
    `k` and, where it makes the density vanish or diverge at an observation, leaves AIC and BIC undefined with the
    reason stated. `family_parameters` overrides the default count (shape parameters plus location and scale).
    Raises `FitMetricsError` for a sample that is empty, not one-dimensional or not finite.
    """
    observations = _sample(sample)
    transformed = chain_map.to_fit_domain(observations)
    parameters = _family_parameters(chain_map, family_parameters)
    constants = len(chain_map.fitted_constants())
    k = parameters + constants
    n = int(observations.size)
    log_likelihood = _log_likelihood(chain_map, observations, transformed)
    aic = bic = None
    reason = None
    if log_likelihood is None:
        reason = (
            "the density of the fit vanishes or diverges at its lower bound, where the location fixed at the sample "
            "minimum puts an observation"
            if fixed_location
            else "the real-space log-likelihood is not a finite number: the fit's density vanishes or diverges at "
            "an observation, or the chain does not map one"
        )
    else:
        aic = 2.0 * k - 2.0 * log_likelihood
        bic = k * math.log(n) - 2.0 * log_likelihood
    return FitMetrics(
        route=REAL_SPACE_LIKELIHOOD,
        n=n,
        log_likelihood=log_likelihood,
        family_parameters=parameters,
        chain_constants=constants,
        k=k,
        aic=aic,
        bic=bic,
        undefined_reason=reason,
        screens=_screens(chain_map, transformed),
        l_moments=_lmoment_data(chain_map, observations),
    )


@pair_side(pair="marginal-distribution-fitting.fit-metric-set", side="pre_refactor")
def legacy_metrics(legacy_fit: Mapping[str, Any]) -> LegacyMetrics:
    """Return the legacy metrics of `legacy_fit`, the row the legacy fit function returned, each on its labelled scale.

    The values are those of the row (`aic`, `msdi`, `madi`, `n_params`), passed through unchanged and never recomputed;
    a key the row does not hold is refused naming it.
    """
    metrics: dict[str, LegacyMetric] = {}
    for name, scale in _LEGACY_SCALES.items():
        if name not in legacy_fit:
            raise FitMetricsError(f"the legacy fit row has no {name!r}: it carries {', '.join(_LEGACY_SCALES)}")
        metrics[name] = LegacyMetric(legacy_fit[name], scale)
    return LegacyMetrics(route=LEGACY_SCALES, metrics=metrics)


FIT_METRIC_SET_ROUTES: Mapping[str, RouteEntry] = {
    LEGACY_SCALES: RouteEntry(
        FIT_METRIC_SET_DECISION,
        LEGACY_SCALES,
        legacy_metrics,
        (
            "The legacy AIC is on the scale of the transformed sample and counts only the family's parameters, so "
            "candidates with different transformation chains do not compare.",
        ),
    ),
    REAL_SPACE_LIKELIHOOD: RouteEntry(FIT_METRIC_SET_DECISION, REAL_SPACE_LIKELIHOOD, real_space_metrics),
}


def select_metric_set(value: str) -> RouteEntry:
    """Return the route entry named by `value`, refusing a value that is not `legacy-scales` or `real-space-likelihood`."""
    if value not in FIT_METRIC_SET_ROUTES:
        raise FitMetricsError(
            f"fit_metric_set is {value!r}: it is one of {', '.join(FIT_METRIC_SET_ROUTES)}; the route "
            f"{FIT_METRIC_SET_PAIR!r} has the selection policy {SELECTION_POLICY!r}"
        )
    return FIT_METRIC_SET_ROUTES[value]


def screens_labelled(metrics: FitMetrics) -> Sequence[str]:
    """Return the names of the screens of `metrics`, every one of which carries `SCREEN_LABEL`."""
    return tuple(name for name, screen in metrics.screens.items() if screen.label == SCREEN_LABEL)
