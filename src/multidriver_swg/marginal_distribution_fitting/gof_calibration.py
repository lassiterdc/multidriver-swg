"""The calibrated Cramér-von Mises p-value: a seeded parametric bootstrap that refits the whole chain and the family.

The Cramér-von Mises statistic of a fitted CDF against a sample is too small when the parameters were fitted to the
same sample, so its tabulated p-value is too large. The legacy fit function takes that p-value from `scipy.stats`
with the fitted parameters held fixed (`__ref_ams_functions.py:151-153`, `:201-204`). This module is the other side of
the pair `marginal-distribution-fitting.gof-pvalue-calibration`: it calibrates the p-value by simulation, so that the
refit the user's own fit goes through is part of the null distribution.

`calibrate_pvalue` takes one candidate fit (a `ChainMap`), the real-space sample it was fitted to, the deterministic
single-sample fit function that produced it, and a generator. Each of the B replicates draws n values from the
candidate's TRUNCATED family through `ChainMap.inverse`, in real-space units, so every draw lies inside the chain's
real interval. Where the statistic has a declared measurement `Quantizer` the replicate's values are quantized to it
before the refit, and where none is declared the replicate stays continuous. The replicate is then refitted through the
fit function, which refits the chain's constants and the family, and the same statistic is computed on the replicate
against its own refitted truncated CDF. The p-value is `(1 + count) / (B + 1)`, `count` being the replicates whose
statistic is at least the observed one, with a replicate whose refit fails counted as an exceedance. No replicate is
discarded or redrawn. Replicates are drawn in a fixed order from the one generator, so a candidate whose generator is
its own returns the same p-value whichever other candidates ran.

Beside each p the result states B, the failure count, the Monte Carlo standard error `sqrt(p (1 - p) / B)`, the seed,
the observation mode (`quantized` or `continuous`), the declared resolution and the resolution ratio r, the quantizer
step over the observed sample's standard deviation, both undefined (`None`) where the quantizer or the spread is
unavailable.

The pre-refactor side, `legacy_screen_pvalues`, reads the two p-values the legacy fit function already computed and
labels them `screen`; it recomputes nothing. The route values a run names are the keys of `GOF_PVALUE_ROUTES`, and the
routes declare the selection policy `SELECTION_POLICY`: a run names its value and there is no default.

Not established: that the candidate fits the sample, that the declared quantizer is the statistic's true observation
process, or that the generator is independent of the generators of other candidates; the caller builds the generator.
"""

from __future__ import annotations

import math
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from typing import Any

import numpy as np

from multidriver_swg.marginal_distribution_fitting.chain_maps import ChainMap, ChainMapsError
from multidriver_swg.pairs import pair_side
from multidriver_swg.run_configuration.routes import RouteEntry

GOF_PVALUE_PAIR = "marginal-distribution-fitting.gof-pvalue-calibration"
LEGACY_SCREEN_ROUTE = "legacy-screen"
PARAMETRIC_BOOTSTRAP_ROUTE = "parametric-bootstrap"
GOF_PVALUE_DECISION = "the calibrated goodness-of-fit p-value of marginal-distribution-fitting"
SELECTION_POLICY = "requires explicit selection"
DEFAULT_BOOTSTRAP_REPLICATES = 1999
SCREEN_LABEL = "screen"
QUANTIZED_MODE = "quantized"
CONTINUOUS_MODE = "continuous"
ROUNDING_CONVENTIONS = ("nearest", "floor", "ceil")

# What a replicate's refit may raise and be counted as a failed refit, an exceedance.
_REFIT_FAILURES = (ChainMapsError, ValueError, ArithmeticError, RuntimeError)


class GofCalibrationError(ValueError):
    """An input this module cannot calibrate, named in the message."""


@dataclass(frozen=True)
class Quantizer:
    """A statistic's declared measurement quantizer: the step in real-space units, the lattice origin and the rounding convention.

    A value `x` is measured as `origin + step * k`, `k` being `x`'s position on the lattice rounded to the nearest
    integer (`nearest`, half up), down (`floor`) or up (`ceil`). The step is the declaration and is never inferred from
    observed gaps.
    """

    step: float
    origin: float = 0.0
    rounding: str = "nearest"

    def __post_init__(self) -> None:
        """Refuse a step that is not a finite positive number, an origin that is not finite and an unknown rounding convention."""
        if isinstance(self.step, bool) or not isinstance(self.step, int | float | np.integer | np.floating):
            raise GofCalibrationError(f"the quantizer step is {self.step!r}: it is a finite number above 0")
        if not (math.isfinite(self.step) and self.step > 0.0):
            raise GofCalibrationError(f"the quantizer step is {self.step!r}: it is a finite number above 0")
        if isinstance(self.origin, bool) or not isinstance(self.origin, int | float | np.integer | np.floating):
            raise GofCalibrationError(f"the quantizer origin is {self.origin!r}: it is a finite number")
        if not math.isfinite(self.origin):
            raise GofCalibrationError(f"the quantizer origin is {self.origin!r}: it is a finite number")
        if self.rounding not in ROUNDING_CONVENTIONS:
            raise GofCalibrationError(
                f"the quantizer rounding is {self.rounding!r}: it is one of {', '.join(ROUNDING_CONVENTIONS)}"
            )

    def apply(self, values: np.ndarray) -> np.ndarray:
        """Return `values` as the quantizer measures them, a boundary-free map that clamps nothing to the latent support."""
        position = (np.asarray(values, dtype=float) - self.origin) / self.step
        if self.rounding == "nearest":
            position = np.floor(position + 0.5)
        elif self.rounding == "floor":
            position = np.floor(position)
        else:
            position = np.ceil(position)
        return self.origin + self.step * position


@dataclass(frozen=True)
class Calibration:
    """One calibrated p-value with everything the candidate fit record publishes beside it.

    `p_value` is `(1 + exceedances) / (replicates + 1)`; `failures` of the exceedances are replicates whose refit
    failed. `standard_error` is the Monte Carlo standard error of `p_value`. `observation_mode` is `quantized` where a
    quantizer was declared and `continuous` where none was; `resolution` is the declared step (`None` where none was
    declared) and `resolution_ratio` is `r`, `None` where either part is unavailable.
    """

    p_value: float
    statistic: float
    replicates: int
    exceedances: int
    failures: int
    standard_error: float
    seed: int | tuple[int, ...]
    observation_mode: str
    resolution: float | None
    resolution_ratio: float | None

    def to_document(self) -> dict[str, object]:
        """Return the fields the candidate fit record carries beside the p-value."""
        return {
            "p_value": self.p_value,
            "statistic": self.statistic,
            "replicates": self.replicates,
            "exceedances": self.exceedances,
            "failures": self.failures,
            "standard_error": self.standard_error,
            "seed": list(self.seed) if isinstance(self.seed, tuple) else self.seed,
            "observation_mode": self.observation_mode,
            "resolution": self.resolution,
            "resolution_ratio": self.resolution_ratio,
        }


def cramer_von_mises(probabilities: Any) -> float:
    """Return the Cramér-von Mises statistic `1/(12 n) + sum((2 i - 1)/(2 n) - u_(i))^2` of probability-transformed values against the uniform.

    `probabilities` are the fitted CDF values of a sample. A `nan` among them gives `nan`.
    """
    ordered = np.sort(np.asarray(probabilities, dtype=float))
    n = ordered.size
    if n == 0:
        raise GofCalibrationError("the Cramér-von Mises statistic is undefined on an empty sample")
    ranks = (2.0 * np.arange(1, n + 1) - 1.0) / (2.0 * n)
    return float(1.0 / (12.0 * n) + np.sum((ranks - ordered) ** 2))


def _sample(values: Any) -> np.ndarray:
    """Return `values` as a one-dimensional float array of at least two finite numbers, refusing anything else."""
    sample = np.asarray(values, dtype=float)
    if sample.ndim != 1 or sample.size < 2:
        raise GofCalibrationError(
            f"the fit sample has shape {sample.shape}: it is one-dimensional with at least 2 values"
        )
    if not np.all(np.isfinite(sample)):
        raise GofCalibrationError("the fit sample holds a value that is not a finite number")
    return sample


def _seed(seed: Any) -> int | tuple[int, ...]:
    """Return `seed` as the integer or tuple of integers the record publishes, refusing anything else."""
    parts = tuple(seed) if isinstance(seed, Sequence) and not isinstance(seed, str) else (seed,)
    if not parts or any(isinstance(part, bool) or not isinstance(part, int | np.integer) for part in parts):
        raise GofCalibrationError(f"the seed is {seed!r}: it is an integer or a non-empty sequence of integers")
    ints = tuple(int(part) for part in parts)
    return ints if isinstance(seed, Sequence) and not isinstance(seed, str) else ints[0]


def _refit_statistic(refit: Callable[[np.ndarray], ChainMap | None], values: np.ndarray) -> float | None:
    """Refit `values` and return the statistic against the refitted truncated CDF, or `None` for a failed refit."""
    try:
        fitted = refit(values)
    except _REFIT_FAILURES:
        return None
    if fitted is None:
        return None
    if not isinstance(fitted, ChainMap):
        raise GofCalibrationError(
            f"the fit function returned {fitted!r}: it returns a ChainMap, or None for a failed fit"
        )
    try:
        statistic = cramer_von_mises(fitted.forward(values))
    except _REFIT_FAILURES:
        return None
    return statistic if math.isfinite(statistic) else None


@pair_side(pair="marginal-distribution-fitting.gof-pvalue-calibration", side="current")
def calibrate_pvalue(
    fit: ChainMap,
    sample: Any,
    refit: Callable[[np.ndarray], ChainMap | None],
    rng: np.random.Generator,
    seed: int | Sequence[int],
    replicates: int = DEFAULT_BOOTSTRAP_REPLICATES,
    quantizer: Quantizer | None = None,
) -> Calibration:
    """Return the calibrated Cramér-von Mises p-value of `fit` against `sample` by a seeded full-chain parametric bootstrap.

    `fit` is the candidate and `sample` the real-space values it was fitted to; `refit` is the deterministic
    single-sample fit function (one real-space sample in, the fitted `ChainMap` out, `None` for a fit it refuses);
    `rng` draws the replicates in order and `seed` is what the record publishes for it; `replicates` is B;
    `quantizer` is the statistic's declared measurement quantizer, `None` where none is declared.

    A replicate whose refit returns `None`, raises a fit failure, or gives a statistic that is not a number is counted
    as an exceedance and in `failures`.
    """
    observed_sample = _sample(sample)
    if isinstance(replicates, bool) or not isinstance(replicates, int | np.integer) or replicates < 1:
        raise GofCalibrationError(f"the replicate count is {replicates!r}: it is an integer of at least 1")
    if quantizer is not None and not isinstance(quantizer, Quantizer):
        raise GofCalibrationError(f"the quantizer is {quantizer!r}: it is a Quantizer, or None where none is declared")
    published_seed = _seed(seed)
    observed = cramer_von_mises(fit.forward(observed_sample))
    if not math.isfinite(observed):
        raise GofCalibrationError("the observed statistic is not a number: the fit does not map the sample")
    n = observed_sample.size
    exceedances = 0
    failures = 0
    for _ in range(int(replicates)):
        replicate = fit.inverse(rng.random(n))
        if quantizer is not None:
            replicate = quantizer.apply(replicate)
        statistic = _refit_statistic(refit, replicate)
        if statistic is None:
            failures += 1
            exceedances += 1
        elif statistic >= observed:
            exceedances += 1
    p_value = (1 + exceedances) / (int(replicates) + 1)
    spread = float(np.std(observed_sample, ddof=1))
    resolution = None if quantizer is None else float(quantizer.step)
    ratio = resolution / spread if resolution is not None and spread > 0.0 else None
    return Calibration(
        p_value=p_value,
        statistic=observed,
        replicates=int(replicates),
        exceedances=exceedances,
        failures=failures,
        standard_error=math.sqrt(p_value * (1.0 - p_value) / int(replicates)),
        seed=published_seed,
        observation_mode=CONTINUOUS_MODE if quantizer is None else QUANTIZED_MODE,
        resolution=resolution,
        resolution_ratio=ratio,
    )


@pair_side(pair="marginal-distribution-fitting.gof-pvalue-calibration", side="pre_refactor")
def legacy_screen_pvalues(legacy_fit: Mapping[str, Any]) -> dict[str, object]:
    """Return the legacy Cramér-von Mises and Kolmogorov-Smirnov p-values of a legacy fit result, labelled `screen`.

    `legacy_fit` is the series the legacy fit function returns (`cvm_pval` and `ks_pval`); the values are taken as
    given and never recomputed, so the Cramér-von Mises value keeps the legacy defect of ignoring the fitted
    parameters.
    """
    return {
        "cvm_pvalue": float(legacy_fit["cvm_pval"]),
        "ks_pvalue": float(legacy_fit["ks_pval"]),
        "label": SCREEN_LABEL,
    }


GOF_PVALUE_ROUTES: Mapping[str, RouteEntry] = {
    LEGACY_SCREEN_ROUTE: RouteEntry(GOF_PVALUE_DECISION, LEGACY_SCREEN_ROUTE, legacy_screen_pvalues),
    PARAMETRIC_BOOTSTRAP_ROUTE: RouteEntry(GOF_PVALUE_DECISION, PARAMETRIC_BOOTSTRAP_ROUTE, calibrate_pvalue),
}
