"""Two checks of a fitted joint model against the table it was fitted to: the Cramér-von Mises test and the per-margin screen.

Both run to a result. Neither stops partway, and neither reads a stored answer: every random quantity is drawn from the
generator the caller passes, one integer per vine-library call, through the seed helper of this package, and every
library call that draws names one thread.

THE CRAMÉR-VON MISES TEST asks whether the joint distribution function of the fitted vine lies where the empirical
joint distribution function of the table does. The empirical function at a row is the number of rows no larger than it
in every column, over the row count plus one, the convention of the legacy unit, so a table of n rows never reaches 1.
The statistic is the sum over rows of the squared gap between the empirical and the vine's distribution function, and
the vine's function is evaluated with 10 000 integration points. The null distribution is a parametric bootstrap: each
replicate draws as many vectors as the table has rows from the fitted vine, turns each column into rank
pseudo-observations, refits a vine to them under the same fit setting, and computes the statistic of the replicate
against its own refit. The test is one-sided, because only a fit that lies further from the table than the model's own
draws do is evidence against it: the p-value is (1 + the number of replicate statistics at least the observed one) over
(B + 1), and its Monte Carlo standard error is the square root of p(1 - p) over B.

A P-VALUE IS PUBLISHED ONLY WHEN IT IS WHOLLY CALIBRATED. If any of the B replicates fails to refit, or gives a statistic
that is not finite, the result is `failed-calibration`: it carries how many replicates failed and the first reason, and
no p-value, no standard error and no verdict, because a p-value over fewer replicates than were asked for is a
different number than the one that was asked for.

A COPULA INPUT BUILT FROM FITTED MARGINALS NEEDS THE MARGINAL FIT. A replicate of a table built from fitted marginals
sends the vine's draws through each accepted marginal's inverse, refits each marginal to those values with the
marginal-fitting system's single-sample fit function, and builds the replicate's table from the refits as the observed
table was built, clipped or not. A caller that gives no accepted marginals has each such replicate refused, and the
result is `failed-calibration`; nothing substitutes ranks for it, because ranks are a different table.

THE PER-MARGIN SCREEN asks, for each statistic, whether the vine's margin looks like the observed margin. It draws
`n_samples` tables from the vine, resamples the observed column with replacement to the table's size for each, and runs
the battery of two-sample tests the selected route declares, which this package imports and does not define. A
rejection is counted only on a row whose status is `tested`, and the share of the tested draws at which a test rejects
is the observed rejection rate of that test; at zero tested draws the result publishes its attempted count and the
reason with no rate and no p-value. That rate is a statistic and not a verdict, so it is compared with its own null
distribution: the same process repeated `n_null` times with a fresh draw from the vine in the observed column's place
gives `n_null` rejection rates, and the screen's p-value is the share of them at least the observed rate, (1 + count)
over (n_null + 1). Under rank pseudo-observations every margin is uniform by construction, so the screen is
`not applicable` and says why.
"""

from __future__ import annotations

import math
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from typing import Any

import numpy as np

from multidriver_swg.dependence_modelling.artifact import JointModelArtifact
from multidriver_swg.dependence_modelling.fit import refit
from multidriver_swg.dependence_modelling.fit_input import ROUTES
from multidriver_swg.dependence_modelling.sampling import sample
from multidriver_swg.dependence_modelling.seed import vine_seeds
from multidriver_swg.event_frequency_assessment.empirical import empirical_cdf
from multidriver_swg.generator_validation.routes import DEFAULT_ROUTES, ValidationRoutes
from multidriver_swg.generator_validation.shared_tests import FAIL_TO_REJECT, REJECT, TESTED, two_sample_tests
from multidriver_swg.marginal_distribution_fitting.acceptance import rebuild_chain_map
from multidriver_swg.marginal_distribution_fitting.candidate_fitting import ChainSpec, refit_function
from multidriver_swg.marginal_distribution_fitting.chain_maps import ChainMap
from multidriver_swg.marginal_distribution_fitting.copula_input import CLIP_LEVEL_PER_N
from multidriver_swg.marginal_distribution_fitting.vocabulary import (
    STEP_BOXCOX,
    STEP_REFLECT,
    STEP_SHIFT,
    STEP_STANDARDIZE,
)
from multidriver_swg.run_configuration import FitSetting

# Every call of the vine library that draws runs on one thread, as the draws and the fit of this package do.
DRAW_THREADS = 1

# The integration points of the vine's distribution function, in the observed statistic and in every replicate's.
CDF_POINTS = 10_000

# The replicates of a screen of every candidate setting, and of a setting a selection names or a procedure compares.
CANDIDATE_REPLICATES = 99
SELECTED_REPLICATES = 499

RANK_ROUTE = "rank"
FITTED_MARGINAL_ROUTE = "fitted-marginal"

CALIBRATED = "calibrated"
FAILED_CALIBRATION = "failed-calibration"
SCREENED = "screened"
NOT_APPLICABLE = "not applicable"

SINGLE_SAMPLE_FIT_NAME = "the single-sample fit function of the marginal-fitting system's candidate-fitting component"


class CvmError(ValueError):
    """A test that cannot be run on what it was given, with the reason in its message."""


@dataclass(frozen=True)
class FittedMarginals:
    """What a replicate of a table built from fitted marginals needs: each statistic's accepted map and refit.

    `fits` maps each statistic to its accepted `ChainMap` and the refit of its family and chain, and `clipped` says
    whether the observed table's cells were clipped to `[0.5/n, 1 - 0.5/n]`.
    """

    fits: Mapping[str, tuple[ChainMap, Callable[[np.ndarray], ChainMap | None]]]
    clipped: bool


def fitted_marginals(accepted: Mapping[str, Mapping[str, Any]], clipped: bool) -> FittedMarginals:
    """The replicate marginals of one class from its entries of `accepted_marginals.json`."""
    fits = {}
    for statistic, entry in accepted.items():
        try:
            chain, bound = entry["chain"], entry.get("bound")
            spec = ChainSpec(
                upper_bound=bound if STEP_REFLECT in chain else None,
                shift=-bound if STEP_SHIFT in chain else 0.0,
                standardize=STEP_STANDARDIZE in chain,
                boxcox=STEP_BOXCOX in chain,
            )
            fits[statistic] = (rebuild_chain_map(entry), refit_function(entry["family"], spec))
        except KeyError as error:
            raise CvmError(f"the accepted marginal of {statistic!r} states no {error}") from error
    return FittedMarginals(fits, clipped)


@dataclass(frozen=True)
class CvmResult:
    """The result of the Cramér-von Mises test of one fitted model.

    - `statistic` — the observed statistic.
    - `replicates` — B, the number of replicates asked for.
    - `n_failed`, `first_failure` — how many replicates failed and the first failure's reason (`None` when none did).
    - `p_value`, `standard_error`, `verdict` — set only when no replicate failed; `verdict` is `reject` when the
      p-value is below the level and `fail to reject` otherwise.
    - `status` — `calibrated` or `failed-calibration`.
    """

    statistic: float
    replicates: int
    n_failed: int
    first_failure: str | None
    p_value: float | None
    standard_error: float | None
    verdict: str | None

    @property
    def status(self) -> str:
        return FAILED_CALIBRATION if self.n_failed else CALIBRATED


@dataclass
class _RejectionTally:
    """How one statistic's test fared over the draws of one screen: counts attempted, tested and rejected, and first reason."""

    attempted: int = 0
    tested: int = 0
    rejected: int = 0
    reason: str | None = None

    @property
    def rate(self) -> float | None:
        """The rejection count over the tested count, or `None` when no draw was tested."""
        return None if self.tested == 0 else self.rejected / self.tested


@dataclass(frozen=True)
class MarginTestResult:
    """One two-sample test on one statistic's margin: counts, the observed rejection rate, its null rates and its p-value.

    `observed_rejection_rate` counts rejections over the `tested` draws only and is `None` at zero tested draws, where
    `reason` names why the draws were not tested. Each null rate is likewise `None` where that null draw tested none.
    """

    statistic: str
    test: str
    attempted: int
    tested: int
    observed_rejection_rate: float | None
    null_rejection_rates: tuple[float | None, ...]
    p_value: float | None
    reason: str | None = None


@dataclass(frozen=True)
class MarginScreen:
    """The per-margin screen of one model: `screened` with a result per statistic and test, or `not applicable` with its reason."""

    status: str
    reason: str | None
    results: tuple[MarginTestResult, ...]


def empirical_joint_cdf(table: np.ndarray) -> np.ndarray:
    """The empirical joint distribution function at each row of `table`: rows no larger in every column, over rows plus one."""
    data = np.asarray(table, dtype=float)
    below = (data[None, :, :] <= data[:, None, :]).all(axis=2)
    return below.sum(axis=1) / (data.shape[0] + 1)


def cvm_statistic(empirical: np.ndarray, fitted: np.ndarray) -> float:
    """The sum of squared gaps between the empirical and the fitted distribution function."""
    return float(np.sum((np.asarray(empirical, dtype=float) - np.asarray(fitted, dtype=float)) ** 2))


def _check_inputs(artifact: JointModelArtifact, table: object, route: str, generator: object) -> np.ndarray:
    if not isinstance(generator, np.random.Generator):
        raise TypeError(
            f"a test takes the numpy.random.Generator the calling rule constructed, and was given "
            f"{type(generator).__name__}"
        )
    if route not in ROUTES:
        raise CvmError(f"the copula input route is {route!r}; it is one of {', '.join(repr(name) for name in ROUTES)}")
    data = np.asarray(table)
    if data.ndim != 2 or data.shape[1] != len(artifact.statistics) or data.dtype.kind not in "fiu":
        raise CvmError(
            f"the table has shape {data.shape}, and the model of class {artifact.event_class!r} is over the "
            f"{len(artifact.statistics)} statistics {list(artifact.statistics)}"
        )
    if data.shape[0] < 2:
        raise CvmError(f"the table has {data.shape[0]} rows, and a test of a fit needs at least 2")
    if not np.all(np.isfinite(data)):
        raise CvmError("the table holds a value that is not a finite number")
    return np.ascontiguousarray(data, dtype=float)


def _vine_cdf(vine, table: np.ndarray, generator: np.random.Generator) -> np.ndarray:
    """The vine's distribution function at the rows of `table`: one library call, one seed from the generator."""
    return np.asarray(vine.cdf(table, N=CDF_POINTS, seeds=vine_seeds(generator), num_threads=DRAW_THREADS))


def _setting_of(artifact: JointModelArtifact) -> FitSetting:
    recorded = artifact.fit_setting
    return FitSetting(
        selection_criterion=recorded["selection_criterion"],
        parametric_method=recorded["parametric_method"],
        tree_criterion=recorded["tree_criterion"],
        select_trunc_lvl=recorded["select_trunc_lvl"],
        conditioning_set=tuple(recorded.get("conditioning_set", ())),
    )


def _pseudo_observations(drawn: np.ndarray) -> np.ndarray:
    """The rank pseudo-observations of `drawn`: each column's vendored empirical CDF at `(0, 0)`, ties at their mid-rank."""
    return np.column_stack([empirical_cdf(column, 0.0, 0.0, "average") for column in drawn.T])


def _refitted_observations(statistics: tuple[str, ...], drawn: np.ndarray, marginals: FittedMarginals) -> np.ndarray:
    """The copula input of `drawn`: each column sent to real space, refitted, and sent back through its refit."""
    rows = drawn.shape[0]
    cells = np.empty_like(drawn)
    for column, statistic in enumerate(statistics):
        accepted, refit_marginal = marginals.fits[statistic]
        values = accepted.inverse(drawn[:, column])
        refitted = refit_marginal(values)
        if refitted is None:
            raise CvmError(f"the refit of the marginal of {statistic!r} to a replicate's values failed")
        cells[:, column] = refitted.forward(values)
    if marginals.clipped:
        low = CLIP_LEVEL_PER_N / rows
        np.clip(cells, low, 1.0 - low, out=cells)
    return cells


def _replicate_statistic(
    artifact: JointModelArtifact,
    rows: int,
    route: str,
    setting: FitSetting,
    generator: np.random.Generator,
    marginals: FittedMarginals | None,
) -> float:
    """The statistic of one parametric-bootstrap replicate; raises when the replicate cannot be made."""
    if route != RANK_ROUTE and marginals is None:
        raise CvmError(
            f"a replicate under the route {route!r} refits each marginal through {SINGLE_SAMPLE_FIT_NAME}, and the "
            "test was given no accepted marginal, so the replicate is refused"
        )
    drawn = sample(artifact, rows, generator)
    if route == RANK_ROUTE:
        pseudo = _pseudo_observations(drawn)
    else:
        pseudo = _refitted_observations(tuple(artifact.statistics), drawn, marginals)
    refitted = refit(artifact.event_class, artifact.statistics, pseudo, setting, generator)
    fitted = _vine_cdf(refitted.vinecop(), pseudo, generator)
    return cvm_statistic(empirical_joint_cdf(pseudo), fitted)


def cvm_test(
    artifact: JointModelArtifact,
    table: np.ndarray,
    route: str,
    replicates: int,
    alpha: float,
    generator: np.random.Generator,
    *,
    marginals: FittedMarginals | None = None,
) -> CvmResult:
    """The one-sided Cramér-von Mises test of `artifact`'s vine against `table`, calibrated with `replicates` refits.

    `table` is the copula input the vine was fitted to, one column per statistic in the artifact's order; `route` is the
    route value that built it. `replicates` is B, and `alpha` the level the verdict is read at. `marginals` holds the
    accepted marginals that a replicate under the `fitted-marginal` route refits.
    """
    data = _check_inputs(artifact, table, route, generator)
    if isinstance(replicates, bool) or not isinstance(replicates, int | np.integer) or replicates < 1:
        raise CvmError(
            f"the number of replicates is {replicates!r}, and a calibration takes a whole number of at least 1"
        )
    if not 0.0 < alpha < 1.0:
        raise CvmError(f"alpha is {alpha!r}: a level lies strictly between 0 and 1")
    observed = cvm_statistic(empirical_joint_cdf(data), _vine_cdf(artifact.vinecop(), data, generator))
    if not math.isfinite(observed):
        raise CvmError(f"the observed statistic of class {artifact.event_class!r} is {observed!r}, which is not finite")
    setting = _setting_of(artifact)
    values: list[float] = []
    failed, first = 0, None
    for _ in range(int(replicates)):
        try:
            value = _replicate_statistic(artifact, data.shape[0], route, setting, generator, marginals)
        except (CvmError, ValueError, RuntimeError) as error:
            failed, first = failed + 1, first if first is not None else str(error)
            continue
        if not math.isfinite(value):
            failed, first = failed + 1, first if first is not None else f"a replicate's statistic is {value!r}"
            continue
        values.append(value)
    if failed:
        return CvmResult(observed, int(replicates), failed, first, None, None, None)
    p_value = (1 + sum(value >= observed for value in values)) / (replicates + 1)
    return CvmResult(
        observed,
        int(replicates),
        0,
        None,
        p_value,
        math.sqrt(p_value * (1 - p_value) / replicates),
        REJECT if p_value < alpha else FAIL_TO_REJECT,
    )


def _rejection_rates(
    reference: Callable[[], np.ndarray],
    artifact: JointModelArtifact,
    rows: int,
    n_samples: int,
    alpha: float,
    generator: np.random.Generator,
    routes: ValidationRoutes,
    test_generator: np.random.Generator | None,
) -> dict[tuple[int, str], _RejectionTally]:
    """The counts of `n_samples` draws for each column and test: a bootstrap of the reference's column against a draw."""
    tallies: dict[tuple[int, str], _RejectionTally] = {}
    for _ in range(n_samples):
        simulated = sample(artifact, rows, generator)
        base = reference()
        for column in range(len(artifact.statistics)):
            resampled = base[generator.integers(0, rows, size=rows), column]
            table = two_sample_tests(resampled, simulated[:, column], alpha, routes=routes, generator=test_generator)
            for _, row in table.iterrows():
                key = (column, row["Test"])
                tally = tallies.setdefault(key, _RejectionTally())
                tally.attempted += 1
                if row["status"] == TESTED:
                    tally.tested += 1
                    tally.rejected += int(row["Conclusion"] == REJECT)
                elif tally.reason is None:
                    tally.reason = row["reason"]
    return tallies


def margin_screen(
    artifact: JointModelArtifact,
    table: np.ndarray,
    route: str,
    n_samples: int,
    n_null: int,
    alpha: float,
    generator: np.random.Generator,
    *,
    routes: ValidationRoutes = DEFAULT_ROUTES,
    test_generator: np.random.Generator | None = None,
) -> MarginScreen:
    """The per-margin screen of `artifact`'s vine against `table`, or `not applicable` under rank pseudo-observations.

    `routes` is the caller's resolved `ValidationRoutes` record, passed to every `two_sample_tests` call with the
    keyword-only `generator` of `test_generator`, kept apart from the input `generator` that draws the samples.
    """
    data = _check_inputs(artifact, table, route, generator)
    if test_generator is not None and test_generator is generator:
        raise CvmError(
            "margin_screen takes a test generator distinct from the generator that draws the samples, and was given "
            "the input generator"
        )
    for name, value in (("n_samples", n_samples), ("n_null", n_null)):
        if isinstance(value, bool) or not isinstance(value, int | np.integer) or value < 1:
            raise CvmError(f"{name} is {value!r}, and the screen takes a whole number of at least 1")
    if not 0.0 < alpha < 1.0:
        raise CvmError(f"alpha is {alpha!r}: a level lies strictly between 0 and 1")
    if route == RANK_ROUTE:
        return MarginScreen(
            NOT_APPLICABLE,
            "under rank pseudo-observations every margin is uniform by construction, so there is no margin to screen",
            (),
        )
    rows = data.shape[0]
    observed = _rejection_rates(lambda: data, artifact, rows, int(n_samples), alpha, generator, routes, test_generator)
    nulls = [
        _rejection_rates(
            lambda: sample(artifact, rows, generator),
            artifact,
            rows,
            int(n_samples),
            alpha,
            generator,
            routes,
            test_generator,
        )
        for _ in range(int(n_null))
    ]
    results = []
    for (column, test), tally in observed.items():
        rate = tally.rate
        rates = tuple(null[(column, test)].rate for null in nulls)
        if rate is None:
            p_value = None
        else:
            p_value = (1 + sum(value is not None and value >= rate for value in rates)) / (len(rates) + 1)
        results.append(
            MarginTestResult(
                artifact.statistics[column],
                test,
                attempted=tally.attempted,
                tested=tally.tested,
                observed_rejection_rate=rate,
                null_rejection_rates=rates,
                p_value=p_value,
                reason=tally.reason if tally.tested == 0 else None,
            )
        )
    return MarginScreen(SCREENED, None, tuple(results))


__all__ = [
    "CANDIDATE_REPLICATES",
    "CDF_POINTS",
    "SELECTED_REPLICATES",
    "CvmError",
    "CvmResult",
    "FittedMarginals",
    "MarginScreen",
    "MarginTestResult",
    "cvm_statistic",
    "cvm_test",
    "empirical_joint_cdf",
    "fitted_marginals",
    "margin_screen",
]
