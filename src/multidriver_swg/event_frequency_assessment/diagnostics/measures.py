"""The goodness-of-fit measure registry, and the perturbation test that admits a measure to the ranking.

`MEASURES` is the one statement of every measure computed for a fit: the tail-weighted quantile RMSE, the
unweighted quantile RMSE, AIC, BIC, the Cramer-von Mises statistic, the Anderson-Darling statistic and the
Kolmogorov-Smirnov statistic. Every measure is computed for every fit and published beside the ranking, so a report
reads the whole battery; only a measure the registry admits may rank the candidate families.

`perturbation_test` is T-10's test. On the registry's own fixture it applies a stated perturbation to each
observation in turn and compares the mean absolute movement of the measure over the observations above the stated
non-exceedance probability with the movement over the observations below it: a measure admitted to rank moves more
when the upper tail moves, and a whole-distribution statistic that weighs every observation alike does not. An
admitted measure is admitted because that test passes on `FIXTURE`, and `test_measures.py` recomputes the test for
every registry entry and holds the recorded admission equal to it, so a moved environment reds the suite rather than
silently re-ranking families on a measure T-10 refuses.

`rank_families` orders the candidate families of one statistic, duration and method by an admitted measure, lowest
first, and refuses an unadmitted measure by name before any family is ranked.
"""

from __future__ import annotations

import math
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass

import numpy as np
from scipy import stats

from multidriver_swg.event_frequency_assessment.empirical import calculate_positions


class MeasureError(ValueError):
    """A measure this registry refuses: an unadmitted ranking measure, or a measure it holds no entry for."""


# The registry's stated fixture: a fixed sample of one statistic, in the ascending order the plotting positions rank.
FIXTURE: tuple[float, ...] = (
    12.4,
    14.1,
    15.0,
    16.2,
    17.8,
    18.5,
    19.9,
    21.3,
    22.0,
    23.7,
    25.1,
    26.4,
    27.2,
    28.9,
    30.1,
    32.6,
    34.0,
    36.8,
    39.5,
    42.2,
    46.0,
    51.3,
    58.7,
    67.9,
    82.4,
)
"""The fixed sample the perturbation test ranges over, stated once so the test and the registry cannot disagree."""

FIXTURE_FAMILY = "genextreme"
"""The family the fixture's own fit uses, a GEV whose upper tail the measures are read against."""

FIXTURE_CONVENTION: tuple[float, float] = (0.4, 0.4)
"""The `(alpha, beta)` the fixture's plotting positions are taken at (Cunnane), stated so the test is repeatable."""

PERTURBATION = 0.01
"""The perturbation `delta` T-10 applies to each observation of the fixture, in the statistic's own unit."""

TAIL_PROBABILITY = 0.8
"""The non-exceedance probability `p` that separates the observations T-10 reads as the upper tail."""

_DEFAULT_RANKING_MEASURE = "tail_weighted_quantile_rmse"
"""The configured default, which the main configuration names too and this registry admits."""


def _positions(values: np.ndarray, positions: np.ndarray) -> tuple[np.ndarray, np.ndarray]:
    """The observations in ascending order beside their plotting positions, refusing a length mismatch."""
    order = np.argsort(values, kind="stable")
    return values[order], positions[order]


def _tail_weighted_quantile_rmse(fit: object, values: np.ndarray, positions: np.ndarray) -> float:
    """The quantile RMSE weighted by the square of the plotting position, so the upper tail dominates it."""
    weights = positions**2
    predicted = np.asarray([fit.quantile(float(position)) for position in positions], dtype=float)
    return float(np.sqrt(np.sum(weights * (values - predicted) ** 2) / np.sum(weights)))


def _quantile_rmse(fit: object, values: np.ndarray, positions: np.ndarray) -> float:
    """The unweighted quantile RMSE: every plotting position contributes alike."""
    predicted = np.asarray([fit.quantile(float(position)) for position in positions], dtype=float)
    return float(np.sqrt(np.mean((values - predicted) ** 2)))


def _aic(fit: object, values: np.ndarray, positions: np.ndarray) -> float:
    """`2 k - 2 log L` over the fit's own sample, which is a whole-distribution statistic."""
    return float(2 * fit.free_parameters - 2 * fit.log_likelihood(values))


def _bic(fit: object, values: np.ndarray, positions: np.ndarray) -> float:
    """`k log n - 2 log L` over the fit's own sample, which is a whole-distribution statistic."""
    size = int(np.size(values))
    return float(fit.free_parameters * math.log(size) - 2 * fit.log_likelihood(values))


def _cramer_von_mises(fit: object, values: np.ndarray, positions: np.ndarray) -> float:
    """The Cramer-von Mises statistic `1/(12n) + sum (F(x_i) - (2i - 1)/(2n))^2`, an unweighted whole-distribution one."""
    size = int(np.size(values))
    fitted = np.sort(np.asarray([fit.probability(float(value)) for value in values], dtype=float))
    ranks = np.arange(1, size + 1, dtype=float)
    return float(1.0 / (12.0 * size) + np.sum((fitted - (2.0 * ranks - 1.0) / (2.0 * size)) ** 2))


def _anderson_darling(fit: object, values: np.ndarray, positions: np.ndarray) -> float:
    """The Anderson-Darling statistic `-n - sum (2i - 1)(log F(x_i) + log(1 - F(x_{n+1-i})))/n`, which weighs both tails."""
    size = int(np.size(values))
    fitted = np.sort(np.asarray([fit.probability(float(value)) for value in values], dtype=float))
    fitted = np.clip(fitted, 1e-12, 1.0 - 1e-12)
    ranks = np.arange(1, size + 1, dtype=float)
    return float(-size - np.sum((2.0 * ranks - 1.0) * (np.log(fitted) + np.log(1.0 - fitted[::-1]))) / size)


def _kolmogorov_smirnov(fit: object, values: np.ndarray, positions: np.ndarray) -> float:
    """The Kolmogorov-Smirnov distance `max(i/n - F(x_i), F(x_i) - (i - 1)/n)`, an unweighted whole-distribution one."""
    size = int(np.size(values))
    fitted = np.sort(np.asarray([fit.probability(float(value)) for value in values], dtype=float))
    ranks = np.arange(1, size + 1, dtype=float)
    return float(max(np.max(ranks / size - fitted), np.max(fitted - (ranks - 1.0) / size)))


@dataclass(frozen=True)
class Measure:
    """One registry entry: its identifier, whether T-10's test admits it to the ranking, and how it is computed.

    `compute` reads the point fit, the observations in ascending order and their plotting positions, and returns the
    measure in its own unit. `admitted` is the fixture's own verdict, recorded so a rank refuses an unadmitted
    measure without re-running the test on every fit.
    """

    id: str
    admitted: bool
    compute: Callable[[object, np.ndarray, np.ndarray], float]
    description: str


MEASURES: Mapping[str, Measure] = {
    measure.id: measure
    for measure in (
        Measure(
            "tail_weighted_quantile_rmse",
            True,
            _tail_weighted_quantile_rmse,
            "the quantile RMSE weighted by the squared plotting position, which is the configured ranking measure",
        ),
        Measure(
            "quantile_rmse",
            True,
            _quantile_rmse,
            "the unweighted quantile RMSE, whose quantile errors grow with the observation spacing of the upper tail",
        ),
        Measure("aic", False, _aic, "the Akaike information criterion, a whole-distribution likelihood statistic"),
        Measure("bic", False, _bic, "the Bayesian information criterion, a whole-distribution likelihood statistic"),
        Measure(
            "cramer_von_mises",
            False,
            _cramer_von_mises,
            "the Cramer-von Mises statistic, which weighs every observation alike",
        ),
        Measure(
            "anderson_darling",
            False,
            _anderson_darling,
            "the Anderson-Darling statistic, which weighs both tails symmetrically",
        ),
        Measure(
            "kolmogorov_smirnov", False, _kolmogorov_smirnov, "the Kolmogorov-Smirnov distance, an unweighted supremum"
        ),
    )
}

DEFAULT_RANKING_MEASURE = _DEFAULT_RANKING_MEASURE
"""The measure the configuration defaults to, which this registry admits."""


def measures_for(
    fit: object,
    observations: Sequence[float],
    *,
    alpha: float,
    beta: float,
) -> Mapping[str, float]:
    """Every registry measure of `fit` over `observations`, at the plotting convention `(alpha, beta)`.

    `fit` is a point fit: it states `quantile`, `probability`, `log_likelihood` and `free_parameters`.
    `observations` are the values the fit was estimated on, and the plotting positions come from the vendored
    primitive, which takes no default convention.
    """
    values = np.sort(np.asarray(tuple(float(value) for value in observations), dtype=float))
    if values.size == 0:
        raise MeasureError("no observation: a measure is computed over the sample the fit was estimated on")
    if not np.all(np.isfinite(values)):
        raise MeasureError("an observation is not finite: a measure is computed over finite observations")
    convention = _convention(alpha, beta)
    positions = np.asarray(calculate_positions(values, convention[0], convention[1]), dtype=float)
    values, positions = _positions(values, positions)
    return {name: float(entry.compute(fit, values, positions)) for name, entry in MEASURES.items()}


def rank_families(fits: Sequence[object], measure: str = DEFAULT_RANKING_MEASURE) -> tuple[str, ...]:
    """The candidate families of one statistic and duration, ordered by an admitted measure, best first.

    Each fit states `family` and the `measures` computed for it. An identifier the registry holds no entry for, and
    an entry T-10's test does not admit, are both refused by name before any family is ranked.
    """
    entry = _admitted(measure)
    candidates = tuple(fits)
    if not candidates:
        raise MeasureError("no candidate fit: a ranking orders the families a run fitted, and it was handed none")
    for fit in candidates:
        if entry.id not in fit.measures:
            raise MeasureError(
                f"the fit of family {fit.family!r} holds no {entry.id!r} measure: a ranking orders the families on a "
                "measure every one of them states"
            )
    ordered = sorted(candidates, key=lambda fit: float(fit.measures[entry.id]))
    return tuple(str(fit.family) for fit in ordered)


def admitted(measure: str) -> bool:
    """Whether T-10's test admits `measure` to the ranking, from the registry's recorded verdict."""
    return MEASURES[_entry(measure).id].admitted


@dataclass(frozen=True)
class Perturbation:
    """T-10's verdict for one measure: whether it passed, and the mean movements of the upper tail and the rest."""

    measure: str
    passed: bool
    tail: float
    rest: float


def perturbation_test(measure: str) -> Perturbation:
    """T-10's perturbation test of `measure` on the registry's own fixture.

    The fixture is fitted once by the fixture family's own maximum likelihood, and the measure is computed against
    that fixed fit with the perturbation `PERTURBATION` applied to each observation in turn. The verdict compares the
    mean absolute movement of the observations whose plotting position reaches `TAIL_PROBABILITY` with the mean over
    the others: a measure admitted to rank moves more when the upper tail moves.
    """
    entry = _entry(measure)
    values = np.asarray(FIXTURE, dtype=float)
    positions = np.asarray(calculate_positions(values, *FIXTURE_CONVENTION), dtype=float)
    values, positions = _positions(values, positions)
    fit = _FixtureFit(_fixture_parameters())
    baseline = entry.compute(fit, values, positions)
    movement = np.empty(values.size, dtype=float)
    for index in range(values.size):
        moved = values.copy()
        moved[index] += PERTURBATION
        movement[index] = abs(entry.compute(fit, moved, positions) - baseline)
    tail = positions >= TAIL_PROBABILITY
    return Perturbation(
        measure=entry.id,
        passed=bool(np.mean(movement[tail]) > np.mean(movement[~tail])),
        tail=float(np.mean(movement[tail])),
        rest=float(np.mean(movement[~tail])),
    )


class _FixtureFit:
    """The fixture's own fit, stated as the four things a measure reads of a fit."""

    def __init__(self, parameters: tuple[float, ...]) -> None:
        self.parameters = parameters

    @property
    def free_parameters(self) -> int:
        """The GEV's three parameters."""
        return 3

    def quantile(self, probability: float) -> float:
        """`F^-1(q)` of the fixture's fit."""
        return float(stats.genextreme.ppf(probability, *self.parameters))

    def probability(self, level: float) -> float:
        """`F(x)` of the fixture's fit."""
        return float(stats.genextreme.cdf(level, *self.parameters))

    def log_likelihood(self, values: np.ndarray) -> float:
        """The fixture's fit log-likelihood over `values`."""
        return float(np.sum(stats.genextreme.logpdf(np.asarray(values, dtype=float), *self.parameters)))


def _fixture_parameters() -> tuple[float, ...]:
    """The fixture's maximum-likelihood GEV parameters, which the perturbation test holds fixed."""
    fitted = stats.genextreme.fit(np.asarray(FIXTURE, dtype=float))
    return tuple(float(value) for value in fitted)


def _admitted(measure: str) -> Measure:
    """The registry entry `measure` names, refused by name when T-10's test does not admit it."""
    entry = _entry(measure)
    if not entry.admitted:
        raise MeasureError(
            f"ranking measure {entry.id!r} is refused: T-10's perturbation test does not admit it on the registry's "
            f"fixture, because the upper tail moves it no more than the rest of the sample does. Admitted measures: "
            f"{_admitted_ids()}"
        )
    return entry


def _entry(measure: str) -> Measure:
    """The registry entry `measure` names, refused by name when the registry holds none."""
    if not isinstance(measure, str) or measure not in MEASURES:
        raise MeasureError(
            f"measure {measure!r} is not one of {', '.join(repr(name) for name in MEASURES)}: every measure is a "
            "registry entry"
        )
    return MEASURES[measure]


def _admitted_ids() -> str:
    """The identifiers the registry admits, as one comma-separated list."""
    return ", ".join(repr(name) for name, entry in MEASURES.items() if entry.admitted)


def _convention(alpha: object, beta: object) -> tuple[float, float]:
    """The plotting convention as two numbers each at least zero and below one, refused otherwise."""
    for label, value in (("alpha", alpha), ("beta", beta)):
        if isinstance(value, bool) or not isinstance(value, int | float):
            raise MeasureError(f"{label} {value!r} is not a number")
        if not 0.0 <= float(value) < 1.0:
            raise MeasureError(f"{label} {value!r} is not at least 0 and below 1: a plotting convention states one")
    return float(alpha), float(beta)
