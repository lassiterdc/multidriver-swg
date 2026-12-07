"""The joint-exceedance query: the probability that a chosen subset of the modelled statistics all exceed, or any
exceeds, a threshold each, estimated by counting on shared quasi-random draws of the fitted vine.

ONE SAMPLE PER REPLICATE, COUNTED DIRECTLY. Each of K independently seeded replicates draws one scrambled
quasi-random sample of N joint vectors in a single library call and counts, on that one sample, the vectors for
which every chosen statistic exceeds (AND), at least one does (OR), and each statistic alone does. The integer counts
divided by N are the replicate estimates. Because the counts of one replicate are taken on one sample, AND is at most
each single probability and each single is at most OR in every replicate and in their means. Nothing here evaluates the
library's distribution function, and nothing combines separately seeded evaluations.

ONE SEED PER REPLICATE. Each replicate takes one integer from the generator the caller passes, through the seed helper of
this package, so a query advances the generator by K integers and is reproduced by the same generator state. Every call
names one thread. A refused query leaves the generator as it was, because every argument is checked before the first draw.

THE ESTIMATE IS THE MEAN OF THE REPLICATES. Its standard error is the standard deviation of the K replicate estimates
over the square root of K, and its interval is a t interval with K - 1 degrees of freedom, an approximate interval and not
a finite-sample coverage guarantee. K is at least 8.

AN ALL-ZERO OR ALL-N RESULT IS NOT PRECISION. When every replicate count of an event is zero, or every one is N, and the
support of the model does not establish the probability as exactly zero or one, the event carries the unresolved-precision
status: it reports the observed counts and the standard error but no relative standard error and no interval, because a
zero-width interval would state a precision nobody has. The consumer decides from the status and the counts whether to ask
for more points or more replicates.

TWO SPACES, ONE CONVERTER. Thresholds are copula coordinates, an event being the coordinate above its threshold. Given
`maps`, they are instead real-space thresholds, an event being the statistic exceeding its value in its own physical
orientation, and the adapter turns each into the copula inequality its map's direction implies: this module applies no
marginal map itself. A real-space query also returns, beside the probabilities, the mass `m_out` the accepted fit of each
statistic involved places outside its interval, which the caller passes in because the maps carry none.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass

import numpy as np
from scipy import stats

from multidriver_swg.dependence_modelling.adapter import (
    CopulaInequality,
    MapError,
    MarginalMap,
    exceedance_inequalities,
)
from multidriver_swg.dependence_modelling.artifact import JointModelArtifact
from multidriver_swg.dependence_modelling.seed import vine_seeds

# Every call of the vine library that draws runs on one thread, as in the sampling module.
DRAW_THREADS = 1

MIN_REPLICATES = 8

RESOLVED = "resolved"
UNRESOLVED_PRECISION = "unresolved-precision"


class QueryError(ValueError):
    """A query that is refused, with the reason in its message."""


@dataclass(frozen=True)
class EventEstimate:
    """The estimate of one event over the K replicates.

    `counts` are the integer counts per replicate and `estimates` those counts over N. `interval` and
    `relative_standard_error` are None under the unresolved-precision status, and `relative_standard_error` is also None
    where the mean is zero.
    """

    counts: tuple[int, ...]
    estimates: np.ndarray
    mean: float
    standard_error: float
    interval: tuple[float, float] | None
    relative_standard_error: float | None
    status: str


@dataclass(frozen=True)
class ExceedanceResult:
    """The joint exceedance of a subset of the statistics, with every single-statistic exceedance.

    `m_out` is None for a copula-space query and, for a real-space query, the mass each statistic involved places outside
    its interval, as the caller passed it.
    """

    statistics: tuple[str, ...]
    n: int
    replicates: int
    confidence: float
    joint_and: EventEstimate
    joint_or: EventEstimate
    single: dict[str, EventEstimate]
    m_out: dict[str, float] | None


def _whole(value: object, name: str, minimum: int) -> int:
    if isinstance(value, bool) or not isinstance(value, int | np.integer) or value < minimum:
        raise QueryError(f"{name} is {value!r}, and it is a whole number of at least {minimum}")
    return int(value)


def _fraction(value: object, name: str) -> float:
    if isinstance(value, bool) or not isinstance(value, int | float | np.integer | np.floating):
        raise QueryError(f"{name} is {value!r}, and it is a number")
    number = float(value)
    if not (0.0 <= number <= 1.0):
        raise QueryError(f"{name} is {number!r}, and it lies in the closed unit interval")
    return number


def _inequalities(
    artifact: JointModelArtifact,
    thresholds: Mapping[str, float],
    maps: Mapping[str, MarginalMap] | None,
    m_out: Mapping[str, float] | None,
) -> tuple[tuple[CopulaInequality, ...], dict[str, float] | None]:
    if not thresholds:
        raise QueryError("a query names at least one statistic with its threshold")
    unknown = [name for name in thresholds if name not in artifact.statistics]
    if unknown:
        raise QueryError(
            f"the statistics {unknown} are not statistics of this model, which has {list(artifact.statistics)}"
        )
    if maps is None:
        if m_out is not None:
            raise QueryError("m_out is passed with a real-space query only, which names the maps its thresholds are in")
        return tuple(
            CopulaInequality(name, _fraction(value, f"the threshold of {name!r}"), "above")
            for name, value in thresholds.items()
        ), None
    missing = [name for name in thresholds if m_out is None or name not in m_out]
    if missing:
        raise QueryError(
            f"a real-space query returns the m_out of each statistic it involves, and none was passed for {missing}"
        )
    assert m_out is not None
    try:
        found = exceedance_inequalities(thresholds, maps)
    except MapError as error:
        raise QueryError(str(error)) from error
    return found, {name: _fraction(m_out[name], f"the m_out of {name!r}") for name in thresholds}


def _certain(inequality: CopulaInequality) -> int | None:
    """0 or 1 when the support of a copula coordinate establishes the event's probability exactly, else None."""
    if inequality.side == "above":
        if inequality.threshold >= 1.0:
            return 0
        if inequality.threshold <= 0.0:
            return 1
    else:
        if inequality.threshold <= 0.0:
            return 0
        if inequality.threshold >= 1.0:
            return 1
    return None


def _estimate(counts: np.ndarray, n: int, certain: int | None, confidence: float) -> EventEstimate:
    replicates = len(counts)
    estimates = counts / n
    mean = float(estimates.mean())
    standard_error = float(estimates.std(ddof=1) / np.sqrt(replicates))
    degenerate = bool(np.all(counts == 0) or np.all(counts == n))
    exact = degenerate and certain is not None and certain == (1 if counts[0] == n else 0)
    if degenerate and not exact:
        return EventEstimate(
            tuple(int(c) for c in counts), estimates, mean, standard_error, None, None, UNRESOLVED_PRECISION
        )
    half = float(stats.t.ppf(0.5 + confidence / 2.0, replicates - 1)) * standard_error
    return EventEstimate(
        tuple(int(c) for c in counts),
        estimates,
        mean,
        standard_error,
        (mean - half, mean + half),
        standard_error / mean if mean > 0.0 else None,
        RESOLVED,
    )


def _event_certainty(inequalities: tuple[CopulaInequality, ...]) -> tuple[int | None, int | None]:
    """What the support establishes about the AND event and about the OR event, each 0, 1 or None."""
    singles = [_certain(inequality) for inequality in inequalities]
    if 0 in singles:
        and_certain: int | None = 0
    elif all(value == 1 for value in singles):
        and_certain = 1
    else:
        and_certain = None
    if 1 in singles:
        or_certain: int | None = 1
    elif all(value == 0 for value in singles):
        or_certain = 0
    else:
        or_certain = None
    return and_certain, or_certain


def exceedance(
    artifact: JointModelArtifact,
    thresholds: Mapping[str, float],
    n: int,
    replicates: int,
    generator: np.random.Generator,
    *,
    maps: Mapping[str, MarginalMap] | None = None,
    m_out: Mapping[str, float] | None = None,
    confidence: float = 0.95,
) -> ExceedanceResult:
    """The joint exceedance of the statistics in `thresholds`, one threshold each, over `replicates` replicates of `n` vectors.

    Without `maps` the thresholds are copula coordinates and an event is the coordinate above its threshold. With `maps`
    they are real-space values, `m_out` must name the mass outside the interval of each statistic involved, and it is
    returned beside the probabilities. Every argument is checked before the generator is touched.
    """
    count = _whole(n, "the number of vectors", 1)
    reps = _whole(replicates, f"the number of replicates (at least {MIN_REPLICATES})", MIN_REPLICATES)
    if isinstance(confidence, bool) or not isinstance(confidence, int | float) or not (0.0 < confidence < 1.0):
        raise QueryError(f"the confidence level is {confidence!r}, and it lies strictly between 0 and 1")
    if not isinstance(generator, np.random.Generator):
        vine_seeds(generator)  # raises the helper's own refusal naming what a seed source must be
    inequalities, returned_m_out = _inequalities(artifact, thresholds, maps, m_out)
    names = artifact.statistics
    columns = [names.index(inequality.statistic) for inequality in inequalities]
    vine = artifact.vinecop()

    hits = np.zeros((reps, len(inequalities)), dtype=np.int64)
    all_hit = np.zeros(reps, dtype=np.int64)
    any_hit = np.zeros(reps, dtype=np.int64)
    for replicate in range(reps):
        drawn = np.asarray(vine.sample(count, qrng=True, seeds=vine_seeds(generator), num_threads=DRAW_THREADS))
        held = np.column_stack(
            [inequality.holds(drawn[:, column]) for inequality, column in zip(inequalities, columns, strict=True)]
        )
        hits[replicate] = held.sum(axis=0)
        all_hit[replicate] = np.count_nonzero(held.all(axis=1))
        any_hit[replicate] = np.count_nonzero(held.any(axis=1))

    and_certain, or_certain = _event_certainty(inequalities)
    return ExceedanceResult(
        statistics=tuple(inequality.statistic for inequality in inequalities),
        n=count,
        replicates=reps,
        confidence=float(confidence),
        joint_and=_estimate(all_hit, count, and_certain, confidence),
        joint_or=_estimate(any_hit, count, or_certain, confidence),
        single={
            inequality.statistic: _estimate(hits[:, index], count, _certain(inequality), confidence)
            for index, inequality in enumerate(inequalities)
        },
        m_out=returned_m_out,
    )
