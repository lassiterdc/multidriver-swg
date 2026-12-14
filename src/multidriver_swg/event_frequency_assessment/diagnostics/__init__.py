"""The goodness-of-fit diagnostics of a return-period fit: the measure registry, its ranking and T-10's test.

`measures_for` computes the whole battery for one fit, `rank_families` orders the candidate families of one
statistic and duration on a measure the registry admits, and `perturbation_test` is T-10's test that admits a
measure to that ranking. The registry, its fixture and its recorded admissions live in `measures`.
"""

from __future__ import annotations

from multidriver_swg.event_frequency_assessment.diagnostics.measures import (
    DEFAULT_RANKING_MEASURE,
    FIXTURE,
    FIXTURE_CONVENTION,
    MEASURES,
    PERTURBATION,
    TAIL_PROBABILITY,
    Measure,
    MeasureError,
    Perturbation,
    admitted,
    measures_for,
    perturbation_test,
    rank_families,
)

__all__ = [
    "DEFAULT_RANKING_MEASURE",
    "FIXTURE",
    "FIXTURE_CONVENTION",
    "MEASURES",
    "PERTURBATION",
    "TAIL_PROBABILITY",
    "Measure",
    "MeasureError",
    "Perturbation",
    "admitted",
    "measures_for",
    "perturbation_test",
    "rank_families",
]
