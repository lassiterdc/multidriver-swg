"""Tests of the measure registry: the perturbation test, the recorded admissions and the family ranking."""

from __future__ import annotations

from dataclasses import dataclass, field

import pytest

from multidriver_swg.combined_event_identification.statistics import StatisticKey
from multidriver_swg.event_frequency_assessment.diagnostics.measures import (
    DEFAULT_RANKING_MEASURE,
    MEASURES,
    MeasureError,
    admitted,
    perturbation_test,
    rank_families,
)
from multidriver_swg.event_frequency_assessment.fit import fit_statistic
from multidriver_swg.event_frequency_assessment.sample import AnnualMaximaSample

KEY = StatisticKey("trailing_mean", "24h")
CONVENTION = (0.4, 0.4)


@dataclass(frozen=True)
class _Candidate:
    """The two things a ranking reads of a candidate fit: its family and the measures computed for it."""

    family: str
    measures: dict[str, float] = field(default_factory=dict)


def test_the_tail_weighted_quantile_rmse_passes_the_perturbation_test() -> None:
    """The configured ranking measure moves more when the upper tail of the fixture moves than when the rest does."""
    verdict = perturbation_test(DEFAULT_RANKING_MEASURE)
    assert verdict.passed
    assert verdict.tail > verdict.rest


def test_the_cramer_von_mises_statistic_fails_the_perturbation_test() -> None:
    """The unweighted whole-distribution statistic moves no more in the upper tail, so T-10 refuses it."""
    verdict = perturbation_test("cramer_von_mises")
    assert not verdict.passed
    assert verdict.tail <= verdict.rest


def test_every_recorded_admission_equals_the_perturbation_test_it_was_recorded_from() -> None:
    """A registry admission is the fixture's own verdict, so a moved environment reds here rather than re-ranking."""
    assert MEASURES
    for name in MEASURES:
        assert admitted(name) == perturbation_test(name).passed, name


def test_configuring_an_unadmitted_measure_as_the_ranking_measure_is_refused_by_name() -> None:
    """Cramer-von Mises is refused before any family is ranked, and the refusal names the measure."""
    candidate = _Candidate("genextreme", {"cramer_von_mises": 0.1})
    with pytest.raises(MeasureError, match="cramer_von_mises"):
        rank_families((candidate,), "cramer_von_mises")


def test_the_ranking_orders_the_families_by_an_admitted_measure_lowest_first() -> None:
    """The families of one statistic and duration are ordered by the measure, and only by it."""
    worse = _Candidate("genextreme", {DEFAULT_RANKING_MEASURE: 3.0})
    better = _Candidate("gumbel_r", {DEFAULT_RANKING_MEASURE: 1.0})
    assert rank_families((worse, better)) == ("gumbel_r", "genextreme")
    assert rank_families((worse, better), DEFAULT_RANKING_MEASURE) == ("gumbel_r", "genextreme")


def test_every_registry_measure_is_computed_for_a_fit() -> None:
    """A fit states every registry measure, each a finite number, so the report shows the whole battery."""
    sample = AnnualMaximaSample(years=6, maxima=(12.0, 15.0, 18.0, 21.0, 25.0, 31.0), c0=0.0)
    fitted = fit_statistic(
        sample,
        record_id="record",
        key=KEY,
        method="annual_maxima",
        year_rule="censored",
        estimator="mle",
        replicates=0,
        min_valid_share=0.5,
        plotting_convention=CONVENTION,
    )
    assert set(fitted.measures) == set(MEASURES)
    for name, value in fitted.measures.items():
        assert value == value, name
        assert abs(value) < float("inf"), name
