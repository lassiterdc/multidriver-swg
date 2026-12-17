"""Check that the two fitting implementations agree where they overlap: a fixed sample, a family both fit, no transformation.

The candidate-fitting rule's single-sample fit function and the event-frequency-assessment fit library each estimate a
family's parameters by maximum likelihood, from separate code. They are free to drift, and only a test that puts one
sample through both entry points sees it. The test states its tolerance as a relative difference, and asserts that a
control pair differing by twice that tolerance is refused, so a comparison that accepts everything is red.
"""

from __future__ import annotations

import numpy as np
import pytest
from scipy import stats

from multidriver_swg.combined_event_identification.statistics import TRAILING_MEAN, StatisticKey
from multidriver_swg.event_frequency_assessment.fit import fit_statistic
from multidriver_swg.event_frequency_assessment.sample import AnnualMaximaSample
from multidriver_swg.marginal_distribution_fitting.candidate_fitting import ChainSpec, fit_single_sample

RELATIVE_TOLERANCE = 1e-6
FAMILY = "genextreme"


def _sample() -> np.ndarray:
    """A fixed sample from a generalised extreme value law, drawn once from a seeded generator."""
    return stats.genextreme.rvs(-0.1, loc=20.0, scale=5.0, size=60, random_state=np.random.default_rng(20261216))


def _agree(left: tuple[float, ...], right: tuple[float, ...], tolerance: float) -> None:
    """Assert every parameter pair differs by at most `tolerance` as a relative difference of the pair's larger magnitude."""
    assert len(left) == len(right)
    for first, second in zip(left, right, strict=True):
        scale = max(abs(first), abs(second))
        assert abs(first - second) <= tolerance * scale, (left, right)


def _efa_parameters(sample: np.ndarray) -> tuple[float, ...]:
    """The parameters the event-frequency-assessment entry point fits to `sample`, every value observed and uncensored."""
    annual = AnnualMaximaSample(years=sample.size, maxima=tuple(float(v) for v in sample), c0=float(sample.min()) - 1.0)
    fitted = fit_statistic(
        annual,
        record_id="cross-fit",
        key=StatisticKey(TRAILING_MEAN, "1h"),
        method="annual_maxima",
        family=FAMILY,
        year_rule="censored",
        estimator="mle",
        replicates=0,
        min_valid_share=0.5,
        plotting_convention=(0.44, 0.44),
    )
    return fitted.fit.parameters


def test_the_two_entry_points_agree_on_a_fixed_sample_with_no_transformation() -> None:
    """Property: both entry points give one parameter set for one sample, to a stated relative tolerance.

    Class: a seeded 60-value sample, the `genextreme` family, no transformation, maximum likelihood. Red under a
    candidate fit that transforms the sample, fixes a location the sibling leaves free, or reorders the parameters.
    """
    sample = _sample()

    ours = fit_single_sample(sample, FAMILY, ChainSpec()).parameters

    _agree(ours, _efa_parameters(sample), RELATIVE_TOLERANCE)


def test_a_control_pair_differing_by_twice_the_tolerance_is_refused() -> None:
    """Property: the comparison refuses a pair of estimates that differ by twice the tolerance.

    Class: the sibling's own estimates with the shape moved by twice the tolerance. Red under a comparison that
    accepts any pair, which would let the agreement test above pass whatever the two fits returned.
    """
    sample = _sample()
    theirs = _efa_parameters(sample)
    moved = (theirs[0] * (1.0 + 2.0 * RELATIVE_TOLERANCE), *theirs[1:])

    with pytest.raises(AssertionError):
        _agree(fit_single_sample(sample, FAMILY, ChainSpec()).parameters, moved, RELATIVE_TOLERANCE)


def test_the_single_sample_fit_is_deterministic_and_takes_no_stream() -> None:
    """Property: two calls on one sample return identical parameters, and the function accepts no seed, generator or stream.

    Class: two calls on one input, and the function's signature. Red under a fit that draws random numbers or that
    takes a seed, generator or stream argument.
    """
    sample = _sample()

    first = fit_single_sample(sample, FAMILY, ChainSpec())
    second = fit_single_sample(sample, FAMILY, ChainSpec())

    assert first.parameters == second.parameters
    with pytest.raises(TypeError):
        fit_single_sample(sample, FAMILY, ChainSpec(), seed=1)  # type: ignore[call-arg]
    with pytest.raises(TypeError):
        fit_single_sample(sample, FAMILY, ChainSpec(), rng=np.random.default_rng(1))  # type: ignore[call-arg]
