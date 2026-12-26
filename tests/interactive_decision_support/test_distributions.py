"""The distribution evaluator: its family table against both producers, and its chain against the producer's map.

The table `FAMILIES` is checked against the spellings marginal-distribution-fitting publishes and the families
event-frequency-assessment fits, so a family a producer adds fails the named test here until its row is added.
`real_space_cdf` is checked against `ChainMap.forward` of a fit of each chain kind of the producer's grid.
"""

from __future__ import annotations

import numpy as np
import pytest
from scipy import stats

from multidriver_swg.event_frequency_assessment.fit import FAMILIES as FREQUENCY_FAMILIES
from multidriver_swg.interactive_decision_support.distributions import (
    FAMILIES,
    DistributionError,
    UnknownFamilyError,
    cdf,
    pdf,
    ppf,
    real_space_cdf,
    to_fit_domain,
)
from multidriver_swg.marginal_distribution_fitting.candidate_fitting import (
    CandidateFitError,
    ChainSpec,
    fit_single_sample,
)
from multidriver_swg.marginal_distribution_fitting.vocabulary import FAMILY_VOCABULARY

SAMPLE = np.random.default_rng(20240607).gamma(3.0, 2.0, size=80) + 1.0
LOWER_BOUND = 0.5
UPPER_BOUND = float(SAMPLE.max()) + 1.0

# One chain of each kind of the producer's grid, with the record's bound for it: the reflection's upper bound, or the
# lower bound whose negation is the shift.
CHAINS = {
    "none": (ChainSpec(), None),
    "boxcox": (ChainSpec(boxcox=True), None),
    "lower": (ChainSpec(shift=-LOWER_BOUND), LOWER_BOUND),
    "lower-boxcox": (ChainSpec(shift=-LOWER_BOUND, boxcox=True), LOWER_BOUND),
    "upper": (ChainSpec(upper_bound=UPPER_BOUND), UPPER_BOUND),
    "upper-boxcox": (ChainSpec(upper_bound=UPPER_BOUND, boxcox=True), UPPER_BOUND),
}
GRID = np.linspace(float(SAMPLE.min()) - 4.0, float(SAMPLE.max()) + 4.0, 81)


def test_the_family_table_holds_exactly_the_spellings_marginal_distribution_fitting_publishes() -> None:
    assert set(FAMILIES) == set(FAMILY_VOCABULARY)
    assert len(FAMILIES) == 21
    for spelling, entry in FAMILY_VOCABULARY.items():
        assert FAMILIES[spelling].distribution is getattr(stats, entry.distribution), spelling


def test_the_family_table_holds_every_family_event_frequency_assessment_fits() -> None:
    fitted = {spelling for spellings in FREQUENCY_FAMILIES.values() for spelling in spellings}
    assert fitted == {"genextreme", "genpareto"}
    assert fitted <= set(FAMILIES)


def test_an_unknown_spelling_is_refused_naming_the_spelling_and_the_table() -> None:
    for call in (pdf, cdf, ppf):
        with pytest.raises(UnknownFamilyError, match=r"'weibull'.*distributions\.FAMILIES"):
            call("weibull", [1.0, 0.0, 1.0], [0.5])


def test_a_parameter_list_of_the_wrong_length_is_refused_naming_the_order() -> None:
    with pytest.raises(DistributionError, match=r"3 parameters \(c, loc, scale\)"):
        cdf("genextreme", [0.1, 1.0], [0.5])


def test_every_spelling_the_producer_can_fit_evaluates_as_the_fit_does() -> None:
    """The parameter order of a row is the producer's: a fit's parameters reproduce the fit's own distribution."""
    sample = SAMPLE[:40]
    points = np.linspace(float(sample.min()), float(sample.max()), 25)
    evaluated = 0
    for spelling in FAMILY_VOCABULARY:
        try:
            fit = fit_single_sample(sample, spelling, ChainSpec())
        except CandidateFitError:
            continue
        frozen = fit.chain_map.distribution
        np.testing.assert_allclose(
            cdf(spelling, fit.parameters, points), frozen.cdf(points), rtol=1e-12, err_msg=spelling
        )
        np.testing.assert_allclose(
            pdf(spelling, fit.parameters, points), frozen.pdf(points), rtol=1e-12, err_msg=spelling
        )
        probabilities = np.linspace(0.05, 0.95, 10)
        np.testing.assert_allclose(
            ppf(spelling, fit.parameters, probabilities), frozen.ppf(probabilities), rtol=1e-12, err_msg=spelling
        )
        evaluated += 1
    assert evaluated >= 15, evaluated


@pytest.mark.parametrize("kind", CHAINS)
def test_real_space_cdf_equals_the_producers_chain_map_forward(kind: str) -> None:
    spec, bound = CHAINS[kind]
    fit = fit_single_sample(SAMPLE, "norm", spec)
    interval = [fit.chain_map.interval.lower, fit.chain_map.interval.upper]
    ours = real_space_cdf(GRID, "norm", fit.parameters, spec.steps, fit.constants, bound, interval)
    np.testing.assert_allclose(ours, fit.chain_map.forward(GRID), rtol=1e-9, atol=1e-12)
    assert np.all(np.diff(ours) >= -1e-12), "increasing in the real value whatever the chain's orientation"


@pytest.mark.parametrize("kind", CHAINS)
def test_the_chain_carries_values_to_the_fit_domain_as_the_producers_map_does(kind: str) -> None:
    spec, bound = CHAINS[kind]
    fit = fit_single_sample(SAMPLE, "norm", spec)
    np.testing.assert_allclose(
        to_fit_domain(GRID, spec.steps, fit.constants, bound), fit.chain_map.to_fit_domain(GRID), equal_nan=True
    )


def _published(end: float) -> float | str:
    """An interval end in the form a record writes it: infinities as the strings `inf` and `-inf`."""
    if end == float("inf"):
        return "inf"
    return "-inf" if end == float("-inf") else end


def test_real_space_cdf_reads_the_infinite_interval_ends_a_record_writes_as_text() -> None:
    spec, bound = CHAINS["lower"]
    fit = fit_single_sample(SAMPLE, "genextreme", spec)
    ends = [fit.chain_map.interval.lower, fit.chain_map.interval.upper]
    assert float("inf") in [abs(end) for end in ends], "the fixture's interval has an infinite end"
    ours = real_space_cdf(
        GRID, "genextreme", fit.parameters, spec.steps, fit.constants, bound, [_published(e) for e in ends]
    )
    np.testing.assert_allclose(ours, fit.chain_map.forward(GRID), rtol=1e-9, atol=1e-12)


def test_a_value_outside_the_chain_domain_is_at_the_end_the_producer_puts_it() -> None:
    spec, bound = CHAINS["upper-boxcox"]
    fit = fit_single_sample(SAMPLE, "norm", spec)
    interval = [fit.chain_map.interval.lower, fit.chain_map.interval.upper]
    far = np.array([UPPER_BOUND + 50.0, -1.0e6, np.nan])
    ours = real_space_cdf(far, "norm", fit.parameters, spec.steps, fit.constants, bound, interval)
    expected = fit.chain_map.forward(far)
    np.testing.assert_allclose(ours, expected, equal_nan=True)
    assert np.isnan(ours[2]) and ours[0] == 1.0 and ours[1] == 0.0


@pytest.mark.parametrize(
    ("chain", "constants", "bound", "message"),
    [
        (["rotate"], {}, None, "rotate"),
        (["standardize"], {"mean": 1.0}, None, "'std'"),
        (["boxcox"], {"boxcox_exponent": 0.5}, None, "'boxcox_shift'"),
        (["shift"], {}, None, "bound"),
        (["reflect", "shift"], {}, 1.0, "one bound"),
    ],
)
def test_a_chain_the_record_cannot_support_is_refused_naming_what_is_missing(
    chain: list[str], constants: dict[str, float], bound: float | None, message: str
) -> None:
    with pytest.raises(DistributionError, match=message):
        to_fit_domain([1.0, 2.0], chain, constants, bound)
