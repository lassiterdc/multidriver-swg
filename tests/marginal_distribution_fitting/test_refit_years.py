"""Tests of the marginal refit function on a replicate year list (DR-9): the sample is the concatenated values of the years.

The sample is invented: year A holds two values, year B none and year C three. The fit is wrapped so the test sees the
sample it was handed.
"""

from __future__ import annotations

import numpy as np
import pytest

from multidriver_swg.event_occurrence_modelling.observed_occurrence import EventYears, ResamplingError
from multidriver_swg.marginal_distribution_fitting import candidate_fitting
from multidriver_swg.marginal_distribution_fitting.candidate_fitting import ChainSpec, refit_function

VALUES = np.array([1.5, 2.5, 1.0, 3.0, 4.0])
EVENT_YEARS = EventYears(("A", "A", "C", "C", "C"), ("A", "B", "C"))


def _seen(monkeypatch):
    seen = []
    real = candidate_fitting.fit_single_sample

    def spy(values, family, chain):
        seen.append(np.array(values))
        return real(values, family, chain)

    monkeypatch.setattr(candidate_fitting, "fit_single_sample", spy)
    return seen


def test_the_list_a_a_b_fits_four_values_with_a_repeated_and_differs_from_the_membership_filter(monkeypatch):
    """[A, A, B] fits A's two values twice, four values, where the membership filter fits two.

    Class: the year-list input. Killed by: a refit that drops the repeat, reduces the list to a set, or ignores the list.
    """
    seen = _seen(monkeypatch)
    refit = refit_function("gamma", ChainSpec())
    assert refit(VALUES, years=["A", "A", "B"], event_years=EVENT_YEARS) is not None
    assert refit(VALUES, years=["A", "B"], event_years=EVENT_YEARS) is not None
    assert seen[0].tolist() == [1.5, 2.5, 1.5, 2.5]
    assert seen[1].tolist() == [1.5, 2.5]


def test_without_a_year_list_the_refit_is_the_sample_fit_it_was(monkeypatch):
    """A call with no year list fits the sample as given.

    Class: the unchanged path. Killed by: a default that routes the plain call through the year list.
    """
    seen = _seen(monkeypatch)
    assert refit_function("gamma", ChainSpec())(VALUES) is not None
    assert seen[0].tolist() == VALUES.tolist()


def test_a_replicate_that_cannot_be_fitted_is_none_and_a_malformed_year_list_is_refused():
    """B alone holds no value, so its replicate gives no fit; an unknown year or a missing event-years is an error.

    Class: the failed-refit and refusal contract. Killed by: a malformed list returned as a failed refit, or an empty
    replicate that raises where the calibration counts a failed refit.
    """
    refit = refit_function("gamma", ChainSpec())
    assert refit(VALUES, years=["B", "B"], event_years=EVENT_YEARS) is None
    with pytest.raises(ResamplingError, match="'Q'"):
        refit(VALUES, years=["A", "Q"], event_years=EVENT_YEARS)
    with pytest.raises(ResamplingError, match="together"):
        refit(VALUES, years=["A"])
