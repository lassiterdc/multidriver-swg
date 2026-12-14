"""Tests of the vendored empirical primitives: stored reference values per named convention, and the tie rules."""

from __future__ import annotations

import numpy as np
import pytest

from multidriver_swg.event_frequency_assessment.empirical import (
    EmpiricalError,
    calculate_positions,
    empirical_cdf,
)

# A sample whose values are distinct and not in ascending order, so the positions show both the rank of each
# value and that the answer comes back in the input's own order.
SAMPLE = np.array([2.0, 5.0, 1.0, 9.0, 3.5])

# The flood toolkit's own answers for SAMPLE, stored per named convention: Weibull (0, 0), Gringorten
# (0.44, 0.44) and Cunnane (0.4, 0.4).
CONVENTIONS = [
    ("weibull", 0.0, 0.0, [0.3333333333333333, 0.6666666666666666, 0.16666666666666666, 0.8333333333333334, 0.5]),
    (
        "gringorten",
        0.44,
        0.44,
        [
            0.30468750000000006,
            0.6953125000000001,
            0.10937500000000003,
            0.8906250000000001,
            0.5000000000000001,
        ],
    ),
    (
        "cunnane",
        0.4,
        0.4,
        [
            0.30769230769230776,
            0.6923076923076924,
            0.11538461538461539,
            0.8846153846153847,
            0.5000000000000001,
        ],
    ),
]

TIED = np.array([1.0, 1.0, 3.0])


@pytest.mark.parametrize(("convention", "alpha", "beta", "expected"), CONVENTIONS, ids=[row[0] for row in CONVENTIONS])
def test_positions_equal_the_stored_values_of_each_named_convention(
    convention: str, alpha: float, beta: float, expected: list[float]
) -> None:
    """Property: the positions equal the flood toolkit's stored answers for each named `(alpha, beta)`.

    Class: a convention whose parameters reach the ranks in the wrong order or with a wrong denominator.
    Why it is required: the figures the system reports are read against these positions.
    What kills it: a formula that swaps alpha and beta, or that divides by `n + 1` alone.
    Second correct implementation: any expression of (i - alpha) / (n + 1 - alpha - beta).
    """
    assert calculate_positions(SAMPLE, alpha, beta).tolist() == expected, convention


def test_positions_without_a_convention_are_refused() -> None:
    """Property: a call that states no `alpha`, or no `beta`, raises TypeError.

    Class: a defaulted convention, which ranks a sample against a choice the operator never made.
    Why it is required: the run's record names the convention it fitted against.
    What kills it: giving either parameter a default.
    Second correct implementation: a keyword-only signature, which refuses an omitted argument the same way.
    """
    with pytest.raises(TypeError):
        calculate_positions(SAMPLE)  # type: ignore[call-arg]
    with pytest.raises(TypeError):
        calculate_positions(SAMPLE, 0.0)  # type: ignore[call-arg]


def test_positions_refuse_a_nan_the_caller_did_not_fill() -> None:
    """Property: a NaN in the sample is refused, naming the count, unless a fill is given.

    Class: a silent drop or a silent NaN, either of which reports a figure for a sample of another size.
    Why it is required: the toolkit refuses it too, and a fill is the caller's stated choice.
    What kills it: passing NaN through to the ranks.
    Second correct implementation: a refusal that names the sample size instead of the count.
    """
    with pytest.raises(EmpiricalError, match="NaN"):
        calculate_positions(np.array([1.0, np.nan]), 0.0, 0.0)


def test_positions_fill_every_nan_and_give_the_filled_entries_one_position() -> None:
    """Property: a filled NaN is ranked as its fill value, and the filled entries share the largest of their positions.

    Class: a fill whose substituted entries keep the separate positions their ranks gave them.
    Why it is required: the toolkit's arm does exactly this, so a fit reads a filled sample the way it read one.
    What kills it: filling without the final assignment, which would leave 0.4 and 0.6 where one position belongs.
    Second correct implementation: computing the maximum over the same mask.
    """
    filled = calculate_positions(np.array([1.0, np.nan, np.nan, 4.0]), 0.0, 0.0, fillna_val=2.0)
    assert filled.tolist() == [0.2, 0.6, 0.6, 0.8]


def test_the_empirical_cdf_averages_a_tie_group() -> None:
    """Property: under `average` every member of a tie group takes the group's mean position.

    Class: a tie reduced to its first, its last, or to one position per member as they come.
    Why it is required: a sample of two equal events is one observation ranked twice.
    What kills it: returning the raw positions, which give 0.25 and 0.5 to the pair.
    Second correct implementation: averaging the sorted ranks of the group.
    """
    assert empirical_cdf(TIED, 0.0, 0.0, "average").tolist() == [0.375, 0.375, 0.75]


def test_the_empirical_cdf_keeps_one_position_per_tie_group() -> None:
    """Property: under `max` every member of a tie group takes its first occupant's ascending position.

    Class: a duplicate reduction that keeps the last row, or the mean.
    Why it is required: this is the flood toolkit's reduction, which the legacy figures rest on.
    What kills it: taking the maximum position of the group, which is 0.5 here and not 0.25.
    Second correct implementation: a groupby that keeps the first index of each value.
    """
    assert empirical_cdf(TIED, 0.0, 0.0, "max").tolist() == [0.25, 0.25, 0.75]


def test_the_empirical_cdf_refuses_a_tie_rule_it_does_not_name() -> None:
    """Property: a tie rule outside the two is refused, naming the rules.

    Class: a defaulted rule, which silently picks a reduction the operator never stated.
    Why it is required: a figure computed under an unstated reduction cannot be read back.
    What kills it: falling through to one of the two branches for any other text.
    Second correct implementation: a refusal that names only the offending value.
    """
    with pytest.raises(EmpiricalError, match="min"):
        empirical_cdf(TIED, 0.0, 0.0, "min")
