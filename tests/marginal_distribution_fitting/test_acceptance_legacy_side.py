"""The pre-refactor side of the coverage-refusals pair keeps the legacy accumulation of accounted statistics."""

from __future__ import annotations

from multidriver_swg.marginal_distribution_fitting.acceptance import legacy_coverage_warning


def test_a_statistic_two_selected_names_contain_is_listed_once_per_name_in_the_legacy_warning() -> None:
    """Property: the legacy warning lists a statistic once for each selected name that contains it.

    Class: statistics `rain` and `surge_peak`, selected names `c.rain.gamma.identity` and `c.rain.norm.identity`.
    Red under a side that lists each accounted statistic once, as the legacy accumulation does not.
    """
    warning = legacy_coverage_warning("c", ["rain", "surge_peak"], ["c.rain.gamma.identity", "c.rain.norm.identity"])

    assert warning is not None
    assert "Non-modeled variables: ['surge_peak']" in warning
    assert "Modeled variables: ['rain', 'rain']" in warning
