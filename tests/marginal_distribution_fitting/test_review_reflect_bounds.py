"""The legacy bounds of the pre-refactor side, read against the old marginal cell (`_b4_selecting_marginals.py:31-32,105-127`)."""

from __future__ import annotations

import numpy as np
import pytest

from multidriver_swg.marginal_distribution_fitting.candidate_fitting import sample_minimum_bound


@pytest.mark.parametrize(
    ("statistic", "single_driver_minimum"),
    [("rain_window_depth_12h", 54.0), ("surge_peak", 2.6)],
)
def test_a_combined_events_thresholded_statistic_is_shifted_by_the_single_driver_classs_minimum(
    statistic: str, single_driver_minimum: float
) -> None:
    """The old cell shifted a combined event's rain depth and surge peak by the rain-only and surge-only minima."""
    samples = {
        "rain": {"window_depth_12h": np.asarray([54.0, 80.0])},
        "surge": {"peak": np.asarray([3.1, 2.6])},
        "combined": {"rain_window_depth_12h": np.asarray([70.0, 120.0]), "surge_peak": np.asarray([3.4, 4.0])},
    }

    assert sample_minimum_bound(samples, "combined", statistic, None, "lower").value == single_driver_minimum
