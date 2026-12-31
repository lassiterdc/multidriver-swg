"""A donor whose rain falls in one step, rescaled under the stretch route."""

import pandas as pd
import pytest

from multidriver_swg.timeseries_synthesis import rain
from multidriver_swg.timeseries_synthesis.decisions import DecisionRegistry
from multidriver_swg.timeseries_synthesis.rain import (
    MULTIPLIER_TIME_STRETCH,
    RainRoles,
    Rescaled,
    RescalingNotConverged,
    rescale_unit,
)


@pytest.mark.parametrize("intensity", [4.0, 8.0])
def test_a_donor_with_one_wet_step_gives_a_result_under_the_stretch_route(intensity):
    index = pd.date_range("2021-03-01", periods=3, freq="1h")
    observed = pd.DataFrame({"mm_per_hr": (0.0, 8.0, 0.0), "cell_1": (0.0, 8.0, 0.0)}, index=index)
    registry = DecisionRegistry()
    roles = RainRoles("depth_mm", "mean_2h", 2)
    rain.register_rainfall_decision(roles, "depth_mm", registry)
    selection = registry.select(rain.DECISION, MULTIPLIER_TIME_STRETCH, {"n_cutoff": 100, "rtol": 0.01, "atol": 0.1})

    result = rescale_unit(
        selection,
        targets={"depth_mm": 8.0, "mean_2h": intensity},
        observed=observed,
        max_observed_duration=pd.Timedelta(48, "hours"),
        roles=roles,
    )

    assert isinstance(result, Rescaled | RescalingNotConverged)
