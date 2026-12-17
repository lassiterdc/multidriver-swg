"""Review test for the `acceptance_policy` decision: the lag bound of `current_three_checks` has a support."""

from __future__ import annotations

import pytest

from multidriver_swg.timeseries_synthesis.acceptance import (
    ACCEPTANCE_POLICY_DECISION,
    CURRENT_THREE_CHECKS,
    AcceptanceError,
)
from multidriver_swg.timeseries_synthesis.decisions import DECISIONS

CURRENT = {
    "attempt_limit": 5,
    "rtol": 0.01,
    "atol": 0.02,
    "max_length_hours": 96.0,
    "outside_event_type": True,
    "lag_out_of_bound": False,
    "lag_bound_hours": 12.0,
}


def test_a_negative_lag_bound_of_current_three_checks_is_refused_naming_the_field():
    selection = DECISIONS.select(ACCEPTANCE_POLICY_DECISION, CURRENT_THREE_CHECKS, {**CURRENT, "lag_bound_hours": -1.0})

    with pytest.raises(AcceptanceError) as refusal:
        selection.entry.function(selection.parameters)

    assert refusal.value.field == "lag_bound_hours"
