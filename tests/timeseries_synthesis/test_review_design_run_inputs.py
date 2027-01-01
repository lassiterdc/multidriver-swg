"""Review witness of the units the return-level `RunInputs` accept."""

from __future__ import annotations

from dataclasses import replace
from pathlib import Path

import pytest

from multidriver_swg.timeseries_synthesis.design_inputs import DesignInputError
from tests.timeseries_synthesis.test_design_run_inputs import FIXED, _build


def test_a_rain_statistic_in_another_unit_than_the_patterns_is_refused_naming_both(tmp_path: Path) -> None:
    # The storm patterns are in mm/h: a level stated in in/h would be delivered as that many mm/h.
    inches = replace(FIXED, statistics=(replace(FIXED.statistics[0], unit="in/h"),))
    with pytest.raises(DesignInputError) as refused:
        _build(tmp_path, (inches,))
    assert "in/h" in str(refused.value) and "mm/h" in str(refused.value)
