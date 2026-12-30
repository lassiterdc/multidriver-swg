"""Review checks of the observed predicted tide: priority over declaration order, and the reader's refusals."""

from __future__ import annotations

import json
from pathlib import Path

import pandas as pd
import pytest

from multidriver_swg.observed_record_assembly.alignment import bounded_water_level_fill, extend_to_last_source_step
from multidriver_swg.observed_record_assembly.calendar import joint_calendar, product_calendar
from multidriver_swg.observed_record_assembly.observed_tide import ObservedTideError, read_observed_tide
from multidriver_swg.observed_record_assembly.rules import compose_pre_selection
from multidriver_swg.observed_record_assembly.source_inputs import DeliveredProduct
from multidriver_swg.run_configuration.main_configuration import (
    AssemblyProductConfiguration,
    ObservedRecordAssemblyConfiguration,
)
from tests.observed_record_assembly import test_observed_tide as fixture


def test_the_tide_follows_priority_when_the_lower_priority_product_is_declared_first() -> None:
    """The priority number, not the order the products are declared or delivered in, chooses each step's tide."""
    table = ObservedRecordAssemblyConfiguration(
        20,
        10,
        0.05,
        {
            "low": AssemblyProductConfiguration("water_level_hourly", 3, "tide.test.low"),
            "high": AssemblyProductConfiguration("water_level_hourly", 2, "tide.test.high"),
            "radar": AssemblyProductConfiguration("radar_rainfall", 1, "tide.test.radar"),
        },
    )
    radar = DeliveredProduct(
        fixture._declaration("radar", fixture.FIVE_MINUTES, {"rain_mean": "mm/h"}, ("bias_corrected",)),
        pd.DataFrame(
            {"rain_mean": [1.0], "bias_corrected": [True]},
            index=pd.DatetimeIndex([fixture.START], name="time"),
        ),
    )
    products = {
        "low": fixture._water_level([9.0, 9.0, 9.0, 9.0], [1.0, 2.0, 3.0, 4.0], "low"),
        "high": fixture._water_level([1.0, 1.0, 1.0, 1.0], [1.0, 2.0, 3.0, 4.0], "high"),
        "radar": radar,
    }

    _, _, tide = compose_pre_selection(
        products,
        table,
        fill=bounded_water_level_fill,
        end_handler=extend_to_last_source_step,
        product_calendar=product_calendar,
        joint_calendar=joint_calendar,
    )

    assert set(tide.values) == {1.0}


_SERIES = {"start": "2020-01-01T00:00:00", "step": "5min", "unit": "ft", "values": [1.0, None]}


@pytest.mark.parametrize(
    ("document", "named"),
    [
        ({"schema": 2, "tide": _SERIES}, "schema"),
        ({"schema": 1}, "'tide'"),
        ({"schema": 1, "tide": {key: value for key, value in _SERIES.items() if key != "unit"}}, "unit"),
        ({"schema": 1, "tide": {**_SERIES, "values": ["high"]}}, "values"),
        ({"schema": 1, "tide": {**_SERIES, "step": "0min"}}, "step"),
    ],
)
def test_a_malformed_tide_file_is_refused_naming_the_field(
    tmp_path: Path, document: dict[str, object], named: str
) -> None:
    """A downstream row gets `ObservedTideError` naming the field, never a partial series or a bare `KeyError`."""
    path = tmp_path / "observed_tide.json"
    path.write_text(json.dumps(document), encoding="utf-8")

    with pytest.raises(ObservedTideError, match=named):
        read_observed_tide(path)
