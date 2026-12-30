"""Check the observed predicted tide: its file's round trip and the priority merge of two water-level products."""

from __future__ import annotations

import json
from pathlib import Path

import pandas as pd

from multidriver_swg.combined_event_identification.source_documents import SeriesDocument
from multidriver_swg.observed_record_assembly.alignment import bounded_water_level_fill, extend_to_last_source_step
from multidriver_swg.observed_record_assembly.calendar import joint_calendar, product_calendar
from multidriver_swg.observed_record_assembly.observed_tide import (
    OBSERVED_TIDE_SCHEMA,
    read_observed_tide,
    write_observed_tide,
)
from multidriver_swg.observed_record_assembly.rules import compose_pre_selection
from multidriver_swg.observed_record_assembly.source_inputs import (
    DeliveredProduct,
    GapRepresentation,
    ProductDeclaration,
    ProductIdentity,
)
from multidriver_swg.run_configuration.main_configuration import (
    AssemblyProductConfiguration,
    ObservedRecordAssemblyConfiguration,
)
from multidriver_swg.run_configuration.path_resolver import PathKey

START = pd.Timestamp("2020-01-01 00:00:00")
FIVE_MINUTES = pd.Timedelta(minutes=5)
HOUR = pd.Timedelta(hours=1)
STAMPS = pd.date_range(START, periods=4, freq=HOUR)


def _declaration(
    key: str, step: pd.Timedelta, units: dict[str, str], status: tuple[str, ...] = ()
) -> ProductDeclaration:
    """One product declaration of this test, at UTC with absent missing rows."""
    return ProductDeclaration(
        identity=ProductIdentity(PathKey.parse(f"tide.test.{key}"), "sha256:" + "a" * 64),
        step=step,
        units=units,
        status_columns=status,
        time_zone="UTC",
        gap_representation=GapRepresentation.ABSENT_ROW,
    )


def _water_level(tide: list[float | None], surge: list[float], key: str) -> DeliveredProduct:
    """One hourly water-level product with the declared level, tide and surge columns."""
    values = pd.DataFrame(
        {
            "waterlevel_ft": [float(value) for value in surge],
            "tide_ft": tide,
            "surge_ft": surge,
        },
        index=STAMPS,
    )
    declaration = _declaration(key, HOUR, {"waterlevel_ft": "ft", "tide_ft": "ft", "surge_ft": "ft"})
    return DeliveredProduct(declaration, values)


def _table() -> ObservedRecordAssemblyConfiguration:
    """The three-product table: radar rank 1, high water-level rank 2 and low water-level rank 3."""
    products = {
        "radar": AssemblyProductConfiguration("radar_rainfall", 1, "tide.test.radar"),
        "high": AssemblyProductConfiguration("water_level_hourly", 2, "tide.test.high"),
        "low": AssemblyProductConfiguration("water_level_hourly", 3, "tide.test.low"),
    }
    return ObservedRecordAssemblyConfiguration(20, 10, 0.05, products)


def test_observed_tide_file_round_trips_through_its_reader(tmp_path: Path) -> None:
    """A tide series written through `write_observed_tide` reads back equal through `read_observed_tide`."""
    tide = SeriesDocument(START, FIVE_MINUTES, "ft", (1.0, None, 2.5))
    path = tmp_path / "observed_tide.json"

    write_observed_tide(path, tide)

    assert json.loads(path.read_text(encoding="utf-8"))["schema"] == OBSERVED_TIDE_SCHEMA
    assert read_observed_tide(path) == tide


def test_observed_tide_takes_the_highest_priority_water_level_tide_at_each_step(tmp_path: Path) -> None:
    """With two water-level products, each step holds the higher-priority tide that states one, and neither missing."""
    radar_values = pd.DataFrame(
        {"rain_mean": [1.0, 2.0], "bias_corrected": [True, False]},
        index=pd.DatetimeIndex([START, START + FIVE_MINUTES], name="time"),
    )
    radar = DeliveredProduct(
        _declaration("radar", FIVE_MINUTES, {"rain_mean": "mm/h"}, ("bias_corrected",)),
        radar_values,
    )
    products = {
        "radar": radar,
        "high": _water_level([1.0, None, 2.0, None], [10.0, 20.0, 30.0, 40.0], "high"),
        "low": _water_level([9.0, 8.0, None, None], [1.0, 2.0, 3.0, 4.0], "low"),
    }

    document, _, tide = compose_pre_selection(
        products,
        _table(),
        fill=bounded_water_level_fill,
        end_handler=extend_to_last_source_step,
        product_calendar=product_calendar,
        joint_calendar=joint_calendar,
    )

    assert tide.start == START
    assert tide.step == FIVE_MINUTES
    assert tide.unit == "ft"
    assert tide.values == tuple([1.0] * 12 + [8.0] * 12 + [2.0] * 12 + [None])
    assert document.surge["high"].values[0] == 10.0
    assert document.surge["low"].values[0] == 1.0

    path = tmp_path / "observed_tide.json"
    write_observed_tide(path, tide)
    assert read_observed_tide(path) == tide
