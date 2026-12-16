"""The count assertion: a series and its statistics table each fill exactly the slots the publication carries.

Class: NEW CAPABILITY. `counts` does not exist on the pre-change tree, so a pre-change run is a collection error; each
test instead names the plausible wrong implementation it is red under.

The gate is exercised through `publish` with a check table that requires only the count check, so a refusal here is the
count's and not another check's.
"""

from __future__ import annotations

from pathlib import Path

import numpy as np
import pandas as pd
import pytest
import xarray as xr

from multidriver_swg.boundary_condition_output import gate
from multidriver_swg.boundary_condition_output.container import NetCDF4Container
from multidriver_swg.boundary_condition_output.counts import CountRefusal, assert_counts, check_counts
from multidriver_swg.boundary_condition_output.tables import read_table
from multidriver_swg.boundary_condition_output.writer import GateInputs, Publication

CONTAINER = NetCDF4Container()
INPUTS = GateInputs(occurrence_record={"n_synthetic_years": 1}, route_side="current")
SLOTS = [("rain", 0, 1), ("rain", 0, 2), ("surge", 0, 1)]


def keys(rows: list[tuple[str, int, int]]) -> pd.DataFrame:
    return pd.DataFrame(
        {
            "event_type": pd.Series([row[0] for row in rows], dtype=object),
            "year": np.array([row[1] for row in rows], dtype="int64"),
            "event_number": np.array([row[2] for row in rows], dtype="int64"),
        }
    )


def build(
    series: list[tuple[str, int, int]] = SLOTS,
    statistics: list[tuple[str, int, int]] | None = None,
    slots: list[tuple[str, int, int]] | None = SLOTS,
) -> Publication:
    """A generated-series publication whose series, statistics and slot tables carry the given keys."""
    frame = keys(series)
    dataset = xr.Dataset(
        {"depth": (("event",), np.arange(len(series), dtype="float64"))},
        coords={column: ("event", frame[column].to_numpy()) for column in frame.columns},
    )
    stats = keys(series if statistics is None else statistics).assign(depth=1.0)
    tables: dict[str, pd.DataFrame] = {"statistics": stats}
    if slots is not None:
        tables["slots"] = keys(slots)
    return Publication(dataset, tables, kind="generated_series", inputs=INPUTS)


@pytest.fixture(autouse=True)
def count_only_table(tmp_path_factory: pytest.TempPathFactory, monkeypatch: pytest.MonkeyPatch) -> None:
    """Point the gate at a check table requiring the count check alone."""
    table = tmp_path_factory.mktemp("checks") / "checks.toml"
    table.write_text(
        '[kinds.generated_series]\nrequired = ["count"]\n\n'
        '[checks.count]\nfunction = "multidriver_swg.boundary_condition_output.counts:check_counts"\n',
        encoding="utf-8",
    )
    monkeypatch.setattr(gate, "CHECKS_PATH", table)


FAULTS = {
    "missing_slot": [("rain", 0, 1), ("surge", 0, 1)],
    "extra_event": [*SLOTS, ("surge", 0, 2)],
    "repeated_key": [*SLOTS, ("rain", 0, 2)],
    "numbering_gap": [("rain", 0, 1), ("rain", 0, 3), ("surge", 0, 1)],
}


@pytest.mark.parametrize("fault", sorted(FAULTS))
def test_publish_refuses_each_fault_in_the_series_and_leaves_no_destination(tmp_path: Path, fault: str) -> None:
    """A missing slot, an extra event, a repeated key and a numbering gap are each refused and nothing is published.

    Killed by: comparing totals (the legacy integer comparison), which passes an extra event that offsets a missing one,
    and by a check that runs after the write.
    """
    destination = tmp_path / "series.nc"
    slots = FAULTS[fault] if fault == "numbering_gap" else SLOTS
    with pytest.raises(CountRefusal, match="series") as refusal:
        gate.publish(build(series=FAULTS[fault], statistics=slots, slots=slots), destination, CONTAINER)

    assert refusal.value.findings
    assert list(tmp_path.iterdir()) == []


def test_a_fault_in_the_statistics_table_alone_is_refused_naming_it(tmp_path: Path) -> None:
    """The statistics table is counted as well as the series: a table missing a slot is refused, naming the table.

    Killed by: asserting the counts of the series only.
    """
    with pytest.raises(CountRefusal, match="statistics table") as refusal:
        gate.publish(build(statistics=FAULTS["missing_slot"]), tmp_path / "series.nc", CONTAINER)

    assert any("rain year 0 number 2" in finding for finding in refusal.value.findings)


def test_an_equal_total_with_the_wrong_keys_is_refused() -> None:
    """Three events fill three slots by number, but not these slots: the keys, not the totals, are compared.

    Killed by: comparing `len(events) == len(slots)`.
    """
    swapped = [("rain", 0, 1), ("rain", 0, 2), ("compound", 0, 1)]
    with pytest.raises(CountRefusal, match="slot with no event: surge year 0 number 1"):
        assert_counts(build(series=swapped, statistics=SLOTS), keys(SLOTS))


def test_a_series_without_event_key_coordinates_is_refused_not_counted_as_empty() -> None:
    """A series that lacks one of the three key coordinates is refused, naming it.

    Killed by: reading the keys from the events left after dropping missing values, so a series missing its keys passes.
    """
    publication = build()
    stripped = Publication(
        publication.dataset.drop_vars("year"), publication.tables, kind=publication.kind, inputs=INPUTS
    )
    with pytest.raises(CountRefusal, match="no event-key coordinate year"):
        check_counts(stripped, INPUTS)


def test_a_generated_series_without_a_slots_group_is_refused(tmp_path: Path) -> None:
    """A generated-series publication that carries no `slots` table is refused rather than counted against nothing.

    Killed by: skipping the assertion when the slot table is absent.
    """
    destination = tmp_path / "series.nc"
    with pytest.raises(CountRefusal, match="tables/slots"):
        gate.publish(build(slots=None), destination, CONTAINER)

    assert not destination.exists()


def test_a_clean_publication_publishes_once_and_reads_back(tmp_path: Path) -> None:
    """Control: a series and statistics table that fill the slots exactly are written and read back with their keys.

    Killed by: a count check that refuses every publication.
    """
    destination = tmp_path / "series.nc"
    gate.publish(build(), destination, CONTAINER)

    statistics = read_table(destination, "statistics")
    assert list(zip(statistics["event_type"], statistics["year"], statistics["event_number"], strict=True)) == SLOTS
    with xr.open_dataset(destination, engine="netcdf4") as root:
        assert root["event_number"].to_numpy().tolist() == [1, 2, 1]
    assert [path.name for path in tmp_path.iterdir()] == ["series.nc"]
