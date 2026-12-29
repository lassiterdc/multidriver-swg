"""Tests of `publication_from_synthesis`: the adapter from a synthesis run's `SynthesisOutputs` to a publication.

The adapter places `outputs.statistics` in group `tables/statistics` as a `Table` carrying
`outputs.statistics_column_attrs`, places `outputs.series` as the root dataset, and reads no diagnostic value.
Every fixture is built by the producer's own builders (`publish`) and every expected value is decided from the fixture.
"""

from __future__ import annotations

from pathlib import Path

import numpy as np
import pandas as pd
import pytest
import xarray as xr

from multidriver_swg.boundary_condition_output import publication_from_synthesis
from multidriver_swg.boundary_condition_output.container import NetCDF4Container
from multidriver_swg.boundary_condition_output.tables import Table, read_table
from multidriver_swg.boundary_condition_output.writer import GateInputs, Publication, write_file
from multidriver_swg.timeseries_synthesis import forms
from multidriver_swg.timeseries_synthesis.candidate_table import (
    ASSIGNED,
    CandidateRow,
    ReplayToken,
    StatisticRecord,
)
from multidriver_swg.timeseries_synthesis.candidate_table import read_table as parse_statistics_rows
from multidriver_swg.timeseries_synthesis.publisher import DiagnosticEntry, PublishedEvent, publish

PROVENANCE = {"provenance_record_id": "prov-1", "provenance_record_sha256": "ab" * 32}
HOUR = pd.Timedelta(hours=1)
UNITS = {"rainfall_depth": "mm", "peak_intensity": "mm/h"}
INPUTS = GateInputs(occurrence_record={"n_synthetic_years": 1}, route_side="current")


def _event(key: str, steps: int, level: float, attribute: str | None = None) -> PublishedEvent:
    index = pd.TimedeltaIndex([HOUR * position for position in range(steps)], name="time")
    attributes = {} if attribute is None else {"vertical_datum": attribute}
    return PublishedEvent(
        key,
        forms.COASTAL_ONLY_CONSTANT,
        "absolute",
        pd.DataFrame({"boundary": np.full(steps, level)}, index=index),
        attributes,
    )


def _row(index: int, key: str) -> CandidateRow:
    return CandidateRow(
        event_form=forms.COASTAL_ONLY_CONSTANT,
        arm="absolute",
        candidate_outcome=ASSIGNED,
        event_type="surge",
        candidate_index=index,
        emission_identity=key,
        statistics={"rainfall_depth": StatisticRecord(4.0, 3.5)},
        token=ReplayToken("none"),
        **PROVENANCE,
    )


def _outputs(diagnostic: bool = False):
    entries = (
        [
            DiagnosticEntry(
                ordinal=1,
                entry_kind="composition",
                event_type="surge",
                candidate_index=0,
                executed_position=1,
                passed=True,
                route_names={"rain": "legacy_two_search"},
            )
        ]
        if diagnostic
        else []
    )
    return publish(
        [_event("surge_3_0", 5, 1.5, "NAVD88"), _event("surge_3_1", 2, 2.5)],
        [_row(0, "surge_3_0"), _row(1, "surge_3_1")],
        UNITS,
        diagnostic_record=diagnostic,
        diagnostic_entries=entries,
        dataset_attributes={"scenario_id": "s1"},
    )


def test_the_adapter_places_the_statistics_table_in_its_group_and_the_series_as_the_root() -> None:
    """The publication holds `outputs.statistics` as group `tables/statistics` with its column attributes, and
    `outputs.series` as the root dataset; the diagnostic frame is never a group of the publication."""
    outputs = _outputs(diagnostic=True)
    assert outputs.diagnostic is not None

    publication = publication_from_synthesis(outputs, INPUTS)

    assert isinstance(publication, Publication)
    assert publication.kind == "generated_series"
    assert publication.inputs is INPUTS
    assert publication.dataset.equals(outputs.series)
    assert set(publication.tables) == {"statistics"}
    assert "diagnostic" not in publication.tables
    table = publication.tables["statistics"]
    assert isinstance(table, Table)
    assert table.frame.equals(outputs.statistics)
    assert table.column_attrs == outputs.statistics_column_attrs
    assert table.column_attrs["rainfall_depth__realized"] == {"units": "mm"}
    assert set(publication.nullable) == {
        column for column in outputs.statistics.columns if outputs.statistics[column].dtype == object
    }


def test_with_no_inputs_the_publication_carries_the_current_side_and_no_occurrence_record() -> None:
    """`publication_from_synthesis(outputs)` alone builds the same publication with the inert row inputs."""
    outputs = _outputs()
    publication = publication_from_synthesis(outputs)
    assert publication.inputs.occurrence_record is None
    assert publication.inputs.route_side == "current"
    assert publication.dataset.equals(outputs.series)
    assert set(publication.tables) == {"statistics"}


def test_further_tables_are_added_but_the_statistics_table_is_never_overridden() -> None:
    """A caller adds the occurrence and slot tables; a `tables` argument naming `statistics` is refused."""
    outputs = _outputs()
    slots = pd.DataFrame({"event_type": ["surge", "surge"], "year": [3, 3], "event_number": [0, 1]})
    publication = publication_from_synthesis(outputs, INPUTS, tables={"slots": slots})
    assert set(publication.tables) == {"statistics", "slots"}
    assert publication.tables["statistics"].frame.equals(outputs.statistics)
    with pytest.raises(ValueError, match="statistics"):
        publication_from_synthesis(outputs, INPUTS, tables={"statistics": slots})


def test_a_value_that_is_not_synthesis_outputs_is_refused() -> None:
    with pytest.raises(TypeError, match="SynthesisOutputs"):
        publication_from_synthesis({"series": None})  # type: ignore[arg-type]


def test_the_published_file_opens_with_the_reference_reader_and_holds_the_series_and_the_statistics(
    tmp_path: Path,
) -> None:
    """Written through the publication writer, the file opens as the series root plus group `tables/statistics`,
    the same values and column attributes, and no diagnostic group."""
    outputs = _outputs(diagnostic=True)
    publication = publication_from_synthesis(
        outputs,
        INPUTS,
        tables={"slots": pd.DataFrame({"event_type": ["surge", "surge"], "year": [3, 3], "event_number": [0, 1]})},
    )
    destination = tmp_path / "boundary_conditions.nc"

    write_file(publication, destination, NetCDF4Container())

    with xr.open_dataset(destination, engine="netcdf4") as opened:
        root = opened.load()
    assert root.equals(outputs.series)
    with xr.open_dataset(destination, engine="netcdf4") as opened:
        assert "diagnostic" not in {str(name).split("/")[1] for name in opened.data_vars if "/" in str(name)}
    assert parse_statistics_rows(read_table(destination, "statistics")) == parse_statistics_rows(outputs.statistics)
    slots = read_table(destination, "slots")
    assert slots["event_number"].tolist() == [0, 1]
