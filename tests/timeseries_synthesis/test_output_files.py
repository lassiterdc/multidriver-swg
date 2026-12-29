"""Tests of the synthesis files' one writer and one reader: the series, the statistics table and the diagnostic record.

Every fixture is invented from `publisher`'s own builders (`publish` with two `PublishedEvent`s of different lengths,
a diagnostic record holding a skip and an attempt) and every expectation is stated from the file contract:

- two events of different lengths round trip with their units and attributes;
- a malformed series, statistics table or diagnostic record is refused by the reader naming the file and the field,
  and the writers refuse a malformed value before any file is written.
"""

from __future__ import annotations

from pathlib import Path

import numpy as np
import pandas as pd
import pytest
import xarray as xr

from multidriver_swg.boundary_condition_output.container import NetCDF4Container
from multidriver_swg.boundary_condition_output.tables import Table
from multidriver_swg.boundary_condition_output.writer import GateInputs, Publication, write_file
from multidriver_swg.timeseries_synthesis import forms
from multidriver_swg.timeseries_synthesis.candidate_table import (
    ASSIGNED,
    REJECTED,
    CandidateRow,
    ReplayToken,
    StatisticRecord,
    StatisticsTable,
    build_table,
)
from multidriver_swg.timeseries_synthesis.output_files import (
    SynthesisFileError,
    read_diagnostic,
    read_series,
    read_statistics,
    series_by_event,
    write_diagnostic,
    write_series,
    write_statistics,
)
from multidriver_swg.timeseries_synthesis.publisher import (
    DiagnosticEntry,
    PublishedEvent,
    build_diagnostic,
    publish,
)

PROVENANCE = {"provenance_record_id": "prov-1", "provenance_record_sha256": "ab" * 32}
HOUR = pd.Timedelta(hours=1)
UNITS = {"rainfall_depth": "mm", "peak_intensity": "mm/h"}
INPUTS = GateInputs(occurrence_record=None, route_side="current")


def _index(steps: int, step: pd.Timedelta = HOUR) -> pd.TimedeltaIndex:
    return pd.TimedeltaIndex([step * position for position in range(steps)], name="time")


def _event(key: str, steps: int, level: float, attribute: str | None = None) -> PublishedEvent:
    forcing = pd.DataFrame({"boundary": np.full(steps, level)}, index=_index(steps))
    attributes = {} if attribute is None else {"vertical_datum": attribute}
    return PublishedEvent(key, forms.COASTAL_ONLY_CONSTANT, "absolute", forcing, attributes)


def _rain_event(key: str, steps: int) -> PublishedEvent:
    """A rainfall-bearing event: two published variables on its one elapsed dimension."""
    forcing = pd.DataFrame(
        {"rainfall": np.arange(1.0, steps + 1.0), "boundary": np.full(steps, 0.5)}, index=_index(steps)
    )
    return PublishedEvent(key, forms.RAINFALL_CONSTANT_BOUNDARY, "absolute", forcing, {"elevation_meaning": "absolute"})


def _assigned(
    index: int, key: str, statistic: float | None = None, form: str = forms.COASTAL_ONLY_CONSTANT
) -> CandidateRow:
    statistics = {} if statistic is None else {"rainfall_depth": StatisticRecord(statistic, statistic)}
    return CandidateRow(
        event_form=form,
        arm="absolute",
        candidate_outcome=ASSIGNED,
        event_type="surge",
        candidate_index=index,
        emission_identity=key,
        statistics=statistics,
        token=ReplayToken("none"),
        **PROVENANCE,
    )


def _rejected(index: int) -> CandidateRow:
    return CandidateRow(
        event_form=forms.COASTAL_ONLY_CONSTANT,
        arm="absolute",
        candidate_outcome=REJECTED,
        event_type="surge",
        candidate_index=index,
        candidate_reason="no_valid_attempt",
        terminal_reason="attainment_missed",
        token=ReplayToken("none"),
        **PROVENANCE,
    )


def _outputs(diagnostic: bool = False):
    events = [_event("surge_3_0", 5, 1.5, "NAVD88"), _event("surge_3_1", 2, 2.5)]
    rows = [_assigned(0, "surge_3_0", 4.0), _assigned(1, "surge_3_1"), _rejected(2)]
    entries = (
        [
            DiagnosticEntry(ordinal=1, entry_kind="skip", event_type="surge", candidate_index=0, driver="rain"),
            DiagnosticEntry(
                ordinal=2,
                entry_kind="composition",
                event_type="surge",
                candidate_index=0,
                executed_position=1,
                passed=True,
                route_names={"rain": "legacy_two_search"},
                units={"donor": "rain_0_1"},
                draws={"seed": 11},
                window_extent={"start": 0.0, "end": 4.0},
                rescaling_iterations=2,
                tolerance_reached=0.01,
            ),
        ]
        if diagnostic
        else []
    )
    return publish(
        events,
        rows,
        UNITS,
        diagnostic_record=diagnostic,
        diagnostic_entries=entries,
        dataset_attributes={"scenario_id": "s1"},
    )


# --- round trips -----------------------------------------------------------------------------------------------------


def test_two_events_of_different_lengths_round_trip_with_their_units_and_attributes(tmp_path: Path) -> None:
    """A `SynthesisOutputs` of a five-step and a two-step event survives writing and reading whole.

    Class: round trip. Killed by: sharing one time dimension between events, dropping a variable's attributes or
    converting the elapsed coordinate to something other than elapsed time.
    """
    outputs = _outputs()
    series_path = tmp_path / "synthetic_forcing.nc"
    statistics_path = tmp_path / "synthesis_statistics.nc"

    write_series(outputs.series, series_path)
    write_statistics(StatisticsTable(outputs.statistics, outputs.statistics_column_attrs), statistics_path)

    series = read_series(series_path)
    table = read_statistics(statistics_path)
    assert series.equals(outputs.series)
    assert series["surge_3_0__boundary"].shape == (5,)
    assert series["surge_3_1__boundary"].shape == (2,)
    assert series["surge_3_0__boundary"].attrs["vertical_datum"] == "NAVD88"
    assert series["surge_3_1__boundary"].attrs["not_applicable"] == "rainfall,tide,ntr,mean_sea_level_term"
    assert series.attrs["scenario_id"] == "s1"
    assert table.frame.equals(outputs.statistics)
    assert table.column_attrs == outputs.statistics_column_attrs
    assert table.column_attrs["rainfall_depth__realized"] == {"units": "mm"}
    by_event = series_by_event(series)
    assert list(by_event) == ["surge_3_0", "surge_3_1"]
    assert by_event["surge_3_1"]["boundary"][1].tolist() == [2.5, 2.5]
    assert by_event["surge_3_0"]["boundary"][0].tolist() == [
        pd.Timedelta(0),
        HOUR,
        2 * HOUR,
        3 * HOUR,
        4 * HOUR,
    ]


def test_an_event_with_two_variables_keeps_both_on_its_one_elapsed_coordinate(tmp_path: Path) -> None:
    """A rainfall-bearing event's two published variables round trip under one event key."""
    outputs = publish(
        [_rain_event("rain_0_1", 3)],
        [_assigned(0, "rain_0_1", 6.0, forms.RAINFALL_CONSTANT_BOUNDARY)],
        UNITS,
    )
    path = tmp_path / "synthetic_forcing.nc"
    write_series(outputs.series, path)
    series = read_series(path)
    assert series.equals(outputs.series)
    by_event = series_by_event(series)
    assert set(by_event["rain_0_1"]) == {"rainfall", "boundary"}
    assert by_event["rain_0_1"]["rainfall"][1].tolist() == [1.0, 2.0, 3.0]


def test_the_diagnostic_record_round_trips_with_its_skips_attempts_and_nullable_boolean(tmp_path: Path) -> None:
    """The diagnostic frame survives writing and reading with its integer, boolean, number and text columns.

    Class: round trip with nulls. Killed by: storing the nullable boolean as text, or returning float where the frame
    held a nullable integer.
    """
    outputs = _outputs(diagnostic=True)
    assert outputs.diagnostic is not None
    path = tmp_path / "synthesis_diagnostic.nc"

    write_diagnostic(outputs.diagnostic, path)
    record = read_diagnostic(path)

    assert record.equals(outputs.diagnostic)
    assert record.loc[0, "passed"] is pd.NA and record.loc[1, "passed"] == True  # noqa: E712 -- nullable boolean
    assert str(record["candidate_index"].dtype) == "Int64"
    assert str(record["passed"].dtype) == "boolean"


def test_an_empty_diagnostic_record_round_trips_with_its_columns(tmp_path: Path) -> None:
    """A diagnostic record with no entry round trips with every column and its dtype."""
    frame = build_diagnostic([])
    path = tmp_path / "synthesis_diagnostic.nc"
    write_diagnostic(frame, path)
    assert read_diagnostic(path).equals(frame)


# --- refusals of a malformed file ------------------------------------------------------------------------------------


def _raw_statistics(path: Path, frame: pd.DataFrame) -> None:
    """A statistics file written without the synthesis writer's own refusals, to test the reader on the damaged table."""
    text_columns = [column for column in frame.columns if frame[column].dtype == object]
    write_file(
        Publication(xr.Dataset(), {"statistics": Table(frame)}, text_columns, kind="k", inputs=INPUTS),
        path,
        NetCDF4Container(),
    )


def test_a_statistics_table_missing_a_required_column_is_refused_naming_the_column(tmp_path: Path) -> None:
    path = tmp_path / "synthesis_statistics.nc"
    frame = _outputs().statistics.drop(columns=["provenance_record_sha256"])
    _raw_statistics(path, frame)
    with pytest.raises(SynthesisFileError, match=r"synthesis_statistics\.nc.*provenance_record_sha256"):
        read_statistics(path)


def test_a_statistics_table_with_an_unknown_replay_token_schema_is_refused_naming_the_field(tmp_path: Path) -> None:
    path = tmp_path / "synthesis_statistics.nc"
    frame = _outputs().statistics.copy()
    frame["replay_token"] = '{"token_schema": 99}'
    _raw_statistics(path, frame)
    with pytest.raises(SynthesisFileError, match=r"synthesis_statistics\.nc.*token_schema"):
        read_statistics(path)


def test_a_statistics_column_holding_a_non_integral_number_is_refused_naming_the_column(tmp_path: Path) -> None:
    path = tmp_path / "synthesis_statistics.nc"
    frame = _outputs().statistics.copy()
    frame["rain_skip_count"] = frame["rain_skip_count"].astype("float64")
    frame.loc[0, "rain_skip_count"] = 1.5
    text_columns = [column for column in frame.columns if frame[column].dtype == object]
    write_file(
        Publication(xr.Dataset(), {"statistics": Table(frame)}, text_columns, kind="k", inputs=INPUTS),
        path,
        NetCDF4Container(),
    )
    with pytest.raises(SynthesisFileError, match=r"synthesis_statistics\.nc.*rain_skip_count"):
        read_statistics(path)


def test_a_diagnostic_record_missing_a_column_is_refused_naming_the_column(tmp_path: Path) -> None:
    outputs = _outputs(diagnostic=True)
    assert outputs.diagnostic is not None
    path = tmp_path / "synthesis_diagnostic.nc"
    frame = outputs.diagnostic.drop(columns=["tide_offset"]).assign(
        passed=outputs.diagnostic["passed"].astype("float64")
    )
    text_columns = [column for column in frame.columns if frame[column].dtype == object]
    write_file(
        Publication(xr.Dataset(), {"diagnostic": Table(frame)}, text_columns, kind="k", inputs=INPUTS),
        path,
        NetCDF4Container(),
    )
    with pytest.raises(SynthesisFileError, match=r"synthesis_diagnostic\.nc.*tide_offset"):
        read_diagnostic(path)


def _raw_series(path: Path, dataset: xr.Dataset) -> None:
    """A series dataset written directly with xarray, to test the reader on a damaged series."""
    dataset.to_netcdf(path, engine="netcdf4", format="NETCDF4")


@pytest.mark.parametrize(
    ("dataset", "expected"),
    [
        (
            xr.Dataset(
                {"plain": (("time",), [1.0, 2.0])},
                coords={"time": pd.to_timedelta([0, 3600], unit="s")},
            ),
            r"plain.*field 'variable'",
        ),
        (
            xr.Dataset(
                {
                    "K__v": (
                        ("a", "b"),
                        np.ones((2, 2)),
                        {"event_key": "K", "variable": "v"},
                    )
                },
                coords={
                    "a": pd.to_timedelta([0, 3600], unit="s"),
                    "b": pd.to_timedelta([0, 3600], unit="s"),
                },
            ),
            r"K__v.*2 dimensions",
        ),
        (
            xr.Dataset({"K__v": (("time__K",), [1.0, 2.0], {"event_key": "K", "variable": "v"})}),
            r"time__K.*no elapsed-time coordinate",
        ),
        (
            xr.Dataset(
                {
                    "K__v": (
                        ("time__K",),
                        np.array([], dtype="float64"),
                        {"event_key": "K", "variable": "v"},
                    )
                },
                coords={"time__K": pd.to_timedelta([], unit="s")},
            ),
            r"event 'K' variable 'v' with 0 value\(s\) for 0 elapsed stamp\(s\)",
        ),
        (
            xr.Dataset(
                {"K__v": (("time__K",), [1.0, 2.0, 3.0], {"event_key": "K", "variable": "v"})},
                coords={"time__K": pd.to_timedelta([0, 3600, 9000], unit="s")},
            ),
            r"K.*non-uniform step.*time__K",
        ),
    ],
)
def test_a_malformed_series_is_refused_naming_the_file_and_the_field(
    tmp_path: Path, dataset: xr.Dataset, expected: str
) -> None:
    path = tmp_path / "synthetic_forcing.nc"
    _raw_series(path, dataset)
    with pytest.raises(SynthesisFileError, match=r"synthetic_forcing\.nc.*" + expected):
        read_series(path)


def test_two_variables_of_one_event_on_different_elapsed_coordinates_are_refused(tmp_path: Path) -> None:
    dataset = xr.Dataset(
        {
            "K__a": (("time__K",), [1.0, 2.0], {"event_key": "K", "variable": "a"}),
            "K__b": (("time__K2",), [1.0, 2.0, 3.0], {"event_key": "K", "variable": "b"}),
        },
        coords={
            "time__K": pd.to_timedelta([0, 3600], unit="s"),
            "time__K2": pd.to_timedelta([0, 3600, 7200], unit="s"),
        },
    )
    path = tmp_path / "synthetic_forcing.nc"
    _raw_series(path, dataset)
    with pytest.raises(SynthesisFileError, match=r"synthetic_forcing\.nc.*event 'K'.*different elapsed coordinates"):
        read_series(path)


def test_a_repeated_variable_of_one_event_is_refused_naming_the_variable_and_event(tmp_path: Path) -> None:
    dataset = xr.Dataset(
        {"K__a": (("time__K",), [1.0, 2.0], {"event_key": "K", "variable": "v"})},
        coords={"time__K": pd.to_timedelta([0, 3600], unit="s")},
    )
    # Two data variables both carrying the attribute pair of one event and variable: rename the second to collide.
    dataset["K__b"] = xr.Variable(("time__K",), [3.0, 4.0], {"event_key": "K", "variable": "v"})
    path = tmp_path / "synthetic_forcing.nc"
    _raw_series(path, dataset)
    with pytest.raises(SynthesisFileError, match=r"synthetic_forcing\.nc.*repeats variable 'v'.*event 'K'"):
        read_series(path)


@pytest.mark.parametrize("name", ["synthesis_statistics.nc", "synthetic_forcing.nc", "synthesis_diagnostic.nc"])
def test_an_unreadable_or_missing_file_is_refused_naming_it(tmp_path: Path, name: str) -> None:
    reader = {
        "synthesis_statistics.nc": read_statistics,
        "synthetic_forcing.nc": read_series,
        "synthesis_diagnostic.nc": read_diagnostic,
    }[name]
    unreadable = tmp_path / name
    unreadable.write_bytes(b"this is not a netCDF-4 file")
    with pytest.raises(SynthesisFileError, match=name.replace(".", r"\.") + r".*cannot be read"):
        reader(unreadable)
    with pytest.raises(SynthesisFileError, match=r"no_such_file.*cannot be read"):
        reader(tmp_path / "no_such_file.nc")


# --- the writers refuse a malformed value before writing anything ----------------------------------------------------


def test_the_writers_refuse_a_malformed_value_and_create_no_file(tmp_path: Path) -> None:
    outputs = _outputs(diagnostic=True)
    assert outputs.diagnostic is not None
    missing_column = outputs.statistics.drop(columns=["provenance_record_sha256"])
    target = tmp_path / "statistics.nc"
    with pytest.raises(SynthesisFileError, match="provenance_record_sha256"):
        write_statistics(StatisticsTable(missing_column, {}), target)
    assert not target.exists()

    bad_series = xr.Dataset({"K__v": (("a", "b"), np.ones((2, 2)), {"event_key": "K", "variable": "v"})})
    target = tmp_path / "series.nc"
    with pytest.raises(SynthesisFileError, match="2 dimensions"):
        write_series(bad_series, target)
    assert not target.exists()

    target = tmp_path / "diagnostic.nc"
    with pytest.raises(SynthesisFileError, match="unknown columns"):
        write_diagnostic(outputs.diagnostic.assign(extra=1), target)
    assert not target.exists()


def test_a_statistics_table_written_from_a_bare_build_table_round_trips(tmp_path: Path) -> None:
    """The common fixture path: `build_table(rows, units)` returned whole is what the writer takes."""
    table = build_table([_assigned(0, "surge_3_0", 4.0), _rejected(1)], UNITS)
    path = tmp_path / "statistics.nc"
    write_statistics(table, path)
    read_back = read_statistics(path)
    assert read_back.frame.equals(table.frame)
    assert read_back.column_attrs == table.column_attrs
