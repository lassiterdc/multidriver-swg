"""Tests of the generated-events reader, on fixtures the producer's own builders make.

The statistics frame is `candidate_table.build_table` and the series dataset is `publisher.build_series`; both are
written to NetCDF-4 as `publication_from_synthesis` places them (statistics as group `tables/statistics`, series in
the root group). Every expected value is decided by hand from the fixtures.
"""

from __future__ import annotations

import json
from pathlib import Path

import pandas as pd
import pytest
import xarray as xr

from multidriver_swg.boundary_condition_output.container import NetCDF4Container
from multidriver_swg.boundary_condition_output.tables import Table
from multidriver_swg.boundary_condition_output.writer import GateInputs, Publication, write_file
from multidriver_swg.combined_event_identification.statistics import StatisticKey
from multidriver_swg.event_frequency_assessment.generated import GeneratedEventsError, assigned_events
from multidriver_swg.event_frequency_assessment.labelling import (
    REASON_SINGLE_SAMPLE,
    REASON_WINDOW_EXCEEDS,
    LabelError,
    univariate_labels,
)
from multidriver_swg.timeseries_synthesis import forms
from multidriver_swg.timeseries_synthesis.candidate_table import (
    ASSIGNED,
    REJECTED,
    CandidateRow,
    ReplayToken,
    build_table,
)
from multidriver_swg.timeseries_synthesis.publisher import PublishedEvent, build_series

from .fixtures.fits import am_fit, make_record, selection

PROVENANCE = {"provenance_record_id": "prov-1", "provenance_record_sha256": "ab" * 32}
INPUTS = GateInputs(occurrence_record=None, route_side="current")
HOUR = pd.Timedelta(hours=1)
SELECTION_ID = "b" * 64


def _row(index: int, outcome: str = ASSIGNED, event_type: str = "surge", year: int = 3) -> CandidateRow:
    fields = {
        "event_form": forms.COASTAL_ONLY_CONSTANT,
        "arm": "absolute",
        "candidate_outcome": outcome,
        "event_type": event_type,
        "candidate_index": index,
        "token": ReplayToken("none"),
        **PROVENANCE,
    }
    if outcome == ASSIGNED:
        fields["emission_identity"] = f"{event_type}_{year}_{index}"
    else:
        fields["candidate_reason"] = "no_valid_attempt"
        fields["terminal_reason"] = "attainment_missed"
    return CandidateRow(**fields)


def _event(key: str, values: list[float], step: pd.Timedelta = HOUR) -> PublishedEvent:
    index = pd.TimedeltaIndex([step * position for position in range(len(values))])
    return PublishedEvent(
        key=key,
        form=forms.COASTAL_ONLY_CONSTANT,
        arm="absolute",
        forcing=pd.DataFrame({"boundary": values}, index=index),
    )


def _write(tmp_path: Path, rows: list[CandidateRow], events: list[PublishedEvent]) -> tuple[Path, Path]:
    frame = build_table(rows, {}).frame
    text_columns = [column for column in frame.columns if frame[column].dtype == object]
    statistics = tmp_path / "synthesis_statistics.json"
    forcing = tmp_path / "synthetic_forcing.json"
    container = NetCDF4Container()
    write_file(
        Publication(xr.Dataset(), {"statistics": Table(frame)}, nullable=text_columns, kind="x", inputs=INPUTS),
        statistics,
        container,
    )
    write_file(Publication(build_series(events), kind="x", inputs=INPUTS), forcing, container)
    return statistics, forcing


def test_the_assigned_row_is_read_with_its_slot_key_year_and_series_and_the_rejected_row_is_not(tmp_path: Path) -> None:
    rows = [_row(0), _row(1, REJECTED), _row(2, year=7)]
    events = [_event("surge_3_0", [1.0, 2.0, 3.0]), _event("surge_7_2", [4.0, 6.0], step=2 * HOUR)]
    statistics, forcing = _write(tmp_path, rows, events)

    first, second = assigned_events(statistics, forcing)

    assert (first.identity, first.event_type, first.year) == ("surge_3_0", "surge", 3)
    assert list(first.series["boundary"]) == [1.0, 2.0, 3.0]
    assert first.step == HOUR
    assert first.span.end - first.span.start == 3 * HOUR
    assert (second.identity, second.year) == ("surge_7_2", 7)
    assert second.step == 2 * HOUR
    assert list(second.series["boundary"]) == [4.0, 6.0]


def test_a_series_whose_key_has_no_assigned_row_is_refused_naming_both_files_and_the_key(tmp_path: Path) -> None:
    rows = [_row(0), _row(1, REJECTED)]
    events = [_event("surge_3_0", [1.0, 2.0]), _event("surge_4_9", [1.0, 2.0])]
    statistics, forcing = _write(tmp_path, rows, events)
    with pytest.raises(GeneratedEventsError) as refusal:
        assigned_events(statistics, forcing)
    message = str(refusal.value)
    assert "surge_4_9" in message
    assert statistics.name in message and forcing.name in message


def test_an_assigned_row_with_no_series_is_refused_naming_both_files_and_the_key(tmp_path: Path) -> None:
    statistics, forcing = _write(tmp_path, [_row(0), _row(1)], [_event("surge_3_0", [1.0, 2.0])])
    with pytest.raises(GeneratedEventsError) as refusal:
        assigned_events(statistics, forcing)
    message = str(refusal.value)
    assert "surge_3_1" in message
    assert statistics.name in message and forcing.name in message


def test_a_zero_byte_pair_reads_as_no_event(tmp_path: Path) -> None:
    statistics = tmp_path / "synthesis_statistics.json"
    forcing = tmp_path / "synthetic_forcing.json"
    statistics.write_bytes(b"")
    forcing.write_bytes(b"")
    assert assigned_events(statistics, forcing) == ()


def test_a_missing_file_is_refused_naming_it(tmp_path: Path) -> None:
    statistics, _ = _write(tmp_path, [_row(0)], [_event("surge_3_0", [1.0, 2.0])])
    with pytest.raises(GeneratedEventsError, match="no_such_forcing"):
        assigned_events(statistics, tmp_path / "no_such_forcing.json")


def _labels(tmp_path: Path, duration: str, events: list[PublishedEvent], rows: list[CandidateRow]):
    statistics, forcing = _write(tmp_path, rows, events)
    generated = assigned_events(statistics, forcing)
    key = StatisticKey("trailing_mean", duration)
    record = make_record(key, am_fit(), (am_fit(), am_fit((0.1, 12.0, 2.0))))
    fits = {key: {"annual_maxima": record}}
    chosen = selection(**{f"surge.trailing_mean.{duration}": "annual-maxima"})
    return univariate_labels(
        fits, chosen, SELECTION_ID, generated=generated, n_synthetic_years=1000, variables=chosen.variables
    )


def test_a_producer_event_is_labelled_and_a_single_sample_and_an_over_long_window_are_listed(tmp_path: Path) -> None:
    rows = [_row(0), _row(1), _row(2)]
    events = [
        _event("surge_3_0", [6.0, 7.0, 8.0, 9.0]),
        _event("surge_3_1", [5.0]),
        _event("surge_3_2", [6.0, 7.0]),
    ]
    hourly = _labels(tmp_path, "1h", events, rows)
    assert list(hourly.rows["event"]) == ["surge_3_0", "surge_3_2"]
    assert hourly.rows.iloc[0]["return_period"] == pytest.approx(am_fit().annual_period(9.0))
    assert hourly.rows.iloc[1]["return_period"] == pytest.approx(am_fit().annual_period(7.0))
    assert [list(entry) for entry in hourly.unlabelled] == [
        ["surge_3_1", "surge_trailing_mean", "1h", REASON_SINGLE_SAMPLE]
    ]

    three_hours = _labels(tmp_path, "3h", events, rows)
    assert list(three_hours.rows["event"]) == ["surge_3_0"]
    listed = [list(entry) for entry in three_hours.unlabelled]
    assert listed == [
        ["surge_3_1", "surge_trailing_mean", "3h", REASON_SINGLE_SAMPLE],
        ["surge_3_2", "surge_trailing_mean", "3h", REASON_WINDOW_EXCEEDS],
    ]
    assert json.loads(three_hours.unlabelled_json()) == listed


def test_a_duration_not_a_whole_number_of_the_producer_step_is_refused_naming_event_step_and_duration(
    tmp_path: Path,
) -> None:
    with pytest.raises(LabelError) as refusal:
        _labels(tmp_path, "90min", [_event("surge_3_0", [1.0, 2.0, 3.0])], [_row(0)])
    message = str(refusal.value)
    assert "surge_3_0" in message
    assert "90min" in message
    assert str(HOUR) in message
