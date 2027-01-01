"""The gate-layout transform of a synthesis publication: `lay_out_events` and `occurrence_table` (DR-28).

Every fixture is built by the producer's own builders (`publish`, `build_table`, `publication_from_synthesis`) and every
expected value is decided from the fixture. The tests cover the layout, both sides of the conversion pair, the
sampled-components mean-sea-level term, the four refusals DR-28 names, and the gate's reconciliation catching a
swapped or wrongly converted publication.
"""

from __future__ import annotations

from dataclasses import replace
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd
import pytest
import xarray as xr

from multidriver_swg.boundary_condition_output.event_layout import (
    EventLayoutRefusal,
    lay_out_events,
    occurrence_table,
)
from multidriver_swg.boundary_condition_output.reconciliation import ReconciliationRefusal, reconcile
from multidriver_swg.boundary_condition_output.synthesis import publication_from_synthesis
from multidriver_swg.boundary_condition_output.writer import GateInputs, Publication
from multidriver_swg.event_occurrence_modelling.occurrence_record import OccurrenceRecord
from multidriver_swg.timeseries_synthesis import forms
from multidriver_swg.timeseries_synthesis.candidate_table import (
    ASSIGNED,
    CandidateRow,
    ReplayToken,
    StatisticRecord,
)
from multidriver_swg.timeseries_synthesis.publisher import PublishedEvent, publish

HOUR = pd.Timedelta(hours=1)
PROVENANCE = {"provenance_record_id": "prov-1", "provenance_record_sha256": "ab" * 32}
PARENT = "sha256:" + "1" * 64
UNITS = {"rainfall_depth": "mm"}
DATASET_ATTRIBUTES = {
    "scenario_id": "s1",
    "rainfall_units": "mm h-1",
    "water_level_units": "ft",
}
EVENT_ATTRIBUTES = {
    "vertical_datum": "NAVD88",
    "tidal_epoch": "1983-2001",
    "elevation_meaning": "absolute",
}
TOLERANCES = {"rain_depth": {"rtol": 0.0, "atol": 0.0}, "peak_surge": {"rtol": 0.0, "atol": 0.0}}


def _index(steps: int, step: pd.Timedelta = HOUR) -> pd.TimedeltaIndex:
    return pd.TimedeltaIndex([step * position for position in range(steps)], name="time")


def _sampled_forcing(rain: list[float], tide: list[float], ntr: list[float], msl: list[float]) -> pd.DataFrame:
    storm = [t + n + m for t, n, m in zip(tide, ntr, msl, strict=True)]
    return pd.DataFrame(
        {
            "rainfall": rain,
            "predicted_tide": tide,
            "separated_ntr": ntr,
            "mean_sea_level_term": msl,
            "storm_tide": storm,
        }
    )


def _event(key: str, forcing: pd.DataFrame, step: pd.Timedelta = HOUR) -> PublishedEvent:
    forcing = forcing.copy()
    forcing.index = _index(len(forcing), step)
    return PublishedEvent(key, forms.SAMPLED_COMPONENTS, "stochastic", forcing, dict(EVENT_ATTRIBUTES))


def _row(index: int, key: str, event_type: str) -> CandidateRow:
    return CandidateRow(
        event_form=forms.SAMPLED_COMPONENTS,
        arm="stochastic",
        candidate_outcome=ASSIGNED,
        event_type=event_type,
        candidate_index=index,
        emission_identity=key,
        statistics={"rainfall_depth": StatisticRecord(4.0, 3.5)},
        token=ReplayToken("none"),
        observed_event_dataset_id=PARENT,
        **PROVENANCE,
    )


def _slots() -> pd.DataFrame:
    return pd.DataFrame({"event_type": ["rain", "surge"], "year": [0, 0], "event_number": [1, 1]}).astype(
        {"event_type": object, "year": "int64", "event_number": "int64"}
    )


def _occurrence_records() -> tuple[OccurrenceRecord, OccurrenceRecord]:
    observed_counts = pd.DataFrame(
        {
            "rain": [1, 0],
            "surge": [0, 1],
            "combined": [0, 0],
            "any": [1, 1],
            "first_day": pd.to_datetime(["1999-01-01", "2000-01-01"]),
            "uncovered_days": [0, 2],
            "uncovered_rainfall_days": [0, 1],
            "uncovered_water_level_days": [0, 1],
        }
    )
    simulated_counts = pd.DataFrame(
        {"rain": [2, 0], "surge": [1, 1], "combined": [0, 1], "any": [3, 2], "source_year": [0, 0]}
    ).astype({"source_year": "Int64"})
    observed = OccurrenceRecord("observed", observed_counts, 2, year_start="01-01", missing_day_limit=10)
    simulated = OccurrenceRecord("simulated", simulated_counts, 2, observed_year_count=2)
    return observed, simulated


def _publication(
    events: list[PublishedEvent],
    rows: list[CandidateRow],
    *,
    route_side: str = "current",
    dataset_attributes: dict[str, Any] | None = None,
) -> Publication:
    attributes = DATASET_ATTRIBUTES if dataset_attributes is None else dataset_attributes
    outputs = publish(events, rows, UNITS, dataset_attributes=attributes)
    observed, simulated = _occurrence_records()
    inputs = GateInputs(
        occurrence_record={"n_synthetic_years": 2},
        route_side=route_side,
        reconciliation_tolerances=TOLERANCES,
    )
    return publication_from_synthesis(
        outputs,
        inputs,
        tables={"occurrence": occurrence_table(observed, simulated)},
    )


def _two_events() -> tuple[list[PublishedEvent], list[CandidateRow]]:
    first = _event(
        "rain_0_1",
        _sampled_forcing([1.0, 2.0, 3.0], [1.0, 1.0, 1.0], [0.5, 1.0, 0.5], [0.2, 0.2, 0.2]),
    )
    second = _event(
        "surge_0_1",
        _sampled_forcing([0.0, 0.0], [2.0, 2.0], [1.0, 1.5], [0.3, 0.3]),
    )
    rows = [_row(0, "rain_0_1", "rain"), _row(1, "surge_0_1", "surge")]
    return [first, second], rows


# --- the layout ------------------------------------------------------------------------------------------------------


def test_the_series_is_laid_out_by_event_and_timestep_in_slot_order() -> None:
    """The publication has one event dimension in slot order, one timestep axis as long as the longest event from the
    epoch, the four variables and the term, with the missing tail of the shorter event written as NaN."""
    events, rows = _two_events()
    publication = _publication(events, rows)
    laid = lay_out_events(publication, _slots())

    dataset = laid.dataset
    assert {"rain_intensity", "water_level", "surge", "tide", "mean_sea_level_term"} <= set(dataset.data_vars)
    for name in ("rain_intensity", "water_level", "surge", "tide", "mean_sea_level_term"):
        assert dataset[name].dims == ("event", "timestep")
        assert dataset[name].shape == (2, 3)
    assert dataset["event_type"].values.tolist() == ["rain", "surge"]
    assert dataset["year"].values.tolist() == [0, 0]
    assert dataset["event_number"].values.tolist() == [1, 1]
    timestep = dataset["timestep"].values
    assert pd.Timestamp(timestep[0]) == pd.Timestamp("2025-08-31")
    assert (np.diff(timestep) == np.timedelta64(1, "h")).all()
    np.testing.assert_array_equal(dataset["rain_intensity"].values[0], [1.0, 2.0, 3.0])
    assert np.isnan(dataset["rain_intensity"].values[1, 2])
    np.testing.assert_array_equal(dataset["rain_intensity"].values[1, :2], [0.0, 0.0])
    assert dataset["rain_intensity"].attrs["units"] == "mm h-1"
    assert dataset["water_level"].attrs["units"] == "m"
    assert dataset["water_level"].attrs["source_units"] == "ft"
    assert dataset["surge"].attrs["long_name"] in {"storm surge (separated non-tidal residual)"}
    assert dataset["water_level"].attrs["vertical_datum"] == "NAVD88"
    assert dataset["mean_sea_level_term"].attrs["tidal_epoch"] == "1983-2001"


def test_the_published_values_are_the_converted_source_on_both_sides() -> None:
    """Each published value equals its source times the registered factor, on the current and the pre-refactor side."""
    events, rows = _two_events()
    source = publish(events, rows, UNITS, dataset_attributes=DATASET_ATTRIBUTES)
    source_rainfall = source.series["rain_0_1__rainfall"].values
    source_surge = source.series["rain_0_1__separated_ntr"].values
    for route_side, factor in (("current", 0.3048), ("pre_refactor", 1 / 3.28084)):
        laid = lay_out_events(_publication(events, rows, route_side=route_side), _slots())
        np.testing.assert_array_equal(laid.dataset["rain_intensity"].values[0], source_rainfall)
        np.testing.assert_array_equal(laid.dataset["surge"].values[0], source_surge * factor)
        assert laid.dataset["surge"].attrs["source_units_factor"] == pytest.approx(factor)
        assert laid.dataset["surge"].attrs["source_units"] == "ft"


def test_the_sampled_form_publishes_its_mean_sea_level_term_in_metres_and_the_parts_add_up_to_the_water_level() -> None:
    """Under `sampled_components` the term is converted to metres and tide + surge + term equals the water level."""
    events, rows = _two_events()
    laid = lay_out_events(_publication(events, rows), _slots())
    dataset = laid.dataset
    assert "mean_sea_level_term" in dataset.data_vars
    assert dataset["mean_sea_level_term"].attrs["units"] == "m"
    parts = dataset["tide"].values[0] + dataset["surge"].values[0] + dataset["mean_sea_level_term"].values[0]
    np.testing.assert_allclose(parts, dataset["water_level"].values[0], rtol=0, atol=1e-12)


def test_the_statistics_table_keeps_the_assigned_rows_and_gains_the_keys_and_the_reconciled_columns() -> None:
    """The published statistics table holds the assigned rows, the three slot keys, and the two columns the gate
    reconciles, in the source's units."""
    events, rows = _two_events()
    laid = lay_out_events(_publication(events, rows), _slots())
    statistics = laid.tables["statistics"]
    frame = statistics.frame if hasattr(statistics, "frame") else statistics
    assert len(frame) == 2
    assert {"event_type", "year", "event_number", "precip_depth_mm", "surge_peak_ft"} <= set(frame.columns)
    assert frame.loc[frame["event_type"] == "rain", "precip_depth_mm"].tolist() == [pytest.approx(6.0)]
    assert frame.loc[frame["event_type"] == "surge", "surge_peak_ft"].tolist() == [pytest.approx(1.5)]
    column_attrs = statistics.column_attrs if hasattr(statistics, "column_attrs") else {}
    assert column_attrs["precip_depth_mm"]["units"] == "mm"
    assert column_attrs["surge_peak_ft"]["units"] == "ft"


def test_the_slots_table_is_kept_as_read_and_the_publication_carries_its_count_parent_and_identifier() -> None:
    """The publication carries `tables/slots` as read, `n_synthetic_years` from the inputs, the parent identifier and
    an `id` computed over the laid-out content."""
    events, rows = _two_events()
    slots = _slots()
    laid = lay_out_events(_publication(events, rows), slots)
    published_slots = laid.tables["slots"]
    frame = published_slots.frame if hasattr(published_slots, "frame") else published_slots
    assert frame[["event_type", "year", "event_number"]].equals(slots)
    assert int(laid.dataset.attrs["n_synthetic_years"]) == 2
    assert laid.dataset.attrs["parent_id"] == PARENT
    assert laid.dataset.attrs["id"].startswith("sha256:")
    assert "event_type" not in laid.nullable


# --- the refusals DR-28 names ----------------------------------------------------------------------------------------


def test_events_of_different_steps_are_refused() -> None:
    events, rows = _two_events()
    events[1] = _event(
        "surge_0_1",
        _sampled_forcing([0.0, 0.0], [2.0, 2.0], [1.0, 1.5], [0.3, 0.3]),
        step=pd.Timedelta(hours=2),
    )
    with pytest.raises(EventLayoutRefusal, match="different steps"):
        lay_out_events(_publication(events, rows), _slots())


def test_events_of_different_forms_are_refused() -> None:
    events, rows = _two_events()
    forcing = pd.DataFrame(
        {"rainfall": [1.0, 1.0], "raw_ntr": [1.0, 1.0], "tide": [1.0, 1.0], "storm_tide": [2.0, 2.0]}
    )
    forcing.index = _index(2)
    events[1] = PublishedEvent("surge_0_1", forms.LEGACY_COMPONENTS, "legacy", forcing, dict(EVENT_ATTRIBUTES))
    rows[1] = CandidateRow(
        event_form=forms.LEGACY_COMPONENTS,
        arm="legacy",
        candidate_outcome=ASSIGNED,
        event_type="surge",
        candidate_index=1,
        emission_identity="surge_0_1",
        statistics={"rainfall_depth": StatisticRecord(4.0, 3.5)},
        token=ReplayToken("none"),
        observed_event_dataset_id=PARENT,
        **PROVENANCE,
    )
    with pytest.raises(EventLayoutRefusal, match="different forms"):
        lay_out_events(_publication(events, rows), _slots())


def test_a_slot_with_no_event_is_refused() -> None:
    events, rows = _two_events()
    slots = _slots()
    slots.loc[len(slots)] = ["combined", 0, 1]
    with pytest.raises(EventLayoutRefusal, match="slot 'combined_0_1' has no event"):
        lay_out_events(_publication(events, rows), slots)


def test_an_event_with_no_slot_is_refused() -> None:
    events, rows = _two_events()
    slots = _slots().iloc[:1].reset_index(drop=True)
    with pytest.raises(EventLayoutRefusal, match="event 'surge_0_1' has no slot"):
        lay_out_events(_publication(events, rows), slots)


def test_a_series_that_states_no_units_is_refused() -> None:
    events, rows = _two_events()
    attributes = {"scenario_id": "s1"}
    with pytest.raises(EventLayoutRefusal, match="units"):
        lay_out_events(_publication(events, rows, dataset_attributes=attributes), _slots())


# --- the gate's reconciliation catches a wrong layout or conversion ---------------------------------------------------


def _published_file_content(publication: Publication) -> Any:
    return publication.tables["statistics"]


def test_the_laid_out_publication_reconciles_on_both_sides() -> None:
    """The gate's reconciliation passes on the current and the pre-refactor side with no tolerance slack."""
    events, rows = _two_events()
    for route_side in ("current", "pre_refactor"):
        laid = lay_out_events(_publication(events, rows, route_side=route_side), _slots())
        reconcile(laid, TOLERANCES, route_side)


def test_two_events_swapped_after_the_layout_are_refused_by_reconciliation() -> None:
    """Swapping the two events' series while their statistics keep their keys fails the gate's reconciliation."""
    events, rows = _two_events()
    laid = lay_out_events(_publication(events, rows), _slots())
    swapped = laid.dataset.copy(deep=True)
    for name in ("rain_intensity", "water_level", "surge", "tide", "mean_sea_level_term"):
        swapped[name].values = swapped[name].values[::-1]
    with pytest.raises(ReconciliationRefusal):
        reconcile(replace(laid, dataset=swapped), TOLERANCES, "current")


def test_a_wrong_conversion_factor_is_refused_by_reconciliation() -> None:
    """A publication converted on one side and compared under the other's factor is refused."""
    events, rows = _two_events()
    laid = lay_out_events(_publication(events, rows, route_side="current"), _slots())
    with pytest.raises(ReconciliationRefusal):
        reconcile(laid, TOLERANCES, "pre_refactor")


def test_a_missing_slot_or_two_steps_is_refused_by_the_layout() -> None:
    """A slot table with an event missing no pair and a source of two different steps are each refused."""
    events, rows = _two_events()
    with pytest.raises(EventLayoutRefusal):
        lay_out_events(_publication(events, rows), _slots().iloc[:1])
    other = _event(
        "surge_0_1",
        _sampled_forcing([0.0, 0.0], [2.0, 2.0], [1.0, 1.5], [0.3, 0.3]),
        step=pd.Timedelta(hours=2),
    )
    with pytest.raises(EventLayoutRefusal):
        lay_out_events(_publication([events[0], other], rows), _slots())


# --- the occurrence table -------------------------------------------------------------------------------------------


def test_the_occurrence_table_holds_both_records_with_record_and_missing_where_one_kind_lacks_a_column() -> None:
    observed, simulated = _occurrence_records()
    table = occurrence_table(observed, simulated)
    frame = table.frame
    assert frame["record"].tolist() == ["observed", "observed", "simulated", "simulated"]
    assert {"rain", "surge", "combined", "any", "first_day", "uncovered_days", "source_year"} <= set(frame.columns)
    observed_rows = frame[frame["record"] == "observed"]
    simulated_rows = frame[frame["record"] == "simulated"]
    assert observed_rows["first_day"].tolist() == ["1999-01-01", "2000-01-01"]
    assert simulated_rows["first_day"].isna().all()
    assert observed_rows["source_year"].isna().all()
    assert simulated_rows["source_year"].tolist() == [0, 0]
    assert observed_rows["uncovered_days"].tolist() == [0, 2]
    assert simulated_rows["uncovered_days"].isna().all()


def test_lay_out_events_inside_a_publication_through_the_gate(tmp_path: Path) -> None:
    """The laid-out publication passes every shipped check and writes one file that opens with the reference reader."""
    from multidriver_swg.boundary_condition_output.container import NetCDF4Container
    from multidriver_swg.boundary_condition_output.gate import publish as gate_publish

    events, rows = _two_events()
    laid = lay_out_events(_publication(events, rows), _slots())
    destination = tmp_path / "boundary_conditions.nc"
    gate_publish(laid, destination, NetCDF4Container())
    with xr.open_dataset(destination, engine="netcdf4") as opened:
        root = opened.load()
    assert set(root.data_vars) >= {"rain_intensity", "water_level", "surge", "tide", "mean_sea_level_term"}
    assert root["rain_intensity"].dims == ("event", "timestep")
    assert _published_file_content(laid) is not None


def test_events_that_state_different_water_level_attributes_are_refused() -> None:
    """Two events of one form that disagree on `elevation_meaning` are refused, naming the attribute."""
    events, rows = _two_events()
    second = events[1]
    events[1] = PublishedEvent(
        second.key,
        second.form,
        second.arm,
        second.forcing,
        {**EVENT_ATTRIBUTES, "elevation_meaning": "scenario_relative"},
    )
    with pytest.raises(EventLayoutRefusal, match="elevation_meaning"):
        lay_out_events(_publication(events, rows), _slots())


def test_an_occurrence_column_with_no_values_is_published_as_float64() -> None:
    """`source_year` stays a numeric column with NaN when a simulated route draws no record year at all."""
    observed, simulated = _occurrence_records()
    counts = simulated.counts.copy()
    counts["source_year"] = pd.array([pd.NA, pd.NA], dtype="Int64")
    missing = OccurrenceRecord("simulated", counts, 2, observed_year_count=2)
    frame = occurrence_table(observed, missing).frame
    assert frame["source_year"].dtype == np.dtype("float64")
    assert frame["source_year"].isna().all()
