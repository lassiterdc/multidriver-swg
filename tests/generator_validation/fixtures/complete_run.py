"""A complete-run fixture of the published artifacts the generator-validation rule reads.

The JSON documents follow the shapes the sibling systems publish: `event_set.json` carries `events` with an id, a
published class and a statistics table; the occurrence records are `OccurrenceRecord` documents; the modelled-
statistic artifact maps each event class to its ordered statistics; and the simulated-side labels map each assigned
slot key to its class. The synthesis statistics table and synthetic forcing series are written by the producer's
own builders (`candidate_table.build_table` and `publisher.build_series`) into the same NetCDF-4 container the
publication writes under `synthesis_statistics.nc` and `synthetic_forcing.nc`.
"""

from __future__ import annotations

import json
from pathlib import Path

import pandas as pd
import xarray as xr

from multidriver_swg.boundary_condition_output.container import NetCDF4Container
from multidriver_swg.boundary_condition_output.tables import Table
from multidriver_swg.boundary_condition_output.writer import GateInputs, Publication, write_file
from multidriver_swg.timeseries_synthesis import forms
from multidriver_swg.timeseries_synthesis.candidate_table import (
    ASSIGNED,
    NO_VALID_ATTEMPT,
    REJECTED,
    CandidateRow,
    ReplayToken,
    StatisticRecord,
    build_table,
)
from multidriver_swg.timeseries_synthesis.publisher import PublishedEvent, build_series

COMPLETE_RUN_MODELLED_STATISTICS: dict[str, list[str]] = {
    "rain": ["rainfall_depth", "peak_intensity"],
    "surge": ["surge_peak", "surge_volume"],
    "combined": ["rainfall_depth", "peak_intensity", "surge_peak"],
}

UNITS: dict[str, str] = {
    "rainfall_depth": "mm",
    "peak_intensity": "mm/h",
    "surge_peak": "m",
    "surge_volume": "m3",
}

_OBSERVED_EVENTS: dict[str, list[dict[str, float]]] = {
    "rain": [
        {"rainfall_depth": 2.0, "peak_intensity": 10.0},
        {"rainfall_depth": 3.0, "peak_intensity": 12.0},
        {"rainfall_depth": 5.0, "peak_intensity": 15.0},
        {"rainfall_depth": 4.0, "peak_intensity": 11.0},
        {"rainfall_depth": 6.0, "peak_intensity": 18.0},
        {"rainfall_depth": 7.0, "peak_intensity": 16.0},
        {"rainfall_depth": 8.0, "peak_intensity": 20.0},
        {"rainfall_depth": 5.5, "peak_intensity": None},
    ],
    "surge": [
        {"surge_peak": 0.5, "surge_volume": 3.0},
        {"surge_peak": 0.7, "surge_volume": 4.0},
        {"surge_peak": 0.9, "surge_volume": 5.0},
        {"surge_peak": 1.1, "surge_volume": 6.0},
        {"surge_peak": 0.8, "surge_volume": 4.5},
        {"surge_peak": 1.3, "surge_volume": 7.0},
    ],
    "combined": [
        {"rainfall_depth": 3.0, "peak_intensity": 12.0, "surge_peak": 0.6},
        {"rainfall_depth": 4.0, "peak_intensity": 14.0, "surge_peak": 0.8},
        {"rainfall_depth": 5.0, "peak_intensity": 16.0, "surge_peak": 1.0},
        {"rainfall_depth": 6.0, "peak_intensity": 18.0, "surge_peak": 1.2},
        {"rainfall_depth": 7.0, "peak_intensity": 20.0, "surge_peak": 1.4},
    ],
}

_SIMULATED_EVENTS: dict[str, list[dict[str, float]]] = {
    "rain": [
        {"rainfall_depth": 2.4, "peak_intensity": 11.0},
        {"rainfall_depth": 3.5, "peak_intensity": 13.0},
        {"rainfall_depth": 4.8, "peak_intensity": 16.5},
        {"rainfall_depth": 4.1, "peak_intensity": 12.0},
        {"rainfall_depth": 6.3, "peak_intensity": 17.0},
        {"rainfall_depth": 7.4, "peak_intensity": 19.5},
    ],
    "surge": [
        {"surge_peak": 0.55, "surge_volume": 3.4},
        {"surge_peak": 0.73, "surge_volume": 4.4},
        {"surge_peak": 0.95, "surge_volume": 5.4},
        {"surge_peak": 1.05, "surge_volume": 6.4},
        {"surge_peak": 0.84, "surge_volume": 4.9},
    ],
    "combined": [
        {"rainfall_depth": 3.4, "peak_intensity": 13.0, "surge_peak": 0.65},
        {"rainfall_depth": 4.4, "peak_intensity": 15.0, "surge_peak": 0.85},
        {"rainfall_depth": 5.4, "peak_intensity": 17.0, "surge_peak": 1.05},
        {"rainfall_depth": 6.4, "peak_intensity": 19.0, "surge_peak": 1.25},
        {"rainfall_depth": 7.4, "peak_intensity": 21.0, "surge_peak": 1.45},
    ],
}

_SIMULATED_SLOTS: dict[str, list[tuple[int, int]]] = {
    "rain": [(0, 1), (0, 2), (1, 1), (2, 1), (2, 2), (3, 1)],
    "surge": [(0, 1), (1, 1), (2, 1), (3, 1), (3, 2)],
    "combined": [(0, 1), (1, 1), (1, 2), (2, 1), (3, 1)],
}
COMPLETE_RUN_LABELS: dict[str, str] = {
    f"{event_type}_{year}_{number}": event_type
    for event_type, slots in _SIMULATED_SLOTS.items()
    for year, number in slots
}

_PROVENANCE = {"provenance_record_id": "prov-1", "provenance_record_sha256": "ab" * 32}
_HOUR = pd.Timedelta(hours=1)


def _write_json(path: Path, document: object) -> None:
    path.write_text(json.dumps(document, indent=2, sort_keys=True) + "\n", encoding="utf-8")


def _observed_events() -> list[dict[str, object]]:
    events = []
    for event_class, records in _OBSERVED_EVENTS.items():
        for index, statistics in enumerate(records, start=1):
            events.append(
                {
                    "id": f"{event_class}-{index:02d}",
                    "class": event_class,
                    "statistics": statistics,
                }
            )
    return events


def _occurrence_document(kind: str, counts: dict[str, list[int]]) -> dict[str, object]:
    rows = []
    for year in range(len(counts["rain"])):
        row: dict[str, object] = {column: int(counts[column][year]) for column in ("rain", "surge", "combined")}
        row["any"] = int(row["rain"] + row["surge"] + row["combined"])
        if kind == "observed":
            row["first_day"] = f"{2020 + year}-01-01"
            row["uncovered_days"] = 0
            row["uncovered_rainfall_days"] = 0
            row["uncovered_water_level_days"] = 0
        else:
            row["source_year"] = year
        rows.append(row)
    if kind == "observed":
        return {
            "kind": "observed",
            "year_count": len(rows),
            "year_start": "01-01",
            "missing_day_limit": 10,
            "covered_days": 365 * len(rows) + 1,
            "observed_year_count": None,
            "distinct_count_vectors": None,
            "rows": rows,
        }
    return {
        "kind": "simulated",
        "year_count": len(rows),
        "year_start": None,
        "missing_day_limit": None,
        "covered_days": None,
        "observed_year_count": len(rows),
        "distinct_count_vectors": len(rows),
        "rows": rows,
    }


def _candidate_rows() -> list[CandidateRow]:
    rows: list[CandidateRow] = []
    for event_type, records in _SIMULATED_EVENTS.items():
        for index, ((year, number), _statistics) in enumerate(
            zip(_SIMULATED_SLOTS[event_type], records, strict=True), start=1
        ):
            rows.append(
                CandidateRow(
                    event_form=forms.RAINFALL_CONSTANT_BOUNDARY,
                    arm="absolute",
                    candidate_outcome=ASSIGNED,
                    event_type=event_type,
                    candidate_index=index - 1,
                    emission_identity=f"{event_type}_{year}_{number}",
                    statistics={
                        name: StatisticRecord(target=value, realized=value)
                        for name, value in _SIMULATED_EVENTS[event_type][index - 1].items()
                    },
                    token=ReplayToken("none"),
                    **_PROVENANCE,
                )
            )
    rows.append(
        CandidateRow(
            event_form=forms.RAINFALL_CONSTANT_BOUNDARY,
            arm="absolute",
            candidate_outcome=REJECTED,
            event_type="rain",
            candidate_index=100,
            candidate_reason=NO_VALID_ATTEMPT,
            token=ReplayToken("none"),
            **_PROVENANCE,
        )
    )
    return rows


def _published_events() -> list[PublishedEvent]:
    events: list[PublishedEvent] = []
    for position_key, key in enumerate(COMPLETE_RUN_LABELS):
        index = pd.TimedeltaIndex([_HOUR * position for position in range(4)])
        rainfall = [0.0, 1.0 + float(position_key % 5), 2.0, 0.5]
        boundary = [1.0, 1.2, 1.1, 1.0]
        events.append(
            PublishedEvent(
                key=key,
                form=forms.RAINFALL_CONSTANT_BOUNDARY,
                arm="absolute",
                forcing=pd.DataFrame({"rainfall": rainfall, "boundary": boundary}, index=index),
            )
        )
    return events


def _write_synthesis(statistics_path: Path, forcing_path: Path) -> None:
    frame = build_table(_candidate_rows(), UNITS).frame
    text_columns = [column for column in frame.columns if frame[column].dtype == object]
    inputs = GateInputs(occurrence_record=None, route_side="current")
    container = NetCDF4Container()
    write_file(
        Publication(
            xr.Dataset(),
            {"statistics": Table(frame)},
            nullable=text_columns,
            kind="fixture",
            inputs=inputs,
        ),
        statistics_path,
        container,
    )
    write_file(
        Publication(build_series(_published_events()), kind="fixture", inputs=inputs),
        forcing_path,
        container,
    )


def write_complete_run(directory: Path) -> dict[str, Path]:
    """Write the complete-run fixture into `directory` and return each input's path by its published name."""
    directory.mkdir(parents=True, exist_ok=True)
    paths = {
        "observed_record.json": directory / "observed_record.json",
        "event_set.json": directory / "event_set.json",
        "observed_occurrence.json": directory / "observed_occurrence.json",
        "simulated_occurrence.json": directory / "simulated_occurrence.json",
        "event_slots.json": directory / "event_slots.json",
        "candidate_pools.json": directory / "candidate_pools.json",
        "rejected_draws.json": directory / "rejected_draws.json",
        "synthesis_statistics.nc": directory / "synthesis_statistics.nc",
        "synthetic_forcing.nc": directory / "synthetic_forcing.nc",
        "simulated_labels.json": directory / "simulated_labels.json",
        "commensurability.json": directory / "commensurability.json",
        "modelled_statistics.json": directory / "modelled_statistics.json",
    }
    _write_json(
        paths["observed_record.json"],
        {
            "schema": {"name": "observed-record", "version": 1},
            "rain_series": {"start": "2020-01-01T00:00:00", "step": "1h", "unit": "mm/hr", "values": [1.0, None]},
            "surge_series": {"start": "2020-01-01T00:00:00", "step": "1h", "unit": "ft", "values": [0.5]},
            "assembled_candidates": {
                "rain": {"floor": 0.0, "events": []},
                "surge": {"floor": 0.0, "events": []},
            },
            "covered_day_calendar": ["2020-01-01"],
            "selected_events": {},
        },
    )
    _write_json(paths["event_set.json"], {"events": _observed_events()})
    _write_json(
        paths["observed_occurrence.json"],
        _occurrence_document(
            "observed",
            {"rain": [2, 2, 1, 2], "surge": [1, 2, 1, 2], "combined": [1, 1, 2, 1]},
        ),
    )
    _write_json(
        paths["simulated_occurrence.json"],
        _occurrence_document(
            "simulated",
            {"rain": [2, 1, 2, 1], "surge": [1, 1, 1, 2], "combined": [1, 2, 1, 1]},
        ),
    )
    _write_json(
        paths["event_slots.json"],
        {
            "slots": [
                {"event_type": event_type, "year": year, "event_number": number}
                for event_type, slots in _SIMULATED_SLOTS.items()
                for year, number in slots
            ]
        },
    )
    _write_json(
        paths["candidate_pools.json"],
        {
            "pools": {
                event_type: {"drawn": len(records), "invalid": 0, "other_type": 0, "vectors": []}
                for event_type, records in _SIMULATED_EVENTS.items()
            }
        },
    )
    _write_json(paths["rejected_draws.json"], {"rejected": []})
    _write_json(paths["simulated_labels.json"], {"labels": COMPLETE_RUN_LABELS})
    _write_json(
        paths["commensurability.json"],
        {
            "matrix": {
                "rain": {"rain": 8, "surge": 0, "combined": 0, "none": 0},
                "surge": {"rain": 0, "surge": 6, "combined": 0, "none": 0},
                "combined": {"rain": 0, "surge": 0, "combined": 5, "none": 0},
            },
            "intervals": {
                "rain": {"successes": 8, "trials": 8, "proportion": 1.0, "lower": 0.63, "upper": 1.0},
                "surge": {"successes": 6, "trials": 6, "proportion": 1.0, "lower": 0.54, "upper": 1.0},
                "combined": {"successes": 5, "trials": 5, "proportion": 1.0, "lower": 0.48, "upper": 1.0},
            },
            "criterion_failure_fraction": 0.0,
            "unmodelled_duration_count": 0,
            "undefined_entry_count": 0,
            "interval_route": "exact",
            "confidence_level": 0.95,
            "unmodelled_count_route": "re_resolve",
        },
    )
    _write_json(paths["modelled_statistics.json"], COMPLETE_RUN_MODELLED_STATISTICS)
    _write_synthesis(paths["synthesis_statistics.nc"], paths["synthetic_forcing.nc"])
    return paths
