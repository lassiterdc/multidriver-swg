"""The old study's layout of its simulated events, made from a new run or read from the old study's archive.

`run_in_archive_form(boundary_conditions, statistics)` reads one published `boundary_conditions.nc`, and
`read_archive_form(outputs, statistics)` reads the old study's output folder. Both return an `ArchiveForm`, so the two
can be compared value by value. Event types are `rain`, `surge` and `combined` on both sides; the archive's word for the
third is changed where the archive is read. The value lives in memory and has no writer.

`statistics` names columns of the old study's summary table: `precip_depth_mm`, `surge_peak_m`,
`max_{h}hr_mean_mm_per_hr` and `max_mean_{a}hrsurge_peak_after_{b}hrrain_peak_h`. For a new run they are computed from
its series by `legacy_event_statistics`, the old definition, whichever statistics the run modelled.

A lag is the time between two maxima. Where several steps tie for a maximum, rounding decides which one is named, so a
comparison of lags must accept any step that ties within 1e-9 rather than a fixed number of steps.
"""

from __future__ import annotations

import re
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path

import numpy as np
import pandas as pd
import xarray as xr

from multidriver_swg.boundary_condition_output.event_layout import OCCURRENCE_TABLE, RECORD_COLUMN
from multidriver_swg.boundary_condition_output.output_sisters import LEGACY_EVENT_TYPE
from multidriver_swg.boundary_condition_output.tables import group_path, read_table
from multidriver_swg.combined_event_identification.pairing import EventType
from multidriver_swg.combined_event_identification.statistics import StatisticKey, legacy_event_statistics
from multidriver_swg.event_occurrence_modelling.occurrence_record import SIMULATED

__all__ = ["ArchiveForm", "ArchiveFormError", "read_archive_form", "run_in_archive_form"]

# The archive's word for the combined event type, as an event-type label and as a column of its counts table.
_OLD_COMBINED = LEGACY_EVENT_TYPE[EventType.COMBINED.value]
_COUNT_COLUMNS = ("any", *(member.value for member in EventType))
_EVENT_LEVELS = ("event_type", "year", "event_id")
_SERIES_DIMENSIONS = (*_EVENT_LEVELS, "timestep")
# Published variable of a run file -> the archive's name for it.
_SERIES_NAMES = {"water_level": "waterlevel_m", "surge": "surge_m", "tide": "tide_m", "rain_intensity": "mm_per_hr"}

_COUNTS_FILE = Path("b6_simulating_from_copula", "simulated_event_counts_1000yrs.csv")
_SUMMARIES_FILE = Path("b7_storm_rescaling", "combined_simulation_summaries.csv")
_SERIES_FILE = Path("b7_storm_rescaling", "combined_simulation_time_series.nc")

_DEPTH = "precip_depth_mm"
_PEAK = "surge_peak_m"
_RAIN_MEAN = re.compile(r"max_([1-9]\d*)hr_mean_mm_per_hr")
_LAG = re.compile(r"max_mean_([1-9]\d*)hrsurge_peak_after_([1-9]\d*)hrrain_peak_h")


class ArchiveFormError(ValueError):
    """A statistic name the converter cannot read, or a file that lacks what the old layout is made from."""


@dataclass(frozen=True)
class ArchiveForm:
    """The old study's layout of one set of simulated events.

    `counts` has one row per `year` and the columns `any`, `rain`, `surge` and `combined`. `summaries` has one row per
    `(event_type, year, event_id)` and one column per requested statistic. `series` holds `waterlevel_m`, `surge_m`,
    `tide_m` and `mm_per_hr` on `(event_type, year, event_id, timestep)`, missing after an event's end.
    """

    counts: pd.DataFrame
    summaries: pd.DataFrame
    series: xr.Dataset


def _check_statistics(statistics: Sequence[str]) -> None:
    unread = [
        name
        for name in statistics
        if name not in (_DEPTH, _PEAK) and not _RAIN_MEAN.fullmatch(name) and not _LAG.fullmatch(name)
    ]
    if unread:
        raise ArchiveFormError(f"the converter cannot read the statistic name(s) {', '.join(map(repr, unread))}")


def _require(path: Path, held: Sequence[object], wanted: Sequence[str]) -> None:
    absent = [name for name in wanted if name not in held]
    if absent:
        raise ArchiveFormError(f"the file {str(path)!r} holds no column {', '.join(map(repr, absent))}")


def _form(counts: pd.DataFrame, summaries: pd.DataFrame, series: xr.Dataset) -> ArchiveForm:
    """The value with one order, one set of dtypes and no attributes, whichever side it was made from."""
    counts = counts.loc[:, list(_COUNT_COLUMNS)].astype("int64").sort_index()
    counts.index = counts.index.astype("int64").rename("year")
    series = series[list(_SERIES_NAMES.values())].transpose(*_SERIES_DIMENSIONS)
    series = series.sortby(list(_SERIES_DIMENSIONS)).drop_attrs()
    return ArchiveForm(counts, summaries.astype("float64").sort_index(), series)


def _simulated_counts(path: Path) -> pd.DataFrame:
    """The counts of the run file's simulated record, one row per year in the order the events are numbered by."""
    try:
        occurrence = read_table(path, OCCURRENCE_TABLE)
    except OSError as error:
        raise ArchiveFormError(
            f"the file {str(path)!r} holds no table {group_path(OCCURRENCE_TABLE)!r}: {error}"
        ) from error
    _require(path, list(occurrence.columns), (RECORD_COLUMN, *_COUNT_COLUMNS))
    simulated = occurrence.loc[occurrence[RECORD_COLUMN] == SIMULATED].reset_index(drop=True)
    if simulated.empty:
        raise ArchiveFormError(
            f"the file {str(path)!r} holds no simulated counts: no row of its column {RECORD_COLUMN!r} is {SIMULATED!r}"
        )
    return simulated


def _statistics_of_series(laid: xr.Dataset, statistics: Sequence[str], keys: pd.MultiIndex) -> pd.DataFrame:
    """The old study's statistics of each event of `laid`, a dataset on `(event, timestep)` under the old names."""
    values = {name: laid[name].transpose("event", "timestep").to_numpy() for name in _SERIES_NAMES.values()}
    events, steps = np.nonzero(np.any([~np.isnan(array) for array in values.values()], axis=0))
    stamps = laid["timestep"].to_numpy()
    index = pd.MultiIndex.from_arrays([events, stamps[steps]], names=["event", "timestep"])
    rain = pd.Series(values["mm_per_hr"][events, steps], index=index, name="mm_per_hr")
    surge = pd.Series(values["surge_m"][events, steps], index=index, name="surge_m")

    lags = {name: match for name in statistics if (match := _LAG.fullmatch(name))}
    means = {name: match for name in statistics if (match := _RAIN_MEAN.fullmatch(name))}
    rain_hours = sorted({int(m[1]) for m in means.values()} | {int(m[2]) for m in lags.values()})
    surge_hours = sorted({int(m[1]) for m in lags.values()})
    measured = {
        variable: legacy_event_statistics(
            series, None, [pd.Timedelta(hours=h) for h in hours], variable=variable, aggregation="mean"
        )
        for variable, series, hours in (("rain", rain, rain_hours), ("surge", surge, surge_hours))
        if hours
    }

    def key(hours: str) -> StatisticKey:
        return StatisticKey("trailing_mean", pd.Timedelta(hours=int(hours)))

    labels = range(len(keys))
    columns: dict[str, object] = {}
    for name in statistics:
        if name == _DEPTH:
            step_hours = (stamps[1] - stamps[0]) / np.timedelta64(1, "h")
            columns[name] = rain.groupby(level="event").sum().to_numpy() * step_hours
        elif name == _PEAK:
            columns[name] = surge.groupby(level="event").max().to_numpy()
        elif name in means:
            columns[name] = [measured["rain"].value(event, key(means[name][1])) for event in labels]
        else:
            surge_key, rain_key = key(lags[name][1]), key(lags[name][2])
            columns[name] = [
                (measured["surge"].step(event, surge_key) - measured["rain"].step(event, rain_key))
                / pd.Timedelta(hours=1)
                for event in labels
            ]
    return pd.DataFrame(columns, index=keys, columns=list(statistics))


def run_in_archive_form(boundary_conditions: Path, statistics: Sequence[str]) -> ArchiveForm:
    """The new run published at `boundary_conditions`, in the old study's layout, with the requested statistics."""
    _check_statistics(statistics)
    simulated = _simulated_counts(boundary_conditions)
    with xr.open_dataset(boundary_conditions, engine="netcdf4") as opened:
        _require(boundary_conditions, list(opened.data_vars), tuple(_SERIES_NAMES))
        laid = opened[list(_SERIES_NAMES)].load()
    laid = laid.rename(_SERIES_NAMES | {"event_number": "event_id"})
    keys = pd.MultiIndex.from_arrays([laid[level].to_numpy() for level in _EVENT_LEVELS], names=_EVENT_LEVELS)
    summaries = _statistics_of_series(laid, statistics, keys)
    series = laid.set_index(event=list(_EVENT_LEVELS)).unstack("event")
    return _form(simulated, summaries, series)


def read_archive_form(outputs: Path, statistics: Sequence[str]) -> ArchiveForm:
    """The old study's simulated events under its output folder `outputs`, with the requested statistics."""
    _check_statistics(statistics)

    counts_path = outputs / _COUNTS_FILE
    counts = pd.read_csv(counts_path)
    _require(counts_path, list(counts.columns), ("year", "any", "rain", "surge", _OLD_COMBINED))
    counts = counts.set_index("year").rename(columns={_OLD_COMBINED: EventType.COMBINED.value})

    summaries_path = outputs / _SUMMARIES_FILE
    table = pd.read_csv(summaries_path)
    _require(summaries_path, list(table.columns), (*_EVENT_LEVELS, *statistics))
    table["event_type"] = table["event_type"].replace(_OLD_COMBINED, EventType.COMBINED.value)
    summaries = table.set_index(list(_EVENT_LEVELS))[list(statistics)]

    series_path = outputs / _SERIES_FILE
    with xr.open_dataset(series_path, engine="netcdf4") as opened:
        _require(series_path, list(opened.variables), (*_SERIES_DIMENSIONS, *_SERIES_NAMES.values()))
        series = opened[list(_SERIES_NAMES.values())].load()
    event_types = [
        EventType.COMBINED.value if value == _OLD_COMBINED else value for value in series["event_type"].to_numpy()
    ]
    series = series.assign_coords(event_type=np.array(event_types, dtype=object))

    return _form(counts, summaries, series)
