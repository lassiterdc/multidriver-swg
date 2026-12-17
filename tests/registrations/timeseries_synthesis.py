"""The new side of the legacy units that timeseries-synthesis registers, called by the equivalence tests.

Each function below is the registered callable of one unit: `callable(part, inputs)`, where `inputs` holds the fixtures
the unit's lift reads and, for a draw-law test, the number of `draws` and the `seed`. A callable produces the components of
the unit's output that this system computes, packed the way the unit's lift packs them, and fetches the pair side it runs
through `multidriver_swg.dispatch.function_for` with a selection whose default side is `pre_refactor`, because the
equivalence tests compare the pre-refactor run; every other function of the system it calls directly.

The units registered here are the rainfall units: the depth rescaling, the moving-mean intensity, the rescaling loop,
the read of one rescaling attempt, and the storm-rescaling cell. The cell's file reads and writes are handed to the
pair side as arguments: the observed series come from the fixtures, the series and summary files are written with
`xarray` and `pandas` under a folder of the test's own, and the neighbour table is the legacy neighbour search
(`_utils.py:172-212`) run as the cell's neighbour function, since the cell takes it as an argument and the lift's
reference value draws no seed.

The neighbour-selection function of `_utils.py` lines 172-212 runs the pre-refactor side of the donor-search pair: the
legacy ranking through scikit-learn and the rank-weighted order of the neighbours, drawn here from a generator built from
a fixed seed (the legacy draw was unseeded, and the lift declares it so, so the value holds only what a draw cannot
change). The draw-law part asks the same side for the orders of many identical simulated rows and returns each as the
ranks of the neighbours it holds.

The two legacy units of `_utils.py` lines 271-334 and `_b7_generate_time_series_from_event_stats.py` lines 381-890 run
their pre-refactor sides from `legacy_cells`. The finalising cell takes its helpers as arguments: the fill-and-extend is
its own pair side, the buffer is the legacy buffer, the tide is the legacy tide draw of this system applied to the cell's
series, the statistics are the legacy statistics of combined-event-identification, and the files it reads and writes are
held by a store of the test's own that writes under a folder removed afterwards.
"""

from __future__ import annotations

import shutil
import tempfile
from pathlib import Path

import numpy
import pandas
import xarray
from sklearn.neighbors import NearestNeighbors
from sklearn.preprocessing import StandardScaler

import multidriver_swg.combined_event_identification.statistics  # noqa: F401  (registers the statistics pair)
import multidriver_swg.timeseries_synthesis.legacy_cells  # noqa: F401  (registers the two legacy-cell pairs)
from multidriver_swg.dispatch import SideSelection, function_for
from multidriver_swg.timeseries_synthesis import TideRecord, TideUnit, compose_tide, donors, tide_generator
from multidriver_swg.timeseries_synthesis.event_buffer import legacy_event_buffer
from tests.correspondence.binding import registers

DEPTH_PAIR = "timeseries-synthesis.depth-rescaling"
INTENSITY_PAIR = "timeseries-synthesis.moving-mean-intensity"
LOOP_PAIR = "timeseries-synthesis.multiplier_time_stretch"
ATTEMPT_PAIR = "timeseries-synthesis.attempt-read"
CELL_PAIR = "timeseries-synthesis.storm_rescaling_cell"
FILL_PAIR = "timeseries-synthesis.fill_and_extend"
FINALISING_PAIR = "timeseries-synthesis.finalising_cell"
STATISTICS_PAIR = "combined-event-identification.event-statistics"
PRE_REFACTOR = SideSelection(default_side="pre_refactor")  # the equivalence tests compare the pre-refactor run

INTENSITY_STAT = "max_4hr_mean_mm_per_hr"
DEPTH_STAT = "precip_depth_mm"
DEPTH_TARGET_MM = 20.0  # the depth the depth-rescaling lift asks for
LOOP_TOLERANCES = (0.01, 0.1)  # the relative and absolute tolerance of the loop lift
LOOP_MAX_DURATION = pandas.Timedelta(48, "hours")
LOOP_CASES = (
    ("meets_target", {DEPTH_STAT: 40.0, INTENSITY_STAT: 9.5}, 100),
    ("cutoff", {DEPTH_STAT: 20.0, INTENSITY_STAT: 12.0}, 1),
)  # the two targets of the loop lift, each with its attempt cut-off
ATTEMPT_COLUMNS = [DEPTH_STAT, INTENSITY_STAT]

CELL_SERIES_FOLDER = "all_sims_rescaled"
CELL_NEIGHBOURS = 2
CELL_CUTOFF = 50
CELL_TOLERANCES = (0.01, 0.1)
CELL_MAX_STORM = pandas.Timedelta(48, "hours")
CELL_BUFFER_HOURS = 3
CELL_COMPOUND_MULTIPLIER = 1.5
CELL_NON_EVENT_COLUMNS = ["rain_event", "surge_event", "compound_event", "copula_source", "year", "event_id"]
CELL_WLEVEL_SOURCE = "6min_surge_data"
CELL_RAIN_SOURCE = "mrms"

DONOR_SEARCH_PAIR = "timeseries-synthesis.donor-search"
DRAW_LAW = "draw-law"  # the `part=` value of a draw-law test
STATISTIC_COLUMNS = ["precip_depth_mm", "max_4hr_mean_mm_per_hr"]  # the columns the lift ranks the events by
NEIGHBOUR_COUNT = 2  # the neighbour count the lift asks for
SEARCH_SEED = 20240611  # the generator seed of the value test; the draw-law test takes the fixture seed

TIDE_PAIR = "timeseries-synthesis.legacy_recent_years"
TIDE_EVENT_START = pandas.Timestamp("2020-06-01 00:00")  # the donor event the tide lifts resolve a tide for
TIDE_EVENT_END = pandas.Timestamp("2020-06-01 07:00")
TIDE_VALUE_SEED = 7  # the value test's draws are dropped by name, so any seed serves
RECENT_YEARS = 1  # the value lift's number of years to look back
LAW_RECENT_YEARS = 2  # the draw-law lift's: it looks back over two years
SHIFT_WINDOW_HOURS = 6  # the lifts' window to shift the tide in
LAW_RECORD_STEPS = 3 * 8760  # the draw-law lift's record: three years, hourly, a constant tide


@registers(unit="_utils.py:29-95")
def rescale_to_target_depth_function(part, inputs):
    """The series the depth rescaling returns for a depth the original step undershoots, and its time-step regularity."""
    frame = inputs["tss_helper_rain"][["mm_per_hr"]]
    tstep = pandas.Series(frame.index).diff().mode().iloc[0]
    rescale = function_for(DEPTH_PAIR, PRE_REFACTOR)
    out = rescale(frame.copy(), DEPTH_TARGET_MM, tstep)
    irregular = int((out.index.diff().dropna() != tstep).sum())
    return xarray.Dataset(
        {
            "values": ("step", out["mm_per_hr"].to_numpy(dtype=float)),
            "n_steps": ((), int(len(out))),
            "irregular_steps": ((), irregular),
            "index_name": ((), str(out.index.name)),
        }
    )


@registers(unit="_utils.py:96-103")
def largest_four_hour_mean_intensity_function(part, inputs):
    """The largest four-hour mean intensity of the invented series, through the legacy side of the intensity pair."""
    frame = inputs["tss_helper_rain"][["mm_per_hr"]]
    intensity = function_for(INTENSITY_PAIR, PRE_REFACTOR)
    return xarray.Dataset({"value": ((), float(intensity(frame.copy(), INTENSITY_STAT)))})


@registers(unit="_utils.py:104-171")
def rescaling_loop_function(part, inputs):
    """The series, length, problem text and time-step regularity the loop returns for a reachable target and for a cut-off."""
    frame = inputs["tss_helper_rain"].copy()
    tstep = pandas.Series(frame.index).diff().mode().iloc[0]
    loop = function_for(LOOP_PAIR, PRE_REFACTOR)
    rtol, atol = LOOP_TOLERANCES
    data = {}
    for label, row, cutoff in LOOP_CASES:
        series, problems = loop(
            pandas.Series(row),
            frame.copy(),
            LOOP_MAX_DURATION,
            cutoff,
            rtol,
            atol,
            INTENSITY_STAT,
            depth_stat=DEPTH_STAT,
        )
        data[f"{label}__values"] = (f"{label}__step", series["mm_per_hr"].to_numpy(dtype=float))
        data[f"{label}__n"] = ((), int(len(series)))
        data[f"{label}__problems"] = ((), str(problems))
        data[f"{label}__irregular"] = ((), int((series.index.diff().dropna() != tstep).sum()))
    return xarray.Dataset(data)


@registers(unit="_utils.py:213-227")
def rescaling_attempt_function(part, inputs):
    """The six values of one attempt: neighbour id, the event's start and end, its id and row, and the simulated row."""
    read = function_for(ATTEMPT_PAIR, PRE_REFACTOR)
    nbr_id, start, end, obs_id, obs_row, sim_row = read(
        ATTEMPT_COLUMNS, inputs["tss_helper_neighbors"], 0, 1, inputs["tss_helper_events"], inputs["tss_helper_sim"]
    )
    return xarray.Dataset(
        {
            "nbr_id": ((), str(nbr_id)),
            "event_start": ((), str(start)),
            "event_end": ((), str(end)),
            "obs_event_id": ((), int(obs_id)),
            "obs_row_index": ("obs_field", numpy.asarray(obs_row.index, dtype=str)),
            "obs_row_values": ("obs_field", numpy.asarray([str(v) for v in obs_row.values], dtype=str)),
            "sim_row_index": ("sim_field", numpy.asarray(sim_row.index, dtype=str)),
            "sim_row_values": ("sim_field", numpy.asarray([str(v) for v in sim_row.values], dtype=str)),
        }
    )


def _legacy_neighbour_table(df_obs_target_source, df_sim_smry, data_cols, n_neighbors):
    """The legacy neighbour search: rank-weighted draws without replacement over the nearest observed events.

    It re-indexes `df_obs_target_source` in place, as the legacy text does, so the cell's observed-event tables keep the
    positions the lift's reference records.
    """
    og_idx = df_obs_target_source.index
    df_obs_target_source.reset_index(drop=True, inplace=True)
    lookup = pandas.Series(data=og_idx, index=df_obs_target_source.index)
    lookup.name = "obs_storm_id"
    obs = df_obs_target_source[data_cols]
    sim = df_sim_smry[data_cols]
    scaler = StandardScaler()
    scaler.fit(obs)
    nbrs = NearestNeighbors(n_neighbors=n_neighbors, algorithm="auto")
    nbrs.fit(scaler.transform(obs))
    _, indices = nbrs.kneighbors(scaler.transform(sim))
    weighting = pandas.Series(1, index=numpy.arange(1, n_neighbors + 1))
    weighting = weighting / weighting.index
    weighting = weighting / weighting.sum()
    columns = []
    for col_name, col_data in pandas.DataFrame(indices).items():
        nearest = pandas.merge(col_data.to_frame(), lookup, left_on=col_name, right_index=True)["obs_storm_id"]
        nearest.name = f"nbr_{col_name}"
        columns.append(nearest)
    neighbours = pandas.concat(columns, axis=1)
    neighbours = neighbours.apply(
        lambda row: pandas.Series(
            row.sample(n=n_neighbors, replace=False, weights=weighting.values).values, index=neighbours.columns
        ),
        axis=1,
    )
    neighbours.index = df_sim_smry.index
    return neighbours


class _FolderStore:
    """The cell's store over one folder: series as netCDF files per event, the summary table as one csv per event type."""

    def __init__(self, folder: Path) -> None:
        self.folder = folder

    def previous_summaries(self, event_type_key):
        """No earlier run is resumed: the lift runs the cell with `pick_up_where_left_off` off."""
        return None

    def clear_series(self, event_type_key):
        """Remove the event type's series folder."""
        shutil.rmtree(self.folder / f"{event_type_key}_tseries", ignore_errors=True)

    def write_series(self, event_type_key, sim_event_id, series):
        """Write one simulated event's series as the legacy cell does, compressed netCDF named for the event."""
        folder = self.folder / f"{event_type_key}_tseries"
        folder.mkdir(parents=True, exist_ok=True)
        dataset = series.to_xarray()
        encoding = {name: {"zlib": True} for name in dataset.data_vars}
        dataset.to_netcdf(folder / f"{event_type_key}_simid_{sim_event_id}_time_series.nc", encoding=encoding)

    def write_summaries(self, event_type_key, summaries):
        """Write the event type's summary table as csv."""
        self.folder.mkdir(parents=True, exist_ok=True)
        summaries.to_csv(self.folder / f"{event_type_key}_simulation_summaries_all.csv")


def _modelled_statistics(table):
    """The statistics a type models: the columns of the fitted-probability table pivoted by observation, as the legacy text pivots it."""

    def columns(event_type_key):
        pivoted = table[["observation_id", "data", "cdf_fit"]].pivot(
            index="observation_id", columns="data", values="cdf_fit"
        )
        return list(pivoted.columns)

    return columns


@registers(unit="_b7_generate_time_series_from_event_stats.py:88-380")
def storm_rescaling_cell_function(part, inputs):
    """What the storm-rescaling cell's draw cannot change, through the legacy side of the cell pair.

    The cell runs over the compound events of the fixtures with no event type skipped, writing its series and summary
    files under a folder of its own that is removed afterwards. The value holds the last event type's modelled and
    rain-intensity statistics, the observed event ids each source filter kept, the renamed target columns, the neighbour
    column names, the files written, the summary file's columns, the number of events processed and the number of
    summary rows whose rainfall is zero.
    """
    cell = function_for(CELL_PAIR, PRE_REFACTOR)
    series_index = inputs["tss_obs_series_surge"].index
    observed = xarray.Dataset(
        {
            "surge_ft": ("date_time", inputs["tss_obs_series_surge"]["surge_ft"].to_numpy()),
            "mm": ("date_time", inputs["tss_obs_series_mm"]["mm"].to_numpy()),
        },
        coords={"date_time": series_index},
    )
    events = inputs["tss_obs_events"].copy()
    workdir = Path(tempfile.mkdtemp(prefix="timeseries-synthesis-registration-"))
    try:
        folder = workdir / CELL_SERIES_FOLDER
        rtol, atol = CELL_TOLERANCES
        runs = cell(
            skip=[],
            event_summaries={"compound_events": events.copy()},
            simulations={"compound_events": inputs["tss_sim_summaries"].copy()},
            all_events_summary=events,
            observed_rain=inputs["tss_obs_mrms"].copy(),
            observed_surge=lambda start, end: (
                observed.sel(date_time=slice(start, end))["surge_ft"].reset_coords(drop=True).to_dataframe()
            ),
            observed_rain_depth=lambda start, end: (
                observed.sel(date_time=slice(start, end))["mm"].reset_coords(drop=True).to_dataframe()
            ),
            modelled_statistics=_modelled_statistics(inputs["tss_cdf_long_compound"]),
            neighbour_table=_legacy_neighbour_table,
            store=_FolderStore(folder),
            non_event_data_cols=CELL_NON_EVENT_COLUMNS,
            max_storm_length=CELL_MAX_STORM,
            buffer_hours=CELL_BUFFER_HOURS,
            compound_window_multiplier=CELL_COMPOUND_MULTIPLIER,
            wlevel_source=CELL_WLEVEL_SOURCE,
            rain_source=CELL_RAIN_SOURCE,
            resume=False,
            clear_outputs=True,
            n_neighbors=CELL_NEIGHBOURS,
            n_cutoff=CELL_CUTOFF,
            rtol=rtol,
            atol=atol,
        )
        run = runs[-1]
        written = sorted(str(path.relative_to(workdir)) for path in workdir.rglob("*") if path.is_file())
        summary = pandas.read_csv(folder / "compound_events_simulation_summaries_all.csv")
        return xarray.Dataset(
            {
                "lst_skip": ("skipped", numpy.asarray([], dtype=str)),
                "event_type_key": ((), str(run.event_type_key)),
                "modeled_stats": ("modeled", numpy.asarray(run.modeled_stats, dtype=str)),
                "rain_intensity_stat": ((), str(run.rain_intensity_stat)),
                "obs_surge_ids": ("obs_surge_event", numpy.asarray(run.obs_target_source_surge.index, dtype=int)),
                "obs_rain_ids": ("obs_rain_event", numpy.asarray(run.obs_target_source_rain.index, dtype=int)),
                "target_columns": ("target_column", numpy.asarray(run.sim_event_summaries.columns, dtype=str)),
                "neighbor_columns": ("neighbor_column", numpy.asarray(run.neighbour_columns, dtype=str)),
                "written": ("written_path", numpy.asarray(written, dtype=str)),
                "summary_columns": (
                    "summary_column",
                    numpy.asarray(sorted(run.processed_summaries.columns.astype(str)), dtype=str),
                ),
                "n_events_processed": ((), int(run.n_events_processed)),
                "n_zero_rainfall_rows": ((), int((summary[DEPTH_STAT] == 0).sum())),
            }
        )
    finally:
        shutil.rmtree(workdir, ignore_errors=True)


@registers(unit="_utils.py:172-212")
def neighbour_selection(part, inputs):
    """The neighbour ids of each simulated event, sorted, with the columns and index; the draw-law part returns the ranks drawn.

    Without a part the value is the dataset of the lift: the observed ids each row holds, sorted, the column names and the
    row index. With the draw-law part the value is the integer array of `inputs["draws"]` rows, each the ranks (one is the
    nearest) of the neighbours the search put in each output slot, for one simulated event repeated that many times.
    """
    search = function_for(DONOR_SEARCH_PAIR, PRE_REFACTOR)
    observed = inputs["tss_helper_events"]
    simulated = inputs["tss_helper_sim"]
    if part == DRAW_LAW:
        draws = int(inputs["draws"])
        event = simulated.iloc[[0]]
        repeated = pandas.concat([event] * draws, ignore_index=True)
        nearest = donors.ranked_neighbours(observed, repeated, STATISTIC_COLUMNS, NEIGHBOUR_COUNT).iloc[0]
        rank_of = {donor: rank for rank, donor in enumerate(nearest, start=1)}
        table = search(
            observed,
            repeated,
            STATISTIC_COLUMNS,
            NEIGHBOUR_COUNT,
            generator=numpy.random.default_rng(int(inputs["seed"])),
        )
        return numpy.vectorize(rank_of.__getitem__, otypes=[int])(table.to_numpy())
    table = search(
        observed,
        simulated,
        STATISTIC_COLUMNS,
        NEIGHBOUR_COUNT,
        generator=numpy.random.default_rng(SEARCH_SEED),
    )
    return xarray.Dataset(
        {
            "sorted_ids": (("row", "slot"), numpy.sort(table.to_numpy(), axis=1)),
            "columns": ("column", numpy.asarray(table.columns, dtype=str)),
            "index": ("row", numpy.asarray(table.index, dtype=int)),
        }
    )


def _event_surge(frame: pandas.DataFrame) -> pandas.Series:
    """The surge of the donor event on an elapsed-time index, as the lifts build it from the observed water levels."""
    window = frame.loc[TIDE_EVENT_START:TIDE_EVENT_END]
    return pandas.Series(
        window["surge_ft"].to_numpy(dtype=float),
        index=pandas.to_timedelta(numpy.arange(len(window)), unit="h"),
        name="surge_ft",
    )


def _legacy_draw(unit: TideUnit, record: TideRecord, generator, recent_years: int):
    """The `pre_refactor` side of the tide pair, fetched through the dispatcher, applied to a unit and a record."""
    return function_for(TIDE_PAIR, PRE_REFACTOR)(
        unit, record, generator, None, recent_years=recent_years, shift_window_hours=SHIFT_WINDOW_HOURS
    )


@registers(unit="_utils.py:236-270")
def randomized_tide_component(part, inputs):
    """The tide of a donor event's span in a recent year, the water level it makes with the surge, and the shift.

    Without a part the value is the dataset of the lift: the names and index of the tide and the water level, their
    length, whether the water level less the surge is the tide, and, as components named with `draw`, the drawn values.
    With the draw-law part the value is the table of `inputs["draws"]` draws, each the shift in whole hours and the year
    the tide was taken from, drawn through one generator built from `inputs["seed"]` over a record of three hourly years.
    Every component is this system's.
    """
    frame = inputs["tss_wlevels"]
    surge = _event_surge(frame)
    unit = TideUnit.on_index(surge.index, TIDE_EVENT_START, TIDE_EVENT_END)
    if part == DRAW_LAW:
        record = TideRecord(
            pandas.Series(
                0.1, index=pandas.date_range("2018-01-01", periods=LAW_RECORD_STEPS, freq="1h", name="date_time")
            )
        )
        generator, _ = tide_generator(int(inputs["seed"]), {})
        draws = []
        for _ in range(int(inputs["draws"])):
            window = _legacy_draw(unit, record, generator, LAW_RECENT_YEARS).window
            draws.append((int(round(window.shift / pandas.Timedelta(1, unit="h"))), window.source_year))
        return numpy.asarray(draws, dtype=int)
    generator, _ = tide_generator(TIDE_VALUE_SEED, {})
    window = _legacy_draw(unit, TideRecord(frame["tide_ft"]), generator, RECENT_YEARS).window
    tide = window.tide_on(surge.index)
    water_level = compose_tide(window, surge, None, name="waterlevel_ft").series
    return xarray.Dataset(
        {
            "tide_name": ((), str(tide.name)),
            "wlevel_name": ((), str(water_level.name)),
            "index": ("step", numpy.asarray(tide.index.astype(str), dtype=str)),
            "n_steps": ((), int(len(tide))),
            "wlevel_minus_surge_is_tide": ((), bool(numpy.allclose((water_level - surge).to_numpy(), tide.to_numpy()))),
            "draw_tide_values": ("step", tide.to_numpy(dtype=float)),
            "draw_wlevel_values": ("step", water_level.to_numpy(dtype=float)),
            "draw_shift": ((), str(window.start - TIDE_EVENT_START)),
        }
    )


# The buffer settings the legacy cell read as module-level values, as the lift binds them.
BUFFER_SETTINGS = {
    "timeseries_buffer_around_peaks_h": 3,
    "timeseries_buffer_before_first_rain_h": 2,
    "buffer_window_raindepth_fraction_to_trigger_tserties_extension": 0.1,
}


def _buffer_frame(steps, surge, mm):
    """A frame of `steps` hourly entries with the given surge and rainfall sequences, on a dated index."""
    index = pandas.date_range("2020-01-01 00:00", periods=steps, freq="1h", name="date_time")
    return pandas.DataFrame({"surge_ft": surge, "mm_per_hr": mm}, index=index)


@registers(unit="_utils.py:335-398")
def buffered_event_frames(part, inputs):
    """The frame the legacy buffer returns for a short surge series, a short rainfall plug and an already buffered frame.

    Each case is the legacy buffer, built once in this system, called with the settings the lift binds. The index, the
    surge, the rainfall and the index name are packed as the lift packs them, so every component is this system's.
    """
    cases = (
        ("surge_short", _buffer_frame(5, [0.0, 1.0, 3.0, 1.0, 0.0], [0.0, 0.0, 0.0, 0.0, 0.0])),
        ("rain_short", _buffer_frame(5, [0.0] * 5, [0.0, 1.0, 5.0, 1.0, 0.0])),
        (
            "buffered",
            _buffer_frame(9, [0.0, 0.0, 0.0, 1.0, 3.0, 1.0, 0.0, 0.0, 0.0], [0.0] * 4 + [2.0, 6.0, 2.0] + [0.0, 0.0]),
        ),
    )
    data = {}
    for label, table in cases:
        out = legacy_event_buffer(table.copy(), **BUFFER_SETTINGS)
        data[f"{label}__index"] = (f"{label}__step", numpy.asarray([str(v) for v in out.index], dtype=str))
        data[f"{label}__surge"] = (f"{label}__step", out["surge_ft"].to_numpy(dtype=float))
        data[f"{label}__mm"] = (f"{label}__step", out["mm_per_hr"].to_numpy(dtype=float))
        data[f"{label}__index_name"] = ((), str(out.index.name))
    return xarray.Dataset(data)


FILL_OBS_START = pandas.Timestamp("2021-03-01 00:00")  # the observed span's start the fill lift hands in
FILL_CASES = ("complete", "filled")


@registers(unit="_utils.py:271-334")
def fill_and_extend_function(part, inputs):
    """The rainfall filled, the surge returned or filled, and the observed window used, through the legacy side of the fill pair.

    Two series are filled against the observed record: a complete surge, returned as it is, and one with gaps, filled from
    the record. Each outcome packs the filled surge and rainfall, the span's start and end, and the series' name.
    """
    fill = function_for(FILL_PAIR, PRE_REFACTOR)
    observed = xarray.Dataset.from_dataframe(inputs["tss_helper_wlevels"].reset_index().set_index("date_time"))
    index = pandas.to_timedelta(numpy.arange(5), unit="h")
    rain = pandas.DataFrame({"mm_per_hr": [0.0, numpy.nan, 5.0, numpy.nan, 0.0]}, index=index)
    complete = pandas.Series([0.0, 0.2, 1.0, 2.5, 1.0], index=index, name="surge_ft")
    gappy = pandas.Series([0.0, numpy.nan, 1.0, 2.5, numpy.nan], index=index, name="surge_ft")
    row = pandas.Series({"surge_peak_ft": 2.5, "obs_surge_peak_ft": 2.5}, name=11)
    data = {}
    for label, surge in zip(FILL_CASES, (complete, gappy), strict=True):
        out_surge, out_rain, obs_start, obs_end = fill(
            rain.copy(), surge.copy(), observed, row_surge_event=row, obs_start_hardcode=FILL_OBS_START
        )
        data[f"{label}__surge"] = (f"{label}__step", out_surge.to_numpy(dtype=float))
        data[f"{label}__rain"] = (f"{label}__step", out_rain["mm_per_hr"].to_numpy(dtype=float))
        data[f"{label}__obs_start"] = ((), str(obs_start))
        data[f"{label}__obs_end"] = ((), str(obs_end))
        data[f"{label}__name"] = ((), str(out_surge.name))
    return xarray.Dataset(data)


FINALISING_ARRIVAL = pandas.Timestamp("2021-01-01 00:00")  # the arbitrary start date the cell dates its series from
FINALISING_SETTINGS = {
    "t_window_h_to_shift_tidal_tseries": 2,
    "timeseries_buffer_around_peaks_h": 3,
    "timeseries_buffer_before_first_rain_h": 2,
    "compound_event_time_window_multiplier": 1.5,
    "max_strm_len": pandas.Timedelta(48, "hours"),
    "surge_threshold_to_determine_event_limits": 2.0,
    "rtol": 0.01,
    "atol": 0.1,
}
FINALISING_TIDE_YEARS = 1  # the number of years the cell's tide draw looks back
FINALISING_TIDE_COLUMNS = ("obs_wlevel_peak_ft", "obs_tide_shift_hrs")  # the two columns the tide draw sets


class _FinalisingStore:
    """The files the finalising cell reads and writes: the rescaled summaries and series come from fixtures, the results go under a folder."""

    def __init__(self, folder: Path, summaries: pandas.DataFrame, series: xarray.Dataset):
        self.folder = folder
        self.summaries = summaries
        self.series = series

    def rescaled_summaries(self, event_type_key):
        """The rescaling summaries of the type, a copy of the fixture."""
        return self.summaries.copy()

    def read_series(self, event_type_key, sim_event_id):
        """One simulated event's rescaled series, a copy of the fixture's dataset."""
        return self.series.copy(deep=True)

    def write_summaries(self, event_type_key, summaries):
        """Write the summary table as the legacy cell wrote it."""
        self.folder.mkdir(parents=True, exist_ok=True)
        summaries.to_csv(self.folder / f"{event_type_key}_simulation_summaries.csv")

    def write_series(self, event_type_key, series):
        """Write the time series to csv and netcdf as the legacy cell wrote them."""
        self.folder.mkdir(parents=True, exist_ok=True)
        series.to_csv(self.folder / f"{event_type_key}_simulation_time_series.csv")
        dataset = series.to_xarray()
        encoding = {name: {"zlib": True} for name in dataset.data_vars}
        dataset.to_netcdf(self.folder / f"{event_type_key}_simulation_time_series.nc", encoding=encoding)


def _legacy_random_tide(surge, observed, window_hours, obs_start, obs_end):
    """The tide the legacy draw takes for a simulated surge: a recent year's tide over the observed span, shifted once.

    The legacy draw runs through the legacy side of the tide pair on an unseeded generator, as the legacy draw ran on
    numpy's global state; it returns the tide on the surge's index, the water level the two make, and the shift.
    """
    record = TideRecord(observed["tide_ft"].to_series())
    step = pandas.Series(surge.index.diff()).mode().iloc[0]
    unit = TideUnit(length=obs_end - obs_start, step=step, start=obs_start)
    resolution = function_for(TIDE_PAIR, PRE_REFACTOR)(
        unit,
        record,
        numpy.random.default_rng(),
        None,
        recent_years=FINALISING_TIDE_YEARS,
        shift_window_hours=window_hours,
    )
    window = resolution.window
    if window is None:
        raise ValueError(
            "there were no valid tidal time series in the years selected for identifying tidal time series"
        )
    tide = window.tide_on(surge.index)
    water_level = surge + tide
    water_level.name = "waterlevel_ft"
    return tide, water_level, window.start - obs_start


def _legacy_statistics(
    frame, lst_time_durations_h_to_analyze, varname, idx_name_time="timestep", agg_stat="mean", idx_event_id="event_id"
):
    """The legacy statistics table of a frame: a value column and a time-step column per duration, from the pair's pre-refactor side."""
    statistics = function_for(STATISTICS_PAIR, PRE_REFACTOR)
    per_event = len(frame.index.names) > 1
    series = frame.iloc[:, 0] if per_event else frame
    variable = "surge" if "surge" in varname else "rain"
    durations = [pandas.Timedelta(hours, unit="h") for hours in lst_time_durations_h_to_analyze]
    result = statistics(series, None, durations, variable=variable, aggregation=agg_stat)
    values = {}
    steps = {}
    for key in result.keys:
        hours = key.duration / pandas.Timedelta(hours=1)
        shown = int(hours) if hours % 1 == 0 else hours
        stem = f"max_{shown}hr_{agg_stat}_{varname}"
        values[stem] = [result.value(event, key) for event in result.events]
        steps[f"{stem}_tstep"] = [result.step(event, key) for event in result.events]
    table = pandas.DataFrame({**values, **steps})
    table.index = pandas.Index(list(result.events), name=idx_event_id if per_event else None)
    return table


@registers(unit="_b7_generate_time_series_from_event_stats.py:381-890")
def finalising_cell_function(part, inputs):
    """What the finalising cell writes that its tide draw cannot change, through the legacy side of the cell pair.

    The cell runs over the compound events of the fixtures, writing its series and summary files under a folder of its
    own that is removed afterwards. The value holds the files written, the final series' columns, index levels, row
    count and its surge and rainfall values, and the final summary's columns and every column except the two the tide
    sets.
    """
    cell = function_for(FINALISING_PAIR, PRE_REFACTOR)
    frame = inputs["tss_sim_tseries"].reset_index()
    simulated = xarray.Dataset.from_dataframe(frame.set_index(["sim_event_id", "rescaling_attempt", "timestep"]))
    observed = xarray.Dataset.from_dataframe(inputs["tss_wlevels"].reset_index().set_index("date_time"))
    workdir = Path(tempfile.mkdtemp(prefix="timeseries-synthesis-registration-"))
    try:
        runs = cell(
            event_summaries={"compound_events": inputs["tss_obs_summaries"].copy()},
            simulations={"compound_events": pandas.DataFrame({"year": [1], "event_id": [1]})},
            modelled_statistics=_modelled_statistics(inputs["tss_cdf_long_compound"]),
            event_counts=inputs["tss_event_counts"].copy(),
            observed_record=observed,
            store=_FinalisingStore(workdir, inputs["tss_rescaled_summaries"], simulated),
            fill_and_extend=function_for(FILL_PAIR, PRE_REFACTOR),
            random_tide=_legacy_random_tide,
            buffer_frame=lambda *args, **kwargs: legacy_event_buffer(*args, **BUFFER_SETTINGS, **kwargs),
            event_statistics=_legacy_statistics,
            skip=[],
            arbirary_start_date=FINALISING_ARRIVAL,
            **FINALISING_SETTINGS,
        )
        run = runs[-1]
        written = sorted(str(path.relative_to(workdir)) for path in workdir.rglob("*") if path.is_file())
        kept = [column for column in run.summaries.columns if column not in FINALISING_TIDE_COLUMNS]
        return xarray.Dataset(
            {
                "written": ("written_path", numpy.asarray(written, dtype=str)),
                "event_type_key": ((), str(run.event_type_key)),
                "series_columns": ("series_column", numpy.asarray(run.series.columns, dtype=str)),
                "series_index_names": ("series_level", numpy.asarray(run.series.index.names, dtype=str)),
                "n_series_rows": ((), int(len(run.series))),
                "series_surge_ft": ("series_row", run.series["surge_ft"].to_numpy(dtype=float)),
                "series_mm_per_hr": ("series_row", run.series["mm_per_hr"].to_numpy(dtype=float)),
                "summary_columns": ("summary_column", numpy.asarray(run.summaries.columns, dtype=str)),
                "summary_values": (
                    ("summary_kept", "summary_row"),
                    numpy.asarray([[str(run.summaries[column].iloc[0])] for column in kept], dtype=str),
                ),
                "summary_kept_columns": ("summary_kept", numpy.asarray(kept, dtype=str)),
            }
        )
    finally:
        shutil.rmtree(workdir, ignore_errors=True)
