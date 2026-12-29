"""The two legacy units of the time-series synthesis that the equivalence tests compare the new code against.

Each function is the text of one legacy unit, kept as the pre-refactor side of a pair so that the unit can be run beside
the code that replaced it:

- `legacy_fill_and_extend` is `fill_rain_and_extend_surge_series` of `_utils.py` (lines 271-334): it fills a simulated
  event's missing rainfall with zero and its missing surge from the observed record, shifted to the event's peak.
- `legacy_finalising_cell` is the cell of `_b7_generate_time_series_from_event_stats.py` (lines 381-890) that finalises
  each event type's simulated series: it shifts the surge to the time-delay statistic, buffers and extends the series,
  adds a randomised tide, and writes the series and the summary of statistics.

The text of each unit is kept as it ran. The finalising cell read module-level settings, helper functions, two data
files and wrote three files; here the settings, the helpers (`fill_and_extend`, `random_tide`, `buffer_frame`,
`event_statistics`, `modelled_statistics`) and the file reads and writes (`store`) are handed in, so no name the text
reads is a global and the function can be called with any of them. The progress bar over the years is not kept, and the
files the cell wrote are written by `store`.
"""

from __future__ import annotations

import sys
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from typing import Protocol

import numpy as np
import pandas as pd

from multidriver_swg.pairs import pair_side

__all__ = ["EventTypeFinalised", "FinalisingStore", "legacy_fill_and_extend", "legacy_finalising_cell"]


@pair_side(pair="timeseries-synthesis.fill_and_extend", side="pre_refactor")
def legacy_fill_and_extend(
    df_tseries_sim_rain,
    s_tseries_sim_surge,
    ds_6min_water_levels_mrms_res,
    prev_obs_start=None,
    row_surge_event=None,
    arbirary_start_date=None,
    obs_start_hardcode=None,
):
    """The legacy function that fills a simulated event's rainfall and surge from the observed record.

    Missing rainfall is filled with zero. A surge series with a gap is replaced by the observed surge over the same span,
    shifted so that its peak is the simulated peak; the span starts at `prev_obs_start` (moved back by the gap before the
    first surge step) or at `obs_start_hardcode`, and a call that gives neither raises. Returns the filled surge, the
    filled rainfall, and the start and end of the observed span used.
    """
    # fill missing rain data with 0, fill missing surge data by retrieving more data from the observed event
    # time series and shifting it using the same adjustment as the previous rescaling
    df_tseries_sim_rain_filled = df_tseries_sim_rain.fillna(0)
    s_tseries_sim_surge_filled = s_tseries_sim_surge.copy()
    if prev_obs_start is not None:
        first_idx_with_surge = s_tseries_sim_surge.dropna().index.min()
        first_idx = s_tseries_sim_surge.index.min()
        # if the first timestep with surge has values, there is no need to backfill
        if first_idx_with_surge <= first_idx:
            obs_start = prev_obs_start
        else:  # otherwise, compute how far back we must look in the record to complete the dataset
            time_needed = first_idx_with_surge - first_idx
            obs_start = prev_obs_start - time_needed
    # elif row_surge_event is not None: # index based on index of max surge
    #     obs_start = lookup_obs_surge_event_start(row_surge_event, arbirary_start_date, s_tseries_sim_surge)
    elif obs_start_hardcode is not None:
        obs_start = obs_start_hardcode
        pass
    # define event end to ensure the number of necessary tsteps are gathered by adding the entire duration to the obs_start
    sim_duration = s_tseries_sim_surge.index.max() - s_tseries_sim_surge.index.min()
    obs_end = obs_start + sim_duration
    if (obs_end - obs_start) != sim_duration:
        sys.exit("ERROR: The observed event duration does not align with the simulated event duration")
    if s_tseries_sim_surge.isna().any():
        s_obs_tseries_surge = ds_6min_water_levels_mrms_res.sel(date_time=slice(obs_start, obs_end))[
            "surge_ft"
        ].to_dataframe()["surge_ft"]
        if row_surge_event is not None:
            surge_adjustement = row_surge_event["surge_peak_ft"] - row_surge_event["obs_surge_peak_ft"]
            if not np.isclose(
                (row_surge_event["obs_surge_peak_ft"] + surge_adjustement), row_surge_event["surge_peak_ft"]
            ):
                sys.exit("error: i messed up in my calculation of the observed event surge scaling")
            if (s_obs_tseries_surge.index.max() - s_obs_tseries_surge.index.min()) != sim_duration:
                sys.exit("ERROR: Duration of simulated and observed time series does not line up")
            if len(s_tseries_sim_surge) != len(s_obs_tseries_surge):
                sys.exit("ERROR: The number of timesteps in the simulated and observed time series does not line up")
            s_obs_surge_shifted_tomatch_sim = s_obs_tseries_surge + surge_adjustement
        else:  # no change
            s_obs_surge_shifted_tomatch_sim = s_obs_tseries_surge
        # make sure the time series line up
        # reindex the simulated surge tseries
        s_tseries_sim_surge_reindexed = s_tseries_sim_surge.copy()
        s_tseries_sim_surge_reindexed.index = (
            s_tseries_sim_surge_reindexed.index - s_tseries_sim_surge_reindexed.index.min()
        )
        # define the locs to compare witht the extended series
        locs_to_compare = s_tseries_sim_surge_reindexed.dropna().index
        # reindex the observed time series
        s_obs_surge_shifted_tomatch_sim_reindexed = s_obs_surge_shifted_tomatch_sim.copy()
        s_obs_surge_shifted_tomatch_sim_reindexed.index = (
            s_obs_surge_shifted_tomatch_sim_reindexed.index - s_obs_surge_shifted_tomatch_sim_reindexed.index.min()
        )
        abs_diffs = abs(
            s_obs_surge_shifted_tomatch_sim_reindexed.loc[locs_to_compare]
            - s_tseries_sim_surge_reindexed.loc[locs_to_compare]
        ).sum()
        if not np.isclose(abs_diffs.sum(), 0):
            s_obs_surge_shifted_tomatch_sim_reindexed.name = "obs"
            s_tseries_sim_surge_reindexed.name = "sim"
            sim_surge_peak_lead = (
                (s_tseries_sim_surge_reindexed.idxmax() - s_obs_surge_shifted_tomatch_sim_reindexed.idxmax())
                / np.timedelta64(1, "h")
                * 60
            )
            print(f"Peaks are off by {sim_surge_peak_lead} minutes")
            pd.concat([s_obs_surge_shifted_tomatch_sim_reindexed, s_tseries_sim_surge_reindexed], axis=1).plot()
            sys.exit(
                "ERROR: The matching indices of the rescaled surge event does not align with the surge dataset used for filling missing values"
            )
        s_tseries_sim_surge_filled = pd.Series(s_obs_surge_shifted_tomatch_sim.values, index=s_tseries_sim_surge.index)
        s_tseries_sim_surge_filled.name = s_tseries_sim_surge.name
    return s_tseries_sim_surge_filled, df_tseries_sim_rain_filled, obs_start, obs_end


class FinalisingStore(Protocol):
    """What the finalising cell reads from and writes to disk, handed in so the cell's text holds no path or file format."""

    def rescaled_summaries(self, event_type_key: str) -> pd.DataFrame:
        """The rescaling summaries of this event type, indexed by event id and rescaling attempt."""

    def read_series(self, event_type_key: str, sim_event_id: object) -> object:
        """One simulated event's rescaled series as a dataset indexed by event id, attempt and time step."""

    def write_summaries(self, event_type_key: str, summaries: pd.DataFrame) -> None:
        """Write the event type's final summary table."""

    def write_series(self, event_type_key: str, series: pd.DataFrame) -> None:
        """Write the event type's final time series."""


@dataclass(frozen=True)
class EventTypeFinalised:
    """What the finalising cell holds after one event type: its final summary table and its final time series."""

    event_type_key: str
    summaries: pd.DataFrame
    series: pd.DataFrame


@pair_side(pair="timeseries-synthesis.finalising_cell", side="pre_refactor")
def legacy_finalising_cell(
    *,
    event_summaries: Mapping[str, pd.DataFrame],
    simulations: Mapping[str, pd.DataFrame],
    modelled_statistics: Callable[[str], Sequence[str]],
    event_counts: pd.DataFrame,
    observed_record: object,
    store: FinalisingStore,
    fill_and_extend: Callable[..., tuple[pd.Series, pd.DataFrame, pd.Timestamp, pd.Timestamp]],
    random_tide: Callable[..., tuple[pd.Series, pd.Series, pd.Timedelta]],
    buffer_frame: Callable[..., pd.DataFrame],
    event_statistics: Callable[..., pd.DataFrame],
    skip: Sequence[str],
    arbirary_start_date: pd.Timestamp,
    t_window_h_to_shift_tidal_tseries: float,
    timeseries_buffer_around_peaks_h: float,
    timeseries_buffer_before_first_rain_h: float,
    compound_event_time_window_multiplier: float,
    max_strm_len: pd.Timedelta,
    surge_threshold_to_determine_event_limits: float,
    rtol: float,
    atol: float,
) -> list[EventTypeFinalised]:
    """The legacy finalising cell: for each event type, shift, buffer, extend and tide each simulated event, and write the results.

    For every event type not in `skip` the cell takes each simulated event of the type's rescaled summaries, fills and
    extends its rain and surge series, shifts the surge to the time-delay statistic, reindexes to the buffers, adds a
    randomised tide, trims the series to the longest observed event, and updates the summary statistics from the final
    series. Returns one `EventTypeFinalised` per event type run, in order.
    """
    lst_all_modeled_stats = []
    for event_type_key in event_summaries:
        modeled_stats = modelled_statistics(event_type_key)
        for col in modeled_stats:
            if col not in lst_all_modeled_stats:
                lst_all_modeled_stats.append(col)
    lst_modeled_stats_not_in_all = []
    for event_type_key in event_summaries:
        modeled_stats = modelled_statistics(event_type_key)
        for stat in lst_all_modeled_stats:
            if stat not in modeled_stats:  # noqa: SIM102
                if stat not in lst_modeled_stats_not_in_all:
                    lst_modeled_stats_not_in_all.append(stat)

    df_occurences_sim = event_counts

    runs: list[EventTypeFinalised] = []
    for event_type_key in event_summaries:
        modeled_stats = modelled_statistics(event_type_key)
        rain_intensity_stat = None
        for col in modeled_stats:
            if col == "precip_depth_mm":
                continue
            if "surge" in col:
                continue
            else:
                rain_intensity_stat = col
        if event_type_key in skip:
            print(f"while script is in development, skipping {skip}")
            continue
        print(f"Finalizing time series for {event_type_key}")
        col_event_type = np.nan
        for col in df_occurences_sim.columns:
            if col in event_type_key:
                col_event_type = col
        s_counts_by_year = df_occurences_sim[col_event_type]
        n_events_to_simulate = s_counts_by_year.sum()
        df_obs_summaries = event_summaries[event_type_key]
        lst_s_summaries = []
        lst_df_tseries = []

        df_raw_copula_event_sims = simulations[event_type_key]  # noqa: F841
        df_sim_event_summaries = store.rescaled_summaries(event_type_key)

        n_valid_events_to_extract = n_events_to_simulate  # len(df_raw_copula_event_sims[df_raw_copula_event_sims["year"] < n_years_to_simulate])
        # return desired number of valid rainfall events (where rain rescaling is na AND the simulated depth is not na)
        df_sim_event_summaries_valid_rainfall = df_sim_event_summaries[
            (df_sim_event_summaries["rain_rescaling_problems"].isna())
            & (~df_sim_event_summaries["precip_depth_mm"].isna())
        ].iloc[0:n_valid_events_to_extract, :]
        idx_valid_rain_event = df_sim_event_summaries_valid_rainfall.reset_index()["sim_event_id"].unique()
        if len(idx_valid_rain_event) != n_valid_events_to_extract:
            sys.exit("ERROR: NUMBER OF UNIQUE VALID RAINFALL EVENTS DOES NOT EQUAL THE TARGET NUMBER")
        # return corresopnding surge for those events using the first valid rescaling attempt (not necessarily the same as the rescaling attempt used for rainfall)
        df_sim_event_summaries_subset = df_sim_event_summaries.loc[pd.IndexSlice[idx_valid_rain_event, :], :]
        df_sim_event_summaries_valid_surge = df_sim_event_summaries_subset[
            (df_sim_event_summaries_subset["surge_rescaling_problems"].isna())
            & (~df_sim_event_summaries_subset["surge_peak_ft"].isna())
        ]
        idx_surge_first_valid_rescaling = (
            df_sim_event_summaries_valid_surge.reset_index().groupby("sim_event_id")["rescaling_attempt"].min()
        )
        if len(idx_surge_first_valid_rescaling.index) != n_valid_events_to_extract:
            sys.exit("ERROR: NUMBER OF UNIQUE VALID SURGE EVENTS DOES NOT EQUAL THE TARGET NUMBER")
        # this ensures that the FIRST valid surge event (if there were multiple somehow) is selected for rescaling
        df_sim_event_summaries_valid_surge = df_sim_event_summaries_valid_surge.loc[
            pd.IndexSlice[idx_valid_rain_event, idx_surge_first_valid_rescaling.values], :
        ]
        # loop through to extract the first valid surge sim for each event id
        # loop through each year and event id
        iloc_sim_event_id = -1
        for year, n_events in s_counts_by_year.items():
            for event_id in np.arange(1, n_events + 1):
                # if (year == 102) and (event_id == 1):
                iloc_sim_event_id += 1
                sim_event_idx = idx_valid_rain_event[iloc_sim_event_id]
                try:
                    ds_sim_event_tseries = store.read_series(event_type_key, sim_event_idx)
                    df_sim_event_tseries = ds_sim_event_tseries.to_dataframe()
                    og_surge_peak_idxmax = df_sim_event_tseries.surge_ft.idxmax()  # noqa: F841
                    og_surge_peak = df_sim_event_tseries.surge_ft.max()  # noqa: F841
                except:  # noqa: E722
                    pass

                # converting indicies from time deltas to datetimes with an arbitrary start date (so I don't have to worry about negative time deltas which I guess are fine but harder to wrap my head around)
                row_rain_event = (
                    df_sim_event_summaries_valid_rainfall.reset_index().set_index("sim_event_id").loc[sim_event_idx, :]
                )
                row_surge_event = (
                    df_sim_event_summaries_valid_surge.reset_index().set_index("sim_event_id").loc[sim_event_idx, :]
                )

                idx_targets = row_rain_event[row_rain_event.index.str.contains("target")].index
                if (row_surge_event[idx_targets] != row_rain_event[idx_targets]).sum() > 0:
                    sys.exit("Rain and sim event statistic targets do not line up")
                if row_rain_event["rescaling_attempt"] != row_rain_event["rescaling_attempt"]:
                    sys.exit("work")

                if len(row_rain_event.shape) > 1:
                    sys.exit(f"Sim event id {sim_event_idx} is returning multiple rescaling attempts for rain event")
                if len(row_surge_event.shape) > 1:
                    sys.exit(f"Sim event id {sim_event_idx} is returning multiple rescaling attempts for surge event")

                col_rain = df_sim_event_tseries.filter(regex="^(?!.*surge)").columns

                df_tseries_sim_rain = df_sim_event_tseries.loc[
                    pd.IndexSlice[sim_event_idx, row_rain_event["rescaling_attempt"], :], col_rain
                ].droplevel(["sim_event_id", "rescaling_attempt"])
                s_tseries_sim_surge = df_sim_event_tseries.loc[
                    pd.IndexSlice[sim_event_idx, row_surge_event["rescaling_attempt"], :], "surge_ft"
                ].droplevel(["sim_event_id", "rescaling_attempt"])

                # assign arbitrary date
                df_tseries_sim_rain.index = df_tseries_sim_rain.index + arbirary_start_date
                s_tseries_sim_surge.index = s_tseries_sim_surge.index + arbirary_start_date

                s_tseries_sim_surge_filled, df_tseries_sim_rain_filled, shifted_obs_start, shifted_obs_end = (
                    fill_and_extend(
                        df_tseries_sim_rain,
                        s_tseries_sim_surge,
                        observed_record,
                        prev_obs_start=row_surge_event.loc["obs_event_start_surge"],
                        row_surge_event=row_surge_event,
                        arbirary_start_date=arbirary_start_date,
                    )
                )
                tstep = pd.Series(df_tseries_sim_rain_filled.index.diff()).mode().iloc[0]
                # identify time delay statistic
                s_tdelay_stat = row_rain_event[row_rain_event.index.str.contains("after")]
                if len(s_tdelay_stat) > 1:
                    sys.exit(
                        "ERROR: more than 1 time delay statistic has been identified; need to figure out what's going on"
                    )
                # shift time series to honor time delay statistic
                if s_tdelay_stat.index[0] == "surge_peak_after_rain_peak_h_target":
                    current_max_mm_per_hr_tstep = df_tseries_sim_rain_filled["mm_per_hr"].idxmax()
                    current_max_surge_tstep = s_tseries_sim_surge_filled.idxmax()
                    current_surge_after_rain_peak_h = (
                        current_max_surge_tstep - current_max_mm_per_hr_tstep
                    ) / np.timedelta64(1, "h")
                    shift_surge_h = s_tdelay_stat.iloc[0] - current_surge_after_rain_peak_h
                    tdelt_shift_surge = pd.Timedelta(shift_surge_h, "h").round(tstep)
                    # shift dataset
                    s_tseries_sim_surge_filled_shifted = s_tseries_sim_surge_filled.copy()
                    s_tseries_sim_surge_filled_shifted.index = s_tseries_sim_surge_filled.index + tdelt_shift_surge
                    new_max_surge_tstep = s_tseries_sim_surge_filled_shifted.idxmax()
                    new_surge_after_rain_peak_h = (new_max_surge_tstep - current_max_mm_per_hr_tstep) / np.timedelta64(
                        1, "h"
                    )
                    # confirm that shift was achived
                    if abs(new_surge_after_rain_peak_h - s_tdelay_stat.iloc[0]) > (tstep / np.timedelta64(1, "h")):
                        sys.exit("ERROR: MISCALCULATED SHIFT. DESIRED TIME DELAY NOT ACHIEVED IN SIMULATED TIME SERIES")
                else:
                    tdelay_stat = s_tdelay_stat.index[0]
                    maxmean_surge_dur = int(tdelay_stat.split("surge")[0].split("_")[-1].split("hr")[0])
                    maxmean_rain_dur = int(tdelay_stat.split("after_")[1].split("_")[0].split("hr")[0])
                    # compute the needed shift to the surge time series
                    df_rain_summaries = event_statistics(
                        df_tseries_sim_rain_filled["mm_per_hr"].to_frame(),
                        lst_time_durations_h_to_analyze=[maxmean_rain_dur],
                        varname=df_tseries_sim_rain_filled["mm_per_hr"].name,
                        agg_stat="mean",
                    )
                    current_max_mean_mm_per_hr_tstep = df_rain_summaries.iloc[0, 1]
                    df_stats_surge = event_statistics(
                        s_tseries_sim_surge_filled.to_frame(),
                        lst_time_durations_h_to_analyze=[maxmean_surge_dur],
                        varname="surge",
                        agg_stat="mean",
                    )
                    current_max_mean_surge_tstep = df_stats_surge.iloc[0, 1]
                    current_surge_after_rain_peak_h = (
                        current_max_mean_surge_tstep - current_max_mean_mm_per_hr_tstep
                    ) / np.timedelta64(1, "h")
                    shift_surge_h = s_tdelay_stat.iloc[0] - current_surge_after_rain_peak_h
                    tdelt_shift_surge = pd.Timedelta(shift_surge_h, "h").round(tstep)
                    # shift dataset
                    s_tseries_sim_surge_filled_shifted = s_tseries_sim_surge_filled.copy()
                    s_tseries_sim_surge_filled_shifted.index = s_tseries_sim_surge_filled.index + tdelt_shift_surge
                    # verify target shift has been achieved
                    df_stats_surge = event_statistics(
                        s_tseries_sim_surge_filled_shifted.to_frame(),
                        lst_time_durations_h_to_analyze=[maxmean_surge_dur],
                        varname="surge",
                        agg_stat="mean",
                    )
                    new_max_mean_surge_tstep = df_stats_surge.iloc[0, 1]
                    new_surge_after_rain_peak_h = (
                        new_max_mean_surge_tstep - current_max_mean_mm_per_hr_tstep
                    ) / np.timedelta64(1, "h")
                    # confirm that shift was achived
                    if abs(new_surge_after_rain_peak_h - s_tdelay_stat.iloc[0]) > (tstep / np.timedelta64(1, "h")):
                        sys.exit("ERROR: MISCALCULATED SHIFT. DESIRED TIME DELAY NOT ACHIEVED IN SIMULATED TIME SERIES")
                s_event_summary = pd.Series().astype(object)
                s_event_summary.loc[s_tdelay_stat.index[0].split("_target")[0]] = new_surge_after_rain_peak_h

                # reindex rain and surge time series to the maximum upper and lower bounds
                df_tseries_combined = pd.concat(
                    [df_tseries_sim_rain_filled, s_tseries_sim_surge_filled_shifted], axis=1
                )
                if len(pd.Series(df_tseries_combined.index.diff()).dropna().unique()) > 1:
                    # if the gap between the rainfall and surge event is so large that no rainfall actually falls during the surge event, this can sometimes introduce a gap the time series
                    # reindexing...
                    idx_name = df_tseries_combined.index.name
                    constant_tstep_index = pd.date_range(
                        start=df_tseries_combined.index.min(), end=df_tseries_combined.index.max(), freq=tstep
                    )
                    df_tseries_combined = df_tseries_combined.reindex(constant_tstep_index)
                    df_tseries_combined.index.name = idx_name
                # update so that the start date is the arbitrary start date
                df_tseries_combined.index = (
                    df_tseries_combined.index - df_tseries_combined.index.min() + arbirary_start_date
                )
                df_tseries_combined = buffer_frame(df_tseries_combined, arbirary_start_date)
                s_tseries_sim_surge_filled, df_tseries_sim_rain_filled, shifted_obs_start, shifted_obs_end = (
                    fill_and_extend(
                        df_tseries_sim_rain=df_tseries_combined[col_rain],
                        s_tseries_sim_surge=df_tseries_combined["surge_ft"],
                        ds_6min_water_levels_mrms_res=observed_record,
                        prev_obs_start=shifted_obs_start,
                        row_surge_event=row_surge_event,
                        arbirary_start_date=arbirary_start_date,
                    )
                )
                # generate a randomized tide component
                s_obs_tseries_tide_shifted, s_tseries_sim_wlevel, tide_shift_hrs = random_tide(
                    s_tseries_sim_surge_filled,
                    observed_record,
                    t_window_h_to_shift_tidal_tseries,
                    shifted_obs_start,
                    shifted_obs_end,
                )
                df_tseries_combined = pd.concat(
                    [
                        s_tseries_sim_wlevel,
                        s_tseries_sim_surge_filled,
                        s_obs_tseries_tide_shifted,
                        df_tseries_sim_rain_filled,
                    ],
                    axis=1,
                )
                df_tseries_combined.index.name = "timestep"

                # combine rain and surge event information into single pandas series
                row_surge_event = row_surge_event.rename(index=dict(rescaling_attempt="rescaling_attempt_surge"))  # noqa: C408
                row_rain_event = row_rain_event.rename(index=dict(rescaling_attempt="rescaling_attempt_rain"))  # noqa: C408
                all_indices = pd.Series(data=(list(row_surge_event.index) + list(row_rain_event.index))).unique()
                overlapping_indices = row_surge_event[row_surge_event.index.isin(row_rain_event.index)].index
                overlapping_indices_non_equal = row_surge_event.loc[overlapping_indices][
                    row_surge_event.loc[overlapping_indices] != row_rain_event.loc[overlapping_indices]
                ].index
                for idx in all_indices:
                    if idx in overlapping_indices_non_equal:
                        if "surge" in idx:
                            s_event_summary.loc[idx] = row_surge_event.loc[idx]
                        elif ("rain" in idx) or ("precip" in idx) or ("mm_per_hr"):  # noqa: SIM222
                            s_event_summary.loc[idx] = row_rain_event.loc[idx]
                    elif (
                        idx in overlapping_indices
                    ):  # the values are equal so it doesn't matter which row i pull it from
                        s_event_summary.loc[idx] = row_surge_event.loc[idx]
                    elif idx in row_surge_event.index:
                        s_event_summary.loc[idx] = row_surge_event.loc[idx]
                    elif idx in row_rain_event.index:
                        s_event_summary.loc[idx] = row_rain_event.loc[idx]

                # reindex on tiemstep
                df_tseries_combined_time_indexed = df_tseries_combined.copy()
                # update length of time series to honor the max duration of observed events for rain and surge
                dur_obs_max = (df_obs_summaries["event_end"] - df_obs_summaries["event_start"]).max()
                dur_event = df_tseries_combined_time_indexed.index.max() - df_tseries_combined_time_indexed.index.min()
                # depending on the type of event, handle the event duration

                if dur_event > dur_obs_max:
                    og_idx = df_tseries_combined_time_indexed.index
                    if event_type_key == "rain_events":
                        # reindex based on rainfall alone
                        s_rain = df_tseries_combined_time_indexed["mm_per_hr"]
                        idx_with_rain = s_rain[s_rain > 0].index
                        df_rain = s_rain.loc[idx_with_rain.min() : idx_with_rain.max()].to_frame()
                        df_rain["surge_ft"] = np.nan
                        df_rain_reindexed = buffer_frame(df_rain, arbirary_start_date=None)
                        min_rain_index = df_rain_reindexed.index
                        dur_rain = min_rain_index.max() - min_rain_index.min()
                        # compute 3 possible indices with either the minimum rain index, the max preceding time, or the max proceeding time
                        print(
                            "I want to change this so that if the peak surge occurs outside the time window of the rainfall, that the timeseries is extended just as much as it needs to be"
                        )
                        sys.exit(
                            "Does it really make sense to use dur_obs_max here rather than max_strm_len? I guess this could allow this event to be converted into a compound event."
                        )
                        max_extension_from_first_or_last_rain = dur_obs_max - dur_rain
                        min_possible_first_tstep = max(
                            min_rain_index.min() - max_extension_from_first_or_last_rain, og_idx.min()
                        )
                        max_possible_last_tstep = min(
                            min_rain_index.max() + max_extension_from_first_or_last_rain, og_idx.max()
                        )
                        # identify which index yields the highest peak surge
                        lst_possible_idxs = [
                            min_rain_index,
                            pd.date_range(min_possible_first_tstep, min_rain_index.max(), freq=tstep),
                            pd.date_range(min_rain_index.min(), max_possible_last_tstep, freq=tstep),
                        ]
                        iloc_idx_with_max_surge = greatest_peak_surge = -9999
                        for i, idx in enumerate(lst_possible_idxs):
                            peak_surge = df_tseries_combined_time_indexed.loc[idx]["surge_ft"].max()
                            if peak_surge > greatest_peak_surge:
                                greatest_peak_surge = peak_surge
                                iloc_idx_with_max_surge = i
                        # reindex the time series using the selected index
                        new_idx = lst_possible_idxs[iloc_idx_with_max_surge]
                        final_idx_selection = pd.date_range(
                            max(new_idx.min(), og_idx.min()), min(new_idx.max(), og_idx.max()), freq=tstep
                        )
                        df_tseries_combined = df_tseries_combined.loc[final_idx_selection, :]
                    else:
                        if event_type_key == "surge_events":
                            dur_comp = max_strm_len
                        elif event_type_key == "compound_events":  # legacy event-table key (DQ-1)
                            dur_comp = (dur_obs_max * compound_event_time_window_multiplier).round(tstep)
                        # find the indices of significant surge time steps
                        s_surge = df_tseries_combined_time_indexed["surge_ft"]
                        idx_significant_surge = s_surge[s_surge >= surge_threshold_to_determine_event_limits].index
                        s_surge = s_surge.loc[idx_significant_surge.min() : idx_significant_surge.max()]
                        # compute possible start and end times around significant surge
                        dur_significant_surge = idx_significant_surge.max() - idx_significant_surge.min()
                        if dur_significant_surge > dur_comp:
                            # choose the duration with the max moving average surge
                            s_surge_mean_rolling = (
                                s_surge.rolling(dur_comp, min_periods=int(dur_comp / tstep), closed="left")
                                .mean()
                                .dropna()
                            )
                            new_upper_bound_index = s_surge_mean_rolling.idxmax()
                            s_surge = s_surge.loc[new_upper_bound_index - dur_comp : new_upper_bound_index]
                        # reindex to buffer around surge stats to compute the mininum index to capture the surge
                        if len(s_surge) > 0:
                            df_surge = s_surge.to_frame()
                            df_surge["mm_per_hr"] = np.nan
                            df_surge_reindexed = buffer_frame(df_surge, arbirary_start_date=None)
                            min_surge_index = df_surge_reindexed.index
                            max_extension_from_first_or_last_surge = dur_obs_max - dur_significant_surge
                            min_possible_first_tstep = max(
                                min_surge_index.min() - max_extension_from_first_or_last_surge, og_idx.min()
                            )
                            max_possible_last_tstep = min(
                                min_surge_index.max() + max_extension_from_first_or_last_surge, og_idx.max()
                            )
                        else:
                            min_possible_first_tstep = og_idx.min()
                            max_possible_last_tstep = og_idx.max()
                        # compute a rolling sum over the max storm length across the range of possible event indices
                        s_rain_depths = df_tseries_combined_time_indexed.loc[
                            min_possible_first_tstep:max_possible_last_tstep, "mm_per_hr"
                        ] * (tstep / np.timedelta64(1, "h"))
                        if s_rain_depths.sum() > 0:
                            s_rain_depths_rolling = (
                                s_rain_depths.rolling(dur_comp, min_periods=1, closed="left").sum().dropna()
                            )
                            # find the timeframe that maximizes rain depth
                            timeframe_endtime = s_rain_depths_rolling[
                                s_rain_depths_rolling == s_rain_depths_rolling.max()
                            ].index.min()
                            # generate new index that captures all the event characteristics
                            s_rain_depths_target_window = s_rain_depths[
                                timeframe_endtime - dur_comp : timeframe_endtime
                            ]
                            rain_indices = s_rain_depths_target_window[s_rain_depths_target_window > 0].index
                        else:
                            rain_indices = min_surge_index
                        new_idx = pd.date_range(
                            min(rain_indices.min(), min_surge_index.min()),
                            max(rain_indices.max(), min_surge_index.max()),
                            freq=tstep,
                        )
                        final_idx_selection = pd.date_range(
                            max(new_idx.min(), og_idx.min()), min(new_idx.max(), og_idx.max()), freq=tstep
                        )
                        # buffer rainfall and storm surge
                        df_tseries_combined = buffer_frame(
                            df_tseries_combined_time_indexed.loc[final_idx_selection, :], arbirary_start_date=None
                        )
                    #     if dur_event > dur_obs_max*2:
                # finally, buffer based on water level series
                df_tseries_combined = buffer_frame(
                    df_tseries_combined, arbirary_start_date=None, wlevel_varname="waterlevel_ft"
                )
                if (
                    df_tseries_combined_time_indexed.loc[df_tseries_combined.dropna().index, :]
                    - df_tseries_combined.dropna()
                ).sum().sum() != 0:
                    sys.exit("The indexing is getting messed up when managing time series lengths")
                # verify time series alignment with observed indices
                s_obs_tseries_surge = observed_record.sel(date_time=slice(shifted_obs_start, shifted_obs_end))[
                    "surge_ft"
                ].to_dataframe()["surge_ft"]
                surge_adjustement = row_surge_event["surge_peak_ft"] - row_surge_event["obs_surge_peak_ft"]
                s_obs_surge_shifted_tomatch_sim = s_obs_tseries_surge + surge_adjustement
                if (
                    df_tseries_combined_time_indexed["surge_ft"].values - s_obs_surge_shifted_tomatch_sim.values
                ).sum() != 0:
                    sys.exit("The indexing is messed up with the observed start and end dates")
                if df_tseries_combined.isna().any().any():
                    # if the data has already been gathered
                    og_idx = df_tseries_combined_time_indexed.index
                    new_idx = df_tseries_combined.index
                    if (new_idx.min() >= og_idx.min()) and (new_idx.max() <= og_idx.max()):
                        df_tseries_combined = df_tseries_combined_time_indexed.loc[df_tseries_combined.index]
                    else:
                        # hard code an event start time based on confirmed indices
                        tdiff = df_tseries_combined.index.min() - df_tseries_combined_time_indexed.index.min()
                        obs_start_hardcode = shifted_obs_start + tdiff
                        # if tdiff/np.timedelta64(1, "h") < 0:
                        # print("Here")
                        df_tseries_sim_rain = df_tseries_combined[col_rain]
                        s_tseries_sim_surge = df_tseries_combined["surge_ft"]
                        # print("Working on extending final time serise...........")
                        try:
                            (
                                s_tseries_sim_surge_filled,
                                df_tseries_sim_rain_filled,
                                shifted_obs_start,
                                shifted_obs_end,
                            ) = fill_and_extend(
                                df_tseries_sim_rain=df_tseries_combined[col_rain],
                                s_tseries_sim_surge=df_tseries_combined["surge_ft"],
                                ds_6min_water_levels_mrms_res=observed_record,
                                obs_start_hardcode=obs_start_hardcode,
                                row_surge_event=row_surge_event,
                                arbirary_start_date=arbirary_start_date,
                            )
                        except:  # noqa: E722
                            sys.exit("ds;lfkjsd;lfkjs it's still not working")
                        # fill water level and tide
                        s_obs_tseries_tide_extended = observed_record.sel(
                            date_time=slice(shifted_obs_start + tide_shift_hrs, shifted_obs_end + tide_shift_hrs)
                        )["tide_ft"].to_dataframe()["tide_ft"]
                        s_obs_tseries_tide_extended.index = (
                            s_tseries_sim_surge_filled.index
                        )  # - s_tseries_sim_surge_filled.index.min() + arbirary_start_date
                        # make sure the extended time time series lines up
                        if (
                            pd.concat(
                                [df_tseries_combined_time_indexed["tide_ft"], s_obs_tseries_tide_extended], axis=1
                            )
                            .dropna()
                            .diff(axis=1)
                            .dropna(axis=1)
                            .max()
                            .iloc[0]
                            > 0
                        ):
                            s_obs_tseries_tide_extended.name = "tide_ft_extended"
                            pd.concat(
                                [df_tseries_combined_time_indexed["tide_ft"], s_obs_tseries_tide_extended], axis=1
                            ).dropna().plot()
                            sys.exit("error - the extended tide time series does not line up with original")
                        # compute extended water level time series
                        s_tseries_sim_wlevel = s_tseries_sim_surge_filled + s_obs_tseries_tide_extended
                        s_tseries_sim_wlevel.name = "waterlevel_ft"
                        df_tseries_combined = pd.concat(
                            [
                                s_tseries_sim_wlevel,
                                s_tseries_sim_surge_filled,
                                s_obs_tseries_tide_extended,
                                df_tseries_sim_rain_filled,
                            ],
                            axis=1,
                        )
                df_tseries_combined.index = (
                    df_tseries_combined.index - df_tseries_combined.index.min() + arbirary_start_date
                )
                df_tseries_combined.index.name = "timestep"
                df_tseries_combined["event_type"] = col_event_type
                df_tseries_combined["year"] = year
                df_tseries_combined["event_id"] = event_id
                dur_event = df_tseries_combined.index.max() - df_tseries_combined.index.min()
                if dur_event > (dur_obs_max + np.timedelta64(timeseries_buffer_around_peaks_h * 3, "h")):
                    if event_type_key == "compound_events":  # legacy event-table key (DQ-1)
                        if dur_event > (
                            dur_obs_max * compound_event_time_window_multiplier
                            + np.timedelta64(
                                timeseries_buffer_around_peaks_h + timeseries_buffer_before_first_rain_h, "h"
                            )
                        ):
                            sys.exit(f"what's going on here ({event_type_key})?")
                    else:
                        sys.exit("what's going on here?")

                df_tseries_combined = df_tseries_combined.reset_index().set_index(
                    ["event_type", "year", "event_id", "timestep"]
                )

                # if shifting and buffering time series changed event statistics, update them in the event summaries table
                # surge statistics
                tseries_val = df_tseries_combined["surge_ft"].max()
                og_smry_var = "surge_peak_ft"
                if tseries_val != s_event_summary.loc[og_smry_var]:
                    s_event_summary.loc[og_smry_var] = tseries_val
                    # print warning if the values aren't close
                    if not np.isclose(tseries_val, s_event_summary.loc[og_smry_var], rtol=rtol, atol=atol):
                        sys.exit(
                            f"WARNING: shifting the event in time led to a change in {og_smry_var} ({s_event_summary.loc[og_smry_var]} --> {tseries_val})"
                        )
                # update rain summmary stats
                tseries_val = (df_tseries_combined["mm_per_hr"] * (tstep / np.timedelta64(1, "h"))).sum()
                og_smry_var = "precip_depth_mm"
                if tseries_val != s_event_summary.loc[og_smry_var]:
                    s_event_summary.loc[og_smry_var] = tseries_val
                    # print warning if the values aren't close
                    if not np.isclose(tseries_val, s_event_summary.loc[og_smry_var], rtol=rtol, atol=atol):
                        sys.exit(
                            f"WARNING: shifting the event in time led to a change in {og_smry_var} ({s_event_summary.loc[og_smry_var]} --> {tseries_val})"
                        )
                maxmean_rain_dur = int(rain_intensity_stat.split("_")[1].split("hr")[0])
                df_rain_summaries = event_statistics(
                    df_tseries_combined["mm_per_hr"].to_frame(),
                    lst_time_durations_h_to_analyze=[maxmean_rain_dur],
                    varname=df_tseries_combined["mm_per_hr"].name,
                    agg_stat="mean",
                )
                og_smry_var = rain_intensity_stat
                tseries_val = df_rain_summaries.iloc[0,].loc[og_smry_var]
                if tseries_val != s_event_summary.loc[og_smry_var]:
                    s_event_summary.loc[og_smry_var] = tseries_val
                    # print warning if the values aren't close
                    if not np.isclose(tseries_val, s_event_summary.loc[og_smry_var], rtol=rtol, atol=atol):
                        sys.exit(
                            f"WARNING: shifting the event in time led to a change in {og_smry_var} ({s_event_summary.loc[og_smry_var]} --> {tseries_val})"
                        )
                # udpate time delay summary stats
                if s_tdelay_stat.index[0] == "surge_peak_after_rain_peak_h_target":
                    current_max_mm_per_hr_tstep = (
                        df_tseries_combined.reset_index().set_index("timestep")["mm_per_hr"].idxmax()
                    )
                    current_max_surge_tstep = (
                        df_tseries_combined.reset_index().set_index("timestep")["surge_ft"].idxmax()
                    )
                    current_surge_after_rain_peak_h = (
                        current_max_surge_tstep - current_max_mm_per_hr_tstep
                    ) / np.timedelta64(1, "h")
                    diff_from_target_state_h = s_tdelay_stat.iloc[0] - current_surge_after_rain_peak_h
                    diff_from_target_state_h = pd.Timedelta(diff_from_target_state_h, "h").round(
                        tstep
                    ) / np.timedelta64(1, "h")
                else:  # s_tdelay_stat.index[0] == 'max_mean_16hrsurge_peak_after_16hrrain_peak_h_target':
                    tdelay_stat = s_tdelay_stat.index[0]
                    maxmean_surge_dur = int(tdelay_stat.split("surge")[0].split("_")[-1].split("hr")[0])
                    maxmean_rain_dur = int(tdelay_stat.split("after_")[1].split("_")[0].split("hr")[0])
                    # compute the needed shift to the surge time series
                    df_rain_summaries = event_statistics(
                        df_tseries_combined["mm_per_hr"].to_frame(),
                        lst_time_durations_h_to_analyze=[maxmean_rain_dur],
                        varname=df_tseries_combined["mm_per_hr"].name,
                        agg_stat="mean",
                    )
                    current_max_mean_mm_per_hr_tstep = df_rain_summaries.iloc[0, 1]
                    df_stats_surge = event_statistics(
                        df_tseries_combined["surge_ft"].to_frame(),
                        lst_time_durations_h_to_analyze=[maxmean_surge_dur],
                        varname="surge",
                        agg_stat="mean",
                    )
                    current_max_mean_surge_tstep = df_stats_surge.iloc[0, 1]
                    current_surge_after_rain_peak_h = (
                        current_max_mean_surge_tstep - current_max_mean_mm_per_hr_tstep
                    ) / np.timedelta64(1, "h")
                    diff_from_target_state_h = s_tdelay_stat.iloc[0] - current_surge_after_rain_peak_h
                    diff_from_target_state_h = pd.Timedelta(diff_from_target_state_h, "h").round(
                        tstep
                    ) / np.timedelta64(1, "h")
                if s_event_summary.loc[s_tdelay_stat.index[0].split("_target")[0]] != current_surge_after_rain_peak_h:
                    # print("Warning: Shifted and buffered time series no longer matches the targeted time delay statistic")
                    s_event_summary.loc[s_tdelay_stat.index[0].split("_target")[0]] = current_surge_after_rain_peak_h

                # add other summary statistics to the row

                s_event_summary.loc["obs_event_start_surge_shifted"] = shifted_obs_start
                s_event_summary.loc["obs_event_end_surge_shifted"] = shifted_obs_end
                s_event_summary.loc["obs_wlevel_peak_ft"] = (
                    observed_record.sel(date_time=slice(shifted_obs_start, shifted_obs_end))["waterlevel_ft"]
                    .to_dataframe()["waterlevel_ft"]
                    .max()
                )
                s_event_summary.loc["obs_tide_shift_hrs"] = tide_shift_hrs
                s_event_summary.loc["sim_event_idx"] = sim_event_idx
                s_event_summary.name = sim_event_idx
                s_event_summary.loc["event_id"] = event_id
                s_event_summary.loc["year"] = year
                s_event_summary.loc["event_type"] = col_event_type
                # make sure all modeled stats are included
                stat = "surge_peak_after_rain_peak"
                if stat not in s_event_summary.index:
                    current_max_mm_per_hr_tstep = (
                        df_tseries_combined.reset_index().set_index("timestep")["mm_per_hr"].idxmax()
                    )
                    current_max_surge_tstep = (
                        df_tseries_combined.reset_index().set_index("timestep")["surge_ft"].idxmax()
                    )
                    current_surge_after_rain_peak_h = (
                        current_max_surge_tstep - current_max_mm_per_hr_tstep
                    ) / np.timedelta64(1, "h")
                    s_event_summary.loc[stat] = current_surge_after_rain_peak_h
                for stat in lst_modeled_stats_not_in_all:
                    if stat not in s_event_summary.index:
                        if "after" in stat:
                            maxmean_surge_dur = int(stat.split("surge")[0].split("_")[-1].split("hr")[0])
                            maxmean_rain_dur = int(stat.split("after_")[1].split("_")[0].split("hr")[0])
                            df_rain_summaries = event_statistics(
                                df_tseries_combined["mm_per_hr"].to_frame(),
                                lst_time_durations_h_to_analyze=[maxmean_rain_dur],
                                varname=df_tseries_combined["mm_per_hr"].name,
                                agg_stat="mean",
                            )
                            current_max_mean_mm_per_hr_tstep = df_rain_summaries.iloc[0, 1]
                            df_stats_surge = event_statistics(
                                df_tseries_combined["surge_ft"].to_frame(),
                                lst_time_durations_h_to_analyze=[maxmean_surge_dur],
                                varname="surge",
                                agg_stat="mean",
                            )
                            current_max_mean_surge_tstep = df_stats_surge.iloc[0, 1]
                            current_surge_after_rain_peak_h = (
                                current_max_mean_surge_tstep - current_max_mean_mm_per_hr_tstep
                            ) / np.timedelta64(1, "h")
                            s_event_summary.loc[stat] = current_surge_after_rain_peak_h
                        else:
                            sys.exit("need to code for this situation")
                lst_df_tseries.append(df_tseries_combined)
                lst_s_summaries.append(s_event_summary)

                if np.isnan(s_event_summary["precip_depth_mm"]) or np.isnan(s_event_summary["surge_peak_ft"]):
                    sys.exit("found a problem event idx")

                # if there is missing precip or surge data, break the loop
        # write to file
        print("Writing event summary and time series files....")
        df_summaries = pd.concat(lst_s_summaries, axis=1).T
        df_summaries = df_summaries.set_index(["event_type", "year", "event_id"])
        df_tseries = pd.concat(lst_df_tseries)
        store.write_summaries(event_type_key, df_summaries)
        store.write_series(event_type_key, df_tseries)
        runs.append(EventTypeFinalised(event_type_key, df_summaries, df_tseries))
    return runs
