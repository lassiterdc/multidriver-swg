"""The legacy buffer that lengthens an event's series around its peak surge and its significant rainfall.

The legacy function `reindex_to_buffer_significant_rain_and_surge` (`_utils.py:335-398`) extends the index of an event's
series so that the series holds a set number of hours either side of the surge peak, a set number of hours after the last
block of rainfall that carries a set fraction of the event's rain, and a set number of hours before the first rain, and it
can re-date the series to an arbitrary start. It belongs to this system because the buffer is what the synthesis of an
event series reads, and it is built once here: the pre-refactor side of the combined-statistics pair of
combined-event-identification calls it, and its own equivalence test is registered under this system.

`legacy_event_buffer` is the legacy text. The three module-level settings the legacy text read (the buffer around the
peaks, the buffer before the first rain, and the rain-depth fraction that triggers an extension) are keyword arguments
here, because a pre-refactor run supplies them. The function is not one side of a registered pair: no current-side
function replaces it in this run, which reads its record windows from the event-statistics pair instead of buffering a
series, so it carries no ledger entry of its own.
"""

from __future__ import annotations

import numpy as np
import pandas as pd

__all__ = ["legacy_event_buffer"]


def legacy_event_buffer(
    df_tseries: pd.DataFrame,
    arbirary_start_date: pd.Timestamp | None = None,
    wlevel_varname: str = "surge_ft",
    *,
    timeseries_buffer_around_peaks_h: float,
    timeseries_buffer_before_first_rain_h: float,
    buffer_window_raindepth_fraction_to_trigger_tserties_extension: float,
) -> pd.DataFrame:
    """The frame `df_tseries` reindexed so it honours the buffers around the peak surge and the significant rain.

    The frame has a datetime index, a surge column named `wlevel_varname` and a rainfall-intensity column `mm_per_hr`.
    The index is extended after the peak surge, before the peak surge, after the last block of rain whose depth is at least
    the configured fraction of the event's rain, and before the first rain, and the frame is reindexed to the extended
    index when that index differs from its own. When `arbirary_start_date` is given and the new index starts elsewhere,
    the index is shifted to start there. The argument name keeps the legacy spelling.
    """
    idx_name = df_tseries.index.name
    # reindex to honor time buffers if adjustments are needed
    new_tstep_index = df_tseries.index.copy()
    tstep = pd.Series(df_tseries.index.diff()).mode().iloc[0]
    if not df_tseries[wlevel_varname].isna().all():
        ## reindex to buffer around peak surge
        idx_peak_surge = df_tseries[wlevel_varname].dropna().idxmax()
        dur_after_peak_surge_h = (new_tstep_index.max() - idx_peak_surge) / np.timedelta64(1, "h")
        dur_before_peak_surge_h = (idx_peak_surge - new_tstep_index.min()) / np.timedelta64(1, "h")
        ### add buffer after peak surge
        if dur_after_peak_surge_h < timeseries_buffer_around_peaks_h:
            new_end = idx_peak_surge + pd.Timedelta(timeseries_buffer_around_peaks_h, "h")
            new_tstep_index = pd.date_range(start=new_tstep_index.min(), end=new_end, freq=tstep)
        ### add buffer before peak surge
        if dur_before_peak_surge_h < timeseries_buffer_around_peaks_h:
            new_start = idx_peak_surge - pd.Timedelta(timeseries_buffer_around_peaks_h, "h")
            new_tstep_index = pd.date_range(start=new_start, end=new_tstep_index.max(), freq=tstep)
    if not df_tseries["mm_per_hr"].isna().all():
        ## reindex based on rainfall
        ### make sure there is a warm up period before the first
        s_rain_depth = df_tseries["mm_per_hr"].dropna() * (tstep / np.timedelta64(1, "h"))
        idx_nonzero = s_rain_depth[s_rain_depth > 0].index
        s_rain_depth = s_rain_depth.loc[idx_nonzero.min() : idx_nonzero.max()]
        idx_first_tstep_with_rain = idx_nonzero.min()
        dur_before_first_rain = (idx_first_tstep_with_rain - new_tstep_index.min()) / np.timedelta64(1, "h")
        ### make sure that there is a buffer after the last plug of significant rainfall
        tot_depth = s_rain_depth.sum()
        s_rain_depth_preceding_sums = s_rain_depth.resample(
            rule=pd.Timedelta(timeseries_buffer_around_peaks_h, "h"), origin="end", closed="left"
        ).sum()
        s_rain_depth_preceding_raindepth_fractions = s_rain_depth_preceding_sums / tot_depth
        s_rain_depth_preceding_significant_raindepth_fractions = s_rain_depth_preceding_raindepth_fractions[
            s_rain_depth_preceding_raindepth_fractions >= buffer_window_raindepth_fraction_to_trigger_tserties_extension
        ]
        idx_last_significant_plug_of_rainfall = s_rain_depth_preceding_significant_raindepth_fractions.index.max()
        dur_after_last_significant_rain = (
            new_tstep_index.max() - idx_last_significant_plug_of_rainfall
        ) / np.timedelta64(1, "h")
        ### add buffer after last significant rain plug
        if dur_after_last_significant_rain < timeseries_buffer_around_peaks_h:
            new_end = idx_last_significant_plug_of_rainfall + pd.Timedelta(timeseries_buffer_around_peaks_h, "h")
            new_tstep_index = pd.date_range(start=new_tstep_index.min(), end=new_end, freq=tstep)
        ### add buffer before first rain fall
        if dur_before_first_rain < timeseries_buffer_before_first_rain_h:
            new_start = idx_first_tstep_with_rain - pd.Timedelta(timeseries_buffer_before_first_rain_h, "h")
            new_tstep_index = pd.date_range(start=new_start, end=new_tstep_index.max(), freq=tstep)
    # if the index is unchanged, do nothing; otherwise, reindex the dataset
    reindex = True
    if len(new_tstep_index) == len(df_tseries.index) and (new_tstep_index != df_tseries.index).sum() == 0:
        reindex = False  # same length and every index value identical: do not reindex
    if reindex:  # otherwise, reindex
        df_tseries = df_tseries.reindex(new_tstep_index)
        # if new min index is before arbitrary start date, shift it
        if arbirary_start_date is not None and df_tseries.index.min() != arbirary_start_date:
            df_tseries.index = df_tseries.index - df_tseries.index.min() + arbirary_start_date
        df_tseries.index.name = idx_name
    return df_tseries
