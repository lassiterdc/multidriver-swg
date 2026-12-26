"""The pre-refactor sides of the two univariate event-frequency-assessment pairs.

`empirical_univariate_labels` is the pre-refactor side of `event-frequency-assessment.univariate-assignment` and
carries the flood toolkit's empirical assignment (`__utils.py:1940-1998`), with its series assignment
(`__utils.py:1916-1939`), return-period conversion (`__utils.py:2574-2592`) and exceedance conversion
(`__utils.py:1513-1525`) inside its reachable code. `empirical_target_interval` is the pre-refactor side of
`event-frequency-assessment.univariate-target-interval` and carries the legacy bootstrap (`__utils.py:2023-2126`),
its associated-value lookup (`__utils.py:2340-2387`) and its interval aggregation (`__utils.py:2432-2496`). Every
plotting position comes from the vendored `empirical.calculate_positions` with the run's configured `(alpha, beta)`.

The legacy module-level settings the extracted units read are arguments of these functions: the synthetic-year count
of the occurrence record (`N_YEARS_SYNTHESIZED`), the configured rain windows (`RAIN_WINDOWS_MIN`), the plotting
convention (`ALPHA`, `BETA`), the duplicate-value switch (`ASSIGN_DUP_VALS_MAX_RETURN`), the interval alpha
(`FLD_RTRN_PD_ALPHA`), the bootstrap sample count and the target return periods. The bootstrap draws each `bs_id` from
its own `numpy.random.RandomState` keyed through `SeedKeyring.object_seed`, never from numpy's global stream. A draw
whose resampled years hold no event is kept out of the aggregate and counted in `empty_replicates`, the departure the
pair's ledger entry records.

The generated events are turned into the legacy event grid (event type, synthetic year, event id, time step) so the
carried arithmetic reads the same tables the legacy functions read. Display names follow the approved ruling: rain
rows and entries carry `rain_depth` at each configured duration, and water-level rows and entries carry `surge_peak` at
duration `step`.
"""

from __future__ import annotations

import math
from collections.abc import Mapping, Sequence
from types import MappingProxyType
from typing import Any

import numpy as np
import pandas as pd
import xarray as xr

from multidriver_swg.combined_event_identification.statistics import StatisticKey
from multidriver_swg.event_frequency_assessment import intervals, labelling
from multidriver_swg.event_frequency_assessment.empirical import calculate_positions
from multidriver_swg.event_frequency_assessment.generated import ORIGIN, GeneratedEvent
from multidriver_swg.pairs import pair_side
from multidriver_swg.run_configuration.seed_propagation import SeedKeyring

__all__ = [
    "PAIR_ASSIGNMENT",
    "PAIR_TARGET_INTERVAL",
    "PreRefactorError",
    "analyze_bootstrapped_samples",
    "bs_sample_of_univariate_event_return_period",
    "calculate_return_period",
    "compute_return_periods",
    "compute_return_periods_for_series",
    "compute_univariate_event_return_periods",
    "empirical_target_interval",
    "empirical_univariate_labels",
    "return_vars_associated_with_event_stat",
]

PAIR_ASSIGNMENT = labelling.PAIR_ASSIGNMENT
PAIR_TARGET_INTERVAL = intervals.PAIR_ID

_RAIN_VARIABLES = ("rain", "rainfall")
_SURGE_VARIABLES = ("surge", "storm_tide", "boundary")
_RAIN_STATISTIC = "rain_depth"
_SURGE_STATISTIC = "surge_peak"
_STEP_DURATION = "step"
_WATERLEVEL_COLUMN = "max_waterlevel_m"
_FORMULATION = "empirical_univar_return_pd_yrs"
_EVENT_COLUMN = "event_type.year.event_id"
_INDEX_COLUMNS = ["bs_id", "formulation", "event_stat", "return_period_yrs"]
_REASON_NO_EVENT = "no generated event"
_REASON_NO_REPLICATE = "no replicate drew an event year"


class PreRefactorError(ValueError):
    """A pre-refactor input or legacy grid this module refuses, naming the event, field or argument at fault."""


def _rain_window_varname(rain_window_min: int) -> str:
    """The legacy variable name of the rain window of `rain_window_min` minutes."""
    rain_window_h = rain_window_min / 60
    sfx = f"{int(rain_window_h)}hr_0min" if rain_window_h >= 1 else f"0hr_{int(rain_window_min)}min"
    return f"max_{sfx}_mm"


def _duration_minutes(duration: pd.Timedelta | str) -> int:
    """The whole number of minutes `duration` states, refusing a non-positive or fractional-minute duration."""
    try:
        span = pd.Timedelta(duration)
    except ValueError as error:
        raise PreRefactorError(f"rain duration {duration!r} is not a duration pandas reads: {error}") from error
    minute = pd.Timedelta(minutes=1)
    if pd.isna(span) or span <= pd.Timedelta(0) or span % minute != pd.Timedelta(0):
        raise PreRefactorError(f"rain duration {duration!r} is not a whole positive number of minutes")
    return int(span // minute)


def _rain_windows(rain_durations: Sequence[pd.Timedelta | str]) -> tuple[tuple[int, str, str], ...]:
    """`(minutes, duration text, legacy variable name)` for each configured rain duration, refusing collisions."""
    windows: list[tuple[int, str, str]] = []
    seen: dict[str, str] = {}
    for duration in rain_durations:
        text = str(duration)
        minutes = _duration_minutes(duration)
        varname = _rain_window_varname(minutes)
        if varname in seen:
            raise PreRefactorError(
                f"rain durations {seen[varname]!r} and {text!r} name the same legacy window {varname!r}: two windows "
                "would share one legacy column"
            )
        seen[varname] = text
        windows.append((minutes, text, varname))
    return tuple(windows)


def _display_statistics(windows: Sequence[tuple[int, str, str]]) -> dict[str, tuple[str, str]]:
    """The legacy variable name to `(statistic, duration)` the approved ruling publishes."""
    display = {_WATERLEVEL_COLUMN: (_SURGE_STATISTIC, _STEP_DURATION)}
    for _, duration, varname in windows:
        display[varname] = (_RAIN_STATISTIC, duration)
    return display


def _slot_identity(event_type: str, year: int, event_id: int) -> str:
    return f"{event_type}_{year}_{event_id}"


def _event_parts(event: GeneratedEvent) -> tuple[str, int, int]:
    """The event type, synthetic year and event number of `event`'s slot key."""
    parts = event.identity.rsplit("_", 2)
    if len(parts) != 3 or not parts[0] or not parts[1].isdigit() or not parts[2].isdigit():
        raise PreRefactorError(
            f"generated event identity {event.identity!r} is not a slot key `{{event_type}}_{{year}}_{{event_number}}`"
        )
    return parts[0], int(parts[1]), int(parts[2])


def _first_series(series: Mapping[str, pd.Series], names: Sequence[str]) -> pd.Series | None:
    for name in names:
        if name in series:
            return series[name]
    return None


def _place_series(target: np.ndarray, series: pd.Series, step: pd.Timedelta | None, identity: str) -> None:
    """Copy `series` into the leading positions of one legacy grid cell, refusing an unaligned index."""
    values = np.asarray(series.to_numpy(dtype=float))
    if len(values) > len(target):
        raise PreRefactorError(f"generated event {identity!r} is longer than the legacy grid's time step count")
    index = series.index
    if isinstance(index, pd.DatetimeIndex):
        elapsed = pd.TimedeltaIndex(index - ORIGIN)
    elif isinstance(index, pd.TimedeltaIndex):
        elapsed = index
    else:
        raise PreRefactorError(f"generated event {identity!r} series is not indexed by stamps or elapsed times")
    if len(values) == 1:
        if pd.Timedelta(elapsed[0]) != pd.Timedelta(0):
            raise PreRefactorError(f"generated event {identity!r} does not start at the elapsed origin")
    elif step is None:
        raise PreRefactorError(f"generated event {identity!r} states more than one sample and no step")
    else:
        expected = pd.TimedeltaIndex([step * position for position in range(len(values))])
        if not pd.TimedeltaIndex(elapsed).equals(expected):
            raise PreRefactorError(
                f"generated event {identity!r} is not on the legacy grid's uniform step from the elapsed origin"
            )
    target[: len(values)] = values


def _legacy_dataset(generated: Sequence[GeneratedEvent]) -> xr.Dataset:
    """The generated events on the legacy `(event_type, year, event_id, timestep)` grid with `mm_per_hr` and `waterlevel_m`."""
    if not generated:
        raise PreRefactorError("no generated event: the legacy assignment reads at least one event's series")
    steps = {event.step for event in generated if event.step is not None}
    if len(steps) > 1:
        raise PreRefactorError(
            f"generated events state more than one step {sorted(str(step) for step in steps)}: the legacy grid holds "
            "one time step"
        )
    if not steps:
        raise PreRefactorError(
            "no generated event states a step: a legacy window cannot be read on single-sample events"
        )
    step = next(iter(steps))
    assert step is not None
    parts = {_event_parts(event) for event in generated}
    event_types = sorted({part[0] for part in parts})
    years = sorted({part[1] for part in parts})
    event_ids = sorted({part[2] for part in parts})
    length = max(len(series) for event in generated for series in event.series.values())
    shape = (len(event_types), len(years), len(event_ids), length)
    rain = np.full(shape, np.nan, dtype=float)
    water = np.full(shape, np.nan, dtype=float)
    for event in generated:
        event_type, year, event_id = _event_parts(event)
        i = event_types.index(event_type)
        j = years.index(year)
        k = event_ids.index(event_id)
        rain_series = _first_series(event.series, _RAIN_VARIABLES)
        surge_series = _first_series(event.series, _SURGE_VARIABLES)
        if rain_series is not None:
            _place_series(rain[i, j, k, :], rain_series, event.step, event.identity)
        if surge_series is not None:
            _place_series(water[i, j, k, :], surge_series, event.step, event.identity)
    dims = ("event_type", "year", "event_id", "timestep")
    coords = {
        "event_type": event_types,
        "year": years,
        "event_id": event_ids,
        "timestep": pd.TimedeltaIndex([step * position for position in range(length)]),
    }
    return xr.Dataset({"mm_per_hr": (dims, rain), "waterlevel_m": (dims, water)}, coords=coords)


def calculate_return_period(
    positions: Sequence[float] | pd.Series, n_years: int, n_events: int
) -> pd.Series | np.ndarray:
    """The legacy exceedance conversion `1 / ((1 - F) * n_events / n_years)` with positions clipped off 0 and 1."""
    positions = positions.clip(min=1e-10, max=1 - 1e-10)
    events_per_year = n_events / n_years
    exceedance_prob = 1 - positions
    return_period_yrs = 1 / (exceedance_prob * events_per_year)
    return return_period_yrs


def compute_return_periods(
    s_event_stat: pd.Series,
    n_years: int,
    alpha: float,
    beta: float,
    varname: str | None = None,
) -> pd.DataFrame:
    """The legacy empirical assignment of one statistic series: values, plotting positions and return periods."""
    if varname is None:
        varname = s_event_stat.name
    s_event_stat = s_event_stat.sort_values()
    og_idx = s_event_stat.index
    s_event_stat = s_event_stat.reset_index(drop=True)
    n_events = len(s_event_stat)
    plt_pos = calculate_positions(s_event_stat.to_numpy(dtype=float), alpha, beta)
    rtrn_pds = calculate_return_period(plt_pos, n_years, n_events)
    s_plt_pos = pd.Series(plt_pos)
    s_plt_pos.name = f"{varname}_emp_cdf"
    s_retrn_pd = pd.Series(rtrn_pds)
    s_retrn_pd.name = f"{varname}_return_pd_yrs"
    df_result = pd.concat([s_event_stat, s_plt_pos, s_retrn_pd], axis=1)
    df_result.index = og_idx
    return df_result


def compute_return_periods_for_series(
    og_series: pd.Series,
    n_years: int,
    varname: str | None = None,
    *,
    alpha: float,
    beta: float,
    assign_dup_vals_max_return: bool,
) -> pd.DataFrame:
    """The legacy series wrapper: assignment plus the optional duplicate-value maximum-return reduction."""
    series_to_analyze = og_series.copy()
    og_name = og_series.name
    if varname is None:
        varname = og_name
    series_to_analyze.name = varname
    df_result = compute_return_periods(series_to_analyze, n_years, alpha, beta, varname)
    og_index = df_result.index
    df_result = df_result.reset_index(drop=True)
    if assign_dup_vals_max_return:
        s_vals = df_result[varname]
        idx_max_rtrn_by_val = df_result.groupby(varname).idxmax().iloc[:, 0]
        df_result_maxrtrn = df_result.loc[idx_max_rtrn_by_val, :].reset_index(drop=True).set_index(varname)
        df_result = s_vals.to_frame().join(df_result_maxrtrn, how="left", on=varname)
    df_result.index = og_index
    df_result = df_result.rename(columns={varname: og_name})
    return df_result.sort_index()


def compute_univariate_event_return_periods(
    ds_sim_tseries: xr.Dataset,
    *,
    n_years: int,
    rain_windows_min: Sequence[int],
    alpha: float,
    beta: float,
    assign_dup_vals_max_return: bool,
) -> tuple[pd.DataFrame, pd.DataFrame]:
    """The legacy univariate empirical assignment of the generated event grid: water-level and rain tables."""
    idx_valid_events = ds_sim_tseries.isel(timestep=0)["mm_per_hr"].to_dataframe().dropna().index
    lst_df_rain_return_pds = []
    for rain_window_min in rain_windows_min:
        rain_window_h = rain_window_min / 60
        varname = _rain_window_varname(rain_window_min)
        sim_tstep_hr = pd.Series(ds_sim_tseries.timestep.values).diff().mode().loc[0] / np.timedelta64(1, "h")
        tsteps_per_target_window = int(rain_window_h / sim_tstep_hr)
        da_precip_max_depth_in_window = (
            (ds_sim_tseries["mm_per_hr"] * sim_tstep_hr)
            .fillna(0)
            .rolling(timestep=tsteps_per_target_window, min_periods=1)
            .sum()
            .max(dim="timestep")
        )
        s_max_rain_in_target_window = (
            da_precip_max_depth_in_window.to_dataframe()["mm_per_hr"]
            .reset_index()
            .drop_duplicates()
            .set_index(idx_valid_events.names)
            .loc[idx_valid_events]["mm_per_hr"]
        )
        s_max_rain_in_target_window.name = varname
        df_emp_rain_rtrn_pds = compute_return_periods_for_series(
            s_max_rain_in_target_window,
            n_years,
            alpha=alpha,
            beta=beta,
            assign_dup_vals_max_return=assign_dup_vals_max_return,
        )
        lst_df_rain_return_pds.append(df_emp_rain_rtrn_pds)
    if lst_df_rain_return_pds:
        df_rain_return_pds = pd.concat(lst_df_rain_return_pds, axis=1)
    else:
        df_rain_return_pds = pd.DataFrame(index=idx_valid_events)
    s_max_sea_wlevel_per_event = ds_sim_tseries["waterlevel_m"].max("timestep").to_dataframe()["waterlevel_m"].dropna()
    s_max_sea_wlevel_per_event.name = _WATERLEVEL_COLUMN
    df_wlevel_return_pds = compute_return_periods_for_series(
        s_max_sea_wlevel_per_event,
        n_years,
        alpha=alpha,
        beta=beta,
        assign_dup_vals_max_return=assign_dup_vals_max_return,
    )
    return df_wlevel_return_pds, df_rain_return_pds


def return_vars_associated_with_event_stat(s_row_og: pd.Series, df_event_all_stats_og: pd.DataFrame) -> pd.Series:
    """The legacy associated-value lookup of a picked event's statistic columns, as `q1`, `q2`, `q3`."""
    cols_vals = df_event_all_stats_og.columns[
        [("emp_cdf" not in col) and ("return_pd" not in col) for col in df_event_all_stats_og.columns]
    ]
    df_event_all_stats = df_event_all_stats_og.loc[:, cols_vals].copy()
    s_row = s_row_og.copy()
    lst_of_stats = s_row.filter(like="event_stat").iloc[0].split(",")
    event_type, year, event_id = (
        s_row["event_type"],
        int(s_row["year"]),
        int(s_row["event_id"]),
    )
    s_event_stats = pd.Series(index=["q1", "q2", "q3"]).astype(float)
    for q_idx, substat in enumerate(lst_of_stats):
        if substat in df_event_all_stats.columns:
            val = df_event_all_stats.loc[pd.IndexSlice[event_type, year, event_id], substat]
        elif substat == "w":
            val = df_event_all_stats.loc[pd.IndexSlice[event_type, year, event_id], _WATERLEVEL_COLUMN]
        else:
            rain_stat = df_event_all_stats.columns[[f"_{substat}" in col for col in df_event_all_stats.columns]]
            if len(rain_stat) != 1:
                raise PreRefactorError(
                    f"event statistic {substat!r} matches {len(rain_stat)} columns of the legacy stats table, not one"
                )
            val = df_event_all_stats.loc[pd.IndexSlice[event_type, year, event_id], rain_stat[0]]
        s_event_stats.iloc[q_idx] = val
    return s_event_stats


def analyze_bootstrapped_samples(
    frames: Sequence[pd.DataFrame],
    colname_event_idx: str,
    lst_idx: Sequence[str],
    df_event_all_stats: pd.DataFrame,
    *,
    interval_alpha: float,
) -> tuple[pd.DataFrame, pd.DataFrame]:
    """The legacy interval aggregation: linear quantiles over `bs_id` and the unique picked-event table."""
    df_bs_return_pds = pd.concat(list(frames))
    if list(df_bs_return_pds.index.names) != list(lst_idx):
        raise PreRefactorError(
            f"bootstrap samples are indexed by {list(df_bs_return_pds.index.names)}, not by {list(lst_idx)}"
        )
    mask_non_dups = ~df_bs_return_pds.reset_index().duplicated()
    df_bs_return_pds = df_bs_return_pds[mask_non_dups.values]

    ds_bs_return_pds = df_bs_return_pds.to_xarray()
    formulations = ds_bs_return_pds["formulation"].values
    lst_df_cis = []
    lst_df_unique_events = []
    cols_vals = df_event_all_stats.columns[
        [("emp_cdf" not in col) and ("return_pd" not in col) for col in df_event_all_stats.columns]
    ]
    df_event_all_stats = df_event_all_stats.loc[:, cols_vals]

    for form in formulations:
        df_confidence_intervals = (
            ds_bs_return_pds.sel(formulation=form)[f"{form}_og"]
            .quantile(
                [interval_alpha / 2, 0.5, (1 - interval_alpha / 2)],
                dim="bs_id",
                method="linear",
            )
            .to_dataframe()
        )
        lst_df_cis.append(df_confidence_intervals)
        df_unique_events = (
            ds_bs_return_pds.sel(formulation=form)[colname_event_idx]
            .to_dataframe()
            .reset_index()
            .drop(columns=["bs_id"])
            .drop_duplicates()
            .reset_index(drop=True)
        )
        event_ids = df_unique_events[colname_event_idx].apply(
            lambda x: pd.Series(x.split("."), index=colname_event_idx.split("."))
        )
        df_unique_events = pd.concat([df_unique_events.drop(columns=colname_event_idx), event_ids], axis=1)
        df_event_stats = df_unique_events.apply(
            return_vars_associated_with_event_stat,
            **{"df_event_all_stats_og": df_event_all_stats},
            axis=1,
        )
        df_unique_events = pd.concat([df_unique_events, df_event_stats], axis=1)
        lst_df_unique_events.append(df_unique_events)
    df_return_pd_cis = pd.concat(lst_df_cis, axis=1).sort_index()
    df_unique_events = pd.concat(lst_df_unique_events, axis=0)
    df_unique_events = df_unique_events.set_index(["formulation", "return_period_yrs", "event_stat"]).sort_index()
    df_unique_events = df_unique_events.dropna(axis=1, how="all")
    return df_return_pd_cis, df_unique_events


def bs_sample_of_univariate_event_return_period(
    bs_id: int,
    ds_sim_tseries: xr.Dataset,
    df_wlevel_return_pds_og: pd.DataFrame,
    df_rain_return_pds_og: pd.DataFrame,
    *,
    n_years: int,
    rain_windows_min: Sequence[int],
    alpha: float,
    beta: float,
    assign_dup_vals_max_return: bool,
    targets: Sequence[float],
    random_state: np.random.RandomState,
) -> pd.DataFrame | None:
    """One legacy bootstrap replicate: resample synthetic years, recompute return periods, pick per target.

    The draw comes from `random_state` rather than numpy's module-level generator. A draw whose resampled years
    hold no event leaves an empty sample, on which the legacy body would fail: this body returns `None` so the
    caller counts the replicate and never redraws or reseeds it.
    """
    ar_sim_years = np.arange(n_years)
    resampled_years = pd.Series(random_state.choice(ar_sim_years, size=n_years, replace=True))
    resampled_years = resampled_years[resampled_years.isin(ds_sim_tseries.year.to_series())]
    if len(resampled_years) == 0:
        return None
    ds_sim_tseries_bs = ds_sim_tseries.sel(year=resampled_years.values).load()
    df_wlevel_return_pds_bs, df_rain_return_pds_bs = compute_univariate_event_return_periods(
        ds_sim_tseries_bs,
        n_years=n_years,
        rain_windows_min=rain_windows_min,
        alpha=alpha,
        beta=beta,
        assign_dup_vals_max_return=assign_dup_vals_max_return,
    )
    df_event_all_stats = pd.concat([df_wlevel_return_pds_bs, df_rain_return_pds_bs], axis=1)
    cols_vals = df_event_all_stats.columns[
        [("emp_cdf" not in col) and ("return_pd" not in col) for col in df_event_all_stats.columns]
    ]
    df_event_all_stats_og = pd.concat([df_wlevel_return_pds_og, df_rain_return_pds_og], axis=1)
    lst_df_rtrn_pds = []
    for event_stat in cols_vals:
        relevant_cols = df_event_all_stats.columns[[(event_stat in col) for col in df_event_all_stats.columns]]
        df_vals_rtrn_and_cdf = df_event_all_stats.loc[:, relevant_cols]
        for trgt_rtrn in targets:
            idx_rtrn_pd = (
                (df_vals_rtrn_and_cdf.filter(like="return_pd").iloc[:, 0] - trgt_rtrn)
                .reset_index(drop=True)
                .abs()
                .idxmin()
            )
            s_vals_rtrn_and_cdf_trgt = df_vals_rtrn_and_cdf.iloc[idx_rtrn_pd, :]
            event_idx = s_vals_rtrn_and_cdf_trgt.name
            event_idx_colname = ""
            event_idx_str = ""
            first = True
            for idx, name in enumerate(df_vals_rtrn_and_cdf.index.names):
                if first is not True:
                    event_idx_colname += "."
                    event_idx_str += "."
                event_idx_colname += f"{name}"
                event_idx_str += f"{str(event_idx[idx])}"
                first = False
            formulation = "empirical_univar_"
            s_vals_rtrn_and_cdf_trgt.loc[event_idx_colname] = event_idx_str
            s_vals_rtrn_and_cdf_trgt.loc["return_period_yrs"] = trgt_rtrn
            s_vals_rtrn_and_cdf_trgt.loc["formulation"] = f"{formulation}return_pd_yrs"
            s_vals_rtrn_and_cdf_trgt.loc["event_stat"] = event_stat
            s_og_event = df_event_all_stats_og.loc[event_idx, relevant_cols]
            s_og_event = s_og_event.drop(event_stat)
            new_rows = [f"{idx}_og" for idx in s_og_event.index]
            s_og_event.index = new_rows

            df_output = pd.concat([s_vals_rtrn_and_cdf_trgt, s_og_event], axis=0).to_frame().T
            df_output = df_output.reset_index(drop=True).set_index(["formulation", "event_stat", "return_period_yrs"])
            stat_prefix = f"{event_stat}_"
            colnames = [
                (f"{formulation}{col.split(stat_prefix)[-1]}" if ("return" in col) or ("emp_cdf" in col) else col)
                for col in df_output.columns
            ]
            df_output.columns = colnames
            colnames.sort()
            lst_df_rtrn_pds.append(df_output.loc[:, colnames])
    df_bootstrapped_results = pd.concat(lst_df_rtrn_pds).sort_index()
    df_bootstrapped_results.loc[:, "bs_id"] = bs_id
    idx_cols = ["bs_id"] + df_bootstrapped_results.index.names
    lst_cols = list(df_bootstrapped_results.columns)
    lst_cols.sort()
    df_bootstrapped_results = df_bootstrapped_results.loc[:, lst_cols].reset_index().set_index(idx_cols)
    return df_bootstrapped_results


def _random_state(seed: int) -> np.random.RandomState:
    """The legacy stream of one bootstrap replicate: a local `RandomState`, never numpy's global stream."""
    return np.random.RandomState(seed)


def _require_argument(value: object, name: str) -> Any:
    if value is None:
        raise PreRefactorError(f"argument {name!r} is required by the pre-refactor side and is absent")
    return value


def _event_key(index: object) -> str:
    """The slot-key identity of a legacy `(event_type, year, event_id)` index label."""
    if not isinstance(index, tuple) or len(index) < 3:
        raise PreRefactorError(f"legacy table index label {index!r} is not an `(event_type, year, event_id)` tuple")
    return _slot_identity(str(index[0]), int(index[1]), int(index[2]))


def _clean_number(value: object) -> float | None:
    if value is None:
        return None
    if isinstance(value, bool) or not isinstance(value, int | float | np.floating | np.integer):
        try:
            number = float(str(value))
        except (TypeError, ValueError):
            return None
    else:
        number = float(value)
    if math.isnan(number):
        return None
    return number


@pair_side(pair="event-frequency-assessment.univariate-assignment", side="pre_refactor")
def empirical_univariate_labels(
    fits: object,
    selection: object,
    selection_id: str | None = None,
    observed: Sequence[object] = (),
    generated: Sequence[GeneratedEvent] = (),
    n_synthetic_years: int | None = None,
    *,
    rain_durations: Sequence[pd.Timedelta | str] = (),
    alpha: float | None = None,
    beta: float | None = None,
    assign_dup_vals_max_return: bool | None = None,
    variables: Mapping[StatisticKey, str] = MappingProxyType({}),
) -> labelling.LabelTable:
    """The pre-refactor univariate assignment: one empirical return-period row per event and legacy statistic.

    Current-side arguments (`fits`, `selection`, `selection_id`, `observed`, `variables`) are accepted so both sides of
    the pair share one signature and are not read here. Each generated event gets `rain_depth` at every configured rain
    duration and `surge_peak` at duration `step`, with method `empirical`, the synthetic-year count, and no fit,
    selection, record-year count, exceedance rate or interval.
    """
    del fits, selection, selection_id, observed, variables
    events = tuple(generated)
    if not events:
        return labelling.LabelTable(rows=labelling.build_label_frame(()), unlabelled=())
    years = _require_argument(n_synthetic_years, "n_synthetic_years")
    if isinstance(years, bool) or not isinstance(years, int) or years <= 0:
        raise PreRefactorError(f"argument 'n_synthetic_years' is {years!r}: it is a positive synthetic-year count")
    alpha_value = float(_require_argument(alpha, "alpha"))
    beta_value = float(_require_argument(beta, "beta"))
    assign_dup = _require_argument(assign_dup_vals_max_return, "assign_dup_vals_max_return")
    windows = _rain_windows(rain_durations)
    dataset = _legacy_dataset(events)
    df_wlevel, df_rain = compute_univariate_event_return_periods(
        dataset,
        n_years=years,
        rain_windows_min=[window[0] for window in windows],
        alpha=alpha_value,
        beta=beta_value,
        assign_dup_vals_max_return=bool(assign_dup),
    )
    rows: list[dict[str, Any]] = []
    for _, duration, varname in windows:
        rtrn_column = f"{varname}_return_pd_yrs"
        if rtrn_column not in df_rain.columns:
            continue
        for index_label, period in df_rain[rtrn_column].items():
            rows.append(
                {
                    "event": _event_key(index_label),
                    "statistic": _RAIN_STATISTIC,
                    "duration": duration,
                    "method": "empirical",
                    "return_period": float(period),
                    "n_synthetic_years": years,
                }
            )
    wlevel_column = f"{_WATERLEVEL_COLUMN}_return_pd_yrs"
    for index_label, period in df_wlevel[wlevel_column].items():
        rows.append(
            {
                "event": _event_key(index_label),
                "statistic": _SURGE_STATISTIC,
                "duration": _STEP_DURATION,
                "method": "empirical",
                "return_period": float(period),
                "n_synthetic_years": years,
            }
        )
    rows.sort(key=lambda row: (row["event"], row["statistic"], row["duration"]))
    return labelling.LabelTable(rows=labelling.build_label_frame(rows), unlabelled=())


@pair_side(pair="event-frequency-assessment.univariate-target-interval", side="pre_refactor")
def empirical_target_interval(
    participants: object,
    targets: Sequence[float],
    *,
    generated: Sequence[GeneratedEvent] = (),
    n_synthetic_years: int | None = None,
    rain_durations: Sequence[pd.Timedelta | str] = (),
    alpha: float | None = None,
    beta: float | None = None,
    assign_dup_vals_max_return: bool | None = None,
    interval_alpha: float | None = None,
    bootstrap_samples: int | None = None,
    keyring: SeedKeyring | None = None,
) -> dict[str, Any]:
    """The pre-refactor target-interval entry: the legacy bootstrap's quantiles and picked-event table.

    Current-side arguments (`participants`) are accepted so both sides share one signature and are not read here.
    Drawn replicates equal the extracted legacy bootstrap under each `bs_id`'s keyed `RandomState`; a replicate whose
    draw holds no event year contributes no rows and is counted in `empty_replicates`. With no generated event, or no
    replicate holding one, the entry is `unavailable` with its reason and the fitted forms are unaffected.
    """
    del participants
    target_values = tuple(float(target) for target in targets)
    if not generated:
        return {
            "status": "unavailable",
            "reason": _REASON_NO_EVENT,
            "replicates": 0 if bootstrap_samples is None else int(bootstrap_samples),
            "empty_replicates": 0,
            "quantiles": [],
            "picked_events": [],
        }
    years = _require_argument(n_synthetic_years, "n_synthetic_years")
    if isinstance(years, bool) or not isinstance(years, int) or years <= 0:
        raise PreRefactorError(f"argument 'n_synthetic_years' is {years!r}: it is a positive synthetic-year count")
    alpha_value = float(_require_argument(alpha, "alpha"))
    beta_value = float(_require_argument(beta, "beta"))
    assign_dup = bool(_require_argument(assign_dup_vals_max_return, "assign_dup_vals_max_return"))
    interval_alpha_value = float(_require_argument(interval_alpha, "interval_alpha"))
    if not 0.0 < interval_alpha_value < 1.0:
        raise PreRefactorError(
            f"argument 'interval_alpha' is {interval_alpha_value!r}: the legacy interval alpha is strictly between 0 and 1"
        )
    samples = _require_argument(bootstrap_samples, "bootstrap_samples")
    if isinstance(samples, bool) or not isinstance(samples, int) or samples <= 0:
        raise PreRefactorError(f"argument 'bootstrap_samples' is {samples!r}: it is a positive integer")
    keyring_value = _require_argument(keyring, "keyring")
    if not isinstance(keyring_value, SeedKeyring):
        raise PreRefactorError(f"argument 'keyring' is {keyring_value!r}: it is the run's SeedKeyring")
    windows = _rain_windows(rain_durations)
    display = _display_statistics(windows)
    dataset = _legacy_dataset(tuple(generated))
    df_wlevel_og, df_rain_og = compute_univariate_event_return_periods(
        dataset,
        n_years=years,
        rain_windows_min=[window[0] for window in windows],
        alpha=alpha_value,
        beta=beta_value,
        assign_dup_vals_max_return=assign_dup,
    )
    frames: list[pd.DataFrame] = []
    empty_replicates = 0
    for bs_id in range(samples):
        seed = keyring_value.object_seed(f"{PAIR_TARGET_INTERVAL}:{bs_id}")
        frame = bs_sample_of_univariate_event_return_period(
            bs_id,
            dataset,
            df_wlevel_og,
            df_rain_og,
            n_years=years,
            rain_windows_min=[window[0] for window in windows],
            alpha=alpha_value,
            beta=beta_value,
            assign_dup_vals_max_return=assign_dup,
            targets=target_values,
            random_state=_random_state(seed),
        )
        if frame is None:
            empty_replicates += 1
            continue
        frames.append(frame)
    if not frames:
        return {
            "status": "unavailable",
            "reason": _REASON_NO_REPLICATE,
            "replicates": samples,
            "empty_replicates": empty_replicates,
            "quantiles": [],
            "picked_events": [],
        }
    df_event_all_stats = pd.concat([df_wlevel_og, df_rain_og], axis=1)
    df_return_pd_cis, df_unique_events = analyze_bootstrapped_samples(
        frames,
        _EVENT_COLUMN,
        _INDEX_COLUMNS,
        df_event_all_stats,
        interval_alpha=interval_alpha_value,
    )
    quantiles = _quantile_entries(df_return_pd_cis, display, interval_alpha_value)
    picked_events = _picked_event_entries(df_unique_events, display)
    return {
        "status": "available",
        "reason": None,
        "replicates": samples,
        "empty_replicates": empty_replicates,
        "quantiles": quantiles,
        "picked_events": picked_events,
    }


def _statistic_display(display: Mapping[str, tuple[str, str]], event_stat: object) -> tuple[str, str]:
    name = str(event_stat)
    if name not in display:
        raise PreRefactorError(f"legacy statistic {name!r} names no configured rain window or water-level peak")
    return display[name]


def _quantile_entries(
    df_return_pd_cis: pd.DataFrame,
    display: Mapping[str, tuple[str, str]],
    interval_alpha: float,
) -> list[dict[str, Any]]:
    """The quantile rows of the legacy interval table, keyed by the published statistic and duration."""
    if df_return_pd_cis.empty:
        return []
    value_column = f"{_FORMULATION}_og"
    if value_column not in df_return_pd_cis.columns:
        raise PreRefactorError(
            f"the legacy interval table carries columns {list(df_return_pd_cis.columns)}, not {value_column!r}"
        )
    table = df_return_pd_cis.reset_index()
    collected: dict[tuple[str, float], dict[float, float]] = {}
    for _, row in table.iterrows():
        key = (str(row["event_stat"]), float(row["return_period_yrs"]))
        collected.setdefault(key, {})[float(row["quantile"])] = float(row[value_column])
    lower_q = interval_alpha / 2
    median_q = 0.5
    upper_q = 1 - interval_alpha / 2
    entries: list[dict[str, Any]] = []
    for (legacy_stat, target), values in collected.items():
        statistic, duration = _statistic_display(display, legacy_stat)
        entries.append(
            {
                "statistic": statistic,
                "duration": duration,
                "target": float(target),
                "lower": values[lower_q],
                "median": values[median_q],
                "upper": values[upper_q],
            }
        )
    entries.sort(key=lambda entry: (entry["statistic"], entry["duration"], entry["target"]))
    return entries


def _picked_event_entries(
    df_unique_events: pd.DataFrame, display: Mapping[str, tuple[str, str]]
) -> list[dict[str, Any]]:
    """The picked-event rows of the legacy bootstrap, keyed by the published statistic and duration."""
    if df_unique_events.empty:
        return []
    table = df_unique_events.reset_index()
    entries: list[dict[str, Any]] = []
    for _, row in table.iterrows():
        statistic, duration = _statistic_display(display, row["event_stat"])
        event_type = str(row["event_type"])
        year = int(row["year"])
        event_id = int(row["event_id"])
        entries.append(
            {
                "statistic": statistic,
                "duration": duration,
                "target": float(row["return_period_yrs"]),
                "event": _slot_identity(event_type, year, event_id),
                "event_type": event_type,
                "year": year,
                "event_id": event_id,
                "statistic_value": _clean_number(row.get("q1")),
            }
        )
    entries.sort(key=lambda entry: (entry["statistic"], entry["duration"], entry["target"], entry["event"]))
    return entries
