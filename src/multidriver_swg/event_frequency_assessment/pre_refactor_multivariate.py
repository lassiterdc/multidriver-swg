"""The pre-refactor sides of the two multivariate event-frequency-assessment pairs.

`empirical_multivariate_labels` is the pre-refactor side of `event-frequency-assessment.multivariate-assignment` and
carries the flood project's modern port: the empirical multivariate AND/OR return period
(`event_statistics.py:233-317`) and its pair-and-triple loop (`event_statistics.py:436-541`), fed by the univariate
tables `pre_refactor.compute_univariate_event_return_periods` builds from the generated events. Its rows carry the
legacy `event_stats` label (for example `1hr,2hr,w`), method `empirical`, the AND and OR periods, and the
synthetic-year count alone.

`empirical_multivariate_target_interval` is the pre-refactor side of
`event-frequency-assessment.multivariate-target-interval` and carries the modern port's multivariate bootstrap
(`event_statistics.py:684-921`), drawing each replicate's resampled years from a local
`numpy.random.RandomState` keyed through `SeedKeyring.object_seed(f"mv-bs/{bs_id}")`, never from numpy's global
stream, and aggregating its frames through the modern port's `analyze_bootstrapped_samples`. A draw whose resampled
years hold no event contributes no frame and is counted in `empty_replicates`.

The legacy module-level settings the extracted units read are arguments of these functions: the simulated record's
year count (`N_YEARS_SYNTHESIZED`, bound here as `n_years` because the legacy combination function reads it unbound
and raises `NameError`), the configured rain windows (`RAIN_WINDOWS_MIN`), the plotting convention (`ALPHA`, `BETA`),
the duplicate-value switch (`ASSIGN_DUP_VALS_MAX_RETURN`), the interval alpha (`FLD_RTRN_PD_ALPHA`), the bootstrap
sample count and the target return periods. Every plotting position comes from the vendored
`empirical.calculate_positions` and every average-recurrence conversion from `pre_refactor.calculate_return_period`,
so the pre-refactor sides inline no denominator of their own.
"""

from __future__ import annotations

import math
import sys
from collections.abc import Iterable, Mapping, Sequence
from itertools import combinations
from typing import Any, cast

import numpy as np
import pandas as pd
import xarray as xr

from multidriver_swg.dependence_modelling.adapter import MarginalMap
from multidriver_swg.dependence_modelling.artifact import JointModelArtifact
from multidriver_swg.event_frequency_assessment import pre_refactor
from multidriver_swg.event_frequency_assessment.multivariate import (
    CURRENT_OBSERVED,
    DEFAULT_INTERVAL_METHOD,
    DEFAULT_JOINT_QUERY_POINTS,
    DEFAULT_JOINT_QUERY_REPLICATE_POINTS,
    DEFAULT_JOINT_QUERY_REPLICATES,
    DEFAULT_MAX_SUBSET_SIZE,
    DEFAULT_MULTIVARIATE_BOOTSTRAP_REPLICATES,
    DEFAULT_SUBSET_RULE,
    DEFAULT_UNRESOLVED_POLICY,
    KIND_AND,
    KIND_OR,
    EventRate,
    MultivariateLabelTable,
)
from multidriver_swg.pairs import pair_side
from multidriver_swg.run_configuration import FitSetting
from multidriver_swg.run_configuration.seed_propagation import SeedKeyring

__all__ = [
    "PAIR_ASSIGNMENT",
    "PAIR_TARGET_INTERVAL",
    "PreRefactorError",
    "analyze_bootstrapped_samples",
    "bs_samp_of_multivar_event_return_period",
    "compute_all_multivariate_return_period_combinations",
    "empirical_multivariate_labels",
    "empirical_multivariate_return_periods",
    "empirical_multivariate_target_interval",
]

PAIR_ASSIGNMENT = "event-frequency-assessment.multivariate-assignment"
PAIR_TARGET_INTERVAL = "event-frequency-assessment.multivariate-target-interval"

_EVENT_INDEX_NAMES = ("event_type", "year", "event_id")
_EVENT_COLUMN = "event_type.year.event_id"
_INDEX_COLUMNS = ["bs_id", "formulation", "event_stat", "return_period_yrs"]
_PRECIP_VARNAME = "mm_per_hr"
_COLUMN_AND = "empirical_multivar_rtrn_yrs_AND"
_COLUMN_OR = "empirical_multivar_rtrn_yrs_OR"
_FORMULATION_SUFFIX = "_og"
_REASON_NO_EVENT = "no generated event"
_REASON_NO_REPLICATE = "no replicate drew an event year"
_WEATHER_EVENT_INDEX_YEAR_ALIASES = frozenset({"year", "yr", "y"})


class PreRefactorError(ValueError):
    """A pre-refactor multivariate input or legacy grid this module refuses, naming the event, field or argument at fault."""


def _require_argument(value: object, name: str) -> Any:
    if value is None:
        raise PreRefactorError(f"argument {name!r} is required by the pre-refactor side and is absent")
    return value


def _year_count(n_years: object, n_synthetic_years: object) -> int:
    """The one simulated-year count the side reads, refusing an absent, non-positive or disagreeing pair."""
    if n_years is None and n_synthetic_years is None:
        raise PreRefactorError("argument 'n_years' is required by the pre-refactor side and is absent")
    if n_years is not None and n_synthetic_years is not None and n_years != n_synthetic_years:
        raise PreRefactorError(
            f"n_years {n_years!r} and n_synthetic_years {n_synthetic_years!r} state one synthetic-year count"
        )
    value = n_years if n_years is not None else n_synthetic_years
    if isinstance(value, bool) or not isinstance(value, int) or value <= 0:
        raise PreRefactorError(f"argument 'n_years' is {value!r}: it is a positive simulated-year count")
    return value


def _random_state(seed: int) -> np.random.RandomState:
    """The legacy stream of one bootstrap replicate: a local `RandomState`, never numpy's global stream."""
    return np.random.RandomState(seed)


def _shorten_rain_stat_name(varname: str) -> str:
    """The modern port's compact rainfall label for a legacy column name (`max_1hr_0min_mm` -> `1hr`)."""
    core = varname
    if core.startswith("max_"):
        core = core[4:]
    if core.endswith("_mm"):
        core = core[:-3]
    if core.startswith("0hr_"):
        core = core[4:]
    elif core.endswith("_0min"):
        core = core[:-5]
    return core


def _value_columns(frame: pd.DataFrame) -> list[str]:
    """The value columns of a legacy univariate table: every column that is neither a CDF nor a return-period column."""
    return [column for column in frame.columns if ("emp_cdf" not in column) and ("return_pd_yrs" not in column)]


def _legacy_event_key(index_label: object) -> str:
    """The slot-key identity of a legacy `(event_type, year, event_id)` index label."""
    if not isinstance(index_label, tuple) or len(index_label) < 3:
        raise PreRefactorError(
            f"legacy table index label {index_label!r} is not an `(event_type, year, event_id)` tuple"
        )
    return f"{index_label[0]}_{int(index_label[1])}_{int(index_label[2])}"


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


def empirical_multivariate_return_periods(
    df_samples: pd.DataFrame,
    n_years: int,
    alpha: float,
    beta: float,
    assign_dup_vals_max_return: bool,
) -> pd.DataFrame:
    """The modern port's empirical multivariate return periods for one statistic subset (event_statistics.py:233-317).

    Each row is an event; each column is a driver statistic. The table carries the AND and OR non-exceedance CDF
    values and their return periods on the same index as `df_samples`. `assign_dup_vals_max_return` is the legacy
    module setting `ASSIGN_DUP_VALS_MAX_RETURN` passed as an argument.
    """
    n_samples = len(df_samples)
    vals = df_samples.values
    comparisons = vals[np.newaxis, :, :] <= vals[:, np.newaxis, :]
    and_counts = comparisons.any(axis=2).sum(axis=1).astype(float)
    or_counts = comparisons.all(axis=2).sum(axis=1).astype(float)

    emp_cdf_and = (and_counts - alpha) / (n_samples + 1 - alpha - beta)
    emp_cdf_or = (or_counts - alpha) / (n_samples + 1 - alpha - beta)

    if assign_dup_vals_max_return:
        val_cols = list(df_samples.columns)
        s_and = pd.Series(emp_cdf_and, index=df_samples.index, name="empirical_multivar_cdf_AND")
        s_or = pd.Series(emp_cdf_or, index=df_samples.index, name="empirical_multivar_cdf_OR")
        df_result = pd.concat([df_samples, s_and, s_or], axis=1)
        idx_max_and = df_result.groupby(val_cols)[s_and.name].idxmax()
        idx_max_or = df_result.groupby(val_cols)[s_or.name].idxmax()
        df_maxand = df_result.loc[idx_max_and, val_cols + [s_and.name]].reset_index(drop=True).set_index(val_cols)
        df_maxor = df_result.loc[idx_max_or, val_cols + [s_or.name]].reset_index(drop=True).set_index(val_cols)
        emp_cdf_and = cast(np.ndarray, df_samples.join(df_maxand, how="left", on=val_cols)[s_and.name].to_numpy())
        emp_cdf_or = cast(np.ndarray, df_samples.join(df_maxor, how="left", on=val_cols)[s_or.name].to_numpy())

    rtrn_pds_and = pre_refactor.calculate_return_period(emp_cdf_and, n_years=n_years, n_events=n_samples)
    rtrn_pds_or = pre_refactor.calculate_return_period(emp_cdf_or, n_years=n_years, n_events=n_samples)

    return pd.DataFrame(
        {
            "empirical_multivar_cdf_AND": emp_cdf_and,
            "empirical_multivar_cdf_OR": emp_cdf_or,
            "empirical_multivar_rtrn_yrs_AND": rtrn_pds_and,
            "empirical_multivar_rtrn_yrs_OR": rtrn_pds_or,
        },
        index=df_samples.index,
    )


def compute_all_multivariate_return_period_combinations(
    df_rain_return_pds: pd.DataFrame,
    df_stage_return_pds: pd.DataFrame | None,
    n_years: int,
    alpha: float,
    beta: float,
    assign_dup_vals_max_return: bool,
) -> pd.DataFrame:
    """The modern port's every bi- and tri-variate combination of event statistics (event_statistics.py:436-541).

    Columns are shortened to their legacy labels (`w` for the stage column, `1hr`/`5min` for rain windows) and sorted
    with shorter windows first, and a repeated combination label is computed once. The result is indexed by
    `(event_stats, *event index levels)`.
    """

    def _label(col: str) -> str:
        if col.startswith("max_") and col.endswith("_m") and "mm" not in col:
            return "w"
        return _shorten_rain_stat_name(col)

    rain_val_cols = _value_columns(df_rain_return_pds)
    df_rain_vals = df_rain_return_pds[rain_val_cols]

    if df_stage_return_pds is not None:
        if df_stage_return_pds.isna().any().any():
            raise PreRefactorError(
                "compute_all_multivariate_return_period_combinations: NaN values in stage return periods."
            )
        stage_val_cols = _value_columns(df_stage_return_pds)
        df_stage_vals = df_stage_return_pds[stage_val_cols]
        df_all_vals = pd.concat([df_stage_vals, df_rain_vals], axis=1)
    else:
        df_all_vals = df_rain_vals

    if df_rain_return_pds.isna().any().any():
        raise PreRefactorError(
            "compute_all_multivariate_return_period_combinations: NaN values in rain return periods."
        )

    all_stat_cols = list(df_all_vals.columns)
    col_to_label = {col: _label(col) for col in all_stat_cols}

    dic_multivar: dict[str, pd.DataFrame] = {}
    for r in (2, 3):
        for combo in combinations(all_stat_cols, r):
            labels = [col_to_label[c] for c in combo]

            def _minutes(lbl: str) -> int:
                if lbl == "w":
                    return sys.maxsize
                if "hr" in lbl:
                    return int(lbl.replace("hr", "")) * 60
                return int(lbl.replace("min", ""))

            labels_sorted = sorted(labels, key=_minutes)
            stat_name = ",".join(labels_sorted)
            if stat_name in dic_multivar:
                continue
            df_combo = df_all_vals.loc[:, list(combo)]
            dic_multivar[stat_name] = empirical_multivariate_return_periods(
                df_combo,
                n_years=n_years,
                alpha=alpha,
                beta=beta,
                assign_dup_vals_max_return=assign_dup_vals_max_return,
            )

    lst_df = []
    for event_stat, df_rp in dic_multivar.items():
        df_rp = df_rp.copy()
        df_rp["event_stats"] = event_stat
        df_rp = df_rp.reset_index().set_index(["event_stats"] + list(df_rain_return_pds.index.names))
        lst_df.append(df_rp)

    return pd.concat(lst_df)


def bs_samp_of_multivar_event_return_period(
    bs_id: int,
    df_multivar_return_periods_og: pd.DataFrame,
    ds_sim_tseries: xr.Dataset,
    df_rain_return_pds: pd.DataFrame,
    df_stage_return_pds: pd.DataFrame | None,
    weather_event_indices: Sequence[str],
    precip_varname: str,
    n_years: int,
    alpha: float,
    beta: float,
    target_return_periods: Sequence[float],
    *,
    assign_dup_vals_max_return: bool,
    random_state: Any,
) -> pd.DataFrame | None:
    """The modern port's one multivariate bootstrap replicate (event_statistics.py:684-821).

    The resampled years are drawn from `random_state` (a local `RandomState`, never numpy's global stream) rather
    than from the modern port's module-level `np.random.choice`. A draw whose resampled years hold no event returns
    `None` so the caller counts it and never redraws or reseeds it.
    """
    year_col = next(idx for idx in weather_event_indices if idx in _WEATHER_EVENT_INDEX_YEAR_ALIASES)
    ar_sim_years = np.arange(n_years)
    resampled_years = pd.Series(random_state.choice(ar_sim_years, size=n_years, replace=True))
    resampled_years = resampled_years[resampled_years.isin(ds_sim_tseries[year_col].to_series())]
    if len(resampled_years) == 0:
        return None
    ds_bs = ds_sim_tseries.sel({year_col: resampled_years.values})

    idx_events_bs = ds_bs.isel(timestep=0)[precip_varname].to_dataframe().dropna().sort_index().index
    if len(idx_events_bs) == 0:
        return None

    df_rain_bs = cast(pd.DataFrame, df_rain_return_pds.loc[idx_events_bs, :])
    df_stage_bs = (
        cast(pd.DataFrame, df_stage_return_pds.loc[idx_events_bs, :]) if df_stage_return_pds is not None else None
    )

    df_multivar_bs = compute_all_multivariate_return_period_combinations(
        df_rain_bs,
        df_stage_bs,
        n_years=n_years,
        alpha=alpha,
        beta=beta,
        assign_dup_vals_max_return=assign_dup_vals_max_return,
    )

    lst_df: list[pd.DataFrame] = []
    for event_stat, df_stat in df_multivar_bs.groupby(level="event_stats"):
        df_stat = cast(pd.DataFrame, df_stat.loc[pd.IndexSlice[event_stat]])
        rtrn_pd_cols = [c for c in df_stat.columns if "rtrn_yrs" in c]

        for trgt_rtrn in target_return_periods:
            for rtrn_pd_form in rtrn_pd_cols:
                idx_rtrn = (df_stat[rtrn_pd_form] - trgt_rtrn).abs().idxmin()
                selected_row = df_stat.loc[pd.IndexSlice[idx_rtrn]].copy().drop_duplicates()
                s_row = selected_row.iloc[0].copy() if isinstance(selected_row, pd.DataFrame) else selected_row

                if hasattr(idx_rtrn, "__iter__") and not isinstance(idx_rtrn, str):
                    event_idx_colname = ".".join(str(n) for n in df_stat.index.names)
                    event_idx_str = ".".join(str(v) for v in idx_rtrn)
                else:
                    event_idx_colname = str(df_stat.index.name)
                    event_idx_str = str(idx_rtrn)

                s_row[event_idx_colname] = event_idx_str
                s_row["return_period_yrs"] = trgt_rtrn
                s_row["formulation"] = rtrn_pd_form
                s_row["event_stat"] = event_stat

                selected_og = df_multivar_return_periods_og.loc[
                    pd.IndexSlice[event_stat, :, :, :]  # type: ignore[index]
                ].loc[pd.IndexSlice[idx_rtrn], :]  # type: ignore[index]
                df_og = selected_og.to_frame().T.copy() if isinstance(selected_og, pd.Series) else selected_og.copy()
                df_og.columns = [f"{c}_og" for c in df_og.columns]

                df_out = (
                    pd.concat([s_row.to_frame().T.reset_index(drop=True), df_og.reset_index(drop=True)], axis=1)
                    .reset_index(drop=True)
                    .set_index(["formulation", "event_stat", "return_period_yrs"])
                )
                lst_df.append(df_out)

    df_bs = pd.concat(lst_df).sort_index()
    df_bs["bs_id"] = bs_id
    idx_cols = ["bs_id"] + df_bs.index.names
    df_bs = df_bs.reset_index().set_index(idx_cols)
    return df_bs


def _return_vars_associated_with_event_stat(s_row: pd.Series, df_event_stats: pd.DataFrame) -> pd.Series:
    """Look up `q1`/`q2`/`q3` statistic values for a row from the modern port's unique-events table."""
    lst_of_stats = s_row.filter(like="event_stat").iloc[0].split(",")
    s_result = pd.Series(index=["q1", "q2", "q3"], dtype=float)

    for q_idx, substat in enumerate(lst_of_stats):
        if substat in df_event_stats.columns:
            col = substat
        elif substat == "w":
            stage_cols = [
                c for c in df_event_stats.columns if c.startswith("max_") and c.endswith("_m") and "mm" not in c
            ]
            if len(stage_cols) != 1:
                raise PreRefactorError(
                    f"_return_vars_associated_with_event_stat: could not uniquely identify "
                    f"stage column for substat 'w'. Candidates: {stage_cols}"
                )
            col = stage_cols[0]
        else:
            rain_cols = [c for c in df_event_stats.columns if f"_{substat}" in c]
            if len(rain_cols) != 1:
                raise PreRefactorError(
                    f"_return_vars_associated_with_event_stat: could not uniquely identify "
                    f"rain column for substat '{substat}'. Candidates: {rain_cols}"
                )
            col = rain_cols[0]

        idx_names = [str(n) for n in df_event_stats.index.names]
        idx_vals = tuple(
            _coerce_index_value(s_row[n], df_event_stats.index, position) for position, n in enumerate(idx_names)
        )
        event_idx = idx_vals[0] if len(idx_vals) == 1 else idx_vals
        s_result.iloc[q_idx] = df_event_stats.loc[event_idx, col]

    return s_result


def _coerce_index_value(value: object, index: pd.Index, position: int) -> object:
    """Coerce a value split out of a CSV-style event column to the dtype of the matching index level."""
    level = index.levels[position] if isinstance(index, pd.MultiIndex) else index
    if pd.api.types.is_integer_dtype(level.dtype) and not isinstance(value, int | np.integer):
        try:
            return int(str(value))
        except ValueError:
            return value
    return value


def analyze_bootstrapped_samples(
    frames: Sequence[pd.DataFrame],
    colname_event_idx: str,
    lst_idx: Sequence[str],
    df_event_all_stats: pd.DataFrame,
    *,
    interval_alpha: float,
) -> tuple[pd.DataFrame, pd.DataFrame]:
    """The modern port's bootstrap aggregation over replicate frames (event_statistics.py:822-921).

    The legacy reader loaded a CSV path per replicate; this port concatenates the frames directly. `interval_alpha`
    is the legacy module setting `FLD_RTRN_PD_ALPHA` passed as an argument.
    """
    if not frames:
        raise PreRefactorError("no bootstrap frame: the interval aggregation reads at least one replicate")
    df_bs = pd.concat(list(frames))
    if list(df_bs.index.names) != list(lst_idx):
        raise PreRefactorError(f"bootstrap samples are indexed by {list(df_bs.index.names)}, not by {list(lst_idx)}")
    mask_non_dups = ~df_bs.reset_index().duplicated()
    df_bs = df_bs[mask_non_dups.values]
    ds_bs = df_bs.to_xarray()

    cols_vals = [c for c in df_event_all_stats.columns if ("emp_cdf" not in c) and ("return_pd" not in c)]
    df_event_stats = df_event_all_stats.loc[:, cols_vals]

    formulations = ds_bs["formulation"].values
    lst_df_cis: list[pd.DataFrame] = []
    lst_df_unique: list[pd.DataFrame] = []

    for form in formulations:
        df_ci = (
            ds_bs.sel(formulation=form)[f"{form}_og"]
            .quantile(
                [interval_alpha / 2, 0.5, 1 - interval_alpha / 2],
                dim="bs_id",
                method="linear",
            )
            .to_dataframe()
        )
        lst_df_cis.append(df_ci)

        df_unique = (
            ds_bs.sel(formulation=form)[colname_event_idx]
            .to_dataframe()
            .reset_index()
            .drop(columns=["bs_id"])
            .drop_duplicates()
            .reset_index(drop=True)
        )
        event_ids = df_unique[colname_event_idx].apply(
            lambda x: pd.Series(x.split("."), index=colname_event_idx.split("."))
        )
        df_unique = pd.concat([df_unique.drop(columns=colname_event_idx), event_ids], axis=1)
        event_stats = cast(
            pd.DataFrame,
            df_unique.apply(
                _return_vars_associated_with_event_stat,
                df_event_stats=df_event_stats,
                axis=1,
            ),
        )
        df_unique = pd.concat([df_unique, event_stats], axis=1)
        lst_df_unique.append(df_unique)

    df_return_pd_cis = pd.concat(lst_df_cis, axis=1).sort_index()
    df_unique_events = (
        pd.concat(lst_df_unique, axis=0)
        .set_index(["formulation", "return_period_yrs", "event_stat"])
        .sort_index()
        .dropna(axis=1, how="all")
    )
    return df_return_pd_cis, df_unique_events


def _kind_of_formulation(formulation: str) -> str:
    """The label kind (`AND` or `OR`) of a legacy formulation column name."""
    if formulation.endswith("_AND"):
        return KIND_AND
    if formulation.endswith("_OR"):
        return KIND_OR
    raise PreRefactorError(f"legacy formulation {formulation!r} names no AND or OR return period")


def _quantile_entries(df_return_pd_cis: pd.DataFrame, interval_alpha: float) -> list[dict[str, Any]]:
    """The quantile entries of the legacy interval table, keyed by legacy event_stat, kind and target."""
    if df_return_pd_cis.empty:
        return []
    table = df_return_pd_cis.reset_index()
    value_columns = [
        column
        for column in table.columns
        if column not in ("quantile", "event_stat", "return_period_yrs") and column.endswith(_FORMULATION_SUFFIX)
    ]
    collected: dict[tuple[str, str, float], dict[float, float]] = {}
    for _, row in table.iterrows():
        for column in value_columns:
            formulation = column[: -len(_FORMULATION_SUFFIX)]
            kind = _kind_of_formulation(formulation)
            key = (str(row["event_stat"]), kind, float(row["return_period_yrs"]))
            collected.setdefault(key, {})[float(row["quantile"])] = float(row[column])
    lower_q = interval_alpha / 2
    median_q = 0.5
    upper_q = 1 - interval_alpha / 2
    entries: list[dict[str, Any]] = []
    for (event_stat, kind, target), values in collected.items():
        entries.append(
            {
                "statistic_subset": event_stat,
                "kind": kind,
                "target": target,
                "lower": values[lower_q],
                "median": values[median_q],
                "upper": values[upper_q],
            }
        )
    entries.sort(key=lambda entry: (entry["statistic_subset"], entry["kind"], entry["target"]))
    return entries


def _picked_event_entries(df_unique_events: pd.DataFrame) -> list[dict[str, Any]]:
    """The picked-event entries of the legacy bootstrap, keyed by legacy event_stat, kind and target."""
    if df_unique_events.empty:
        return []
    table = df_unique_events.reset_index()
    entries: list[dict[str, Any]] = []
    for _, row in table.iterrows():
        event_stat = str(row["event_stat"])
        kind = _kind_of_formulation(str(row["formulation"]))
        event_type = str(row["event_type"])
        year = int(row["year"])
        event_id = int(row["event_id"])
        members = event_stat.split(",")
        statistic_values: dict[str, float | None] = {}
        for position, member in enumerate(members, start=1):
            column = f"q{position}"
            if column in table.columns:
                statistic_values[member] = _clean_number(row.get(column))
        entries.append(
            {
                "statistic_subset": event_stat,
                "kind": kind,
                "target": float(row["return_period_yrs"]),
                "event": f"{event_type}_{year}_{event_id}",
                "event_type": event_type,
                "year": year,
                "event_id": event_id,
                "statistic_values": statistic_values,
            }
        )
    entries.sort(key=lambda entry: (entry["statistic_subset"], entry["kind"], entry["target"], entry["event"]))
    return entries


@pair_side(pair="event-frequency-assessment.multivariate-assignment", side="pre_refactor")
def empirical_multivariate_labels(
    artifact: JointModelArtifact,
    maps: Mapping[str, MarginalMap],
    m_out: Mapping[str, float],
    rate: EventRate | float | int,
    events: Iterable[Any],
    *,
    members: Mapping[str, bool] | None = None,
    max_subset_size: int = DEFAULT_MAX_SUBSET_SIZE,
    joint_query_points: int = DEFAULT_JOINT_QUERY_POINTS,
    joint_query_replicates: int = DEFAULT_JOINT_QUERY_REPLICATES,
    joint_query_replicate_points: int = DEFAULT_JOINT_QUERY_REPLICATE_POINTS,
    multivariate_bootstrap_replicates: int = DEFAULT_MULTIVARIATE_BOOTSTRAP_REPLICATES,
    min_valid_replicate_share: float | None = None,
    accepted_marginals: Mapping[str, Any] | None = None,
    record: Any = None,
    fit_setting: FitSetting | Mapping[str, Any] | None = None,
    copula_input_route: str | None = None,
    fit_events: Iterable[Any] = (),
    subset_rule: str = DEFAULT_SUBSET_RULE,
    unresolved_policy: str = DEFAULT_UNRESOLVED_POLICY,
    interval_method: str = DEFAULT_INTERVAL_METHOD,
    keyring: SeedKeyring | None = None,
    event_rate_years: int | None = None,
    n_synthetic_years: int | None = None,
    row_class: str = CURRENT_OBSERVED,
    n_years: int | None = None,
    generated: Sequence[Any] = (),
    observed: Sequence[Any] = (),
    rain_durations: Sequence[Any] = (),
    alpha: float | None = None,
    beta: float | None = None,
    assign_dup_vals_max_return: bool | None = None,
    interval_alpha: float | None = None,
    bootstrap_samples: int | None = None,
) -> MultivariateLabelTable:
    """The pre-refactor multivariate assignment: the empirical AND/OR periods of the generated events' subsets.

    Current-side arguments are accepted so both sides of the pair share one signature and are not read here. Each
    generated event gets one row per legacy `event_stats` subset and kind (`AND`, `OR`), with method `empirical`,
    the return period the empirical estimator assigns, and the synthetic-year count alone; the interval, event rate
    and event-rate year count columns are absent.
    """
    del (
        artifact,
        maps,
        m_out,
        rate,
        events,
        members,
        max_subset_size,
        joint_query_points,
        joint_query_replicates,
        joint_query_replicate_points,
        multivariate_bootstrap_replicates,
        min_valid_replicate_share,
        accepted_marginals,
        record,
        fit_setting,
        copula_input_route,
        fit_events,
        subset_rule,
        unresolved_policy,
        interval_method,
        keyring,
        event_rate_years,
        row_class,
        observed,
        interval_alpha,
        bootstrap_samples,
    )
    generation = tuple(generated)
    if not generation:
        return MultivariateLabelTable(rows=(), unlabelled=(), unresolved=())
    years = _year_count(n_years, n_synthetic_years)
    alpha_value = float(_require_argument(alpha, "alpha"))
    beta_value = float(_require_argument(beta, "beta"))
    assign_dup = bool(_require_argument(assign_dup_vals_max_return, "assign_dup_vals_max_return"))
    windows = pre_refactor._rain_windows(rain_durations)
    dataset = pre_refactor._legacy_dataset(generation)
    df_wlevel, df_rain = pre_refactor.compute_univariate_event_return_periods(
        dataset,
        n_years=years,
        rain_windows_min=[window[0] for window in windows],
        alpha=alpha_value,
        beta=beta_value,
        assign_dup_vals_max_return=assign_dup,
    )
    if len(_value_columns(df_rain)) + len(_value_columns(df_wlevel)) < 2:
        return MultivariateLabelTable(rows=(), unlabelled=(), unresolved=())
    df_multivar = compute_all_multivariate_return_period_combinations(
        df_rain,
        df_wlevel,
        n_years=years,
        alpha=alpha_value,
        beta=beta_value,
        assign_dup_vals_max_return=assign_dup,
    )
    rows: list[dict[str, Any]] = []
    for index_label, row in df_multivar.iterrows():
        event_stat = str(index_label[0])
        event = _legacy_event_key(tuple(index_label[1:]))
        for kind, column in ((KIND_AND, _COLUMN_AND), (KIND_OR, _COLUMN_OR)):
            rows.append(
                {
                    "event": event,
                    "statistic_subset": event_stat,
                    "kind": kind,
                    "method": "empirical",
                    "return_period": float(row[column]),
                    "interval_lower": None,
                    "interval_upper": None,
                    "event_rate": None,
                    "n_event_rate_years": None,
                    "n_synthetic_years": years,
                }
            )
    rows.sort(key=lambda row: (row["event"], row["statistic_subset"], row["kind"]))
    return MultivariateLabelTable(rows=tuple(rows), unlabelled=(), unresolved=())


@pair_side(pair="event-frequency-assessment.multivariate-target-interval", side="pre_refactor")
def empirical_multivariate_target_interval(
    participants: object = None,
    targets: Sequence[float] = (),
    *,
    artifact: JointModelArtifact | None = None,
    maps: Mapping[str, MarginalMap] | None = None,
    m_out: Mapping[str, float] | None = None,
    rate: EventRate | float | int | None = None,
    events: Iterable[Any] = (),
    members: Mapping[str, bool] | None = None,
    max_subset_size: int = DEFAULT_MAX_SUBSET_SIZE,
    joint_query_points: int = DEFAULT_JOINT_QUERY_POINTS,
    joint_query_replicates: int = DEFAULT_JOINT_QUERY_REPLICATES,
    joint_query_replicate_points: int = DEFAULT_JOINT_QUERY_REPLICATE_POINTS,
    multivariate_bootstrap_replicates: int = DEFAULT_MULTIVARIATE_BOOTSTRAP_REPLICATES,
    min_valid_replicate_share: float | None = None,
    accepted_marginals: Mapping[str, Any] | None = None,
    record: Any = None,
    fit_setting: FitSetting | Mapping[str, Any] | None = None,
    copula_input_route: str | None = None,
    fit_events: Iterable[Any] = (),
    subset_rule: str = DEFAULT_SUBSET_RULE,
    unresolved_policy: str = DEFAULT_UNRESOLVED_POLICY,
    interval_method: str = DEFAULT_INTERVAL_METHOD,
    keyring: SeedKeyring | None = None,
    event_rate_years: int | None = None,
    n_synthetic_years: int | None = None,
    row_class: str = CURRENT_OBSERVED,
    n_years: int | None = None,
    generated: Sequence[Any] = (),
    observed: Sequence[Any] = (),
    rain_durations: Sequence[Any] = (),
    alpha: float | None = None,
    beta: float | None = None,
    assign_dup_vals_max_return: bool | None = None,
    interval_alpha: float | None = None,
    bootstrap_samples: int | None = None,
) -> dict[str, Any]:
    """The pre-refactor target-interval entry: the legacy bootstrap's quantiles and picked-event table.

    Current-side arguments are accepted so both sides of the pair share one signature and are not read here. Each
    replicate resamples the simulated years from a local `RandomState` keyed through
    `SeedKeyring.object_seed(f"mv-bs/{bs_id}")`, runs the modern port's `bs_samp_of_multivar_event_return_period`,
    and the frames are aggregated through `analyze_bootstrapped_samples`. A replicate whose draw holds no event
    year contributes no frame and is counted in `empty_replicates`. With no generated event, or no replicate holding
    one, the entry is `unavailable` with its reason.

    The top-level keys are `status`, `reason`, `replicates`, `empty_replicates`, `quantiles` and `picked_events`.
    Each quantile entry carries `statistic_subset`, `kind`, `target`, `lower`, `median` and `upper`; each picked-event
    entry carries `statistic_subset`, `kind`, `target`, `event`, `event_type`, `year`, `event_id` and
    `statistic_values`, the last mapping each member of the subset label to its looked-up value.
    """
    del (
        participants,
        artifact,
        maps,
        m_out,
        rate,
        events,
        members,
        max_subset_size,
        joint_query_points,
        joint_query_replicates,
        joint_query_replicate_points,
        multivariate_bootstrap_replicates,
        min_valid_replicate_share,
        accepted_marginals,
        record,
        fit_setting,
        copula_input_route,
        fit_events,
        subset_rule,
        unresolved_policy,
        interval_method,
        event_rate_years,
        row_class,
        observed,
    )
    target_values = tuple(float(target) for target in targets)
    generation = tuple(generated)
    if not generation:
        return {
            "status": "unavailable",
            "reason": _REASON_NO_EVENT,
            "replicates": 0 if bootstrap_samples is None else int(bootstrap_samples),
            "empty_replicates": 0,
            "quantiles": [],
            "picked_events": [],
        }
    years = _year_count(n_years, n_synthetic_years)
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
    windows = pre_refactor._rain_windows(rain_durations)
    dataset = pre_refactor._legacy_dataset(generation)
    df_wlevel_og, df_rain_og = pre_refactor.compute_univariate_event_return_periods(
        dataset,
        n_years=years,
        rain_windows_min=[window[0] for window in windows],
        alpha=alpha_value,
        beta=beta_value,
        assign_dup_vals_max_return=assign_dup,
    )
    if not target_values or len(_value_columns(df_rain_og)) + len(_value_columns(df_wlevel_og)) < 2:
        return {
            "status": "available",
            "reason": None,
            "replicates": samples,
            "empty_replicates": 0,
            "quantiles": [],
            "picked_events": [],
        }
    df_multivar_og = compute_all_multivariate_return_period_combinations(
        df_rain_og,
        df_wlevel_og,
        n_years=years,
        alpha=alpha_value,
        beta=beta_value,
        assign_dup_vals_max_return=assign_dup,
    )
    frames: list[pd.DataFrame] = []
    empty_replicates = 0
    for bs_id in range(samples):
        seed = keyring_value.object_seed(f"mv-bs/{bs_id}")
        frame = bs_samp_of_multivar_event_return_period(
            bs_id,
            df_multivar_og,
            dataset,
            df_rain_og,
            df_wlevel_og,
            _EVENT_INDEX_NAMES,
            _PRECIP_VARNAME,
            years,
            alpha_value,
            beta_value,
            target_values,
            assign_dup_vals_max_return=assign_dup,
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
    return {
        "status": "available",
        "reason": None,
        "replicates": samples,
        "empty_replicates": empty_replicates,
        "quantiles": _quantile_entries(df_return_pd_cis, interval_alpha_value),
        "picked_events": _picked_event_entries(df_unique_events),
    }
