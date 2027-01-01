"""The rainfall decision of the timeseries-synthesis system: the routes that rescale an observed storm to a simulated event's statistics.

Rainfall rescaling is one decision, `rainfall`. Each route declares the rain-statistic roles it attains (its role
signature), and an input carrying a role the selected route's signature does not hold is refused by `admit` before any
attempt. The role names are the names the modelled-statistic artifact states, so the decision is built for a run from
those names by `rainfall_decision` and registered by `register_rainfall_decision`; no statistic name is held in the
decision itself.

Two routes are registered:

- `multiplier_time_stretch` is the legacy loop. It multiplies the observed series so that its largest moving-mean
  intensity reaches the target and then stretches or shrinks the time axis so that its depth reaches the target, and
  repeats until both hold within the configured tolerances, until the configured attempt cut-off, or until the series
  is twice as long as the longest observed storm. The function is the legacy text's behaviour: it returns the series
  and a problem text that is empty only when the loop ended on success. Its intensity role is named the way the legacy
  statistic key names it, `max_{n}hr_mean_...`, because the loop reads the duration from the name.
- `single_multiplier` is for an input that carries one rain statistic: one multiplier attains the one role the
  configuration names, and nothing else is changed.

`rescale_unit` is what a caller composes with: it applies the selected route to one donor's observed series and returns
either `Rescaled` or `RescalingNotConverged` (the typed result `rescaling_not_converged`, which carries no series). A
unit whose target depth is less than one step of rain at its target intensity, or whose donor holds no rain, is written
with zero rainfall as the legacy run wrote it, and is `Rescaled` with `zero_rainfall` set.

The helpers the loop calls and the legacy cell that drives them are pair sides: `rescale_to_target_depth`,
`max_mean_rain_intensity` and `attempt_read` each replace the legacy helper beside them, and `rescale_unit` replaces
the legacy storm-rescaling cell, whose own text is `legacy_storm_rescaling_cell` with its file reads and writes handed
in as arguments.

Not established: that a declared role names a statistic the observed series can attain, or that a route's tolerances
are the right size; the route checks what it attained against the tolerances it is given and reports the difference.
"""

from __future__ import annotations

import math
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from typing import Protocol, cast

import numpy as np
import pandas as pd

from multidriver_swg.pairs import pair_side
from multidriver_swg.run_configuration.routes import RouteEntry
from multidriver_swg.timeseries_synthesis.decisions import (
    DECISIONS,
    Decision,
    DecisionRegistry,
    RouteDeclaration,
    RouteSelection,
    RouteSelectionError,
)

__all__ = [
    "DECISION",
    "DURATION_CUTOFF_MULTIPLE",
    "MULTIPLIER_TIME_STRETCH",
    "RESCALING_NOT_CONVERGED",
    "SINGLE_MULTIPLIER",
    "AttemptRead",
    "EventTypeRescaling",
    "RainRescalingError",
    "RainRoles",
    "Rescaled",
    "RescalingNotConverged",
    "StormRescalingStore",
    "attempt_read",
    "legacy_attempt_read",
    "legacy_max_mean_rain_intensity",
    "legacy_rescale_to_target_depth",
    "legacy_storm_rescaling_cell",
    "max_mean_rain_intensity",
    "multiplier_time_stretch",
    "rainfall_decision",
    "register_rainfall_decision",
    "rescale_to_target_depth",
    "rescale_unit",
    "single_multiplier",
]

DECISION = "rainfall"
MULTIPLIER_TIME_STRETCH = "multiplier_time_stretch"
SINGLE_MULTIPLIER = "single_multiplier"
RESCALING_NOT_CONVERGED = "rescaling_not_converged"

# The loop stops when the rescaled series reaches this multiple of the longest observed storm's duration.
DURATION_CUTOFF_MULTIPLE = 2

RAIN_COLUMN = "mm_per_hr"  # the basin-average intensity column of an observed rain series
LEGACY_DEPTH_STAT = "precip_depth_mm"  # the depth column of the legacy summary tables, read only by the legacy cell
_MINUTES_PER_HOUR = 60

_MULTIPLIER_KNOWN_ISSUES = (
    "The loop returns the last series with a problem text when its attempt cut-off or its duration limit is reached, so a "
    "series that did not reach its targets is delivered unless the caller reads the text.",
    "The attempt cut-off is counted only on passes that reach the depth rescaling, so a series whose intensity never "
    "reaches its target is not cut off by it unless the caller also bounds the passes, as `rescale_unit` does.",
    "Depth is attained by changing the time axis, so the rescaled storm is longer or shorter than the donor.",
)
_SINGLE_KNOWN_ISSUES = (
    "One multiplier attains one rain statistic and leaves every other one where the donor puts it, so the others are "
    "not at their targets.",
)


class RainRescalingError(ValueError):
    """A rescaling whose own consistency check failed: the series it built does not hold the target it was built for."""


@dataclass(frozen=True)
class RainRoles:
    """The rain-statistic roles of a run, as the modelled-statistic artifact names them.

    `depth` names the event-depth statistic, `intensity` the largest moving-mean intensity statistic and
    `intensity_hours` the duration in hours of that moving mean.
    """

    depth: str
    intensity: str
    intensity_hours: float

    def __post_init__(self) -> None:
        """Refuse a blank role name, equal role names and a duration that is not positive."""
        for label, value in (("depth", self.depth), ("intensity", self.intensity)):
            if not isinstance(value, str) or not value.strip():
                raise RouteSelectionError(DECISION, "roles", f"the {label} role {value!r} is non-empty text")
        if self.depth == self.intensity:
            raise RouteSelectionError(DECISION, "roles", f"the depth and intensity roles are both {self.depth!r}")
        if not (math.isfinite(self.intensity_hours) and self.intensity_hours > 0):
            raise RouteSelectionError(
                DECISION, "roles", f"the intensity duration {self.intensity_hours!r} hours is positive"
            )


@dataclass(frozen=True)
class Rescaled:
    """A rescaled series with the depth and intensity it attained; `zero_rainfall` marks the legacy zero-rainfall unit."""

    series: pd.DataFrame
    depth: float
    intensity: float
    zero_rainfall: bool = False


@dataclass(frozen=True)
class RescalingNotConverged:
    """The typed result of a unit the route could not bring to its targets: no series, and the problems found."""

    problems: str
    reason: str = field(default=RESCALING_NOT_CONVERGED, init=False)


class AttemptRead(tuple):
    """The six values of one rescaling attempt: neighbour id, event start and end, event id, event row and simulated row."""

    __slots__ = ()

    @property
    def neighbour_id(self) -> object:
        """The column of the neighbour table that holds the attempt's observed event."""
        return self[0]

    @property
    def event_start(self) -> object:
        """The observed event's start."""
        return self[1]

    @property
    def event_end(self) -> object:
        """The observed event's end."""
        return self[2]

    @property
    def event_id(self) -> object:
        """The observed event's id."""
        return self[3]

    @property
    def event_row(self) -> pd.Series:
        """The observed event's whole summary row."""
        return self[4]

    @property
    def simulated_row(self) -> pd.Series:
        """The simulated event's targets for the data columns."""
        return self[5]


# ---- the decision ----


def rainfall_decision(roles: RainRoles, single_role: str) -> Decision:
    """Return the rainfall decision for a run whose modelled-statistic artifact names `roles`.

    `multiplier_time_stretch` takes the depth and the intensity role and declares its attempt cut-off and tolerances as
    parameters with no default; `single_multiplier` takes the one role `single_role`, which is one of `roles`.
    """
    if single_role not in (roles.depth, roles.intensity):
        raise RouteSelectionError(
            DECISION, "roles", f"the single role {single_role!r} is neither {roles.depth!r} nor {roles.intensity!r}"
        )
    return Decision(
        DECISION,
        (
            RouteDeclaration(
                entry=RouteEntry(DECISION, MULTIPLIER_TIME_STRETCH, multiplier_time_stretch, _MULTIPLIER_KNOWN_ISSUES),
                outcome_type=Rescaled,
                parameters={"n_cutoff": int, "rtol": float, "atol": float},
                role_signature=(roles.depth, roles.intensity),
            ),
            RouteDeclaration(
                entry=RouteEntry(DECISION, SINGLE_MULTIPLIER, single_multiplier, _SINGLE_KNOWN_ISSUES),
                outcome_type=Rescaled,
                role_signature=(single_role,),
            ),
        ),
    )


def register_rainfall_decision(roles: RainRoles, single_role: str, registry: DecisionRegistry = DECISIONS) -> Decision:
    """Build the rainfall decision for `roles` and register it with `registry`, refusing a second registration."""
    return registry.register(rainfall_decision(roles, single_role))


# ---- the helpers: pair sides ----


def _stretch_to_depth(
    sim_time_series: pd.DataFrame, target_sim_depth: float, target_tstep_tdelta: pd.Timedelta
) -> pd.DataFrame:
    """Re-time `sim_time_series` (in place) so its depth is the target's, then average it back onto the target step."""
    if not (math.isfinite(target_sim_depth) and target_sim_depth > 0):
        raise RainRescalingError(f"the target depth {target_sim_depth!r} is not a finite positive number")
    if not sim_time_series[RAIN_COLUMN].sum() > 0:
        raise RainRescalingError(f"the series holds no {RAIN_COLUMN!r} depth to rescale")
    og_index_name = sim_time_series.index.name
    new_tstep_hr = target_sim_depth / sim_time_series[RAIN_COLUMN].sum()
    sim_precip_depth_mm = (sim_time_series[RAIN_COLUMN] * new_tstep_hr).sum()
    if not np.isclose(sim_precip_depth_mm, target_sim_depth):
        raise RainRescalingError(f"the rescaled depth {sim_precip_depth_mm} is not the target depth {target_sim_depth}")
    new_idx = pd.timedelta_range(start="0 hours", periods=len(sim_time_series), freq=pd.Timedelta(hours=new_tstep_hr))
    sim_time_series.index = new_idx
    idx_back_to_typical = pd.timedelta_range(start="0 hours", end=new_idx[-1], freq=target_tstep_tdelta)
    idx_back_to_typical.name = "start_time"
    df_idx_back_to_typical = idx_back_to_typical.to_frame().reset_index(drop=True)
    df_idx_back_to_typical["end_time"] = df_idx_back_to_typical["start_time"] + target_tstep_tdelta
    lst_precip_values = []
    new_idx.name = "start_time"
    df_new_idx = new_idx.to_frame().reset_index(drop=True)
    df_new_idx["end_time"] = df_new_idx["start_time"] + pd.Timedelta(hours=new_tstep_hr)
    for idx_idx, idx_tdelta in enumerate(idx_back_to_typical):
        row_target_idx = df_idx_back_to_typical.iloc[idx_idx]
        fltr_ovrlp_start = row_target_idx["start_time"] <= df_new_idx["end_time"]
        fltr_ovrlp_end = row_target_idx["end_time"] >= df_new_idx["start_time"]
        df_overlapping_irreg_indices = df_new_idx[fltr_ovrlp_start & fltr_ovrlp_end]
        if len(df_overlapping_irreg_indices) == 1:
            weighted_val = sim_time_series.loc[df_overlapping_irreg_indices.iloc[0]["start_time"], :]
            weighted_val.name = idx_tdelta
        elif len(df_overlapping_irreg_indices) > 1:
            time_window_end = row_target_idx["end_time"]
            weighted_val = pd.Series(data=0, index=sim_time_series.columns).astype(float)
            for irreg_idx in df_overlapping_irreg_indices["start_time"][::-1]:
                dur_overlap = time_window_end - max(irreg_idx, row_target_idx["start_time"])
                weight = dur_overlap / target_tstep_tdelta
                weighted_val += weight * sim_time_series.loc[irreg_idx, :]
                time_window_end -= dur_overlap
            weighted_val.name = idx_tdelta
        lst_precip_values.append(weighted_val)
    sim_time_series = pd.concat(lst_precip_values, axis=1).T
    sim_time_series.index.name = og_index_name
    return sim_time_series


@pair_side(pair="timeseries-synthesis.depth-rescaling", side="pre_refactor")
def legacy_rescale_to_target_depth(
    sim_time_series: pd.DataFrame, target_sim_depth: float, target_tstep_tdelta: pd.Timedelta
) -> pd.DataFrame:
    """The legacy depth rescaling: the series' own index is replaced, so the frame passed in is changed in place."""
    return _stretch_to_depth(sim_time_series, target_sim_depth, target_tstep_tdelta)


@pair_side(pair="timeseries-synthesis.depth-rescaling", side="current")
def rescale_to_target_depth(
    sim_time_series: pd.DataFrame, target_sim_depth: float, target_tstep_tdelta: pd.Timedelta
) -> pd.DataFrame:
    """The series `sim_time_series` becomes when its time step is changed to reach `target_sim_depth`, on the target step.

    The mean intensity `mm_per_hr` is multiplied by the one step length that makes its depth the target, the series is
    re-timed to that step and averaged back onto `target_tstep_tdelta` weighted by overlap. The series passed in is not
    changed. A depth the rescaled series does not hold raises `RainRescalingError`.
    """
    return _stretch_to_depth(sim_time_series.copy(), target_sim_depth, target_tstep_tdelta)


def _duration_hours(rain_intensity_stat: str) -> int:
    """The duration in hours the legacy intensity statistic name states: `max_{n}hr_...`."""
    return int(rain_intensity_stat.split("_")[1].split("hr")[0])


@pair_side(pair="timeseries-synthesis.moving-mean-intensity", side="pre_refactor")
def legacy_max_mean_rain_intensity(sim_time_series: pd.DataFrame, rain_intensity_stat: str) -> float:
    """The largest moving-mean intensity of a one-column rain frame, as the legacy statistics function computes it.

    The duration is the number of hours the statistic's name states, read as the legacy code reads it, and the window is
    a trailing window of that many minutes over the frame's own time index. The legacy function's unconditional stop,
    which sits before this computation, is not reproduced.
    """
    minutes = int(_duration_hours(rain_intensity_stat) * _MINUTES_PER_HOUR)
    return float(sim_time_series.rolling(f"{minutes}min").agg("mean").max().iloc[0])


@pair_side(pair="timeseries-synthesis.moving-mean-intensity", side="current")
def max_mean_rain_intensity(series: pd.Series, duration_hours: float, *, step_hours: float) -> float:
    """The largest mean of `series` over a trailing window of `duration_hours`, rain outside the series being zero.

    `series` is indexed by time on a step of `step_hours`, which the caller states because a series of one step states
    none. Every window is divided by the number of steps of a full window, at the start of the series too. The duration
    is a number, so no statistic name is parsed.
    """
    for label, value in (("duration", duration_hours), ("step", step_hours)):
        if not (math.isfinite(value) and value > 0):
            raise RainRescalingError(f"the {label} {value!r} hours is not a finite positive number")
    minutes = int(round(duration_hours * _MINUTES_PER_HOUR))
    # The tolerance keeps a float residue of the step from adding a step to the window.
    steps = math.ceil(minutes / (step_hours * _MINUTES_PER_HOUR) - 1e-9)
    return float(series.rolling(f"{minutes}min").sum().max() / steps)


@pair_side(pair="timeseries-synthesis.attempt-read", side="pre_refactor")
def legacy_attempt_read(
    data_cols: Sequence[str],
    df_neighbors: pd.DataFrame,
    sim_event_id: object,
    n_rescaling_attempts: int,
    df_all_events_summary: pd.DataFrame,
    df_sim_smry: pd.DataFrame,
) -> tuple[object, object, object, object, pd.Series, pd.Series]:
    """The legacy read of one rescaling attempt: the neighbour column, the event's start, end, id and row, and the simulated row."""
    row_obs_neighbors = df_neighbors.loc[sim_event_id, :]
    obs_event_id = row_obs_neighbors.iloc[n_rescaling_attempts]
    event_start = df_all_events_summary.loc[obs_event_id, "event_start"]
    event_end = df_all_events_summary.loc[obs_event_id, "event_end"]
    row_obs_event = df_all_events_summary.loc[obs_event_id,]
    nbr_id = row_obs_neighbors[row_obs_neighbors == obs_event_id].index[0]
    row_sim_event = df_sim_smry.loc[sim_event_id, data_cols]
    return nbr_id, event_start, event_end, obs_event_id, row_obs_event, row_sim_event


@pair_side(pair="timeseries-synthesis.attempt-read", side="current")
def attempt_read(
    data_cols: Sequence[str],
    df_neighbors: pd.DataFrame,
    sim_event_id: object,
    n_rescaling_attempts: int,
    df_all_events_summary: pd.DataFrame,
    df_sim_smry: pd.DataFrame,
) -> AttemptRead:
    """Read attempt `n_rescaling_attempts` of simulated event `sim_event_id` as an `AttemptRead`.

    The observed event is the one in position `n_rescaling_attempts` of the simulated event's neighbour row; the
    neighbour id is the column that holds it, and the simulated row is the event's targets for `data_cols`.
    """
    neighbours = df_neighbors.loc[sim_event_id, :]
    event_id = neighbours.iloc[n_rescaling_attempts]
    observed = df_all_events_summary.loc[event_id,]
    neighbour_id = neighbours[neighbours == event_id].index[0]
    return AttemptRead(
        (
            neighbour_id,
            observed["event_start"],
            observed["event_end"],
            event_id,
            observed,
            df_sim_smry.loc[sim_event_id, data_cols],
        )
    )


# ---- the routes ----


@pair_side(pair="timeseries-synthesis.multiplier_time_stretch", side="pre_refactor")
def multiplier_time_stretch(
    row_sim_event: pd.Series,
    obs_tseries_mm_p_h: pd.DataFrame,
    max_obs_strm_duration: pd.Timedelta,
    n_cutoff: int,
    rtol: float,
    atol: float,
    rain_intensity_stat: str,
    *,
    depth_stat: str,
    max_passes: int | None = None,
    intensity_hours: float | None = None,
) -> tuple[pd.DataFrame, str]:
    """Rescale an observed rain series by the legacy loop, returning the series and the problem text.

    `row_sim_event` holds the simulated event's targets under `depth_stat` and `rain_intensity_stat`; the series holds
    the basin average `mm_per_hr` and one column per grid cell. Each pass multiplies the series so its largest
    moving-mean intensity reaches the target, recomputes the basin average from the grid cells, and re-times the
    series so its depth reaches the target. The loop ends when both are within `rtol` and `atol`, when `n_cutoff`
    passes that reached the depth rescaling have run, or when the series reaches twice `max_obs_strm_duration`; the two
    cut-offs return the series as it stands with a non-empty problem text. The attempt cut-off is counted only on passes
    that reach the depth rescaling, so a series whose intensity never reaches its target is never cut off by it; with
    `intensity_hours` given, the intensity is `max_mean_rain_intensity` over that many hours in place of the legacy mean
    over the duration the statistic's name states, and with
    `max_passes` given, the loop also ends, with the same kind of problem text, once that many passes of any kind have run.
    """
    target_tstep_tdelta = tstep_tdelta = pd.Series(obs_tseries_mm_p_h.index.diff()).mode().iloc[0]
    target_sim_intensity = row_sim_event[rain_intensity_stat]
    target_sim_depth = row_sim_event[depth_stat]
    tstep_hr = tstep_tdelta / np.timedelta64(1, "h")
    sim_time_series = obs_tseries_mm_p_h.copy()
    threshold_unmet = True
    n_attempts = 0
    sim_max_intensity = float("nan")
    txt_problems = ""
    cols_gridcell = [col for col in sim_time_series.columns if "mm_per_hr" not in col]

    def intensity_of(series: pd.DataFrame) -> float:
        if intensity_hours is None:
            return legacy_max_mean_rain_intensity(series[RAIN_COLUMN].to_frame(), rain_intensity_stat)
        return max_mean_rain_intensity(series[RAIN_COLUMN], intensity_hours, step_hours=tstep_hr)

    while threshold_unmet:
        n_attempts += 1
        if max_passes is not None and n_attempts > max_passes:
            txt_problems = (
                f"Cutting off for loop after {max_passes} passes while there is still a difference between simulated "
                f"max intensity and target max intensity (sim. - target: {sim_max_intensity:.4f} - "
                f"{target_sim_intensity:.4f} = {sim_max_intensity - target_sim_intensity:.4f})"
            )
            break
        sim_max_intensity = intensity_of(sim_time_series)
        mltplier = target_sim_intensity / sim_max_intensity
        sim_time_series = sim_time_series * mltplier
        sim_time_series[RAIN_COLUMN] = sim_time_series.loc[:, cols_gridcell].mean(axis=1)
        sim_max_intensity = intensity_of(sim_time_series)
        if not np.isclose(sim_max_intensity, target_sim_intensity):
            continue
        sim_time_series = legacy_rescale_to_target_depth(sim_time_series, target_sim_depth, target_tstep_tdelta)
        if (sim_time_series.index.diff().dropna() != tstep_tdelta).sum() > 0:
            raise RainRescalingError("the rescaled series has an irregular time step")
        sim_time_series[RAIN_COLUMN] = sim_time_series.loc[:, cols_gridcell].mean(axis=1)
        sim_precip_depth_mm = (sim_time_series[RAIN_COLUMN] * tstep_hr).sum()
        sim_max_intensity = intensity_of(sim_time_series)
        if n_attempts == n_cutoff:
            threshold_unmet = False
            txt_problems = (
                f"Cutting off for loop after {n_cutoff} attempts while there is still a difference between simulated "
                f"max intensity and target max intensity (sim. - target: {sim_max_intensity:.4f} - "
                f"{target_sim_intensity:.4f} = {sim_max_intensity - target_sim_intensity:.4f})"
            )
            break
        elif sim_time_series.index.max() >= max_obs_strm_duration * DURATION_CUTOFF_MULTIPLE:
            txt_problems = (
                "|WARNING: breaking rescaling loop because simulated rainfall tseries already double the max observed "
                f"storm length ({sim_time_series.index.max()} vs. {max_obs_strm_duration})"
            )
            break
        elif not np.isclose(sim_precip_depth_mm, target_sim_depth, rtol=rtol, atol=atol) or not np.isclose(
            sim_max_intensity, target_sim_intensity, rtol=rtol, atol=atol
        ):
            continue
        else:
            threshold_unmet = False
            break
    return sim_time_series, txt_problems


@pair_side(pair="timeseries-synthesis.multiplier_time_stretch", side="current")
def single_multiplier(
    series: pd.DataFrame, target: float, *, role: str, roles: RainRoles, step_hours: float | None = None
) -> pd.DataFrame:
    """Return `series` multiplied by the one factor that makes the statistic `role` names equal `target`.

    `role` is `roles.depth` (the series' depth over its own step, the sum of `mm_per_hr` times the step in hours) or
    `roles.intensity` (its largest moving mean over `roles.intensity_hours`). The step is `step_hours`, or the series' own
    where none is given, which a series of one step cannot state. Every column is scaled by the same factor
    and the series passed in is not changed. A series whose statistic is zero cannot be scaled to a positive target and
    raises `RainRescalingError`, as does a role that is neither of `roles`.
    """
    if step_hours is None:
        step_hours = pd.Series(series.index).diff().mode().iloc[0] / pd.Timedelta(hours=1)
    if role == roles.depth:
        observed = float((series[RAIN_COLUMN] * step_hours).sum())
    elif role == roles.intensity:
        observed = max_mean_rain_intensity(series[RAIN_COLUMN], roles.intensity_hours, step_hours=step_hours)
    else:
        raise RainRescalingError(f"role {role!r} is neither {roles.depth!r} nor {roles.intensity!r}")
    if not (math.isfinite(target) and target > 0):
        raise RainRescalingError(f"the target {target!r} for {role!r} is not a finite positive number")
    if not observed > 0:
        raise RainRescalingError(f"the series' {role!r} is {observed}, so no multiplier takes it to {target}")
    return series * (target / observed)


# ---- the unit ----


@pair_side(pair="timeseries-synthesis.storm_rescaling_cell", side="current")
def rescale_unit(
    selection: RouteSelection,
    *,
    targets: Mapping[str, float],
    observed: pd.DataFrame,
    max_observed_duration: pd.Timedelta,
    roles: RainRoles,
) -> Rescaled | RescalingNotConverged:
    """Rescale one donor's observed rain series to a simulated event's targets under the selected rainfall route.

    `targets` maps each role the route's signature holds to its target; `observed` is the donor's series (`mm_per_hr`
    and its grid cells) and `max_observed_duration` the longest observed storm. A unit whose target depth is less
    than one step of rain at its target intensity, or whose donor holds no rain, returns a zero-rainfall `Rescaled`
    under `multiplier_time_stretch`, as the legacy run wrote it. Otherwise the route runs and the result is
    `RescalingNotConverged`, with no series, when the loop ended on a cut-off or the series it delivers misses a target
    beyond the route's tolerances or runs longer than `max_observed_duration`; for `single_multiplier` it is
    `RescalingNotConverged` when the statistic cannot be scaled.
    """
    if selection.decision != DECISION:
        raise RouteSelectionError(selection.decision, "decision", f"a unit is rescaled under {DECISION!r}")
    route = selection.entry.name
    if RAIN_COLUMN not in observed.columns:
        raise ValueError(f"the donor series has no {RAIN_COLUMN!r} column; its columns are {list(observed.columns)}")
    if len(observed) < 2:
        return RescalingNotConverged("the donor series has fewer than two steps, so it has no time step")
    for role in selection.declaration.role_signature or ():
        if role not in targets:
            raise ValueError(f"no target is given for role {role!r}, which route {route!r} attains")
    series = observed
    if series[RAIN_COLUMN].to_numpy().sum() > 0:
        nonzero = series[series[RAIN_COLUMN] != 0].index
        series = series.loc[nonzero.min() : nonzero.max(), :]
    step = pd.Series(observed.index).diff().mode().iloc[0]
    step_hr = step / pd.Timedelta(hours=1)
    if route == SINGLE_MULTIPLIER:
        return _single_unit(selection, targets, series, step_hr, roles)
    if route != MULTIPLIER_TIME_STRETCH:
        raise RouteSelectionError(DECISION, "route", f"{route!r} is not a rainfall route this function applies")
    n_cutoff = cast(int, selection.parameters["n_cutoff"])
    rtol = float(cast(float, selection.parameters["rtol"]))
    atol = float(cast(float, selection.parameters["atol"]))
    depth_target, intensity_target = float(targets[roles.depth]), float(targets[roles.intensity])
    if not (math.isfinite(depth_target) and math.isfinite(intensity_target) and intensity_target > 0):
        return RescalingNotConverged(
            f"the targets {depth_target!r} and {intensity_target!r} are not a finite depth and a finite positive intensity"
        )
    min_rainfall_minutes = depth_target / intensity_target * _MINUTES_PER_HOUR
    if min_rainfall_minutes < step / pd.Timedelta(minutes=1) or series[RAIN_COLUMN].to_numpy().sum() == 0:
        zero = pd.DataFrame(0.0, columns=series.columns, index=series.index - series.index.min())
        intensity = max_mean_rain_intensity(zero[RAIN_COLUMN], roles.intensity_hours, step_hours=step_hr)
        return Rescaled(zero, 0.0, intensity, True)
    if len(series) < 2:
        return RescalingNotConverged("the donor holds one wet step, so it has no time step to stretch")
    rescaled, problems = multiplier_time_stretch(
        pd.Series({roles.depth: depth_target, roles.intensity: intensity_target}),
        series,
        max_observed_duration,
        n_cutoff,
        rtol,
        atol,
        roles.intensity,
        depth_stat=roles.depth,
        max_passes=n_cutoff,
        intensity_hours=roles.intensity_hours,
    )
    if problems:
        return RescalingNotConverged(problems)
    intensity = max_mean_rain_intensity(rescaled[RAIN_COLUMN], roles.intensity_hours, step_hours=step_hr)
    depth = float((rescaled[RAIN_COLUMN] * step_hr).sum())
    found: list[str] = []
    if not np.isclose(intensity, intensity_target, rtol=rtol, atol=atol):
        found.append(
            f"|WARNING: simulated intensity is not within tolerance of target value ({intensity:.3f} vs. {intensity_target:.3f})"
        )
    if not np.isclose(depth, depth_target, rtol=rtol, atol=atol):
        found.append(
            f"|WARNING: simulated depth is not within tolerance of target value ({depth:.3f} vs. {depth_target:.3f})"
        )
    if rescaled.index.max() > max_observed_duration:
        found.append(
            f"|WARNING: simulated rainfall tseries duration is longer than max observed storm length ({rescaled.index.max()} vs. {max_observed_duration})"
        )
    if found:
        return RescalingNotConverged("".join(found))
    return Rescaled(rescaled, depth, intensity)


def _single_unit(
    selection: RouteSelection,
    targets: Mapping[str, float],
    series: pd.DataFrame,
    step_hr: float,
    roles: RainRoles,
) -> Rescaled | RescalingNotConverged:
    """The `single_multiplier` unit: scale by the one role's factor, or report the statistic that cannot be scaled."""
    signature = selection.declaration.role_signature or ()
    (role,) = signature
    try:
        scaled = single_multiplier(series, float(targets[role]), role=role, roles=roles, step_hours=step_hr)
    except RainRescalingError as error:
        return RescalingNotConverged(str(error))
    return Rescaled(
        scaled,
        float((scaled[RAIN_COLUMN] * step_hr).sum()),
        max_mean_rain_intensity(scaled[RAIN_COLUMN], roles.intensity_hours, step_hours=step_hr),
    )


# ---- the legacy storm-rescaling cell ----


class StormRescalingStore(Protocol):
    """What the legacy cell reads from and writes to disk, handed in so the cell's text holds no path or file format."""

    def previous_summaries(self, event_type_key: str) -> pd.DataFrame | None:
        """The summary table of an earlier, interrupted run of this event type, or None when there is none."""

    def clear_series(self, event_type_key: str) -> None:
        """Remove the time-series files of this event type."""

    def write_series(self, event_type_key: str, sim_event_id: object, series: pd.DataFrame) -> None:
        """Write one simulated event's rescaled series, indexed by event id, attempt and time step."""

    def write_summaries(self, event_type_key: str, summaries: pd.DataFrame) -> None:
        """Write the event type's summary table."""


@dataclass(frozen=True)
class EventTypeRescaling:
    """What the legacy cell holds after one event type: its statistics, observed sources, tables and event count."""

    event_type_key: str
    modeled_stats: tuple[str, ...]
    rain_intensity_stat: str | None
    obs_target_source_surge: pd.DataFrame
    obs_target_source_rain: pd.DataFrame
    sim_event_summaries: pd.DataFrame
    neighbour_columns: tuple[str, ...]
    processed_summaries: pd.DataFrame
    n_events_processed: int


@pair_side(pair="timeseries-synthesis.storm_rescaling_cell", side="pre_refactor")
def legacy_storm_rescaling_cell(
    *,
    skip: Sequence[str],
    event_summaries: Mapping[str, pd.DataFrame],
    simulations: Mapping[str, pd.DataFrame],
    all_events_summary: pd.DataFrame,
    observed_rain: pd.DataFrame,
    observed_surge: Callable[[object, object], pd.DataFrame],
    observed_rain_depth: Callable[[object, object], pd.DataFrame],
    modelled_statistics: Callable[[str], Sequence[str]],
    neighbour_table: Callable[[pd.DataFrame, pd.DataFrame, Sequence[str], int], pd.DataFrame],
    store: StormRescalingStore,
    non_event_data_cols: Sequence[str],
    max_storm_length: pd.Timedelta,
    buffer_hours: int,
    combined_window_multiplier: float,
    wlevel_source: str,
    rain_source: str,
    resume: bool,
    clear_outputs: bool,
    n_neighbors: int,
    n_cutoff: int,
    rtol: float,
    atol: float,
) -> list[EventTypeRescaling]:
    """The legacy storm-rescaling cell: for each event type, pair each simulated event with nearest observed events and rescale them.

    For every event type not in `skip` the cell reads the modelled statistics, picks the rain-intensity statistic as
    the one statistic that is neither the depth nor a surge statistic, finds each simulated event's rank-weighted
    nearest observed rain and surge events through `neighbour_table`, and for each simulated event and each of rain and
    surge tries neighbours in order until one rescales without a problem or none is left, writing the event's series
    and the type's summary table through `store`. A simulated event whose target depth is less than one step of rain at
    its target intensity, or whose donor holds no rain, is written with zero rainfall and no problem. The author's
    unconditional stop before the neighbour searches is not reproduced. Returns one `EventTypeRescaling` per event type
    run, in order.
    """
    runs: list[EventTypeRescaling] = []
    for event_type_key in event_summaries:
        modeled_stats = tuple(modelled_statistics(event_type_key))
        rain_intensity_stat = None
        for col in modeled_stats:
            if col == LEGACY_DEPTH_STAT:
                continue
            if "surge" in col:
                continue
            else:
                rain_intensity_stat = col
        if event_type_key in skip:
            continue
        df_obs_event_summaries = event_summaries[event_type_key]
        if event_type_key in ["rain_events", "surge_events"]:
            max_obs_strm_duration = max_storm_length + np.timedelta64(buffer_hours * 2, "h")
        elif event_type_key == "compound_events":  # legacy event-table key (DQ-1)
            max_obs_strm_duration = (
                df_obs_event_summaries["event_end"] - df_obs_event_summaries["event_start"]
            ).max() * combined_window_multiplier
        df_sim_smry = simulations[event_type_key].drop(columns=list(non_event_data_cols))
        df_sim_event_summaries_previous = store.previous_summaries(event_type_key) if resume else None
        if df_sim_event_summaries_previous is not None:
            df_sim_event_summaries_previous = df_sim_event_summaries_previous.set_index(
                ["sim_event_id", "rescaling_attempt"]
            )
            event_id_to_resume_with = df_sim_event_summaries_previous.index.max()[0]
            df_sim_event_summaries_previous = df_sim_event_summaries_previous.loc[
                pd.IndexSlice[0 : (event_id_to_resume_with - 1), :], :
            ]
            if event_id_to_resume_with == df_sim_smry.index.max():
                continue
            df_sim_smry = df_sim_smry.loc[event_id_to_resume_with:, :]
        elif clear_outputs:
            store.clear_series(event_type_key)
        cols_data = simulations[event_type_key].drop(columns=list(non_event_data_cols)).columns
        dic_col_rename = {dvar: f"{dvar}_target" for dvar in cols_data}
        df_sim_event_summaries = simulations[event_type_key]
        df_sim_event_summaries = df_sim_event_summaries.rename(columns=dic_col_rename)
        df_sim_event_summaries.index.name = "sim_event_id"
        lst_df_rain_event_summaries = []
        lst_df_surge_event_summaries = []

        s_cols = pd.Series(df_sim_smry.columns)
        surge_data_cols = s_cols[s_cols.str.contains("surge") & ~s_cols.str.contains("after")].values
        fltr_storms_to_rescale = (~all_events_summary["surge_peak_ft"].isna()) & (
            all_events_summary["wlevel_data_source"] == wlevel_source
        )
        df_obs_target_source_surge = all_events_summary[fltr_storms_to_rescale]
        rain_data_cols = s_cols[~s_cols.str.contains("surge")].values
        fltr_storms_to_rescale = (~all_events_summary[LEGACY_DEPTH_STAT].isna()) & (
            all_events_summary["rain_data_source"] == rain_source
        )
        df_obs_target_source_rain = all_events_summary[fltr_storms_to_rescale]
        df_neighbors_rain = neighbour_table(df_obs_target_source_rain, df_sim_smry, rain_data_cols, n_neighbors)
        df_neighbors_surge = neighbour_table(df_obs_target_source_surge, df_sim_smry, surge_data_cols, n_neighbors)
        nghbr_idx = df_neighbors_rain.columns
        if (~(df_neighbors_rain.columns == df_neighbors_surge.columns)).sum() > 0:
            raise RainRescalingError("rain and surge neighbor dataframe do not have same column headers")

        n_events_processed = -1
        df_sim_event_summaries_processed = pd.DataFrame()
        for n_events_processed, sim_event_id in enumerate(df_sim_smry.index):  # noqa: B007
            lst_df_surge_sim_tseries = []
            lst_df_rain_sim_tseries = []
            for hydro_type in ["rain", "surge"]:
                lst_df_event_summary_rescaling_attempts = []
                for i in np.arange(n_neighbors):
                    df_event_summary_row = df_sim_event_summaries.loc[sim_event_id, :].to_frame().T.copy()
                    df_event_summary_row.index.name = df_sim_event_summaries.index.name
                    df_event_summary_row["rescaling_attempt"] = i
                    df_event_summary_row = df_event_summary_row.reset_index().set_index(
                        ["sim_event_id", "rescaling_attempt"]
                    )
                    lst_df_event_summary_rescaling_attempts.append(df_event_summary_row)
                df_event_summary_row = pd.concat(lst_df_event_summary_rescaling_attempts)

                s_n_problems = pd.Series(data=0, index=nghbr_idx).astype(int)
                obs_event_selection_made = False
                n_rescaling_attempts = -1
                while not obs_event_selection_made:
                    n_rescaling_attempts += 1
                    prev_nbr_id = None
                    if n_rescaling_attempts > 0:
                        prev_nbr_id = nghbr_idx[n_rescaling_attempts - 1]
                    if ((prev_nbr_id is not None) and (s_n_problems.loc[prev_nbr_id] == 0)) or (
                        n_rescaling_attempts >= len(nghbr_idx)
                    ):
                        if hydro_type == "rain":
                            lst_df_rain_event_summaries.append(df_event_summary_row)
                        if hydro_type == "surge":
                            lst_df_surge_event_summaries.append(df_event_summary_row)
                        obs_event_selection_made = True
                        break

                    at = pd.IndexSlice[sim_event_id, n_rescaling_attempts]
                    if hydro_type == "surge":
                        nbr_id, event_start, event_end, obs_event_id, row_obs_event, row_sim_event = (
                            legacy_attempt_read(
                                surge_data_cols,
                                df_neighbors_surge,
                                sim_event_id,
                                n_rescaling_attempts,
                                all_events_summary,
                                df_sim_smry,
                            )
                        )
                        df_event_summary_row.loc[at, "surge_rescaling_problems"] = ""
                        obs_tseries_surge = observed_surge(event_start, event_end)
                        if obs_tseries_surge.max().values != all_events_summary.loc[obs_event_id, "surge_peak_ft"]:
                            raise RainRescalingError("the event summary and event time series stats don't line up")
                        surge_stat = "surge_peak_ft"
                        diff = row_sim_event[surge_stat] - row_obs_event[surge_stat]
                        sim_time_series = obs_tseries_surge + diff
                        if not np.isclose(sim_time_series.max().values, row_sim_event[surge_stat]):
                            raise RainRescalingError(
                                f"{surge_stat} from simulated event time series does not equal the simulated event statistic"
                            )
                        tstep = pd.Series(sim_time_series.index.diff()).mode().iloc[0]
                        sim_time_series.index = pd.timedelta_range(
                            start="0 hours", periods=len(sim_time_series), freq=tstep
                        )
                        if sim_time_series.index.max() > max_obs_strm_duration:
                            txt_problems = (
                                "|WARNING: simulated water level tseries duration is longer than max observed storm "
                                f"length ({sim_time_series.index.max()} vs. {max_obs_strm_duration})"
                            )
                            df_event_summary_row.loc[at, "surge_rescaling_problems"] += txt_problems
                            s_n_problems.loc[nbr_id] += 1
                        df_event_summary_row.loc[at, "sim_surge_duration"] = sim_time_series.index.max()
                        df_event_summary_row.loc[at, "surge_peak_ft"] = (sim_time_series).max().values[0]
                        df_event_summary_row.loc[at, "obs_surge_peak_ft"] = row_obs_event["surge_peak_ft"]
                        df_event_summary_row.loc[at, f"obs_event_id_{hydro_type}"] = obs_event_id
                        df_event_summary_row.loc[at, f"obs_event_start_{hydro_type}"] = event_start
                        df_event_summary_row.loc[at, f"obs_event_end_{hydro_type}"] = event_end
                        sim_time_series.index.name = "timestep"
                        sim_time_series["sim_event_id"] = sim_event_id
                        sim_time_series["rescaling_attempt"] = n_rescaling_attempts
                        sim_time_series = sim_time_series.reset_index().set_index(
                            ["sim_event_id", "rescaling_attempt", "timestep"]
                        )
                        lst_df_surge_sim_tseries.append(sim_time_series)
                    elif hydro_type == "rain":
                        nbr_id, event_start, event_end, obs_event_id, row_obs_event, row_sim_event = (
                            legacy_attempt_read(
                                rain_data_cols,
                                df_neighbors_rain,
                                sim_event_id,
                                n_rescaling_attempts,
                                all_events_summary,
                                df_sim_smry,
                            )
                        )
                        obs_tseries_mm_p_h = observed_rain.loc[event_start:event_end, :]
                        obs_tseries_mm_p_h = obs_tseries_mm_p_h.rename(columns={"rain_mean": RAIN_COLUMN})
                        tstep_tdelta = pd.Series(obs_tseries_mm_p_h.index).diff().mode().iloc[0]
                        tstep_hr = pd.Series(obs_tseries_mm_p_h.index).diff().mode().iloc[0] / np.timedelta64(1, "h")
                        if obs_tseries_mm_p_h[RAIN_COLUMN].values.sum() > 0:
                            idx_last = obs_tseries_mm_p_h[obs_tseries_mm_p_h[RAIN_COLUMN] != 0].index.max()
                            idx_first = obs_tseries_mm_p_h[obs_tseries_mm_p_h[RAIN_COLUMN] != 0].index.min()
                            obs_tseries_mm_p_h = obs_tseries_mm_p_h.loc[idx_first:idx_last, :]
                        df_event_summary_row.loc[at, "rain_rescaling_problems"] = ""
                        obs_tseries_mm = observed_rain_depth(event_start, event_end)
                        if not np.isclose(
                            obs_tseries_mm.sum().values, all_events_summary.loc[obs_event_id, LEGACY_DEPTH_STAT]
                        ):
                            raise RainRescalingError("the event summary and event time series stats don't line up")
                        min_rainfall_minutes = (
                            row_sim_event[LEGACY_DEPTH_STAT] / row_sim_event[rain_intensity_stat] * _MINUTES_PER_HOUR
                        )
                        target_tstep_min = pd.Series(obs_tseries_mm.index.diff()).mode().iloc[0] / np.timedelta64(
                            1, "m"
                        )
                        if (min_rainfall_minutes < target_tstep_min) or (
                            obs_tseries_mm_p_h[RAIN_COLUMN].values.sum() == 0
                        ):
                            sim_time_series = pd.DataFrame(
                                columns=obs_tseries_mm_p_h.columns,
                                index=obs_tseries_mm_p_h.index - obs_tseries_mm_p_h.index.min(),
                            )
                            sim_time_series.loc[:, :] = 0
                            s_time_series_renameed = sim_time_series[RAIN_COLUMN]
                            s_time_series_renameed.name = RAIN_COLUMN
                            sim_max_intensity = legacy_max_mean_rain_intensity(
                                s_time_series_renameed.to_frame(), rain_intensity_stat
                            )
                            sim_precip_depth_mm = (sim_time_series[RAIN_COLUMN] * tstep_hr).sum()
                        else:
                            sim_time_series, txt_problems = multiplier_time_stretch(
                                row_sim_event,
                                obs_tseries_mm_p_h,
                                max_obs_strm_duration,
                                n_cutoff,
                                rtol,
                                atol,
                                rain_intensity_stat=rain_intensity_stat,
                                depth_stat=LEGACY_DEPTH_STAT,
                            )
                            if (sim_time_series.index.diff().dropna() != tstep_tdelta).sum() > 0:
                                raise RainRescalingError("the rescaled series has an irregular time step")
                            if len(txt_problems) > 0:
                                df_event_summary_row.loc[at, "rain_rescaling_problems"] += txt_problems
                                s_n_problems.loc[nbr_id] += 2
                            sim_max_intensity = legacy_max_mean_rain_intensity(
                                sim_time_series[RAIN_COLUMN].to_frame(), rain_intensity_stat
                            )
                            sim_precip_depth_mm = (sim_time_series[RAIN_COLUMN] * tstep_hr).sum()
                            if not np.isclose(
                                sim_max_intensity, row_sim_event[rain_intensity_stat], rtol=rtol, atol=atol
                            ):
                                txt_problems = (
                                    "|WARNING: simulated max 1 hr mean intensity is not within tolerance of target value "
                                    f"({sim_max_intensity:.3f} vs. {row_sim_event[rain_intensity_stat]:.3f})"
                                )
                                df_event_summary_row.loc[at, "rain_rescaling_problems"] += txt_problems
                                s_n_problems.loc[nbr_id] += 2
                            if not np.isclose(
                                sim_precip_depth_mm, row_sim_event[LEGACY_DEPTH_STAT], rtol=rtol, atol=atol
                            ):
                                txt_problems = (
                                    "|WARNING: simulated depth is not within tolerance of target value "
                                    f"({sim_precip_depth_mm:.3f} vs. {row_sim_event[LEGACY_DEPTH_STAT]:.3f})"
                                )
                                df_event_summary_row.loc[at, "rain_rescaling_problems"] += txt_problems
                                s_n_problems.loc[nbr_id] += 2
                            if sim_time_series.index.max() > max_obs_strm_duration:
                                txt_problems = (
                                    "|WARNING: simulated rainfall tseries duration is longer than max observed storm "
                                    f"length ({sim_time_series.index.max()} vs. {max_obs_strm_duration})"
                                )
                                df_event_summary_row.loc[at, "rain_rescaling_problems"] += txt_problems
                                s_n_problems.loc[nbr_id] += 2
                        df_event_summary_row.loc[at, "sim_rain_duration"] = sim_time_series.index.max()
                        df_event_summary_row.loc[at, rain_intensity_stat] = sim_max_intensity
                        df_event_summary_row.loc[at, LEGACY_DEPTH_STAT] = sim_precip_depth_mm
                        df_event_summary_row.loc[at, "obs_rain_intensity_stat"] = row_obs_event[rain_intensity_stat]
                        df_event_summary_row.loc[at, "obs_precip_depth_mm"] = row_obs_event[LEGACY_DEPTH_STAT]
                        df_event_summary_row.loc[at, f"obs_event_id_{hydro_type}"] = obs_event_id
                        df_event_summary_row.loc[at, f"obs_event_start_{hydro_type}"] = event_start
                        df_event_summary_row.loc[at, f"obs_event_end_{hydro_type}"] = event_end
                        sim_time_series.index.name = "timestep"
                        sim_time_series["sim_event_id"] = sim_event_id
                        sim_time_series["rescaling_attempt"] = n_rescaling_attempts
                        sim_time_series = sim_time_series.reset_index().set_index(
                            ["sim_event_id", "rescaling_attempt", "timestep"]
                        )
                        lst_df_rain_sim_tseries.append(sim_time_series)
            s_surge_tseries = (
                pd.concat(lst_df_surge_sim_tseries)
                if len(lst_df_surge_sim_tseries) > 1
                else lst_df_surge_sim_tseries[0]
            )
            df_rain_tseries = (
                pd.concat(lst_df_rain_sim_tseries) if len(lst_df_rain_sim_tseries) > 1 else lst_df_rain_sim_tseries[0]
            )
            s_surge_tseries = s_surge_tseries.astype(float)
            df_rain_tseries = df_rain_tseries.astype(float)
            store.write_series(event_type_key, sim_event_id, pd.concat([s_surge_tseries, df_rain_tseries], axis=1))

            df_surge_smries = pd.concat(lst_df_surge_event_summaries)
            df_rain_smries = pd.concat(lst_df_rain_event_summaries)
            overlapping_cols = df_surge_smries.columns[df_surge_smries.columns.isin(df_rain_smries.columns)]
            df_surge_smries = df_surge_smries.drop(columns=overlapping_cols)
            df_sim_event_summaries_processed = pd.concat([df_rain_smries, df_surge_smries], axis=1)
            fltr_rescaling_completed = (
                ~df_sim_event_summaries_processed["surge_rescaling_problems"].isna()
                | ~df_sim_event_summaries_processed["rain_rescaling_problems"].isna()
            )
            df_sim_event_summaries_processed = df_sim_event_summaries_processed[fltr_rescaling_completed]
            if df_sim_event_summaries_previous is not None:
                dtype_mapping = df_sim_event_summaries_processed.dtypes.to_dict()
                df_sim_event_summaries_previous = df_sim_event_summaries_previous.astype(dtype_mapping)
                df_sim_event_summaries_processed = pd.concat(
                    [df_sim_event_summaries_previous, df_sim_event_summaries_processed]
                )
            store.write_summaries(event_type_key, df_sim_event_summaries_processed)
        runs.append(
            EventTypeRescaling(
                event_type_key=event_type_key,
                modeled_stats=modeled_stats,
                rain_intensity_stat=rain_intensity_stat,
                obs_target_source_surge=df_obs_target_source_surge,
                obs_target_source_rain=df_obs_target_source_rain,
                sim_event_summaries=df_sim_event_summaries,
                neighbour_columns=tuple(nghbr_idx),
                processed_summaries=df_sim_event_summaries_processed,
                n_events_processed=n_events_processed,
            )
        )
    return runs
