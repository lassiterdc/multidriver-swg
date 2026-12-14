"""The level maps combined-event-identification reads from the fits: one map per point fit and replicate index.

`level_maps` is the reader a selection passes its fitted levels through. It first calls the fit library's
selection-totality check, so a statistic and duration fitted by both methods with no method selected is refused by
name before any level is evaluated. It then returns one `LevelMap` per replicate INDEX rather than per fit: map 0
holds the point fit's level of every requested statistic, and map i holds replicate i of every requested statistic,
so with two statistics and two usable replicates it returns three maps each holding both statistics. Each level is
evaluated on the average-recurrence inverse for a peaks-over-threshold fit and the annual inverse for an
annual-maxima fit, at that statistic's configured return period, and every map carries the identity of the fits it
came from.

A replicate index any requested statistic cannot state is left out whole and counted, and the band is qualified on
that JOINT index set: when the indices every statistic together states are fewer than the configured share of the
replicates, `level_maps` returns map 0 alone with `band` unavailable and the rejected count, even where each
statistic alone meets its own share, because a band that stands on no common index set is no band a selection may
read as one.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass

from multidriver_swg.combined_event_identification.criterion import LevelMap
from multidriver_swg.combined_event_identification.statistics import StatisticKey
from multidriver_swg.event_frequency_assessment.fit import (
    FitError,
    FittedStatistic,
    check_selection_totality,
)

BAND_AVAILABLE = "available"
"""The band a level-map set states when the joint replicate index set meets the configured share."""

BAND_UNAVAILABLE = "unavailable"
"""The band a level-map set states when too few replicate indices are common to every requested statistic."""


class LevelMapError(ValueError):
    """A level-map request this reader refuses, with the statistic and the return period in its message."""


@dataclass(frozen=True)
class LevelMaps:
    """The maps one selection reads: the point map first, then one per usable replicate index, with the band's state.

    `maps` always holds map 0, the point fit's levels. When `band` is `available` the maps after it are one per
    replicate index every requested statistic states, and `rejected` counts the indices left out for at least one of
    them; when `band` is `unavailable`, `maps` holds map 0 alone and `rejected` counts every index left out.
    """

    maps: tuple[LevelMap, ...]
    band: str
    rejected: int

    def __post_init__(self) -> None:
        """Refuse a set with no point map, a band outside the two states, and a rejected count outside the maps."""
        maps = tuple(self.maps)
        if not maps:
            raise LevelMapError("no level map: a selection reads map 0, the point fit's levels, and the set holds none")
        for entry in maps:
            if not isinstance(entry, LevelMap):
                raise LevelMapError(f"level map {entry!r} is a {type(entry).__name__}: a map is a LevelMap")
        if self.band not in (BAND_AVAILABLE, BAND_UNAVAILABLE):
            raise LevelMapError(f"band {self.band!r} is not one of {(BAND_AVAILABLE, BAND_UNAVAILABLE)}")
        if isinstance(self.rejected, bool) or not isinstance(self.rejected, int) or self.rejected < 0:
            raise LevelMapError(f"rejected {self.rejected!r} is not a whole number of replicate indices")
        if self.band == BAND_UNAVAILABLE and len(maps) != 1:
            raise LevelMapError(
                f"band {self.band!r} holds {len(maps)} maps: an unavailable band publishes map 0 alone, because the "
                "replicate indices it would hold are not a common set"
            )
        object.__setattr__(self, "maps", maps)

    @property
    def available(self) -> bool:
        """Whether the set states a band, which is the map count beyond the point map."""
        return self.band == BAND_AVAILABLE


def level_maps(
    fits: Mapping[StatisticKey, Mapping[str, FittedStatistic]],
    selection: Mapping[StatisticKey, str] | None,
    keys: Sequence[StatisticKey],
    return_periods: Mapping[StatisticKey, float],
) -> LevelMaps:
    """The point and replicate level maps of `keys`, each at its configured return period.

    `fits` maps each statistic the run fitted to the fits it holds by method, `selection` names the method a
    statistic fitted by both methods is read through (and may be empty when every statistic is fitted by one),
    `keys` are the statistics the selection reads, and `return_periods` states each one's period in years.
    """
    if not isinstance(fits, Mapping):
        raise LevelMapError(f"fits {fits!r} is a {type(fits).__name__}: it maps a statistic to its fits by method")
    method_set = {key: tuple(by_method) for key, by_method in fits.items()}
    check_selection_totality(method_set, {} if selection is None else selection)
    requested = tuple(keys)
    if not requested:
        raise LevelMapError("no statistic: a level map holds one level per requested statistic, and none was named")
    chosen: list[tuple[StatisticKey, FittedStatistic, float]] = []
    for key in requested:
        if key not in fits:
            raise LevelMapError(
                f"statistic {key} holds no fit: the run fits {_names(tuple(fits))}, and a level is read off a fit"
            )
        method = _method_for(key, fits[key], {} if selection is None else selection)
        fit = fits[key][method]
        chosen.append((key, fit, _period_for(key, return_periods)))
    identity = tuple((str(key), fit.identifier) for key, fit, _ in chosen)
    levels: dict[StatisticKey, float] = {}
    for key, fit, period in chosen:
        try:
            levels[key] = fit.level(period)
        except FitError as error:
            raise LevelMapError(
                f"statistic {key} states no level at its configured return period of {period:g} years: {error}"
            ) from error
    point = LevelMap(levels=levels, fits_identity=identity)
    total = max(len(fit.replicates) for _, fit, _ in chosen)
    required = max(fit.min_valid_share for _, fit, _ in chosen)
    replicate_maps: list[LevelMap] = []
    if total:
        for index in range(total):
            stated = _replicate_levels(chosen, index)
            if stated is None:
                continue
            replicate_maps.append(LevelMap(levels=stated, fits_identity=identity))
    rejected = total - len(replicate_maps)
    if not total or len(replicate_maps) / total < required:
        return LevelMaps(maps=(point,), band=BAND_UNAVAILABLE, rejected=rejected)
    return LevelMaps(maps=(point, *replicate_maps), band=BAND_AVAILABLE, rejected=rejected)


def _replicate_levels(
    chosen: Sequence[tuple[StatisticKey, FittedStatistic, float]],
    index: int,
) -> dict[StatisticKey, float] | None:
    """Every statistic's level at replicate `index`, or `None` when any statistic cannot state that index whole."""
    stated: dict[StatisticKey, float] = {}
    for key, fit, period in chosen:
        if index >= len(fit.replicates):
            return None
        try:
            stated[key] = fit.replicates[index].level(period)
        except FitError:
            return None
    return stated


def _method_for(
    key: StatisticKey,
    by_method: Mapping[str, FittedStatistic],
    selection: Mapping[StatisticKey, str],
) -> str:
    """The method `key` is read through: its one fit, or the one the selection names."""
    if len(by_method) == 1:
        return next(iter(by_method))
    if key not in selection:
        raise LevelMapError(
            f"statistic {key} is fitted by both {_names(tuple(by_method))} and the selection names neither: the "
            "totality check refuses this before any level is evaluated, and this reader holds the same line"
        )
    return selection[key]


def _period_for(key: StatisticKey, return_periods: Mapping[StatisticKey, float]) -> float:
    """`key`'s configured return period in years, refused when absent or not positive."""
    if key not in return_periods:
        raise LevelMapError(
            f"statistic {key} states no return period: a level is read at the period the run configured, and the "
            "request names none for this statistic"
        )
    years = return_periods[key]
    if isinstance(years, bool) or not isinstance(years, int | float) or not years > 0:
        raise LevelMapError(f"return period {years!r} of statistic {key} is not a positive number of years")
    return float(years)


def _names(keys: Sequence[StatisticKey]) -> str:
    """The statistics a mapping holds, as one comma-separated list."""
    return ", ".join(str(key) for key in keys) if keys else "no statistic"
