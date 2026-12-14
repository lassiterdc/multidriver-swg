"""The per-duration samples a return-period fit is estimated on.

`annual_maxima_sample` and `peaks_over_threshold_sample` build the two sample forms the fit library fits, both
from the assembled candidate events `observed_record.json` carries. The annual-maxima sample is each record
year's largest candidate, with a year that holds none stated as an empty year; the peaks-over-threshold sample is
the candidates above the threshold, kept per record year so a record-year bootstrap can resample whole years.

Both samples are thinned at the fit separation first, through combined-event-identification's `thin_sample` at
the separation `fit_sample_separation` returns for the statistic's duration, because neither sample may read one
event's width as two independent observations, and no sample is declustered more finely than its variable's own
separation. No independence rule lives in this package.

`censoring_level` states the level an annual-maxima fit censors at, `c0`: the largest value an unobserved event
could reach (gate G1 question 4). Where the selection method sets a candidate floor, that floor states the level in
the statistic's own quantity — a rain floor is a depth in millimetres, so a trailing statistic's mean per hour is
divided into it over the statistic's duration; a surge floor is a level in feet and is the level itself. Where the
method sets no floor, the variable's inactive level from its independence definition is `c0`, because a year with
no independent event has every step at or below that level.
"""

from __future__ import annotations

import datetime
import math
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any

from multidriver_swg.combined_event_identification.configuration import RAIN, SURGE, VariableDefinition
from multidriver_swg.combined_event_identification.independence import Event, fit_sample_separation, thin_sample
from multidriver_swg.event_occurrence_modelling.record_years import FIRST_DAY, LAST_DAY


class SampleError(ValueError):
    """A fit sample that cannot be built from what it was given, with the reason in its message."""


def censoring_level(
    *,
    floor: float | None,
    variable: str,
    duration: datetime.timedelta | str,
    inactive_level: float,
) -> float:
    """The level `c0` a statistic's annual-maxima fit censors at: the largest value an unobserved event could reach.

    `floor` is the candidate floor the selection method applied, or `None` where it applied none. A floor states a
    depth for rain and a level for surge, so a rain statistic's per-hour mean is read as the depth it states over its
    own duration before it is compared with the floor, and a surge statistic is a level already and is compared with
    the floor itself. With no floor the variable's `inactive_level` is `c0`, which is the value a year with no
    independent event cannot exceed: a step at or below it is no event's step.
    """
    if variable not in (RAIN, SURGE):
        raise SampleError(
            f"variable {variable!r} is not one of {RAIN!r}, {SURGE!r}: the floor's quantity is the variable's own"
        )
    level = _number(inactive_level, "the inactive level")
    if floor is None:
        return level
    candidate = _number(floor, "the candidate floor")
    if variable == SURGE:
        return candidate
    hours = _hours(duration)
    return candidate / hours


@dataclass(frozen=True)
class AnnualMaximaSample:
    """One duration statistic's annual-maxima sample: each record year's largest candidate, and the censoring level.

    `maxima` holds one entry per record year, in the record years' order, and `None` for a year that holds no
    candidate. `c0` is the level an unobserved event could reach at most, which a year without a value is censored
    at. The sample states the years it covers and does not drop an empty one from its exposure: how an empty year
    enters the fit is the configured year rule's question, not the sample's.
    """

    years: int
    maxima: tuple[float | None, ...]
    c0: float

    def __post_init__(self) -> None:
        """Refuse a sample whose year count and maxima disagree, a level no finite number states, and no year at all."""
        if isinstance(self.years, bool) or not isinstance(self.years, int) or self.years <= 0:
            raise SampleError(f"years {self.years!r} is not a positive whole number: an empty record fits nothing")
        maxima = tuple(self.maxima)
        if len(maxima) != self.years:
            raise SampleError(
                f"{len(maxima)} maxima for {self.years} record years: the annual-maxima sample states one value, "
                "or none, per record year"
            )
        for value in maxima:
            if value is not None:
                _number(value, "an annual maximum")
        level = _number(self.c0, "the censoring level")
        object.__setattr__(self, "maxima", maxima)
        object.__setattr__(self, "c0", level)

    def observed(self) -> tuple[float, ...]:
        """Every value the sample states, in the record years' order, an empty year dropped."""
        return tuple(value for value in self.maxima if value is not None)


@dataclass(frozen=True)
class PeaksOverThresholdSample:
    """One duration statistic's peaks-over-threshold sample: the exceedances above the threshold, kept per record year.

    `by_year` holds one entry per record year, in the record years' order, each the exceedances of that year in
    time order, so a record-year bootstrap's replicate holds the exceedances of the years it drew.
    An exceedance is the candidate's value less `threshold`, which is positive because only a candidate above the
    threshold is an exceedance. `years` is the count that annualises the rate, and it does not fall when a year
    holds no exceedance.
    """

    years: int
    threshold: float
    by_year: tuple[tuple[float, ...], ...]

    def __post_init__(self) -> None:
        """Refuse a sample whose year count and exceedance table disagree, a threshold no finite number states, and a value not above it."""
        if isinstance(self.years, bool) or not isinstance(self.years, int) or self.years <= 0:
            raise SampleError(f"years {self.years!r} is not a positive whole number: an empty record fits nothing")
        table = tuple(tuple(year) for year in self.by_year)
        if len(table) != self.years:
            raise SampleError(
                f"{len(table)} exceedance sets for {self.years} record years: the sample states one set per record year, "
                "the empty set included"
            )
        level = _number(self.threshold, "the threshold")
        for year in table:
            for value in year:
                _number(value, "an exceedance")
                if value <= 0:
                    raise SampleError(
                        f"exceedance {value!r} is not positive: an exceedance is a candidate's value less the threshold, "
                        "and only a candidate above the threshold is an exceedance"
                    )
        object.__setattr__(self, "threshold", level)
        object.__setattr__(self, "by_year", table)

    @property
    def exceedances(self) -> tuple[float, ...]:
        """Every exceedance of the sample, in record-year and then time order."""
        return tuple(value for year in self.by_year for value in year)

    @property
    def count(self) -> int:
        """How many exceedances the sample holds, which is the count its rate is read from."""
        return sum(len(year) for year in self.by_year)


def annual_maxima_sample(
    *,
    values: Mapping[Event, float],
    definition: VariableDefinition,
    duration: datetime.timedelta | str,
    record_years_frame: Any,
    floor: float | None,
) -> AnnualMaximaSample:
    """The annual-maxima sample of one duration statistic: each record year's largest kept candidate.

    `values` measures each assembled candidate by the statistic's own value, `definition` is the variable's
    independence definition whose separation the sample is thinned at, `duration` is the statistic's duration, and
    `record_years_frame` is the frame `event_occurrence_modelling.record_years` returns for the record, whose
    `first_day` and `last_day` columns bound each record year. `floor` is the candidate floor the selection
    method applied, or `None`, and it decides `c0` through `censoring_level`.
    """
    years = _kept_by_year(values, definition, duration, record_years_frame)
    maxima = tuple(max(year_values) if year_values else None for year_values in years)
    return AnnualMaximaSample(
        years=len(years),
        maxima=maxima,
        c0=censoring_level(
            floor=floor,
            variable=definition.variable,
            duration=duration,
            inactive_level=definition.inactive_level,
        ),
    )


def peaks_over_threshold_sample(
    *,
    values: Mapping[Event, float],
    definition: VariableDefinition,
    duration: datetime.timedelta | str,
    record_years_frame: Any,
    threshold: float,
) -> PeaksOverThresholdSample:
    """The peaks-over-threshold sample of one duration statistic: its candidates above `threshold`, kept per year.

    `values`, `definition`, `duration` and `record_years_frame` mean what they mean for `annual_maxima_sample`.
    A candidate enters when its value is above `threshold`, and it enters as the amount above the threshold, so an
    exact tie with the threshold is not an exceedance. A record year with none enters as the empty set, because the
    rate is annualised over every record year and a year that holds no exceedance is still a year of exposure.
    """
    level = _number(threshold, "the threshold")
    years = _kept_by_year(values, definition, duration, record_years_frame)
    by_year = tuple(tuple(value - level for value in year if value > level) for year in years)
    return PeaksOverThresholdSample(years=len(by_year), threshold=level, by_year=by_year)


def _kept_by_year(
    values: Mapping[Event, float],
    definition: VariableDefinition,
    duration: datetime.timedelta | str,
    record_years_frame: Any,
) -> tuple[tuple[float, ...], ...]:
    """The kept candidates of every record year, in year and then time order, thinned at the duration's fit separation."""
    if not isinstance(values, Mapping):
        raise SampleError(
            f"values {values!r} is a {type(values).__name__}: a sample measures one value per assembled candidate"
        )
    if not values:
        raise SampleError("no candidate: a sample is drawn from the assembled candidates, and the mapping holds none")
    if not isinstance(definition, VariableDefinition):
        raise SampleError(
            f"definition {definition!r} is a {type(definition).__name__}: a sample is thinned under the variable's independence definition"
        )
    starts, ends = _record_year_bounds(record_years_frame)
    ordered = sorted(values, key=lambda event: (event.start, event.end))
    separation = fit_sample_separation(definition.separation, _duration(duration))
    kept = thin_sample(ordered, values, separation)
    buckets: list[list[float]] = [[] for _ in range(len(starts))]
    for event in kept:
        index = _year_of(event, starts, ends)
        buckets[index].append(float(values[event]))
    return tuple(tuple(bucket) for bucket in buckets)


def _record_year_bounds(frame: Any) -> tuple[Any, Any]:
    """The first and last day of every record year, in the record years' order, refusing a frame without them."""
    if frame is None:
        raise SampleError("no record years: a sample is annualised over the record years, and the frame is absent")
    try:
        starts = frame[FIRST_DAY]
        ends = frame[LAST_DAY]
    except (KeyError, TypeError, IndexError) as error:
        raise SampleError(
            f"the record years state no {FIRST_DAY!r} and {LAST_DAY!r} columns: the frame is the one "
            "event_occurrence_modelling.record_years returns, which bounds every record year"
        ) from error
    if len(starts) == 0:
        raise SampleError("no record year: the frame keeps no year the record covers well enough to count events in")
    return starts, ends


def _year_of(event: Event, starts: Any, ends: Any) -> int:
    """The index of the record year `event` starts in, refusing an event no kept record year holds."""
    index = int(starts.searchsorted(event.start, side="right")) - 1
    if index < 0:
        raise SampleError(
            f"candidate starting {event.start} begins before the first record year, {starts.iloc[0]}: a sample counts "
            "the candidates of its own record years"
        )
    end = ends.iloc[index] + datetime.timedelta(days=1)
    if event.start >= end:
        raise SampleError(
            f"candidate starting {event.start} falls outside every record year: the record year ends at "
            f"{ends.iloc[index]} and the next kept year begins after this candidate, and a year the record does not "
            "keep is no year of exposure the fit reads"
        )
    return index


def _duration(value: datetime.timedelta | str) -> datetime.timedelta:
    """A duration as a Timedelta, parsed by the independence module's own duration reader and refused when not positive."""
    span = fit_sample_separation(value, value)
    if not span > datetime.timedelta(0):
        raise SampleError(f"duration {value!r} is not positive: a statistic is measured over a positive span")
    return span


def _hours(value: datetime.timedelta | str) -> float:
    """A duration in hours, which is the unit a rain statistic's mean is a rate in."""
    hours = _duration(value) / datetime.timedelta(hours=1)
    if hours <= 0:
        raise SampleError(f"duration {value!r} is not a positive number of hours")
    return float(hours)


def _number(value: object, label: str) -> float:
    """`value` as a finite float, refusing a boolean, a non-number and an infinity."""
    if isinstance(value, bool) or not isinstance(value, int | float):
        raise SampleError(f"{label} {value!r} is a {type(value).__name__}, not a number")
    number = float(value)
    if not math.isfinite(number):
        raise SampleError(f"{label} {value!r} is not a finite number")
    return number
