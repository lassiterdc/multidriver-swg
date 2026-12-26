"""Invented fits, selections and events for the labelling and interval-form tests."""

from __future__ import annotations

from types import SimpleNamespace

import pandas as pd

from multidriver_swg.combined_event_identification.independence import Event
from multidriver_swg.combined_event_identification.statistics import StatisticKey
from multidriver_swg.event_frequency_assessment.artifact import FitRecord, ReplicateRecord
from multidriver_swg.event_frequency_assessment.fit import (
    AnnualMaximaFit,
    PeaksOverThresholdFit,
)
from multidriver_swg.event_frequency_assessment.generated import ORIGIN, GeneratedEvent

DAILY = StatisticKey("trailing_mean", "24h")
HOURLY = StatisticKey("trailing_mean", "1h")
HOUR = pd.Timedelta(hours=1)


def am_fit(
    parameters: tuple[float, float, float] = (0.1, 10.0, 2.0),
    *,
    years: int = 20,
    c0: float = 0.0,
    p0: float = 0.0,
    year_rule: str = "candidate_maxima",
) -> AnnualMaximaFit:
    """An annual-maxima GEV law with the given scipy parameters (shape, location, scale)."""
    return AnnualMaximaFit(
        family="genextreme",
        parameters=parameters,
        c0=c0,
        p0=p0,
        year_rule=year_rule,
        years=years,
    )


def pot_fit(
    parameters: tuple[float, float, float] = (0.1, 0.0, 2.0),
    *,
    threshold: float = 5.0,
    years: int = 10,
    exceedances: int = 1,
) -> PeaksOverThresholdFit:
    """A peaks-over-threshold GPD law over `years` record years with `exceedances` above `threshold`."""
    return PeaksOverThresholdFit(
        family="genpareto",
        parameters=parameters,
        threshold=threshold,
        years=years,
        exceedances=exceedances,
    )


def make_record(
    key: StatisticKey,
    fit: AnnualMaximaFit | PeaksOverThresholdFit,
    replicates: tuple[AnnualMaximaFit | PeaksOverThresholdFit | None, ...],
    *,
    identifier: str | None = None,
    min_valid_share: float = 0.5,
) -> FitRecord:
    """A stored fit record whose replicates are `fit` laws or `None` (an invalid replicate)."""
    method = "annual_maxima" if isinstance(fit, AnnualMaximaFit) else "peaks_over_threshold"
    stored: list[ReplicateRecord] = []
    for replicate in replicates:
        exceedances = fit.exceedances if isinstance(fit, PeaksOverThresholdFit) else None
        if replicate is None:
            stored.append(ReplicateRecord(fit=None, years=fit.years, exceedances=exceedances, reason="invalid"))
        else:
            stored.append(
                ReplicateRecord(
                    fit=replicate,
                    years=replicate.years,
                    exceedances=replicate.exceedances if isinstance(replicate, PeaksOverThresholdFit) else None,
                )
            )
    return FitRecord(
        key=key,
        method=method,
        fit=fit,
        replicates=tuple(stored),
        identifier=identifier or f"fit-{key}",
        estimator="mle",
        family=fit.family,
        min_valid_share=min_valid_share,
    )


def selection(**entries: str | None) -> SimpleNamespace:
    """A selection whose keys are `variable.statistic.duration` and values are method spellings or None.

    An entry key such as `rain.trailing_mean.24h` states the frequency choice at `trailing_mean`, `24h`, and records in
    `variables` that the statistic measures rain, the mapping the run's assessment table gives labelling.
    """
    frequency: dict[tuple[str, str], SimpleNamespace] = {}
    variables: dict[StatisticKey, str] = {}
    for label, method in entries.items():
        variable, name, duration = label.split(".", 2)
        frequency[(name, duration)] = SimpleNamespace(family="genextreme", method=method)
        variables[StatisticKey(name, duration)] = variable
    return SimpleNamespace(frequency=frequency, variables=variables)


def generated_event(
    identity: str,
    values: list[float] | tuple[float, ...],
    *,
    year: int = 0,
    variable: str = "rainfall",
    step: pd.Timedelta = HOUR,
) -> GeneratedEvent:
    """A generated event whose one series carries `values` on `step` from `ORIGIN`."""
    stamps = pd.DatetimeIndex([ORIGIN + step * index for index in range(len(values))])
    series = pd.Series(list(values), index=stamps, name=variable)
    last = stamps[-1] if len(values) == 1 else stamps[-1] + step
    span = Event(start=stamps[0], end=last)
    return GeneratedEvent(
        identity=identity,
        event_type="rain",
        year=year,
        series={variable: series},
        span=span,
        step=None if len(values) == 1 else step,
    )


def observed_event(identifier: str, values: dict[object, float | None]) -> SimpleNamespace:
    """An observed event with its identifier and statistic values."""
    return SimpleNamespace(identifier=identifier, values=values)
