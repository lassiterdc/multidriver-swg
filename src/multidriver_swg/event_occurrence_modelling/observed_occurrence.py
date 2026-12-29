"""The observed occurrence record, and the data of the figures that describe the observed events.

`observed_record` counts the events of an observed event set in the record years of an observed calendar and returns
the observed `OccurrenceRecord`. Three more functions return the frame a chart of the observed events draws, and no
chart is rendered here: `rolling_occurrence_counts` (the events and the covered days in each rolling window),
`type_shares` (how many events of each type) and `monthly_occurrence` (events of each type in each calendar month).

The event set is a frame with the columns `event_type` (`rain`, `surge` or `combined`) and `event_start`, the columns
combined-event-identification's event set carries. The calendar is the one `record_years` takes.

Not established: that an event set whose start times carry a time zone is read in that zone's days; the days are read
off the start times as written.
"""

from __future__ import annotations

from collections.abc import Callable, Hashable, Sequence
from dataclasses import dataclass

import numpy as np
import pandas as pd

from multidriver_swg.combined_event_identification.pairing import EventType
from multidriver_swg.event_frequency_assessment.conversions import POISSON_ANNUAL
from multidriver_swg.event_occurrence_modelling.occurrence_record import (
    COUNT_COLUMNS,
    EVENT_TYPES,
    OBSERVED,
    OccurrenceRecord,
    OccurrenceRecordError,
    require_registered_model,
)
from multidriver_swg.event_occurrence_modelling.record_years import (
    FIRST_DAY,
    UNCOVERED_DAYS,
    UNCOVERED_RAINFALL_DAYS,
    UNCOVERED_WATER_LEVEL_DAYS,
    parse_year_start,
    record_years,
)

ALL_EVENTS = "all_events"  # the population identifier of a record drawn from every event of the event set
EVENT_COLUMNS = ("event_type", "event_start")
ROLLING_WINDOW_DAYS = 365
COUNT = "count"
SHARE = "share"
MONTH = "month"
CHART_TYPES = tuple(member.value for member in reversed(EventType))  # the order the monthly chart draws the types in


def observed_record(
    calendar: pd.DataFrame,
    events: pd.DataFrame,
    year_start: str,
    missing_day_limit: int,
    occurrence_model: str = POISSON_ANNUAL,
    population: str = ALL_EVENTS,
) -> OccurrenceRecord:
    """The observed record: each event counted in the record year holding its start day, when the calendar covers that day.

    `record_years` decides which years are record years. Every one is a row, holding zeros for a type that has no event
    in it; an event starting in a year that is not a record year, outside the calendar's span, or on a day the
    calendar does not cover is not counted. The record carries `year_start` and `missing_day_limit` as given and the
    calendar's covered-day total. A calendar that leaves no record year gives a record with no row, which the writer
    refuses. An event type other than `rain`, `surge` and `combined`, or a start time that is missing, is refused,
    naming it.

    The record declares `occurrence_model`, the name of a conversion registered in
    `event_frequency_assessment.conversions` (default `poisson_annual`), and `population`, the identifier of the
    eligible-event population the events are drawn from. A model that is not registered is refused by name before any
    event is counted. `record_year_count` and the event rate lambda are read off the record.
    """
    require_registered_model(occurrence_model)
    years = record_years(calendar, year_start, missing_day_limit)
    month, day = parse_year_start(year_start)
    absent = [column for column in EVENT_COLUMNS if column not in events.columns]
    if absent:
        raise OccurrenceRecordError(f"the event set holds no column {', '.join(absent)}")
    unknown = sorted(set(events["event_type"].dropna().astype(str)) - set(EVENT_TYPES))
    if unknown or events["event_type"].isna().any():
        raise OccurrenceRecordError(
            f"the event set holds event type(s) {unknown or ['(missing)']}, not among {', '.join(EVENT_TYPES)}"
        )
    if events["event_start"].isna().any():
        raise OccurrenceRecordError("the event set holds an event with no start time")

    days = pd.DatetimeIndex(events["event_start"]).normalize()
    covered = calendar["covered"].astype(bool).set_axis(calendar.index.normalize())
    kept = covered.reindex(days, fill_value=False).to_numpy()
    year_of = days.year - ((days.month * 100 + days.day) < (month * 100 + day))
    counted = pd.DataFrame({"year": year_of[kept], "type": events["event_type"].to_numpy()[kept]})
    year_labels = years[FIRST_DAY].dt.year.to_numpy()
    table = (
        counted.groupby(["year", "type"])
        .size()
        .unstack(fill_value=0)
        .reindex(index=year_labels, columns=list(EVENT_TYPES), fill_value=0)
    )
    frame = pd.DataFrame({name: table[name].to_numpy(dtype="int64") for name in EVENT_TYPES})
    frame["any"] = frame[list(EVENT_TYPES)].sum(axis=1).astype("int64")
    for name in (FIRST_DAY, UNCOVERED_DAYS, UNCOVERED_RAINFALL_DAYS, UNCOVERED_WATER_LEVEL_DAYS):
        frame[name] = years[name].to_numpy()
    return OccurrenceRecord(
        OBSERVED,
        frame[[*COUNT_COLUMNS, FIRST_DAY, UNCOVERED_DAYS, UNCOVERED_RAINFALL_DAYS, UNCOVERED_WATER_LEVEL_DAYS]],
        len(frame),
        year_start=year_start,
        missing_day_limit=missing_day_limit,
        covered_days=int(calendar["covered"].astype(bool).sum()),
        occurrence_model=occurrence_model,
        population=population,
    )


def rolling_occurrence_counts(
    valid_dates: pd.DataFrame, events: pd.DataFrame, event_column: str, window_days: int = ROLLING_WINDOW_DAYS
) -> pd.DataFrame:
    """The events starting in, and the days with data in, each rolling window of `window_days` days; the full windows only.

    `valid_dates` is indexed by day with a boolean column `valid` (a day with data); `events` holds the start times of
    the events in `event_column`. The frame is indexed by day over the span of `valid_dates`, with the columns
    `event_occurred` (events starting that day), `valid`, `n_events_prev{window}d` and `n_valid_prev{window}d` (the
    sums over the window ending that day), and keeps the days whose window holds `window_days` days with data.
    """
    starts = events[event_column]
    per_event = pd.DataFrame({"event_occurred": True}, index=starts)
    per_event["event_date"] = pd.to_datetime(per_event.index.date)
    per_day = per_event.groupby("event_date").sum()
    span = pd.date_range(valid_dates.index.min(), valid_dates.index.max())
    table = pd.DataFrame(index=span).join(per_day, how="outer").fillna(0).join(valid_dates, how="outer")
    events_column, valid_column = f"n_events_prev{window_days}d", f"n_valid_prev{window_days}d"
    table[events_column] = table["event_occurred"].rolling(window=f"{window_days}D").sum()
    table[valid_column] = table["valid"].rolling(window=f"{window_days}D").sum()
    return table[table[valid_column] == window_days]


def type_shares(events: pd.DataFrame) -> pd.DataFrame:
    """How many events of each type an event summary holds, and each type's share, most frequent first.

    An event with any value missing from the summary is left out, as the legacy cell leaves it out. The frame has the
    columns `event_type`, `count` and `share` (the count over the events counted), ordered as the pie chart draws its
    wedges. A summary with no event left to count is refused.
    """
    counts = events.dropna()["event_type"].value_counts()
    if counts.empty:
        raise ValueError("the event summary holds no event with every value present")
    frame = pd.DataFrame({"event_type": counts.index.to_numpy(), COUNT: counts.to_numpy()})
    frame[SHARE] = frame[COUNT] / frame[COUNT].sum()
    return frame


def monthly_occurrence(events: pd.DataFrame) -> pd.DataFrame:
    """The events of each type starting in each calendar month, over the months in which the event set has any event.

    The frame is indexed by `month` (ascending) with one whole-number column for each of `combined`, `surge` and
    `rain`, in that order, holding zero for a month in which that type has no event.
    """
    months = pd.Series(events["event_start"].dt.month.unique()).sort_values().to_numpy()
    columns = {}
    for event_type in CHART_TYPES:
        in_type = events.loc[events["event_type"] == event_type, "event_start"].dt.month.value_counts()
        columns[event_type] = in_type.reindex(months, fill_value=0).to_numpy(dtype="int64")
    return pd.DataFrame(columns, index=pd.Index(months, name=MONTH))


# ---------------------------------------------------------------------------------------------------------------
# Replicate year lists (DR-9): the resampling scheme registry, the year-list event input and the rate refit
# ---------------------------------------------------------------------------------------------------------------

RECORD_YEAR_BOOTSTRAP = "record_year_bootstrap"


class ResamplingError(ValueError):
    """A resampling scheme, record-year list or replicate year list this module refuses, naming the offending value."""


@dataclass(frozen=True)
class ResamplingScheme:
    """One resampling scheme: how a replicate year list is drawn from the record years.

    - `name`, the spelling a caller selects it by;
    - `inputs`, the names of what `draw` reads beyond the generator (`("record_years",)`);
    - `draw_law`, the statement of the law the years are drawn by;
    - `seed_use`, the statement of what the scheme reads from the generator and in what order, so two callers handing
      it generators of one seed get one list;
    - `draw(record_years, generator)`, a replicate year list drawn from the record years;
    - `check(record_years)`, which refuses a record-year list the scheme cannot draw from, by name.

    The scheme computes no probability, so it declares no error bound.
    """

    name: str
    inputs: tuple[str, ...]
    draw_law: str
    seed_use: str
    draw: Callable[[Sequence[Hashable], np.random.Generator], tuple[Hashable, ...]]
    check: Callable[[Sequence[Hashable]], None]


def _check_record_years(record_years: Sequence[Hashable]) -> None:
    if isinstance(record_years, str) or not isinstance(record_years, Sequence | np.ndarray) or len(record_years) == 0:
        raise ResamplingError(f"the record years are {record_years!r}: they are a non-empty list of year labels")
    labels = list(record_years)
    duplicated = sorted({label for label in labels if labels.count(label) > 1}, key=repr)
    if duplicated:
        raise ResamplingError(f"the record years name {duplicated} more than once")


def _record_year_bootstrap(record_years: Sequence[Hashable], rng: np.random.Generator) -> tuple[Hashable, ...]:
    labels = list(record_years)
    positions = rng.integers(0, len(labels), size=len(labels))
    return tuple(labels[int(position)] for position in positions)


RECORD_YEAR_BOOTSTRAP_SCHEME = ResamplingScheme(
    name=RECORD_YEAR_BOOTSTRAP,
    inputs=("record_years",),
    draw_law=(
        "as many record years as the record holds, each drawn uniformly with replacement from all record years, "
        "zero-event years included"
    ),
    seed_use="one call of generator.integers(0, n, size=n), n the record-year count, per replicate",
    draw=_record_year_bootstrap,
    check=_check_record_years,
)

_SCHEMES: dict[str, ResamplingScheme] = {RECORD_YEAR_BOOTSTRAP: RECORD_YEAR_BOOTSTRAP_SCHEME}
_DEFAULT_SCHEMES = frozenset(_SCHEMES)


def register_scheme(scheme: ResamplingScheme) -> None:
    """Add `scheme` to the registry; refuse a name already held and a declaration that is incomplete."""
    if not isinstance(scheme, ResamplingScheme):
        raise ResamplingError(f"register_scheme takes a ResamplingScheme, and was given {type(scheme).__name__}")
    if not isinstance(scheme.name, str) or not scheme.name:
        raise ResamplingError(f"a resampling scheme is named by non-empty text, not {scheme.name!r}")
    if scheme.name in _SCHEMES:
        raise ResamplingError(f"a resampling scheme named {scheme.name!r} is already registered")
    if not scheme.inputs or not all(isinstance(item, str) and item for item in scheme.inputs):
        raise ResamplingError(f"resampling scheme {scheme.name!r} declares inputs {scheme.inputs!r}")
    for statement in ("draw_law", "seed_use"):
        value = getattr(scheme, statement)
        if not isinstance(value, str) or not value:
            raise ResamplingError(f"resampling scheme {scheme.name!r} declares {statement} {value!r}")
    for member in ("draw", "check"):
        if not callable(getattr(scheme, member)):
            raise ResamplingError(f"resampling scheme {scheme.name!r} declares a {member} that cannot be called")
    _SCHEMES[scheme.name] = scheme


def unregister_scheme(name: str) -> None:
    """Remove the scheme `name`; the shipped `record_year_bootstrap` cannot be removed."""
    if name in _DEFAULT_SCHEMES:
        raise ResamplingError(f"the shipped resampling scheme {name!r} cannot be unregistered")
    if name not in _SCHEMES:
        raise ResamplingError(
            f"no resampling scheme named {name!r} is registered; the names are {registered_schemes()}"
        )
    del _SCHEMES[name]


def registered_schemes() -> tuple[str, ...]:
    """The names of the registered resampling schemes, in registration order."""
    return tuple(_SCHEMES)


def resampling_scheme(name: str) -> ResamplingScheme:
    """The registered scheme `name`, refusing an unknown name with the registered names."""
    try:
        return _SCHEMES[name]
    except KeyError:
        raise ResamplingError(
            f"no resampling scheme named {name!r} is registered; the names are {registered_schemes()}"
        ) from None


def draw_years(
    record_years: Sequence[Hashable], generator: np.random.Generator, scheme: str = RECORD_YEAR_BOOTSTRAP
) -> tuple[Hashable, ...]:
    """A replicate year list drawn from `record_years` by the registered `scheme` (default `record_year_bootstrap`).

    The record years are all of them, zero-event years included. The list is checked by the scheme and the generator
    must be a `numpy.random.Generator`.
    """
    if not isinstance(generator, np.random.Generator):
        raise ResamplingError(f"a draw takes a numpy.random.Generator, and was given {type(generator).__name__}")
    chosen = resampling_scheme(scheme)
    chosen.check(record_years)
    return tuple(chosen.draw(record_years, generator))


@dataclass(frozen=True)
class EventYears:
    """The record year of each event of a table, with every record year the record holds, zero-event years included.

    `event_years` has one label per table row, in the table's row order; `record_years` lists each record year once.
    A replicate year list names years of `record_years`, and `rows` turns it into the table rows its input is built from.
    """

    event_years: tuple[Hashable, ...]
    record_years: tuple[Hashable, ...]

    def __post_init__(self) -> None:
        object.__setattr__(self, "event_years", tuple(self.event_years))
        object.__setattr__(self, "record_years", tuple(self.record_years))
        _check_record_years(self.record_years)
        known = set(self.record_years)
        outside = sorted({year for year in self.event_years if year not in known}, key=repr)
        if outside:
            raise ResamplingError(
                f"events are placed in {outside}, which are not record years {list(self.record_years)}"
            )

    def rows(self, years: Sequence[Hashable]) -> np.ndarray:
        """The table rows of the replicate input: the events of each listed year, once per occurrence of the year.

        A year listed twice contributes its events twice, in list order and then the table's own order within the
        year; a record year without an event contributes none. The list is never reduced to a membership filter. A
        year that is not a record year, and an empty list, are refused.
        """
        listed = list(years)
        if not listed:
            raise ResamplingError("the replicate year list is empty: a replicate holds at least one record year")
        known = set(self.record_years)
        unknown = sorted({year for year in listed if year not in known}, key=repr)
        if unknown:
            raise ResamplingError(f"the replicate year list names {unknown}, which are not record years")
        by_year: dict[Hashable, list[int]] = {}
        for row, year in enumerate(self.event_years):
            by_year.setdefault(year, []).append(row)
        picked = [row for year in listed for row in by_year.get(year, ())]
        return np.asarray(picked, dtype=np.intp)


def replicate_rows(table_rows: int, event_years: EventYears, years: Sequence[Hashable]) -> np.ndarray:
    """The table rows of the replicate input for `years`, refusing an `event_years` that does not match the table."""
    if not isinstance(event_years, EventYears):
        raise ResamplingError(
            f"a refit on a year list takes the EventYears of its table, and was given {type(event_years).__name__}"
        )
    if len(event_years.event_years) != table_rows:
        raise ResamplingError(
            f"the table has {table_rows} rows and the event years place {len(event_years.event_years)} events"
        )
    return event_years.rows(years)


@dataclass(frozen=True)
class RateRefit:
    """An event rate refitted on a year list: the events and the years of exposure it is the ratio of."""

    events: int
    exposure_years: int

    @property
    def rate(self) -> float:
        """The events per year: the events of the replicate input over its years of exposure."""
        return self.events / self.exposure_years


def record_year_labels(record: OccurrenceRecord) -> tuple[int, ...]:
    """The label of each row of an observed record, the calendar year its record year starts in, in row order."""
    if record.kind != OBSERVED:
        raise ResamplingError("only an observed record has record years to draw a replicate from")
    return tuple(int(year) for year in pd.DatetimeIndex(record.counts[FIRST_DAY]).year)


def rate_refit(record: OccurrenceRecord, years: Sequence[Hashable], event_type: str = "any") -> RateRefit:
    """The event rate of the replicate input built from the year list `years`, as the record's counts give it.

    `years` holds record-year labels (`record_year_labels`). Each occurrence in the list adds that year's count of
    `event_type` (`rain`, `surge`, `combined` or `any`) and one year of exposure, so a year listed twice counts its
    events twice, and a year without an event adds only its year. The list is never reduced to a membership filter.
    """
    if event_type not in COUNT_COLUMNS:
        raise OccurrenceRecordError(f"event type {event_type!r} is not one of {', '.join(COUNT_COLUMNS)}")
    labels = record_year_labels(record)
    listed = list(years)
    if not listed:
        raise ResamplingError("the replicate year list is empty: a replicate holds at least one record year")
    known = set(labels)
    unknown = sorted({year for year in listed if year not in known}, key=repr)
    if unknown:
        raise ResamplingError(f"the replicate year list names {unknown}, which are not record years")
    per_year = dict(zip(labels, record.counts[event_type].to_numpy(dtype="int64").tolist(), strict=True))
    return RateRefit(events=sum(per_year[year] for year in listed), exposure_years=len(listed))
