"""The observed occurrence record, and the data of the figures that describe the observed events.

`observed_record` counts the events of an observed event set in the record years of an observed calendar and returns
the observed `OccurrenceRecord`. Three more functions return the frame a chart of the observed events draws, and no
chart is rendered here: `rolling_occurrence_counts` (the events and the covered days in each rolling window),
`type_shares` (how many events of each type) and `monthly_occurrence` (events of each type in each calendar month).

The event set is a frame with the columns `event_type` (`rain`, `surge` or `compound`) and `event_start`, the columns
combined-event-identification's event set carries. The calendar is the one `record_years` takes.

Not established: that an event set whose start times carry a time zone is read in that zone's days; the days are read
off the start times as written.
"""

from __future__ import annotations

import pandas as pd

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
CHART_TYPES = ("compound", "surge", "rain")  # the order the monthly chart draws the types in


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
    refuses. An event type other than `rain`, `surge` and `compound`, or a start time that is missing, is refused,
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

    The frame is indexed by `month` (ascending) with one whole-number column for each of `compound`, `surge` and
    `rain`, in that order, holding zero for a month in which that type has no event.
    """
    months = pd.Series(events["event_start"].dt.month.unique()).sort_values().to_numpy()
    columns = {}
    for event_type in CHART_TYPES:
        in_type = events.loc[events["event_type"] == event_type, "event_start"].dt.month.value_counts()
        columns[event_type] = in_type.reindex(months, fill_value=0).to_numpy(dtype="int64")
    return pd.DataFrame(columns, index=pd.Index(months, name=MONTH))
