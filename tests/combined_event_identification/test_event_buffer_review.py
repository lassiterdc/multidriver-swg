"""Further checks of the combined-statistics pair and of the legacy event buffer it calls.

The current side is read on invented hourly records that spike at stated hours, with spans stated in hours from one
origin, so each case reads as the numbers it states. The buffer is read on small hourly frames whose result can be worked
out by hand from the legacy rule: an index lengthened to hold the configured hours around the surge peak and before the
first rain.
"""

from __future__ import annotations

import pandas as pd
import pytest

from multidriver_swg.combined_event_identification import (
    CombinedEventTable,
    SelectionResult,
    StatisticKey,
    combine_events,
    combined_event_statistics,
    event_identifier,
    event_statistics,
)
from multidriver_swg.combined_event_identification.criterion import AllOf, AnyOf, Pair
from multidriver_swg.combined_event_identification.independence import Event
from multidriver_swg.timeseries_synthesis.event_buffer import legacy_event_buffer

ORIGIN = pd.Timestamp("2020-01-01")
HOUR = pd.Timedelta(hours=1)
RECORD_HOURS = 60
PEAK = StatisticKey("peak")
REACHED = Pair(PEAK, 3.0, "configured")  # a spike of 5 reaches it, the baseline of 1 does not
NEVER = Pair(PEAK, 10.0, "configured")  # no record of this module reaches it


def _at(hour: int) -> pd.Timestamp:
    """The instant `hour` hours after the origin."""
    return ORIGIN + hour * HOUR


def _record(peaks: list[int]) -> pd.Series:
    """An hourly record of ones over the whole span, with a spike of five at each hour of `peaks`."""
    index = pd.date_range(ORIGIN, periods=RECORD_HOURS, freq="h")
    values = [1.0] * RECORD_HOURS
    for peak in peaks:
        values[peak] = 5.0
    return pd.Series(values, index=index)


def _selection(variable: str, spans: list[tuple[int, int]]) -> SelectionResult:
    """A selection of `variable` that kept `spans`, read for its statistics over a record without spikes."""
    events = [Event(_at(start), _at(end)) for start, end in spans]
    statistics = event_statistics(_record([]), events, [HOUR], variable=variable, aggregation="mean")
    return SelectionResult(
        method="test",
        parameters=None,
        separation=pd.Timedelta(hours=12),
        events=tuple((event_identifier(variable, "product", event.start), event.start, event.end) for event in events),
        statistics=statistics,
        criterion=Pair(PEAK, 1.0, "configured"),
    )


def _table(
    rain_spans,
    surge_spans,
    *,
    rain_peaks,
    surge_peaks,
    rain_criterion=REACHED,
    surge_criterion=REACHED,
    durations=(HOUR,),
) -> CombinedEventTable:
    """The statistics table of the events the two span lists combine into, over records with the given spikes."""
    events = combine_events(_selection("rain", rain_spans), _selection("surge", surge_spans), rule="time_step_overlap")
    return combined_event_statistics(
        events,
        _record(rain_peaks),
        _record(surge_peaks),
        list(durations),
        rain_criterion=rain_criterion,
        surge_criterion=surge_criterion,
    )


def _types(table: CombinedEventTable) -> list[str]:
    """The type each event of `table` carries, in time order."""
    return [record.type.value for record in table]


def test_each_variables_criterion_reads_that_variables_vector():
    """A rain criterion no record reaches leaves a surge-only event surge even when the surge criterion is reached."""
    table = _table(
        [(40, 45)],
        [(20, 30)],
        rain_peaks=[25],
        surge_peaks=[42],
        rain_criterion=NEVER,
        surge_criterion=REACHED,
    )
    assert _types(table) == ["surge", "combined"]


def test_the_surge_criterion_does_not_promote_a_surge_only_event_through_its_rain_vector():
    """With the criteria exchanged the same records type the events the other way, so each is read on its own vector."""
    table = _table(
        [(40, 45)],
        [(20, 30)],
        rain_peaks=[25],
        surge_peaks=[42],
        rain_criterion=REACHED,
        surge_criterion=NEVER,
    )
    assert _types(table) == ["combined", "rain"]


@pytest.mark.parametrize(
    ("criterion", "promoted"),
    [
        (AnyOf((NEVER, REACHED)), True),
        (AllOf((REACHED, NEVER)), False),
        (AllOf((REACHED, Pair(PEAK, 5.0, "configured"))), True),
    ],
)
def test_a_composite_criterion_promotes_by_its_own_verdict(criterion, promoted):
    """A rain-only event is promoted exactly when the surge criterion, composite included, selects its span."""
    table = _table([(40, 45)], [(20, 30)], rain_peaks=[], surge_peaks=[42], surge_criterion=criterion)
    rain_only = next(record for record in table if record.event.has_rain)
    assert rain_only.type.value == ("combined" if promoted else "rain")
    assert rain_only.surge_verdict.selected is promoted


@pytest.mark.parametrize(("spike", "promoted"), [(19, False), (20, True), (29, True), (30, False)])
def test_promotion_reads_the_event_span_and_no_buffer_around_it(spike, promoted):
    """A spike one step outside the span, either side, does not promote the event, and one inside it does."""
    table = _table([(40, 45)], [(20, 30)], rain_peaks=[spike], surge_peaks=[])
    surge_only = next(record for record in table if record.event.has_surge)
    assert (surge_only.type.value == "combined") is promoted


def test_the_duration_lags_pair_the_rain_duration_with_the_surge_duration_in_that_order():
    """Each lag is the rain window's step less the surge window's step, keyed by (rain duration, surge duration)."""
    table = _table(
        [(0, 20)],
        [(0, 20)],
        rain_peaks=[5, 6],
        surge_peaks=[12, 13],
        durations=("1h", "2h"),
    )
    (record,) = table
    two_hours = 2 * HOUR
    assert record.duration_lags == {
        (HOUR, HOUR): -7.0,  # rain step 6, surge step 13
        (HOUR, two_hours): -8.0,  # rain step 6, surge step 14
        (two_hours, HOUR): -6.0,  # rain step 7, surge step 13
        (two_hours, two_hours): -7.0,  # rain step 7, surge step 14
    }
    assert record.peak_lag_hours == -7.0
    assert record.rain_peak_step == _at(6)
    assert record.surge_peak_step == _at(13)


def test_the_table_lists_its_events_in_time_order_and_types_them_by_identifier():
    """Records follow the events' start order, and the type mapping is keyed by each event's own identifier."""
    table = _table([(40, 45), (0, 5)], [(20, 30)], rain_peaks=[], surge_peaks=[])
    starts = [record.event.start for record in table]
    assert starts == sorted(starts)
    assert len(table) == 3
    assert table.types() == {record.event.identifier: record.type for record in table}


# --- the legacy buffer ----------------------------------------------------------------------------------------------

SETTINGS = {
    "timeseries_buffer_around_peaks_h": 3,
    "timeseries_buffer_before_first_rain_h": 4,
    "buffer_window_raindepth_fraction_to_trigger_tserties_extension": 0.1,
}
NAN = float("nan")


def _frame(surge, mm) -> pd.DataFrame:
    """An hourly frame from `ORIGIN` with the given surge and rainfall-intensity sequences."""
    index = pd.date_range(ORIGIN, periods=len(surge), freq="1h", name="date_time")
    return pd.DataFrame({"surge_ft": surge, "mm_per_hr": mm}, index=index)


def test_a_surge_peak_closer_to_an_edge_than_the_buffer_extends_the_index_both_ways():
    """A peak two steps from either end of a five-step frame gets three hours on each side and keeps its readings."""
    frame = _frame([0.0, 1.0, 3.0, 1.0, 0.0], [NAN] * 5)
    out = legacy_event_buffer(frame.copy(), **SETTINGS)
    assert list(out.index) == list(pd.date_range(_at(-1), _at(5), freq="1h"))
    assert out.loc[_at(0) : _at(4), "surge_ft"].tolist() == frame["surge_ft"].tolist()
    assert out.index.name == "date_time"
    assert out["surge_ft"].idxmax() == _at(2)


def test_a_frame_that_already_holds_the_buffer_is_returned_unchanged():
    """A peak with three steps either side needs no extension, so the frame comes back as it went in."""
    frame = _frame([0.0, 0.0, 0.0, 1.0, 3.0, 1.0, 0.0, 0.0, 0.0], [NAN] * 9)
    out = legacy_event_buffer(frame.copy(), **SETTINGS)
    pd.testing.assert_frame_equal(out, frame)


def test_an_arbitrary_start_dates_an_extended_index_and_leaves_a_whole_one_alone():
    """The shift to the arbitrary start applies only when the index was extended, and keeps the extended length."""
    start = pd.Timestamp("2031-06-01")
    extended = legacy_event_buffer(_frame([0.0, 1.0, 3.0, 1.0, 0.0], [NAN] * 5), start, **SETTINGS)
    assert extended.index.min() == start
    assert len(extended) == 7
    whole_frame = _frame([0.0, 0.0, 0.0, 1.0, 3.0, 1.0, 0.0, 0.0, 0.0], [NAN] * 9)
    whole = legacy_event_buffer(whole_frame.copy(), start, **SETTINGS)
    assert whole.index.min() == ORIGIN


def test_rain_with_too_little_lead_is_given_the_configured_hours_before_its_first_step():
    """A frame whose rain starts two steps in gains the lead the settings state, and its readings are kept."""
    frame = _frame([NAN] * 8, [0.0, 0.0, 5.0, 1.0, 0.0, 0.0, 0.0, 0.0])
    out = legacy_event_buffer(frame.copy(), **SETTINGS)
    assert out.index.min() == _at(2) - 4 * HOUR
    assert out.loc[_at(0) : _at(7), "mm_per_hr"].tolist() == frame["mm_per_hr"].tolist()
    assert out.index.to_series().diff().dropna().eq(HOUR).all()


def test_the_buffer_does_not_alter_the_frame_it_is_given():
    """The caller's frame keeps its own index and values after the buffer lengthened a copy of it."""
    frame = _frame([0.0, 1.0, 3.0, 1.0, 0.0], [NAN] * 5)
    before = frame.copy()
    legacy_event_buffer(frame, **SETTINGS)
    pd.testing.assert_frame_equal(frame, before)
