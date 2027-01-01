"""Tests of the event-combination pair and of the one mapping from two per-variable flags to an event type.

The current side is checked on `SelectionResult`s built from invented hourly records, with spans stated in hours from one
origin so a case reads as the numbers the design states: `rain 0-10` is a rain event from hour 0 to hour 10. The
pre-refactor side is checked on the legacy frames the stored function takes, with the departures the ledger entry names
reproduced as the legacy text has them.
"""

from __future__ import annotations

import io
import re
import tokenize
import warnings
from pathlib import Path

import pandas as pd
import pytest

from multidriver_swg import dispatch, divergence_ledger, pairs
from multidriver_swg.combined_event_identification import (
    COMBINATION_RULES,
    CombinedEvent,
    CombinedEvents,
    CombinedEventTable,
    EventType,
    SelectionResult,
    StatisticKey,
    UnknownMethodError,
    combine_events,
    combined_event_statistics,
    event_identifier,
    event_statistics,
    event_type,
    legacy_combined_event_statistics,
    legacy_event_combination,
)
from multidriver_swg.combined_event_identification.criterion import Pair
from multidriver_swg.combined_event_identification.independence import Event

PAIR = "combined-event-identification.event-combination"
ORIGIN = pd.Timestamp("2020-01-01")
HOUR = pd.Timedelta(hours=1)
RECORD_HOURS = 60


def _at(hour: int) -> pd.Timestamp:
    """The instant `hour` hours after the origin."""
    return ORIGIN + hour * HOUR


def _record(peaks: list[int]) -> pd.Series:
    """An hourly record of ones over the whole span, with a spike at each hour of `peaks`."""
    index = pd.date_range(ORIGIN, periods=RECORD_HOURS, freq="h")
    values = [1.0] * RECORD_HOURS
    for peak in peaks:
        values[peak] = 5.0
    return pd.Series(values, index=index)


def _result(variable: str, spans: list[tuple[int, int]], peaks: list[int] | None = None) -> SelectionResult:
    """The result of a selection of `variable` that kept `spans`, each read for its statistics over the invented record."""
    peaks = peaks or [start for start, _ in spans]
    events = [Event(_at(start), _at(end)) for start, end in spans]
    statistics = event_statistics(_record(peaks), events, [HOUR], variable=variable, aggregation="mean")
    return SelectionResult(
        method="test",
        parameters=None,
        separation=pd.Timedelta(hours=12),
        events=tuple((event_identifier(variable, "product", event.start), event.start, event.end) for event in events),
        statistics=statistics,
        criterion=Pair(StatisticKey("peak"), 1.0, "configured"),
    )


def _spans(combined: CombinedEvents) -> list[tuple[int, int]]:
    """Each output event's span as the hours it runs from and to."""
    return [(int((event.start - ORIGIN) / HOUR), int((event.end - ORIGIN) / HOUR)) for event in combined]


@pytest.mark.parametrize(
    ("rain", "surge", "expected"),
    [
        ([(0, 10)], [(6, 20)], [(0, 20)]),
        ([(0, 10), (15, 25)], [(6, 20)], [(0, 25)]),
        ([(0, 10)], [(10, 20)], [(0, 20)]),
        ([(0, 10)], [(12, 20)], [(0, 10), (12, 20)]),
    ],
)
def test_time_step_overlap_joins_spans_that_overlap_or_touch(rain, surge, expected):
    """Under `time_step_overlap`, overlapping and touching spans are one event over their union, and a gap leaves two."""
    combined = combine_events(_result("rain", rain), _result("surge", surge), rule="time_step_overlap")
    assert _spans(combined) == expected


@pytest.mark.parametrize("peak", [8, 12, 18])
def test_time_step_overlap_does_not_read_the_surge_peak_position(peak):
    """One surge event spanning two rain events gives one combined event 0-25 wherever the surge peaks."""
    combined = combine_events(
        _result("rain", [(0, 10), (15, 25)]),
        _result("surge", [(6, 20)], peaks=[peak]),
        rule="time_step_overlap",
    )
    assert _spans(combined) == [(0, 25)]
    (event,) = combined.events
    assert len(event.rain_events) == 2
    assert len(event.surge_events) == 1


def test_time_step_overlap_states_members_flags_and_a_stable_identifier():
    """A joined event lists its members, its flags say both drivers are in it, and unjoined events keep their own."""
    rain = _result("rain", [(0, 10), (40, 45)])
    surge = _result("surge", [(6, 20)])
    combined = combine_events(rain, surge, rule="time_step_overlap")
    joined, lone = combined.events
    assert (joined.has_rain, joined.has_surge, joined.combined) == (True, True, True)
    assert joined.rain_events == (rain.events[0][0],)
    assert joined.surge_events == (surge.events[0][0],)
    assert joined.identifier == f"combined:{_at(0).isoformat()}"
    assert (lone.has_rain, lone.has_surge, lone.combined) == (True, False, False)
    assert lone.identifier == rain.events[1][0]
    assert lone.type is EventType.RAIN
    assert joined.type is EventType.COMBINED


def test_a_surge_event_alone_is_a_surge_event_of_its_own():
    """A surge event no rain event reaches is an output event of one driver and keeps its own identifier."""
    surge = _result("surge", [(12, 20)])
    combined = combine_events(_result("rain", [(0, 10)]), surge, rule="time_step_overlap")
    lone = combined.events[1]
    assert lone.type is EventType.SURGE
    assert lone.identifier == surge.events[0][0]


def test_surge_peak_within_joins_only_a_surge_event_peaking_inside_a_rain_span():
    """Rain 0-10 with surge 6-20: a peak at 15 leaves two events, a peak at 8 gives one combined event 0-20."""
    rain = _result("rain", [(0, 10)])
    outside = combine_events(rain, _result("surge", [(6, 20)], peaks=[15]), rule="surge_peak_within")
    inside = combine_events(rain, _result("surge", [(6, 20)], peaks=[8]), rule="surge_peak_within")
    assert _spans(outside) == [(0, 10), (6, 20)]
    assert [event.type for event in outside] == [EventType.RAIN, EventType.SURGE]
    assert _spans(inside) == [(0, 20)]
    assert inside.events[0].type is EventType.COMBINED


def test_surge_peak_within_merges_a_rain_event_the_joined_span_overlaps():
    """Rain 0-10 and 15-25 with surge 6-20 peaking at 8 give one combined event 0-25, as no two outputs share steps."""
    combined = combine_events(
        _result("rain", [(0, 10), (15, 25)]), _result("surge", [(6, 20)], peaks=[8]), rule="surge_peak_within"
    )
    assert _spans(combined) == [(0, 25)]
    assert len(combined.events[0].rain_events) == 2


def test_surge_peak_within_reads_the_peak_step_against_the_rain_span_at_its_boundary():
    """A peak step that ends at the rain span's end is inside it; one that starts there is after it and does not join."""
    rain = _result("rain", [(0, 10)])
    last_step = combine_events(rain, _result("surge", [(6, 20)], peaks=[9]), rule="surge_peak_within")
    after = combine_events(rain, _result("surge", [(6, 20)], peaks=[10]), rule="surge_peak_within")
    assert _spans(last_step) == [(0, 20)]
    assert _spans(after) == [(0, 10), (6, 20)]


def test_the_two_rules_disagree_where_the_peak_lies_outside_the_overlap():
    """The rules are two methodological routes: the same inputs give different events, which is why one must be selected."""
    rain, surge = _result("rain", [(0, 10)]), _result("surge", [(6, 20)], peaks=[15])
    assert _spans(combine_events(rain, surge, rule="time_step_overlap")) != _spans(
        combine_events(rain, surge, rule="surge_peak_within")
    )


def test_a_rule_the_registry_does_not_hold_is_refused_naming_the_rules_it_does():
    """An unregistered rule raises `UnknownMethodError` that names the registered rules."""
    with pytest.raises(UnknownMethodError) as refusal:
        combine_events(_result("rain", [(0, 10)]), _result("surge", [(6, 20)]), rule="surge_first")
    assert "time_step_overlap" in str(refusal.value)
    assert set(COMBINATION_RULES) == {"time_step_overlap", "surge_peak_within"}


def test_a_combined_event_with_no_member_is_refused():
    """An output event joins at least one event, so a row with no member names nothing."""
    with pytest.raises(ValueError, match="no member"):
        CombinedEvent("empty", _at(0), _at(1), (), ())


@pytest.mark.parametrize(
    ("rain", "surge", "expected"),
    [
        (True, True, EventType.COMBINED),
        (False, True, EventType.SURGE),
        (True, False, EventType.RAIN),
        (False, False, None),
    ],
)
def test_event_type_orders_combined_before_surge_before_rain(rain, surge, expected):
    """The single mapping from the two flags to a type: both is combined, one is that variable's, neither is none."""
    assert event_type(rain, surge) is expected


def test_the_members_of_the_event_type_are_rain_surge_and_combined():
    """A multi-driver event is `combined`: the type's members are rain, surge and combined."""
    assert [member.value for member in EventType] == ["rain", "surge", "combined"]


# --- the pre-refactor side ---------------------------------------------------------------------------------------------


def _frames(rain, surge):
    """The four legacy frames for rain spans `(start, end)` and surge spans `(start, end, peak)`, in hours."""
    rain_summary = pd.DataFrame(
        {
            "rain_event_start": [_at(a) for a, _ in rain],
            "rain_event_end": [_at(b) for _, b in rain],
            "rain_data_source": "radar",
        },
        index=pd.Index(range(1, len(rain) + 1), name="event_id"),
    )
    surge_summary = pd.DataFrame(
        {
            "surge_event_start": [_at(a) for a, _, _ in surge],
            "surge_event_end": [_at(b) for _, b, _ in surge],
            "max_surge_tstep": [_at(p) for _, _, p in surge],
            "wlevel_data_source": "gauge",
        },
        index=pd.Index(range(1, len(surge) + 1), name="surge_event_id"),
    )
    rain_series = pd.DataFrame(
        [(i + 1, _at(h), 1.0) for i, (a, b) in enumerate(rain) for h in range(a, b + 1)],
        columns=["event_id", "date_time", "mm"],
    ).set_index(["event_id", "date_time"])
    surge_series = pd.DataFrame(
        [(i + 1, _at(h), 1.0) for i, (a, b, _) in enumerate(surge) for h in range(a, b + 1)],
        columns=["surge_event_id", "date_time", "ft"],
    ).set_index(["surge_event_id", "date_time"])
    return surge_series, surge_summary, rain_series, rain_summary


def _legacy(rain, surge):
    """The legacy function's result for the invented frames, as the hours each event spans."""
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        result = legacy_event_combination(*_frames(rain, surge))
    return [
        (int((a - ORIGIN) / HOUR), int((b - ORIGIN) / HOUR))
        for a, b in zip(result.event_start, result.event_end, strict=False)
    ]


def test_the_pre_refactor_side_depends_on_the_surge_peak_position_as_the_legacy_does():
    """With one surge event spanning two rain events, the legacy result is 0-25 at peak 8 and 0-10 at peaks 12 and 18."""
    rain = [(0, 10), (15, 25), (40, 45)]
    assert _legacy(rain, [(6, 20, 8)]) == [(0, 25), (40, 45)]
    assert _legacy(rain, [(6, 20, 12)]) == [(0, 10), (40, 45)]
    assert _legacy(rain, [(6, 20, 18)]) == [(0, 10), (40, 45)]


def test_the_pre_refactor_side_keeps_the_legacy_crash_on_events_that_only_touch():
    """Rain 0-10 with surge 10-20 raises `UnboundLocalError`, as the legacy text does (departure c)."""
    with pytest.raises(UnboundLocalError):
        _legacy([(0, 10)], [(10, 20, 10)])


def test_the_pre_refactor_side_keeps_the_legacy_crash_when_every_event_overlaps_another():
    """When every event overlaps another the legacy merge has nothing to keep and raises `ValueError` (departure d)."""
    with pytest.raises(ValueError, match="No objects to concatenate"):
        _legacy([(0, 10), (15, 25)], [(6, 20, 8)])


def test_the_pair_is_registered_with_both_sides_and_dispatch_returns_each():
    """Both sides of the pair are registered, and the dispatcher hands back the side a run selected."""
    assert set(pairs.registered_pairs()[PAIR]) == set(pairs.SIDES)
    assert dispatch.function_for(PAIR, dispatch.SideSelection()) is combine_events
    assert dispatch.function_for(PAIR, dispatch.SideSelection(default_side="pre_refactor")) is legacy_event_combination


# --- the ledger entry and the vocabulary -------------------------------------------------------------------------------


def test_the_ledger_entry_names_the_four_departures_at_their_legacy_sites():
    """The pair's ledger entry diverges and names the earliest-end merge, the two crashes and the peak dependence."""
    (entry,) = [pair for pair in divergence_ledger.load().pairs if pair["id"] == PAIR]
    assert entry["diverges"] is True
    changed = entry["changed"]
    for site in ("1765", "1666", "1782"):
        assert site in changed
    assert "peak" in changed
    assert "earliest" in changed.lower()
    assert entry["why"].strip()
    assert entry["judged_correct_when"].strip()


PACKAGE = Path(pairs.__file__).resolve().parent / "combined_event_identification"
LEGACY_COMMENT = "# legacy column name (G1Q1)"


@pytest.mark.parametrize("module", ["pairing.py", "predicates.py", "commensurability.py"])
def test_vocabulary_no_line_uses_the_flooding_word_without_the_legacy_comment(module):
    """No identifier, string or docstring of the module holds the flooding qualifier outside a legacy-name comment line."""
    path = PACKAGE / module
    if not path.exists():
        pytest.skip(f"{module} is written by a later chunk")
    source = path.read_text(encoding="utf-8")
    comment_lines = {
        token.start[0]
        for token in tokenize.generate_tokens(io.StringIO(source).readline)
        if token.type == tokenize.COMMENT and token.string.strip() == LEGACY_COMMENT
    }
    offending = [
        (number, line.strip())
        for number, line in enumerate(source.splitlines(), 1)
        if re.search("compound", line, re.IGNORECASE) and number not in comment_lines
    ]
    assert offending == []


# --- the combined-statistics pair --------------------------------------------------------------------------------------

STATISTICS_PAIR = "combined-event-identification.combined-statistics"
PEAK_AT_LEAST_THREE = Pair(StatisticKey("peak"), 3.0, "configured")


def _table(rain, surge, rain_peaks, surge_peaks) -> CombinedEventTable:
    """The statistics table for rain spans `rain` and surge spans `surge` over records spiking at the given hours.

    Both criteria are `peak >= 3`, and the records read 1 everywhere except at their spikes, which read 5, so a span
    reaches its variable's criterion exactly when a spike of that variable's record lies inside it.
    """
    events = combine_events(_result("rain", rain), _result("surge", surge), rule="time_step_overlap")
    return combined_event_statistics(
        events,
        _record(rain_peaks),
        _record(surge_peaks),
        [HOUR],
        rain_criterion=PEAK_AT_LEAST_THREE,
        surge_criterion=PEAK_AT_LEAST_THREE,
    )


def _types(table: CombinedEventTable) -> list[str]:
    """The type each event of `table` carries, in time order."""
    return [record.type.value for record in table]


def test_promotion_of_a_surge_event_whose_rain_vector_reaches_the_rain_criterion_types_it_combined():
    """A surge-only event is promoted by the rain criterion read over its span, and not otherwise."""
    reached = _table([(40, 45)], [(20, 30)], rain_peaks=[25, 42], surge_peaks=[22, 42])
    assert _types(reached) == ["combined", "combined"]
    missed = _table([(40, 45)], [(20, 30)], rain_peaks=[], surge_peaks=[22])
    assert _types(missed) == ["surge", "rain"]


def test_promotion_is_not_read_from_a_rain_total_above_the_smallest_selected_depth_so_the_event_stays_surge():
    """Promotion reads the rain criterion over the event, not the smallest depth among the selected rain events."""
    table = _table([(40, 42)], [(20, 30)], rain_peaks=[], surge_peaks=[22])
    surge_record = next(record for record in table if record.event.has_surge)
    smallest_selected_depth = min(record.rain_depth for record in table if record.event.has_rain)
    assert surge_record.rain_depth is not None and surge_record.rain_depth >= smallest_selected_depth
    assert surge_record.type is EventType.SURGE


def test_a_rain_event_is_promoted_by_the_surge_criterion_and_a_joined_event_is_combined_outright():
    """A rain-only event whose span reaches the surge criterion is combined, and a joined event is combined at once."""
    promoted = _table([(40, 45)], [(20, 30)], rain_peaks=[], surge_peaks=[42])
    assert _types(promoted) == ["surge", "combined"]
    joined = _table([(0, 10)], [(6, 20)], rain_peaks=[], surge_peaks=[])
    assert _types(joined) == ["combined"]


def test_the_table_reads_each_event_over_its_own_span_and_states_the_summary_figures():
    """The depth is the readings inside the span, the peaks and their lag are read from the record, and a window is kept."""
    table = _table([(40, 45)], [(20, 30)], rain_peaks=[42], surge_peaks=[25])
    surge_event, rain_event = list(table)
    assert rain_event.rain_depth == 4 * 1.0 + 5.0 + 0.0  # five hourly readings, one of them the spike
    assert rain_event.rain_peak == 5.0
    assert rain_event.surge_peak == 1.0
    assert surge_event.surge_peak == 5.0
    assert surge_event.surge_peak_step == _at(25) + HOUR
    assert rain_event.rain_peak_step == _at(42) + HOUR
    assert rain_event.peak_lag_hours == (rain_event.rain_peak_step - rain_event.surge_peak_step) / HOUR
    assert set(rain_event.duration_lags) == {(HOUR, HOUR)}
    assert table.types() == {surge_event.event.identifier: EventType.SURGE, rain_event.event.identifier: EventType.RAIN}


def test_a_criterion_key_the_statistics_do_not_hold_is_unevaluated_and_promotes_nothing():
    """A criterion reading a duration the table was not asked for is left unevaluated rather than read as reached."""
    events = combine_events(_result("rain", [(40, 45)]), _result("surge", [(20, 30)]), rule="time_step_overlap")
    unread = Pair(StatisticKey("window_mean", pd.Timedelta(hours=2)), 0.0, "configured")
    table = combined_event_statistics(
        events, _record([25]), _record([42]), [HOUR], rain_criterion=unread, surge_criterion=unread
    )
    assert _types(table) == ["surge", "rain"]
    assert all(record.rain_verdict.unevaluated == (unread,) for record in table)


def test_the_pre_refactor_statistics_side_takes_the_duration_list_as_an_argument():
    """The legacy function's duration list is an argument, so no module-level name stands in for it."""
    parameters = legacy_combined_event_statistics.__code__.co_varnames[
        : legacy_combined_event_statistics.__code__.co_argcount
    ]
    assert "durations" in parameters


def test_the_combined_statistics_pair_is_registered_with_both_sides():
    """Both sides of the combined-statistics pair are registered, and the dispatcher hands back the side a run selected."""
    assert set(pairs.registered_pairs()[STATISTICS_PAIR]) == set(pairs.SIDES)
    assert dispatch.function_for(STATISTICS_PAIR, dispatch.SideSelection()) is combined_event_statistics
    selection = dispatch.SideSelection(default_side="pre_refactor")
    assert dispatch.function_for(STATISTICS_PAIR, selection) is legacy_combined_event_statistics


def test_the_combined_statistics_ledger_entry_names_its_departures():
    """The entry diverges and names the removed stop, the duration argument, the promotion rule and the replaced buffer."""
    (entry,) = [pair for pair in divergence_ledger.load().pairs if pair["id"] == STATISTICS_PAIR]
    assert entry["diverges"] is True
    changed = entry["changed"]
    for site in ("1909", "1957", "1847"):
        assert site in changed
    for word in ("duration", "promot", "buffer"):
        assert word in changed.lower()
    assert entry["why"].strip()
    assert entry["judged_correct_when"].strip()


def test_no_module_of_the_package_stops_the_run_with_a_system_exit():
    """No module of the package calls `sys.exit`, and none raises `SystemExit`."""
    offending = [
        path.name
        for path in PACKAGE.glob("*.py")
        if re.search(r"\bsys\.exit\(|raise SystemExit", path.read_text(encoding="utf-8"))
    ]
    assert offending == []


def test_the_rain_depth_of_a_half_hour_record_is_the_readings_times_the_step():
    index = pd.date_range(ORIGIN, periods=2 * RECORD_HOURS, freq="30min")
    record = pd.Series(1.0, index=index)
    events = combine_events(_result("rain", [(40, 45)]), _result("surge", []), rule="time_step_overlap")

    table = combined_event_statistics(
        events, record, record, [HOUR], rain_criterion=PEAK_AT_LEAST_THREE, surge_criterion=PEAK_AT_LEAST_THREE
    )

    assert [row.rain_depth for row in table] == [5.0]


@pytest.mark.parametrize("rain_shift", [-2 * RECORD_HOURS, 2 * RECORD_HOURS], ids=["ends before", "starts after"])
def test_an_event_outside_the_other_record_has_that_record_undefined_and_is_not_promoted_by_it(rain_shift):
    """Records covering different periods: a surge event the rain record does not reach states no rain figure."""
    rain = _record([])
    rain.index = rain.index + rain_shift * HOUR
    events = combine_events(_result("rain", []), _result("surge", [(20, 30)]), rule="time_step_overlap")

    table = combined_event_statistics(
        events,
        rain,
        _record([22]),
        [HOUR],
        rain_criterion=PEAK_AT_LEAST_THREE,
        surge_criterion=PEAK_AT_LEAST_THREE,
    )

    (record,) = table.records
    assert set(record.rain_vector.values()) == {None}
    assert (record.rain_depth, record.rain_peak, record.peak_lag_hours) == (None, None, None)
    assert record.surge_peak == 5.0
    assert record.type is EventType.SURGE


def test_an_event_partly_outside_a_record_keeps_its_held_peak_and_states_no_duration_statistic():
    """A window spanning the event would hold steps the record lacks, as with a gap; the readings it holds still count."""
    longer = pd.Series(1.0, index=pd.date_range(ORIGIN, periods=RECORD_HOURS + 20, freq="h"))
    span = Event(_at(45), _at(RECORD_HOURS + 10))
    rain = SelectionResult(
        method="test",
        parameters=None,
        separation=pd.Timedelta(hours=12),
        events=((event_identifier("rain", "product", span.start), span.start, span.end),),
        statistics=event_statistics(longer, [span], [HOUR], variable="rain", aggregation="mean"),
        criterion=Pair(StatisticKey("peak"), 1.0, "configured"),
    )

    table = combined_event_statistics(
        combine_events(rain, _result("surge", []), rule="time_step_overlap"),
        longer,
        _record([50]),
        [HOUR],
        rain_criterion=PEAK_AT_LEAST_THREE,
        surge_criterion=PEAK_AT_LEAST_THREE,
    )

    (record,) = table.records
    assert record.surge_peak == 5.0
    assert {value for key, value in record.surge_vector.items() if key.duration is not None} == {None}
    assert record.type is EventType.COMBINED
