"""Tests of the per-event statistics: the windows they are read over, the omitted depth, and the legacy side beside them.

Every series here is built at its own step from its own values, and a gap is stated the way the record states one: as a
row holding a missing value. The statistics pair's two sides are called directly, and the legacy side's table is rebuilt
from its result the way the equivalence test rebuilds it, so what these tests check is what a registration reads.
"""

from __future__ import annotations

import ast
import datetime
import importlib
import inspect
import tomllib
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

from multidriver_swg import dispatch, pairs
from multidriver_swg.combined_event_identification import (
    ConfigurationError,
    DurationStepError,
    Event,
    EventStatistics,
    StatisticKey,
    UnofferedAggregationError,
    annual_events_figure,
    event_statistics,
    legacy_event_statistics,
    require_whole_steps,
)
from multidriver_swg.marginal_distribution_fitting.candidate_fitting import ChainSpec
from multidriver_swg.marginal_distribution_fitting.vocabulary import FAMILY_VOCABULARY
from multidriver_swg.run_configuration.selection_artifact import FitIdentifier
from tests.correspondence import pair_scan

ROOT = Path(__file__).resolve().parents[2]
SOURCE = ROOT / "src" / "multidriver_swg" / "combined_event_identification"
PAIR = "combined-event-identification.event-statistics"
START = pd.Timestamp("2020-01-01 00:00")
HOUR = pd.Timedelta(hours=1)
DAY = pd.Timedelta(hours=24)


def _series(values: list[float], *, start: pd.Timestamp = START, step: pd.Timedelta = HOUR) -> pd.Series:
    """A series at `step` from `values`, a `NaN` being a step the record holds no reading for."""
    return pd.Series(values, index=pd.date_range(start, periods=len(values), freq=step), dtype=float)


def _event(series: pd.Series, first: int, last: int, *, step: pd.Timedelta = HOUR) -> Event:
    """The event spanning positions `first` to `last` of `series`, its end one step after its last stamp."""
    return Event(series.index[first], series.index[last] + step)


def _padded(values: list[float], *, before: int = 30, after: int = 30) -> tuple[pd.Series, int]:
    """`values` on a record padded with dry steps either side, and the position the event's first step sits at."""
    return _series([0.0] * before + values + [0.0] * after), before


def test_the_window_of_a_short_rain_event_reads_the_shower_beside_it_and_records_the_omitted_depth():
    """A 10-hour event of 10 then nine 1s with a 0.3 mm shower the hour before reads (19 + 0.3) / 24, omitting 0.3 mm."""
    record, first = _padded([10.0] + [1.0] * 9)
    record.iloc[first - 1] = 0.3
    event = _event(record, first, first + 9)

    result = event_statistics(record, (event,), [DAY], variable="rain", aggregation="mean")
    mean, depth = StatisticKey("window_mean", DAY), StatisticKey("window_depth", DAY)

    assert result.value(event.start, mean) == pytest.approx((19 + 0.3) / 24)
    assert result.value(event.start, depth) == pytest.approx(19.3)
    assert result.omitted_depth(event.start, mean) == pytest.approx(0.3)
    assert result.omitted_depth(event.start, depth) == pytest.approx(0.3)


def test_the_same_event_without_the_shower_omits_no_depth_and_is_read_further_from_the_record():
    """Without the shower the statistic is 19 / 24 and the omitted depth is zero."""
    record, first = _padded([10.0] + [1.0] * 9)
    event = _event(record, first, first + 9)

    result = event_statistics(record, (event,), [DAY], variable="rain", aggregation="mean")
    mean = StatisticKey("window_mean", DAY)

    assert result.value(event.start, mean) == pytest.approx(19 / 24)
    assert result.omitted_depth(event.start, mean) == pytest.approx(0.0)


def test_a_window_spanning_a_short_event_ends_with_the_event_and_starts_the_series_one_step_later():
    """The window that spans the event ends at the event's end, and its time step is that right edge."""
    record, first = _padded([10.0] + [1.0] * 9)
    event = _event(record, first, first + 9)

    result = event_statistics(record, (event,), [DAY], variable="rain", aggregation="mean")

    assert result.step(event.start, StatisticKey("window_mean", DAY)) == event.end


def test_an_event_longer_than_the_duration_keeps_a_full_window_inside_it_and_records_no_omitted_depth():
    """A 30-hour event of 10 then twenty-nine 1s reads 33 / 24, and a flat one of 2 reads 2.0."""
    rising, first = _padded([10.0] + [1.0] * 29)
    long_event = _event(rising, first, first + 29)

    result = event_statistics(rising, (long_event,), [DAY], variable="rain", aggregation="mean")
    mean = StatisticKey("window_mean", DAY)

    assert result.value(long_event.start, mean) == pytest.approx(33 / 24)
    assert result.omitted_depth(long_event.start, mean) is None

    flat, flat_first = _padded([2.0] * 30)
    flat_event = _event(flat, flat_first, flat_first + 29)
    flat_result = event_statistics(flat, (flat_event,), [DAY], variable="rain", aggregation="mean")

    assert flat_result.value(flat_event.start, mean) == pytest.approx(2.0)
    assert flat_result.omitted_depth(flat_event.start, mean) is None


def test_the_legacy_side_reads_the_partial_window_at_the_event_start_and_returns_ten():
    """The pre-refactor side returns 10.0 for both the 10-hour and the 30-hour event, and 2.0 for the flat one."""
    for values, expected in (([10.0] + [1.0] * 9, 10.0), ([10.0] + [1.0] * 29, 10.0), ([2.0] * 30, 2.0)):
        series = _series(values)
        series.name = "mm_per_hour"
        result = legacy_event_statistics(series, None, [DAY], variable="rain", aggregation="mean")

        assert result.value("mm_per_hour", StatisticKey("trailing_mean", DAY)) == pytest.approx(expected)


def test_a_window_holding_a_missing_step_is_undefined_and_the_same_event_without_the_gap_is_defined():
    """A candidate window holding a step with no reading has no total to compare, so the statistic is undefined."""
    record, first = _padded([2.0] * 10)
    event = _event(record, first, first + 9)
    gapped = record.copy()
    gapped.iloc[first + 3] = float("nan")

    undefined = event_statistics(gapped, (event,), [DAY], variable="rain", aggregation="mean")
    defined = event_statistics(record, (event,), [DAY], variable="rain", aggregation="mean")
    mean = StatisticKey("window_mean", DAY)

    assert undefined.value(event.start, mean) is None
    assert undefined.step(event.start, mean) is None
    assert StatisticKey("peak") not in undefined.undefined(event.start)
    assert set(undefined.undefined(event.start)) == set(undefined.keys) - {StatisticKey("peak")}
    assert defined.value(event.start, mean) == pytest.approx(20 / 24)
    assert defined.undefined(event.start) == ()


def test_a_trailing_statistic_whose_window_holds_a_missing_step_is_undefined():
    """The trailing statistic is undefined where its window holds a gap, and defined over the same event without one."""
    record, first = _padded([3.0] * 12)
    event = _event(record, first, first + 11)
    gapped = record.copy()
    gapped.iloc[first + 6] = float("nan")
    key = StatisticKey("trailing_mean", pd.Timedelta(hours=4))

    assert event_statistics(record, (event,), [pd.Timedelta(hours=4)], variable="surge", aggregation="mean").value(
        event.start, key
    ) == pytest.approx(3.0)
    assert (
        event_statistics(gapped, (event,), [pd.Timedelta(hours=4)], variable="surge", aggregation="mean").value(
            event.start, key
        )
        is None
    )


def test_the_trailing_statistic_of_a_short_event_reads_the_record_before_it():
    """A trailing window ends inside the event and reaches back over the record, so a short event states one."""
    record, first = _padded([1.0] * 6 + [4.0] * 6)
    event = _event(record, first, first + 11)
    short_event = _event(record, first + 6, first + 9)
    key = StatisticKey("trailing_mean", pd.Timedelta(hours=6))

    result = event_statistics(
        record, (event, short_event), [pd.Timedelta(hours=6)], variable="surge", aggregation="mean"
    )

    assert result.value(event.start, key) == pytest.approx(4.0)
    assert result.step(event.start, key) == event.end
    assert result.value(short_event.start, key) == pytest.approx(18 / 6)
    assert result.step(short_event.start, key) == short_event.end


def test_of_two_equal_windows_the_time_step_is_the_earliest_ones_right_edge():
    """Two windows that tie for the largest total are read at the earlier one, whose right edge is the statistic's step."""
    record, first = _padded([2.0] * 20)
    event = _event(record, first, first + 19)
    four_hours = pd.Timedelta(hours=4)

    result = event_statistics(record, (event,), [four_hours], variable="rain", aggregation="mean")

    assert result.step(event.start, StatisticKey("window_mean", four_hours)) == event.start + four_hours


def test_require_whole_steps_refuses_ninety_minutes_over_an_hour_and_accepts_two_hours():
    """A duration holding a part of a step names no window of steps, and the refusal names both durations."""
    with pytest.raises(DurationStepError) as refusal:
        require_whole_steps([pd.Timedelta(minutes=90)], HOUR)

    assert "90min" in str(refusal.value) and "1h" in str(refusal.value)
    require_whole_steps([pd.Timedelta(hours=2)], HOUR)


def test_event_statistics_refuses_a_duration_that_is_not_a_whole_number_of_the_series_steps():
    """The entry point asks the question before any window is read, so a 90-minute duration over an hourly series raises."""
    record, first = _padded([2.0] * 5)
    event = _event(record, first, first + 4)

    with pytest.raises(DurationStepError):
        event_statistics(record, (event,), [pd.Timedelta(minutes=90)], variable="rain", aggregation="mean")


def test_a_statistic_key_states_its_text_form_and_parses_it_back():
    """`trailing_mean@24h` reads as a name and a duration, `peak` alone reads the one-step statistic, and the rest is refused."""
    assert StatisticKey.parse("trailing_mean@24h") == StatisticKey("trailing_mean", DAY)
    assert str(StatisticKey("trailing_mean", DAY)) == "trailing_mean@24h"
    assert str(StatisticKey.parse("peak")) == "peak"
    assert str(StatisticKey("window_mean", pd.Timedelta(minutes=90))) == "window_mean@90min"

    for refused in ("tm@24h", "trailing_mean", "peak@1h"):
        with pytest.raises(ValueError) as refusal:
            StatisticKey.parse(refused)

        assert refused in str(refusal.value), refused


def test_a_name_outside_the_closed_set_and_a_duration_a_name_cannot_hold_are_refused():
    """A key names one of four statistics, and only a window or trailing statistic carries a duration."""
    with pytest.raises(ValueError):
        StatisticKey("trailing_max", DAY)
    with pytest.raises(ValueError):
        StatisticKey("peak", DAY)
    with pytest.raises(ValueError):
        StatisticKey("window_mean")


def test_the_current_side_refuses_the_maximum_aggregation_where_the_legacy_side_accepts_it():
    """`event_statistics` offers a mean over a window, and refuses `max` with the error that names the side's own."""
    record, first = _padded([2.0] * 5)
    event = _event(record, first, first + 4)

    with pytest.raises(UnofferedAggregationError) as refusal:
        event_statistics(record, (event,), [HOUR], variable="rain", aggregation="max")

    assert "max" in str(refusal.value)
    assert legacy_event_statistics(
        _series([2.0] * 5).rename("mm_per_hour"), None, [HOUR], variable="rain", aggregation="max"
    )


def test_the_legacy_side_rebuilds_the_single_event_table_its_lift_runs_with_the_maximum_aggregation():
    """The single-event frame's table holds one row labelled by its column, ten columns, and the peak at one stamp."""
    frame = pd.DataFrame({"surge_ft": [0.5, 3.073, 1.2]}, index=pd.date_range(START, periods=3, freq=HOUR))

    result = legacy_event_statistics(frame, None, [HOUR, DAY], variable="surge", aggregation="max")

    assert result.events == ("surge_ft",)
    assert [str(key) for key in result.keys] == ["trailing_mean@1h", "trailing_mean@24h"]
    for key in result.keys:
        assert result.value("surge_ft", key) == pytest.approx(3.073)
        assert result.step("surge_ft", key) == START + HOUR


def test_the_legacy_side_reads_its_event_labels_and_stamps_from_the_frames_own_index_levels():
    """A per-event frame's labels are its event level's, in sorted order, and its time steps are the stamps of its maxima."""
    index = pd.MultiIndex.from_product([[2, 1], pd.date_range(START, periods=2, freq=HOUR)], names=["event_id", "when"])
    frame = pd.Series([1.0, 5.0, 2.0, 9.0], index=index, name="mm_per_hour")

    result = legacy_event_statistics(frame, None, [HOUR], variable="rain", aggregation="mean")

    assert result.events == (1, 2)
    assert result.value(1, StatisticKey("trailing_mean", HOUR)) == pytest.approx(9.0)
    assert result.value(2, StatisticKey("trailing_mean", HOUR)) == pytest.approx(5.0)
    assert result.step(1, StatisticKey("trailing_mean", HOUR)) == START + HOUR


def test_the_peak_is_the_events_largest_reading_at_the_right_edge_of_its_earliest_step():
    """The one-step statistic is the event's largest reading, and a step it holds no reading for is skipped."""
    record, first = _padded([1.0, 7.0, 7.0, float("nan"), 2.0])
    event = _event(record, first, first + 4)

    result = event_statistics(record, (event,), [HOUR], variable="surge", aggregation="mean")
    peak = StatisticKey("peak")

    assert result.value(event.start, peak) == pytest.approx(7.0)
    assert result.step(event.start, peak) == record.index[first + 1] + HOUR


def test_a_surge_result_holds_no_window_depth_and_a_rain_result_holds_one():
    """Each variable states the window names it offers, and a key it does not offer is absent from its result."""
    record, first = _padded([2.0] * 5)
    event = _event(record, first, first + 4)

    rain = event_statistics(record, (event,), [HOUR], variable="rain", aggregation="mean")
    surge = event_statistics(record, (event,), [HOUR], variable="surge", aggregation="mean")

    assert StatisticKey("window_depth", HOUR) in rain.keys
    assert StatisticKey("window_depth", HOUR) not in surge.keys
    with pytest.raises(KeyError):
        surge.value(event.start, StatisticKey("window_depth", HOUR))


def test_the_event_set_refuses_an_event_the_record_does_not_state_and_a_repeated_duration():
    """An event outside the series and a duration stated twice are refusals rather than a silently empty statistic."""
    record, first = _padded([2.0] * 5)
    event = _event(record, first, first + 4)
    outside = Event(START - DAY, START - DAY + HOUR)

    with pytest.raises(ValueError):
        event_statistics(record, (event, outside), [HOUR], variable="rain", aggregation="mean")
    with pytest.raises(ValueError):
        event_statistics(record, (event,), [HOUR, HOUR], variable="rain", aggregation="mean")


def test_a_statistic_set_refuses_records_that_miss_one_of_its_events_or_keys():
    """An `EventStatistics` states one statistic for each event and key, so a missing entry cannot be read as undefined."""
    key = StatisticKey("peak")
    with pytest.raises(ValueError):
        EventStatistics(variable="rain", aggregation="mean", keys=(key,), events=(1,), records={})


def test_the_pair_is_registered_with_both_sides_and_the_declared_count_equals_the_registry():
    """The pair joins the registry, the declared count equals the registered pairs, and each side answers for its name.

    The registry fills as the modules carrying a `pair_side` declaration are imported, so the modules the scan finds are
    imported here: a check that read the registry without them would compare the count with whichever pairs the other
    tests of this session happened to import.
    """
    package = Path(pairs.__file__).resolve().parent
    scan = pair_scan.scan_pairs(package)
    for name in pair_scan.scanned_modules(scan, package):
        importlib.import_module(name)

    assert len(pairs.registered_pairs()) == pairs.EXPECTED_PAIR_COUNT
    assert set(pairs.registered_pairs()[PAIR]) == set(pairs.SIDES)
    assert dispatch.function_for(PAIR, dispatch.SideSelection()) is event_statistics
    assert dispatch.function_for(PAIR, dispatch.SideSelection(default_side="pre_refactor")) is legacy_event_statistics


def test_the_two_sides_of_the_pair_take_one_argument_list():
    """Both sides take the series, the spans, the durations and the two named arguments, as the pair's contract states."""
    assert list(inspect.signature(event_statistics).parameters) == list(
        inspect.signature(legacy_event_statistics).parameters
    )


def test_the_ledger_holds_the_statistics_pair_and_names_each_departure_the_contract_lists():
    """The pair's ledger entry diverges and names the window, the partial window, the omitted depth and the undefined statistic."""
    ledger = tomllib.loads((ROOT / "src" / "multidriver_swg" / "divergence_ledger.toml").read_text(encoding="utf-8"))
    (entry,) = [entry for entry in ledger["pair"] if entry["id"] == PAIR]

    assert entry["diverges"] is True
    for departure in ("per-event window", "partial window", "omitted depth", "undefined statistic"):
        assert departure in entry["changed"], departure
    assert entry["why"].strip() and entry["judged_correct_when"].strip()


def test_the_chart_draws_a_bar_per_year_labelled_and_captioned_with_the_selection():
    """The chart draws one bar per year of start instants, labels the axes, and captions the count, years, rate and threshold."""
    starts = pd.Series(pd.to_datetime(["2020-03-01", "2020-07-01", "2021-01-02"]), name="rain_event_start")
    record = _series([1.0] * 24, start=pd.Timestamp("2020-01-01"))

    figure = annual_events_figure(starts, record, 55.0, 1.5, units="mm")
    axes = figure.axes[0]

    assert [bar.get_height() for bar in axes.patches] == [2.0, 1.0]
    assert [tick.get_text() for tick in axes.get_xticklabels()] == ["2020", "2021"]
    assert axes.get_xlabel() == "rain_event_start"
    assert axes.get_ylabel() == "N events"
    (caption,) = [text.get_text() for text in figure.texts]
    assert caption.startswith("The 3 largest events were selected from 1 years of data")
    assert "an arrival rate of 1.50 storms per year." in caption
    assert "is 55.0 mm" in caption


def test_the_chart_titles_the_figure_only_when_a_title_is_given():
    """A caller that gives a title gets it as the figure's text, and one that gives none gets no title."""
    starts = pd.Series(pd.to_datetime(["2020-03-01"]), name="rain_event_start")
    record = _series([1.0] * 4, start=pd.Timestamp("2020-01-01"))

    titled = annual_events_figure(starts, record, 55.0, 1.5, title="Rain events")
    untitled = annual_events_figure(starts, record, 55.0, 1.5)

    assert [text.get_text() for text in titled.texts][-1] == "Rain events"
    assert len(untitled.texts) == 1


def _imports(path: Path) -> set[str]:
    """Every module `path` imports, by name."""
    names: set[str] = set()
    for node in ast.walk(ast.parse(path.read_text())):
        if isinstance(node, ast.Import):
            names.update(alias.name for alias in node.names)
        elif isinstance(node, ast.ImportFrom):
            names.add(node.module or "")
    return names


def test_the_statistics_module_draws_a_figure_without_the_global_pyplot_state():
    """The chart is built on a figure of its own, so the module imports `matplotlib.figure` and never `pyplot`."""
    names = _imports(SOURCE / "statistics.py")

    assert "matplotlib.figure" in names
    assert not [name for name in names if name.startswith("matplotlib.pyplot")]


FAMILY = next(iter(FAMILY_VOCABULARY))
CHAIN = ChainSpec().steps
WINDOWED = ("trailing_mean", "window_depth", "window_mean")
NS_HOUR = 3_600_000_000_000
TIMEDELTA_MAX_NS = 9_223_372_036_854_775_807


def _all_keys() -> list[StatisticKey]:
    """Every closed name over durations in hours, minutes, seconds and the sub-second units, `peak` once."""
    durations = [
        pd.Timedelta(hours=24),
        pd.Timedelta(hours=1),
        pd.Timedelta(minutes=6),
        pd.Timedelta(seconds=90),
        pd.Timedelta(milliseconds=500),
        pd.Timedelta(milliseconds=250),
        pd.Timedelta(milliseconds=1500),
        pd.Timedelta(microseconds=7),
        pd.Timedelta(NS_HOUR + 1, unit="ns"),
        pd.Timedelta(1, unit="ns"),
    ]
    return [StatisticKey("peak")] + [StatisticKey(name, duration) for name in WINDOWED for duration in durations]


def test_every_statistic_key_renders_a_segment_the_fit_identifier_admits_and_parses_back_to_the_key():
    """A key's segment passes `FitIdentifier` bare and under both variable prefixes, and `from_segment` returns the key.

    Class: NEW CAPABILITY -- killed by a segment that keeps the `@` or the ISO `.`, which the charset refuses, and by a
    reader that returns a different duration.
    """
    for key in _all_keys():
        segment = key.segment
        for published in (segment, f"rain_{segment}", f"surge_{segment}"):
            assert FitIdentifier("rain", published, FAMILY, CHAIN).statistic == published
        assert StatisticKey.from_segment(segment) == key
    assert StatisticKey("trailing_mean", "24h").segment == "trailing_mean_24h"
    assert StatisticKey("trailing_mean", "500ms").segment == "trailing_mean_500ms"
    assert StatisticKey("window_depth", "1500ms").segment == "window_depth_1500ms"
    assert StatisticKey("window_mean", pd.Timedelta(NS_HOUR + 1, unit="ns")).segment == "window_mean_3600000000001ns"
    assert StatisticKey("peak").segment == "peak"


def test_no_two_distinct_keys_share_a_segment_and_the_at_text_reads_the_same_ladder():
    """Distinct keys publish distinct segments, and the `@` text states the sub-second duration as `500ms`, not ISO."""
    keys = _all_keys()
    assert len({key.segment for key in keys}) == len(keys)
    half_second = StatisticKey("trailing_mean", pd.Timedelta(milliseconds=500))
    assert str(half_second) == "trailing_mean@500ms"
    assert StatisticKey.parse(str(half_second)) == half_second


@pytest.mark.parametrize(
    "nanoseconds",
    [9_007_199_254_740_992, 9_007_199_254_740_993, TIMEDELTA_MAX_NS, 9_223_372_036 * 1_000_000_000],
)
def test_the_keys_at_the_top_of_the_nanosecond_range_round_trip_exactly_through_the_segment_and_the_at_text(
    nanoseconds,
):
    """Adjacent keys past 2**53 ns, `Timedelta.max` and the coarse key at 9223372036 s each read back as themselves.

    Class: PRECISION -- killed by a decoder that reads the count through a float, which merges 2**53 and 2**53 + 1 and
    refuses `Timedelta.max`.
    """
    key = StatisticKey("window_mean", pd.Timedelta(nanoseconds, unit="ns"))
    assert key.duration is not None and key.duration.value == nanoseconds
    assert StatisticKey.from_segment(key.segment).duration.value == nanoseconds
    assert StatisticKey.parse(str(key)).duration.value == nanoseconds
    assert StatisticKey.from_segment(key.segment) == key
    assert StatisticKey.parse(str(key)) == key


def test_a_segment_duration_past_the_longest_a_key_holds_is_refused_naming_the_text():
    """`9223372037s` is one second past `Timedelta.max`: refused through the segment and the `@` text, naming it."""
    with pytest.raises(ConfigurationError, match="window_mean_9223372037s"):
        StatisticKey.from_segment("window_mean_9223372037s")
    with pytest.raises(ConfigurationError, match="trailing_mean@9223372037s"):
        StatisticKey.parse("trailing_mean@9223372037s")


def test_a_segment_key_built_from_a_coarse_timedelta_holds_nanoseconds_and_one_past_the_range_refuses():
    """A seconds-resolution or microsecond-resolution Timedelta inside the range constructs, and one past it refuses."""
    seconds = pd.Timedelta(np.timedelta64(9_223_372_036, "s"))
    days = pd.Timedelta(datetime.timedelta(days=106_751))
    for built, expected in ((seconds, "window_mean_9223372036s"), (days, "window_mean_2562024h")):
        key = StatisticKey("window_mean", built)
        assert key.duration is not None and key.duration.unit == "ns"
        assert key.duration == built
        assert key.segment == expected
        assert StatisticKey.from_segment(key.segment) == key
    for past in (
        pd.Timedelta(np.timedelta64(9_223_372_037, "s")),
        pd.Timedelta(datetime.timedelta(days=106_752)),
    ):
        with pytest.raises(ValueError, match="longer than the longest duration a key holds"):
            StatisticKey("window_mean", past)


def test_configuration_text_still_parses_to_the_same_keys_beside_the_segment_form():
    """`24h`, `1 day` and the ISO form read to their keys, and the ISO half second publishes the canonical segment."""
    day = StatisticKey("trailing_mean", pd.Timedelta(hours=24))
    for text in ("trailing_mean@24h", "trailing_mean@1 day", "trailing_mean@P1D"):
        assert StatisticKey.parse(text) == day
    assert StatisticKey.parse("trailing_mean@P0DT0H0M0.5S").segment == "trailing_mean_500ms"


@pytest.mark.parametrize(
    "text",
    [
        "windowdepth_1h",
        "trailing_mean@24h",
        "",
        " peak",
        "trailing_mean",
        "trailing_mean_",
        "window_depth_0h",
        "peak_1h",
        "peak_",
        "trailing_mean_1.5h",
        "trailing_mean_24H",
        "trailing_mean_-1h",
        "trailing_mean_24",
        "trailing_mean_24h_x",
        "trailing_mean_24h\n",
    ],
)
def test_a_segment_naming_no_closed_name_or_no_canonical_duration_is_refused_naming_the_text(text):
    """Text that is not a canonical segment -- a trailing newline included -- is refused and named, never read.

    Class: INTERFACE -- killed by a decoder pattern whose `$` matches before a trailing newline, so that
    `trailing_mean_24h` followed by a newline reads as the key whose segment is `trailing_mean_24h`.
    """
    with pytest.raises(ConfigurationError) as caught:
        StatisticKey.from_segment(text)
    assert repr(text) in str(caught.value)


def test_the_at_text_refuses_a_trailing_newline_after_the_duration_as_the_segment_reader_does():
    """`pandas.Timedelta('24h' + newline)` refuses, so the `@` text did too; the decoder must not make it read."""
    with pytest.raises(ConfigurationError):
        StatisticKey.parse("trailing_mean@24h\n")


def test_a_window_depth_of_a_half_hour_record_is_the_readings_times_the_step():
    index = pd.date_range("2020-01-01", periods=6, freq="30min")
    series = pd.Series([0.0, 10.0, 10.0, 0.0, 0.0, 0.0], index=index)
    depth, mean = StatisticKey("window_depth", HOUR), StatisticKey("window_mean", HOUR)

    result = event_statistics(series, [Event(index[1], index[3])], [HOUR], variable="rain", aggregation="mean")

    assert (result.value(index[1], depth), result.value(index[1], mean)) == (10.0, 10.0)
