"""Independent tests of the event-level priority merge and its legacy pair.

Every expected value is written out by hand from the rule as the design states it (DR-8): the first source is kept, a
later event that overlaps no kept event is admitted, one that overlaps kept events replaces them only when it holds a
valid reading and none of them does, and every other later event is dropped. A kept event is never truncated.
"""

from __future__ import annotations

import ast
import tomllib
from pathlib import Path

import pandas as pd
import pytest

from multidriver_swg import dispatch, pairs
from multidriver_swg.observed_record_assembly import priority_merge
from multidriver_swg.observed_record_assembly.priority_merge import (
    MergeInputError,
    PrioritySource,
    merge_by_priority,
    merge_with_time_step_replacement,
)

ROOT = Path(__file__).resolve().parents[2]
PAIR = "observed-record-assembly.priority-merge"
BASE = pd.Timestamp("2020-01-01 00:00")
CURRENT = dispatch.SideSelection(default_side="current")
LEGACY = dispatch.SideSelection(default_side="pre_refactor")


def _at(hours: float) -> pd.Timestamp:
    return BASE + pd.Timedelta(hours=hours)


def _source(key: str, events: dict, *, legacy_columns: bool = False) -> PrioritySource:
    """One source from `{event_id: [(hour, value), ...]}`; the legacy columns are added for the legacy side."""
    series_rows, summary_rows = [], []
    for event_id, readings in events.items():
        for hour, value in readings:
            series_rows.append({"event_id": event_id, "date_time": _at(hour), "mm_per_hr": value})
        summary = {"event_id": event_id, "depth": float(event_id) * 10.0}
        if legacy_columns:
            summary["event_start"] = _at(min(hour for hour, _ in readings))
        summary_rows.append(summary)
    series, summaries = pd.DataFrame(series_rows), pd.DataFrame(summary_rows)
    if legacy_columns:
        series["rain_data_source"] = key
        summaries["rain_data_source"] = key
    return PrioritySource(key, summaries, series)


def _spans(merged) -> list[tuple[str, int, float, float]]:
    """(source, number, first hour, last hour) of each kept event, in the order of its number."""
    spans = []
    for number, rows in merged.series.groupby("event_id"):
        hours = (rows["date_time"] - BASE) / pd.Timedelta(hours=1)
        spans.append((rows["rain_data_source"].iloc[0], number, hours.min(), hours.max()))
    return spans


def test_the_first_source_is_kept_whole_even_when_it_holds_no_reading():
    merged = merge_by_priority([_source("a", {1: [(0, None), (1, None)], 2: [(5, 1.0), (6, 2.0)]})])
    assert _spans(merged) == [("a", 0, 0.0, 1.0), ("a", 1, 5.0, 6.0)]
    assert merged.events["event_id"].tolist() == [0, 1]
    assert merged.events["depth"].tolist() == [10.0, 20.0]


def test_a_later_event_that_overlaps_nothing_is_admitted_and_events_are_numbered_by_id_then_source():
    merged = merge_by_priority(
        [
            _source("a", {2: [(0, 1.0), (1, 1.0)]}),
            _source("b", {1: [(10, 1.0), (11, 1.0)], 2: [(20, None), (21, None)]}),
        ]
    )
    # a no-reading event overlapping nothing is still admitted; order is (event id, source): (1, b), (2, a), (2, b)
    assert _spans(merged) == [("b", 0, 10.0, 11.0), ("a", 1, 0.0, 1.0), ("b", 2, 20.0, 21.0)]
    assert merged.series["rain_data_source"].map(type).eq(str).all()
    assert merged.events["rain_data_source"].tolist() == ["b", "a", "b"]
    assert merged.events["depth"].tolist() == [10.0, 20.0, 20.0]  # each summary row follows its own source's event


def test_a_later_event_is_dropped_when_the_kept_event_it_overlaps_holds_a_reading_anywhere_in_its_span():
    # the kept event reads only at hour 4; the later event spans 0..10 and reads everywhere, yet is dropped whole
    merged = merge_by_priority(
        [
            _source("a", {1: [(0, None), (4, 3.0), (8, None)]}),
            _source("b", {1: [(h, 1.0) for h in range(0, 11)]}),
        ]
    )
    assert _spans(merged) == [("a", 0, 0.0, 8.0)]
    assert len(merged.series) == 3  # the kept event keeps all three of its steps


def test_a_later_event_replaces_a_kept_event_with_no_reading_only_when_it_holds_a_reading():
    kept = {1: [(0, None), (2, None), (4, None)]}
    replaced = merge_by_priority([_source("a", kept), _source("b", {1: [(3, None), (5, 2.0)]})])
    assert _spans(replaced) == [("b", 0, 3.0, 5.0)]
    assert replaced.events["rain_data_source"].tolist() == ["b"]
    dropped = merge_by_priority([_source("a", kept), _source("b", {1: [(3, None), (5, None)]})])
    assert _spans(dropped) == [("a", 0, 0.0, 4.0)]


def test_two_spans_that_share_one_stamp_overlap_and_two_that_only_touch_in_time_do_not():
    kept = {1: [(0, None), (2, None)]}
    sharing = merge_by_priority([_source("a", kept), _source("b", {1: [(2, 1.0), (3, 1.0)]})])
    assert _spans(sharing) == [("b", 0, 2.0, 3.0)]  # stamp 2 is shared, so a reading replaces the empty kept event
    apart = merge_by_priority([_source("a", kept), _source("b", {1: [(2.5, 1.0), (3, 1.0)]})])
    assert _spans(apart) == [("a", 0, 0.0, 2.0), ("b", 1, 2.5, 3.0)]  # no shared stamp, both kept


def test_overlap_is_decided_on_span_not_on_shared_stamps_between_the_series():
    # the later event has no stamp at hour 5 but spans it: it overlaps the kept event that holds hour 5
    merged = merge_by_priority(
        [_source("a", {1: [(4, 1.0), (5, 1.0), (6, 1.0)]}), _source("b", {1: [(0, 1.0), (10, 1.0)]})]
    )
    assert _spans(merged) == [("a", 0, 4.0, 6.0)]


def test_one_later_event_replaces_every_empty_kept_event_it_overlaps():
    merged = merge_by_priority(
        [
            _source("a", {1: [(0, None), (1, None)], 2: [(5, None), (6, None)], 3: [(20, 1.0), (21, 1.0)]}),
            _source("b", {1: [(1, None), (5, 4.0)]}),
        ]
    )
    assert _spans(merged) == [("b", 0, 1.0, 5.0), ("a", 1, 20.0, 21.0)]
    assert merged.events["rain_data_source"].tolist() == ["b", "a"]


def test_a_replacement_needs_all_overlapped_kept_events_to_be_empty():
    merged = merge_by_priority(
        [
            _source("a", {1: [(0, None), (1, None)], 2: [(5, 1.0), (6, None)]}),
            _source("b", {1: [(1, 4.0), (5, 4.0)]}),
        ]
    )
    assert _spans(merged) == [("a", 0, 0.0, 1.0), ("a", 1, 5.0, 6.0)]
    assert set(merged.series["rain_data_source"]) == {"a"}
    assert len(merged.series) == 4


def test_a_third_source_is_tried_against_what_the_second_admitted_as_well_as_the_first():
    merged = merge_by_priority(
        [
            _source("a", {1: [(0, 1.0), (1, 1.0)]}),
            _source("b", {1: [(10, None), (11, None)]}),  # admitted: overlaps nothing
            _source("c", {1: [(10.5, 5.0), (12, 5.0)], 2: [(0.5, 5.0), (0.7, 5.0)]}),
        ]
    )
    # c's event 1 overlaps b's empty event and replaces it; c's event 2 overlaps a's reading event and is dropped
    assert sorted((span[0], span[2], span[3]) for span in _spans(merged)) == [("a", 0.0, 1.0), ("c", 10.5, 12.0)]


def test_the_events_of_one_source_do_not_decide_one_anothers_fate():
    # b1 replaces the empty kept event; b2 (no reading, overlapping that same kept event) is dropped on its own account
    merged = merge_by_priority(
        [
            _source("a", {1: [(0, None), (10, None)]}),
            _source("b", {1: [(1, 2.0), (2, 2.0)], 2: [(8, None), (9, None)]}),
        ]
    )
    assert [(span[0], span[2], span[3]) for span in _spans(merged)] == [("b", 1.0, 2.0)]


def test_no_kept_event_is_truncated_and_every_summary_row_describes_its_series():
    merged = merge_by_priority(
        [
            _source("a", {1: [(0, 1.0), (1, 1.0), (2, 1.0)], 2: [(10, None), (12, None)]}),
            _source("b", {1: [(2, 9.0), (3, 9.0)], 2: [(11, 9.0), (13, 9.0)], 3: [(30, 1.0), (31, 1.0)]}),
        ]
    )
    sizes = merged.series.groupby("event_id").size()
    by_source = {(row["rain_data_source"], row["depth"]): row["event_id"] for _, row in merged.events.iterrows()}
    # a1 (3 steps) kept whole, a2 replaced whole by b2 (2 steps), b3 admitted, b1 dropped
    assert sorted(sizes.tolist()) == [2, 2, 3]
    assert merged.events["event_id"].tolist() == sorted(set(merged.series["event_id"]))
    assert len(merged.events) == merged.series["event_id"].nunique() == 3
    for number, rows in merged.series.groupby("event_id"):
        row = merged.events[merged.events["event_id"] == number].iloc[0]
        assert row["rain_data_source"] == rows["rain_data_source"].iloc[0]
    assert by_source == {("a", 10.0): 0, ("b", 20.0): 1, ("b", 30.0): 2}


def test_each_kept_events_rows_keep_the_order_the_source_delivered_them_in():
    source = _source("a", {1: [(3, 1.0), (1, 1.0), (2, 1.0)]})
    merged = merge_by_priority([source])
    assert ((merged.series["date_time"] - BASE) / pd.Timedelta(hours=1)).tolist() == [3.0, 1.0, 2.0]


def test_the_summary_keeps_every_column_the_source_delivered():
    source = _source("a", {1: [(0, 1.0)]})
    source.events["extra"] = "kept"
    merged = merge_by_priority([source])
    assert set(source.events.columns) <= set(merged.events.columns)
    assert merged.events["extra"].tolist() == ["kept"]


def test_the_inputs_are_not_changed_by_the_merge():
    a, b = _source("a", {1: [(0, None), (1, None)]}), _source("b", {1: [(0, 1.0), (1, 1.0)]})
    before = [(a.events.copy(), a.series.copy()), (b.events.copy(), b.series.copy())]
    merge_by_priority([a, b])
    for source, (events, series) in zip((a, b), before, strict=True):
        pd.testing.assert_frame_equal(source.events, events)
        pd.testing.assert_frame_equal(source.series, series)


def test_the_source_and_value_columns_can_be_named_by_the_caller():
    a = _source("a", {1: [(0, 1.0), (1, 1.0)]})
    renamed = PrioritySource(a.product, a.events, a.series.rename(columns={"mm_per_hr": "level"}))
    merged = merge_by_priority([renamed], source_column="product", value_column="level")
    assert merged.series["product"].unique().tolist() == ["a"]
    assert merged.events["product"].tolist() == ["a"]


def test_a_product_key_that_is_not_text_is_carried_as_text():
    class Key:
        def __str__(self):
            return "key-text"

    a = _source("a", {1: [(0, 1.0)]})
    merged = merge_by_priority([PrioritySource(Key(), a.events, a.series)])
    assert merged.series["rain_data_source"].tolist() == ["key-text"]


# the six refusals (reviewer comment, no behaviour)


def test_no_source_is_refused():
    with pytest.raises(MergeInputError):
        merge_by_priority([])


def test_a_series_table_that_lacks_a_column_is_refused():
    a = _source("a", {1: [(0, 1.0)]})
    with pytest.raises(MergeInputError, match="date_time"):
        merge_by_priority([PrioritySource("a", a.events, a.series.drop(columns="date_time"))])


def test_a_summary_table_that_lacks_the_event_id_is_refused():
    a = _source("a", {1: [(0, 1.0)]})
    with pytest.raises(MergeInputError, match="event_id"):
        merge_by_priority([PrioritySource("a", a.events.drop(columns="event_id"), a.series)])


def test_a_repeated_product_key_is_refused():
    with pytest.raises(MergeInputError, match="more than one"):
        merge_by_priority([_source("a", {1: [(0, 1.0)]}), _source("a", {2: [(9, 1.0)]})])


def test_a_kept_event_with_no_summary_row_is_refused_and_so_is_one_with_two():
    a = _source("a", {1: [(0, 1.0)], 2: [(5, 1.0)]})
    with pytest.raises(MergeInputError, match="0 summary rows"):
        merge_by_priority([PrioritySource("a", a.events[a.events["event_id"] != 2], a.series)])
    with pytest.raises(MergeInputError, match="2 summary rows"):
        merge_by_priority([PrioritySource("a", pd.concat([a.events, a.events[a.events["event_id"] == 2]]), a.series)])


def test_a_summary_row_of_a_dropped_event_that_is_missing_is_not_an_error():
    a = _source("a", {1: [(0, 1.0), (4, 1.0)]})
    b = _source("b", {1: [(1, 1.0), (2, 1.0)]})
    merged = merge_by_priority([a, PrioritySource("b", b.events.iloc[0:0], b.series)])
    assert merged.events["rain_data_source"].tolist() == ["a"]


def test_sources_that_hold_no_event_are_refused_rather_than_merged_into_an_empty_table():
    empty = PrioritySource(
        "a", pd.DataFrame({"event_id": []}), pd.DataFrame({"event_id": [], "date_time": [], "mm_per_hr": []})
    )
    with pytest.raises(MergeInputError, match="no event"):
        merge_by_priority([empty])


def test_a_series_row_without_an_event_id_is_refused():
    a = _source("a", {1: [(0, 1.0), (1, 1.0)]})
    series = a.series.copy()
    series["event_id"] = series["event_id"].astype(float)
    series.loc[1, "event_id"] = float("nan")
    with pytest.raises(MergeInputError, match="no event id"):
        merge_by_priority([PrioritySource("a", a.events, series)])


def test_a_source_that_is_not_a_triple_or_a_table_is_refused():
    with pytest.raises(MergeInputError):
        merge_by_priority(["not a source"])  # type: ignore[list-item]
    with pytest.raises(MergeInputError, match="not a table"):
        merge_by_priority([PrioritySource("a", [1], _source("a", {1: [(0, 1.0)]}).series)])  # type: ignore[arg-type]


def test_the_legacy_side_does_not_read_product_keys_so_a_repeated_key_does_not_stop_it():
    a = _source("a", {1: [(0, 1.0), (1, 1.0)]}, legacy_columns=True)
    b = _source("b", {2: [(9, 1.0), (10, 1.0)]}, legacy_columns=True)
    merged = merge_with_time_step_replacement([a, PrioritySource("a", b.events, b.series)])  # the key of b repeats a's
    assert sorted(merged.events["rain_data_source"]) == ["a", "b"]


# --- the legacy side --------------------------------------------------------------------------------------------------


def test_the_legacy_side_replaces_the_time_steps_a_lower_event_spans_and_the_current_side_keeps_the_event_whole():
    higher = {1: [(0, None), (1, 3.0), (4, None), (5, 2.0)]}  # holds readings at hours 1 and 5
    lower = {1: [(2, 1.0), (3, 1.0)]}  # spans 2..3: no higher reading inside, so it is kept
    legacy_sources = [_source("a", higher, legacy_columns=True), _source("b", lower, legacy_columns=True)]
    legacy = merge_with_time_step_replacement(legacy_sources)
    # the lower event spans hour 2..3, which holds no higher stamp, so the legacy rule keeps both whole here
    assert sorted(legacy.series["rain_data_source"].value_counts().to_dict().items()) == [("a", 4), ("b", 2)]
    # now a lower event that spans a higher stamp holding no reading: the legacy rule deletes that stamp (truncation)
    lower_over_empty = {1: [(3.5, 1.0), (4.5, 1.0)]}  # spans the higher no-reading stamp at hour 4
    legacy = merge_with_time_step_replacement(
        [_source("a", higher, legacy_columns=True), _source("b", lower_over_empty, legacy_columns=True)]
    )
    assert legacy.series[legacy.series["rain_data_source"] == "a"].shape[0] == 3  # a lost its hour-4 step
    summary_a = legacy.events[legacy.events["rain_data_source"] == "a"].iloc[0]
    assert summary_a["event_start"] == _at(0)  # while its summary row still describes the original span
    current = merge_by_priority(
        [_source("a", higher, legacy_columns=True), _source("b", lower_over_empty, legacy_columns=True)]
    )
    # the current side: b overlaps a (a holds readings), so b is dropped and a keeps all four steps
    assert current.series["rain_data_source"].unique().tolist() == ["a"]
    assert len(current.series) == 4


def test_the_legacy_side_drops_a_lower_event_when_the_higher_set_holds_a_reading_inside_its_span():
    legacy = merge_with_time_step_replacement(
        [
            _source("a", {1: [(0, 1.0), (1.5, 1.0), (4, 1.0)]}, legacy_columns=True),
            _source("b", {1: [(1, 1.0), (2, 1.0)]}, legacy_columns=True),
        ]
    )
    assert legacy.series["rain_data_source"].unique().tolist() == ["a"]


def test_the_legacy_side_raises_where_the_legacy_code_exits_on_a_summary_that_is_not_found_once():
    a = _source("a", {1: [(0, 1.0), (1, 1.0)]}, legacy_columns=True)
    wrong_start = a.events.assign(event_start=_at(9))
    with pytest.raises(MergeInputError, match="0 corresponding summary rows"):
        merge_with_time_step_replacement([PrioritySource("a", wrong_start, a.series)])
    doubled = pd.concat([a.events, a.events], ignore_index=True)
    with pytest.raises(MergeInputError, match="2 corresponding summary rows"):
        merge_with_time_step_replacement([PrioritySource("a", doubled, a.series)])


def test_the_legacy_side_reads_the_source_of_each_row_from_the_source_column_and_not_the_product_key():
    a = _source("a", {1: [(0, 1.0), (1, 1.0)]}, legacy_columns=True)
    merged = merge_with_time_step_replacement([PrioritySource("some other key", a.events, a.series)])
    assert merged.series["rain_data_source"].unique().tolist() == ["a"]
    assert merged.events["rain_data_source"].tolist() == ["a"]


def test_the_legacy_side_requires_its_legacy_columns():
    a = _source("a", {1: [(0, 1.0)]})  # no source column or event_start
    with pytest.raises(MergeInputError):
        merge_with_time_step_replacement([a])


def test_inputs_with_no_overlap_give_the_legacy_result_up_to_the_numbering_of_events():
    sources = [
        _source("a", {1: [(0, 1.0), (1, 1.0)], 4: [(50, None), (51, 2.0)]}, legacy_columns=True),
        _source("b", {1: [(10, 1.0), (11, None)], 2: [(20, 2.0), (21, 2.0)]}, legacy_columns=True),
    ]
    legacy = merge_with_time_step_replacement(sources)
    current = merge_by_priority(sources)
    key = ["rain_data_source", "date_time"]
    left = legacy.series.sort_values(key).reset_index(drop=True)
    right = current.series.sort_values(key).reset_index(drop=True)
    pd.testing.assert_frame_equal(left.drop(columns="event_id"), right.drop(columns="event_id"), check_dtype=False)
    # the events group the same way under both numberings
    assert (
        left.groupby("event_id").size().sort_values().tolist()
        == right.groupby("event_id").size().sort_values().tolist()
    )
    assert sorted(legacy.events["depth"].astype(float)) == sorted(current.events["depth"].astype(float))


# --- the pair, the ledger and the package -----------------------------------------------------------------------------


def test_the_pair_is_registered_with_the_two_functions_and_counted():
    assert dispatch.function_for(PAIR, CURRENT) is merge_by_priority
    assert dispatch.function_for(PAIR, LEGACY) is merge_with_time_step_replacement
    assert PAIR in pairs.registered_pairs()
    ledger = tomllib.loads((ROOT / "src/multidriver_swg/divergence_ledger.toml").read_text())
    assert len(ledger["pair"]) == pairs.EXPECTED_PAIR_COUNT == 49


def test_the_ledger_has_one_diverging_entry_for_the_pair_naming_both_functions():
    ledger = tomllib.loads((ROOT / "src/multidriver_swg/divergence_ledger.toml").read_text())
    entries = [entry for entry in ledger["pair"] if entry["id"] == PAIR]
    assert len(entries) == 1
    (entry,) = entries
    assert entry["diverges"] is True
    assert entry["current"]["function"].endswith(":merge_by_priority")
    assert entry["pre_refactor"]["function"].endswith(":merge_with_time_step_replacement")
    for field in ("changed", "why", "judged_correct_when"):
        assert entry[field].strip()


def test_the_package_holds_no_call_that_ends_the_process():
    banned = {"exit", "_exit", "abort", "quit"}
    package = Path(priority_merge.__file__).resolve().parent
    for path in package.glob("*.py"):
        for node in ast.walk(ast.parse(path.read_text())):
            if isinstance(node, ast.Call):
                func = node.func
                name = func.attr if isinstance(func, ast.Attribute) else getattr(func, "id", None)
                assert name not in banned, f"{path.name}:{node.lineno} calls {name}"


def _source_at(product: str, label: str, stamp: pd.Timestamp) -> PrioritySource:
    keys = {"event_id": [0], "rain_data_source": [label]}
    return PrioritySource(
        product,
        pd.DataFrame({**keys, "event_start": [stamp]}),
        pd.DataFrame({**keys, "date_time": [stamp], "mm_per_hr": [1.0]}),
    )


def test_legacy_merge_preserves_each_series_and_summary_when_wrapper_keys_repeat():
    first = pd.Timestamp("2020-01-01")
    second = pd.Timestamp("2020-01-02")
    radar = _source_at("shared", "radar", first)
    grid = _source_at("shared", "grid", second)

    merged = merge_with_time_step_replacement([radar, grid])

    expected = {("radar", first), ("grid", second)}
    assert set(zip(merged.series["rain_data_source"], merged.series["date_time"], strict=True)) == expected
    assert set(zip(merged.events["rain_data_source"], merged.events["event_start"], strict=True)) == expected


@pytest.mark.parametrize(
    "grid_stamp",
    [pd.NaT, pd.Timestamp("2020-01-01", tz="UTC")],
    ids=["missing-timestamp", "incompatible-time-axis"],
)
def test_current_merge_raises_its_named_exception_for_an_unusable_event_span(grid_stamp):
    radar = _source_at("radar", "radar", pd.Timestamp("2020-01-01"))
    grid = _source_at("grid", "grid", grid_stamp)

    with pytest.raises(MergeInputError):
        merge_by_priority([radar, grid])


def test_current_merge_raises_its_named_exception_for_incomparable_kept_event_ids():
    radar = _source_at("radar", "radar", pd.Timestamp("2020-01-01"))
    grid = _source_at("grid", "grid", pd.Timestamp("2020-01-02"))
    grid = PrioritySource(grid.product, grid.events.assign(event_id="grid-0"), grid.series.assign(event_id="grid-0"))

    with pytest.raises(MergeInputError):
        merge_by_priority([radar, grid])
