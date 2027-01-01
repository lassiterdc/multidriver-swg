"""Equivalence test of the pre-refactor event set through the whole rules chain (T-12, DR-9).

The test chains the three steps the design names, on the legacy observed record the legacy final selection read
(the committed synthetic fixtures `rain_mrms`, `rain_aorc`, `rain_ncei` and `wlevels_6min`):

1. the pre-refactor per-source composition selects every product's events;
2. the legacy priority merge, loaded from its hash-checked stored text by
   `load_combine_dataset_according_to_priority`, combines the per-product rain event sets by source priority;
3. the pre-refactor assembled composition publishes the event set from the observed record the merge's two tables
   and the per-source surge selection state.

The resulting event set is compared over values with the stored legacy event set: the stored reference values of
the legacy final rain-event selection (`_b2_event_selection.py:273-324`) and the legacy final surge-event selection
(`_b2_event_selection.py:553-568`). The priority merge keeps the preferred radar rainfall's rows, and every one of
its rows is compared, including a row a lower-priority source's event overlaps; no overlap row is dropped.

`RULINGS` records the register sites the legacy pairing cell reaches through its bare-name calls.
"""

from __future__ import annotations

import math
from pathlib import Path
from typing import Any

import pandas as pd
import pytest

from multidriver_swg.combined_event_identification import RAIN_METHODS, SURGE_METHODS, read_configuration, rules
from multidriver_swg.combined_event_identification.pairing import COMBINATION_RULES
from multidriver_swg.combined_event_identification.source_documents import (
    CombinedEventEntry,
    ObservedRecordMerged,
    PreSelectionDocument,
    SelectedPayload,
    SeriesDocument,
)
from multidriver_swg.dispatch import SideSelection, function_for
from multidriver_swg.event_frequency_assessment.artifact import ExceedanceFits
from multidriver_swg.pairs import PRE_REFACTOR
from tests.combined_event_identification.test_configuration import COMMENSURABILITY_ROUTES, COMMENSURABILITY_TABLE
from tests.correspondence import fixtures, value_codec
from tests.lifts.observed_record_assembly import load_combine_dataset_according_to_priority

REPO_ROOT = Path(__file__).resolve().parents[2]
STORE = REPO_ROOT / "tests/correspondence/reference_values/combined_event_identification"
RECORD = "legacy-observed-record"
RAIN_PRODUCTS = ("mrms", "aorc", "ncei_hrly")
SURGE_PRODUCT = "6min_surge_data"
DURATIONS = ("1h", "4h", "8h", "16h", "24h")
STATISTICS_PAIR = "combined-event-identification.event-statistics"

RULINGS = {
    "_utils.py:1540-1577": {1563: "OBLIGED"},
    "_utils.py:1613-1785": {1633: "OBLIGED", 1765: "OBLIGED"},
}


def _sources(series: pd.Series, unit: str) -> SeriesDocument:
    """The series document of one fixture series on its regular grid, missing readings stated as null."""
    step = pd.Series(series.index.diff()).dropna().mode().iloc[0]
    grid = pd.date_range(series.index.min(), series.index.max(), freq=step)
    values = tuple(None if pd.isna(value) else float(value) for value in series.reindex(grid).to_numpy())
    return SeriesDocument(start=grid[0], step=step, unit=unit, values=values)


def _pre_selection() -> PreSelectionDocument:
    """The pre-selection document of the legacy observed record's four product fixtures."""
    rain = {
        "mrms": fixtures.load("combined_event_identification", "rain_mrms"),
        "aorc": fixtures.load("combined_event_identification", "rain_aorc"),
        "ncei_hrly": fixtures.load("combined_event_identification", "rain_ncei"),
    }
    water_level = fixtures.load("combined_event_identification", "wlevels_6min")
    days = tuple(sorted(pd.Series(rain["mrms"].index.date).unique()))
    return PreSelectionDocument(
        rain={product: _sources(series, "mm/hr") for product, series in rain.items()},
        surge={SURGE_PRODUCT: _sources(water_level["surge_ft"], "ft")},
        covered_day_calendar=days,
        rainfall_day_calendar=days,
        water_level_day_calendar=days,
    )


def _configuration():
    """The configuration the legacy final selection cells state, read against the real registries."""
    document: dict[str, Any] = {
        "rain": {
            "separation": "12h",
            "inactive_level": 0.0,
            "long_event": {"treatment": "cut", "length": "48h"},
            "missing_step": "legacy",
            "method": "single_duration",
            "methods": {"single_duration": {"threshold_duration": "12h", "threshold": 55.0}},
        },
        "surge": {
            "separation": "12h",
            "inactive_level": 0.0,
            "long_event": {"treatment": "none"},
            "missing_step": "inactive",
            "method": "peak_threshold",
            "methods": {"peak_threshold": {"threshold": 2.5}},
        },
        "combination": {"rule": "surge_peak_within"},
        "commensurability": COMMENSURABILITY_TABLE,
    }
    return read_configuration(
        document,
        rain_methods=RAIN_METHODS,
        surge_methods=SURGE_METHODS,
        combination_rules=COMBINATION_RULES,
        **COMMENSURABILITY_ROUTES,
    )


def _legacy_tables(entry: Any, series: pd.Series, product: str, step: pd.Timedelta):
    """The two legacy frames of one rain product's selected events, as the priority merge reads them.

    The end of an event entry is the instant its last step ends, and the legacy summary's `event_start` and the
    time series' stamps run from the event's first stamp to its last one; `event_key` carries the entry's own
    identifier through the merge so the entry a merged row came from is read back without renumbering by value.
    """
    summary_rows = []
    series_rows = []
    for number, event in enumerate(entry.events, start=1):
        window = series.loc[event.start : event.end - step]
        summary_rows.append(
            {
                "event_id": number,
                "event_start": event.start,
                "rain_data_source": product,
                "event_key": event.event_id,
            }
        )
        for stamp, value in window.items():
            series_rows.append(
                {
                    "event_id": number,
                    "date_time": stamp,
                    "mm_per_hr": value,
                    "rain_data_source": product,
                }
            )
    return pd.DataFrame(summary_rows), pd.DataFrame(series_rows)


def _stored_rows(stem: str, prefix: str) -> list[dict[str, Any]]:
    """The rows of one stored legacy reference table, each row a mapping from column name to value."""
    dataset = value_codec.decode((STORE / f"{stem}.npz").read_bytes())
    marker = f"{prefix}__"
    columns = {
        name.split("__", 1)[1]: dataset[name].to_numpy() for name in dataset.data_vars if name.startswith(marker)
    }
    rows = len(next(iter(columns.values())))
    return [{column: values[row] for column, values in columns.items()} for row in range(rows)]


def _mean_columns(
    series: pd.Series,
    events: list[tuple[int, pd.Timestamp, pd.Timestamp]],
    name: str,
    variable: str,
) -> dict[int, dict[str, Any]]:
    """The legacy per-duration mean columns of the given events, keyed by each event's stored numeric id."""
    frames = []
    for identifier, start, end in events:
        frame = series.loc[start:end].rename(name).to_frame()
        frame.index = pd.MultiIndex.from_arrays(
            [[identifier] * len(frame), frame.index], names=["event_id", "date_time"]
        )
        frames.append(frame)
    statistics = function_for(STATISTICS_PAIR, SideSelection(default_side=PRE_REFACTOR))(
        pd.concat(frames)[name], None, DURATIONS, variable=variable, aggregation="mean"
    )
    rows: dict[int, dict[str, Any]] = {}
    for label in statistics.events:
        row: dict[str, Any] = {}
        for key in statistics.keys:
            hours = key.duration / pd.Timedelta(hours=1)
            stem = f"max_{int(hours) if float(hours).is_integer() else hours}hr_mean_{name}"
            row[stem] = statistics.value(label, key)
            row[f"{stem}_tstep"] = statistics.step(label, key)
        rows[int(label)] = row
    return rows


def _close(left: Any, right: Any) -> bool:
    """Whether two values are equal, floating-point values agreeing to one part in a billion."""
    if isinstance(left, float) or isinstance(right, float):
        return math.isclose(float(left), float(right), rel_tol=1e-9, abs_tol=0.0)
    return left == right


def _check_rain_events(event_set, pre_selection: PreSelectionDocument, step: pd.Timedelta) -> None:
    """Compare the event set's rain events over values with the stored legacy radar rain-event set."""
    stored = _stored_rows("_b2_event_selection.py_273-324", "mrms_summary")
    stored_by_start = {pd.Timestamp(row["rain_event_start"]): row for row in stored}
    events = [event for event in event_set.events if event.event_class == "rain"]
    assert len(events) == len(stored) == 7
    series = pre_selection.rain["mrms"].to_series()
    assert {pd.Timestamp(event.start) for event in events} == set(stored_by_start)
    matched = []
    for event in events:
        start = pd.Timestamp(event.start)
        end = pd.Timestamp(event.end)
        row = stored_by_start[start]
        assert event.product == row["rain_data_source"] == "mrms"
        assert end - step == pd.Timestamp(row["rain_event_end"])
        assert end - step - start == pd.Timedelta(row["duration"])
        window = series.loc[start : end - step]
        assert _close(event.statistics["peak"], row["max_mm_per_hour"])
        assert _close(float(window.fillna(0.0).sum() * (step / pd.Timedelta(hours=1))), row["depth_mm"])
        assert _close(float(window.mean()), row["mean_mm_per_hr"])
        assert _close(float(window.max()), row["max_mm_per_hour"])
        assert window.idxmax() == pd.Timestamp(row["max_intensity_tstep"])
        matched.append((int(row["event_id"]), start, end - step))
    legacy_means = _mean_columns(series, matched, "mm_per_hour", "rain")
    for identifier, start, _ in matched:
        row = stored_by_start[start]
        for column, value in legacy_means[identifier].items():
            assert _close(value, row[column]), (start, column)


def _check_surge_events(event_set, pre_selection: PreSelectionDocument, step: pd.Timedelta) -> None:
    """Compare the event set's surge events over values with the stored legacy six-minute surge-event set."""
    stored = _stored_rows("_b2_event_selection.py_553-568", "summaries")
    stored_by_start = {pd.Timestamp(row["surge_event_start"]): row for row in stored}
    events = [event for event in event_set.events if event.event_class == "surge"]
    assert len(events) == len(stored) == 5
    series = pre_selection.surge[SURGE_PRODUCT].to_series()
    assert {pd.Timestamp(event.start) for event in events} == set(stored_by_start)
    matched = []
    for event in events:
        start = pd.Timestamp(event.start)
        end = pd.Timestamp(event.end)
        row = stored_by_start[start]
        assert event.product == row["wlevel_data_source"] == SURGE_PRODUCT
        assert end - step == pd.Timestamp(row["surge_event_end"])
        assert end - step - start == pd.Timedelta(row["duration"])
        window = series.loc[start : end - step]
        assert _close(event.statistics["peak"], row["max_surge_ft"])
        assert window.idxmax() == pd.Timestamp(row["max_surge_tstep"])
        matched.append((int(row["surge_event_id"]), start, end - step))
    legacy_means = _mean_columns(series, matched, "surge_ft", "surge")
    for identifier, start, _ in matched:
        row = stored_by_start[start]
        for column, value in legacy_means[identifier].items():
            assert _close(value, row[column]), (start, column)


@pytest.mark.equivalence(
    unit="_b2_event_selection.py:588-617", part="event-set-chain", system="combined-event-identification"
)
def test_a_pre_refactor_run_reproduces_the_stored_legacy_event_set() -> None:
    """The chained event set equals the stored legacy event set over values, all overlap rows included."""
    pre_selection = _pre_selection()
    configuration = _configuration()
    side = SideSelection(default_side=PRE_REFACTOR)

    per_source = rules.compose_per_source_event_sets(pre_selection, configuration, side)

    step = pd.Timedelta(minutes=6)
    rain_series = {product: pre_selection.rain[product].to_series() for product in RAIN_PRODUCTS}
    legacy_inputs = {
        product: _legacy_tables(per_source.rain[product], rain_series[product], product, step)
        for product in RAIN_PRODUCTS
    }
    summaries = [legacy_inputs[product][0] for product in RAIN_PRODUCTS]
    series_tables = [legacy_inputs[product][1] for product in RAIN_PRODUCTS]
    merge = load_combine_dataset_according_to_priority()
    merged_series, merged_summaries = merge("rain_data_source", series_tables, "mm_per_hr", summaries)

    rain_lookup = {
        event.event_id: (product, event) for product, entry in per_source.rain.items() for event in entry.events
    }
    preferred = per_source.rain["mrms"].events
    overlapping = [
        event
        for event in preferred
        if any(
            event.start < other.end and other.start < event.end
            for product in ("aorc", "ncei_hrly")
            for other in per_source.rain[product].events
        )
    ]
    assert overlapping
    assert set(merged_summaries["event_key"]) == {event.event_id for event in preferred}
    series_by_event = {int(identifier): rows for identifier, rows in merged_series.groupby("event_id")}
    merged_rain_entries = []
    merged_rain_events = []
    for _, row in merged_summaries.iterrows():
        product, event = rain_lookup[row["event_key"]]
        assert row["rain_data_source"] == product
        rows = series_by_event[int(row["event_id"])]
        assert pd.Timestamp(row["event_start"]) == pd.Timestamp(rows["date_time"].min())
        assert pd.Timestamp(rows["date_time"].max()) + step == event.end
        merged_rain_entries.append(
            CombinedEventEntry(
                event_id=event.event_id,
                event_type="rain",
                start=event.start,
                end=event.end,
                rain_events=(event.event_id,),
                surge_events=(),
                rain_statistics=dict(event.statistics),
                surge_statistics={},
                product=product,
            )
        )
        merged_rain_events.append(event)

    surge_entry = per_source.surge[SURGE_PRODUCT]
    surge_combined = [
        CombinedEventEntry(
            event_id=event.event_id,
            event_type="surge",
            start=event.start,
            end=event.end,
            rain_events=(),
            surge_events=(event.event_id,),
            rain_statistics={},
            surge_statistics=dict(event.statistics),
            product=SURGE_PRODUCT,
        )
        for event in surge_entry.events
    ]
    observed_record = ObservedRecordMerged(
        rain_series=pre_selection.rain["mrms"],
        surge_series=pre_selection.surge[SURGE_PRODUCT],
        selected_events={
            "rain": SelectedPayload(criterion=per_source.rain["mrms"].criterion, events=tuple(merged_rain_events)),
            "surge": SelectedPayload(criterion=surge_entry.criterion, events=surge_entry.events),
        },
        merged_events=(*merged_rain_entries, *surge_combined),
    )
    event_set = rules.compose_event_set(
        observed_record,
        RECORD,
        configuration,
        side,
        ExceedanceFits(record=RECORD, fits={}),
    )

    assert len(event_set.events) == len(merged_rain_events) + len(surge_entry.events)
    assert {event.event_class for event in event_set.events} == {"rain", "surge"}
    assert merged_series["rain_data_source"].nunique() == 1
    assert len(merged_rain_events) == 7
    _check_rain_events(event_set, pre_selection, step)
    _check_surge_events(event_set, pre_selection, step)
