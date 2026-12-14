"""Tests of the surge selection: its two sides, its two methods, its one entry point, its pair and its ledger entry.

Every record below is invented in the form the adaptor delivers one, an hourly index in feet, and every configuration is
invented in the form a run states one: a table per variable and the table of the method the run names. The pre-refactor
side is exercised on the same records, because what it promises here is that it runs under either stop rule and reads the
instance's own constants; the equivalence tests of the four legacy units it is the other side of check its events, its
derived threshold and its two charts against the stored legacy text.

The covered-day calendars are built by the observed-record assembly's own `product_calendar`, because the years an annual
count keeps its peaks over are that system's statement about a delivered product and not a series' row count.
"""

from __future__ import annotations

import inspect
import tomllib
from pathlib import Path
from typing import Any

import pandas as pd
import pytest

from multidriver_swg import dispatch, pairs
from multidriver_swg.combined_event_identification import (
    LEGACY_SURGE,
    RAIN_METHODS,
    SURGE_METHODS,
    AnnualCount,
    ConfigurationError,
    EventDefinitionConfiguration,
    LongEventTreatment,
    MissingStepTreatment,
    PeakKernelParameters,
    PeakThreshold,
    Selection,
    SelectionResult,
    UnknownMethodError,
    UnmatchedExclusionError,
    UnofferedStopRuleError,
    VariableDefinition,
    legacy_peak_selection,
    peak_kernel,
    read_configuration,
    select_surge_events,
    surge_histogram_figure,
    surge_selection_report,
)
from multidriver_swg.combined_event_identification.pairing import COMBINATION_RULES
from multidriver_swg.observed_record_assembly.calendar import product_calendar
from tests.combined_event_identification.test_configuration import COMMENSURABILITY_ROUTES, COMMENSURABILITY_TABLE

ROOT = Path(__file__).resolve().parents[2]
PAIR = "combined-event-identification.surge-peak-kernel"
HOUR = pd.Timedelta(hours=1)
START = pd.Timestamp("2020-01-01 00:00")
PEAK = "peak"  # the statistic both surge methods read, spelled as its text form


def _series(values: list[float | None]) -> pd.Series:
    """One hourly surge record holding `values`, in feet, with `None` for a step the record omits."""
    index = pd.date_range(START, periods=len(values), freq=HOUR, name="date_time")
    return pd.Series(values, index=index, name="surge_ft")


def _three_events() -> pd.Series:
    """A ten-day record holding three isolated surges whose peaks are 3.0, 4.0 and 2.0 feet."""
    values: list[float | None] = [0.0] * 240
    values[10], values[11], values[12] = 2.9, 3.0, 2.8
    values[60], values[61], values[62] = 3.9, 4.0, 3.8
    values[120], values[121], values[122] = 1.9, 2.0, 1.8
    return _series(values)


def _definition(**changes: Any) -> VariableDefinition:
    """The surge definition these records are read under, with any field replaced by `changes`."""
    fields: dict[str, Any] = {
        "variable": "surge",
        "separation": pd.Timedelta("12h"),
        "inactive_level": 0.0,
        "long_event": LongEventTreatment.NONE,
        "long_event_length": None,
        "missing_step": MissingStepTreatment.INACTIVE,
    }
    fields.update(changes)
    return VariableDefinition(**fields)


def _surge_table(**changes: Any) -> dict[str, Any]:
    """The four keys every surge table states, with any key replaced by `changes`."""
    table: dict[str, Any] = {
        "separation": "12h",
        "inactive_level": 0.0,
        "long_event": {"treatment": "none"},
        "missing_step": "inactive",
    }
    table.update(changes)
    return table


def _rain_table() -> dict[str, Any]:
    """The rain table, which states no method and is read exactly as the earlier changes read it."""
    return {
        "separation": "1h",
        "inactive_level": 0.0,
        "long_event": {"treatment": "none"},
        "missing_step": "legacy",
    }


def _peak_threshold_table(threshold: float = 2.5) -> dict[str, Any]:
    """A `peak_threshold` table stating the level the events' peaks must reach."""
    return {"threshold": threshold}


def _annual_rate_table(events_per_year: float = 1.0) -> dict[str, Any]:
    """An `annual_rate` table stating the number of events per year of covered record."""
    return {"events_per_year": events_per_year}


def _configuration(surge: dict[str, Any]) -> EventDefinitionConfiguration:
    """A complete configuration read against the two real registries."""
    document: dict[str, Any] = {"rain": _rain_table(), "surge": surge}
    return read_configuration(
        {"combination": {"rule": "time_step_overlap"}, "commensurability": COMMENSURABILITY_TABLE, **document},
        rain_methods=RAIN_METHODS,
        surge_methods=SURGE_METHODS,
        combination_rules=COMBINATION_RULES,
        **COMMENSURABILITY_ROUTES,
    )


def _named(
    method: str, methods: dict[str, Any], *, exclusions: dict[str, Any] | None = None, **changes: Any
) -> EventDefinitionConfiguration:
    """The configuration a run states: the surge method it names, its tables, its exclusions and any table key replaced."""
    document: dict[str, Any] = {"rain": _rain_table(), "surge": _surge_table(method=method, methods=methods, **changes)}
    if exclusions is not None:
        document["exclusions"] = exclusions
    return read_configuration(
        {"combination": {"rule": "time_step_overlap"}, "commensurability": COMMENSURABILITY_TABLE, **document},
        rain_methods=RAIN_METHODS,
        surge_methods=SURGE_METHODS,
        combination_rules=COMBINATION_RULES,
        **COMMENSURABILITY_ROUTES,
    )


def _selected(
    series: pd.Series,
    *,
    method: str = "peak_threshold",
    methods: dict[str, Any] | None = None,
    exclusions: dict[str, Any] | None = None,
    product: str = "gauge",
    **inputs: Any,
) -> Selection:
    """The surge selection of `series` under the configuration these arguments state, on the current side."""
    tables = methods if methods is not None else {"peak_threshold": _peak_threshold_table()}
    configuration = _named(method, tables, exclusions=exclusions)
    return select_surge_events(series, configuration, product, dispatch.SideSelection(), **inputs)


def _covered_calendar(days: int) -> pd.Series:
    """The covered-day calendar of a product holding a reading on each of `days` days."""
    index = pd.date_range("2019-01-01", periods=days, freq="D")
    return product_calendar(pd.DataFrame({"surge_ft": 1.0}, index=index), ("surge_ft",))


def _equal_peaks() -> pd.Series:
    """A ten-day record holding three isolated one-step surges whose peaks are all 4.0 feet."""
    values: list[float | None] = [0.0] * 240
    for at in (10, 60, 120):
        values[at] = 4.0
    return _series(values)


def _peaks() -> pd.Series:
    """The events' peaks as the legacy summary column states them, named for the chart's x axis."""
    return pd.Series(
        [3.0, 4.0, 2.0], index=pd.date_range(START + 10 * HOUR, periods=3, freq="40h"), name="max_surge_ft"
    )


def _starts() -> pd.Series:
    """The events' start instants as the legacy summary column states them."""
    return pd.Series([START + 10 * HOUR, START + 60 * HOUR, START + 120 * HOUR], name="surge_event_start")


def test_the_peak_threshold_keeps_every_event_whose_peak_reaches_its_level():
    """One pair of the peak against the level: the 3.0 ft and 4.0 ft surges are kept and the 2.0 ft one is not."""
    selection = _selected(_three_events(), methods={"peak_threshold": _peak_threshold_table(2.5)})

    assert isinstance(selection, Selection)
    assert [start for _, start, _ in selection.result.events] == [START + 10 * HOUR, START + 60 * HOUR]
    assert selection.result.method == "peak_threshold"
    assert selection.result.criterion.threshold == 2.5
    assert selection.kept == tuple(identifier for identifier, _, _ in selection.result.events)
    for label in selection.result.statistics.events:
        peak = selection.result.statistics.value(label, selection.result.statistics.keys[0])
        assert peak is not None and peak >= 2.5


def test_the_annual_count_keeps_the_largest_peaks_the_covered_years_state():
    """One event per year over two covered years keeps two events, and the criterion states the smaller of their peaks."""
    calendar = _covered_calendar(731)
    selection = _selected(
        _three_events(),
        method="annual_rate",
        methods={"annual_rate": _annual_rate_table(1.0)},
        calendar=calendar,
    )

    assert selection.result.method == "annual_rate"
    assert len(selection.result.events) == 2
    assert selection.result.criterion.threshold == 3.0
    assert selection.result.covered_years == pytest.approx(731 / 365.25)
    assert selection.result.realized_rate == pytest.approx(2 / (731 / 365.25))


def test_the_annual_count_keeps_one_event_when_its_rate_and_years_round_to_none():
    """A fifth of an event per year over two covered years rounds to no event, and the count keeps one."""
    calendar = _covered_calendar(731)
    selection = _selected(
        _three_events(),
        method="annual_rate",
        methods={"annual_rate": _annual_rate_table(0.2)},
        calendar=calendar,
    )

    assert len(selection.result.events) == 1
    assert selection.result.criterion.threshold == 4.0
    assert [start for _, start, _ in selection.result.events] == [START + 60 * HOUR]


def test_an_annual_count_keeps_exactly_its_number_when_two_peaks_are_equal():
    """Three events peaking at the same level and a count of two: the two earliest are kept, not all three.

    The pair the count states is the level it stopped at, and every event tied with that level reaches it, so the
    number is enforced where the events are chosen: the record's own order breaks the tie.
    """
    calendar = _covered_calendar(731)
    selection = _selected(
        _equal_peaks(),
        method="annual_rate",
        methods={"annual_rate": _annual_rate_table(1.0)},
        calendar=calendar,
    )

    assert len(selection.result.events) == 2
    assert [start for _, start, _ in selection.result.events] == [START + 10 * HOUR, START + 60 * HOUR]
    assert selection.result.criterion.threshold == 4.0
    assert selection.result.realized_rate == pytest.approx(2 / (731 / 365.25))


def test_a_calendar_covering_no_day_is_refused_by_name():
    """A calendar whose days are all uncovered states no record length, and the count says so rather than dividing by it."""
    calendar = _covered_calendar(10)
    calendar[:] = False

    with pytest.raises(ConfigurationError) as refusal:
        _selected(
            _three_events(),
            method="annual_rate",
            methods={"annual_rate": _annual_rate_table(1.0)},
            calendar=calendar,
        )

    assert "covered" in str(refusal.value)


def test_a_peak_threshold_run_at_the_annual_counts_level_keeps_the_same_events():
    """The level the count came to a stop at selects, under the other method, exactly the events the count kept."""
    calendar = _covered_calendar(731)
    counted = _selected(
        _three_events(),
        method="annual_rate",
        methods={"annual_rate": _annual_rate_table(1.0)},
        calendar=calendar,
    )
    level = counted.result.criterion.threshold
    thresholded = _selected(_three_events(), methods={"peak_threshold": _peak_threshold_table(level)})

    assert [identifier for identifier, _, _ in thresholded.result.events] == [
        identifier for identifier, _, _ in counted.result.events
    ]


def test_a_configuration_naming_no_surge_method_is_refused_by_the_entry_point():
    """A run that names no surge method has no method to look up, and the selection says so rather than selecting."""
    configuration = _configuration(_surge_table())
    assert configuration.surge_method is None

    with pytest.raises(UnknownMethodError):
        select_surge_events(_three_events(), configuration, "gauge", dispatch.SideSelection())


def test_a_configuration_naming_one_surge_method_and_stating_the_other_rule_is_refused():
    """A method is its stop rule, so a table stating the other rule's key under the named method is refused by name."""
    configuration = _named("peak_threshold", {"peak_threshold": _annual_rate_table(2.0)})

    with pytest.raises(UnofferedStopRuleError) as refusal:
        select_surge_events(_three_events(), configuration, "gauge", dispatch.SideSelection())

    assert "peak_threshold" in str(refusal.value)
    assert "AnnualCount" in str(refusal.value)


def test_a_configuration_naming_one_surge_method_and_holding_another_methods_table_is_refused():
    """A method named with no table of its own states no parameters, and the reader names the table it does not hold."""
    with pytest.raises(ConfigurationError) as refusal:
        _named("annual_rate", {"peak_threshold": _peak_threshold_table()})

    assert "surge.methods.annual_rate" in str(refusal.value)


def test_an_input_the_named_method_does_not_read_is_refused():
    """A calendar is the annual count's, so the threshold method refuses it rather than dropping a live setting."""
    with pytest.raises(ValueError) as refusal:
        _selected(_three_events(), calendar=_covered_calendar(30))

    assert "calendar" in str(refusal.value)


def test_an_annual_count_stating_no_calendar_is_refused_rather_than_counted_from_the_rows():
    """The covered years are a calendar's, and a run that states the rate alone is refused instead of reading rows."""
    with pytest.raises(ConfigurationError) as refusal:
        _selected(
            _three_events(),
            method="annual_rate",
            methods={"annual_rate": _annual_rate_table(1.0)},
        )

    assert "calendar" in str(refusal.value)


def test_a_listed_identifier_excludes_its_event_and_states_why():
    """The listed event is omitted from the kept set and its reason is stated, and no other event is touched."""
    plain = _selected(_three_events())
    listed = plain.result.events[1][0]
    excluded = _selected(_three_events(), exclusions={"events": [listed]})

    assert excluded.kept == (plain.result.events[0][0],)
    assert excluded.report.exclusions.reason(listed) == "listed"
    assert [identifier for identifier, _, _ in excluded.result.events] == [
        identifier for identifier, _, _ in plain.result.events
    ]


def test_an_identifier_naming_no_selected_event_is_refused():
    """A listed exclusion no selected event carries is refused, naming the identifier and the events there are."""
    with pytest.raises(UnmatchedExclusionError) as refusal:
        _selected(_three_events(), exclusions={"events": ["surge:gauge:2020-01-03T00:00:00"]})

    assert "surge:gauge:2020-01-03T00:00:00" in str(refusal.value)


def _measured_pair() -> pd.Series:
    """Two isolated surges, the second holding one step the record states no reading for.

    The first event's widened span lies inside the record and holds a reading at every step; the second's holds the gap
    inside the event itself, so it is the one a percent-missing threshold can exclude.
    """
    values: list[float | None] = [0.0] * 300
    values[40], values[41], values[42] = 2.9, 3.0, 2.8
    values[150], values[152] = 3.9, 3.8
    values[151] = None
    return _series(values)


def test_a_percent_missing_threshold_excludes_the_event_whose_span_is_more_missing():
    """An event whose widened span holds a gap is excluded at a threshold below its fraction, and kept with none stated."""
    series = _measured_pair()
    kept = _selected(series)
    excluded = _selected(series, exclusions={"percent_missing": 2})

    assert len(kept.kept) == 2
    assert len(excluded.kept) == 1
    (removed,) = excluded.report.exclusions.excluded()
    assert excluded.report.exclusions.reason(removed) == "percent-missing"
    assert excluded.report.measure(removed).percent > 2
    assert excluded.report.measure(excluded.kept[0]).percent == 0


def test_the_surge_method_keys_are_read_into_the_methods_own_parameters():
    """The method a run names and its table are one statement, and the rule the table states is the parameters' own."""
    threshold_run = _named("peak_threshold", {"peak_threshold": _peak_threshold_table(2.5)})
    count_run = _named("annual_rate", {"annual_rate": _annual_rate_table(1.0)})

    assert threshold_run.surge_method == "peak_threshold"
    threshold_parameters = threshold_run.surge_method_parameters["peak_threshold"]
    assert isinstance(threshold_parameters, PeakKernelParameters)
    assert threshold_parameters.stop_rule == PeakThreshold(2.5)
    assert [str(key) for key in threshold_parameters.statistics_keys()] == [PEAK]

    assert count_run.surge_method == "annual_rate"
    count_parameters = count_run.surge_method_parameters["annual_rate"]
    assert isinstance(count_parameters, PeakKernelParameters)
    assert isinstance(count_parameters.stop_rule, AnnualCount)
    assert count_parameters.stop_rule.events_per_year == 1.0
    assert count_parameters.stop_rule.calendar is None


@pytest.mark.parametrize(
    ("table", "message"),
    [
        ({}, "neither key"),
        ({"threshold": 2.5, "events_per_year": 2.0}, "both stated"),
        ({"level": 2.5}, "outside the closed key set"),
    ],
)
def test_a_surge_method_table_is_refused_by_the_key_path_it_cannot_read(table: dict[str, Any], message: str) -> None:
    """A table with no stop rule, one with both and one with an unknown key are each refused by their dotted path."""
    with pytest.raises(ConfigurationError) as refusal:
        _named("peak_threshold", {"peak_threshold": table})

    assert message in str(refusal.value)
    assert "surge.methods.peak_threshold" in str(refusal.value)


def test_the_legacy_side_runs_under_either_stop_rule_and_reads_the_instance_constants():
    """The pre-refactor side offers both rules, and states its two instance values rather than a configuration's."""
    series = _three_events()
    definition = _definition()
    threshold_run = legacy_peak_selection(
        series, definition, PeakKernelParameters(stop_rule=PeakThreshold(2.5)), product="gauge"
    )
    count_run = legacy_peak_selection(
        series, definition, PeakKernelParameters(stop_rule=AnnualCount(40.0)), product="gauge"
    )

    for result in (threshold_run, count_run):
        assert isinstance(result, SelectionResult)
        assert result.events
        assert result.realized_rate is not None and result.realized_rate > 0
        assert result.covered_years is not None
    assert threshold_run.criterion.threshold == 3.0
    assert len(threshold_run.events) == 2
    assert LEGACY_SURGE.event_limit_level == 2.0
    assert LEGACY_SURGE.max_event_duration == pd.Timedelta(48, "hours")


def test_the_current_side_refuses_a_parameter_object_of_another_type():
    """The side reads the parameters its registration declares, and a value of another type is refused by name."""
    with pytest.raises(ValueError):
        peak_kernel(_three_events(), _definition(), object(), product="gauge")


def test_the_histogram_states_the_threshold_the_years_and_the_rate_it_was_handed():
    """The chart's caption is the legacy chart's, and its x axis is the column the peaks were read from."""
    series = _three_events()
    figure = surge_histogram_figure(_peaks(), series, 2.5, 2.4)

    captions = [text.get_text() for text in figure.texts]
    assert captions[0].startswith("Surge threshold for event selection: 2.50 ft")
    assert "n_events = 3" in captions[0]
    assert "Events per year = 2.40" in captions[0]
    assert figure.axes[0].get_xlabel() == "max_surge_ft"


def test_the_report_draws_both_charts_and_computes_the_two_rates():
    """The report charts the peaks and the starts it was handed and divides the record length by the events."""
    series = _three_events()
    report = surge_selection_report(_peaks(), _starts(), series, 2.5, 2.4, title="Surge Events")

    assert report.event_count == 3
    assert report.step == HOUR
    assert report.record_length == len(series.dropna().index) * HOUR
    assert report.rate == 2.4
    assert report.return_rate_n_per_year == pytest.approx(
        365 / ((report.record_length / report.event_count) / pd.Timedelta(1, "D"))
    )
    assert report.histogram.axes[0].get_xlabel() == "max_surge_ft"
    assert report.annual.axes[0].get_ylabel() == "N events"
    assert [text.get_text() for text in report.annual.texts][-1] == "Surge Events"


def test_the_report_refuses_an_empty_selection():
    """A report over no event states no rate, and the refusal says so rather than dividing by none."""
    series = _three_events()
    with pytest.raises(ValueError):
        surge_selection_report(
            pd.Series([], dtype=float, name="max_surge_ft"),
            pd.Series([], dtype="datetime64[ns]", name="surge_event_start"),
            series,
            2.5,
            2.4,
        )


def test_the_pair_is_registered_with_both_sides_and_each_surge_method_is_held_once():
    """The surge pair joins the registry, the declared count covers the registry, and each surge method is held by name once.

    The count is stated against the registry and not as a literal, because every system that registers a pair raises
    `EXPECTED_PAIR_COUNT` in its own change and a literal here would go stale with each of them. It is a bound and not an
    equality because the registry fills at import: this module imports only the pairs it needs, and the tests that import
    every module state the equality.
    """
    assert len(pairs.registered_pairs()) <= pairs.EXPECTED_PAIR_COUNT
    assert PAIR in pairs.registered_pairs()
    assert set(pairs.registered_pairs()[PAIR]) == set(pairs.SIDES)
    assert dispatch.function_for(PAIR, dispatch.SideSelection()) is peak_kernel
    assert dispatch.function_for(PAIR, dispatch.SideSelection(default_side="pre_refactor")) is legacy_peak_selection
    names = SURGE_METHODS.names()
    assert "peak_threshold" in names
    assert "annual_rate" in names
    assert len(names) == len(set(names))
    assert SURGE_METHODS.pair("peak_threshold") == PAIR
    assert SURGE_METHODS.pair("annual_rate") == PAIR


def test_the_two_sides_of_the_pair_take_one_argument_list():
    """Both sides take the series, the definition, the parameters, the product and the inputs a method names."""
    assert list(inspect.signature(peak_kernel).parameters) == list(inspect.signature(legacy_peak_selection).parameters)


def test_the_ledger_holds_the_surge_pair_and_names_each_departure_the_contract_lists():
    """The pair's entry diverges and names the independence rule, the gap, the long event and the covered years."""
    ledger = tomllib.loads((ROOT / "src" / "multidriver_swg" / "divergence_ledger.toml").read_text(encoding="utf-8"))
    entries = [entry for entry in ledger["pair"] if entry["id"] == PAIR]
    assert len(entries) == 1

    (entry,) = entries
    assert entry["diverges"] is True
    for departure in ("independence rule", "missing-step reading", "long-event cut", "covered years"):
        assert departure in entry["changed"], departure
    assert entry["why"].strip()
    assert entry["judged_correct_when"].strip()
