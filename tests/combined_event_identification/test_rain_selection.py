"""Tests of the rain selection: its two sides, its one entry point, the pair it registers and the ledger entry it carries.

Every record below is invented in the form the adaptor delivers one, an hourly index in millimetres per hour, and every
configuration is invented in the form a run states one: a table per variable and the table of the method the run names.
The pre-refactor side is exercised on the same records, because what it promises here is that it runs under either stop
rule and reads the instance's own constants; the equivalence tests of the two legacy units it is the other side of check
its events against the stored legacy text.
"""

from __future__ import annotations

import importlib
import inspect
import tomllib
from pathlib import Path
from typing import Any

import pandas as pd
import pytest

from multidriver_swg import dispatch, pairs
from multidriver_swg.combined_event_identification import (
    LEGACY_RAIN,
    RAIN_METHODS,
    DurationStepError,
    EventDefinitionConfiguration,
    LongEventTreatment,
    MissingStepTreatment,
    Selection,
    SelectionResult,
    SingleDurationParameters,
    TargetCount,
    Threshold,
    UnknownMethodError,
    UnofferedStopRuleError,
    VariableDefinition,
    legacy_single_duration,
    read_configuration,
    select_rain_events,
    single_duration,
)
from multidriver_swg.combined_event_identification.pairing import COMBINATION_RULES
from tests.combined_event_identification.test_configuration import COMMENSURABILITY_ROUTES, COMMENSURABILITY_TABLE
from tests.correspondence import pair_scan

ROOT = Path(__file__).resolve().parents[2]
PAIR = "combined-event-identification.rain-single-duration"
HOUR = pd.Timedelta(hours=1)
START = pd.Timestamp("2020-01-01 00:00")


def _series(values: list[float | None]) -> pd.Series:
    """One hourly rain record holding `values`, in millimetres per hour, with `None` for a step the record omits."""
    index = pd.date_range(START, periods=len(values), freq=HOUR, name="date_time")
    return pd.Series(values, index=index, name="mm_per_hr")


def _surge_table() -> dict[str, Any]:
    """The surge table, which states no method and is read exactly as the earlier changes read it."""
    return {
        "separation": "12h",
        "inactive_level": 0.0,
        "long_event": {"treatment": "none"},
        "missing_step": "inactive",
    }


def _rain_definition() -> dict[str, Any]:
    """The four keys every rain table states, without the method keys."""
    return {
        "separation": "1h",
        "inactive_level": 0.0,
        "long_event": {"treatment": "none"},
        "missing_step": "legacy",
    }


def _threshold_method(duration: str = "24h", threshold: float = 1.0) -> dict[str, Any]:
    """A `single_duration` table stating a threshold over one window."""
    return {"threshold_duration": duration, "threshold": threshold}


def _rain_table(**changes: Any) -> dict[str, Any]:
    """The rain table a threshold run states, with any key replaced by `changes`."""
    table = _rain_definition()
    table.update(method="single_duration", methods={"single_duration": _threshold_method()})
    table.update(changes)
    return table


def _configuration(rain: dict[str, Any] | None = None, **extra: Any) -> EventDefinitionConfiguration:
    """A complete configuration read against the real rain registry, with any top-level table replaced by `extra`."""
    document: dict[str, Any] = {"rain": _rain_table() if rain is None else rain, "surge": _surge_table()}
    document.update(extra)
    return read_configuration(
        {"combination": {"rule": "time_step_overlap"}, "commensurability": COMMENSURABILITY_TABLE, **document},
        rain_methods=RAIN_METHODS,
        surge_methods={},
        combination_rules=COMBINATION_RULES,
        **COMMENSURABILITY_ROUTES,
    )


def _selected(
    series: pd.Series, *, product: str = "radar", rain: dict[str, Any] | None = None, **extra: Any
) -> Selection:
    """The rain selection of `series` under the configuration these arguments state, on the current side."""
    return select_rain_events(series, _configuration(rain, **extra), product, dispatch.SideSelection())


def _two_bursts() -> pd.Series:
    """The 96-hour record of two 10 mm storms 14 hours apart, which the criterion names."""
    values: list[float | None] = [0.0] * 96
    values[24] = 10.0
    values[38] = 10.0
    return _series(values)


def _measured_pair() -> pd.Series:
    """One hourly record holding an eighteen-step event and an eight-step one, each with one missing step before it.

    The first event's widened span holds twenty steps and one of them is missing, which is five percent; the second's
    holds ten and one is missing, which is ten percent. Each missing step lies outside its event, so every event's own
    window is read on a record that states every step of it.
    """
    values: list[float | None] = [0.0] * 200
    values[9] = None
    for hour in range(10, 28):
        values[hour] = 1.0
    values[99] = None
    for hour in range(100, 108):
        values[hour] = 1.0
    return _series(values)


def _definition(**changes: Any) -> VariableDefinition:
    """The rain definition these records are read under, with any field replaced by `changes`."""
    fields: dict[str, Any] = {
        "variable": "rain",
        "separation": pd.Timedelta("12h"),
        "inactive_level": 0.0,
        "long_event": LongEventTreatment.NONE,
        "long_event_length": None,
        "missing_step": MissingStepTreatment.LEGACY,
    }
    fields.update(changes)
    return VariableDefinition(**fields)


def test_the_two_burst_record_keeps_both_events_and_no_kept_event_is_below_the_threshold():
    """Two 10 mm storms 14 hours apart at a 24-hour window and a 15 mm threshold: both are kept, and neither is under."""
    rain = _rain_table(separation="12h", methods={"single_duration": _threshold_method("24h", 15.0)})
    configuration = _configuration(rain)

    result = single_duration(
        _two_bursts(),
        configuration.rain,
        configuration.rain_method_parameters["single_duration"],
        product="radar",
    )

    assert isinstance(result, SelectionResult)
    assert [start for _, start, _ in result.events] == [START + 24 * HOUR, START + 38 * HOUR]
    key = next(key for key in result.statistics.keys if key.name == "window_depth")
    for label in result.statistics.events:
        depth = result.statistics.value(label, key)
        assert depth is not None and depth >= 15.0, (label, depth)


def test_a_kept_event_is_one_the_independence_rule_found_and_not_one_a_removal_step_left():
    """A storm below the threshold is not kept, and the storm beside it is not moved by the one that was refused."""
    values: list[float | None] = [0.0] * 96
    values[10] = 10.0
    values[24] = 0.5
    rain = _rain_table(methods={"single_duration": _threshold_method("1h", 5.0)})

    selection = _selected(_series(values), rain=rain)

    assert [start for _, start, _ in selection.result.events] == [START + 10 * HOUR]
    assert selection.kept == (selection.result.events[0][0],)


def test_the_current_side_refuses_a_target_count_naming_the_rule_and_the_side():
    """A count of events per year is the pre-refactor side's rule, and the current side refuses it by name."""
    parameters = SingleDurationParameters(threshold_duration=pd.Timedelta("24h"), stop_rule=TargetCount(60.0))

    with pytest.raises(UnofferedStopRuleError) as refusal:
        single_duration(_two_bursts(), _configuration().rain, parameters, product="radar")

    assert "TargetCount" in str(refusal.value)
    assert "current rain side" in str(refusal.value)


def test_the_legacy_side_runs_under_either_stop_rule_and_reads_the_instance_constants():
    """The pre-refactor side offers both rules, and states its two instance values rather than a configuration's."""
    series = _two_bursts()
    definition = _definition()
    threshold_run = legacy_single_duration(
        series,
        definition,
        SingleDurationParameters(threshold_duration=pd.Timedelta("12h"), stop_rule=Threshold(55.0)),
        product="radar",
    )
    count_run = legacy_single_duration(
        series,
        definition,
        SingleDurationParameters(threshold_duration=pd.Timedelta("12h"), stop_rule=TargetCount(60.0)),
        product="radar",
    )

    for result in (threshold_run, count_run):
        assert isinstance(result, SelectionResult)
        assert result.events
        assert result.realized_rate is not None and result.realized_rate > 0
        assert result.covered_years is not None
    assert threshold_run.criterion.threshold == 55.0
    assert LEGACY_RAIN.max_stream_length == pd.Timedelta(48, "hours")
    assert LEGACY_RAIN.assign_zero_to_missing is True


def test_a_configuration_naming_the_method_with_its_table_is_read_and_holds_its_parameters():
    """The rain table's method keys are read into the method's own parameters, and no further table is needed."""
    configuration = _configuration()

    assert configuration.rain_method == "single_duration"
    parameters = configuration.rain_method_parameters["single_duration"]
    assert isinstance(parameters, SingleDurationParameters)
    assert parameters.threshold_duration == pd.Timedelta("24h")
    assert parameters.stop_rule == Threshold(1.0)


@pytest.mark.parametrize(
    ("rain", "refusal_type", "message"),
    [
        (
            {**_rain_definition(), "method": "single_duration"},
            ValueError,
            "rain.methods.single_duration",
        ),
        (
            {
                **_rain_definition(),
                "method": "largest",
                "methods": {"largest": _threshold_method()},
            },
            UnknownMethodError,
            "is not registered for this variable",
        ),
        (
            {
                **_rain_definition(),
                "method": "single_duration",
                "methods": {"single_duration": {"threshold_duration": "24h"}},
            },
            ValueError,
            "rain.methods.single_duration.threshold",
        ),
        (
            {
                **_rain_definition(),
                "method": "single_duration",
                "methods": {
                    "single_duration": {"threshold_duration": "24h", "threshold": 1.0, "target_events_per_year": 2.0}
                },
            },
            ValueError,
            "both stated",
        ),
    ],
)
def test_a_method_table_is_refused_by_the_key_path_it_cannot_read(
    rain: dict[str, Any], refusal_type: type[BaseException], message: str
) -> None:
    """A method named with no table, an unknown name, a table with no stop rule and one with both are all refused."""
    document: dict[str, Any] = {"rain": rain, "surge": _surge_table()}

    with pytest.raises(refusal_type) as refusal:
        read_configuration(
            {"combination": {"rule": "time_step_overlap"}, "commensurability": COMMENSURABILITY_TABLE, **document},
            rain_methods=RAIN_METHODS,
            surge_methods={},
            combination_rules=COMBINATION_RULES,
            **COMMENSURABILITY_ROUTES,
        )

    assert message in str(refusal.value)


def test_a_configuration_naming_no_rain_method_is_refused_by_the_entry_point():
    """A run that names no rain method has no method to look up, and the selection says so rather than selecting."""
    table = _rain_definition()
    configuration = _configuration(table)
    assert configuration.rain_method is None

    with pytest.raises(UnknownMethodError):
        select_rain_events(_two_bursts(), configuration, "radar", dispatch.SideSelection())


def test_a_threshold_duration_of_part_a_step_is_refused_before_any_method_runs():
    """Ninety minutes is no set of hourly steps, so the entry refuses it; a whole number of steps runs."""
    series = _two_bursts()

    with pytest.raises(DurationStepError) as refusal:
        _selected(series, rain=_rain_table(methods={"single_duration": _threshold_method("90min")}))
    assert "90min" in str(refusal.value)

    selection = _selected(series, rain=_rain_table(methods={"single_duration": _threshold_method("2h")}))
    assert selection.kept


def test_the_exclusions_keep_an_event_at_the_threshold_and_exclude_the_one_above_it():
    """A five percent threshold keeps the event at five percent and excludes the one at ten, stating why."""
    series = _measured_pair()
    rain = _rain_table(methods={"single_duration": _threshold_method("1h")})
    excluded = _selected(series, rain=rain, exclusions={"percent_missing": 5})
    kept_only = _selected(series, rain=rain)

    assert len(kept_only.kept) == 2
    assert len(kept_only.report.exclusions) == 0
    assert len(excluded.kept) == 1
    (removed,) = excluded.report.exclusions.excluded()
    assert excluded.report.exclusions.reason(removed) == "percent-missing"
    assert excluded.report.measure(removed).percent == 10.0
    assert excluded.report.measure(excluded.kept[0]).percent == 5.0


def test_the_pair_is_registered_with_both_sides_and_the_declared_count_equals_the_registry():
    """The rain pair joins the registry, the declared count equals the registered pairs, and each side answers for its name.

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
    assert dispatch.function_for(PAIR, dispatch.SideSelection()) is single_duration
    assert dispatch.function_for(PAIR, dispatch.SideSelection(default_side="pre_refactor")) is legacy_single_duration
    assert RAIN_METHODS.pair("single_duration") == PAIR


def test_the_two_sides_of_the_pair_take_one_argument_list():
    """Both sides take the series, the definition, the parameters, the product and the inputs a method names."""
    assert list(inspect.signature(single_duration).parameters) == list(
        inspect.signature(legacy_single_duration).parameters
    )


def test_the_ledger_holds_the_rain_pair_and_names_each_departure_the_contract_lists():
    """The pair's entry diverges and names the independence rule, the window, the threshold test and the target count."""
    ledger = tomllib.loads((ROOT / "src" / "multidriver_swg" / "divergence_ledger.toml").read_text(encoding="utf-8"))
    (entry,) = [entry for entry in ledger["pair"] if entry["id"] == PAIR]

    assert entry["diverges"] is True
    for departure in (
        "independence rule",
        "threshold duration",
        "below-threshold event",
        "missing-step reading",
        "long-event cut",
        "per-event window",
        "target count",
    ):
        assert departure in entry["changed"], departure
    assert entry["why"].strip()
    assert entry["judged_correct_when"].strip()
