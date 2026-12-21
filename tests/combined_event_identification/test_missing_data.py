"""Tests of the missing-data measure, the event identifier and the exclusions a run configures.

Every series here is written the way the record's adaptor delivers one: hourly values indexed by their naive UTC stamps,
with a step the product holds no reading for written as an absent value, and with the record reaching far enough either
side of an event that the widened span lies inside it. The measure is a count of steps, so its fraction is the counts' own
and never a second statement of the same figure; the exclusion records are read by the reason they carry and by the
statistics a gap left undefined.
"""

from __future__ import annotations

import ast
from pathlib import Path

import pandas as pd
import pytest

from multidriver_swg import combined_event_identification
from multidriver_swg.combined_event_identification import (
    ConfigurationError,
    Event,
    EventDefinitionConfiguration,
    EventStatistics,
    ExclusionRecord,
    LongEventTreatment,
    MissingDataReport,
    MissingMeasure,
    MissingStepTreatment,
    Pair,
    Selection,
    SelectionResult,
    StatisticKey,
    UnmatchedExclusionError,
    VariableDefinition,
    apply_exclusions,
    event_identifier,
    event_statistics,
    independent_events,
    missing_measure,
    read_configuration,
)
from multidriver_swg.combined_event_identification.pairing import COMBINATION_RULES
from tests.combined_event_identification.test_configuration import COMMENSURABILITY_ROUTES, COMMENSURABILITY_TABLE

SOURCE = Path(__file__).resolve().parents[2] / "src" / "multidriver_swg" / "combined_event_identification"
START = pd.Timestamp("2020-01-01T00:00")
HOUR = pd.Timedelta(hours=1)
DAY = pd.Timedelta(hours=24)
NO_METHODS: dict[str, object] = {}


def _variable(**changes: object) -> dict[str, object]:
    """One variable's table of this package's configuration, with any key replaced or added by `changes`."""
    table: dict[str, object] = {
        "separation": "12h",
        "inactive_level": 0.0,
        "long_event": {"treatment": "none"},
        "missing_step": "inactive",
    }
    table.update(changes)
    return table


def _document(**changes: object) -> dict[str, object]:
    """A complete configuration of both variables, with a top-level table replaced or added by `changes`."""
    document: dict[str, object] = {"rain": _variable(), "surge": _variable(separation="6h", inactive_level=1.5)}
    document.update(changes)
    return document


def _read(document: object) -> EventDefinitionConfiguration:
    """Read `document` with the two empty method registries, which is what a configuration stating no method has."""
    return read_configuration(
        {"combination": {"rule": "time_step_overlap"}, "commensurability": COMMENSURABILITY_TABLE, **document},
        rain_methods=NO_METHODS,
        surge_methods=NO_METHODS,
        combination_rules=COMBINATION_RULES,
        **COMMENSURABILITY_ROUTES,
    )  # type: ignore[arg-type]


def _series(start: pd.Timestamp, periods: int, gaps: tuple[int, ...] = ()) -> pd.Series:
    """An hourly series of `periods` steps from `start`, holding no reading at each position of `gaps`."""
    index = pd.date_range(start, periods=periods, freq=HOUR)
    values = [1.0] * periods
    for position in gaps:
        values[position] = float("nan")
    return pd.Series(values, index=index)


def _widened(series: pd.Series, start: pd.Timestamp, hours: int, separation: str) -> MissingMeasure:
    """The measure of `hours` from `start` over `series`, widened by `separation` on each side."""
    return missing_measure(series, HOUR, start, start + hours * HOUR, separation)


def _definition(treatment: LongEventTreatment, length: pd.Timedelta | None = None) -> VariableDefinition:
    """Rain's definition under one long-event treatment, with the separation and inactive level the fixtures use."""
    return VariableDefinition(
        variable="rain",
        separation=12 * HOUR,
        inactive_level=0.0,
        long_event=treatment,
        long_event_length=length,
        missing_step=MissingStepTreatment.INACTIVE,
    )


def _two_events(series: pd.Series) -> tuple[Event, Event]:
    """Two six-hour events of `series`, the first starting at `START` and the second a day later."""
    first = Event(START, START + 6 * HOUR)
    second = Event(START + DAY, START + DAY + 6 * HOUR)
    assert series.loc[first.start : first.end - HOUR].notna().all()
    assert series.loc[second.start : second.end - HOUR].notna().all()
    return first, second


def _selection_material() -> tuple[SelectionResult, EventStatistics, str, str]:
    """A two-event result, its statistics, and the two identifiers, in the order the method returned them."""
    series = _series(START - 5 * HOUR, 2 * 24 + 10)
    first, second = _two_events(series)
    statistics = event_statistics(series, (first, second), (HOUR,), variable="rain", aggregation="mean")
    first_id = event_identifier("rain", "radar", first.start)
    second_id = event_identifier("rain", "radar", second.start)
    result = SelectionResult(
        method="single_duration",
        parameters=None,
        separation=12 * HOUR,
        events=((first_id, first.start, first.end), (second_id, second.start, second.end)),
        statistics=statistics,
        criterion=Pair(StatisticKey("window_depth", HOUR), 1.0, "configured"),
    )
    return result, statistics, first_id, second_id


# ── the measure: the missing steps of the widened span ───────────────────────────────────────────────────────────────


def test_ac_k5_1_the_measure_counts_the_missing_steps_of_the_widened_span():
    """A six-hour event with one missing step and a two-hour separation counts 1 of 10 steps."""
    series = _series(START - 5 * HOUR, 25, gaps=(8,))

    measure = _widened(series, START, 6, "2h")

    assert (measure.missing_steps, measure.span_steps) == (1, 10)
    assert measure.fraction == pytest.approx(0.1)
    assert measure.percent == pytest.approx(10.0)


def test_ac_k5_1_a_missing_step_outside_the_widened_span_is_not_counted():
    """The same gap moved three hours before the event's start lies outside the widened span and is not measured."""
    outside = _series(START - 5 * HOUR, 25, gaps=(2,))
    inside = _series(START - 5 * HOUR, 25, gaps=(3,))

    assert _widened(outside, START, 6, "2h").missing_steps == 0
    assert _widened(inside, START, 6, "2h").missing_steps == 1


def test_dr_11_a_step_the_index_omits_is_missing_as_a_step_holding_nan_is():
    """A gap the adaptor skips and a gap it writes as an absent value are one measure, over the declared step."""
    series = _series(START - 5 * HOUR, 25, gaps=(8,))
    skipped = series.drop(index=START + 3 * HOUR)

    assert _widened(skipped, START, 6, "2h") == _widened(series, START, 6, "2h")


def test_dr_11_the_span_is_the_event_widened_on_each_side_by_the_separation():
    """The same event measures 6 steps at no separation and 10 at two hours, on either side of it."""
    series = _series(START - 5 * HOUR, 25, gaps=(8,))

    assert _widened(series, START, 6, "0h").span_steps == 6
    assert _widened(series, START, 6, "0h").missing_steps == 1
    assert _widened(series, START, 6, "1h").span_steps == 8
    assert _widened(series, START, 6, DAY).span_steps == 54


def test_dr_11_the_fraction_is_the_counts_own_and_the_measure_refuses_a_span_it_cannot_count():
    """The fraction is derived from the two counts, and a count that cannot hold is refused."""
    measure = MissingMeasure(missing_steps=1, span_steps=20)

    assert measure.fraction == pytest.approx(0.05)
    assert measure.percent == pytest.approx(5.0)
    with pytest.raises(ValueError, match="span_steps is 0"):
        MissingMeasure(missing_steps=0, span_steps=0)
    with pytest.raises(ValueError, match="exceeds span_steps"):
        MissingMeasure(missing_steps=2, span_steps=1)
    with pytest.raises(ValueError, match="a measure counts steps"):
        MissingMeasure(missing_steps=1.0, span_steps=10)  # type: ignore[arg-type]


def test_dr_11_the_measure_refuses_a_record_that_states_no_grid():
    """A measure is a count of steps, so a record that states none is refused rather than read at a guessed step."""
    series = _series(START - 5 * HOUR, 25)
    duplicated = pd.concat([series, series.iloc[[0]]])

    with pytest.raises(ValueError, match="not a pandas.Series"):
        missing_measure([1.0] * 25, HOUR, START, START + 6 * HOUR, "2h")  # type: ignore[arg-type]
    with pytest.raises(ValueError, match="not a pandas.DatetimeIndex"):
        missing_measure(series.reset_index(drop=True), HOUR, START, START + 6 * HOUR, "2h")
    with pytest.raises(ValueError, match="more than once"):
        missing_measure(duplicated, HOUR, START, START + 6 * HOUR, "2h")
    with pytest.raises(ValueError, match="negative"):
        missing_measure(series, HOUR, START, START + 6 * HOUR, "-2h")
    with pytest.raises(ValueError, match="before its start"):
        missing_measure(series, HOUR, START + 6 * HOUR, START, "2h")


# ── the identifier: the variable, the product and the start instant ─────────────────────────────────────────────────


def test_dr_11_the_identifier_names_the_variable_the_product_and_the_start():
    """The identifier is the three fields of the decision, the start written as an ISO 8601 instant."""
    identifier = event_identifier("rain", "radar", START)

    assert identifier == "rain:radar:2020-01-01T00:00:00"
    assert pd.Timestamp(identifier.split(":", 2)[2]) == START
    with pytest.raises(ValueError, match="the product"):
        event_identifier("rain", "", START)
    with pytest.raises(ValueError, match="not a pandas.Timestamp"):
        event_identifier("rain", "radar", "2020-01-01")  # type: ignore[arg-type]


# ── the exclusions: the threshold, the list and the selection ───────────────────────────────────────────────────────


def _excluded(**changes: object) -> EventDefinitionConfiguration:
    """A configuration whose `exclusions` table is replaced by `changes`, read through the one reader."""
    return _read(_document(exclusions=changes))


def test_ac_k5_2_a_run_that_configures_no_exclusion_keeps_every_event():
    """With nothing configured, no event is excluded and the kept set is the result's own identifiers."""
    result, statistics, first_id, second_id = _selection_material()

    kept, record = apply_exclusions(result.events, _measures(result), statistics, _read(_document()), "rain", "radar")

    assert kept == (first_id, second_id)
    assert len(record) == 0
    assert record.excluded() == ()


def test_ac_k5_2_the_threshold_excludes_only_a_measure_above_it():
    """A five percent threshold excludes the event at ten percent and keeps the one at five."""
    result, statistics, first_id, second_id = _selection_material()
    measures = {first_id: MissingMeasure(missing_steps=1, span_steps=20), second_id: MissingMeasure(1, 10)}

    kept, record = apply_exclusions(result.events, measures, statistics, _excluded(percent_missing=5), "rain", "radar")

    assert kept == (first_id,)
    assert record.excluded() == (second_id,)
    assert record.reason(second_id) == "percent-missing"
    assert record.undefined(second_id) == ()
    # A measure at exactly the threshold is kept, and the one step in ten case is the one floating point gets wrong:
    # 1/10 is 0.1 and a hundredth of it is 10.000000000000002, which would read as above a threshold of ten.
    assert measures[second_id].percent == 10.0
    kept, record = apply_exclusions(result.events, measures, statistics, _excluded(percent_missing=10), "rain", "radar")

    assert kept == (first_id, second_id)
    assert len(record) == 0
    # A threshold written as a decimal is the number its writer meant, so 101 of 1000 steps — 10.1 percent — is kept
    # under a threshold of 10.1, though the float that threshold is stored in lies a hair below the decimal.
    decimal = {first_id: MissingMeasure(missing_steps=101, span_steps=1000), second_id: MissingMeasure(102, 1000)}
    kept, record = apply_exclusions(
        result.events, decimal, statistics, _excluded(percent_missing=10.1), "rain", "radar"
    )

    assert kept == (first_id,)
    assert record.reason(second_id) == "percent-missing"


def test_ac_k5_2_a_listed_identifier_excludes_its_event_with_reason_listed():
    """A configured identifier excludes its event whatever its measure states, and the operator's reason wins."""
    result, statistics, first_id, second_id = _selection_material()
    measures = {first_id: MissingMeasure(1, 20), second_id: MissingMeasure(1, 20)}

    kept, record = apply_exclusions(
        result.events, measures, statistics, _excluded(percent_missing=5, events=[first_id]), "rain", "radar"
    )

    assert kept == (second_id,)
    assert record.reason(first_id) == "listed"


def test_ac_k5_3_an_identifier_built_under_one_long_event_treatment_names_no_event_of_the_other():
    """A cut event starts later than the event it is cut from, so the uncut event's identifier names no event."""
    series = pd.Series(
        [0.5] * 12 + [1.0] * 48,
        index=pd.date_range(START, periods=60, freq=HOUR),
    )
    (whole,) = independent_events(series, _definition(LongEventTreatment.NONE))
    (cut,) = independent_events(series, _definition(LongEventTreatment.CUT, 48 * HOUR))
    whole_id = event_identifier("rain", "radar", whole.start)
    cut_id = event_identifier("rain", "radar", cut.start)
    statistics = event_statistics(series, (cut,), (HOUR,), variable="rain", aggregation="mean")
    measures = {cut_id: MissingMeasure(0, 54)}

    assert whole_id != cut_id
    assert (cut.start, cut.end) == (START + 12 * HOUR, START + 60 * HOUR)
    kept, record = apply_exclusions(
        ((cut_id, cut.start, cut.end),), measures, statistics, _read(_document()), "rain", "radar"
    )
    assert kept == (cut_id,)
    with pytest.raises(UnmatchedExclusionError, match=whole_id):
        apply_exclusions(
            ((cut_id, cut.start, cut.end),), measures, statistics, _excluded(events=[whole_id]), "rain", "radar"
        )
    assert cut_id not in record.excluded()


def test_ac_k5_4_the_selection_keeps_the_result_unchanged_and_reports_both_measures():
    """A selection holds the method's result whole, the kept identifiers in its order, and both events' measures."""
    result, statistics, first_id, second_id = _selection_material()
    measures = {first_id: MissingMeasure(missing_steps=1, span_steps=20), second_id: MissingMeasure(1, 10)}
    kept, record = apply_exclusions(result.events, measures, statistics, _excluded(percent_missing=5), "rain", "radar")

    selection = Selection(result=result, kept=kept, report=MissingDataReport(measures=measures, exclusions=record))

    assert selection.result is result
    assert selection.result.event_count == 2
    assert selection.kept == (first_id,)
    assert set(selection.report.measures) == {first_id, second_id}
    assert selection.report.exclusions.excluded() == (second_id,)
    assert selection.report.measure(first_id).percent == pytest.approx(5.0)
    assert selection.report.exclusions.reason(second_id) == "percent-missing"


def test_dr_11_an_exclusion_publishes_the_statistics_the_gap_left_undefined():
    """The record names each excluded event's undefined keys, read from the statistics by the position of its label."""
    series = _series(START - 5 * HOUR, 2 * 24 + 10, gaps=(8,))
    first, second = Event(START, START + 6 * HOUR), Event(START + DAY, START + DAY + 6 * HOUR)
    statistics = event_statistics(series, (first, second), (HOUR,), variable="rain", aggregation="mean")
    first_id = event_identifier("rain", "radar", first.start)
    second_id = event_identifier("rain", "radar", second.start)
    events = ((first_id, first.start, first.end), (second_id, second.start, second.end))
    measures = {first_id: MissingMeasure(1, 10), second_id: MissingMeasure(0, 10)}

    kept, record = apply_exclusions(events, measures, statistics, _excluded(percent_missing=5), "rain", "radar")

    assert kept == (second_id,)
    undefined = record.undefined(first_id)
    assert StatisticKey("window_depth", HOUR) in undefined
    assert undefined == statistics.undefined(first.start)
    assert statistics.undefined(second.start) == ()


def test_dr_11_the_exclusion_refuses_an_identifier_no_event_of_the_run_names():
    """A listed identifier that matches nothing is refused, named beside the events it could have named."""
    result, statistics, first_id, second_id = _selection_material()

    with pytest.raises(UnmatchedExclusionError, match="wind:radar:2020-01-01T00:00:00"):
        apply_exclusions(
            result.events,
            _measures(result),
            statistics,
            _excluded(events=["wind:radar:2020-01-01T00:00:00"]),
            "wind",
            "radar",
        )
    with pytest.raises(KeyError, match="names no excluded event"):
        ExclusionRecord(records={}).reason(first_id)


def test_dr_11_the_exclusion_refuses_an_event_set_the_statistics_do_not_state():
    """The exclusion reads a label by position, so a statistics set of another length is refused rather than zipped short."""
    result, _, first_id, _ = _selection_material()
    (event,) = (Event(START, START + 6 * HOUR),)
    statistics = event_statistics(_series(START - 5 * HOUR, 25), (event,), (HOUR,), variable="rain", aggregation="mean")

    with pytest.raises(ValueError, match="state 1 event"):
        apply_exclusions(result.events, _measures(result), statistics, _read(_document()), "rain", "radar")


def test_dr_11_the_exclusion_refuses_a_measure_that_names_no_event_and_an_event_it_never_measured():
    """A measure and an event are the same set, and a measure of neither is refused by name."""
    result, statistics, first_id, second_id = _selection_material()
    measures = _measures(result)

    with pytest.raises(ValueError, match=f"no measure of {second_id!r}"):
        apply_exclusions(result.events, {first_id: measures[first_id]}, statistics, _read(_document()), "rain", "radar")
    with pytest.raises(ValueError, match="name no event of the selection"):
        apply_exclusions(
            result.events,
            {**measures, event_identifier("rain", "gauge", START): MissingMeasure(0, 10)},
            statistics,
            _read(_document()),
            "rain",
            "radar",
        )


def test_dr_11_the_selection_refuses_a_kept_set_the_result_and_the_report_do_not_state():
    """The kept identifiers are a subsequence of the result's, each measured, and none of them excluded."""
    result, statistics, first_id, second_id = _selection_material()
    measures = {first_id: MissingMeasure(1, 20), second_id: MissingMeasure(1, 20)}
    record = ExclusionRecord(records={})

    with pytest.raises(ValueError, match="names no event of the result"):
        Selection(
            result=result,
            kept=("rain:radar:1999-01-01T00:00:00",),
            report=MissingDataReport(measures=measures, exclusions=record),
        )
    with pytest.raises(ValueError, match="not after the one before it"):
        Selection(
            result=result,
            kept=(second_id, first_id),
            report=MissingDataReport(measures=measures, exclusions=record),
        )
    with pytest.raises(ValueError, match="no measure of"):
        Selection(
            result=result,
            kept=(first_id,),
            report=MissingDataReport(measures={first_id: measures[first_id]}, exclusions=record),
        )
    _, excluded = apply_exclusions(result.events, measures, statistics, _excluded(events=[first_id]), "rain", "radar")
    with pytest.raises(ValueError, match="kept and excluded"):
        Selection(
            result=result,
            kept=(first_id,),
            report=MissingDataReport(measures=measures, exclusions=excluded),
        )
    with pytest.raises(ValueError, match="neither kept nor excluded"):
        Selection(
            result=result,
            kept=(first_id,),
            report=MissingDataReport(measures=measures, exclusions=ExclusionRecord(records={})),
        )
    foreign = event_identifier("rain", "gauge", START)
    renamed = ExclusionRecord(records={foreign: excluded.records[first_id]})
    with pytest.raises(ValueError, match="names no event of the result"):
        Selection(
            result=result,
            kept=(second_id,),
            report=MissingDataReport(measures=measures, exclusions=renamed),
        )


# ── the configuration's exclusions table ─────────────────────────────────────────────────────────────────────────────


def test_t1_the_exclusions_table_is_optional_in_each_of_its_keys():
    """A run that names no exclusion, one key or both reads the exclusions it states and nothing else."""
    assert "exclusions" not in _document()
    assert (_read(_document()).exclusion_percent_missing, _read(_document()).exclusion_identifiers) == (None, ())
    empty = _read(_document(exclusions={}))

    assert (empty.exclusion_percent_missing, empty.exclusion_identifiers) == (None, ())
    only_percent = _read(_document(exclusions={"percent_missing": 10}))

    assert (only_percent.exclusion_percent_missing, only_percent.exclusion_identifiers) == (10.0, ())
    only_events = _read(_document(exclusions={"events": ["rain:radar:2020-01-01T00:00:00"]}))

    assert only_events.exclusion_percent_missing is None
    assert only_events.exclusion_identifiers == ("rain:radar:2020-01-01T00:00:00",)


def test_t1_the_percent_missing_threshold_is_refused_outside_zero_to_one_hundred():
    """The threshold is a percentage, so a value outside its range is refused naming the key's path."""
    for value in (-1, 101, "10", True, float("nan")):
        with pytest.raises(ConfigurationError, match=r"'exclusions\.percent_missing'"):
            _read(_document(exclusions={"percent_missing": value}))


def test_t1_a_listed_identifier_is_refused_unless_it_is_of_the_identifier_form():
    """An entry states a variable, a product and an instant, and anything else is refused naming the entry."""
    for value in ("rain:radar", "rain::2020-01-01T00:00:00", "rain:radar:not-an-instant", 7):
        with pytest.raises(ConfigurationError, match=r"'exclusions\.events\[0\]'"):
            _read(_document(exclusions={"events": [value]}))
    with pytest.raises(ConfigurationError, match=r"'exclusions\.events'"):
        _read(_document(exclusions={"events": "rain:radar:2020-01-01T00:00:00"}))
    with pytest.raises(ConfigurationError, match=r"'exclusions\.colour'"):
        _read(_document(exclusions={"colour": "red"}))
    with pytest.raises(ConfigurationError, match=r"'exclusions'"):
        _read(_document(exclusions=["percent_missing"]))


def test_t1_the_identifier_the_measure_publishes_is_the_form_the_configuration_reads():
    """The identifier `event_identifier` writes is one the exclusion list reads back, over a product of any name."""
    identifier = event_identifier("surge", "wL-norfolk", START + 6 * HOUR)

    read = _read(_document(exclusions={"events": [identifier]}))

    assert read.exclusion_identifiers == (identifier,)
    assert identifier == "surge:wL-norfolk:2020-01-01T06:00:00"


# ── the module's surface ───────────────────────────────────────────────────────────────────────────────────────────


def test_the_package_public_surface_holds_the_names_of_the_module():
    """The subpackage exports the names this module states, and no more of this module."""
    module = combined_event_identification.missing_data

    assert set(module.__all__) == {
        "ExclusionRecord",
        "MissingDataReport",
        "MissingMeasure",
        "Selection",
        "UnmatchedExclusionError",
        "apply_exclusions",
        "check_exclusion_scopes",
        "event_identifier",
        "missing_measure",
    }
    assert set(module.__all__) <= set(combined_event_identification.__all__)
    assert combined_event_identification.__all__ == sorted(combined_event_identification.__all__)


def test_the_module_reads_the_configuration_the_result_and_the_statistics_and_no_selection_module():
    """Its imports are the three modules it composes, so no selection module is needed to build a selection's report."""
    names = _imports(SOURCE / "missing_data.py")

    assert {"configuration", "criterion", "statistics"} <= {name.rsplit(".", 1)[-1] for name in names}
    assert not [name for name in names if name.endswith("_selection")]


def _measures(result: SelectionResult) -> dict[str, MissingMeasure]:
    """One measured event of `result` per identifier it states, each with no step missing."""
    return {identifier: MissingMeasure(missing_steps=0, span_steps=10) for identifier, _, _ in result.events}


def _imports(path: Path) -> set[str]:
    """Every module `path` imports, by name."""
    names: set[str] = set()
    for node in ast.walk(ast.parse(path.read_text(encoding="utf-8"))):
        if isinstance(node, ast.Import):
            names.update(alias.name for alias in node.names)
        elif isinstance(node, ast.ImportFrom) and node.module:
            names.add(node.module)
    return names
