"""Tests of the rain multi-duration method: its table, its candidate set, its criterion and the rate record it publishes.

Every record below is invented in the form the adaptor delivers one, an hourly index in millimetres per hour, and every
configuration is invented in the form a run states one: a table per variable, the table of the method the run names, and
the table of that method's own parameters. The level maps are synthetic, because this system fits no distribution — they
stand in for the levels another system publishes — and the covered-day calendar is built by the observed-record system's
own `product_calendar` from the record handed to it, so the years a rate is counted over are a real calendar's.
"""

from __future__ import annotations

from typing import Any

import pandas as pd
import pytest

from multidriver_swg import dispatch, pairs
from multidriver_swg.combined_event_identification import (
    RAIN_METHODS,
    ConfigurationError,
    DurationStepError,
    EventDefinitionConfiguration,
    LevelMap,
    NoPreRefactorSideError,
    RateRecord,
    ReturnPeriodParameters,
    Selection,
    StatisticKey,
    read_configuration,
    select_rain_events,
)
from multidriver_swg.combined_event_identification.pairing import COMBINATION_RULES
from multidriver_swg.combined_event_identification.rain_selection import (
    CALENDAR,
    LEVEL_MAPS,
    MULTI_DURATION_RETURN_PERIOD,
)
from multidriver_swg.observed_record_assembly import product_calendar
from tests.combined_event_identification.test_configuration import COMMENSURABILITY_ROUTES, COMMENSURABILITY_TABLE

HOUR = pd.Timedelta(hours=1)
DAY = pd.Timedelta(hours=24)
START = pd.Timestamp("2020-01-01 00:00")
METHOD = MULTI_DURATION_RETURN_PERIOD

# The two durations of interest every configuration below models, and the candidate floor they are stated beside: a
# depth in millimetres, which is the quantity a rain window's level is compared in.
DURATIONS = ("1h", "6h")
FLOOR = 1.0

# Three years of hours, so a rate of a few events is a rate of a few events per year rather than a figure whose unit is
# lost in a short record.
STEPS = 3 * 365 * 24


def _trailing(duration: str) -> StatisticKey:
    """The trailing-mean statistic of `duration`, which the multi-duration method reads."""
    return StatisticKey("trailing_mean", duration)


def _series(values: list[float | None]) -> pd.Series:
    """One hourly rain record holding `values`, in millimetres per hour, with `None` for a step it omits."""
    index = pd.date_range(START, periods=len(values), freq=HOUR, name="date_time")
    return pd.Series(values, index=index, name="mm_per_hr")


def _bursts() -> pd.Series:
    """A three-year hourly record holding five separate bursts of rain, four of them candidates of the floor.

    Each burst is far enough from its neighbours that the independence rule finds each one an event of its own. The
    first is a short 2 mm/h burst, the second a single 8 mm/h step, the third two 4 mm/h steps, the fourth six 0.8 mm/h
    steps — the one that reaches a long duration's level and no short duration's — and the fifth a single 0.5 mm/h step,
    whose own total depth is below the candidate floor.
    """
    values: list[float | None] = [0.0] * STEPS
    values[100] = 2.0
    values[101] = 2.0
    values[5000] = 8.0
    values[12000] = 4.0
    values[12001] = 4.0
    for hour in range(15000, 15006):
        values[hour] = 0.8
    values[20000] = 0.5
    return _series(values)


def _calendar(series: pd.Series) -> pd.Series:
    """The covered-day calendar of the product `series` was delivered as, built by the observed-record system."""
    return product_calendar(series.to_frame("rain"), ("rain",))


def _level_map(short: float, long: float, fits: str = "fit-a") -> LevelMap:
    """One refit's levels for the two durations of interest, beside the identity of its fits."""
    return LevelMap({_trailing("1h"): short, _trailing("6h"): long}, fits)


def _levels() -> list[LevelMap]:
    """The three refits the method is handed: a loose, a middle and a strict one, in that order."""
    return [_level_map(1.5, 0.7, "fit-loose"), _level_map(3.0, 0.9, "fit-middle"), _level_map(5.0, 1.5, "fit-strict")]


def _sources(durations: tuple[str, ...] = DURATIONS) -> dict[str, str]:
    """The threshold source of each duration statistic, which every configuration states with no default."""
    return {f"trailing_mean@{duration}": "fitted" for duration in durations}


def _method_table(
    *,
    durations: tuple[str, ...] = DURATIONS,
    return_period: float = 2.0,
    return_periods: dict[str, float] | None = None,
    sources: dict[str, str] | None = None,
    floor: float = FLOOR,
    **changes: Any,
) -> dict[str, Any]:
    """A `multi_duration_return_period` table stating these parameters, with any key replaced by `changes`."""
    table: dict[str, Any] = {
        "durations": list(durations),
        "return_period": return_period,
        "threshold_sources": _sources(durations) if sources is None else sources,
        "candidate_floor": floor,
    }
    if return_periods is not None:
        table["return_periods"] = return_periods
    table.update(changes)
    return table


def _rain_table(table: dict[str, Any], *, separation: str = "1h") -> dict[str, Any]:
    """The rain table a multi-duration run states: the event definition, the method and that method's own table."""
    return {
        "separation": separation,
        "inactive_level": 0.0,
        "long_event": {"treatment": "none"},
        "missing_step": "legacy",
        "method": METHOD,
        "methods": {METHOD: table},
    }


def _surge_table() -> dict[str, Any]:
    """The surge table, which states no method and is read exactly as the earlier changes read it."""
    return {
        "separation": "12h",
        "inactive_level": 0.0,
        "long_event": {"treatment": "none"},
        "missing_step": "inactive",
    }


def _configuration(table: dict[str, Any] | None = None, **rain: Any) -> EventDefinitionConfiguration:
    """A complete configuration read against the real rain registry, with this method's table as `table` states it."""
    method_table = _method_table() if table is None else table
    document = {"rain": _rain_table(method_table, **rain), "surge": _surge_table()}
    return read_configuration(
        {"combination": {"rule": "time_step_overlap"}, "commensurability": COMMENSURABILITY_TABLE, **document},
        rain_methods=RAIN_METHODS,
        surge_methods={},
        combination_rules=COMBINATION_RULES,
        **COMMENSURABILITY_ROUTES,
    )


def _parameters(configuration: EventDefinitionConfiguration) -> object:
    """The parameter object the configuration read for the multi-duration method."""
    return configuration.rain_method_parameters[METHOD]


def _select(
    *,
    configuration: EventDefinitionConfiguration | None = None,
    series: pd.Series | None = None,
    level_maps: object | None = None,
    calendar: object | None = None,
    side: dispatch.SideSelection | None = None,
) -> Selection:
    """The rain selection of `series` under these arguments, with the record, its calendar and its refits by default."""
    record = _bursts() if series is None else series
    return select_rain_events(
        record,
        _configuration() if configuration is None else configuration,
        "radar",
        dispatch.SideSelection() if side is None else side,
        **{
            LEVEL_MAPS: _levels() if level_maps is None else level_maps,
            CALENDAR: _calendar(record) if calendar is None else calendar,
        },
    )


def _years(series: pd.Series) -> float:
    """The years of record `series` covers, counted on its own calendar in years of 365.25 days."""
    calendar = _calendar(series)
    return int(calendar.sum()) / 365.25


def test_the_method_keeps_every_candidate_that_reaches_its_level_in_at_least_one_duration():
    """Four bursts clear the floor, each reaches a level of some duration, and the burst under the floor is no candidate. Class: NEW CAPABILITY — killed by a method that keeps an event on the first duration's level alone; a second implementation that tests each duration separately and keeps on any of them passes too."""
    series = _bursts()
    selection = _select(series=series)
    result = selection.result

    assert result.method == METHOD
    assert [start for _, start, _ in result.events] == [
        START + 100 * HOUR,
        START + 5000 * HOUR,
        START + 12000 * HOUR,
        START + 15000 * HOUR,
    ]
    first = _levels()[0]
    keys = _parameters(_configuration()).statistic_keys()
    for label in result.statistics.events:
        reached = [
            key
            for key in keys
            if (value := result.statistics.value(label, key)) is not None and value >= first.level(key)
        ]
        assert reached, (label, [result.statistics.value(label, key) for key in keys])
    assert START + 20000 * HOUR not in [start for _, start, _ in result.events]
    assert selection.kept == tuple(identifier for identifier, _, _ in result.events)


def test_an_event_reaching_a_long_duration_and_no_short_one_is_kept_where_the_short_duration_alone_would_refuse_it():
    """The six-step 0.8 mm/h burst is under both short-duration levels and reaches the long duration's level. Class: NEW CAPABILITY — killed by a method that requires every duration to reach its level, which would drop this burst and three others; a second implementation that keeps each duration's selection independently passes."""
    series = _bursts()
    result = _select(series=series).result

    first = _levels()[0]
    label = START + 15000 * HOUR
    assert result.statistics.value(label, _trailing("1h")) == pytest.approx(0.8)
    assert result.statistics.value(label, _trailing("1h")) < first.level(_trailing("1h"))
    assert result.statistics.value(label, _trailing("6h")) == pytest.approx(0.8)
    assert result.statistics.value(label, _trailing("6h")) >= first.level(_trailing("6h"))


def test_the_result_publishes_the_realized_rate_its_band_the_candidate_rate_and_each_statistics_additions():
    """The first refit's rate, the band across all three, the floor-gated candidate rate, and what each duration adds. Class: NEW CAPABILITY — killed by a record whose candidate count is every independent event (measured: 5 instead of 4) or whose realized rate is the last refit's; a second implementation that counts the kept labels per refit rather than the vectors passes too."""
    series = _bursts()
    selection = _select(series=series)
    record = selection.result.rate_record

    assert isinstance(record, RateRecord)
    years = _years(series)
    assert selection.result.covered_years == pytest.approx(years)
    assert record.realized_rate == pytest.approx(4 / years)
    assert record.band == pytest.approx((1 / years, 4 / years))
    assert record.fits_identity == "fit-loose"
    assert record.candidate_events_per_year == pytest.approx(4 / years)
    assert selection.result.realized_rate == pytest.approx(record.realized_rate)
    assert set(record.levels) == {_trailing("1h"), _trailing("6h")}
    # No refit states a level for the one-step statistic, so it selects no event on its own and every duration's own
    # selection is an addition: the short duration keeps three events and the long one three, one of them the other's.
    assert record.additions[_trailing("1h")] == 3
    assert record.additions[_trailing("6h")] == 3


def test_a_refit_that_states_a_peak_level_counts_each_durations_additions_beyond_the_one_step_statistic():
    """The one-step statistic's own selection is what an addition is counted against, where the refit states its level. Class: NEW CAPABILITY — killed by additions counted against the union of every duration or against nothing; a second implementation that computes each key's set difference against the peak's own set passes."""
    peak = StatisticKey("peak")
    with_peak = LevelMap({_trailing("1h"): 1.5, _trailing("6h"): 0.7, peak: 5.0}, "fit-with-peak")

    record = _select(level_maps=[with_peak]).result.rate_record

    assert record is not None
    # The peak alone keeps the single 8 mm/h step, which both duration selections also keep, so each duration adds the
    # two events it keeps beyond that one.
    assert record.additions[_trailing("1h")] == 2
    assert record.additions[_trailing("6h")] == 2


def test_a_level_at_or_below_the_candidate_floor_refuses_the_run_naming_the_statistic():
    """A floor above a level censors the selection, and the refusal says which statistic and in which quantity. Class: NEW CAPABILITY — killed by a build that compares each level's own value against the floor rather than its depth over its duration; a second implementation that converts per statistic before comparing passes."""
    censored = _level_map(0.5, 0.7, "fit-censored")

    with pytest.raises(ConfigurationError) as refusal:
        _select(level_maps=[censored, *_levels()[1:]])

    assert "trailing_mean@1h" in str(refusal.value)
    assert "candidate floor" in str(refusal.value)


def test_a_refit_that_states_no_level_for_a_duration_of_interest_is_refused_naming_both():
    """A level set that cannot answer for every duration states no selection, so it is refused rather than read short. Class: NEW CAPABILITY — killed by a build that reads an unstated level as a duration that selects nothing; a second implementation that refuses the incomplete refit while naming its statistic passes."""
    partial = LevelMap({_trailing("1h"): 2.0}, "fit-partial")

    with pytest.raises(ValueError) as refusal:
        _select(level_maps=[partial])

    assert "trailing_mean@6h" in str(refusal.value)
    assert "fit-partial" in str(refusal.value)


def test_the_method_has_no_pre_refactor_side_and_a_pre_refactor_run_is_refused_by_its_name():
    """The method reproduces no legacy function, so a run that asks for that side is told the method has none. Class: NEW CAPABILITY — killed by a build that runs the current method under a pre-refactor request; a second implementation that refuses by the method's name at the entry point passes."""
    side = dispatch.SideSelection(default_side=pairs.PRE_REFACTOR)

    with pytest.raises(NoPreRefactorSideError) as refusal:
        _select(side=side)

    assert METHOD in str(refusal.value)


def test_a_run_that_states_no_level_maps_is_refused_by_the_input_it_did_not_state():
    """A run with no fits has nothing to select with, and the refusal names the input rather than inventing a level. Class: NEW CAPABILITY — killed by a build that defaults to an empty level set or to a configured threshold; a second implementation that refuses the missing input by name before resolving a criterion passes."""
    with pytest.raises(ValueError) as refusal:
        select_rain_events(
            _bursts(),
            _configuration(),
            "radar",
            dispatch.SideSelection(),
            **{CALENDAR: _calendar(_bursts())},
        )

    assert LEVEL_MAPS in str(refusal.value)


def test_a_duration_of_part_a_step_is_refused_before_any_level_is_read():
    """A window of part a step is no stretch of the record, and the entry refuses it before the method runs. Class: NEW CAPABILITY — killed by a build that rounds 90min to a whole step or that checks the durations after the criterion is resolved; a second implementation that calls the whole-step refusal before dispatch passes."""
    configuration = _configuration(_method_table(durations=("90min", "6h"), sources=_sources(("90min", "6h"))))

    with pytest.raises(DurationStepError) as refusal:
        _select(configuration=configuration)

    assert "90min" in str(refusal.value)


def test_a_per_statistic_return_period_is_read_for_a_duration_of_interest_and_refused_outside_them():
    """A per-statistic period overrides the variable's for the duration it names, and names a duration or nothing. Class: NEW CAPABILITY — killed by a build that ignores the overrides or accepts one for a duration the method does not model; a second implementation that resolves per statistic and refuses an unmodelled key passes."""
    configuration = _configuration(_method_table(return_periods={"trailing_mean@6h": 10.0}))
    parameters = _parameters(configuration)

    assert parameters.return_period_for(_trailing("6h")) == pytest.approx(10.0)
    assert parameters.return_period_for(_trailing("1h")) == pytest.approx(2.0)

    with pytest.raises(ConfigurationError) as refusal:
        _configuration(_method_table(return_periods={"trailing_mean@25h": 5.0}))

    assert "trailing_mean@25h" in str(refusal.value)


def test_a_duration_without_a_threshold_source_is_refused_and_the_empirical_word_is_refused_by_name():
    """A source is stated with no default, and the one source a selection reads is the fitted level. Class: NEW CAPABILITY — killed by a build that defaults a missing source to fitted or admits the empirical word; a second implementation that refuses both through the parameter object passes."""
    with pytest.raises(ConfigurationError) as absent:
        _configuration(_method_table(sources={"trailing_mean@1h": "fitted"}))

    assert "trailing_mean@6h" in str(absent.value)

    with pytest.raises(ConfigurationError) as empirical:
        _configuration(_method_table(sources=_sources() | {"trailing_mean@6h": "empirical"}))

    assert "empirical" in str(empirical.value)
    assert "diagnostics" in str(empirical.value)


def test_the_table_is_closed_and_every_key_it_names_is_required():
    """A key outside the method's table is a setting nothing reads, and a named key left unset is a decision unmade. Class: NEW CAPABILITY — killed by a build that ignores unknown keys or defaults an absent one; a second implementation that refuses both by the key's dotted path passes."""
    with pytest.raises(ConfigurationError) as outside:
        _configuration(_method_table(window="24h"))

    assert "rain.methods.multi_duration_return_period.window" in str(outside.value)

    with pytest.raises(ConfigurationError) as absent:
        missing = _method_table()
        del missing["return_period"]
        _configuration(missing)

    assert "rain.methods.multi_duration_return_period.return_period" in str(absent.value)


def test_the_candidate_floor_of_the_table_is_the_one_the_criterion_reads():
    """Raising the floor above a burst's own total depth drops it from the candidate set and from the selection. Class: NEW CAPABILITY — killed by a build that applies the floor to the trailing statistic instead of the event's own total depth; a second implementation that gates on the event's depth before the statistics are read passes."""
    series = _bursts()
    raised = _configuration(_method_table(floor=5.0))
    above = [_level_map(6.0, 1.0, "fit-above-floor")]

    result = _select(configuration=raised, series=series, level_maps=above).result

    # The first burst holds 4 mm and the six-step one 4.8, so a five-millimetre floor leaves both out: only the two
    # bursts whose own depth reaches it are candidates, and the candidate rate is counted on those two.
    assert [start for _, start, _ in result.events] == [START + 5000 * HOUR, START + 12000 * HOUR]
    assert result.rate_record is not None
    assert result.rate_record.candidate_events_per_year == pytest.approx(2 / _years(series))


def test_the_calendar_the_run_states_is_the_one_its_years_are_counted_over():
    """The covered days of the calendar, not the span of the index, are the record's years. Class: NEW CAPABILITY — killed by a build that counts the index span or the record's stamps instead of the calendar's covered days; a second implementation that sums the calendar's truth values and divides by 365.25 passes."""
    series = _bursts()
    calendar = _calendar(series)
    shortest = calendar.copy()
    shortest.iloc[1:] = False

    result = _select(series=series, calendar=shortest).result

    assert result.covered_years == pytest.approx(1 / 365.25)
    assert result.rate_record is not None
    assert result.rate_record.realized_rate == pytest.approx(4 * 365.25)
    assert result.rate_record.band == pytest.approx((365.25, 4 * 365.25))


def test_the_method_is_registered_without_a_pair_and_declares_the_inputs_it_reads():
    """A registration states the parameters, the statistics, the inputs it reads and that it has no legacy side. Class: NEW CAPABILITY — killed by a registration that names a pair, a private parameter subtype, or omits either input; a second implementation that declares the shared type and the same three inputs passes."""
    method = RAIN_METHODS.method(METHOD)

    assert method.pair is None
    assert method.parameters is ReturnPeriodParameters
    assert type(_parameters(_configuration())) is ReturnPeriodParameters
    assert method.statistics(_parameters(_configuration())) == (_trailing("1h"), _trailing("6h"))
    assert set(method.inputs) == {"parameters", LEVEL_MAPS, CALENDAR}
