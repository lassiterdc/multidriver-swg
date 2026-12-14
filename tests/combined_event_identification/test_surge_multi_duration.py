"""Tests of the surge multi-duration method: its table, its candidate set, its criterion and the rate record it publishes.

Every record below is invented in the form the adaptor delivers a surge product, an hourly index in feet, and every
configuration is invented in the form a run states one: a table per variable and the table of the method the run names.
The covered-day calendar is built by observed-record-assembly's own `product_calendar`, because the years a rate is
counted over are that system's statement about a delivered product and not a series' row count, and the refits arrive as
`LevelMap`s because a fit resolves return periods to levels outside this system.

The candidate floor is stated in feet and read against the events' own peaks: a surge record is a level, so a gate over a
sum of feet would keep an event on a figure neither the floor nor a trailing mean is in.
"""

from __future__ import annotations

from typing import Any

import pandas as pd
import pytest

from multidriver_swg import dispatch, pairs
from multidriver_swg.combined_event_identification import (
    RAIN_METHODS,
    SURGE_METHODS,
    ConfigurationError,
    DurationStepError,
    EventDefinitionConfiguration,
    LevelMap,
    NoPreRefactorSideError,
    RateRecord,
    ReturnPeriodParameters,
    UnknownMethodError,
    read_configuration,
    select_surge_events,
)
from multidriver_swg.combined_event_identification.pairing import COMBINATION_RULES
from multidriver_swg.combined_event_identification.statistics import StatisticKey
from multidriver_swg.combined_event_identification.surge_selection import (
    CALENDAR,
    LEVEL_MAPS,
    MULTI_DURATION_RETURN_PERIOD,
    surge_histogram_figure,
)
from multidriver_swg.observed_record_assembly import product_calendar
from tests.combined_event_identification.test_configuration import COMMENSURABILITY_ROUTES, COMMENSURABILITY_TABLE

HOUR = pd.Timedelta(hours=1)
START = pd.Timestamp("2020-01-01 00:00")
METHOD = MULTI_DURATION_RETURN_PERIOD

# The two durations of interest every configuration below models, and the candidate floor they are stated beside: a level
# in feet, which is the quantity a surge statistic and a surge floor are both stated in.
DURATIONS = ("1h", "6h")
FLOOR = 0.5
SHORT = "1h"
LONG = "6h"
PEAK_KEY = StatisticKey("peak")


def _trailing(duration: str) -> StatisticKey:
    """The trailing-mean statistic of `duration`, which the multi-duration method reads."""
    return StatisticKey("trailing_mean", duration)


def _series(values: list[float | None]) -> pd.Series:
    """One hourly surge record holding `values`, in feet, with `None` for a step it omits."""
    index = pd.date_range(START, periods=len(values), freq=HOUR, name="date_time")
    return pd.Series(values, index=index, name="surge_ft")


def _surge_values() -> list[float | None]:
    """A ten-day hourly record holding four separate surges, three of them candidates of the floor.

    The peak of each event is 3.0, 0.8, 2.6 and 0.3 feet: the flat 0.8 ft event is the one only a long duration's level
    keeps, and the 0.3 ft event is the one the floor leaves out of the candidate set before any level is read.
    """
    values: list[float | None] = [0.0] * 240
    values[10], values[11], values[12] = 2.6, 3.0, 2.6
    for hour in range(50, 56):
        values[hour] = 0.8
    values[90], values[91], values[92] = 2.5, 2.6, 2.5
    values[130], values[131], values[132] = 0.2, 0.3, 0.2
    return values


def _surges() -> pd.Series:
    """The ten-day record `_surge_values` states, as one series."""
    return _series(_surge_values())


def _calendar(series: pd.Series) -> pd.Series:
    """The covered-day calendar of the product `series` was delivered as, built by the observed-record system."""
    return product_calendar(series.to_frame("surge"), ("surge",))


def _level_map(short: float, long: float, fits: str = "fit-a", *, peak: float | None = None) -> LevelMap:
    """One refit's levels for the two durations of interest, beside the identity of its fits.

    `peak` states a level for the one-step statistic where the refit states one; a refit that states none is the ordinary
    case, because a duration's threshold is what the method models and the peak's own selection is only what an addition
    is counted against.
    """
    levels = {_trailing(SHORT): short, _trailing(LONG): long}
    if peak is not None:
        levels[PEAK_KEY] = peak
    return LevelMap(levels, fits)


def _levels() -> list[LevelMap]:
    """The three refits the method is handed: a loose, a middle and a strict one, in that order."""
    return [
        _level_map(1.0, 0.75, "fit-loose"),
        _level_map(1.4, 0.9, "fit-middle"),
        _level_map(2.2, 1.2, "fit-strict"),
    ]


def _sources(durations: tuple[str, ...] = DURATIONS) -> dict[str, str]:
    """The threshold source of each duration statistic, which every configuration states with no default."""
    return {f"trailing_mean@{duration}": "fitted" for duration in durations}


def _method_table(**changes: Any) -> dict[str, Any]:
    """A `multi_duration_return_period` table stating these parameters, with any key replaced by `changes`."""
    table: dict[str, Any] = {
        "durations": list(DURATIONS),
        "return_period": 2.0,
        "threshold_sources": _sources(),
        "candidate_floor": FLOOR,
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


def _surge_table(
    table: dict[str, Any] | None = None, *, method: str = METHOD, named: str | None = None
) -> dict[str, Any]:
    """The surge table a multi-duration run states: the event definition, the method name and that method's table."""
    return {
        "separation": "12h",
        "inactive_level": 0.0,
        "long_event": {"treatment": "none"},
        "missing_step": "inactive",
        "method": method if named is None else named,
        "methods": {method: _method_table() if table is None else table},
    }


def _configuration(table: dict[str, Any] | None = None, **changes: Any) -> EventDefinitionConfiguration:
    """A complete configuration read against the two real registries, with this method's table as it states it."""
    document: dict[str, Any] = {"rain": _rain_table(), "surge": _surge_table(table, **changes)}
    return read_configuration(
        {"combination": {"rule": "time_step_overlap"}, "commensurability": COMMENSURABILITY_TABLE, **document},
        rain_methods=RAIN_METHODS,
        surge_methods=SURGE_METHODS,
        combination_rules=COMBINATION_RULES,
        **COMMENSURABILITY_ROUTES,
    )


def _parameters(configuration: EventDefinitionConfiguration) -> object:
    """The parameter object the configuration read for the multi-duration method."""
    return configuration.surge_method_parameters[METHOD]


def _select(
    series: pd.Series,
    *,
    configuration: EventDefinitionConfiguration | None = None,
    side: dispatch.SideSelection | None = None,
    product: str = "gauge",
    **inputs: Any,
) -> Any:
    """The surge selection of `series` under these arguments, with the record, its calendar and its refits by default."""
    stated = _configuration() if configuration is None else configuration
    supplied: dict[str, Any] = {"calendar": _calendar(series), "level_maps": _levels()}
    supplied.update(inputs)
    return select_surge_events(series, stated, product, side or dispatch.SideSelection(), **supplied)


def _years(series: pd.Series) -> float:
    """The years of record `series` covers, counted on its own calendar in years of 365.25 days."""
    calendar = _calendar(series)
    return int(calendar.sum()) / 365.25


def test_the_method_keeps_every_candidate_that_reaches_a_level_in_at_least_one_duration():
    """The three candidates reaching a level of some duration are kept and the event under the floor is not.

    Class: NEW CAPABILITY — killed by a method that keeps an event on the first duration's level alone, which drops the
    flat 0.8 ft event, and by one that admits every independent event as a candidate, which reports the 0.3 ft event's
    candidate rate. A second correct implementation that tests each duration's own pair separately and keeps on any of
    them passes, because the criterion is an `any_of` over the durations' pairs and the durations' order is the
    configuration's.
    """
    series = _surges()
    selection = _select(series)
    result = selection.result
    identifiers = [identifier for identifier, _, _ in result.events]
    assert identifiers == [
        "surge:gauge:2020-01-01T10:00:00",
        "surge:gauge:2020-01-03T02:00:00",
        "surge:gauge:2020-01-04T18:00:00",
    ]
    assert selection.kept == tuple(identifiers)
    assert type(result.criterion).__name__ == "AnyOf"
    assert [str(pair.statistic) for pair in result.criterion.members] == ["trailing_mean@1h", "trailing_mean@6h"]


def test_an_event_reaching_only_the_long_durations_level_is_kept_where_the_short_one_alone_would_refuse_it():
    """The flat 0.8 ft event is under the 1h level of every refit and reaches the loose refit's 6h level.

    Class: NEW CAPABILITY — killed by a method that requires every duration to reach its level, which would drop this
    event and keep two; a second correct implementation that keeps each duration's selection independently passes,
    because no duration is required and any one reaches.
    """
    result = _select(_surges()).result
    label = result.statistics.events[1]
    assert result.statistics.value(label, _trailing(SHORT)) < _levels()[0].level(_trailing(SHORT))
    assert result.statistics.value(label, _trailing(LONG)) >= _levels()[0].level(_trailing(LONG))


def test_the_result_publishes_the_realized_rate_its_band_the_candidate_rate_and_each_statistics_additions():
    """The first refit's rate, the band across all three, the floor-gated candidate rate, and what each duration adds.

    Class: NEW CAPABILITY — killed by a record whose candidate count is every independent event (measured: 4 instead of
    3) or whose realized rate is the last refit's; a second correct implementation that counts the kept labels per refit
    rather than the vectors passes, because the two agree on a refit's own set.
    """
    series = _surges()
    result = _select(series).result
    record = result.rate_record
    years = _years(series)
    assert isinstance(record, RateRecord)
    assert record.realized_rate == pytest.approx(3 / years)
    assert record.candidate_events_per_year == pytest.approx(3 / years)
    assert record.band == pytest.approx((2 / years, 3 / years))
    assert record.fits_identity == "fit-loose"
    assert record.additions[_trailing(SHORT)] == 2
    assert record.additions[_trailing(LONG)] == 3


def test_a_refit_that_states_a_peak_level_counts_each_durations_additions_beyond_the_one_step_statistic():
    """The one-step statistic's own selection is what an addition is counted against, where the refit states its level.

    Class: NEW CAPABILITY — killed by additions counted against the union of the durations or against nothing; a second
    correct implementation that subtracts the peak's own set of kept events from each duration's set passes.
    """
    series = _surges()
    refit = _level_map(1.0, 0.75, "fit-with-peak", peak=2.55)
    result = _select(series, level_maps=[refit]).result
    record = result.rate_record
    assert record.additions[_trailing(SHORT)] == 0
    assert record.additions[_trailing(LONG)] == 1
    assert PEAK_KEY in record.statistics


def test_a_level_at_or_below_the_candidate_floor_refuses_the_run_naming_the_statistic_and_the_feet():
    """A floor above a level censors the selection, and the refusal says which statistic and in which quantity.

    Class: NEW CAPABILITY — killed by a build that compares a level with the floor in another quantity, which for a
    surge level would report a figure the level is not stated in; a second correct implementation that compares each
    level as the level it is passes.
    """
    configuration = _configuration(_method_table(candidate_floor=2.5))
    with pytest.raises(ConfigurationError) as refusal:
        _select(_surges(), configuration=configuration, level_maps=[_level_map(2.0, 1.6)])
    assert "candidate floor" in str(refusal.value)
    assert "ft" in str(refusal.value)


def test_a_refit_that_states_no_level_for_a_duration_of_interest_is_refused_naming_both():
    """A level set that cannot answer for every duration states no selection, so it is refused rather than read short.

    Class: NEW CAPABILITY — killed by a build that reads an unstated level as a duration that selected nothing; a second
    correct implementation that refuses the incomplete refit while naming its statistic passes.
    """
    refit = LevelMap({_trailing(SHORT): 1.0}, "fit-partial")
    with pytest.raises(ValueError) as refusal:
        _select(_surges(), level_maps=[refit])
    assert "fit-partial" in str(refusal.value)


def test_the_method_has_no_pre_refactor_side_and_a_pre_refactor_run_is_refused_by_its_name():
    """The method reproduces no legacy function, so a run that asks for that side is told the method has none.

    Class: NEW CAPABILITY — killed by a build that runs the current method under a pre-refactor request; a second
    correct implementation that refuses by the method's name at the entry point passes.
    """
    side = dispatch.SideSelection(default_side=pairs.PRE_REFACTOR)
    with pytest.raises(NoPreRefactorSideError) as refusal:
        _select(_surges(), side=side)
    assert METHOD in str(refusal.value)


def test_a_run_that_states_no_level_maps_is_refused_by_the_input_it_did_not_state():
    """A run with no fits has nothing to select with, and the refusal names the input rather than inventing a level.

    Class: NEW CAPABILITY — killed by a build that defaults to an empty level set or to a configured threshold; a second
    correct implementation that refuses the missing input by name before resolving a criterion passes.
    """
    series = _surges()
    with pytest.raises(ValueError) as refusal:
        select_surge_events(series, _configuration(), "gauge", dispatch.SideSelection(), calendar=_calendar(series))
    assert LEVEL_MAPS in str(refusal.value)


def test_a_duration_of_part_a_step_is_refused_before_any_level_is_read():
    """A window of part a step is no stretch of the record, and the entry refuses it before the method runs.

    Class: NEW CAPABILITY — killed by a build that rounds 90min to a whole step or that checks the durations after the
    criterion is resolved; a second correct implementation that calls the whole-step refusal before dispatch passes.
    """
    configuration = _configuration(_method_table(durations=["90min"], threshold_sources=_sources(("90min",))))
    with pytest.raises(DurationStepError) as refusal:
        _select(_surges(), configuration=configuration, level_maps=[_level_map(1.0, 0.75)])
    assert "90min" in str(refusal.value)


def test_the_table_is_closed_and_every_key_it_names_is_required():
    """A key outside the method's table is a setting nothing reads, and a named key left unset is a decision unmade.

    Class: NEW CAPABILITY — killed by a build that ignores unknown keys or defaults an absent one; a second correct
    implementation that refuses both by the key's dotted path passes.
    """
    with pytest.raises(ConfigurationError) as unknown:
        _configuration(_method_table(unmodelled=1))
    assert "surge.methods.multi_duration_return_period.unmodelled" in str(unknown.value)
    table = _method_table()
    del table["return_period"]
    with pytest.raises(ConfigurationError) as absent:
        _configuration(table)
    assert "surge.methods.multi_duration_return_period.return_period" in str(absent.value)


def test_the_candidate_floor_is_the_one_the_criterion_reads():
    """Raising the floor above a surge's peak drops it from the candidate set and from the selection.

    Class: NEW CAPABILITY — killed by a build that applies the floor to a trailing statistic instead of the event's own
    peak, which keeps the flat 0.8 ft event under a floor of 1.5; a second correct implementation that gates on the peak
    before the criterion is resolved passes.
    """
    series = _surges()
    loose = _select(series).result
    strict = _select(
        series,
        configuration=_configuration(_method_table(candidate_floor=1.5)),
        level_maps=[_level_map(2.0, 1.6)],
    ).result
    years = _years(series)
    assert loose.rate_record.candidate_events_per_year == pytest.approx(3 / years)
    assert strict.rate_record.candidate_events_per_year == pytest.approx(2 / years)
    assert len(strict.events) == 2


def test_the_calendar_the_run_states_is_the_one_its_years_are_counted_over():
    """The covered days of the calendar, not the span of the index or its row count, are the record's years.

    Class: NEW CAPABILITY — killed by a build that counts the index span or the record's stamps instead of the
    calendar's covered days; a second correct implementation that sums the calendar's truth values and divides by 365.25
    passes.
    """
    values = _surge_values()
    for hour in range(216, 240):
        values[hour] = None
    series = _series(values)
    uncovered = _calendar(series)
    covered = uncovered.copy()
    covered.iloc[-1] = True
    assert int(uncovered.sum()) < int(covered.sum())
    result = _select(series, calendar=covered).result
    assert result.covered_years == pytest.approx(int(covered.sum()) / 365.25)
    assert len(result.events) == 3


def test_the_method_is_registered_without_a_pair_and_declares_the_inputs_it_reads():
    """A registration states the shared parameter type, its statistics, the inputs it reads and that it has no legacy side.

    Class: NEW CAPABILITY — killed by a registration that names a pair, a private parameter subtype, or omits an input;
    a second correct implementation that declares the shared return-period type and the same three inputs passes.
    """
    method = SURGE_METHODS.method(METHOD)
    assert method.pair is None
    assert method.parameters is ReturnPeriodParameters
    assert set(method.inputs) == {"parameters", LEVEL_MAPS, CALENDAR}
    parameters = _parameters(_configuration())
    assert isinstance(parameters, ReturnPeriodParameters)
    assert method.statistics(parameters) == (_trailing(SHORT), _trailing(LONG))


def test_a_name_the_registry_does_not_hold_is_refused_rather_than_run_under_a_default_method():
    """The registry holds the method under the word a configuration states, and refuses a word it does not hold.

    Class: NEW CAPABILITY — killed by a method registered under another name or by a run that falls back to a default
    method; a second correct implementation that looks the name up in the registry and refuses an absent one passes.
    """
    assert METHOD in SURGE_METHODS.names()
    with pytest.raises(UnknownMethodError) as refusal:
        _configuration(named="multi_duration")
    assert "multi_duration" in str(refusal.value)


def test_the_surge_histogram_registers_no_pyplot_figure():
    """The histogram is drawn on the figure the chart builds, so the call leaves pyplot's figure list empty.

    Class: NEW CAPABILITY — killed by drawing the bars through pandas' `Series.hist`, whose `figure` fallback is
    evaluated even when a figure is passed and so registers a pyplot figure on every call; a second correct
    implementation that computes the same bins with `numpy.histogram` and draws them with `axes.bar` leaves the list
    empty as well. Why it is required: a registered figure is global state the next test or run inherits, and a check
    that pyplot holds no figure reds on it whichever module made the call.
    """
    import matplotlib.pyplot as pyplot

    pyplot.close("all")
    peaks = pd.Series([2.6, 2.7, 2.9, 3.1], name="max_surge_ft")
    series = pd.Series(1.0, index=pd.date_range(START, periods=24, freq="1h"))
    figure = surge_histogram_figure(peaks, series, 2.5, 2.4)
    assert figure.axes[0].patches, "the chart drew no bar, so the call did not reach the histogram it is about"
    assert pyplot.get_fignums() == []
