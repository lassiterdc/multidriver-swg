"""Tests of the tide decision: the routes, the redraw within a pool, the typed failure and its replay, and the composition.

The record is an hourly sine tide over four calendar years with a distinct, known value at every step, so a window can be
checked against the record row by row. A generator spy stands in for the seeded generator wherever a test asserts that
nothing was drawn.
"""

from __future__ import annotations

import warnings

import numpy
import pandas
import pytest

from multidriver_swg import dispatch, pairs
from multidriver_swg.run_configuration.main_configuration import (
    TimeseriesSynthesisConfiguration as Configuration,
)
from multidriver_swg.run_configuration.main_configuration import (
    TimeseriesSynthesisDecisionConfiguration as DecisionConfiguration,
)
from multidriver_swg.run_configuration.routes import RouteKnownIssueWarning
from multidriver_swg.timeseries_synthesis import forms, tide
from multidriver_swg.timeseries_synthesis.admission import PreflightError, PreflightInputs, PreflightMode, preflight
from multidriver_swg.timeseries_synthesis.decisions import DECISIONS, DecisionRegistry, RouteSelectionError
from multidriver_swg.timeseries_synthesis.outcomes import OutcomeError, TideFailure, TideOffset
from multidriver_swg.timeseries_synthesis.scenario import SCENARIO_DECISION_RECORD
from multidriver_swg.timeseries_synthesis.tide import (
    TIDE_DECISION_RECORD,
    TIDE_POOL_EMPTY,
    TideError,
    TideRecord,
    TideRoute,
    TideUnit,
    compose_tide,
    reached_inputs,
    resolve_window,
    tide_generator,
)

HOUR = pandas.Timedelta(1, unit="h")
YEARS = (2017, 2018, 2019, 2020)
DONOR_START = pandas.Timestamp("2020-06-15 03:00")
SEEDS = range(30)


class CountingGenerator:
    """A seeded generator that counts every draw it makes."""

    def __init__(self, seed: int = 0) -> None:
        self.inner, _ = tide_generator(seed, {})
        self.draws = 0

    def uniform(self, *args, **kwargs):
        self.draws += 1
        return self.inner.uniform(*args, **kwargs)

    def integers(self, *args, **kwargs):
        self.draws += 1
        return self.inner.integers(*args, **kwargs)


def _gen(seed: int):
    return tide_generator(seed, {})[0]


def _index(years=YEARS) -> pandas.DatetimeIndex:
    return pandas.date_range(f"{years[0]}-01-01", f"{years[-1]}-12-31 23:00", freq="1h", name="date_time")


def _record(years=YEARS, *, ntr: bool = False, year_levels: dict[int, float] | None = None) -> TideRecord:
    index = _index(years)
    values = numpy.sin(numpy.arange(len(index)) * 2 * numpy.pi / 12.42)
    for year, level in (year_levels or {}).items():
        values = values + numpy.where(index.year == year, level, 0.0)
    residual = pandas.Series(numpy.cos(numpy.arange(len(index)) / 7.0) / 5, index=index, name="ntr_ft") if ntr else None
    return TideRecord(pandas.Series(values, index=index, name="tide_ft"), residual)


def _unit(start=DONOR_START, length_hours: int = 6) -> TideUnit:
    return TideUnit(length=pandas.Timedelta(length_hours, unit="h"), step=HOUR, start=start)


def _route(name, record, generator=None, **parameters) -> TideRoute:
    return TideRoute(name, record, parameters, generator)


def _legacy(record, generator=None, recent_years=2, shift_window_hours=4) -> TideRoute:
    return _route(
        "legacy_recent_years", record, generator, recent_years=recent_years, shift_window_hours=shift_window_hours
    )


def _hole(record: TideRecord, where: str, *, as_missing_row: bool, ntr: bool = False) -> TideRecord:
    """The record with the step at `where` made missing: a missing row, or a row with no value."""
    stamp = pandas.Timestamp(where)
    tide_series, residual = record.tide.copy(), None if record.ntr is None else record.ntr.copy()
    if as_missing_row:
        tide_series = tide_series.drop(stamp)
        residual = None if residual is None else residual.drop(stamp)
    elif ntr:
        residual.loc[stamp] = numpy.nan
    else:
        tide_series.loc[stamp] = numpy.nan
    return TideRecord(tide_series, residual)


def _blank(record: TideRecord, mask: numpy.ndarray, *, ntr: bool = False) -> TideRecord:
    """The record with every step under `mask` holding no value, in the tide or in the NTR."""
    tide_series, residual = record.tide.copy(), None if record.ntr is None else record.ntr.copy()
    (residual if ntr else tide_series)[mask] = numpy.nan
    return TideRecord(tide_series, residual)


# ---- the legacy route ----


def test_the_legacy_route_takes_the_donor_date_from_a_recent_year_before_the_last_and_shifts_it_on_the_step():
    record = _record()
    seen = set()
    for seed in SEEDS:
        resolution = resolve_window(_unit(), _legacy(record, _gen(seed)))
        window = resolution.window
        assert resolution.reason is None and resolution.outcome == TideOffset(window.start_offset)
        assert window.source_year in (2018, 2019)
        anchor = DONOR_START.replace(year=window.source_year)
        assert window.start == anchor + window.shift
        assert abs(window.shift) <= 2 * HOUR and window.shift % HOUR == pandas.Timedelta(0, unit="ns")
        assert (window.start - record.origin) / HOUR == window.start_offset
        numpy.testing.assert_array_equal(window.tide.index, pandas.date_range(window.start, periods=7, freq="1h"))
        numpy.testing.assert_array_equal(window.tide.to_numpy(), record.tide.loc[window.tide.index].to_numpy())
        seen.add(window.source_year)
    assert seen == {2018, 2019}


def test_the_legacy_shift_is_one_draw_for_the_event_and_every_year_shares_it():
    record = _record()
    shifts = {resolve_window(_unit(), _legacy(record, _gen(seed))).window.shift for seed in SEEDS}
    assert shifts <= {pandas.Timedelta(n, unit="h") for n in range(-2, 3)} and len(shifts) > 1


@pytest.mark.parametrize("as_missing_row", [True, False], ids=["missing_row", "missing_value"])
def test_a_year_whose_segment_has_a_missing_step_is_redrawn_within_the_pool(as_missing_row):
    record = _hole(_record(), "2018-06-15 06:00", as_missing_row=as_missing_row)
    for seed in SEEDS:
        resolution = resolve_window(_unit(), _legacy(record, _gen(seed)))
        assert resolution.window.source_year == 2019
        assert 2019 in resolution.annual_mean_tide and set(resolution.annual_mean_tide) <= {2018, 2019}
        assert resolution.outcome == TideOffset(resolution.window.start_offset)


def test_a_pool_with_no_complete_segment_yields_the_typed_failure_with_every_rejected_offset():
    record = _blank(_record(), (_index().year == 2018) | (_index().year == 2019))
    resolution = resolve_window(_unit(), _legacy(record, _gen(3)))
    assert resolution.window is None and not resolution.ok and resolution.reason == TIDE_POOL_EMPTY
    assert isinstance(resolution.outcome, TideFailure) and resolution.outcome.exhausted is True
    assert len(resolution.outcome.rejected_offsets) == 2
    starts = sorted(record.origin + pandas.Timedelta(h, unit="h") for h in resolution.outcome.rejected_offsets)
    assert [stamp.year for stamp in starts] == [2018, 2019]
    shifts = {stamp - DONOR_START.replace(year=stamp.year) for stamp in starts}
    assert len(shifts) == 1, "every candidate year carries the one shift of the event"


def test_a_donor_date_that_exists_in_no_pool_year_leaves_an_empty_pool():
    leap_day = pandas.Timestamp("2020-02-29 03:00")
    resolution = resolve_window(_unit(leap_day), _legacy(_record(), _gen(0), recent_years=3))
    assert resolution.reason == TIDE_POOL_EMPTY and resolution.outcome == TideFailure(())


@pytest.mark.parametrize(
    ("unit", "month", "parameters", "field"),
    [
        (TideUnit(length=6 * HOUR, step=HOUR), None, {"recent_years": 2, "shift_window_hours": 4}, "start"),
        (_unit(), 6, {"recent_years": 2, "shift_window_hours": 4}, "month"),
        (_unit(), None, {"recent_years": 0, "shift_window_hours": 4}, "recent_years"),
        (_unit(), None, {"recent_years": True, "shift_window_hours": 4}, "recent_years"),
        (_unit(), None, {"recent_years": 2, "shift_window_hours": -1}, "shift_window_hours"),
        (_unit(), None, {"recent_years": 2, "shift_window_hours": float("nan")}, "shift_window_hours"),
    ],
    ids=["no_donor", "month_supplied", "zero_years", "boolean_years", "negative_window", "non_finite_window"],
)
def test_the_legacy_route_refuses_what_it_cannot_carry_and_names_the_field(unit, month, parameters, field):
    with pytest.raises((TideError, RouteSelectionError)) as caught:
        resolve_window(unit, TideRoute("legacy_recent_years", _record(), parameters, _gen(0)), month=month)
    assert caught.value.field == field


# ---- month matched, any year ----


def test_the_month_is_the_donors_and_the_window_starts_in_it_in_several_years():
    record = _record()
    years = set()
    for seed in SEEDS:
        window = resolve_window(_unit(), _route("month_matched_any_year", record, _gen(seed))).window
        assert window.start.month == DONOR_START.month
        years.add(window.start.year)
        numpy.testing.assert_array_equal(window.tide.to_numpy(), record.tide.loc[window.tide.index].to_numpy())
    assert len(years) > 1


def test_a_conventional_entry_takes_its_configured_month_and_needs_no_donor():
    record = _record()
    unit = TideUnit(length=6 * HOUR, step=HOUR)
    for seed in SEEDS:
        window = resolve_window(unit, _route("month_matched_any_year", record, _gen(seed)), month=3).window
        assert window.start.month == 3


def test_a_month_that_is_not_a_calendar_month_and_a_missing_month_without_a_donor_are_refused():
    route = _route("month_matched_any_year", _record(), _gen(0))
    for bad in (13, 0, True):
        with pytest.raises(TideError) as caught:
            resolve_window(_unit(), route, month=bad)
        assert caught.value.field == "month"
    with pytest.raises(TideError) as caught:
        resolve_window(TideUnit(length=6 * HOUR, step=HOUR), route)
    assert caught.value.field == "start"


def test_only_complete_segments_in_the_month_are_taken_whatever_the_draw_order():
    index = _index()
    record = _record()
    block = (index >= "2019-03-10 00:00") & (index <= "2019-03-10 09:00")  # ten steps: four complete starts
    keep = numpy.where(block, False, True)
    blanked = _blank(record, keep & (index.month == 3))
    for seed in SEEDS:
        window = resolve_window(_unit(), _route("month_matched_any_year", blanked, _gen(seed)), month=3).window
        assert pandas.Timestamp("2019-03-10 00:00") <= window.start <= pandas.Timestamp("2019-03-10 03:00")


def test_a_month_with_no_complete_segment_yields_the_failure_naming_every_start_of_the_month():
    index = _index()
    record = _blank(_record(), index.month == 3)
    resolution = resolve_window(_unit(), _route("month_matched_any_year", record, _gen(5)), month=3)
    assert resolution.reason == TIDE_POOL_EMPTY
    assert len(resolution.outcome.rejected_offsets) == int((index.month == 3).sum())
    assert len(set(resolution.outcome.rejected_offsets)) == len(resolution.outcome.rejected_offsets)


def test_the_annual_mean_tide_of_a_sampled_year_is_reported_and_refuses_no_segment():
    record = _record(year_levels={2018: 5.0})
    reported = {}
    for seed in SEEDS:
        resolution = resolve_window(_unit(), _route("month_matched_any_year", record, _gen(seed)))
        reported[resolution.window.start.year] = resolution.annual_mean_tide
    assert 2018 in reported, "a year with a very different annual mean is still sampled"
    assert reported[2018][2018] == pytest.approx(record.tide[record.tide.index.year == 2018].mean())
    assert reported[2018][2018] - reported[2019][2019] > 4


# ---- decomposed window ----


def test_the_decomposed_window_starts_within_the_window_around_the_donor_date_and_reads_the_ntr_with_it():
    record = _record(ntr=True)
    for seed in SEEDS:
        window = resolve_window(_unit(), _route("decomposed_window", record, _gen(seed), window_hours=8)).window
        assert abs(window.start - DONOR_START.replace(year=window.start.year)) <= 4 * HOUR
        numpy.testing.assert_array_equal(window.ntr.to_numpy(), record.ntr.loc[window.tide.index].to_numpy())
        assert window.ntr.index.equals(window.tide.index)


def test_the_decomposed_window_redraws_where_the_ntr_is_incomplete_and_not_only_the_tide():
    index = _index()
    record = _blank(_record(ntr=True), index.year != 2019, ntr=True)
    for seed in SEEDS:
        window = resolve_window(_unit(), _route("decomposed_window", record, _gen(seed), window_hours=8)).window
        assert window.start.year == 2019


def test_the_decomposed_window_refuses_a_record_with_no_ntr_and_a_unit_with_no_donor():
    route = _route("decomposed_window", _record(), _gen(0), window_hours=8)
    with pytest.raises(TideError) as caught:
        resolve_window(_unit(), route)
    assert caught.value.field == "ntr"
    route = _route("decomposed_window", _record(ntr=True), _gen(0), window_hours=8)
    with pytest.raises(TideError) as caught:
        resolve_window(TideUnit(length=6 * HOUR, step=HOUR), route)
    assert caught.value.field == "start"


# ---- outcomes: replay draws nothing ----


@pytest.mark.parametrize("name", ["legacy_recent_years", "month_matched_any_year", "decomposed_window"])
def test_a_recorded_offset_replays_the_same_window_with_no_draw(name):
    record = _record(ntr=True)
    parameters = {
        "legacy_recent_years": {"recent_years": 2, "shift_window_hours": 4},
        "month_matched_any_year": {},
        "decomposed_window": {"window_hours": 8},
    }[name]
    first = resolve_window(_unit(), TideRoute(name, record, parameters, _gen(4)))
    spy = CountingGenerator(99)
    replayed = resolve_window(_unit(), TideRoute(name, record, parameters, spy), outcome=first.outcome)
    assert spy.draws == 0
    assert replayed.window.start == first.window.start and replayed.outcome == first.outcome
    numpy.testing.assert_array_equal(replayed.window.tide.to_numpy(), first.window.tide.to_numpy())
    assert resolve_window(_unit(), TideRoute(name, record, parameters, None), outcome=first.outcome).ok


def test_an_offset_that_does_not_cover_the_segment_is_refused_at_the_tide_decision():
    record = _hole(_record(), "2018-06-15 06:00", as_missing_row=False)
    route = _legacy(record, None)
    covered = (pandas.Timestamp("2018-06-15 04:00") - record.origin) / HOUR
    with pytest.raises(OutcomeError) as caught:
        resolve_window(_unit(), route, outcome=TideOffset(covered))
    assert caught.value.field == "start_offset" and caught.value.decision == "tide"
    past_the_end = (record.tide.index[-1] - record.origin) / HOUR - 2
    with pytest.raises(OutcomeError):
        resolve_window(_unit(), route, outcome=TideOffset(past_the_end))


def test_a_recorded_failure_replays_without_a_draw_and_reproduces_the_same_failure():
    record = _blank(_record(), (_index().year == 2018) | (_index().year == 2019))
    drawn = resolve_window(_unit(), _legacy(record, _gen(3)))
    spy = CountingGenerator(50)
    replayed = resolve_window(_unit(), _legacy(record, spy), outcome=drawn.outcome)
    assert spy.draws == 0
    assert replayed.window is None and replayed.reason == TIDE_POOL_EMPTY and replayed.outcome == drawn.outcome


def test_a_recorded_failure_is_refused_when_the_pool_now_holds_a_complete_segment():
    broken = _blank(_record(), (_index().year == 2018) | (_index().year == 2019))
    failure = resolve_window(_unit(), _legacy(broken, _gen(3))).outcome
    with pytest.raises(OutcomeError) as caught:
        resolve_window(_unit(), _legacy(_record(), None), outcome=failure)
    assert caught.value.field == "rejected_offsets"


def test_a_recorded_failure_is_refused_when_the_pool_holds_a_start_the_failure_did_not_record():
    index = _index()
    broken = _blank(_record(), index.month == 3)
    failure = resolve_window(_unit(), _route("month_matched_any_year", broken, _gen(5)), month=3).outcome
    longer = _record((2017, 2018, 2019, 2020, 2021))
    longer = _blank(longer, longer.tide.index.month == 3)
    with pytest.raises(OutcomeError) as caught:
        resolve_window(_unit(), _route("month_matched_any_year", longer, None), outcome=failure, month=3)
    assert caught.value.field == "rejected_offsets"


def test_a_typed_failure_is_never_read_as_an_absent_outcome():
    spy = CountingGenerator(1)
    with pytest.raises(OutcomeError):
        resolve_window(_unit(), _legacy(_record(), spy), outcome=TideFailure((0.0, 1.0)))
    assert spy.draws == 0
    with pytest.raises(OutcomeError):
        resolve_window(_unit(), _legacy(_record(), spy), outcome=3.0)


def test_a_draw_without_a_generator_is_refused():
    with pytest.raises(TideError) as caught:
        resolve_window(_unit(), _legacy(_record(), None))
    assert caught.value.field == "generator"


def test_the_same_seed_gives_the_same_offset_and_other_seeds_give_others():
    record = _record()
    offsets = [
        resolve_window(_unit(), _legacy(record, tide_generator(seed, {})[0])).outcome for seed in (1, 1, 2, 3, 4, 5)
    ]
    assert offsets[0] == offsets[1]
    assert len(set(offsets)) > 1


def test_a_requested_extent_replaces_the_units_length():
    window = resolve_window(
        _unit(), _route("month_matched_any_year", _record(), _gen(1)), requested_extent=12 * HOUR
    ).window
    assert len(window.tide) == 13 and window.length == 12 * HOUR


def test_a_unit_whose_length_is_not_whole_steps_or_whose_step_is_not_positive_is_refused():
    with pytest.raises(TideError) as caught:
        TideUnit(length=pandas.Timedelta(90, unit="min"), step=HOUR)
    assert caught.value.field == "length"
    with pytest.raises(TideError) as caught:
        TideUnit(length=HOUR, step=-HOUR)
    assert caught.value.field == "step"


def test_a_unit_on_an_index_takes_the_modal_step_and_the_span_between_its_ends():
    index = pandas.to_timedelta(numpy.arange(8), unit="h")
    unit = TideUnit.on_index(index, DONOR_START, DONOR_START + 7 * HOUR)
    assert unit.step == HOUR and unit.length == 7 * HOUR and unit.count == 8


def test_a_record_must_be_a_strictly_increasing_time_indexed_series_and_its_ntr_must_share_its_times():
    index = _index((2017,))
    with pytest.raises(TideError) as caught:
        TideRecord(pandas.Series(range(len(index)), index=index[::-1]))
    assert caught.value.field == "tide"
    with pytest.raises(TideError) as caught:
        TideRecord(pandas.Series(1.0, index=index), pandas.Series(1.0, index=index[:-1]))
    assert caught.value.field == "ntr"


# ---- composition ----


def test_the_sampled_storm_tide_is_tide_plus_separated_ntr_plus_the_term_at_every_step():
    record = _record()
    window = resolve_window(_unit(), _route("month_matched_any_year", record, _gen(2))).window
    ntr = pandas.Series(numpy.linspace(-0.5, 1.2, 7), index=pandas.to_timedelta(numpy.arange(7), unit="h"), name="ntr")
    composed = compose_tide(window, ntr, 0.35)
    numpy.testing.assert_allclose(composed.series.to_numpy(), window.tide.to_numpy() + ntr.to_numpy() + 0.35)
    assert composed.series.index.equals(ntr.index) and composed.msl_term_status == "applied"


def test_the_legacy_storm_tide_is_tide_plus_raw_ntr_and_records_the_term_as_not_separated():
    window = resolve_window(_unit(), _legacy(_record(), _gen(2))).window
    raw = pandas.Series(numpy.arange(7, dtype=float), index=pandas.to_timedelta(numpy.arange(7), unit="h"))
    composed = compose_tide(window, raw, None, name="waterlevel_ft")
    numpy.testing.assert_allclose(composed.series.to_numpy(), window.tide.to_numpy() + raw.to_numpy())
    assert composed.msl_term_status == "not_separated" and composed.series.name == "waterlevel_ft"


def test_a_constant_rise_of_one_moves_a_storm_tide_of_one_and_three_to_two_and_four():
    flat = TideRecord(pandas.Series(0.0, index=_index((2018, 2019, 2020)), name="tide_ft"))
    window = resolve_window(
        TideUnit(length=HOUR, step=HOUR, start=DONOR_START), _route("month_matched_any_year", flat, _gen(1))
    ).window
    ntr = pandas.Series([1.0, 3.0], index=pandas.to_timedelta([0, 1], unit="h"))
    before, after = compose_tide(window, ntr, 0.0).series, compose_tide(window, ntr, 1.0).series
    assert before.tolist() == [1.0, 3.0] and after.tolist() == [2.0, 4.0]
    assert after.max() - before.max() == 1 and after.mean() - before.mean() == 1
    assert (after.max() - after.min()) == (before.max() - before.min()) == 2


def test_the_decomposed_window_composes_with_its_own_ntr_and_refuses_a_second_one():
    record = _record(ntr=True)
    window = resolve_window(_unit(), _route("decomposed_window", record, _gen(2), window_hours=8)).window
    composed = compose_tide(window, None, 0.1)
    numpy.testing.assert_allclose(composed.series.to_numpy(), window.tide.to_numpy() + window.ntr.to_numpy() + 0.1)
    with pytest.raises(TideError) as caught:
        compose_tide(window, window.ntr, 0.1)
    assert caught.value.field == "ntr"


@pytest.mark.parametrize("term", [float("nan"), float("inf"), True])
def test_a_term_that_is_not_a_finite_number_is_refused(term):
    window = resolve_window(_unit(), _legacy(_record(), _gen(2))).window
    ntr = pandas.Series(0.0, index=pandas.to_timedelta(numpy.arange(7), unit="h"))
    with pytest.raises(TideError) as caught:
        compose_tide(window, ntr, term)
    assert caught.value.field == "msl_term"


def test_an_ntr_of_another_length_or_none_for_a_route_that_reads_none_is_refused():
    window = resolve_window(_unit(), _legacy(_record(), _gen(2))).window
    with pytest.raises(TideError) as caught:
        compose_tide(window, pandas.Series([0.0, 1.0]), None)
    assert caught.value.field == "ntr"
    with pytest.raises(TideError) as caught:
        compose_tide(window, None, None)
    assert caught.value.field == "ntr"
    with pytest.raises(TideError):
        window.tide_on(pandas.RangeIndex(3))


# ---- the decision, the pair and the reached inputs ----


def test_the_tide_decision_registers_three_routes_with_explicit_selection_and_no_default():
    decision = DECISIONS.decision("tide")
    assert decision is TIDE_DECISION_RECORD
    assert [route.name for route in decision.routes] == [
        "legacy_recent_years",
        "month_matched_any_year",
        "decomposed_window",
    ]
    assert decision.policy.value == "explicit" and decision.default is None
    registry = DecisionRegistry()
    registry.register(decision)
    with pytest.raises(RouteSelectionError) as caught:
        registry.select("tide", None)
    assert caught.value.field == "route"
    with pytest.raises(RouteSelectionError) as caught:
        registry.select("tide", "legacy_recent_years", {"recent_years": 2})
    assert caught.value.field == "shift_window_hours"
    with pytest.raises(RouteSelectionError, match="month_matched_every_year"):
        registry.select("tide", "month_matched_every_year")


def test_a_route_bound_to_a_record_refuses_an_omitted_or_extra_parameter_naming_the_field():
    with pytest.raises(RouteSelectionError) as caught:
        TideRoute("legacy_recent_years", _record(), {"recent_years": 2})
    assert caught.value.field == "shift_window_hours"
    with pytest.raises(RouteSelectionError) as caught:
        TideRoute("month_matched_any_year", _record(), {"recent_years": 2})
    assert caught.value.field == "recent_years"


def test_the_legacy_route_warns_once_for_its_known_issue_and_the_current_routes_do_not():
    registry = DecisionRegistry()
    registry.register(TIDE_DECISION_RECORD)
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        registry.report([registry.select("tide", "legacy_recent_years", {"recent_years": 2, "shift_window_hours": 4})])
    assert [w.category for w in caught] == [RouteKnownIssueWarning]
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        registry.report(
            [
                registry.select("tide", "month_matched_any_year"),
                registry.select("tide", "decomposed_window", {"window_hours": 8}),
            ]
        )
    assert caught == []


def test_the_legacy_route_is_the_pre_refactor_side_of_its_pair_and_the_month_matched_route_the_current_side():
    pair = "timeseries-synthesis.legacy_recent_years"
    assert pairs.registered_pairs()[pair] == {
        "pre_refactor": tide.legacy_recent_years,
        "current": tide.month_matched_any_year,
    }
    assert dispatch.function_for(pair, dispatch.SideSelection(default_side="pre_refactor")) is tide.legacy_recent_years
    assert dispatch.function_for(pair, dispatch.SideSelection(default_side="current")) is tide.month_matched_any_year


def _tide_and_scenario_registry() -> DecisionRegistry:
    registry = DecisionRegistry()
    registry.register(TIDE_DECISION_RECORD)
    registry.register(SCENARIO_DECISION_RECORD)
    return registry


def _configuration(tide_route, scenario_route) -> Configuration:
    tide_entry = DecisionConfiguration(
        "tide",
        tide_route,
        {"recent_years": 2, "shift_window_hours": 4} if tide_route == "legacy_recent_years" else {},
    )
    entries = [tide_entry]
    if scenario_route is not None:
        entries.append(DecisionConfiguration("sea_level_scenario", scenario_route, {}))
    return Configuration(decisions=tuple(entries))


@pytest.mark.parametrize("mode", [PreflightMode.STOCHASTIC, PreflightMode.INJECTED_OUTCOMES])
def test_the_legacy_tide_route_selected_with_any_sea_level_scenario_is_refused_naming_the_conflict(mode):
    inputs = PreflightInputs(form="legacy_components", arm="legacy")
    registry = _tide_and_scenario_registry()
    with pytest.raises(PreflightError) as caught:
        preflight(_configuration("legacy_recent_years", "observed_epoch"), inputs, mode, decisions=registry)
    assert [(r.decision, r.field, r.value) for r in caught.value.refusals] == [("tide", "route", "legacy_recent_years")]
    assert "observed_epoch" in caught.value.refusals[0].reason
    preflight(_configuration("legacy_recent_years", None), inputs, mode, decisions=registry)
    sampled = PreflightInputs(form="sampled_components", arm="stochastic")
    preflight(_configuration("month_matched_any_year", "observed_epoch"), sampled, mode, decisions=registry)


def test_the_reached_inputs_of_each_arm_are_the_ones_its_selected_routes_read_in_the_forms_order():
    month_matched = {"tide": "month_matched_any_year", "sea_level_scenario": "observed_epoch"}
    assert reached_inputs("sampled_components", "stochastic", month_matched) == (
        forms.PREDICTED_TIDE_INPUT,
        forms.OBSERVED_BASELINE_INPUT,
    )
    assert reached_inputs("sampled_components", "stochastic", {**month_matched, "tide": "decomposed_window"}) == (
        forms.PREDICTED_TIDE_INPUT,
        forms.OBSERVED_RESIDUAL_INPUT,
        forms.OBSERVED_BASELINE_INPUT,
    )
    assert reached_inputs("legacy_components", "legacy", {"tide": "legacy_recent_years"}) == (
        forms.PREDICTED_TIDE_INPUT,
    )
    assert reached_inputs("coastal_only_constant", "scenario_relative", {"sea_level_scenario": "configured_rise"}) == (
        forms.SCENARIO_SOURCE_INPUT,
    )
    assert reached_inputs("coastal_only_constant", "absolute", {}) == ()


def test_the_decomposed_window_is_inapplicable_to_the_conventional_rainfall_target_arm():
    with pytest.raises(TideError, match="inapplicable") as caught:
        reached_inputs("sampled_components", "conventional_rainfall_target", {"tide": "decomposed_window"})
    assert caught.value.field == "route"
    assert reached_inputs("sampled_components", "conventional_rainfall_target", {"tide": "month_matched_any_year"}) == (
        forms.PREDICTED_TIDE_INPUT,
    )


@pytest.mark.parametrize(
    ("form", "arm", "routes"),
    [
        ("coastal_only_constant", "absolute", {"tide": "month_matched_any_year"}),
        ("legacy_components", "legacy", {"sea_level_scenario": "observed_epoch"}),
        ("sampled_components", "stochastic", {"tide": "month_matched_every_year"}),
    ],
)
def test_a_route_for_a_decision_the_arm_does_not_reach_is_refused(form, arm, routes):
    with pytest.raises(TideError):
        reached_inputs(form, arm, routes)
