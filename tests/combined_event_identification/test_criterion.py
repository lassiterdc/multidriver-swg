"""Tests of the criterion expression, the levels a selection is given, and the registry of its methods.

Every criterion here is built from pairs over statistics this package names, and every vector is written the way
`EventStatistics.vector` writes one: each statistic to its value, or to `None` where the record states none. The levels
and the rate records are built from the values a fit hands in, so what these tests check is what a selection reads.
"""

from __future__ import annotations

import ast
from pathlib import Path

import pandas as pd
import pytest

from multidriver_swg.combined_event_identification import (
    MULTI_DURATION_DESCRIPTION,
    AllOf,
    AnyOf,
    ConfigurationError,
    DuplicateMethodRegistration,
    LevelMap,
    MethodRegistry,
    Pair,
    RateRecord,
    ReturnPeriodParameters,
    SelectionResult,
    StatisticKey,
    UnknownMethodError,
    Verdict,
    check_floor,
    evaluate,
    event_statistics,
    keep,
    register_method,
)

SOURCE = Path(__file__).resolve().parents[2] / "src" / "multidriver_swg" / "combined_event_identification"
HOUR = pd.Timedelta(hours=1)
DAY = pd.Timedelta(hours=24)

# The durations of interest the multi-duration methods read one statistic each, and the one-step statistic every
# method's entry computes beside them.
DURATIONS = (HOUR, pd.Timedelta(hours=6), DAY)
PEAK = "peak"
START = pd.Timestamp("2020-01-01 00:00")


def _key(name: str, duration: pd.Timedelta | str | None = None) -> StatisticKey:
    """The `StatisticKey` naming `name` over `duration`."""
    return StatisticKey(name, duration)


def _trailing(duration: pd.Timedelta) -> StatisticKey:
    """The trailing-mean statistic of `duration`, which the multi-duration methods read."""
    return _key("trailing_mean", duration)


def _parameters(
    *,
    durations: tuple[pd.Timedelta, ...] = DURATIONS,
    return_period: float = 2.0,
    threshold_sources: dict[StatisticKey, str] | None = None,
    candidate_floor: float = 20.0,
    return_periods: dict[StatisticKey, float] | None = None,
) -> ReturnPeriodParameters:
    """The multi-duration parameters of one variable, with every duration's source fitted unless one is given."""
    return ReturnPeriodParameters(
        durations=durations,
        return_period=return_period,
        threshold_sources=(
            {_trailing(duration): "fitted" for duration in durations}
            if threshold_sources is None
            else threshold_sources
        ),
        candidate_floor=candidate_floor,
        return_periods={} if return_periods is None else return_periods,
    )


def _record(
    *,
    years: float,
    candidates: int,
    counts: list[int],
    level_maps: list[LevelMap] | None = None,
    kept_by_statistic: dict[StatisticKey, set[object]] | None = None,
) -> RateRecord:
    """The rate record of `counts`, over one level map per count and the selections the durations and the peak keep."""
    maps = (
        [
            LevelMap({_trailing(duration): 10.0 + index for duration in DURATIONS}, f"fit-{index}")
            for index in range(len(counts))
        ]
        if level_maps is None
        else level_maps
    )
    selections: dict[StatisticKey, set[object]] = {_key(PEAK): {"peak-only"}}
    for position, duration in enumerate(DURATIONS):
        selections[_trailing(duration)] = {f"{duration}-{event}" for event in range(position + 1)} | {"peak-only"}
    return RateRecord.over(
        years=years,
        candidate_count=candidates,
        level_maps=maps,
        kept_counts=counts,
        kept_by_statistic=selections if kept_by_statistic is None else kept_by_statistic,
        peak=_key(PEAK),
    )


def test_any_of_selects_when_a_defined_member_is_reached_and_returns_the_undefined_pair_beside_it():
    """An `any_of` over 1h and 24h selects with the 1h undefined and the 24h reached, naming the 1h pair unevaluated."""
    hour, day = Pair(_key("window_depth", HOUR), 10.0, "configured"), Pair(_key("window_depth", DAY), 50.0, "fitted")
    vector = {_key("window_depth", HOUR): None, _key("window_depth", DAY): 60.0}

    verdict = evaluate(AnyOf((hour, day)), vector)

    assert verdict.selected is True
    assert verdict.unevaluated == (hour,)


def test_any_of_does_not_select_with_one_statistic_undefined_and_the_other_unreached():
    """With the 1h undefined and the 24h below its threshold, nothing is reached and the 1h pair is still returned."""
    hour, day = Pair(_key("window_depth", HOUR), 10.0, "configured"), Pair(_key("window_depth", DAY), 50.0, "fitted")
    vector = {_key("window_depth", HOUR): None, _key("window_depth", DAY): 40.0}

    verdict = evaluate(AnyOf((hour, day)), vector)

    assert verdict.selected is False
    assert verdict.unevaluated == (hour,)


def test_all_of_selects_only_when_every_member_is_reached():
    """An `all_of` over two pairs selects with both reached, and refuses with one undefined and with one unreached."""
    first, second = (
        Pair(_key("window_depth", HOUR), 10.0, "configured"),
        Pair(_key("trailing_mean", DAY), 5.0, "fitted"),
    )
    both = AllOf((first, second))

    assert evaluate(both, {_key("window_depth", HOUR): 11.0, _key("trailing_mean", DAY): 6.0}).selected is True
    undefined = evaluate(both, {_key("window_depth", HOUR): 11.0, _key("trailing_mean", DAY): None})
    unreached = evaluate(both, {_key("window_depth", HOUR): 11.0, _key("trailing_mean", DAY): 4.0})

    assert undefined.selected is False
    assert undefined.unevaluated == (second,)
    assert unreached.selected is False
    assert unreached.unevaluated == ()


def test_every_pair_is_evaluated_so_the_unevaluated_set_is_complete_whichever_branch_selected():
    """A pair of a branch the selection never needed is still evaluated, so its missing statistic is reported."""
    hour, day = Pair(_key("window_depth", HOUR), 10.0, "configured"), Pair(_key("window_depth", DAY), 50.0, "fitted")

    verdict = evaluate(AnyOf((hour, day)), {_key("window_depth", HOUR): 11.0, _key("window_depth", DAY): None})

    assert verdict.selected is True
    assert verdict.unevaluated == (day,)


def test_a_nested_node_is_reached_exactly_when_it_selects():
    """An `all_of` inside an `any_of` reaches the outer node only when both of its own members are reached."""
    outer = AnyOf(
        (
            Pair(_key("window_depth", HOUR), 10.0, "configured"),
            AllOf(
                (
                    Pair(_key("trailing_mean", HOUR), 1.0, "fitted"),
                    Pair(_key("trailing_mean", DAY), 2.0, "fitted"),
                )
            ),
        )
    )

    reached = evaluate(
        outer, {_key("window_depth", HOUR): 0.0, _key("trailing_mean", HOUR): 2.0, _key("trailing_mean", DAY): 3.0}
    )
    half = evaluate(
        outer, {_key("window_depth", HOUR): 0.0, _key("trailing_mean", HOUR): 2.0, _key("trailing_mean", DAY): 1.0}
    )

    assert reached.selected is True
    assert half.selected is False


def test_a_statistic_the_vector_does_not_carry_states_no_value():
    """A vector missing a key is read exactly as a vector holding `None` for it: the pair is unevaluated."""
    day = Pair(_key("window_depth", DAY), 50.0, "fitted")

    assert evaluate(day, {}) == Verdict(selected=False, unevaluated=(day,))


def test_a_nan_value_was_evaluated_and_reaches_no_threshold():
    """A NaN is a value the record states and fails the comparison, so it is neither selected nor unevaluated."""
    day = Pair(_key("window_depth", DAY), 50.0, "fitted")

    verdict = evaluate(day, {_key("window_depth", DAY): float("nan")})

    assert verdict.selected is False
    assert verdict.unevaluated == ()
    assert day.reached(None) is False


def test_keep_returns_the_selected_events_in_the_order_given():
    """The filter keeps every event whose vector selects, in the caller's order, and no other."""
    day = Pair(_key("window_depth", DAY), 50.0, "fitted")
    vectors = {
        "second": {_key("window_depth", DAY): 60.0},
        "first": {_key("window_depth", DAY): 10.0},
        "third": {_key("window_depth", DAY): 50.0},
    }

    assert keep(["first", "second", "third"], vectors, day) == ("second", "third")


def test_keep_refuses_an_event_it_carries_no_vector_for():
    """An event with no vector is refused by name rather than dropped from the selection."""
    day = Pair(_key("window_depth", DAY), 50.0, "fitted")

    with pytest.raises(KeyError, match="carries no vector"):
        keep(["kept", "unread"], {"kept": {_key("window_depth", DAY): 60.0}}, day)


def test_a_pair_refuses_an_empirical_source_naming_the_parent_amendment():
    """The empirical threshold source is refused by name, and the refusal names the amendment that holds it."""
    with pytest.raises(ConfigurationError, match="OD-13"):  # planning-ref-ok: the refusal must name the amendment
        Pair(_key("window_depth", DAY), 50.0, "empirical")


def test_a_pair_refuses_a_missing_source_and_a_word_that_is_no_source():
    """A pair with no source, and one naming a word outside the closed set, are each refused."""
    with pytest.raises(ConfigurationError, match="threshold source"):
        Pair(_key("window_depth", DAY), 50.0, None)
    with pytest.raises(ConfigurationError, match="fitted"):
        Pair(_key("window_depth", DAY), 50.0, "measured")


def test_a_pair_refuses_a_threshold_no_finite_number_states():
    """A NaN threshold, and a threshold that is text, are refused: no value can be compared with either."""
    for threshold in (float("nan"), float("inf"), "50"):
        with pytest.raises(ConfigurationError, match="threshold"):
            Pair(_key("window_depth", DAY), threshold, "fitted")


def test_a_node_refuses_an_empty_branch_set_and_a_member_that_is_no_node():
    """A criterion states at least one branch, and a branch is a pair or another node."""
    with pytest.raises(ConfigurationError, match="no member"):
        AnyOf(())
    with pytest.raises(ConfigurationError, match="a pair or another node"):
        AllOf((Pair(_key("window_depth", DAY), 50.0, "fitted"), 50.0))


def test_a_statistic_return_period_overrides_the_variable_one():
    """The configured per-statistic return period is read for its own statistic, and the variable's for the others."""
    parameters = _parameters(return_period=2.0, return_periods={_trailing(DAY): 10.0})

    assert parameters.return_period_for(_trailing(DAY)) == 10.0
    assert parameters.return_period_for(_trailing(HOUR)) == 2.0


def test_a_return_period_naming_a_duration_outside_the_durations_of_interest_is_refused_by_key():
    """A per-statistic return period for a statistic the method does not model is refused, naming the key."""
    with pytest.raises(ConfigurationError, match="trailing_mean@25h"):
        _parameters(durations=(HOUR, DAY), return_periods={_trailing(pd.Timedelta(hours=25)): 5.0})


def test_a_threshold_source_that_is_unset_or_empirical_is_refused():
    """Every duration statistic's source is stated, the empirical source is refused by name, and no default stands in."""
    short = {_trailing(HOUR): "fitted", _trailing(DAY): "fitted"}
    with pytest.raises(ConfigurationError, match="states no threshold source"):
        _parameters(threshold_sources={_trailing(HOUR): "fitted"})
    with pytest.raises(ConfigurationError, match="OD-13"):  # planning-ref-ok: the refusal must name the amendment
        _parameters(threshold_sources={**short, _trailing(pd.Timedelta(hours=6)): "empirical"})


def test_a_duration_statistic_admits_the_fitted_source_alone_where_a_pair_admits_the_configured_one():
    """A parameter object refuses the configured word, whose threshold is a fitted level, and a pair still admits it."""
    parameters = _parameters()

    assert parameters.threshold_source_for(_trailing(DAY)) == "fitted"
    assert Pair(_key("window_depth", DAY), 50.0, "configured").source == "configured"
    with pytest.raises(ConfigurationError, match="configured"):
        _parameters(threshold_sources={_trailing(duration): "configured" for duration in DURATIONS})


def test_the_multi_duration_parameters_read_one_statistic_per_duration_of_interest():
    """The statistics the method reads are one trailing mean per duration, in the durations' own order."""
    parameters = _parameters()

    assert parameters.statistic_keys() == tuple(_trailing(duration) for duration in DURATIONS)
    assert parameters.threshold_source_for(_trailing(DAY)) == "fitted"


def test_check_floor_refuses_a_rain_level_whose_depth_over_its_duration_is_at_the_floor():
    """A 24-hour mean of 0.75 mm per hour is 18 mm over 24 hours, so a 20 mm floor refuses it and names the statistic."""
    level = {_trailing(DAY): 0.75}

    with pytest.raises(ConfigurationError, match="trailing_mean@24h"):
        check_floor(level, variable="rain", floor=20.0)
    with pytest.raises(ConfigurationError, match="at or below"):
        check_floor({_trailing(DAY): 20.0 / 24}, variable="rain", floor=20.0)


def test_check_floor_passes_a_rain_level_above_the_floor_in_the_floors_own_quantity():
    """The same 24-hour mean above 20 mm of depth passes, and a window depth is compared as the depth it already is."""
    check_floor({_trailing(DAY): 1.0}, variable="rain", floor=20.0)
    check_floor({_key("window_depth", DAY): 20.5}, variable="rain", floor=20.0)
    with pytest.raises(ConfigurationError, match="window_depth@24h"):
        check_floor({_key("window_depth", DAY): 20.0}, variable="rain", floor=20.0)


def test_check_floor_compares_a_surge_level_as_the_level_it_is():
    """A surge statistic is a level in feet, so the level itself is compared with the floor."""
    check_floor({_key("trailing_mean", DAY): 2.5}, variable="surge", floor=2.0)
    with pytest.raises(ConfigurationError, match="trailing_mean@24h"):
        check_floor({_key("trailing_mean", DAY): 2.0}, variable="surge", floor=2.0)


def test_a_level_map_refuses_no_level_a_repeated_fit_identity_and_names_its_levels():
    """A refit states one level per statistic and the identity of the fits, and its map is read-only."""
    refit = LevelMap({_trailing(DAY): 60.0}, "fits-2020")

    assert refit.level(_trailing(DAY)) == 60.0
    with pytest.raises(KeyError, match="trailing_mean@24h"):
        refit.level(_trailing(HOUR))
    with pytest.raises(ConfigurationError, match="states no level"):
        LevelMap({}, "fits-2020")
    with pytest.raises(ConfigurationError, match="identity"):
        LevelMap({_trailing(DAY): 60.0}, None)


def test_a_rate_record_gives_the_rate_of_the_first_refit_and_the_band_of_them_all():
    """Three refits keeping 4, 5 and 6 events in two years give a realized rate of 2.0 and a band of 2.0 to 3.0."""
    record = _record(years=2.0, candidates=10, counts=[4, 5, 6])

    assert record.realized_rate == pytest.approx(2.0)
    assert record.band == pytest.approx((2.0, 3.0))
    assert record.candidate_events_per_year == pytest.approx(5.0)
    assert record.fits_identity == "fit-0"


def test_a_rate_record_counts_the_events_a_statistic_adds_beyond_the_one_step_statistic():
    """The 24-hour statistic selects three events the peak does not, and the 1-hour one selects a single event."""
    record = _record(years=2.0, candidates=10, counts=[4])

    assert record.additions[_trailing(HOUR)] == 1
    assert record.additions[_trailing(DAY)] == 3
    assert set(record.additions) == {_trailing(duration) for duration in DURATIONS}


def test_a_rate_record_refuses_a_count_for_every_refit_a_selection_of_no_configured_statistic_and_no_year():
    """One count per refit, one selection per configured statistic and a peak, and a record of years, are required."""
    with pytest.raises(ValueError, match="one count is stated per refit"):
        _record(
            years=2.0,
            candidates=10,
            counts=[1, 2],
            level_maps=[LevelMap({_trailing(DAY): 10.0}, "fit-0")],
        )
    with pytest.raises(ValueError, match="keeps candidates and creates none"):
        _record(years=2.0, candidates=2, counts=[3])
    with pytest.raises(ValueError, match="states its selection"):
        _record(years=2.0, candidates=10, counts=[4], kept_by_statistic={_key("peak"): {"peak-only"}})
    with pytest.raises(ConfigurationError, match="positive"):
        _record(years=0.0, candidates=10, counts=[4])


def test_registering_one_method_name_twice_is_refused_when_the_second_module_is_imported():
    """A second registration of one name raises, because it would silently replace the first method's function."""
    registry = MethodRegistry()

    @register_method(registry, name="single_duration", parameters=dict, statistics=lambda parameters: ())
    def first(events, vectors):
        """The method a registry holds once."""
        return ()

    with pytest.raises(DuplicateMethodRegistration, match="single_duration"):
        register_method(registry, name="single_duration", parameters=dict, statistics=lambda parameters: ())(
            lambda events, vectors: ()
        )
    assert registry.method("single_duration").function is first
    assert registry["single_duration"].name == "single_duration"
    assert "single_duration" in registry


def test_a_method_lookup_of_a_name_the_registry_does_not_hold_names_the_names_it_does():
    """An entry point's lookup refuses an unknown method by name, and lists the methods the registry holds."""
    registry = MethodRegistry()

    @register_method(registry, name="single_duration", parameters=dict, statistics=lambda parameters: ())
    def method(events, vectors):
        """The one method the registry holds."""
        return ()

    with pytest.raises(UnknownMethodError, match="single_duration"):
        registry.method("largest")
    with pytest.raises(KeyError, match="not registered"):
        registry["largest"]
    assert registry.names() == ("single_duration",)
    assert registry.inputs("single_duration") == ()
    assert registry.pair("single_duration") is None


def test_the_multi_duration_description_cites_the_source_the_method_follows():
    """The published description names the five authors, the year, the journal, its volume and the article number."""
    citation = (
        "Cache, Bevacqua, Zscheischler, Müller-Thomy and Peleg (2025)",
        "Water Resources Research 61",
        "e2024WR039739",
    )

    for part in citation:
        assert part in MULTI_DURATION_DESCRIPTION
    assert not _cites("The method keeps the candidates that reach their level in one duration.")


def _cites(text: str) -> bool:
    """Whether `text` carries the source's five authors, its year, its journal and its article number.

    The control of the test above: a description without the citation must fail the same check, or the check would
    pass on any text and report a citation the description does not carry.
    """
    surnames = ("Cache", "Bevacqua", "Zscheischler", "Müller-Thomy", "Peleg")
    return (
        all(surname in text for surname in surnames)
        and "2025" in text
        and "Water Resources Research 61" in text
        and "e2024WR039739" in text
    )


def test_a_selection_result_derives_its_event_count_and_refuses_a_repeated_identifier():
    """The event count is the events' own length, and one identifier names one event."""
    statistics = event_statistics(
        pd.Series([1.0] * 3, index=pd.date_range(START, periods=3, freq=HOUR)),
        (),
        (DAY,),
        variable="rain",
        aggregation="mean",
    )
    criterion = Pair(_key("window_depth", DAY), 1.0, "configured")
    result = SelectionResult(
        method="single_duration",
        parameters=None,
        separation=pd.Timedelta(hours=12),
        events=(
            ("rain:radar:2020-01-01T00:00", START, START + HOUR),
            ("rain:radar:2020-02-01T00:00", START, START + HOUR),
        ),
        statistics=statistics,
        criterion=criterion,
        covered_years=1.0,
        realized_rate=2.0,
    )

    assert result.event_count == 2
    with pytest.raises(ValueError, match="more than once"):
        SelectionResult(
            method="single_duration",
            parameters=None,
            separation=pd.Timedelta(hours=12),
            events=(("rain:radar:2020-01-01T00:00", START, START), ("rain:radar:2020-01-01T00:00", START, START)),
            statistics=statistics,
            criterion=criterion,
        )


def test_the_criterion_module_reads_the_configuration_and_the_statistics_and_no_selection_module():
    """The module's imports are the two modules it reads, so a registry needs no selection module to be checked."""
    names = _imports(SOURCE / "criterion.py")

    assert {"configuration", "statistics"} <= {name.rsplit(".", 1)[-1] for name in names}
    assert not [name for name in names if name.endswith("_selection")]


def _imports(path: Path) -> set[str]:
    """Every module `path` imports, by name."""
    names: set[str] = set()
    for node in ast.walk(ast.parse(path.read_text(encoding="utf-8"))):
        if isinstance(node, ast.Import):
            names.update(alias.name for alias in node.names)
        elif isinstance(node, ast.ImportFrom):
            names.add(node.module or "")
    return names
