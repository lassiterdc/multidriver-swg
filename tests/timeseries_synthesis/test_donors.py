"""Tests of the donor decision: the two routes' rankings, the rank-weighted draw, skip and attempt accounting, the paired unit, the coupled retry, supplied outcomes and registration.

The fixtures are small tables whose rankings are worked out by hand.
"""

from __future__ import annotations

import warnings

import numpy
import pandas
import pytest

from multidriver_swg import pairs
from multidriver_swg.run_configuration.routes import RouteKnownIssueWarning, known_issue_report
from multidriver_swg.timeseries_synthesis import DECISIONS, donors
from multidriver_swg.timeseries_synthesis.decisions import RouteSelectionError
from multidriver_swg.timeseries_synthesis.donors import (
    Attempt,
    DonorSearchError,
    DonorUnit,
    DriverSpace,
    declared_support,
    driver_orders,
    first_valid,
    legacy_two_search,
    next_coupled_unit,
    one_event_both_drivers,
    one_event_units,
    rank_weights,
    ranked_neighbours,
    start_coupled,
)
from multidriver_swg.timeseries_synthesis.outcomes import DonorSequence, DonorUnitOutcome, OutcomeError, TideOffset

TIE_POOL = pandas.DataFrame({"a": [-1.0, 1.0, -1.0, 1.0]})
TIE_TARGET = pandas.DataFrame({"a": [0.0]})


def _sequence(*donors_in_order) -> DonorSequence:
    return DonorSequence(tuple(DonorUnitOutcome(donor, position) for position, donor in enumerate(donors_in_order, 1)))


def _scripted(results: dict) -> object:
    """A rescaling that answers by donor and counts the donors it was asked about."""

    def rescale(donor):
        rescale.asked.append(donor)
        return results[donor]

    rescale.asked = []
    return rescale


def test_the_legacy_ranking_keeps_the_order_scikit_learn_gives_equally_near_events():
    ranked = ranked_neighbours(TIE_POOL, TIE_TARGET, ["a"], 3)
    assert ranked.iloc[0].tolist() == [1, 2, 0]
    assert list(ranked.columns) == ["nbr_0", "nbr_1", "nbr_2"]


def test_the_one_event_ranking_keeps_equally_near_events_in_pool_order():
    nearest = one_event_both_drivers(TIE_POOL, TIE_TARGET, ["a"], 3)
    assert nearest.iloc[0].tolist() == [0, 1, 2]


def test_a_column_without_variance_is_scaled_by_one_and_leaves_the_ranking_to_the_other_column():
    pool = pandas.DataFrame({"flat": [5.0, 5.0, 5.0], "varied": [0.0, 2.0, 4.0]})
    target = pandas.DataFrame({"flat": [5.0], "varied": [3.8]})
    with warnings.catch_warnings():
        warnings.simplefilter("error")
        nearest = one_event_both_drivers(pool, target, ["flat", "varied"], 3)
    assert nearest.iloc[0].tolist() == [2, 1, 0]
    assert ranked_neighbours(pool, target, ["flat", "varied"], 1).iloc[0].tolist() == [2]


def test_the_one_event_search_standardises_each_column_before_measuring_distance():
    pool = pandas.DataFrame({"depth": [0.0, 100.0, 50.0], "peak": [0.0, 1.0, 0.4]}, index=["x", "y", "z"])
    target = pandas.DataFrame({"depth": [10.0], "peak": [0.9]})
    nearest = one_event_both_drivers(pool, target, ["depth", "peak"], 2)
    raw_nearest = ["x", "z"]  # by raw distance the depth column would decide
    assert nearest.iloc[0].tolist() == ["z", "x"]
    assert nearest.iloc[0].tolist() != raw_nearest


def test_a_search_changes_neither_frame_it_is_given():
    observed = pandas.DataFrame({"a": [1.0, 2.0, 3.0]}, index=[10, 20, 30])
    simulated = pandas.DataFrame({"a": [2.1]}, index=[7])
    before = (observed.copy(), simulated.copy())
    generator = numpy.random.default_rng(3)
    legacy_two_search(observed, simulated, ["a"], 3, generator=generator)
    one_event_both_drivers(observed, simulated, ["a"], 3)
    pandas.testing.assert_frame_equal(observed, before[0])
    pandas.testing.assert_frame_equal(simulated, before[1])


def test_the_ranked_table_holds_event_ids_and_the_simulated_index():
    observed = pandas.DataFrame({"a": [1.0, 2.0, 3.0]}, index=[10, 20, 30])
    simulated = pandas.DataFrame({"a": [1.1, 2.9]}, index=[7, 8])
    ranked = ranked_neighbours(observed, simulated, ["a"], 2)
    assert ranked.index.tolist() == [7, 8]
    assert ranked.to_numpy().tolist() == [[10, 20], [30, 20]]


def test_every_row_of_the_drawn_table_is_a_permutation_of_the_nearest_events():
    observed = pandas.DataFrame({"a": numpy.arange(8.0)}, index=range(100, 108))
    simulated = pandas.DataFrame({"a": [1.2, 5.5, 3.3]})
    table = legacy_two_search(observed, simulated, ["a"], 4, generator=numpy.random.default_rng(11))
    ranked = ranked_neighbours(observed, simulated, ["a"], 4)
    for row in table.index:
        assert sorted(table.loc[row]) == sorted(ranked.loc[row])


def test_the_draw_takes_the_nearest_event_first_in_proportion_to_one_over_its_rank():
    observed = pandas.DataFrame({"a": [0.0, 1.0, 2.0]})
    simulated = pandas.DataFrame({"a": [0.0] * 30_000})
    table = legacy_two_search(observed, simulated, ["a"], 3, generator=numpy.random.default_rng(5))
    ranked_first = ranked_neighbours(observed, simulated.iloc[:1], ["a"], 3).iloc[0].tolist()
    expected = rank_weights(3)
    for rank, donor in enumerate(ranked_first):
        share = float((table["nbr_0"] == donor).mean())
        assert share == pytest.approx(expected[rank], abs=0.02)


def test_the_same_seed_gives_the_same_order_and_another_seed_a_different_one():
    observed = pandas.DataFrame({"a": numpy.arange(6.0)})
    simulated = pandas.DataFrame({"a": numpy.linspace(0.0, 5.0, 40)})
    first = legacy_two_search(observed, simulated, ["a"], 5, generator=numpy.random.default_rng(1))
    again = legacy_two_search(observed, simulated, ["a"], 5, generator=numpy.random.default_rng(1))
    other = legacy_two_search(observed, simulated, ["a"], 5, generator=numpy.random.default_rng(2))
    pandas.testing.assert_frame_equal(first, again)
    assert not first.equals(other)


@pytest.mark.parametrize("count", [0, -1, True, 2.5])
def test_a_neighbour_count_that_is_not_a_positive_integer_is_refused(count):
    with pytest.raises(DonorSearchError, match="n_neighbors"):
        ranked_neighbours(TIE_POOL, TIE_TARGET, ["a"], count)


def test_a_search_without_columns_or_over_missing_columns_is_refused():
    with pytest.raises(DonorSearchError):
        one_event_both_drivers(TIE_POOL, TIE_TARGET, [], 2)
    with pytest.raises(DonorSearchError, match="missing"):
        one_event_both_drivers(TIE_POOL, TIE_TARGET, ["missing"], 2)


def test_each_driver_passes_over_failed_donors_and_the_unit_pairs_the_first_valid_of_each():
    rain = first_valid("rain", ["r1", "r2", "r3"], _scripted({"r1": Attempt.FAILED, "r2": Attempt.PASSED}))
    ntr = first_valid("ntr", ["s1", "s2", "s3"], _scripted({"s1": Attempt.PASSED}))
    assert (rain.position, rain.donor, ntr.position, ntr.donor) == (2, "r2", 1, "s1")
    state = start_coupled(
        {"rain": ["r1", "r2", "r3"], "ntr": ["s1", "s2", "s3"]},
        {
            "rain": _scripted({"r1": Attempt.FAILED, "r2": Attempt.PASSED}),
            "ntr": _scripted({"s1": Attempt.PASSED}),
        },
    )
    assert state.unit == DonorUnit(rain="r2", ntr="s1")
    assert state.compositions == 1


def test_inapplicable_donors_are_skips_and_not_attempts():
    search = first_valid(
        "ntr",
        ["s1", "s2", "s3", "s4"],
        _scripted({"s1": Attempt.INAPPLICABLE, "s2": Attempt.INAPPLICABLE, "s3": Attempt.FAILED, "s4": Attempt.PASSED}),
    )
    assert (search.position, search.skips, search.attempts) == (4, 2, 2)
    assert search.exhausted is False


def test_a_search_that_runs_out_of_donors_is_exhausted_with_its_counts():
    search = first_valid("rain", ["r1", "r2"], _scripted({"r1": Attempt.FAILED, "r2": Attempt.INAPPLICABLE}))
    assert (search.donor, search.position, search.attempts, search.skips, search.exhausted) == (None, None, 1, 1, True)


def test_a_rescaling_that_answers_with_something_else_is_refused():
    with pytest.raises(DonorSearchError):
        first_valid("rain", ["r1"], lambda donor: True)


def _coupled(rain_results, ntr_results, k=2):
    rain_order = [f"r{i}" for i in range(1, k + 1)]
    ntr_order = [f"s{i}" for i in range(1, k + 1)]
    return start_coupled(
        {"rain": rain_order, "ntr": ntr_order},
        {"rain": _scripted(rain_results), "ntr": _scripted(ntr_results)},
    )


ALL_PASS = {"r1": Attempt.PASSED, "r2": Attempt.PASSED, "r3": Attempt.PASSED}
NTR_PASS = {"s1": Attempt.PASSED, "s2": Attempt.PASSED, "s3": Attempt.PASSED}


def test_a_failure_attributed_to_rain_advances_only_the_rain_driver():
    state = _coupled(ALL_PASS, NTR_PASS)
    after = next_coupled_unit(state, "rain_attainment_missed", "rain")
    assert after.unit == DonorUnit(rain="r2", ntr="s1")
    assert after.compositions == 2
    assert after.searches["ntr"] is state.searches["ntr"]


def test_a_failure_attributed_to_ntr_advances_only_the_ntr_driver():
    after = next_coupled_unit(_coupled(ALL_PASS, NTR_PASS), "ntr_attainment_missed", "ntr")
    assert after.unit == DonorUnit(rain="r1", ntr="s2")


def test_a_failure_attributed_to_neither_driver_advances_both():
    after = next_coupled_unit(_coupled(ALL_PASS, NTR_PASS), "tide_window_short", None)
    assert after.unit == DonorUnit(rain="r2", ntr="s2")
    assert after.transitions == (("tide_window_short", None),)


def test_the_coupled_sequence_with_two_donors_a_driver_is_three_units_and_no_position_above_two():
    state = _coupled(ALL_PASS, NTR_PASS)
    units = [state.unit]
    for attribution in ("rain", "ntr"):
        state = next_coupled_unit(state, "attainment_missed", attribution)
        units.append(state.unit)
    assert units == [DonorUnit("r1", "s1"), DonorUnit("r2", "s1"), DonorUnit("r2", "s2")]
    assert state.compositions == 3
    assert all(state.searches[driver].position <= 2 for driver in ("rain", "ntr"))


def test_the_retry_continues_each_driver_past_donors_whose_own_rescaling_fails_and_keeps_counting():
    rain = {"r1": Attempt.PASSED, "r2": Attempt.INAPPLICABLE, "r3": Attempt.FAILED, "r4": Attempt.PASSED}
    state = _coupled(rain, NTR_PASS, k=4)
    after = next_coupled_unit(state, "rain_attainment_missed", "rain")
    assert after.unit == DonorUnit("r4", "s1")
    rain_search = after.searches["rain"]
    assert (rain_search.position, rain_search.attempts, rain_search.skips) == (4, 3, 1)
    assert after.compositions == 2


def test_a_driver_that_must_continue_with_no_further_donor_leaves_no_unit_and_no_new_composition():
    state = _coupled(ALL_PASS, NTR_PASS)
    after = next_coupled_unit(state, "rain_attainment_missed", "rain")
    ended = next_coupled_unit(after, "rain_attainment_missed", "rain")
    assert ended.unit is None
    assert ended.exhausted_drivers == ("rain",)
    assert ended.compositions == after.compositions
    assert ended.searches["ntr"].donor == "s1"


def test_a_search_with_no_passing_donor_at_the_start_holds_no_unit():
    state = _coupled({"r1": Attempt.FAILED, "r2": Attempt.FAILED}, NTR_PASS)
    assert state.unit is None
    assert state.compositions == 0
    assert state.exhausted_drivers == ("rain",)


@pytest.mark.parametrize("attribution", ["tide", ""])
def test_an_attribution_that_names_no_driver_is_refused(attribution):
    with pytest.raises(DonorSearchError, match="attributed"):
        next_coupled_unit(_coupled(ALL_PASS, NTR_PASS), "x", attribution)


def test_a_transition_needs_a_reason_and_a_state_that_holds_a_unit():
    state = _coupled(ALL_PASS, NTR_PASS)
    with pytest.raises(DonorSearchError, match="reason"):
        next_coupled_unit(state, " ", "rain")
    no_unit = _coupled({"r1": Attempt.FAILED, "r2": Attempt.FAILED}, NTR_PASS)
    with pytest.raises(DonorSearchError):
        next_coupled_unit(no_unit, "x", "rain")


def _spaces():
    pool = pandas.DataFrame({"depth": [0.0, 1.0, 2.0, 3.0], "peak": [3.0, 2.0, 1.0, 0.0]}, index=[10, 11, 12, 13])
    return {"rain": DriverSpace(pool, ("depth",)), "ntr": DriverSpace(pool, ("peak",))}


TARGET = pandas.DataFrame({"depth": [0.2], "peak": [0.1]})


def test_each_driver_gets_an_order_over_its_own_nearest_donors():
    orders = driver_orders(_spaces(), TARGET, 2, generator=numpy.random.default_rng(4))
    assert sorted(orders["rain"]) == [10, 11]
    assert sorted(orders["ntr"]) == [12, 13]


def test_a_supplied_order_is_used_without_touching_the_generator():
    generator = numpy.random.default_rng(4)
    state = generator.bit_generator.state
    supplied = {"rain": _sequence(11, 10), "ntr": _sequence(12, 13)}
    orders = driver_orders(_spaces(), TARGET, 2, generator=generator, outcome=supplied)
    assert orders == {"rain": (11, 10), "ntr": (12, 13)}
    assert generator.bit_generator.state == state


def test_a_supplied_order_naming_a_donor_outside_the_support_is_refused():
    supplied = {"rain": _sequence(11, 13), "ntr": _sequence(12, 13)}
    with pytest.raises(OutcomeError, match="outside") as caught:
        driver_orders(_spaces(), TARGET, 2, generator=numpy.random.default_rng(4), outcome=supplied)
    assert (caught.value.decision, caught.value.field) == ("donor", "unit")


def test_a_supplied_order_that_leaves_a_nearest_donor_out_or_repeats_one_is_refused():
    with pytest.raises(OutcomeError):
        driver_orders(
            _spaces(),
            TARGET,
            2,
            generator=numpy.random.default_rng(4),
            outcome={"rain": _sequence(10), "ntr": _sequence(12, 13)},
        )
    with pytest.raises(OutcomeError):
        driver_orders(
            _spaces(),
            TARGET,
            2,
            generator=numpy.random.default_rng(4),
            outcome={"rain": _sequence(10, 10), "ntr": _sequence(12, 13)},
        )


def test_a_supplied_order_whose_attempt_index_is_not_its_position_is_refused():
    wrong = DonorSequence((DonorUnitOutcome(10, 2), DonorUnitOutcome(11, 1)))
    with pytest.raises(OutcomeError, match="position"):
        driver_orders(
            _spaces(),
            TARGET,
            2,
            generator=numpy.random.default_rng(4),
            outcome={"rain": wrong, "ntr": _sequence(12, 13)},
        )


def test_an_outcome_of_another_decisions_type_is_refused_not_read_as_absent():
    with pytest.raises(OutcomeError):
        driver_orders(
            _spaces(),
            TARGET,
            2,
            generator=numpy.random.default_rng(4),
            outcome={"rain": TideOffset(0), "ntr": _sequence(12, 13)},
        )


def test_the_one_event_units_serve_both_drivers_with_the_nearest_event_first():
    pool = _spaces()["rain"].pool
    units = one_event_units(pool, TARGET, ["depth", "peak"], 3)
    assert [unit.rain for unit in units] == [12, 11, 13]
    assert all(unit.rain == unit.ntr for unit in units)


def test_a_supplied_one_event_sequence_is_checked_against_the_nearest_events_and_its_bound():
    pool = _spaces()["rain"].pool
    units = one_event_units(pool, TARGET, ["depth", "peak"], 3, outcome=_sequence(11, 12))
    assert units == (DonorUnit(11, 11), DonorUnit(12, 12))
    with pytest.raises(OutcomeError, match="outside"):
        one_event_units(pool, TARGET, ["depth", "peak"], 3, outcome=_sequence(10))
    with pytest.raises(OutcomeError, match="at most"):
        one_event_units(pool, TARGET, ["depth", "peak"], 2, outcome=_sequence(12, 11, 12))


def test_the_declared_support_and_length_bound_differ_by_route():
    ranked = {"rain": (10, 11), "ntr": (12, 13)}
    legacy = declared_support("legacy_two_search", ranked, 2)
    one_event = declared_support("one_event_both_drivers", ranked, 2)
    assert legacy.donors["rain"] == frozenset({10, 11}) and legacy.donors["ntr"] == frozenset({12, 13})
    assert (legacy.max_units, one_event.max_units) == (3, 2)
    with pytest.raises(DonorSearchError):
        declared_support("nearest", ranked, 2)


def test_the_donor_decision_offers_both_routes_with_no_default_and_a_neighbour_count_each():
    decision = DECISIONS.decision("donor")
    assert [route.name for route in decision.routes] == ["legacy_two_search", "one_event_both_drivers"]
    assert decision.default is None
    with pytest.raises(RouteSelectionError) as omitted:
        DECISIONS.select("donor", None, {"n_neighbors": 3})
    assert (omitted.value.decision, omitted.value.field) == ("donor", "route")
    with pytest.raises(RouteSelectionError, match="'nearest'") as unregistered:
        DECISIONS.select("donor", "nearest", {"n_neighbors": 3})
    assert unregistered.value.decision == "donor"
    with pytest.raises(RouteSelectionError) as missing:
        DECISIONS.select("donor", "one_event_both_drivers", {})
    assert (missing.value.decision, missing.value.field) == ("donor", "n_neighbors")


def test_the_legacy_route_warns_of_its_known_issue_and_the_one_event_route_has_none():
    legacy = DECISIONS.select("donor", "legacy_two_search", {"n_neighbors": 3})
    with pytest.warns(RouteKnownIssueWarning) as caught:
        report = known_issue_report([legacy.entry])
    assert len(caught) == len(legacy.entry.known_issues) == 1
    assert report.routes[0].name == "legacy_two_search"
    one_event = DECISIONS.select("donor", "one_event_both_drivers", {"n_neighbors": 3})
    with warnings.catch_warnings():
        warnings.simplefilter("error")
        known_issue_report([one_event.entry])


def test_the_two_routes_are_the_two_sides_of_one_registered_pair():
    sides = pairs.registered_pairs()["timeseries-synthesis.donor-search"]
    assert sides["pre_refactor"] is donors.legacy_two_search
    assert sides["current"] is donors.one_event_both_drivers
    assert DECISIONS.decision("donor").route("legacy_two_search").entry.function is donors.legacy_two_search
