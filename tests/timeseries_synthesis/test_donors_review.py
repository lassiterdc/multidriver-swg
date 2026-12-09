"""Probes of the donor decision: inputs the routes must refuse, and behaviour a caller leans on that must hold."""

from __future__ import annotations

import tomllib
from pathlib import Path

import numpy
import pandas
import pytest

from multidriver_swg import pairs
from multidriver_swg.timeseries_synthesis import donors
from multidriver_swg.timeseries_synthesis.donors import (
    ONE_EVENT_BOTH_DRIVERS,
    Attempt,
    DonorSearchError,
    DriverSpace,
    declared_support,
    driver_orders,
    first_valid,
    legacy_two_search,
    next_coupled_unit,
    one_event_both_drivers,
    ranked_neighbours,
    start_coupled,
)
from multidriver_swg.timeseries_synthesis.outcomes import DonorSequence, DonorUnitOutcome, OutcomeError

LEDGER = Path(donors.__file__).parents[1] / "divergence_ledger.toml"
POOL = pandas.DataFrame({"depth": [0.0, 1.0, 2.0, 3.0], "peak": [3.0, 2.0, 1.0, 0.0]}, index=[10, 11, 12, 13])
TARGET = pandas.DataFrame({"depth": [0.2], "peak": [0.1]})
SPACES = {"rain": DriverSpace(POOL, ("depth",)), "ntr": DriverSpace(POOL, ("peak",))}
ROUTES = ["legacy_two_search", "one_event_both_drivers"]


def _with(frame: pandas.DataFrame, column: str, row: int, value: float) -> pandas.DataFrame:
    changed = frame.copy()
    changed.loc[changed.index[row], column] = value
    return changed


@pytest.mark.parametrize("bad", [numpy.nan, numpy.inf, -numpy.inf])
def test_the_one_event_search_refuses_a_missing_or_infinite_statistic_in_the_pool(bad):
    with pytest.raises(ValueError):
        one_event_both_drivers(_with(POOL, "depth", 1, bad), TARGET, ["depth", "peak"], 2)


@pytest.mark.parametrize("bad", [numpy.nan, numpy.inf, -numpy.inf])
def test_the_one_event_search_refuses_a_missing_or_infinite_statistic_in_the_simulated_event(bad):
    with pytest.raises(ValueError):
        one_event_both_drivers(POOL, _with(TARGET, "peak", 0, bad), ["depth", "peak"], 2)


@pytest.mark.parametrize("bad", [numpy.nan, numpy.inf])
def test_the_legacy_ranking_refuses_a_missing_or_infinite_statistic(bad):
    with pytest.raises(ValueError):
        ranked_neighbours(_with(POOL, "depth", 1, bad), TARGET, ["depth", "peak"], 2)
    with pytest.raises(ValueError):
        ranked_neighbours(POOL, _with(TARGET, "depth", 0, bad), ["depth", "peak"], 2)


@pytest.mark.parametrize("count", [0, -1, True, 2.5, None])
def test_the_one_event_search_refuses_a_neighbour_count_that_is_not_a_positive_integer(count):
    with pytest.raises(DonorSearchError):
        one_event_both_drivers(POOL, TARGET, ["depth"], count)


@pytest.mark.parametrize("count", [0, -1, True, 2.5])
def test_a_drawn_search_refuses_a_neighbour_count_that_is_not_a_positive_integer(count):
    with pytest.raises(DonorSearchError):
        legacy_two_search(POOL, TARGET, ["depth"], count, generator=numpy.random.default_rng(1))


@pytest.mark.parametrize("count", [0, -1, True, 2.5])
@pytest.mark.parametrize("route", ROUTES)
def test_a_support_declaration_refuses_a_neighbour_count_that_is_not_a_positive_integer(route, count):
    with pytest.raises(DonorSearchError):
        declared_support(route, {"rain": (10, 11), "ntr": (12, 13)}, count)


@pytest.mark.parametrize("route", ROUTES)
def test_a_support_declaration_refuses_neighbours_for_other_drivers_than_the_two(route):
    with pytest.raises(DonorSearchError):
        declared_support(route, {"rain": (10, 11)}, 2)
    with pytest.raises(DonorSearchError):
        declared_support(route, {"rain": (10, 11), "ntr": (12, 13), "tide": (10, 11)}, 2)


@pytest.mark.parametrize("route", ROUTES)
def test_a_support_declaration_refuses_a_neighbour_list_that_is_not_as_long_as_the_count(route):
    with pytest.raises(DonorSearchError):
        declared_support(route, {"rain": (10, 11, 12), "ntr": (12, 13)}, 2)


def test_the_legacy_sequence_bound_is_reached_and_never_exceeded_by_the_coupled_retry():
    count = 3
    ranked = {"rain": ("r1", "r2", "r3"), "ntr": ("s1", "s2", "s3")}
    support = declared_support("legacy_two_search", ranked, count)
    state = start_coupled(
        {driver: list(order) for driver, order in ranked.items()},
        {"rain": lambda donor: Attempt.PASSED, "ntr": lambda donor: Attempt.PASSED},
    )
    for attribution in ["rain", "ntr"] * count:
        if state.unit is None:
            break
        state = next_coupled_unit(state, "failed", attribution)
    assert state.compositions == support.max_units


def test_a_coupled_retry_refuses_orders_or_rescalings_for_other_drivers_than_the_two():
    def passed(donor):
        return Attempt.PASSED

    with pytest.raises(DonorSearchError):
        start_coupled({"rain": ["r1"]}, {"rain": passed, "ntr": passed})
    with pytest.raises(DonorSearchError):
        start_coupled({"rain": ["r1"], "ntr": ["s1"]}, {"rain": passed})
    with pytest.raises(DonorSearchError):
        start_coupled({"rain": ["r1"], "ntr": ["s1"], "tide": ["t1"]}, {"rain": passed, "ntr": passed})


def test_a_supplied_outcome_that_is_not_a_map_of_the_two_drivers_is_refused_as_an_outcome_error():
    sequence = DonorSequence((DonorUnitOutcome(10, 1), DonorUnitOutcome(11, 2)))
    with pytest.raises(OutcomeError):
        driver_orders(SPACES, TARGET, 2, generator=numpy.random.default_rng(1), outcome=sequence)
    with pytest.raises(OutcomeError):
        driver_orders(SPACES, TARGET, 2, generator=numpy.random.default_rng(1), outcome={"rain": sequence})


def test_a_supplied_order_is_refused_when_the_neighbour_count_is_not_a_positive_integer():
    supplied = {"rain": DonorSequence((DonorUnitOutcome(10, 1),)), "ntr": DonorSequence((DonorUnitOutcome(13, 1),))}
    with pytest.raises(DonorSearchError):
        driver_orders(SPACES, TARGET, 0, generator=numpy.random.default_rng(1), outcome=supplied)


def test_orders_are_refused_for_a_target_of_several_rows_and_for_other_drivers():
    several = pandas.concat([TARGET, TARGET], ignore_index=True)
    with pytest.raises(DonorSearchError):
        driver_orders(SPACES, several, 2, generator=numpy.random.default_rng(1))
    with pytest.raises(DonorSearchError):
        driver_orders({"rain": SPACES["rain"]}, TARGET, 2, generator=numpy.random.default_rng(1))


def test_a_search_over_string_event_ids_returns_those_ids_under_both_routes():
    pool = POOL.set_axis(["a", "b", "c", "d"])
    assert ranked_neighbours(pool, TARGET, ["depth"], 2).iloc[0].tolist() == ["a", "b"]
    assert one_event_both_drivers(pool, TARGET, ["depth"], 2).iloc[0].tolist() == ["a", "b"]
    drawn = legacy_two_search(pool, TARGET, ["depth"], 2, generator=numpy.random.default_rng(3))
    assert sorted(drawn.iloc[0]) == ["a", "b"]


def test_a_one_neighbour_search_yields_the_nearest_event_alone_under_every_route():
    assert one_event_both_drivers(POOL, TARGET, ["depth"], 1).iloc[0].tolist() == [10]
    assert legacy_two_search(POOL, TARGET, ["depth"], 1, generator=numpy.random.default_rng(1)).iloc[0].tolist() == [10]


def test_donors_every_driver_marks_inapplicable_leave_both_searches_exhausted_with_no_attempt_counted():
    def skipped(donor):
        return Attempt.INAPPLICABLE

    state = start_coupled({"rain": ["r1", "r2"], "ntr": ["s1"]}, {"rain": skipped, "ntr": skipped})
    assert state.unit is None
    assert state.compositions == 0
    assert state.exhausted_drivers == ("rain", "ntr")
    assert (state.searches["rain"].attempts, state.searches["rain"].skips) == (0, 2)


def test_a_search_does_not_call_the_rescaling_again_after_the_donor_that_passed():
    asked = []

    def rescale(donor):
        asked.append(donor)
        return Attempt.PASSED

    search = first_valid("rain", ["r1", "r2", "r3"], rescale)
    assert asked == ["r1"]
    assert search.cursor == 1


def test_the_one_event_route_ties_stay_in_pool_order_when_every_column_is_constant():
    flat = pandas.DataFrame({"a": [4.0] * 4, "b": [7.0] * 4}, index=[3, 1, 2, 0])
    nearest = one_event_both_drivers(flat, pandas.DataFrame({"a": [4.0], "b": [7.0]}), ["a", "b"], 4)
    assert nearest.iloc[0].tolist() == [3, 1, 2, 0]


def test_the_donor_search_pair_is_registered_with_the_legacy_route_and_the_one_event_route_as_its_sides():
    sides = pairs.registered_pairs()["timeseries-synthesis.donor-search"]
    assert sides[pairs.PRE_REFACTOR] is donors.legacy_two_search
    assert sides[pairs.CURRENT] is donors.one_event_both_drivers


def test_every_registered_pair_has_a_ledger_entry_and_the_donor_entry_names_both_sides():
    ledger = tomllib.loads(LEDGER.read_text(encoding="utf-8"))
    entries = [entry for entry in ledger["pair"] if entry["id"] == "timeseries-synthesis.donor-search"]
    assert len(entries) == 1
    entry = entries[0]
    assert entry["diverges"] is True
    assert entry["pre_refactor"]["function"].endswith("donors:legacy_two_search")
    assert entry["current"]["function"].endswith(f"donors:{ONE_EVENT_BOTH_DRIVERS}")
    for field in ("changed", "why", "judged_correct_when"):
        assert entry[field].strip()
        assert "wrong" not in entry[field].lower()
    assert set(pairs.registered_pairs()) <= {item["id"] for item in ledger["pair"]}
