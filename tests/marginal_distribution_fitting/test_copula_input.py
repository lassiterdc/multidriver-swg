"""Check the copula input: complete events only, a clipped or ranked cell under an explicit route, published counts.

Every check builds a small event set and frozen `scipy.stats` fits and asks one property of the table. Every check
names the wrong implementation it is red under.
"""

from __future__ import annotations

import json
import math
from dataclasses import dataclass, field
from pathlib import Path

import numpy as np
import pytest
from scipy import stats

from multidriver_swg.dependence_modelling.census import build_census
from multidriver_swg.dependence_modelling.fit_input import read_fit_input
from multidriver_swg.marginal_distribution_fitting.chain_maps import BoxCox, ChainMap, Reflect
from multidriver_swg.marginal_distribution_fitting.copula_input import (
    COPULA_INPUT_ROUTES,
    SELECTION_POLICY,
    CopulaInputError,
    copula_input_table,
    legacy_unclipped_table,
    select_copula_input_route,
)
from multidriver_swg.pairs import CURRENT, PRE_REFACTOR, registered_pairs
from multidriver_swg.run_configuration import DependenceSelection, FitIdentifier, FitSetting

PAIR = "marginal-distribution-fitting.copula-input-values"
STATS = ("a", "b")


@dataclass(frozen=True)
class Event:
    """A stand-in event: identifier, class and the value or absence of each statistic."""

    identifier: str
    event_class: str
    values: dict = field(default_factory=dict)


def _fits() -> dict[str, ChainMap]:
    """Two unbounded fits, so no cell is on the boundary unless an observation is extreme."""
    return {"a": ChainMap(stats.norm(5.0, 2.0)), "b": ChainMap(stats.norm(0.0, 1.0))}


def _events(rows: list[tuple[str, str, object, object]]) -> list[Event]:
    return [Event(identifier, cls, {"a": a, "b": b}) for identifier, cls, a, b in rows]


def test_only_the_class_complete_events_are_rows_in_event_set_order() -> None:
    """Property: the rows are the class's events observing every modelled statistic, in event-set order, and `count` is their number.

    Class: an event of another class, a listed null, a NaN, an unlisted statistic, and an out-of-order identifier.
    Red under: imputing a missing statistic, keeping another class's events, sorting rows by identifier, or taking n from the whole event set.
    """
    events = _events(
        [
            ("z", "rain", 5.0, 0.1),
            ("other", "surge", 4.0, 0.2),
            ("null", "rain", None, 0.3),
            ("nan", "rain", 6.0, math.nan),
            ("c", "rain", 7.0, -0.4),
        ]
    )
    events.append(Event("unlisted", "rain", {"a": 1.0}))
    events.append(Event("m", "rain", {"a": 3.0, "b": 0.9}))

    table = copula_input_table(events, "rain", STATS, "rank")

    assert table.events == ("z", "c", "m")
    assert table.count == 3 == len(table.rows)
    assert table.columns == STATS
    assert [row[0] for row in table.rows] == pytest.approx([2 / 4, 3 / 4, 1 / 4])


def test_a_class_with_no_complete_event_is_refused_naming_the_class() -> None:
    """Property: a class none of whose events observes every statistic yields no table.

    Red under: returning an empty table that a later fit reads as a class with no data.
    """
    events = _events([("e1", "rain", 1.0, None), ("e2", "rain", None, 2.0)])
    with pytest.raises(CopulaInputError, match="rain"):
        copula_input_table(events, "rain", STATS, "rank")


@pytest.mark.parametrize("bad", [math.inf, -math.inf, "3", True])
def test_an_observation_that_is_not_a_finite_number_is_refused(bad: object) -> None:
    """Property: an infinite, text or truth-value observation is refused, never ranked or passed to a fit.

    Red under: casting a bool or numeric string to a float, or letting an infinity rank as the largest value.
    """
    events = _events([("e1", "rain", 1.0, 1.0), ("e2", "rain", bad, 2.0), ("e3", "rain", 3.0, 3.0)])
    with pytest.raises(CopulaInputError, match="e2"):
        copula_input_table(events, "rain", STATS, "rank")


def test_a_clipped_cell_lies_in_the_hazen_range_of_the_complete_events_and_an_inner_cell_is_the_fitted_cdf() -> None:
    """Property: under `fitted-marginal` every cell is in [0.5/n, 1 - 0.5/n], n the complete events, a cell inside equals the fit's CDF, and the clipped count is the cells moved.

    Class: one observation far in each tail, one inside, and an incomplete event that must not enter n.
    Red under: clipping at n of the whole class, not clipping, clipping at 1/n, or counting only the cells at 0 or 1.
    """
    events = _events(
        [("e1", "rain", -50.0, 0.0), ("e2", "rain", 5.0, 0.5), ("e3", "rain", 90.0, -0.5), ("e4", "rain", 6.0, 0.2)]
    )
    events.append(Event("skipped", "rain", {"a": 5.0}))
    fits = _fits()

    table = copula_input_table(events, "rain", STATS, "fitted-marginal", fits)

    low = 0.5 / 4
    rows = np.array(table.rows)
    assert rows.min() >= low and rows.max() <= 1 - low
    assert rows[0, 0] == pytest.approx(low) and rows[2, 0] == pytest.approx(1 - low)
    inner = fits["a"].forward(np.array([5.0, 6.0]))
    assert rows[[1, 3], 0] == pytest.approx(inner)
    assert rows[:, 1] == pytest.approx(fits["b"].forward(np.array([0.0, 0.5, -0.5, 0.2])))
    assert table.clipped_cells == {"a": 2, "b": 0}
    assert table.clipped_count == 2


def test_the_zero_or_one_count_is_the_fitted_boundary_cells_before_the_clip() -> None:
    """Property: the 0-or-1 count is the number of cells the fit put exactly on 0 or 1, counted before the clip moved them.

    Class: a fit with a fixed lower bound (Box-Cox exponent 1, shift 0: real values at or below 0 map to 0) and a reflected fit with an upper bound (a value at the bound maps to 1).
    Red under: counting after the clip (always 0), or counting cells equal to 0 only.
    """
    fits = {"a": ChainMap(stats.expon(), (BoxCox(1.0, 0.0),)), "b": ChainMap(stats.expon(), (Reflect(10.0),))}
    events = _events([("e1", "rain", 0.0, 10.0), ("e2", "rain", 2.0, 4.0), ("e3", "rain", 3.0, 10.0)])

    table = copula_input_table(events, "rain", STATS, "fitted-marginal", fits)

    assert table.zero_or_one_cells == {"a": 1, "b": 2}
    assert all(table.clipped_cells[name] >= table.zero_or_one_cells[name] for name in STATS)
    assert 0.0 not in np.array(table.rows) and 1.0 not in np.array(table.rows)


def test_the_rank_route_gives_average_rank_over_n_plus_one_and_counts_tied_cells() -> None:
    """Property: under `rank` each cell is the observation's average rank over n + 1, no cell is 0 or 1, and tied cells are counted per column.

    Class: a tie group of two in one column, a column with no tie, and no fit given.
    Red under: ranking ties by order of appearance, dividing by n, or reading a fit the route does not use.
    """
    events = _events(
        [("e1", "rain", 10.0, 3.0), ("e2", "rain", 20.0, 1.0), ("e3", "rain", 20.0, 2.0), ("e4", "rain", 5.0, 4.0)]
    )

    table = copula_input_table(events, "rain", STATS, "rank")

    assert np.array(table.rows)[:, 0] == pytest.approx([2 / 5, 3.5 / 5, 3.5 / 5, 1 / 5])
    assert np.array(table.rows)[:, 1] == pytest.approx([3 / 5, 1 / 5, 2 / 5, 4 / 5])
    assert table.tied_cells == {"a": 2, "b": 0}
    assert table.zero_or_one_cells is None and table.clipped_cells is None and table.clipped_count is None
    document = table.to_document()
    assert "clipped_count" not in document and "zero_or_one_cells" not in document


def test_a_single_complete_event_gets_the_middle_cell_under_both_routes() -> None:
    """Property: n = 1 gives 0.5 in every cell, because the clip range and the rank over n + 1 both collapse to it.

    Red under: a clip that reads n - 1 (division by zero) or a rank over n.
    """
    events = _events([("only", "rain", 1000.0, -1000.0)])
    ranked = copula_input_table(events, "rain", STATS, "rank")
    fitted = copula_input_table(events, "rain", STATS, "fitted-marginal", _fits())
    assert ranked.rows == ((0.5, 0.5),)
    assert fitted.rows == ((0.5, 0.5),)


def test_the_pre_refactor_side_passes_an_exact_boundary_cell_through_and_the_current_side_does_not() -> None:
    """Property: the legacy table writes the fit's CDF unclipped, a cell of exactly 1 included, where the current side moves it inside.

    Class: the two sides on one event set with a boundary observation.
    Red under: a legacy side that clips (the pair would not differ), or a current side that leaves the 1.
    """
    fits = {"a": ChainMap(stats.expon(), (Reflect(10.0),)), "b": ChainMap(stats.norm())}
    events = _events([("e1", "rain", 10.0, 0.0), ("e2", "rain", 3.0, 1.0), ("e3", "rain", 4.0, -1.0)])

    legacy = legacy_unclipped_table(events, "rain", STATS, fits)
    current = copula_input_table(events, "rain", STATS, "fitted-marginal", fits)

    assert legacy.rows[0][0] == 1.0
    assert current.rows[0][0] == pytest.approx(1 - 0.5 / 3)
    assert legacy.clipped_cells is None
    assert legacy.zero_or_one_cells == current.zero_or_one_cells == {"a": 1, "b": 0}
    assert legacy.events == current.events


def test_the_pair_is_registered_with_both_sides() -> None:
    """Property: the registry holds the pair with the legacy function as pre-refactor and the table builder as current.

    Red under: a decorator on the wrong side, or one side missing.
    """
    sides = registered_pairs()[PAIR]
    assert sides[PRE_REFACTOR] is legacy_unclipped_table
    assert sides[CURRENT] is copula_input_table


@pytest.mark.parametrize("value", ["", "Rank", "fitted_marginal", "none"])
def test_a_route_value_that_is_not_registered_is_refused_naming_it_and_the_policy(value: str) -> None:
    """Property: a route outside `fitted-marginal` and `rank` is refused, naming the value and the selection policy; there is no default.

    Red under: falling back to one route for an unrecognised spelling.
    """
    with pytest.raises(CopulaInputError, match=SELECTION_POLICY) as caught:
        select_copula_input_route(value)
    assert repr(value) in str(caught.value)
    with pytest.raises(CopulaInputError):
        copula_input_table(_events([("e1", "rain", 1.0, 1.0)]), "rain", STATS, value, _fits())
    assert set(COPULA_INPUT_ROUTES) == {"fitted-marginal", "rank"}


def test_the_fitted_route_refuses_a_missing_fit_and_names_the_statistic() -> None:
    """Property: `fitted-marginal` with no fit for a modelled statistic is refused naming it, not read as an unclipped identity.

    Red under: defaulting a missing fit to the empirical CDF.
    """
    events = _events([("e1", "rain", 1.0, 1.0), ("e2", "rain", 2.0, 2.0)])
    with pytest.raises(CopulaInputError, match="'b'"):
        copula_input_table(events, "rain", STATS, "fitted-marginal", {"a": _fits()["a"]})
    with pytest.raises(CopulaInputError):
        copula_input_table(events, "rain", STATS, "fitted-marginal", None)


@pytest.mark.parametrize("route", ["rank", "fitted-marginal"])
def test_the_published_table_is_read_unchanged_by_the_fit_input_reader_and_the_census(
    route: str, tmp_path: Path
) -> None:
    """Property: `to_document` is accepted by `read_fit_input` and the census sees the table's rows as the class's complete events.

    Class: both routes and an incomplete event.
    Red under: a document whose count differs from its rows, keys the reader does not read, or rows cut from other events.
    """
    events = _events(
        [("e1", "rain", 4.0, 0.3), ("e2", "rain", None, 0.1), ("e3", "rain", 6.0, -0.2), ("e4", "rain", 5.5, 0.9)]
    )
    table = copula_input_table(events, "rain", STATS, route, _fits())
    copula_path = tmp_path / "copula_input.json"
    accepted_path = tmp_path / "accepted.json"
    event_path = tmp_path / "events.json"
    copula_path.write_text(json.dumps({"classes": {"rain": table.to_document()}}), encoding="utf-8")
    accepted = {name: {"fit_identifier": f"rain.{name}.norm.identity"} for name in STATS}
    accepted_path.write_text(json.dumps({"classes": {"rain": {"accepted": accepted}}}), encoding="utf-8")
    event_path.write_text(
        json.dumps({"events": [{"id": e.identifier, "class": e.event_class, "statistics": e.values} for e in events]}),
        encoding="utf-8",
    )
    selection = DependenceSelection(
        "rain",
        tuple(FitIdentifier("rain", name, "norm", ("identity",)) for name in STATS),
        FitSetting("aic", "mle", "tau", False),
    )

    inputs = read_fit_input(accepted_path, copula_path, {"rain": list(STATS)}, [selection])
    census = build_census(event_path, inputs)

    assert inputs["rain"].route == route
    assert inputs["rain"].events == ("e1", "e3", "e4")
    assert inputs["rain"].table == pytest.approx(np.array(table.rows))
    assert "rain" in census
