"""Tests of the two shared tests: the pairwise tau test and the battery of two-sample tests, each beside its legacy side.

Every draw function below is deterministic or seeded from the generator the test passes, so each result is a fixed
number for a given commit. The legacy sides are fetched through the dispatcher, as a run that selected them would.

The routes a test needs beyond the named defaults are built here as local `Route` records and handed to the function
as a `ValidationRoutes` record, so no test changes a registry and none depends on a route a later chunk registers.
A tau statistic that returns the first value of its first column lets a test script the observed statistic and each
drawn one exactly, which is how the cases measured in the design (a reference of 40 evenly spaced taus, a tie made on
the observed side only, one realization repeated) are posed without a rank correlation in between.
"""

from __future__ import annotations

import ast
import dataclasses
import inspect
import math
import tomllib
from pathlib import Path

import numpy
import pandas
import pytest
from scipy import stats

from multidriver_swg import pairs
from multidriver_swg.dispatch import SideSelection, function_for
from multidriver_swg.generator_validation import shared_tests
from multidriver_swg.generator_validation.routes import (
    DEFAULT_ROUTES,
    TAU_REPORT_DECISION,
    TAU_STATISTIC_DECISION,
    TWO_SAMPLE_BATTERY_DECISION,
    ResolvedRoute,
    Route,
    ValidationRoutes,
)
from multidriver_swg.generator_validation.shared_tests import (
    BATTERY_COLUMNS,
    TauTestResult,
    bootstrap_draw,
    declare_draw,
    pairwise_tau_test,
    two_sample_tests,
)
from multidriver_swg.run_configuration.routes import RouteEntry

PRE_REFACTOR = SideSelection(default_side=pairs.PRE_REFACTOR)
TAU_PAIR = "generator-validation.pairwise-tau-test"
TWO_SAMPLE_PAIR = "generator-validation.two-sample-tests"
WELCH = "Welch’s t-test (unequal variances)"
BATTERY = [
    "Cramer-von Mises",
    "Kolmogorov-Smirnov",
    "Mann-Whitney U",
    "Wilcoxon rank-sum",
    "Student’s t-test (equal variances)",
    WELCH,
    "Anderson-Darling",
]
LEDGER = Path(shared_tests.__file__).parents[1] / "divergence_ledger.toml"
PACKAGE = Path(shared_tests.__file__).parent

# The library warns when it floors or caps an Anderson-Darling p-value, and the battery publishes that bound itself.
pytestmark = pytest.mark.filterwarnings("ignore::UserWarning")


# --- routes built for the tests -------------------------------------------------------------------------------------


def _routes(*, statistic=None, report=None, battery=None) -> ValidationRoutes:
    """The default record with any of its three selections replaced by a resolved route."""
    return ValidationRoutes(
        tau_statistic=statistic or DEFAULT_ROUTES.tau_statistic,
        tau_report=report or DEFAULT_ROUTES.tau_report,
        two_sample_battery=battery or DEFAULT_ROUTES.two_sample_battery,
    )


def _statistic_route(name: str, function) -> ResolvedRoute:
    return ResolvedRoute(Route(RouteEntry(TAU_STATISTIC_DECISION, name, function), interface=function))


def _report_route(name: str, function) -> ResolvedRoute:
    return ResolvedRoute(Route(RouteEntry(TAU_REPORT_DECISION, name, function), interface=function))


def _battery_route(name: str, tests, *, randomized: bool = False, settings=None) -> ResolvedRoute:
    route = Route(RouteEntry(TWO_SAMPLE_BATTERY_DECISION, name, lambda: tests), interface=tests, randomized=randomized)
    return ResolvedRoute(route, settings or {})


UNDEFINED = 99.0


def _first_value(x, y) -> float:
    """A tau statistic that reads the first value of the first column, so a test scripts each statistic exactly.

    The value `UNDEFINED` stands for a statistic that is undefined, which a missing value in the table cannot, since
    a row with a missing value leaves the complete rows.
    """
    value = float(x.iloc[0])
    return math.nan if value == UNDEFINED else value


SCRIPTED = _statistic_route("scripted", _first_value)


def _percentile_only(t, reference, alpha, calibration):
    """A report route that publishes the percentile and no p-value, and decides as the default does on a match."""
    defined = [value for value in reference if not math.isnan(value)]
    fields = {"statistic": t, "percentile": sum(value <= t for value in defined) / len(defined)}
    decision = None
    if calibration == "matched":
        decision = "reject" if min(fields["percentile"], 1 - fields["percentile"]) * 2 <= alpha else "fail to reject"
    return fields, decision


PERCENTILE_ONLY = _report_route("percentile_only", _percentile_only)


def _scripted_observed(value: float, rows: int = 3) -> pandas.DataFrame:
    """An observed pair whose scripted statistic is `value`."""
    return pandas.DataFrame({"a": [value] * rows, "b": range(rows)})


def _scripted_draw(values, rows_held: int | None = None, **declaration):
    """A draw whose k-th table has the scripted statistic `values[k]`, holding `rows_held` rows when given."""
    queue = iter(values)

    def draw(rows, generator):
        held = rows if rows_held is None else rows_held
        return pandas.DataFrame({"a": [next(queue)] * held, "b": range(held)})

    return declare_draw(draw, reference_source="scripted", **declaration)


MATCHED = {"observation_contract": "record resolution", "exchangeable": True}
REFERENCE_40 = [float(value) for value in numpy.linspace(-0.9, 0.9, 40)]


def _scripted_test(observed_value, values, *, alpha=0.05, routes=None, draw=None):
    (result,) = pairwise_tau_test(
        _scripted_observed(observed_value),
        draw or _scripted_draw(values, **MATCHED),
        len(values),
        alpha,
        numpy.random.default_rng(0),
        routes=routes or _routes(statistic=SCRIPTED),
    )
    return result


# --- the interface -------------------------------------------------------------------------------------------


def test_the_positional_signatures_and_the_result_fields_are_the_published_interface():
    tau = inspect.signature(pairwise_tau_test).parameters
    assert [(name, p.kind.name) for name, p in tau.items()] == [
        ("observed", "POSITIONAL_OR_KEYWORD"),
        ("draw", "POSITIONAL_OR_KEYWORD"),
        ("n_samples", "POSITIONAL_OR_KEYWORD"),
        ("alpha", "POSITIONAL_OR_KEYWORD"),
        ("generator", "POSITIONAL_OR_KEYWORD"),
        ("routes", "KEYWORD_ONLY"),
    ]
    assert tau["routes"].default is None
    battery = inspect.signature(two_sample_tests).parameters
    assert [(name, p.kind.name) for name, p in battery.items()] == [
        ("sample_1", "POSITIONAL_OR_KEYWORD"),
        ("sample_2", "POSITIONAL_OR_KEYWORD"),
        ("alpha", "POSITIONAL_OR_KEYWORD"),
        ("routes", "KEYWORD_ONLY"),
        ("generator", "KEYWORD_ONLY"),
    ]
    assert battery["alpha"].default == 0.05
    assert battery["routes"].default is DEFAULT_ROUTES
    assert battery["generator"].default is None
    assert [field.name for field in dataclasses.fields(TauTestResult)] == [
        "columns",
        "observed_tau",
        "simulated_taus",
        "percentile",
        "p_value",
        "result",
        "level",
        "calibration",
        "status",
        "reason",
        "observed_size",
        "reference_size",
        "replicate_count",
        "undefined_reference_taus",
        "reference_source",
        "observation_contract",
        "method",
        "divergences",
        "tau_statistic_route",
        "tau_report_route",
    ]
    assert list(BATTERY_COLUMNS[:3]) == ["Test", "p-value", "Conclusion"]
    assert list(two_sample_tests([1.0, 3.0], [2.0, 4.0]).columns) == [
        "Test",
        "p-value",
        "Conclusion",
        "status",
        "reason",
        "n_1",
        "n_2",
        "p_value_bound",
        "method",
        "divergences",
        "route",
    ]


# --- the tau test: statistic, draws, determinism --------------------------------------------------------------------


def _observed(rows: int = 40, seed: int = 1) -> pandas.DataFrame:
    """A three-column table whose first two columns are correlated and whose third is independent noise."""
    rng = numpy.random.default_rng(seed)
    first = rng.uniform(size=rows)
    return pandas.DataFrame(
        {"volume": first, "peak": first + 0.3 * rng.uniform(size=rows), "duration": rng.uniform(size=rows)}
    )


def _independent_draw(columns):
    """A draw function of independent uniform columns, seeded from the generator the test passes."""

    def draw(rows, generator):
        return pandas.DataFrame(generator.uniform(size=(rows, len(columns))), columns=columns)

    return draw


def test_tau_of_the_observed_pair_is_tau_b_over_the_rows_where_both_columns_are_present():
    observed = _observed()
    observed.loc[3, "peak"] = numpy.nan
    observed.loc[7, "volume"] = numpy.nan
    (result,) = pairwise_tau_test(
        observed[["volume", "peak"]],
        _independent_draw(["volume", "peak"]),
        5,
        0.05,
        numpy.random.default_rng(0),
        routes=_routes(),
    )
    both = observed[["volume", "peak"]].dropna()
    assert result.observed_tau == stats.kendalltau(both["volume"], both["peak"], variant="b").statistic
    assert result.columns == ("volume", "peak")
    assert result.observed_size == len(both) == 38


def test_tau_test_draws_the_requested_number_of_tables_each_as_long_as_the_complete_rows():
    observed = _observed(rows=30)
    observed.loc[0, "peak"] = numpy.nan
    seen = []

    def draw(rows, generator):
        seen.append((rows, generator))
        return _independent_draw(["volume", "peak"])(rows, generator)

    generator = numpy.random.default_rng(3)
    (result,) = pairwise_tau_test(observed[["volume", "peak"]], draw, 7, 0.05, generator, routes=_routes())
    assert [rows for rows, _ in seen] == [29] * 7
    assert all(passed is generator for _, passed in seen)
    assert len(result.simulated_taus) == 7
    assert (result.replicate_count, result.observed_size, result.reference_size) == (7, 29, 29)


def test_a_drawn_table_holding_more_complete_rows_than_asked_is_read_on_its_first_rows():
    observed = pandas.DataFrame({"a": [1.0, 2.0, 3.0, 4.0], "b": [1.0, 2.0, 3.0, 4.0]})
    # Tau-b is 1 on the first four rows and lower on the whole table, so a reference read on every row would differ.
    longer = pandas.DataFrame({"a": [1.0, 2.0, 3.0, 4.0, 5.0, 6.0], "b": [1.0, 2.0, 3.0, 4.0, -5.0, -6.0]})
    (result,) = pairwise_tau_test(
        observed, lambda rows, generator: longer, 3, 0.05, numpy.random.default_rng(0), routes=_routes()
    )
    assert list(result.simulated_taus) == [1.0, 1.0, 1.0]
    assert result.status == "tested"


def test_tau_test_gives_every_pair_of_columns_in_column_order_and_each_pair_draws_for_itself():
    observed = _observed()
    calls = []

    def draw(rows, generator):
        calls.append(rows)
        return _independent_draw(list(observed.columns))(rows, generator)

    results = pairwise_tau_test(observed, draw, 4, 0.05, numpy.random.default_rng(0), routes=_routes())
    assert [result.columns for result in results] == [
        ("volume", "peak"),
        ("volume", "duration"),
        ("peak", "duration"),
    ]
    assert len(calls) == 3 * 4


def test_tau_test_is_repeated_exactly_by_the_same_seed_and_changed_by_another():
    observed = _observed()
    draw = bootstrap_draw(_observed(rows=60, seed=9))
    first = pairwise_tau_test(observed, draw, 25, 0.05, numpy.random.default_rng(11), routes=_routes())
    again = pairwise_tau_test(observed, draw, 25, 0.05, numpy.random.default_rng(11), routes=_routes())
    other = pairwise_tau_test(observed, draw, 25, 0.05, numpy.random.default_rng(12), routes=_routes())
    for one, two in zip(first, again, strict=True):
        assert one.p_value == two.p_value and one.simulated_taus.equals(two.simulated_taus)
    assert not first[0].simulated_taus.equals(other[0].simulated_taus)


def test_tau_bootstrap_draw_picks_rows_of_the_simulated_table_uniformly_with_replacement():
    simulated = pandas.DataFrame({"a": range(10), "b": range(10, 20)})
    picked = bootstrap_draw(simulated)(100_000, numpy.random.default_rng(4))
    assert len(picked) == 100_000
    assert (picked["b"] == picked["a"] + 10).all()
    counts = picked["a"].value_counts().reindex(range(10)).to_numpy()
    assert stats.chisquare(counts).pvalue > 0.001
    assert picked["a"].duplicated().any()


@pytest.mark.parametrize(
    ("generator", "n_samples", "alpha", "message"),
    [
        (7, 5, 0.05, "Generator"),
        (numpy.random.RandomState(1), 5, 0.05, "Generator"),
        (numpy.random.default_rng(1), 0, 0.05, "n_samples"),
        (numpy.random.default_rng(1), True, 0.05, "n_samples"),
        (numpy.random.default_rng(1), 5, -0.1, "alpha"),
        (numpy.random.default_rng(1), 5, 1.5, "alpha"),
    ],
)
def test_tau_test_refuses_a_generator_that_is_not_one_a_count_that_is_not_positive_and_a_level_outside_zero_to_one(
    generator, n_samples, alpha, message
):
    with pytest.raises((TypeError, ValueError), match=message):
        pairwise_tau_test(_observed(), _independent_draw(["volume", "peak", "duration"]), n_samples, alpha, generator)


def test_tau_test_refuses_a_routes_argument_that_is_not_a_record_before_any_draw():
    draws = []

    def draw(rows, generator):
        draws.append(rows)
        return _observed(rows)

    with pytest.raises(TypeError, match="ValidationRoutes"):
        pairwise_tau_test(_observed(), draw, 5, 0.05, numpy.random.default_rng(0), routes={"tau_statistic": "x"})
    assert draws == []


def test_a_draw_that_lacks_a_column_of_the_pair_or_is_not_a_table_is_refused():
    observed = _observed()[["volume", "peak"]]
    generator = numpy.random.default_rng(0)
    with pytest.raises(ValueError, match="peak"):
        pairwise_tau_test(
            observed, lambda rows, g: observed[["volume"]].head(rows), 3, 0.05, generator, routes=_routes()
        )
    with pytest.raises(TypeError, match="DataFrame"):
        pairwise_tau_test(observed, lambda rows, g: observed.to_numpy()[:rows], 3, 0.05, generator, routes=_routes())


# --- the tau test: the two-sided p-value and the decision ---------------------------------------------------


@pytest.mark.parametrize("observed_value", [-1.0, 1.0], ids=["below-every-draw", "above-every-draw"])
def test_an_observed_tau_beyond_a_matched_reference_of_forty_taus_has_p_two_over_forty_one_and_rejects(observed_value):
    result = _scripted_test(observed_value, REFERENCE_40)
    assert result.p_value == pytest.approx(2 / 41)
    assert (result.status, result.calibration, result.result, result.level) == ("tested", "matched", "reject", 0.05)
    assert result.percentile == (0.0 if observed_value < 0 else 1.0)


def test_the_decision_rejects_when_the_p_value_is_at_most_the_level_and_not_when_it_is_above_it():
    assert _scripted_test(-1.0, REFERENCE_40, alpha=2 / 41).result == "reject"
    assert _scripted_test(-1.0, REFERENCE_40, alpha=0.0487).result == "fail to reject"


def test_an_observed_tau_at_the_centre_of_a_reference_tied_at_that_value_does_not_reject():
    result = _scripted_test(0.0, [0.0] * 40)
    assert result.p_value == 1.0
    assert (result.result, result.level, result.status) == ("fail to reject", 0.05, "tested")


def test_an_observed_tau_inside_a_matched_reference_does_not_reject():
    result = _scripted_test(0.0, REFERENCE_40)
    assert result.p_value == 1.0 and result.result == "fail to reject"


def test_a_constant_column_gives_not_tested_with_no_decision_no_level_and_no_p_value():
    observed = pandas.DataFrame({"a": [1.0, 2.0, 3.0, 4.0], "constant": [5.0] * 4})
    draws = []

    def draw(rows, generator):
        draws.append(rows)
        return observed

    (result,) = pairwise_tau_test(observed, draw, 9, 0.05, numpy.random.default_rng(0), routes=_routes())
    assert result.status == "not tested" and result.reason == "undefined observed statistic"
    assert (result.result, result.level, result.p_value, result.percentile) == (None, None, None, None)
    assert math.isnan(result.observed_tau) and len(result.simulated_taus) == 0
    assert draws == []


def test_a_nominal_reference_publishes_the_p_value_as_descriptive_evidence_with_no_level_and_no_decision():
    """G-7: one tie on the observed side only. Three concordant latent pairs, an observed tau of 0.8165, 39 draws of 1."""
    draw = _scripted_draw([1.0] * 39, observation_contract=None, exchangeable=True)
    result = _scripted_test(0.8165, [1.0] * 39, draw=draw)
    assert result.calibration == "nominal"
    assert result.p_value == pytest.approx(0.05)
    assert (result.status, result.result, result.level) == ("tested", None, None)
    assert result.observation_contract is None


def test_the_percentile_only_report_publishes_no_p_value_and_takes_no_decision_on_a_nominal_reference():
    draw = _scripted_draw([1.0] * 39, observation_contract=None, exchangeable=True)
    result = _scripted_test(0.8165, [1.0] * 39, draw=draw, routes=_routes(statistic=SCRIPTED, report=PERCENTILE_ONLY))
    assert result.p_value is None and result.percentile == 0.0
    assert (result.status, result.result, result.level, result.calibration) == ("tested", None, None, "nominal")
    assert result.tau_report_route == "percentile_only"


def test_a_reference_reads_matched_only_with_a_declared_contract_and_declared_exchangeability():
    no_exchangeability = _scripted_draw(REFERENCE_40, observation_contract="record resolution", exchangeable=False)
    no_contract = _scripted_draw(REFERENCE_40, observation_contract=None, exchangeable=True)
    for draw in (no_exchangeability, no_contract):
        result = _scripted_test(-1.0, REFERENCE_40, draw=draw)
        assert (result.calibration, result.result, result.level) == ("nominal", None, None)
        assert result.p_value == pytest.approx(2 / 41)

    def undeclared(rows, generator):
        return pandas.DataFrame({"a": [REFERENCE_40[0]] * rows, "b": range(rows)})

    assert _scripted_test(-1.0, REFERENCE_40, draw=undeclared).calibration == "nominal"


def test_an_observed_pair_with_a_missing_row_is_never_matched_even_under_a_full_declaration():
    observed = pandas.DataFrame({"a": [0.0, 0.0, 0.0, numpy.nan], "b": range(4)})
    (result,) = pairwise_tau_test(
        observed,
        _scripted_draw(REFERENCE_40, **MATCHED),
        40,
        0.05,
        numpy.random.default_rng(0),
        routes=_routes(statistic=SCRIPTED),
    )
    assert (result.calibration, result.result, result.level, result.observed_size) == ("nominal", None, None, 3)
    assert result.status == "tested"


def test_one_realization_repeated_and_declared_not_exchangeable_publishes_no_decision():
    """G-8: a single two-row realization repeated 39 times has correct marginals and would reject half of true nulls."""
    draw = _scripted_draw([0.5] * 39, observation_contract="record resolution", exchangeable=False)
    result = _scripted_test(0.0, [0.5] * 39, draw=draw)
    assert (result.status, result.calibration, result.result, result.level) == ("tested", "nominal", None, None)


def test_a_resample_of_a_simulated_pool_reads_nominal_whatever_its_taus():
    results = pairwise_tau_test(
        _observed(), bootstrap_draw(_observed(rows=80, seed=5)), 39, 0.05, numpy.random.default_rng(2), routes=_routes()
    )
    assert {result.calibration for result in results} == {"nominal"}
    assert {(result.result, result.level) for result in results} == {(None, None)}
    assert all(result.status == "tested" and result.p_value is not None for result in results)
    assert {result.reference_source for result in results} == {"bootstrap"}


# --- the tau test: size check, undefined statistics, evidence -------------------------------------------------------


def test_a_reference_holding_fewer_complete_rows_than_the_observed_pair_is_not_tested():
    (result,) = pairwise_tau_test(
        _scripted_observed(0.0, rows=5),
        _scripted_draw([0.0, 0.1, 0.2], rows_held=2, **MATCHED),
        3,
        0.05,
        numpy.random.default_rng(0),
        routes=_routes(statistic=SCRIPTED),
    )
    assert (result.status, result.reason) == ("not tested", "reference size mismatch")
    assert (result.observed_size, result.reference_size) == (5, 2)
    assert (result.result, result.level, result.p_value, result.percentile) == (None, None, None, None)


def test_a_drawn_row_with_a_missing_value_does_not_count_toward_the_reference_size():
    observed = pandas.DataFrame({"a": [1.0, 2.0, 3.0, 4.0], "b": [1.0, 2.0, 3.0, 4.0]})
    holed = pandas.DataFrame({"a": [1.0, 2.0, 3.0, numpy.nan], "b": [1.0, 2.0, 3.0, 4.0]})
    (result,) = pairwise_tau_test(
        observed, lambda rows, g: holed, 3, 0.05, numpy.random.default_rng(0), routes=_routes()
    )
    assert (result.status, result.reason, result.reference_size) == ("not tested", "reference size mismatch", 3)


def test_an_undefined_simulated_tau_leaves_the_reference_and_is_counted():
    result = _scripted_test(-1.0, [-0.5, UNDEFINED, 0.5, UNDEFINED, 0.0])
    assert result.undefined_reference_taus == 2
    assert len(result.simulated_taus) == 5 and result.simulated_taus.isna().sum() == 2
    # Over the three defined taus: (1 + 0) / 4 on the lower side, doubled.
    assert result.p_value == pytest.approx(0.5)
    assert result.status == "tested"


def test_a_reference_with_no_defined_tau_is_not_tested_and_says_so():
    result = _scripted_test(0.3, [UNDEFINED] * 4)
    assert (result.status, result.reason) == ("not tested", "reference holds no defined statistic")
    assert (result.result, result.level, result.p_value) == (None, None, None)
    assert result.undefined_reference_taus == 4 and result.reference_size == 3


def test_a_result_names_its_reference_contract_routes_method_and_divergence_entries():
    draw = declare_draw(
        _independent_draw(["volume", "peak"]), reference_source="fitted vine", observation_contract="resolution"
    )
    (result,) = pairwise_tau_test(
        _observed()[["volume", "peak"]], draw, 5, 0.05, numpy.random.default_rng(0), routes=_routes()
    )
    assert result.reference_source == "fitted vine"
    assert result.observation_contract == "resolution"
    assert (result.method, result.tau_statistic_route, result.tau_report_route) == (
        "current",
        "kendall_tau_b",
        "monte_carlo_p_value",
    )
    assert result.divergences == ("E-15", "E-16")
    assert result.replicate_count == 5


def test_an_undeclared_draw_names_its_own_function_as_the_reference_source_and_reads_nominal():
    (result,) = pairwise_tau_test(
        _observed()[["volume", "peak"]],
        _independent_draw(["volume", "peak"]),
        5,
        0.05,
        numpy.random.default_rng(0),
        routes=_routes(),
    )
    assert result.reference_source == "draw"
    assert (result.observation_contract, result.calibration) == (None, "nominal")


def test_declare_draw_refuses_a_non_callable_a_nameless_source_and_a_non_boolean_exchangeability():
    with pytest.raises(TypeError):
        declare_draw("draw", reference_source="x")
    with pytest.raises(ValueError, match="reference_source"):
        declare_draw(_independent_draw(["a"]), reference_source="")
    with pytest.raises(TypeError, match="exchangeable"):
        declare_draw(_independent_draw(["a"]), reference_source="x", exchangeable=1)


def test_the_selected_statistic_and_report_routes_are_the_ones_called():
    calls = {"statistic": 0, "report": 0}

    def statistic(x, y):
        calls["statistic"] += 1
        return float(x.iloc[0])

    def report(t, reference, alpha, calibration):
        calls["report"] += 1
        return {"statistic": t, "percentile": 0.25, "p_value": 0.125}, "reject"

    routes = _routes(statistic=_statistic_route("rank_statistic", statistic), report=_report_route("own", report))
    result = _scripted_test(0.0, [0.1, 0.2, 0.3], routes=routes)
    assert calls == {"statistic": 1 + 3, "report": 1}
    assert (result.p_value, result.percentile, result.result, result.level) == (0.125, 0.25, "reject", 0.05)
    assert (result.tau_statistic_route, result.tau_report_route) == ("rank_statistic", "own")


def test_a_report_route_that_publishes_no_mapping_is_refused():
    routes = _routes(statistic=SCRIPTED, report=_report_route("broken", lambda t, ref, a, c: ([], None)))
    with pytest.raises(TypeError, match="mapping"):
        _scripted_test(0.0, [0.1, 0.2], routes=routes)


# --- the divergence entries a result names -------------------------------------------------------------------


@pytest.mark.parametrize(
    ("statistic_name", "report_name", "expected"),
    [
        ("kendall_tau_b", "monte_carlo_p_value", ("E-15", "E-16")),
        ("spearman_rho", "monte_carlo_p_value", ("E-15", "E-16")),
        ("kendall_tau_a_manuscript", "monte_carlo_p_value", ("E-16",)),
        ("kendall_tau_b", "percentile_only", ("E-15", "E-16")),
        ("kendall_tau_a_manuscript", "percentile_only", ("E-16",)),
        ("scripted", "a_report_the_ledger_does_not_name", ()),
    ],
)
def test_a_tau_result_names_only_the_divergence_entries_its_selected_routes_carry(
    statistic_name, report_name, expected
):
    report = DEFAULT_ROUTES.tau_report.interface if report_name == "monte_carlo_p_value" else _percentile_only
    routes = _routes(
        statistic=_statistic_route(statistic_name, _first_value), report=_report_route(report_name, report)
    )
    assert _scripted_test(0.0, [0.1, 0.2], routes=routes).divergences == expected


def _samples():
    rng = numpy.random.default_rng(6)
    return rng.normal(0.0, 1.0, 40), rng.normal(0.4, 1.3, 55)


def _manuscript_six() -> ResolvedRoute:
    legacy = DEFAULT_ROUTES.two_sample_battery.interface
    return _battery_route("manuscript_six", tuple(spec for spec in legacy if spec[0] != WELCH))


def test_the_same_battery_row_names_e17_under_legacy_seven_and_no_entry_under_manuscript_six():
    first, second = _samples()
    seven = two_sample_tests(first, second)
    six = two_sample_tests(first, second, routes=_routes(battery=_manuscript_six()))
    assert list(seven["Test"]) == BATTERY
    assert list(six["Test"]) == [name for name in BATTERY if name != WELCH]
    assert set(seven["divergences"]) == {("E-17",)}
    assert set(six["divergences"]) == {()}
    assert set(seven["route"]) == {"legacy_seven"} and set(six["route"]) == {"manuscript_six"}
    kolmogorov = "Kolmogorov-Smirnov"
    assert seven[seven["Test"] == kolmogorov]["divergences"].iloc[0] == ("E-17",)
    assert six[six["Test"] == kolmogorov]["divergences"].iloc[0] == ()
    # E-17's rate is taken per test: a row of the six equals the row of the same test in the seven.
    columns = ["Test", "p-value", "Conclusion", "status", "n_1", "n_2", "p_value_bound"]
    pandas.testing.assert_frame_equal(seven[seven["Test"] != WELCH].reset_index(drop=True)[columns], six[columns])


def test_a_two_sample_row_names_no_tau_entry_and_a_tau_result_names_no_battery_entry():
    first, second = _samples()
    assert all(entry == "E-17" for names in two_sample_tests(first, second)["divergences"] for entry in names)
    assert "E-17" not in _scripted_test(0.0, [0.1, 0.2]).divergences


def test_each_divergence_entry_is_named_once_across_the_ledger_pairs_and_in_the_pair_that_carries_it():
    entries = {entry["id"]: entry for entry in tomllib.loads(LEDGER.read_text(encoding="utf-8"))["pair"]}
    tau, battery = entries[TAU_PAIR], entries[TWO_SAMPLE_PAIR]
    for key in ("E-15", "E-16", "E-17"):
        assert sum(entry.get("changed", "").count(key) for entry in entries.values()) == 1, key
    assert "E-15" in tau["changed"] and "E-16" in tau["changed"]
    assert "E-17" in battery["changed"]
    assert tau["diverges"] is True and battery["diverges"] is True


def test_the_legacy_sides_are_the_pre_refactor_sides_of_the_two_registered_pairs():
    registry = pairs.registered_pairs()
    assert registry[TAU_PAIR]["current"] is pairwise_tau_test
    assert registry[TAU_PAIR]["pre_refactor"] is shared_tests.legacy_monte_carlo_tau_test
    assert registry[TWO_SAMPLE_PAIR]["current"] is two_sample_tests
    assert registry[TWO_SAMPLE_PAIR]["pre_refactor"] is shared_tests.legacy_perform_two_sample_tests
    assert function_for(TWO_SAMPLE_PAIR, SideSelection()) is two_sample_tests
    assert function_for(TAU_PAIR, SideSelection()) is pairwise_tau_test


# --- the legacy tau side --------------------------------------------------------------------------------------------


def _fitted_vine(observed: pandas.DataFrame):
    pyvinecopulib = pytest.importorskip("pyvinecopulib")
    ranks = observed.rank(pct=True).to_numpy() * 0.98 + 0.01
    return pyvinecopulib.Vinecop.from_data(ranks, controls=pyvinecopulib.FitControlsVinecop(num_threads=1))


def test_tau_pre_refactor_side_draws_and_scores_as_the_current_side_does_but_keeps_its_nearest_rank_p_value():
    """Given the same seeded draws the two sides agree on every tau; the legacy p-value stays the nearest-rank percentile."""
    observed = _observed(rows=35)
    fitted = _fitted_vine(observed)
    threads = []

    class Vine:
        """The vine as the legacy call reads it, with each draw seeded from one generator and its thread count noted."""

        def __init__(self, generator):
            self.generator = generator

        def simulate(self, n, num_threads):
            threads.append(num_threads)
            return fitted.sample(n, seeds=[int(self.generator.integers(1, 2**31 - 1))], num_threads=num_threads)

    legacy = function_for(TAU_PAIR, PRE_REFACTOR)
    result, p_value, taus, tau_obs = legacy(
        observed, 0, 2, cop_fitted=Vine(numpy.random.default_rng(5)), n_samples=12, alpha=0.3
    )
    generator = numpy.random.default_rng(5)

    def draw(rows, passed):
        return pandas.DataFrame(
            fitted.sample(rows, seeds=[int(passed.integers(1, 2**31 - 1))], num_threads=1), columns=observed.columns
        )

    (current,) = pairwise_tau_test(observed[["volume", "duration"]], draw, 12, 0.3, generator, routes=_routes())
    assert threads == [shared_tests.DRAW_THREADS] * 12
    assert tau_obs == current.observed_tau
    assert taus.equals(current.simulated_taus)
    assert p_value == shared_tests._nearest_rank(taus, tau_obs)
    assert result in {"reject", "fail to reject"}


def test_tau_pre_refactor_side_bootstraps_a_simulated_table_when_no_vine_is_given():
    observed, simulated = _observed(rows=30), _observed(rows=50, seed=2)
    legacy = function_for(TAU_PAIR, PRE_REFACTOR)
    result, p_value, taus, tau_obs = legacy(observed, 0, 1, df_simulated=simulated, n_samples=9, alpha=0.05)
    assert len(taus) == 9 and 0.0 < p_value <= 1.0 and result in {"reject", "fail to reject"}
    assert tau_obs == stats.kendalltau(observed["volume"], observed["peak"]).statistic


def test_the_legacy_tau_side_reads_a_percentile_near_one_where_the_current_p_value_is_small():
    """The reason the current side changed: the legacy field is large exactly where the test rejects."""
    legacy = function_for(TAU_PAIR, PRE_REFACTOR)
    observed = pandas.DataFrame({"a": range(20), "b": range(20)})
    simulated = pandas.DataFrame(numpy.random.default_rng(1).uniform(size=(200, 2)), columns=["a", "b"])
    result, p_value, _, _ = legacy(observed, 0, 1, df_simulated=simulated, n_samples=99, alpha=0.05)
    assert result == "reject" and p_value > 0.5
    (current,) = pairwise_tau_test(
        observed, bootstrap_draw(simulated), 99, 0.05, numpy.random.default_rng(0), routes=_routes()
    )
    assert current.p_value < 0.05


# --- the seeds the package draws from ------------------------------------------------------------------------


def _unseeded_draw_lines(source: str) -> list[int]:
    """Lines of every call into numpy's random module and of every `.sample(` call that passes no `random_state`."""
    tree = ast.parse(source)
    bound = {"numpy"}
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            bound.update(alias.asname or alias.name.split(".")[0] for alias in node.names if "numpy" in alias.name)
        elif isinstance(node, ast.ImportFrom) and node.module and node.module.split(".")[0] == "numpy":
            bound.update(alias.asname or alias.name for alias in node.names)
    lines = []
    for node in ast.walk(tree):
        if not isinstance(node, ast.Call):
            continue
        func, chain = node.func, []
        while isinstance(func, ast.Attribute):
            chain.append(func.attr)
            func = func.value
        if (
            isinstance(func, ast.Name)
            and func.id in bound
            and "random" in chain
            or chain
            and chain[-1] == "sample"
            and not any(keyword.arg == "random_state" for keyword in node.keywords)
        ):
            lines.append(node.lineno)
    return lines


def test_no_function_of_the_current_side_draws_from_a_source_other_than_the_generator_it_is_given():
    tree = ast.parse(Path(shared_tests.__file__).read_text(encoding="utf-8"))
    functions = {node.name: node for node in tree.body if isinstance(node, ast.FunctionDef)}
    current_side = {name: node for name, node in functions.items() if not name.startswith("legacy_")}
    assert {"pairwise_tau_test", "two_sample_tests", "bootstrap_draw"} <= set(current_side)
    assert {name: _unseeded_draw_lines(ast.unparse(node)) for name, node in current_side.items()} == {
        name: [] for name in current_side
    }
    # The census sees an unseeded draw: the legacy bootstrap names no seed.
    assert _unseeded_draw_lines(ast.unparse(functions["legacy_monte_carlo_tau_test"])) != []


def test_the_current_side_leaves_numpys_global_random_state_alone():
    before = numpy.random.get_state()
    pairwise_tau_test(
        _observed(), bootstrap_draw(_observed(rows=60, seed=9)), 9, 0.05, numpy.random.default_rng(1), routes=_routes()
    )
    two_sample_tests(*_samples())
    after = numpy.random.get_state()
    assert before[0] == after[0] and (before[1] == after[1]).all() and before[2:] == after[2:]


# --- the two-sample battery -----------------------------------------------------------------------------------------


def test_two_sample_battery_runs_the_seven_tests_in_order_with_their_own_p_values():
    first, second = _samples()
    table = two_sample_tests(first, second, alpha=0.05)
    assert list(table["Test"]) == BATTERY
    assert list(table.columns) == list(BATTERY_COLUMNS)
    expected = [
        stats.cramervonmises_2samp(first, second).pvalue,
        stats.ks_2samp(first, second)[1],
        stats.mannwhitneyu(first, second, alternative="two-sided")[1],
        stats.ranksums(first, second)[1],
        stats.ttest_ind(first, second, equal_var=True)[1],
        stats.ttest_ind(first, second, equal_var=False)[1],
        stats.anderson_ksamp([first, second]).pvalue,
    ]
    assert list(table["p-value"]) == expected


def test_two_sample_battery_rows_carry_their_sizes_status_method_route_and_the_bound_a_library_applied():
    first, second = _samples()
    table = two_sample_tests(first, second)
    assert set(table["status"]) == {"tested"} and table["reason"].isna().all()
    assert (set(table["n_1"]), set(table["n_2"])) == ({40}, {55})
    assert set(table["method"]) == {"current"} and set(table["route"]) == {"legacy_seven"}
    bounds = dict(zip(table["Test"], table["p_value_bound"], strict=True))
    assert bounds["Anderson-Darling"] == (0.001, 0.25)
    assert {test: bound for test, bound in bounds.items() if test != "Anderson-Darling"} == dict.fromkeys(BATTERY[:-1])


def test_two_sample_battery_rejects_exactly_where_a_p_value_is_below_the_level():
    first, second = _samples()
    for alpha in (0.0, 0.01, 0.2, 0.5, 1.0):
        table = two_sample_tests(first, second, alpha=alpha)
        assert list(table["Conclusion"]) == ["reject" if p < alpha else "fail_to_reject" for p in table["p-value"]]
    assert set(two_sample_tests(first, second, alpha=0.0)["Conclusion"]) == {"fail_to_reject"}


def test_two_sample_pre_refactor_side_gives_the_same_three_columns_as_the_current_side():
    first, second = _samples()
    legacy = function_for(TWO_SAMPLE_PAIR, PRE_REFACTOR)
    for alpha in (0.05, 0.5):
        pandas.testing.assert_frame_equal(
            legacy(first, second, alpha=alpha),
            two_sample_tests(first, second, alpha)[["Test", "p-value", "Conclusion"]],
        )


def test_two_sample_battery_reads_any_sequence_as_floats():
    first, second = _samples()
    from_lists = two_sample_tests(list(first), pandas.Series(second), alpha=0.05)
    pandas.testing.assert_frame_equal(from_lists, two_sample_tests(first, second, alpha=0.05))


def test_a_run_selecting_the_manuscript_six_and_a_later_run_selecting_the_default_do_not_affect_each_other():
    """The function arm: six rows with no Welch's t, then seven with it, and no state held between the calls."""
    default_first = two_sample_tests([1, 3], [2, 4], 0.05)
    six = two_sample_tests([1, 3], [2, 4], 0.05, routes=_routes(battery=_manuscript_six()))
    default_again = two_sample_tests([1, 3], [2, 4], 0.05, routes=_routes())
    assert len(default_first) == 7 and WELCH in set(default_first["Test"])
    assert len(six) == 6 and WELCH not in set(six["Test"])
    assert len(default_again) == 7 and WELCH in set(default_again["Test"])
    pandas.testing.assert_frame_equal(default_first, default_again)
    assert DEFAULT_ROUTES.two_sample_battery.name == "legacy_seven"
    assert len(DEFAULT_ROUTES.two_sample_battery.interface) == 7


def test_two_sample_tests_refuses_a_routes_argument_that_is_not_a_record_and_an_interface_that_is_not_a_tuple():
    with pytest.raises(TypeError, match="ValidationRoutes"):
        two_sample_tests([1, 2], [3, 4], routes="legacy_seven")
    not_a_tuple = ResolvedRoute(Route(RouteEntry(TWO_SAMPLE_BATTERY_DECISION, "callable", len), interface=len))
    with pytest.raises(TypeError, match="ordered tuple"):
        two_sample_tests([1, 2], [3, 4], routes=_routes(battery=not_a_tuple))


@pytest.mark.parametrize(
    ("first", "second", "sizes"),
    [([], [1.0, 2.0], (0, 2)), ([1.0, 2.0], [], (2, 0)), ([], [], (0, 0))],
    ids=["first-empty", "second-empty", "both-empty"],
)
def test_an_empty_sample_gives_a_not_tested_row_for_every_test_and_raises_nothing(first, second, sizes):
    table = two_sample_tests(first, second)
    assert list(table["Test"]) == BATTERY
    assert set(table["status"]) == {"not tested"} and set(table["reason"]) == {"empty sample"}
    assert table["p-value"].isna().all() and set(table["Conclusion"]) == {"not_tested"}
    assert (set(table["n_1"]), set(table["n_2"])) == ({sizes[0]}, {sizes[1]})


def _scripted_battery(*outcomes):
    """A battery of one test per outcome; an outcome is a result tuple or an exception to raise."""
    calls = []

    def make(outcome):
        def test(a, b, generator, settings):
            calls.append(outcome)
            if isinstance(outcome, Exception):
                raise outcome
            return outcome

        return test

    tests = tuple((f"test {number}", False, make(outcome)) for number, outcome in enumerate(outcomes))
    return _battery_route("scripted", tests), calls


def test_an_undefined_statistic_or_p_value_or_a_test_that_cannot_run_gives_a_not_tested_row_and_the_rest_still_run():
    route, calls = _scripted_battery(
        (math.nan, 0.5, None),
        (1.0, math.nan, None),
        (1.0, None, None),
        ValueError("constant sample"),
        ZeroDivisionError(),
        (2.0, 0.01, (0.0, 0.02)),
    )
    table = two_sample_tests([1.0, 2.0, 3.0], [4.0, 5.0, 6.0], 0.05, routes=_routes(battery=route))
    assert len(calls) == 6
    assert list(table["status"]) == ["not tested"] * 5 + ["tested"]
    assert list(table["reason"]) == ["undefined statistic"] * 5 + [None]
    assert table["p-value"].iloc[:5].isna().all() and table["p-value"].iloc[5] == 0.01
    assert list(table["Conclusion"]) == ["not_tested"] * 5 + ["reject"]
    assert table["p_value_bound"].iloc[5] == (0.0, 0.02)


def test_a_test_that_raises_an_error_other_than_an_undefined_statistic_is_not_hidden():
    route, _ = _scripted_battery(KeyError("a bug"))
    with pytest.raises(KeyError):
        two_sample_tests([1.0, 2.0], [3.0, 4.0], routes=_routes(battery=route))


def test_single_observation_samples_never_raise_and_every_row_without_a_statistic_reads_not_tested():
    table = two_sample_tests([1.0], [2.0])
    assert list(table["Test"]) == BATTERY
    untested = table[table["status"] == "not tested"]
    assert "Anderson-Darling" in set(untested["Test"])
    assert untested["p-value"].isna().all() and set(untested["Conclusion"]) == {"not_tested"}
    assert set(untested["reason"]) == {"undefined statistic"}
    assert table[table["status"] == "tested"]["p-value"].between(0, 1).all()


# --- a randomized battery route --------------------------------------------------------------


def _permutation_mean_difference(a, b, generator, settings):
    """A two-sided permutation test of the difference of means, drawing only from the generator it is given."""
    pooled = numpy.concatenate([a, b])
    observed = abs(a.mean() - b.mean())
    count = 0
    for _ in range(int(settings["n_resamples"])):
        shuffled = generator.permutation(pooled)
        count += abs(shuffled[: len(a)].mean() - shuffled[len(a) :].mean()) >= observed
    return observed, (count + 1) / (int(settings["n_resamples"]) + 1), None


A_SAMPLE, ANOTHER_SAMPLE = [1.0, 3.0, 5.0, 7.0, 9.0], [2.0, 4.0, 6.0, 8.0, 10.0, 12.0]


def _randomized_routes(*, route_flag: bool = True, test_flag: bool = True, test=_permutation_mean_difference):
    battery = _battery_route(
        "permutation", (("Permutation means", test_flag, test),), randomized=route_flag, settings={"n_resamples": 99}
    )
    return _routes(battery=battery)


def test_a_randomized_route_gives_identical_rows_for_two_generators_from_one_seed_and_leaves_global_state_alone():
    routes = _randomized_routes()
    before = numpy.random.get_state()
    one = two_sample_tests(A_SAMPLE, ANOTHER_SAMPLE, routes=routes, generator=numpy.random.default_rng(7))
    two = two_sample_tests(A_SAMPLE, ANOTHER_SAMPLE, routes=routes, generator=numpy.random.default_rng(7))
    other = two_sample_tests(A_SAMPLE, ANOTHER_SAMPLE, routes=routes, generator=numpy.random.default_rng(8))
    after = numpy.random.get_state()
    pandas.testing.assert_frame_equal(one, two)
    assert one["p-value"].iloc[0] != other["p-value"].iloc[0]
    assert before[0] == after[0] and (before[1] == after[1]).all() and before[2:] == after[2:]
    assert (one["route"].iloc[0], one["status"].iloc[0], one["divergences"].iloc[0]) == ("permutation", "tested", ())


@pytest.mark.parametrize(
    ("route_flag", "test_flag"), [(True, True), (True, False), (False, True)], ids=["both", "route-only", "test-only"]
)
def test_a_randomized_route_is_refused_with_no_generator_before_any_test_runs(route_flag, test_flag):
    calls = []

    def spy(a, b, generator, settings):
        calls.append(1)
        return 0.0, 0.5, None

    routes = _randomized_routes(route_flag=route_flag, test_flag=test_flag, test=spy)
    with pytest.raises(ValueError, match="generator"):
        two_sample_tests(A_SAMPLE, ANOTHER_SAMPLE, routes=routes)
    assert calls == []


def test_a_randomized_route_refuses_a_generator_that_is_not_a_numpy_generator():
    routes = _randomized_routes()
    for not_a_generator in (7, numpy.random.RandomState(1)):
        with pytest.raises(TypeError, match="Generator"):
            two_sample_tests(A_SAMPLE, ANOTHER_SAMPLE, routes=routes, generator=not_a_generator)


def test_a_deterministic_route_ignores_a_generator_and_needs_none():
    generator = numpy.random.default_rng(3)
    state = generator.bit_generator.state
    with_generator = two_sample_tests(*_samples(), generator=generator)
    assert generator.bit_generator.state == state
    pandas.testing.assert_frame_equal(with_generator, two_sample_tests(*_samples()))
