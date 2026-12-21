"""Tests of the activation boundary: the required tau selection, the importers' route cutover and the
randomized battery route's test generator.

The importer tests call each importer function on small invented tables and check the route it runs and the
separate test generator it passes to `two_sample_tests`. The randomized battery route is local to this module
and registered only through `monkeypatch`, so no test changes the shipped registries.
"""

from __future__ import annotations

import numpy as np
import pandas as pd
import pytest
from scipy import stats

from multidriver_swg.dependence_modelling import diagnostics
from multidriver_swg.dependence_modelling.source_comparison import compare_sources
from multidriver_swg.event_occurrence_modelling.candidate_supply import event_statistics_comparison
from multidriver_swg.generator_validation import routes as routes_module
from multidriver_swg.generator_validation.figures import pairwise_realspace_comparison
from multidriver_swg.generator_validation.routes import (
    TWO_SAMPLE_BATTERY_DECISION,
    Route,
    RouteSelectionError,
    resolve_routes,
)
from multidriver_swg.generator_validation.shared_tests import pairwise_tau_test, two_sample_tests
from multidriver_swg.run_configuration import FitSetting
from multidriver_swg.run_configuration.routes import RouteEntry

WELCH = "Welch’s t-test (unequal variances)"


def _assert_refusal_names_the_tau_decision(message: str) -> None:
    assert "generator-validation.tau-statistic" in message
    for name in ("kendall_tau_b", "kendall_tau_a_manuscript", "spearman_rho"):
        assert name in message


def _tau_tables():
    rng = np.random.default_rng(17)
    observed = pd.DataFrame({"a": rng.normal(size=10), "b": rng.normal(size=10)})
    observed["b"] = observed["a"] * 0.5 + rng.normal(size=10)
    simulated = pd.DataFrame({"a": rng.normal(size=14), "b": rng.normal(size=14)})
    return observed, simulated


def _source_frames():
    rng = np.random.default_rng(11)
    rows = 12
    observed = pd.DataFrame({"a": rng.normal(size=rows), "b": rng.normal(size=rows)})
    simulated = observed.copy()
    simulated["a"] = simulated["a"] + 0.1
    simulated["copula_source"] = "rain"
    return simulated, {"rain": observed}


def _global_state():
    state = np.random.get_state()
    return (state[0], state[1].copy(), state[2], state[3], state[4])


def _assert_same_state(before, after) -> None:
    assert before[0] == after[0]
    assert np.array_equal(before[1], after[1])
    assert before[2:] == after[2:]


# --- an omitted route record refuses a tau call from each caller -------------------------------------------


def test_pairwise_tau_test_without_routes_is_refused_before_any_draw() -> None:
    """A call of `pairwise_tau_test` passing no `routes` refuses naming the decision and its three routes, drawing nothing.

    Killed by: resolving an omitted `routes` to tau-b after the activation boundary, or refusing only after a draw.
    """
    observed, _ = _tau_tables()
    draws = []

    def draw(rows, generator):
        draws.append(rows)
        raise AssertionError("a refused call must draw nothing")

    with pytest.raises(RouteSelectionError) as caught:
        pairwise_tau_test(observed, draw, 2, 0.05, np.random.default_rng(0))
    _assert_refusal_names_the_tau_decision(str(caught.value))
    assert draws == []


def test_the_figure_helper_without_routes_is_refused_before_any_save_or_draw() -> None:
    """A call of `figures.pairwise_realspace_comparison` passing no `routes` refuses before saving a figure or drawing.

    Killed by: a figure helper that resolves a default tau route, or refuses only after a save or draw.
    """
    observed, simulated = _tau_tables()
    calls = []
    with pytest.raises(RouteSelectionError) as caught:
        pairwise_realspace_comparison(
            observed,
            simulated,
            generator=np.random.default_rng(0),
            alpha=0.05,
            samples=2,
            title="t",
            save=lambda *args, **kwargs: calls.append(("save", args)),
        )
    _assert_refusal_names_the_tau_decision(str(caught.value))
    assert calls == []


def test_the_diagnostic_record_without_routes_is_refused_before_any_generator_is_built() -> None:
    """A call of `diagnostics.pre_selection` passing no `routes` refuses before it asks for a class generator.

    Killed by: a diagnostic record that resolves an omitted route record to a default or computes before refusing.
    """
    setting = FitSetting("aic", "mle", "tau", False)
    with pytest.raises(RouteSelectionError) as caught:
        diagnostics.pre_selection(
            "missing_marginals.json",
            "missing_copula.json",
            [setting],
            lambda name: pytest.fail("a refused call must build no generator"),
            vocabulary={"rain": ("volume",)},
        )
    _assert_refusal_names_the_tau_decision(str(caught.value))


# --- an explicit selection reaches the tau call -----------------------------------------------------------


def test_the_spearman_selection_reaches_the_figure_helper_and_returns_spearman_rho() -> None:
    """The figure helper passes the caller's `spearman_rho` record to `pairwise_tau_test` and returns Spearman's rho.

    Killed by: ignoring the caller's record, or using tau-b for the observed statistic.
    """
    observed, simulated = _tau_tables()
    routes = resolve_routes({"tau_statistic": "spearman_rho"})
    results = pairwise_realspace_comparison(
        observed,
        simulated,
        generator=np.random.default_rng(3),
        alpha=0.05,
        samples=4,
        title="t",
        routes=routes,
        save=lambda *args, **kwargs: None,
    )
    assert results
    for result in results:
        subset = observed[list(result.columns)].dropna()
        assert result.tau_statistic_route == "spearman_rho"
        assert result.observed_tau == pytest.approx(
            float(stats.spearmanr(subset.iloc[:, 0], subset.iloc[:, 1]).statistic)
        )


# --- the selected battery reaches the direct call and each importer --------------------------------------


def test_manuscript_six_reaches_the_direct_call_and_two_sample_importers_and_a_later_default_is_unchanged() -> None:
    """A `manuscript_six` run returns six rows without Welch's t everywhere; a later default run returns seven again.

    Killed by: an importer that ignores the route record, module-level route state left by a prior run, or a six-test
    route that keeps Welch's t.
    """
    six = resolve_routes({"tau_statistic": "kendall_tau_b", "two_sample_battery": "manuscript_six"})
    default = resolve_routes({"tau_statistic": "kendall_tau_b"})
    first, second = [1, 3], [2, 4]

    direct_six = two_sample_tests(first, second, 0.05, routes=six)
    assert len(direct_six) == 6 and WELCH not in set(direct_six["Test"])
    direct_default = two_sample_tests(first, second, 0.05, routes=default)
    assert len(direct_default) == 7 and WELCH in set(direct_default["Test"])

    simulated, observed = _source_frames()
    source_six = compare_sources(simulated, observed, 0.05, 1, np.random.default_rng(1), routes=six)
    source_rows = source_six[0].statistics[0].full_sample_results
    assert len(source_rows) == 6 and WELCH not in set(source_rows["Test"])
    source_default = compare_sources(simulated, observed, 0.05, 1, np.random.default_rng(1), routes=default)
    source_default_rows = source_default[0].statistics[0].full_sample_results
    assert len(source_default_rows) == 7 and WELCH in set(source_default_rows["Test"])

    surge = pd.DataFrame({"surge_peak_ft": np.linspace(1.0, 4.0, 12)})
    chart_six = event_statistics_comparison("surge", surge, surge + 0.2, ["surge_peak_ft"], 2.5, 40.0, routes=six)
    chart_default = event_statistics_comparison(
        "surge", surge, surge + 0.2, ["surge_peak_ft"], 2.5, 40.0, routes=default
    )
    assert len(chart_six[chart_six["element"] == "test"]) == 6
    assert len(chart_default[chart_default["element"] == "test"]) == 7


# --- a randomized battery route draws only from the test generator ------------------------------


def _install_randomized_route(monkeypatch):
    """Register a randomized one-test battery route with the setting `n_resamples` and count its test calls."""
    calls: list[int] = []

    def permutation_mean_difference(a, b, generator, settings):
        calls.append(1)
        assert generator is not None
        n_resamples = int(settings["n_resamples"])
        observed = float(np.mean(a) - np.mean(b))
        combined = np.concatenate([a, b])
        first = len(a)
        at_least = 0
        for _ in range(n_resamples):
            permuted = generator.permutation(combined)
            difference = float(np.mean(permuted[:first]) - np.mean(permuted[first:]))
            at_least += int(abs(difference) >= abs(observed))
        return observed, (1 + at_least) / (n_resamples + 1), None

    def validate(settings):
        if set(settings) != {"n_resamples"}:
            raise ValueError("the only setting is n_resamples")
        value = settings["n_resamples"]
        if isinstance(value, bool) or not isinstance(value, int) or value < 1:
            raise ValueError("n_resamples must be a positive whole number")
        return dict(settings)

    specs = (("Permutation mean difference", True, permutation_mean_difference),)
    route = Route(
        RouteEntry(TWO_SAMPLE_BATTERY_DECISION, "permutation_test", lambda: specs, known_issues=()),
        interface=specs,
        randomized=True,
        validate_settings=validate,
    )
    registries = {
        **routes_module.REGISTRIES,
        TWO_SAMPLE_BATTERY_DECISION: {**routes_module.TWO_SAMPLE_BATTERY_ROUTES, "permutation_test": route},
    }
    monkeypatch.setattr(routes_module, "REGISTRIES", registries)
    routes = resolve_routes(
        {
            "tau_statistic": "kendall_tau_b",
            "two_sample_battery": {"route": "permutation_test", "settings": {"n_resamples": 99}},
        }
    )
    return routes, calls


def test_a_randomized_battery_route_runs_through_each_importer_with_a_seeded_test_generator(monkeypatch) -> None:
    """Each importer passes the route record and test generator, repeats from one seed and leaves global state alone.

    Killed by: dropping the generator, drawing from numpy's global state, passing one generator into two runs, or
    running a randomized route without a generator.
    """
    routes, calls = _install_randomized_route(monkeypatch)
    first, second = [1.0, 2.0, 3.0], [2.5, 3.5, 4.5]

    before = _global_state()
    one = two_sample_tests(first, second, 0.05, routes=routes, generator=np.random.default_rng(7))
    again = two_sample_tests(first, second, 0.05, routes=routes, generator=np.random.default_rng(7))
    _assert_same_state(before, _global_state())
    pd.testing.assert_frame_equal(one, again)
    assert set(one["route"]) == {"permutation_test"}

    ran = len(calls)
    with pytest.raises(ValueError, match="generator"):
        two_sample_tests(first, second, 0.05, routes=routes)
    assert len(calls) == ran  # refused before any test call

    simulated, observed = _source_frames()
    before = _global_state()
    source_one = compare_sources(
        simulated, observed, 0.05, 1, np.random.default_rng(3), routes=routes, test_generator=np.random.default_rng(9)
    )
    source_two = compare_sources(
        simulated, observed, 0.05, 1, np.random.default_rng(3), routes=routes, test_generator=np.random.default_rng(9)
    )
    _assert_same_state(before, _global_state())
    for left, right in zip(source_one, source_two, strict=True):
        for left_stat, right_stat in zip(left.statistics, right.statistics, strict=True):
            pd.testing.assert_frame_equal(left_stat.full_sample_results, right_stat.full_sample_results)

    surge = pd.DataFrame({"surge_peak_ft": np.linspace(1.0, 4.0, 12)})
    chart_one = event_statistics_comparison(
        "surge",
        surge,
        surge + 0.2,
        ["surge_peak_ft"],
        2.5,
        40.0,
        routes=routes,
        test_generator=np.random.default_rng(4),
    )
    chart_two = event_statistics_comparison(
        "surge",
        surge,
        surge + 0.2,
        ["surge_peak_ft"],
        2.5,
        40.0,
        routes=routes,
        test_generator=np.random.default_rng(4),
    )
    pd.testing.assert_frame_equal(chart_one, chart_two)

    ran = len(calls)
    with pytest.raises(ValueError, match="generator"):
        event_statistics_comparison("surge", surge, surge + 0.2, ["surge_peak_ft"], 2.5, 40.0, routes=routes)
    assert len(calls) == ran

    same = np.random.default_rng(21)
    with pytest.raises(ValueError, match="test generator"):
        compare_sources(simulated, observed, 0.05, 1, same, routes=routes, test_generator=same)


def test_the_samples_an_importer_draws_are_identical_under_the_legacy_and_randomized_routes(monkeypatch) -> None:
    """At one seed the input generator stands after the same draws under `legacy_seven` and a randomized route.

    Killed by: a test generator shared with or drawn from the input generator, which would advance the input stream.
    """
    routes, _calls = _install_randomized_route(monkeypatch)
    simulated, observed = _source_frames()
    legacy_generator = np.random.default_rng(21)
    randomized_generator = np.random.default_rng(21)
    compare_sources(
        simulated,
        observed,
        0.05,
        2,
        legacy_generator,
        routes=resolve_routes({"tau_statistic": "kendall_tau_b"}),
    )
    compare_sources(
        simulated,
        observed,
        0.05,
        2,
        randomized_generator,
        routes=routes,
        test_generator=np.random.default_rng(22),
    )
    assert legacy_generator.bit_generator.state == randomized_generator.bit_generator.state
