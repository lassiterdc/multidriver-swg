"""Check generator validation's tau and battery route registries and the one resolver.

At the activation boundary the registries hold the named defaults beside the non-default routes, the resolver
turns a run's `[generator_validation]` table into one frozen record, and it refuses anything it cannot resolve
before any draw, naming the decision and the value. The tau statistic is a required selection with no default.
The tests read the record the resolver returns and call the routes it selects; none reads the registries' source
text.
"""

from __future__ import annotations

import dataclasses
import math
import warnings

import numpy
import pytest

from multidriver_swg.generator_validation import routes as routes_module
from multidriver_swg.generator_validation.routes import (
    DEFAULT_ROUTES,
    FAIL_TO_REJECT,
    REGISTRIES,
    REJECT,
    ResolvedRoute,
    Route,
    RouteSelectionError,
    ValidationRoutes,
    kendall_tau_a_manuscript,
    kendall_tau_b,
    monte_carlo_p_value,
    percentile_only,
    registered_route_names,
    resolve_routes,
    spearman_rho,
)
from multidriver_swg.run_configuration.main_configuration import (
    GeneratorValidationConfiguration,
    GeneratorValidationDecisionConfiguration,
)
from multidriver_swg.run_configuration.routes import RouteEntry, RouteKnownIssueWarning

TAU_STATISTIC = "generator-validation.tau-statistic"
TAU_REPORT = "generator-validation.tau-report"
TWO_SAMPLE_BATTERY = "generator-validation.two-sample-battery"

LEGACY_SEVEN_NAMES = (
    "Cramer-von Mises",
    "Kolmogorov-Smirnov",
    "Mann-Whitney U",
    "Wilcoxon rank-sum",
    "Student’s t-test (equal variances)",
    "Welch’s t-test (unequal variances)",
    "Anderson-Darling",
)

REFERENCE = [0.1, 0.2, 0.3, 0.4]


def names(resolved: ValidationRoutes) -> tuple[str, str, str]:
    """Return the three selected route names of a resolved record."""
    return (resolved.tau_statistic.name, resolved.tau_report.name, resolved.two_sample_battery.name)


def test_a_table_without_tau_statistic_is_refused_naming_the_decision_and_its_three_routes() -> None:
    """No table, an empty table and a hand-built empty configuration each refuse an omitted `tau_statistic`.

    Killed by: resolving an omitted `tau_statistic` to a default after the boundary, or refusing without naming the
    decision and all three registered routes.
    """
    for table in (None, {}, GeneratorValidationConfiguration()):
        with pytest.raises(RouteSelectionError) as caught:
            resolve_routes(table)
        message = str(caught.value)
        assert TAU_STATISTIC in message
        for name in ("kendall_tau_b", "kendall_tau_a_manuscript", "spearman_rho"):
            assert name in message


def test_the_explicit_tau_selection_resolves_the_report_and_battery_omissions_to_their_named_defaults() -> None:
    """The success control: `kendall_tau_b` with omitted report and battery keys resolves to `DEFAULT_ROUTES`.

    Killed by: making `tau_report` or `two_sample_battery` required too, or resolving an omitted key to another route.
    """
    resolved = resolve_routes({"tau_statistic": "kendall_tau_b"})
    assert names(resolved) == ("kendall_tau_b", "monte_carlo_p_value", "legacy_seven")
    assert resolved == DEFAULT_ROUTES
    assert (
        DEFAULT_ROUTES.tau_statistic.decision,
        DEFAULT_ROUTES.tau_report.decision,
        DEFAULT_ROUTES.two_sample_battery.decision,
    ) == (TAU_STATISTIC, TAU_REPORT, TWO_SAMPLE_BATTERY)


def test_each_registry_lists_its_routes_under_its_own_decision_in_registration_order() -> None:
    """The three registries hold every route the activation registers, in the declared order, under their decisions.

    Killed by: registering a route after the activation, dropping one, or filing a route under another decision.
    """
    assert registered_route_names("tau_statistic") == ("kendall_tau_b", "kendall_tau_a_manuscript", "spearman_rho")
    assert registered_route_names("tau_report") == ("monte_carlo_p_value", "percentile_only")
    assert registered_route_names("two_sample_battery") == ("legacy_seven", "manuscript_six")
    for decision, registry in REGISTRIES.items():
        for name, route in registry.items():
            assert route.name == name
            assert route.decision == decision


def test_an_explicit_spearman_selection_resolves_to_the_spearman_route() -> None:
    """A named `spearman_rho` resolves to its route and callable, where a non-registered name is refused naming it.

    Killed by: keeping `spearman_rho` unregistered after the boundary, or refusing without naming decision and value.
    """
    resolved = resolve_routes({"tau_statistic": "spearman_rho"})
    assert resolved.tau_statistic.name == "spearman_rho"
    assert resolved.tau_statistic.interface is spearman_rho
    with pytest.raises(RouteSelectionError) as caught:
        resolve_routes({"tau_statistic": "not_a_route"})
    message = str(caught.value)
    assert TAU_STATISTIC in message and "not_a_route" in message and "kendall_tau_b" in message


@pytest.mark.parametrize(
    ("key", "name", "decision"),
    [
        ("tau_report", "percentile_only", TAU_REPORT),
        ("two_sample_battery", "manuscript_six", TWO_SAMPLE_BATTERY),
        ("tau_statistic", "kendall_tau_a_manuscript", TAU_STATISTIC),
    ],
)
def test_a_non_default_route_resolves_to_its_registered_route(key: str, name: str, decision: str) -> None:
    """Each non-default route the activation commit adds resolves through its decision key.

    Killed by: a resolver that keeps refusing a registered route, or resolving it to another route.
    """
    table = {"tau_statistic": "kendall_tau_b", key: name}
    if key == "tau_statistic":
        table = {key: name}
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        resolved = resolve_routes(table)
    selected = {
        "tau_statistic": resolved.tau_statistic,
        "tau_report": resolved.tau_report,
        "two_sample_battery": resolved.two_sample_battery,
    }[key]
    assert selected.decision == decision and selected.name == name


@pytest.mark.parametrize(
    ("key", "decision", "registered"),
    [
        ("reuse_qualification", "generator-validation.reuse-qualification", ("descriptive",)),
        ("series_acceptance", "generator-validation.series-acceptance", ("no_bound", "configured_bounds")),
    ],
)
def test_a_decision_key_resolves_its_registered_route_or_is_refused_as_unregistered(
    key: str, decision: str, registered: tuple[str, ...]
) -> None:
    """A built decision key resolves its listed route and refuses another, naming the decision and its routes.

    Killed by: refusing a route its registry now lists, resolving an unregistered route, or refusing without
    naming the decision and its registered values.
    """
    assert registered_route_names(key) == registered
    resolved = resolve_routes({"tau_statistic": "kendall_tau_b", key: registered[0]})
    selected = getattr(resolved, key)
    assert selected.decision == decision
    assert selected.name == registered[0]
    with pytest.raises(RouteSelectionError) as from_value:
        resolve_routes({"tau_statistic": "kendall_tau_b", key: "not_a_route"})
    message = str(from_value.value)
    assert decision in message
    assert "not_a_route" in message
    for name in registered:
        assert name in message


def test_an_unknown_key_is_refused_naming_it() -> None:
    """A key no decision reads is refused naming the key.

    Killed by: ignoring a misspelt decision key, so the run silently takes the default.
    """
    with pytest.raises(RouteSelectionError, match="tau_statstic"):
        resolve_routes({"tau_statstic": "kendall_tau_b"})
    with pytest.raises(RouteSelectionError, match="not_a_key"):
        registered_route_names("not_a_key")


@pytest.mark.parametrize(
    ("value", "fragment"),
    [
        (1, "generator_validation.tau_statistic"),
        ("  ", "generator_validation.tau_statistic"),
        ({}, "generator_validation.tau_statistic.route"),
        ({"route": 3}, "generator_validation.tau_statistic.route"),
        ({"route": "kendall_tau_b", "foreign": 1}, "foreign"),
        ({"route": "kendall_tau_b", "settings": 4}, "generator_validation.tau_statistic.settings"),
    ],
)
def test_a_malformed_decision_entry_is_refused_naming_the_field(value: object, fragment: str) -> None:
    """A non-text entry, a blank name, a table without `route`, a foreign key and non-table settings are each refused.

    Killed by: coercing a malformed entry to a route name, or refusing without naming the field.
    """
    with pytest.raises(RouteSelectionError) as caught:
        resolve_routes({"tau_statistic": value})
    assert fragment in str(caught.value)


def test_a_setting_a_route_does_not_declare_is_refused_naming_decision_route_and_setting() -> None:
    """Each default route declares no settings, so a setting is refused by the route's own validator before any draw.

    Killed by: dropping the settings of a route that declares none, or refusing without naming the decision.
    """
    for key, route, decision in (
        ("tau_statistic", "kendall_tau_b", TAU_STATISTIC),
        ("tau_report", "monte_carlo_p_value", TAU_REPORT),
        ("two_sample_battery", "legacy_seven", TWO_SAMPLE_BATTERY),
    ):
        with pytest.raises(RouteSelectionError) as caught:
            resolve_routes({key: {"route": route, "settings": {"n_resamples": 99}}})
        message = str(caught.value)
        assert decision in message
        assert route in message
        assert "n_resamples" in message
        # An empty settings table is the same selection as the bare name.
        bare = {"tau_statistic": "kendall_tau_b"}
        bare[key] = route
        with_settings = {"tau_statistic": "kendall_tau_b"}
        with_settings[key] = {"route": route, "settings": {}}
        assert resolve_routes(with_settings) == resolve_routes(bare)


def test_a_configuration_and_its_table_resolve_to_the_same_record() -> None:
    """The loader's configuration and the plain table it writes as a document resolve to equal records.

    Killed by: a resolver that reads only a plain mapping, so a record and the configuration resolve differently.
    """
    configuration = GeneratorValidationConfiguration(
        (
            GeneratorValidationDecisionConfiguration("tau_statistic", "kendall_tau_b"),
            GeneratorValidationDecisionConfiguration("two_sample_battery", "legacy_seven"),
        )
    )
    assert resolve_routes(configuration) == resolve_routes(configuration.to_document()) == DEFAULT_ROUTES
    with pytest.raises(TypeError, match="to_document"):
        resolve_routes(3)


def test_the_resolver_holds_no_state_between_calls_and_leaves_the_table_unchanged() -> None:
    """Two calls return equal but distinct records, and the table the caller passed is not altered.

    Killed by: a resolver that caches its last selection in the module, or that edits the caller's table.
    """
    table = {"tau_statistic": "kendall_tau_b", "tau_report": {"route": "monte_carlo_p_value", "settings": {}}}
    snapshot = {"tau_statistic": "kendall_tau_b", "tau_report": {"route": "monte_carlo_p_value", "settings": {}}}
    first = resolve_routes(table)
    second = resolve_routes(table)
    assert first == second
    assert first is not second
    assert table == snapshot
    with pytest.raises(RouteSelectionError):
        resolve_routes({"tau_statistic": "not_a_route"})
    assert resolve_routes(table) == first


def test_the_record_and_its_registries_are_frozen() -> None:
    """The record, a resolved selection, the registries and a resolved selection's settings all refuse mutation.

    Killed by: a mutable registry or record, which lets one process change the route another is running.
    """
    with pytest.raises(dataclasses.FrozenInstanceError):
        DEFAULT_ROUTES.tau_statistic = DEFAULT_ROUTES.tau_report  # type: ignore[misc]
    with pytest.raises(dataclasses.FrozenInstanceError):
        DEFAULT_ROUTES.tau_statistic.route = DEFAULT_ROUTES.tau_report.route  # type: ignore[misc]
    with pytest.raises(TypeError):
        REGISTRIES[TAU_STATISTIC] = {}  # type: ignore[index]
    with pytest.raises(TypeError):
        REGISTRIES[TAU_STATISTIC]["spearman_rho"] = DEFAULT_ROUTES.tau_statistic.route  # type: ignore[index]
    with pytest.raises(TypeError):
        DEFAULT_ROUTES.tau_statistic.settings["x"] = 1  # type: ignore[index]


def test_the_record_refuses_a_field_that_is_not_a_resolved_route() -> None:
    """A record built from a bare route, text or a registry entry is refused.

    Killed by: a record that holds whatever it is given, so a shared test reads an unresolved selection.
    """
    route = DEFAULT_ROUTES.tau_statistic.route
    with pytest.raises(RouteSelectionError):
        ValidationRoutes(route, DEFAULT_ROUTES.tau_report, DEFAULT_ROUTES.two_sample_battery)  # type: ignore[arg-type]
    with pytest.raises(RouteSelectionError):
        ResolvedRoute("kendall_tau_b")  # type: ignore[arg-type]
    with pytest.raises(RouteSelectionError):
        ResolvedRoute(route, 3)  # type: ignore[arg-type]


def test_a_route_refuses_an_interface_that_is_neither_a_callable_nor_a_battery_tuple() -> None:
    """A route's interface is the callable of a statistic or report, or an ordered tuple of named tests.

    Killed by: accepting any object as an interface, which a shared test would later fail to call.
    """
    entry = RouteEntry(TWO_SAMPLE_BATTERY, "bad", lambda: ())
    with pytest.raises(RouteSelectionError):
        Route(entry, interface="not callable")
    with pytest.raises(RouteSelectionError):
        Route(entry, interface=(("name", "not a bool", len),))
    with pytest.raises(RouteSelectionError):
        Route(entry, interface=(), randomized="yes")  # type: ignore[arg-type]
    assert Route(entry, interface=(("name", False, len),)).interface == (("name", False, len),)


def test_the_resolver_hands_the_selected_entries_to_the_shared_known_issue_reporter(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A route registered with a known issue warns once through the shared reporter when a run selects it.

    Killed by: a resolver that never reports a selected route's known issues, or one that reports unselected routes.
    """
    flagged = Route(
        RouteEntry(TAU_REPORT, "flagged", monte_carlo_p_value, known_issues=("it over-counts ties.",)),
        interface=monte_carlo_p_value,
    )
    registries = {
        **REGISTRIES,
        TAU_REPORT: {**REGISTRIES[TAU_REPORT], "flagged": flagged},
    }
    monkeypatch.setattr(routes_module, "REGISTRIES", registries)

    with warnings.catch_warnings():
        warnings.simplefilter("error")
        resolve_routes({"tau_statistic": "kendall_tau_b"})
    with pytest.warns(RouteKnownIssueWarning, match="over-counts ties") as recorded:
        resolved = resolve_routes({"tau_statistic": "kendall_tau_b", "tau_report": "flagged"})
    assert len(recorded) == 1
    assert resolved.tau_report.known_issues == ("it over-counts ties.",)
    assert resolved.tau_report.entry is flagged.entry


def test_a_settings_validator_refusal_and_a_non_table_result_are_each_refused_naming_decision_and_route(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A route's own validator decides its settings: its refusal and a non-table return both surface as selection errors.

    Killed by: letting a validator's `ValueError` escape unnamed, or trusting a validator that returns a non-table.
    """

    def picky(settings: object) -> object:
        """Accept exactly `{"k": 2}` and return it."""
        if dict(settings) != {"k": 2}:  # type: ignore[call-overload]
            raise ValueError("k must be 2")
        return {"k": 2}

    def broken(settings: object) -> object:
        """Return a value that is not a table."""
        return 7

    picky_route = Route(
        RouteEntry(TAU_STATISTIC, "picky", kendall_tau_b),
        interface=kendall_tau_b,
        validate_settings=picky,  # type: ignore[arg-type]
    )
    broken_route = Route(
        RouteEntry(TAU_STATISTIC, "broken", kendall_tau_b),
        interface=kendall_tau_b,
        validate_settings=broken,  # type: ignore[arg-type]
    )
    registries = {
        **REGISTRIES,
        TAU_STATISTIC: {**REGISTRIES[TAU_STATISTIC], "picky": picky_route, "broken": broken_route},
    }
    monkeypatch.setattr(routes_module, "REGISTRIES", registries)

    resolved = resolve_routes({"tau_statistic": {"route": "picky", "settings": {"k": 2}}})
    assert resolved.tau_statistic.name == "picky"
    assert dict(resolved.tau_statistic.settings) == {"k": 2}
    with pytest.raises(RouteSelectionError, match="k must be 2") as refused:
        resolve_routes({"tau_statistic": {"route": "picky", "settings": {"k": 3}}})
    assert TAU_STATISTIC in str(refused.value)
    assert "picky" in str(refused.value)
    with pytest.raises(RouteSelectionError, match="broken"):
        resolve_routes({"tau_statistic": "broken"})


def test_kendall_tau_b_corrects_ties_and_is_nan_where_undefined() -> None:
    """Tau-b of aligned samples: five concordant and one discordant pair give 4/6, a tie in y shrinks the denominator.

    Killed by: tau-a (no tie correction), or a statistic that raises or returns 0 where it is undefined.
    """
    assert kendall_tau_b([1, 2, 3, 4], [1, 3, 2, 4]) == pytest.approx(4 / 6)
    assert kendall_tau_b([1, 2, 3, 4], [1, 1, 2, 3]) == pytest.approx(5 / math.sqrt(6 * 5))
    assert math.isnan(kendall_tau_b([1, 2, 3, 4], [5, 5, 5, 5]))
    assert DEFAULT_ROUTES.tau_statistic.function is kendall_tau_b
    assert DEFAULT_ROUTES.tau_statistic.interface is kendall_tau_b


def test_kendall_tau_a_manuscript_scores_every_non_concordant_pair_minus_one_and_warns_when_selected() -> None:
    """E-15's tau-a is 1 on a concordant pair, -1 on a reversed pair and -1 on a tie; selecting it warns its known issue.

    Killed by: a tie-corrected denominator, a tie scoring zero, or a route registered without its known issue.
    """
    assert kendall_tau_a_manuscript([1, 2, 3, 4], [1, 2, 3, 4]) == pytest.approx(1.0)
    assert kendall_tau_a_manuscript([1, 2, 3, 4], [4, 3, 2, 1]) == pytest.approx(-1.0)
    assert kendall_tau_a_manuscript([1, 1], [1, 2]) == pytest.approx(-1.0)
    assert kendall_tau_a_manuscript([1, 2], [1, 3]) == pytest.approx(1.0)
    assert math.isnan(kendall_tau_a_manuscript([1], [1]))
    with pytest.raises(ValueError, match="aligned"):
        kendall_tau_a_manuscript([1, 2], [1])
    with pytest.warns(RouteKnownIssueWarning, match="0.095"):
        resolved = resolve_routes({"tau_statistic": "kendall_tau_a_manuscript"})
    assert resolved.tau_statistic.interface is kendall_tau_a_manuscript
    assert len(resolved.tau_statistic.known_issues) == 1


def test_spearman_rho_is_the_rank_correlation_and_is_nan_where_undefined() -> None:
    """Spearman's rho equals scipy's correlation on ranks, and a constant column gives NaN.

    Killed by: returning Kendall's tau, a wrong tie correction, or raising where the correlation is undefined.
    """
    from scipy import stats

    x, y = [1, 2, 3, 4], [1, 3, 2, 4]
    assert spearman_rho(x, y) == pytest.approx(0.8)
    assert spearman_rho(x, y) == pytest.approx(float(stats.spearmanr(x, y).statistic))
    assert math.isnan(spearman_rho([1, 2, 3], [5, 5, 5]))
    assert resolve_routes({"tau_statistic": "spearman_rho"}).tau_statistic.interface is spearman_rho


@pytest.mark.parametrize("calibration,decision", [("matched", REJECT), ("nominal", None)])
def test_percentile_only_publishes_statistic_and_percentile_without_a_p_value_and_decides_by_the_finite_draw_rule(
    calibration: str, decision: str | None
) -> None:
    """`percentile_only` returns no `p_value` key and decides as `monte_carlo_p_value` does on a match.

    Killed by: publishing a p-value, deciding on the percentile instead of the finite-draw p-value, or deciding on a
    nominal reference.
    """
    fields, got = percentile_only(0.5, [0.0, 1.0, 2.0, 3.0], 0.8, calibration)
    default_fields, default_decision = monte_carlo_p_value(0.5, [0.0, 1.0, 2.0, 3.0], 0.8, calibration)
    assert "p_value" not in fields and "p_value" in default_fields
    assert fields["statistic"] == default_fields["statistic"] == 0.5
    assert fields["percentile"] == pytest.approx(default_fields["percentile"])
    assert got == default_decision == decision
    assert percentile_only(math.nan, [0.1], 0.5, "matched") == (
        {"statistic": None, "percentile": None},
        None,
    )
    assert percentile_only(0.2, [], 0.5, "matched") == ({"statistic": 0.2, "percentile": None}, None)


@pytest.mark.filterwarnings("ignore::UserWarning:multidriver_swg.generator_validation.routes")
def test_manuscript_six_is_the_legacy_battery_without_welch_and_resolves_without_e17() -> None:
    """`manuscript_six` runs the six named tests without Welch's t and reports no E-17 divergence entry.

    Killed by: keeping Welch's t in the six, changing a test name, or carrying E-17 on the manuscript route.
    """
    from multidriver_swg.generator_validation.shared_tests import two_sample_tests

    six = resolve_routes({"tau_statistic": "kendall_tau_b", "two_sample_battery": "manuscript_six"})
    assert six.two_sample_battery.name == "manuscript_six"
    assert tuple(spec[0] for spec in six.two_sample_battery.interface) == tuple(
        name for name in LEGACY_SEVEN_NAMES if name != "Welch’s t-test (unequal variances)"
    )
    table = two_sample_tests([1, 3], [2, 4], 0.05, routes=six)
    assert list(table["Test"]) == [name for name in LEGACY_SEVEN_NAMES if name != "Welch’s t-test (unequal variances)"]
    assert set(table["divergences"]) == {()}


@pytest.mark.parametrize(
    ("t", "alpha", "calibration", "percentile", "p_value", "decision"),
    [
        (0.25, 0.05, "matched", 0.5, 1.0, FAIL_TO_REJECT),
        (0.5, 0.5, "matched", 1.0, 0.4, REJECT),
        (0.5, 0.3, "matched", 1.0, 0.4, FAIL_TO_REJECT),
        (0.5, 0.5, "nominal", 1.0, 0.4, None),
        (0.0, 0.5, "matched", 0.0, 0.4, REJECT),
    ],
)
def test_the_monte_carlo_report_is_the_two_sided_p_value_and_decides_only_on_a_matched_reference(
    t: float, alpha: float, calibration: str, percentile: float, p_value: float, decision: str | None
) -> None:
    """The p-value is `min(1, 2 * min((1+#{T<=t})/(m+1), (1+#{T>=t})/(m+1)))`; a nominal reference decides nothing.

    Killed by: a one-sided p-value, an unadjusted ratio, `p < alpha`, or deciding on a nominal reference.
    """
    fields, got = monte_carlo_p_value(t, REFERENCE, alpha, calibration)
    assert fields["statistic"] == t
    assert fields["percentile"] == pytest.approx(percentile)
    assert fields["p_value"] == pytest.approx(p_value)
    assert got == decision


def test_the_monte_carlo_report_ignores_undefined_reference_taus_and_publishes_nothing_without_one() -> None:
    """NaN reference taus are dropped; an undefined observed tau or an empty reference returns no p-value or decision.

    Killed by: counting NaN reference values, or inventing a p-value of 1 from an empty reference.
    """
    with_nan, _ = monte_carlo_p_value(0.5, [*REFERENCE, math.nan, math.nan], 0.5, "matched")
    plain, _ = monte_carlo_p_value(0.5, REFERENCE, 0.5, "matched")
    assert with_nan == plain
    assert monte_carlo_p_value(math.nan, REFERENCE, 0.5, "matched") == (
        {"statistic": None, "percentile": None, "p_value": None},
        None,
    )
    assert monte_carlo_p_value(0.3, [math.nan], 0.5, "matched") == (
        {"statistic": 0.3, "percentile": None, "p_value": None},
        None,
    )
    assert monte_carlo_p_value(0.3, [], 0.5, "matched")[1] is None


@pytest.mark.filterwarnings("ignore::UserWarning:multidriver_swg.generator_validation.routes")
def test_the_legacy_seven_battery_declares_seven_named_tests_in_order_and_each_runs() -> None:
    """The battery's interface is the ordered tuple of seven tests, each returning (statistic, p-value, bound).

    Killed by: dropping or reordering a test, marking a deterministic test randomized, or a test that fails to run.
    """
    battery = DEFAULT_ROUTES.two_sample_battery
    assert battery.function() == battery.interface
    assert tuple(spec[0] for spec in battery.interface) == LEGACY_SEVEN_NAMES
    assert not battery.randomized
    assert all(spec[1] is False for spec in battery.interface)

    rng = numpy.random.default_rng(0)
    same = rng.normal(size=60)
    shifted = same + 3.0
    for name, _, test in battery.interface:
        statistic, p_same, bound = test(same, same.copy(), None, {})
        assert math.isfinite(statistic), name
        assert p_same > 0.05, name
        _, p_shifted, _ = test(same, shifted, None, {})
        assert p_shifted < 0.05, name
        assert (bound is not None) == (name == "Anderson-Darling"), name
        if bound is not None:
            assert bound == (0.001, 0.25)
