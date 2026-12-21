"""Generator validation's route registries and the one resolver a run calls.

Five methodological decisions have a registry here: the tau test's rank correlation
(`generator-validation.tau-statistic`), the value that tau test reports (`generator-validation.tau-report`),
the two-sample battery (`generator-validation.two-sample-battery`), reuse qualification
(`generator-validation.reuse-qualification`) and the synthesized-series assertion
(`generator-validation.series-acceptance`). Each decision maps its registered route names to a `Route` record
carrying the shared `RouteEntry` of `multidriver_swg.run_configuration.routes`, the route's declared interface,
its randomized flag where the decision has one, and the validator of its settings. The registries are frozen
mappings because a route is state one process must not change under another.

At the activation boundary the non-default routes are registered beside the named defaults: `kendall_tau_b`,
`kendall_tau_a_manuscript` and `spearman_rho` for the tau statistic; `monte_carlo_p_value` and `percentile_only`
for the tau report; `legacy_seven` and `manuscript_six` for the two-sample battery. The tau statistic is a
required selection with no named default, and an omitted `tau_statistic` is refused; `tau_report`,
`two_sample_battery`, `reuse_qualification` and `series_acceptance` resolve an omitted key to their named
defaults. Reuse qualification's only registered route is `descriptive`; the series assertion registers
`no_bound`, its named default, and `configured_bounds`.

`ValidationRoutes` is the frozen record of one resolved selection per decision that the shared tests take as
their keyword-only `routes` argument; `DEFAULT_ROUTES` holds the named defaults, and `resolve_routes(run_table)`
is the one resolver. It reads the decision keys of this system's run-level table, requires `tau_statistic`,
resolves an omitted `tau_report`, `two_sample_battery` or `reuse_qualification` to its named default, refuses an
unregistered name or an invalid setting before any draw naming the decision and the value, hands the selected
entries to `known_issue_report`, and returns a new record. No module or process holds route state: each call uses
only the record passed to it.

The routes' interfaces are the master's own:

- a tau-statistic route is `statistic(x, y) -> float`, over the pair's complete rows, returning NaN where the
  statistic is undefined;
- a tau-report route is `report(t, reference, alpha, calibration) -> (fields, decision)`, its decision none
  unless `calibration` reads `matched`;
- a two-sample-battery route is an ordered tuple of `(test name, randomized, test(a, b, generator, settings) ->
  (statistic, p-value, p-value bound))`;
- a reuse-qualification route is `qualify(kind, cell, surfaces, generator) -> reference or none`, its reference
  meeting the matched conditions or none leaving the comparison descriptive.

Not established: that a route's declared function computes the statistic its decision names; the registry
states the routes its decisions declare and calls only the route the caller's record selects.
"""

from __future__ import annotations

import math
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass, field
from types import MappingProxyType

import numpy
from scipy import stats

from multidriver_swg.generator_validation.qualification import descriptive_qualify
from multidriver_swg.generator_validation.series import (
    configured_bounds_assess,
    no_bound_assess,
    validate_configured_bounds,
)
from multidriver_swg.run_configuration.routes import RouteEntry, known_issue_report

TAU_STATISTIC_DECISION = "generator-validation.tau-statistic"
TAU_REPORT_DECISION = "generator-validation.tau-report"
TWO_SAMPLE_BATTERY_DECISION = "generator-validation.two-sample-battery"
REUSE_QUALIFICATION_DECISION = "generator-validation.reuse-qualification"
SERIES_ACCEPTANCE_DECISION = "generator-validation.series-acceptance"

# The keys `[generator_validation]` states, mapped to the decision each selects. A key whose registry a chunk
# has not added yet is refused as unregistered when a run table names it.
DECISIONS_BY_KEY: Mapping[str, str] = MappingProxyType(
    {
        "tau_statistic": TAU_STATISTIC_DECISION,
        "tau_report": TAU_REPORT_DECISION,
        "two_sample_battery": TWO_SAMPLE_BATTERY_DECISION,
        "reuse_qualification": REUSE_QUALIFICATION_DECISION,
        "series_acceptance": SERIES_ACCEPTANCE_DECISION,
    }
)

# The named defaults a named_default decision resolves to when its key is omitted. `tau_statistic` is absent at
# and after the activation boundary: the decision has no default and its key is a required selection.
_NAMED_DEFAULTS: Mapping[str, str] = MappingProxyType(
    {
        "tau_report": "monte_carlo_p_value",
        "two_sample_battery": "legacy_seven",
        "reuse_qualification": "descriptive",
        "series_acceptance": "no_bound",
    }
)

_KENDALL_TAU_A_KNOWN_ISSUE = (
    "With ties in the record and none in the draws, its finite-draw rule rejected 0.095 at level 0.05 against "
    "0.043 for tau-b."
)

# The decision strings a tau result's `result` and `decision` fields take, matching `shared_tests`.
REJECT = "reject"
FAIL_TO_REJECT = "fail to reject"

SettingsValidator = Callable[[Mapping[str, object]], Mapping[str, object]]
BatteryTestResult = tuple[float, float, tuple[float, float] | None]
BatteryTest = Callable[
    [numpy.ndarray, numpy.ndarray, numpy.random.Generator | None, Mapping[str, object]], BatteryTestResult
]
BatteryTestSpec = tuple[str, bool, BatteryTest]


class RouteSelectionError(ValueError):
    """A route name, a route setting or a run table this module refuses, naming the decision and the value."""


def _no_settings(settings: Mapping[str, object]) -> Mapping[str, object]:
    """Return the empty settings of a route that declares none, refusing a setting it does not declare."""
    if settings:
        raise ValueError(
            f"this route declares no settings and was given {', '.join(repr(name) for name in sorted(settings))}"
        )
    return MappingProxyType({})


@dataclass(frozen=True)
class Route:
    """One route registered for a generator-validation decision.

    `entry` is the shared `RouteEntry`, carrying the decision, the route's name, its callable and its known
    issues. `interface` is the route's declared interface: the statistic or report callable for those
    decisions, and the ordered tuple of `(test name, randomized, test callable)` tests for a battery. For a
    battery the entry's callable returns that ordered tuple, because a shared entry's function is callable.
    `randomized` marks a battery route that draws from the generator its caller passes. `validate_settings`
    checks the settings a run selects the route with and returns them read-only.
    """

    entry: RouteEntry
    interface: object
    randomized: bool = False
    validate_settings: SettingsValidator = _no_settings

    def __post_init__(self) -> None:
        """Refuse a route whose interface, randomized flag or settings validator is not of its declared kind."""
        if not isinstance(self.randomized, bool):
            raise RouteSelectionError(
                f"route {self.entry.name!r} carries randomized {self.randomized!r}: it is a boolean"
            )
        if not callable(self.validate_settings):
            raise RouteSelectionError(
                f"route {self.entry.name!r} carries settings validator {self.validate_settings!r}: it is callable"
            )
        if callable(self.interface):
            return
        if not isinstance(self.interface, tuple) or not all(
            isinstance(spec, tuple)
            and len(spec) == 3
            and isinstance(spec[0], str)
            and isinstance(spec[1], bool)
            and callable(spec[2])
            for spec in self.interface
        ):
            raise RouteSelectionError(
                f"route {self.entry.name!r} carries interface {self.interface!r}: it is a callable or an ordered "
                "tuple of (test name, randomized, test callable)"
            )

    @property
    def name(self) -> str:
        """The spelling a configuration selects the route by."""
        return self.entry.name

    @property
    def decision(self) -> str:
        """The decision this route belongs to."""
        return self.entry.decision

    @property
    def function(self) -> Callable[..., object]:
        """The callable the shared entry carries."""
        return self.entry.function

    @property
    def known_issues(self) -> tuple[str, ...]:
        """The ordered statements of what the route gets wrong, empty when it has none."""
        return self.entry.known_issues


@dataclass(frozen=True)
class ResolvedRoute:
    """One decision's resolved selection: the registered route and its validated route-specific settings."""

    route: Route
    settings: Mapping[str, object] = field(default_factory=dict)

    def __post_init__(self) -> None:
        """Refuse a value that is not a registered route and hold the validated settings read-only."""
        if not isinstance(self.route, Route):
            raise RouteSelectionError(f"resolved selection carries {self.route!r}: it is a Route")
        if not isinstance(self.settings, Mapping):
            raise RouteSelectionError(f"resolved settings are {self.settings!r}: they are a table of named settings")
        object.__setattr__(self, "settings", MappingProxyType(dict(self.settings)))

    @property
    def entry(self) -> RouteEntry:
        """The shared route entry of the selected route."""
        return self.route.entry

    @property
    def name(self) -> str:
        """The selected route's registered name."""
        return self.route.name

    @property
    def decision(self) -> str:
        """The decision the selected route belongs to."""
        return self.route.decision

    @property
    def function(self) -> Callable[..., object]:
        """The callable the selected route's shared entry carries."""
        return self.route.function

    @property
    def interface(self) -> object:
        """The selected route's declared interface."""
        return self.route.interface

    @property
    def randomized(self) -> bool:
        """Whether the selected route draws from the generator its caller passes."""
        return self.route.randomized

    @property
    def known_issues(self) -> tuple[str, ...]:
        """The known issues of the selected route."""
        return self.route.known_issues


REUSE_QUALIFICATION_ROUTES: Mapping[str, Route] = MappingProxyType(
    {
        "descriptive": Route(
            RouteEntry(REUSE_QUALIFICATION_DECISION, "descriptive", descriptive_qualify),
            interface=descriptive_qualify,
        ),
    }
)


def _default_reuse_qualification() -> ResolvedRoute:
    """Return the named default reuse-qualification route, for a record constructed without one."""
    return ResolvedRoute(REUSE_QUALIFICATION_ROUTES[_NAMED_DEFAULTS["reuse_qualification"]])


SERIES_ACCEPTANCE_ROUTES: Mapping[str, Route] = MappingProxyType(
    {
        "no_bound": Route(
            RouteEntry(SERIES_ACCEPTANCE_DECISION, "no_bound", no_bound_assess),
            interface=no_bound_assess,
        ),
        "configured_bounds": Route(
            RouteEntry(SERIES_ACCEPTANCE_DECISION, "configured_bounds", configured_bounds_assess),
            interface=configured_bounds_assess,
            validate_settings=validate_configured_bounds,
        ),
    }
)


def _default_series_acceptance() -> ResolvedRoute:
    """Return the named default series-acceptance route, for a record constructed without one."""
    return ResolvedRoute(SERIES_ACCEPTANCE_ROUTES[_NAMED_DEFAULTS["series_acceptance"]])


@dataclass(frozen=True)
class ValidationRoutes:
    """The resolved route of each decision generator validation has a registry for, in one frozen record.

    Every shared test takes this record as its keyword-only `routes` argument and uses only the selections it
    carries, so no module or process holds route state and two calls under different records do not affect
    each other. The record has one field per decision: the tau statistic, the tau report, the two-sample
    battery, reuse qualification and series acceptance.
    """

    tau_statistic: ResolvedRoute
    tau_report: ResolvedRoute
    two_sample_battery: ResolvedRoute
    reuse_qualification: ResolvedRoute = field(default_factory=_default_reuse_qualification)
    series_acceptance: ResolvedRoute = field(default_factory=_default_series_acceptance)

    def __post_init__(self) -> None:
        """Refuse a field that is not a resolved route."""
        for name in ("tau_statistic", "tau_report", "two_sample_battery", "reuse_qualification", "series_acceptance"):
            value = getattr(self, name)
            if not isinstance(value, ResolvedRoute):
                raise RouteSelectionError(f"field {name!r} is {value!r}: it is a ResolvedRoute")


def kendall_tau_b(x: Iterable[float], y: Iterable[float]) -> float:
    """Kendall's tau-b of two aligned samples, ties corrected in the denominator; NaN where it is undefined."""
    return float(stats.kendalltau(x, y).statistic)


def kendall_tau_a_manuscript(x: Iterable[float], y: Iterable[float]) -> float:
    """E-15's tau-a of two aligned samples: every concordant pair scores +1 and every other pair scores -1."""
    xs = [float(value) for value in x]
    ys = [float(value) for value in y]
    if len(xs) != len(ys):
        raise ValueError(f"the two samples hold {len(xs)} and {len(ys)} values: a tau is over aligned samples")
    n = len(xs)
    if n < 2:
        return math.nan
    score = 0
    for first in range(n):
        for second in range(first + 1, n):
            score += 1 if (xs[second] - xs[first]) * (ys[second] - ys[first]) > 0 else -1
    return float(2 * score / (n * (n - 1)))


def spearman_rho(x: Iterable[float], y: Iterable[float]) -> float:
    """Spearman's rank correlation of two aligned samples; NaN where it is undefined."""
    return float(stats.spearmanr(x, y).statistic)


def monte_carlo_p_value(
    t: float,
    reference: Iterable[float],
    alpha: float,
    calibration: str,
) -> tuple[dict[str, float | None], str | None]:
    """The two-sided Monte Carlo p-value and empirical percentile of an observed tau against a reference.

    Over the defined reference taus (m of them), the p-value is
    `min(1, 2 * min((1 + #{T <= t}) / (m + 1), (1 + #{T >= t}) / (m + 1)))` and the percentile is
    `#{T <= t} / m`. A matched observation reference decides `reject` when `p <= alpha` and `fail to reject`
    otherwise; a nominal reference returns no decision. An undefined observed tau or an empty reference returns
    no percentile, no p-value and no decision.
    """
    values = [float(value) for value in reference if not math.isnan(float(value))]
    observed = float(t)
    if math.isnan(observed) or not values:
        return {"statistic": None if math.isnan(observed) else observed, "percentile": None, "p_value": None}, None
    m = len(values)
    at_most = sum(1 for value in values if value <= observed)
    at_least = sum(1 for value in values if value >= observed)
    p_value = min(1.0, 2.0 * min((1 + at_most) / (m + 1), (1 + at_least) / (m + 1)))
    fields: dict[str, float | None] = {
        "statistic": observed,
        "percentile": at_most / m,
        "p_value": p_value,
    }
    decision = None
    if calibration == "matched":
        decision = REJECT if p_value <= alpha else FAIL_TO_REJECT
    return fields, decision


def percentile_only(
    t: float,
    reference: Iterable[float],
    alpha: float,
    calibration: str,
) -> tuple[dict[str, float | None], str | None]:
    """E-16's percentile report: publishes the statistic and percentile, deciding by the default route's rule.

    The fields are `statistic` and `percentile`; no `p_value` key is published. The decision uses the same
    two-sided finite-draw p-value rule as `monte_carlo_p_value` and is taken only on a matched reference. An
    undefined observed tau or an empty reference returns no percentile and no decision.
    """
    values = [float(value) for value in reference if not math.isnan(float(value))]
    observed = float(t)
    if math.isnan(observed) or not values:
        return {"statistic": None if math.isnan(observed) else observed, "percentile": None}, None
    m = len(values)
    at_most = sum(1 for value in values if value <= observed)
    at_least = sum(1 for value in values if value >= observed)
    p_value = min(1.0, 2.0 * min((1 + at_most) / (m + 1), (1 + at_least) / (m + 1)))
    fields: dict[str, float | None] = {
        "statistic": observed,
        "percentile": at_most / m,
    }
    decision = None
    if calibration == "matched":
        decision = REJECT if p_value <= alpha else FAIL_TO_REJECT
    return fields, decision


def _cramer_von_mises(
    a: numpy.ndarray, b: numpy.ndarray, generator: numpy.random.Generator | None, settings: Mapping[str, object]
) -> BatteryTestResult:
    """The Cramer-von Mises two-sample test's statistic and p-value."""
    result = stats.cramervonmises_2samp(a, b)
    return float(result.statistic), float(result.pvalue), None


def _kolmogorov_smirnov(
    a: numpy.ndarray, b: numpy.ndarray, generator: numpy.random.Generator | None, settings: Mapping[str, object]
) -> BatteryTestResult:
    """The two-sample Kolmogorov-Smirnov test's statistic and p-value."""
    result = stats.ks_2samp(a, b)
    return float(result.statistic), float(result.pvalue), None


def _mann_whitney_u(
    a: numpy.ndarray, b: numpy.ndarray, generator: numpy.random.Generator | None, settings: Mapping[str, object]
) -> BatteryTestResult:
    """The two-sided Mann-Whitney U test's statistic and p-value."""
    result = stats.mannwhitneyu(a, b, alternative="two-sided")
    return float(result.statistic), float(result.pvalue), None


def _wilcoxon_rank_sum(
    a: numpy.ndarray, b: numpy.ndarray, generator: numpy.random.Generator | None, settings: Mapping[str, object]
) -> BatteryTestResult:
    """The Wilcoxon rank-sum test's statistic and p-value."""
    result = stats.ranksums(a, b)
    return float(result.statistic), float(result.pvalue), None


def _student_t(
    a: numpy.ndarray, b: numpy.ndarray, generator: numpy.random.Generator | None, settings: Mapping[str, object]
) -> BatteryTestResult:
    """Student's t-test with equal variances: its statistic and p-value."""
    result = stats.ttest_ind(a, b, equal_var=True)
    return float(result.statistic), float(result.pvalue), None


def _welch_t(
    a: numpy.ndarray, b: numpy.ndarray, generator: numpy.random.Generator | None, settings: Mapping[str, object]
) -> BatteryTestResult:
    """Welch's t-test with unequal variances: its statistic and p-value."""
    result = stats.ttest_ind(a, b, equal_var=False)
    return float(result.statistic), float(result.pvalue), None


def _anderson_darling(
    a: numpy.ndarray, b: numpy.ndarray, generator: numpy.random.Generator | None, settings: Mapping[str, object]
) -> BatteryTestResult:
    """The Anderson-Darling two-sample test's statistic, p-value and the installed library's [0.001, 0.25] bound."""
    result = stats.anderson_ksamp([a, b])
    return float(result.statistic), float(result.pvalue), (0.001, 0.25)


# The seven tests of the `legacy_seven` battery, by the name the results table gives each down to its typographic
# apostrophes, in the order `shared_tests` runs them.
_LEGACY_SEVEN_TESTS: tuple[BatteryTestSpec, ...] = (
    ("Cramer-von Mises", False, _cramer_von_mises),
    ("Kolmogorov-Smirnov", False, _kolmogorov_smirnov),
    ("Mann-Whitney U", False, _mann_whitney_u),
    ("Wilcoxon rank-sum", False, _wilcoxon_rank_sum),
    ("Student’s t-test (equal variances)", False, _student_t),
    ("Welch’s t-test (unequal variances)", False, _welch_t),
    ("Anderson-Darling", False, _anderson_darling),
)


def _legacy_seven_interface() -> tuple[BatteryTestSpec, ...]:
    """Return the ordered tests of the `legacy_seven` route, the ordered tuple its interface declares."""
    return _LEGACY_SEVEN_TESTS


# The manuscript's six tests: the legacy seven without Welch's t, which E-17 does not list.
_MANUSCRIPT_SIX_TESTS: tuple[BatteryTestSpec, ...] = tuple(
    spec for spec in _LEGACY_SEVEN_TESTS if spec[0] != "Welch’s t-test (unequal variances)"
)


def _manuscript_six_interface() -> tuple[BatteryTestSpec, ...]:
    """Return the ordered tests of the `manuscript_six` route, the ordered tuple its interface declares."""
    return _MANUSCRIPT_SIX_TESTS


TAU_STATISTIC_ROUTES: Mapping[str, Route] = MappingProxyType(
    {
        "kendall_tau_b": Route(
            RouteEntry(TAU_STATISTIC_DECISION, "kendall_tau_b", kendall_tau_b),
            interface=kendall_tau_b,
        ),
        "kendall_tau_a_manuscript": Route(
            RouteEntry(
                TAU_STATISTIC_DECISION,
                "kendall_tau_a_manuscript",
                kendall_tau_a_manuscript,
                known_issues=(_KENDALL_TAU_A_KNOWN_ISSUE,),
            ),
            interface=kendall_tau_a_manuscript,
        ),
        "spearman_rho": Route(
            RouteEntry(TAU_STATISTIC_DECISION, "spearman_rho", spearman_rho),
            interface=spearman_rho,
        ),
    }
)

TAU_REPORT_ROUTES: Mapping[str, Route] = MappingProxyType(
    {
        "monte_carlo_p_value": Route(
            RouteEntry(TAU_REPORT_DECISION, "monte_carlo_p_value", monte_carlo_p_value),
            interface=monte_carlo_p_value,
        ),
        "percentile_only": Route(
            RouteEntry(TAU_REPORT_DECISION, "percentile_only", percentile_only),
            interface=percentile_only,
        ),
    }
)

TWO_SAMPLE_BATTERY_ROUTES: Mapping[str, Route] = MappingProxyType(
    {
        "legacy_seven": Route(
            RouteEntry(TWO_SAMPLE_BATTERY_DECISION, "legacy_seven", _legacy_seven_interface),
            interface=_LEGACY_SEVEN_TESTS,
        ),
        "manuscript_six": Route(
            RouteEntry(TWO_SAMPLE_BATTERY_DECISION, "manuscript_six", _manuscript_six_interface),
            interface=_MANUSCRIPT_SIX_TESTS,
        ),
    }
)

# One frozen mapping per decision, by the decision's own name.
REGISTRIES: Mapping[str, Mapping[str, Route]] = MappingProxyType(
    {
        TAU_STATISTIC_DECISION: TAU_STATISTIC_ROUTES,
        TAU_REPORT_DECISION: TAU_REPORT_ROUTES,
        TWO_SAMPLE_BATTERY_DECISION: TWO_SAMPLE_BATTERY_ROUTES,
        REUSE_QUALIFICATION_DECISION: REUSE_QUALIFICATION_ROUTES,
        SERIES_ACCEPTANCE_DECISION: SERIES_ACCEPTANCE_ROUTES,
    }
)

# The default record `two_sample_tests` uses when no `routes` argument is given. `tau_statistic` is the tau-b route
# here because the shared record still carries a tau selection; `resolve_routes` never resolves an omitted
# `tau_statistic` to it, since that key is a required selection.
DEFAULT_ROUTES = ValidationRoutes(
    tau_statistic=ResolvedRoute(TAU_STATISTIC_ROUTES["kendall_tau_b"]),
    tau_report=ResolvedRoute(TAU_REPORT_ROUTES[_NAMED_DEFAULTS["tau_report"]]),
    two_sample_battery=ResolvedRoute(TWO_SAMPLE_BATTERY_ROUTES[_NAMED_DEFAULTS["two_sample_battery"]]),
    reuse_qualification=ResolvedRoute(REUSE_QUALIFICATION_ROUTES[_NAMED_DEFAULTS["reuse_qualification"]]),
    series_acceptance=ResolvedRoute(SERIES_ACCEPTANCE_ROUTES[_NAMED_DEFAULTS["series_acceptance"]]),
)


def registered_route_names(key: str) -> tuple[str, ...]:
    """Return the route names registered for the run-table key `key`, in registration order.

    A key outside the decision keys, and a key whose decision's registry is not built yet, are each refused as
    unregistered naming the decision, so a configuration loader can validate a route name by name only.
    """
    decision = DECISIONS_BY_KEY.get(key)
    if decision is None:
        raise RouteSelectionError(
            f"generator_validation.{key} is not a decision key: the keys are "
            f"{', '.join(repr(name) for name in DECISIONS_BY_KEY)}"
        )
    routes = REGISTRIES.get(decision)
    if routes is None:
        raise RouteSelectionError(
            f"decision {decision!r} is unregistered: its route registry is not built yet, so key {key!r} has no route"
        )
    return tuple(routes)


def resolve_routes(table: object = None) -> ValidationRoutes:
    """Resolve one run's `[generator_validation]` table to the frozen `ValidationRoutes` record.

    `table` is the run-level table as a mapping, or a configuration whose `to_document()` returns that mapping,
    or `None` for an empty table. Each key may be a route name or a table of `route` and optional `settings`.
    `tau_statistic` is required and an omitted key is refused naming the decision and its registered routes;
    an omitted `tau_report`, `two_sample_battery`, `reuse_qualification` or `series_acceptance` resolves to its
    named default. An
    unknown key, an unregistered route name, a decision whose registry is not built, and a setting the route's
    validator refuses are each refused before any draw, naming the decision and the value. The selected entries
    are handed to `known_issue_report` in decision order, so a route with a known issue warns through the one
    shared reporter.
    """
    declared = _declared_table(table)
    unknown = [key for key in declared if key not in DECISIONS_BY_KEY]
    if unknown:
        raise RouteSelectionError(
            f"generator-validation table carries the key {unknown[0]!r}, which is not one of "
            f"{', '.join(repr(name) for name in DECISIONS_BY_KEY)}"
        )

    selections: dict[str, ResolvedRoute] = {}
    for key, decision in DECISIONS_BY_KEY.items():
        if key in declared:
            route_name, settings = _selection_parts(key, declared[key])
        elif key in _NAMED_DEFAULTS:
            route_name, settings = _NAMED_DEFAULTS[key], {}
        else:
            continue
        routes = REGISTRIES.get(decision)
        if routes is None:
            raise RouteSelectionError(
                f"decision {decision!r} is unregistered: its route registry is not built yet, so "
                f"{route_name!r} under key {key!r} selects nothing"
            )
        if route_name not in routes:
            raise RouteSelectionError(
                f"decision {decision!r}: {route_name!r} is not a registered route; the registered routes are "
                f"{', '.join(repr(name) for name in routes)}"
            )
        route = routes[route_name]
        try:
            validated = route.validate_settings(settings)
        except ValueError as error:
            raise RouteSelectionError(
                f"decision {decision!r}: route {route_name!r} refuses the settings {settings!r}: {error}"
            ) from error
        if not isinstance(validated, Mapping):
            raise RouteSelectionError(
                f"decision {decision!r}: route {route_name!r} returned settings {validated!r}: they are a table"
            )
        selections[key] = ResolvedRoute(route, validated)

    if "tau_statistic" not in selections:
        registered = REGISTRIES[TAU_STATISTIC_DECISION]
        raise RouteSelectionError(
            f"decision {TAU_STATISTIC_DECISION!r}: key 'tau_statistic' is required and absent; the registered "
            f"routes are {', '.join(repr(name) for name in registered)}"
        )
    for name in ("tau_report", "two_sample_battery", "reuse_qualification", "series_acceptance"):
        if name not in selections:
            raise RouteSelectionError(f"decision key {name!r} resolved to no route")
    known_issue_report(
        tuple(
            selections[name].route.entry
            for name in (
                "tau_statistic",
                "tau_report",
                "two_sample_battery",
                "reuse_qualification",
                "series_acceptance",
            )
        )
    )
    return ValidationRoutes(
        tau_statistic=selections["tau_statistic"],
        tau_report=selections["tau_report"],
        two_sample_battery=selections["two_sample_battery"],
        reuse_qualification=selections["reuse_qualification"],
        series_acceptance=selections["series_acceptance"],
    )


def _declared_table(table: object) -> Mapping[str, object]:
    """Return `table` as the run-level mapping, or `{}`; accept a configuration serving `to_document()`."""
    if table is None:
        return {}
    if isinstance(table, Mapping):
        return table
    to_document = getattr(table, "to_document", None)
    if callable(to_document):
        document = to_document()
        if isinstance(document, Mapping):
            return document
    raise TypeError(
        f"resolve_routes expects the [generator_validation] table as a mapping or a value with to_document(), "
        f"and was given {type(table).__name__}"
    )


def _selection_parts(key: str, value: object) -> tuple[str, Mapping[str, object]]:
    """Return the `(route name, settings)` one decision's table value selects, refusing another shape."""
    if isinstance(value, str):
        if not value.strip():
            raise RouteSelectionError(
                f"field 'generator_validation.{key}' is {value!r}: a route is named by non-empty text"
            )
        return value, {}
    if isinstance(value, Mapping):
        foreign = sorted(str(name) for name in value if name not in ("route", "settings"))
        if foreign:
            raise RouteSelectionError(
                f"field 'generator_validation.{key}' carries {', '.join(repr(name) for name in foreign)}: "
                "a decision entry is a table of 'route' and the optional 'settings'"
            )
        if "route" not in value:
            raise RouteSelectionError(
                f"field 'generator_validation.{key}.route' is absent: a decision states the route it selects"
            )
        route = value["route"]
        if not isinstance(route, str) or not route.strip():
            raise RouteSelectionError(
                f"field 'generator_validation.{key}.route' is {route!r}: a route is named by non-empty text"
            )
        settings = value.get("settings", {})
        if not isinstance(settings, Mapping):
            raise RouteSelectionError(
                f"field 'generator_validation.{key}.settings' is {settings!r}: it is a table of named settings"
            )
        return route, settings
    route = getattr(value, "route", None)
    settings = getattr(value, "settings", None)
    if isinstance(route, str) and isinstance(settings, Mapping):
        return route, settings
    raise RouteSelectionError(
        f"field 'generator_validation.{key}' is {value!r}: it is a route name or a table of 'route' and 'settings'"
    )


__all__ = [
    "DECISIONS_BY_KEY",
    "DEFAULT_ROUTES",
    "FAIL_TO_REJECT",
    "REGISTRIES",
    "REJECT",
    "REUSE_QUALIFICATION_DECISION",
    "REUSE_QUALIFICATION_ROUTES",
    "SERIES_ACCEPTANCE_DECISION",
    "SERIES_ACCEPTANCE_ROUTES",
    "TAU_REPORT_DECISION",
    "TAU_REPORT_ROUTES",
    "TAU_STATISTIC_DECISION",
    "TAU_STATISTIC_ROUTES",
    "TWO_SAMPLE_BATTERY_DECISION",
    "TWO_SAMPLE_BATTERY_ROUTES",
    "Route",
    "RouteSelectionError",
    "ResolvedRoute",
    "ValidationRoutes",
    "kendall_tau_a_manuscript",
    "kendall_tau_b",
    "monte_carlo_p_value",
    "percentile_only",
    "registered_route_names",
    "resolve_routes",
    "spearman_rho",
]
