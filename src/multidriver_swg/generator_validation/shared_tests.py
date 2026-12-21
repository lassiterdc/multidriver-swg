"""The two tests that generator validation and the dependence model share, each beside the legacy test it replaces.

A generated table is checked against an observed one in two ways. `pairwise_tau_test` asks, for each pair of
columns, whether the observed rank correlation lies where the generator's own tables put theirs, by drawing tables
from a caller-supplied generator of tables. `two_sample_tests` asks whether two samples of one statistic could come
from one distribution, by running the ordered tests of the selected battery at one significance level. Neither is
owned by the dependence model, which imports them from here and defines neither.

EACH TEST IS THE CURRENT SIDE OF A PAIR. `legacy_monte_carlo_tau_test` and `legacy_perform_two_sample_tests` are the
legacy functions of `_utils.py` lines 718-746 and 857-921 reproduced under their own names, registered as the
`pre_refactor` sides so that a run can select them. The legacy sides are unchanged.

THE ROUTES. Each function takes one keyword-only `routes` argument: the frozen `ValidationRoutes` record the caller
resolved with `resolve_routes`. `pairwise_tau_test` calls the statistic and report callables its `tau_statistic` and
`tau_report` routes declare; when `routes` is omitted it resolves an empty table through `resolve_routes`, so before
the activation boundary the omitted argument resolves to `kendall_tau_b` and from the boundary on it is refused before
any draw. `two_sample_tests` defaults to `DEFAULT_ROUTES` and runs the ordered tuple of named tests its
`two_sample_battery` route declares with the route's validated settings; it also takes the keyword-only `generator`,
which a randomized battery route draws from and which such a route refuses to run without.

THE TAU TEST'S REFERENCE. For a pair, the selected statistic is computed on the observed pair's complete rows, the
rows where both columns are present, whose count is the observed effective size `n`. Every drawn table's statistic
is computed on exactly `n` such rows: the draw callable is asked for `n` rows, and a draw holding fewer complete rows
gives the pair's status `not tested` with the reason `reference size mismatch`. A draw callable may declare a
reference with three attributes, which `declare_draw` sets:

- `reference_source` — a string naming where the reference came from (default: the callable's own name);
- `observation_contract` — the observed record's observation contract each drawn row passes through, or `None`;
- `exchangeable` — whether the drawn tables are independent draws of the null law, exchangeable with the observed
  statistic under the null (default `False`).

`calibration` reads `matched` only when the drawn reference has the observed effective size, the observed pair has no
missing row, the draw callable declares an observation contract and declares exchangeability true; otherwise it reads
`nominal`. The selected report callable receives the observed tau, the simulated taus, the level and the calibration,
and decides only on a matched reference. A nominal result publishes its statistic, percentile and (where its report
route publishes one) p-value as descriptive evidence, with status `tested`, no level and no decision. An undefined
observed statistic, a reference with no defined simulated tau, or a reference size mismatch gives a result with
status `not tested`, its reason, and no level and no decision. An undefined simulated tau leaves the reference's
denominator and is counted in `undefined_reference_taus`.

THE TWO-SAMPLE BATTERY. `two_sample_tests` keeps the columns `Test`, `p-value` and `Conclusion` and adds `status`,
`reason`, `n_1`, `n_2` and `p_value_bound`, the last naming the bound a library applied to a p-value. It also carries
the evidence columns `method`, `divergences` and `route`: the side (`current`), the divergence keys the selected routes
carry and the selected battery route's name. An empty sample or an undefined statistic gives a row with status
`not tested`, its reason, a NaN p-value and the conclusion `not_tested`, and never raises.

THE DIVERGENCE KEYS. The method identity of a tau result names `E-15` when its statistic route computes tau-b or
Spearman's rho rather than the manuscript's tau-a, and `E-16` when its report route publishes a p-value or percentile
that departs from the manuscript's read; a battery row names `E-17` when its route keeps Welch's t-tests in the seven
test solution. No other route carries an entry, and each selected route contributes only the entry assigned to it.
"""

from __future__ import annotations

import itertools
import math
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from typing import Any

import numpy
import pandas as pd
from scipy import stats

from multidriver_swg.generator_validation.routes import (
    DEFAULT_ROUTES,
    ValidationRoutes,
    kendall_tau_b,
    monte_carlo_p_value,
    resolve_routes,
)
from multidriver_swg.pairs import pair_side

# The legacy test draws from the vine library with its default of one thread; naming it keeps the draw the same if a
# later library version changes that default.
DRAW_THREADS = 1

REJECT = "reject"
FAIL_TO_REJECT = "fail to reject"
TWO_SAMPLE_FAIL_TO_REJECT = "fail_to_reject"
NOT_TESTED_CONCLUSION = "not_tested"

TESTED = "tested"
NOT_TESTED = "not tested"
MATCHED = "matched"
NOMINAL = "nominal"
CURRENT = "current"

REFERENCE_SIZE_MISMATCH = "reference size mismatch"
UNDEFINED_OBSERVED_STATISTIC = "undefined observed statistic"
NO_DEFINED_REFERENCE = "reference holds no defined statistic"
EMPTY_SAMPLE = "empty sample"
UNDEFINED_STATISTIC = "undefined statistic"

# The names of the tau statistic and tau report routes that carry each divergence entry, and the test name that marks
# the seven-test battery's departure. A route outside these lists carries no entry.
_E15_ROUTE_NAMES = frozenset({"kendall_tau_b", "spearman_rho"})
_E16_ROUTE_NAMES = frozenset({"monte_carlo_p_value", "percentile_only"})
_E17_TEST_NAME = "Welch’s t-test (unequal variances)"

BATTERY_COLUMNS = (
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
)

DrawTable = Callable[[int, numpy.random.Generator], pd.DataFrame]


@dataclass(frozen=True)
class TauTestResult:
    """The result of the tau test of one pair of columns, with the evidence of the route that produced it.

    - `columns` — the two column names, in the observed table's order.
    - `observed_tau` — the selected rank correlation over the observed pair's complete rows (NaN when undefined).
    - `simulated_taus` — the selected statistic of each drawn table, including any undefined draw as NaN.
    - `percentile` — the empirical distribution function the report route publishes, or `None`.
    - `p_value` — the two-sided p-value the report route publishes, or `None` where the route publishes none, the
      status is `not tested`, or the observed statistic is undefined.
    - `result` — `"reject"` or `"fail to reject"` when the reference is `matched` and the status is `tested`, else
      `None`.
    - `level` — the significance level of a decision, or `None` when no decision is carried.
    - `calibration` — `"matched"` when the reference meets the observed pair's effective size, observation contract
      and exchangeability declaration, else `"nominal"`.
    - `status` — `"tested"` or `"not tested"`.
    - `reason` — the reason the status is `not tested`, else `None`.
    - `observed_size` — the observed pair's effective size `n`.
    - `reference_size` — the drawn reference's effective size, or `None` when no reference could be taken.
    - `replicate_count` — the number of tables the test asks the draw callable for.
    - `undefined_reference_taus` — how many drawn taus were undefined and left out of the reference's count.
    - `reference_source` — the draw callable's declared source, or its name.
    - `observation_contract` — the draw callable's declared observation contract, or `None`.
    - `method` — the method side (`current`).
    - `divergences` — the divergence entries the selected routes carry.
    - `tau_statistic_route` / `tau_report_route` — the names of the selected routes this result ran.
    """

    columns: tuple[str, str]
    observed_tau: float
    simulated_taus: pd.Series
    percentile: float | None = None
    p_value: float | None = None
    result: str | None = None
    level: float | None = None
    calibration: str = NOMINAL
    status: str = TESTED
    reason: str | None = None
    observed_size: int = 0
    reference_size: int | None = None
    replicate_count: int = 0
    undefined_reference_taus: int = 0
    reference_source: str | None = None
    observation_contract: object | None = None
    method: str = CURRENT
    divergences: tuple[str, ...] = ()
    tau_statistic_route: str = ""
    tau_report_route: str = ""


def _nearest_rank(series: pd.Series, value: float) -> float:
    """The percentile rank, among `series`, of the member of `series` nearest `value`."""
    ranks = series.rank(pct=True)
    closest_value = series.iloc[(series - value).abs().argsort()[:1]].values[0]
    return ranks[series == closest_value].iloc[0]


def _result(p_value: float, alpha: float) -> str:
    """Reject when the p-value lies in either tail, `alpha / 2` wide, and fail to reject between them."""
    if p_value < alpha / 2 or p_value > 1 - (alpha / 2):
        return REJECT
    return FAIL_TO_REJECT


def declare_draw(
    draw: DrawTable,
    *,
    reference_source: str,
    observation_contract: object | None = None,
    exchangeable: bool = False,
) -> DrawTable:
    """Return a draw callable carrying the reference declaration `pairwise_tau_test` reads.

    The returned callable forwards each draw to `draw` and carries `reference_source`, `observation_contract` and
    `exchangeable` as attributes. A callable may instead carry those attributes itself.
    """
    if not callable(draw):
        raise TypeError(f"a draw is callable and was given {type(draw).__name__}")
    if not isinstance(reference_source, str) or not reference_source:
        raise ValueError(f"reference_source is {reference_source!r}: a source is named by non-empty text")
    if not isinstance(exchangeable, bool):
        raise TypeError(f"exchangeable is {exchangeable!r}: it is `True` or `False`")

    def declared(rows: int, generator: numpy.random.Generator) -> pd.DataFrame:
        """`rows` rows from the declared draw."""
        return draw(rows, generator)

    declared.reference_source = reference_source
    declared.observation_contract = observation_contract
    declared.exchangeable = exchangeable
    declared.__name__ = getattr(draw, "__name__", "draw")
    declared.__doc__ = getattr(draw, "__doc__", None)
    return declared


def bootstrap_draw(simulated: pd.DataFrame) -> DrawTable:
    """A draw function that resamples the rows of `simulated` with replacement, using the generator it is given.

    A resample of a finite simulated pool is not declared exchangeable, since its draws share the pool, so its
    reference reads `nominal`.
    """

    def draw(rows: int, generator: numpy.random.Generator) -> pd.DataFrame:
        """`rows` rows of `simulated`, each picked uniformly and independently."""
        return simulated.sample(n=rows, replace=True, random_state=generator)

    draw.reference_source = "bootstrap"
    draw.observation_contract = None
    draw.exchangeable = False
    return draw


def _tau_divergences(routes: ValidationRoutes) -> tuple[str, ...]:
    """The divergence entries the selected tau statistic and tau report routes carry, in entry order."""
    entries: list[str] = []
    statistic = routes.tau_statistic
    if (
        statistic.name in _E15_ROUTE_NAMES
        or statistic.function is kendall_tau_b
        or statistic.interface is kendall_tau_b
    ):
        entries.append("E-15")
    report = routes.tau_report
    if (
        report.name in _E16_ROUTE_NAMES
        or report.function is monte_carlo_p_value
        or report.interface is monte_carlo_p_value
    ):
        entries.append("E-16")
    return tuple(entries)


def _battery_divergences(routes: ValidationRoutes, tests: tuple[tuple[str, bool, Any], ...]) -> tuple[str, ...]:
    """The divergence entries the selected battery route carries: the seven-test solution carries E-17."""
    route = routes.two_sample_battery
    if route.name == "legacy_seven" or any(name == _E17_TEST_NAME for name, _randomized, _test in tests):
        return ("E-17",)
    return ()


def _declared_attribute(draw: object, names: tuple[str, ...], default: object = None) -> object:
    """The first attribute `draw` carries among `names`, else `default`."""
    for name in names:
        if hasattr(draw, name):
            return getattr(draw, name)
    return default


def _reference_source(draw: object) -> str:
    """The reference source a draw callable declares, else the callable's own name."""
    declared = _declared_attribute(draw, ("reference_source", "source"))
    if isinstance(declared, str) and declared:
        return declared
    return getattr(draw, "__name__", type(draw).__name__)


def _observation_contract(draw: object) -> object | None:
    """The observation contract a draw callable declares, or `None` when it declares none."""
    contract = _declared_attribute(draw, ("observation_contract", "contract"))
    if contract is None or contract is False:
        return None
    return contract


def _declares_exchangeability(draw: object) -> bool:
    """Whether a draw callable declares its drawn tables exchangeable with the observed statistic under the null."""
    declared = _declared_attribute(draw, ("exchangeable", "exchangeability", "declares_exchangeability"), False)
    if callable(declared):
        declared = declared()
    return bool(declared)


def _statistic_value(statistic: Callable[[Any, Any], float], x: Any, y: Any) -> float:
    """The selected route's statistic on two aligned columns, or NaN where the route returns no value."""
    value = statistic(x, y)
    if value is None:
        return math.nan
    return float(value)


def _report_fields(fields: object) -> Mapping[str, Any]:
    """The fields a report route publishes, as a mapping; anything else is refused."""
    if not isinstance(fields, Mapping):
        raise TypeError(f"a tau report route publishes a mapping of fields and returned {fields!r}")
    return fields


@pair_side(pair="generator-validation.pairwise-tau-test", side="current")
def pairwise_tau_test(
    observed: pd.DataFrame,
    draw: DrawTable,
    n_samples: int,
    alpha: float,
    generator: numpy.random.Generator,
    *,
    routes: ValidationRoutes | None = None,
) -> tuple[TauTestResult, ...]:
    """Test every pair of columns of `observed` against tables drawn by `draw`, one result per pair in column order.

    For a pair, the rows where both columns are present give the observed statistic, and `draw(n, generator)` is called
    `n_samples` times with that effective size `n` to get the tables whose statistic of the same pair is compared. A
    drawn table holding fewer than `n` complete rows gives the pair's status `not tested` with the reason
    `reference size mismatch`; a drawn table holding more is read on its first `n` complete rows. Every pair draws its
    own tables, so a pair's result does not depend on which other columns the table holds, and `generator` is the
    only source of randomness the test adds. When `routes` is omitted it is resolved through `resolve_routes` from an
    empty table, so before the activation boundary it selects the named default statistic and from the boundary on it
    is refused before any draw.
    """
    if not isinstance(generator, numpy.random.Generator):
        raise TypeError(
            f"pairwise_tau_test takes the numpy.random.Generator the calling rule constructed, and was given "
            f"{type(generator).__name__}"
        )
    if isinstance(n_samples, bool) or not isinstance(n_samples, int) or n_samples < 1:
        raise ValueError(f"n_samples is {n_samples!r}: the test needs a positive whole number of drawn tables")
    if not 0.0 <= alpha <= 1.0:
        raise ValueError(f"alpha is {alpha!r}: a significance level lies between 0 and 1")
    if not callable(draw):
        raise TypeError(f"pairwise_tau_test takes a draw callable and was given {type(draw).__name__}")
    if routes is None:
        routes = resolve_routes()
    if not isinstance(routes, ValidationRoutes):
        raise TypeError(
            f"pairwise_tau_test takes the ValidationRoutes record the calling rule resolved or None, and was given "
            f"{type(routes).__name__}"
        )
    statistic = routes.tau_statistic.interface
    if not callable(statistic):
        raise TypeError(
            f"route {routes.tau_statistic.name!r} of decision {routes.tau_statistic.decision!r} carries interface "
            f"{statistic!r}: a tau statistic is callable"
        )
    report = routes.tau_report.interface
    if not callable(report):
        raise TypeError(
            f"route {routes.tau_report.name!r} of decision {routes.tau_report.decision!r} carries interface "
            f"{report!r}: a tau report is callable"
        )

    divergences = _tau_divergences(routes)
    source = _reference_source(draw)
    contract = _observation_contract(draw)
    exchangeable = _declares_exchangeability(draw)
    results: list[TauTestResult] = []
    for first, second in itertools.combinations(observed.columns, 2):
        subset = observed[[first, second]]
        complete = subset.dropna()
        n = len(complete)
        observed_has_missing = len(complete) != len(subset)
        observed_tau = _statistic_value(statistic, complete[first], complete[second]) if n else math.nan
        common = {
            "columns": (first, second),
            "observed_tau": observed_tau,
            "simulated_taus": pd.Series(dtype=float),
            "percentile": None,
            "p_value": None,
            "result": None,
            "level": None,
            "calibration": NOMINAL,
            "status": NOT_TESTED,
            "reason": None,
            "observed_size": n,
            "reference_size": None,
            "replicate_count": n_samples,
            "undefined_reference_taus": 0,
            "reference_source": source,
            "observation_contract": contract,
            "method": CURRENT,
            "divergences": divergences,
            "tau_statistic_route": routes.tau_statistic.name,
            "tau_report_route": routes.tau_report.name,
        }
        if not math.isfinite(observed_tau):
            results.append(TauTestResult(**{**common, "reason": UNDEFINED_OBSERVED_STATISTIC}))
            continue

        taus: list[float] = []
        reference_size: int | None = n
        size_mismatch = False
        for _ in range(n_samples):
            sampled = draw(n, generator)
            if not isinstance(sampled, pd.DataFrame):
                raise TypeError(f"a draw returns a pandas DataFrame and returned {type(sampled).__name__}")
            if first not in sampled.columns or second not in sampled.columns:
                raise ValueError(
                    f"a drawn table lacks the pair's columns {first!r} and {second!r}: it holds "
                    f"{list(sampled.columns)}"
                )
            drawn = sampled[[first, second]].dropna()
            if len(drawn) < n:
                reference_size = len(drawn)
                size_mismatch = True
                break
            drawn = drawn.iloc[:n]
            taus.append(_statistic_value(statistic, drawn[first], drawn[second]))
        simulated_taus = pd.Series(taus, dtype=float)
        if size_mismatch:
            results.append(
                TauTestResult(
                    **{
                        **common,
                        "simulated_taus": simulated_taus,
                        "reference_size": reference_size,
                        "reason": REFERENCE_SIZE_MISMATCH,
                        "undefined_reference_taus": sum(1 for value in taus if math.isnan(value)),
                    }
                )
            )
            continue
        undefined_reference_taus = sum(1 for value in taus if math.isnan(value))
        defined_reference = [value for value in taus if not math.isnan(value)]
        if not defined_reference:
            results.append(
                TauTestResult(
                    **{
                        **common,
                        "simulated_taus": simulated_taus,
                        "reference_size": n,
                        "undefined_reference_taus": undefined_reference_taus,
                        "reason": NO_DEFINED_REFERENCE,
                    }
                )
            )
            continue

        calibration = (
            MATCHED
            if not observed_has_missing and contract is not None and exchangeable
            else NOMINAL
        )
        # The report route returns the fields it publishes and the decision taken on a matched reference.
        fields, decision = report(observed_tau, simulated_taus, alpha, calibration)
        fields = _report_fields(fields)
        percentile = fields.get("percentile")
        p_value = fields.get("p_value") if "p_value" in fields else None
        results.append(
            TauTestResult(
                **{
                    **common,
                    "simulated_taus": simulated_taus,
                    "percentile": None if percentile is None else float(percentile),
                    "p_value": None if p_value is None else float(p_value),
                    "result": decision,
                    "level": alpha if calibration == MATCHED else None,
                    "calibration": calibration,
                    "status": TESTED,
                    "reason": None,
                    "reference_size": n,
                    "undefined_reference_taus": undefined_reference_taus,
                }
            )
        )
    return tuple(results)


@pair_side(pair="generator-validation.pairwise-tau-test", side="pre_refactor")
def legacy_monte_carlo_tau_test(
    df_obs, col1_iloc, col2_iloc, df_simulated=None, cop_fitted=None, n_samples=1000, alpha=0.05
):
    """The legacy tau test of one pair of columns, drawing from a fitted vine or bootstrapping a simulated table.

    With `cop_fitted`, each of the `n_samples` tables is `cop_fitted.simulate`, named to run on one thread; without
    it, each is a resample of `df_simulated` that names no seed. Returns the result, the p-value, the simulated taus
    and the observed tau, in the order the legacy function returned them.
    """
    df_obs_subset = df_obs.iloc[:, [col1_iloc, col2_iloc]].dropna()
    tau_obs, _ = stats.kendalltau(df_obs_subset.iloc[:, 0], df_obs_subset.iloc[:, 1])

    simulated_taus = []
    for _ in range(n_samples):
        if cop_fitted is not None:
            df_sampled_for_tau = pd.DataFrame(cop_fitted.simulate(n=len(df_obs_subset), num_threads=DRAW_THREADS))
            df_sampled_for_tau.columns = df_obs.columns
        else:
            df_sampled_for_tau = df_simulated.sample(n=len(df_obs_subset), replace=True)
        tau_simulated, _ = stats.kendalltau(
            df_sampled_for_tau.iloc[:, col1_iloc], df_sampled_for_tau.iloc[:, col2_iloc]
        )
        simulated_taus.append(tau_simulated)

    simulated_taus = pd.Series(simulated_taus)

    pvalue = _nearest_rank(simulated_taus, tau_obs)
    return _result(pvalue, alpha), pvalue, simulated_taus, tau_obs


@pair_side(pair="generator-validation.two-sample-tests", side="current")
def two_sample_tests(
    sample_1,
    sample_2,
    alpha: float = 0.05,
    *,
    routes: ValidationRoutes = DEFAULT_ROUTES,
    generator: numpy.random.Generator | None = None,
) -> pd.DataFrame:
    """Run the selected battery of two-sample tests and return one row each.

    The selected route's interface is the ordered tuple of `(test name, randomized, test callable)` entries. Each test
    callable receives the two samples as float arrays, `generator` and the route's validated settings, and returns
    `(statistic, p-value, p-value bound)`. A route that draws from `generator` is refused before any computation when
    no generator is given.

    The table holds one row per test with columns `Test`, `p-value`, `Conclusion`, `status`, `reason`, `n_1`, `n_2`,
    `p_value_bound`, `method`, `divergences` and `route`. A tested row's conclusion is `reject` when its p-value is
    below `alpha` and `fail_to_reject` otherwise. An empty sample or an undefined statistic gives a row whose status is
    `not tested`, with its reason, a NaN p-value and the conclusion `not_tested`, and never raises.
    """
    if not isinstance(routes, ValidationRoutes):
        raise TypeError(
            f"two_sample_tests takes a ValidationRoutes record and was given {type(routes).__name__}"
        )
    battery = routes.two_sample_battery
    tests = battery.interface
    if not isinstance(tests, tuple):
        raise TypeError(
            f"route {battery.name!r} of decision {battery.decision!r} carries interface {tests!r}: a two-sample "
            "battery is an ordered tuple of named tests"
        )
    randomized = battery.randomized or any(bool(spec[1]) for spec in tests)
    if randomized:
        if generator is None:
            raise ValueError(
                f"route {battery.name!r} of decision {battery.decision!r} is randomized and draws from a test "
                "generator; two_sample_tests requires the keyword-only 'generator'"
            )
        if not isinstance(generator, numpy.random.Generator):
            raise TypeError(
                f"two_sample_tests takes the numpy.random.Generator the calling rule constructed for a randomized "
                f"battery route, and was given {type(generator).__name__}"
            )
    settings = battery.settings
    divergences = _battery_divergences(routes, tests)
    first = numpy.asarray(sample_1, dtype=float)
    second = numpy.asarray(sample_2, dtype=float)
    n_1 = int(first.shape[0]) if first.ndim else 0
    n_2 = int(second.shape[0]) if second.ndim else 0
    empty = n_1 == 0 or n_2 == 0
    rows: list[dict[str, Any]] = []
    for name, _test_randomized, test in tests:
        p_value = math.nan
        conclusion = NOT_TESTED_CONCLUSION
        status = NOT_TESTED
        reason: str | None = EMPTY_SAMPLE if empty else None
        bound: tuple[float, float] | None = None
        if not empty:
            try:
                statistic_value, raw_p_value, raw_bound = test(first, second, generator, settings)
            except (ValueError, IndexError, ZeroDivisionError, FloatingPointError):
                reason = UNDEFINED_STATISTIC
            else:
                bound = None if raw_bound is None else (float(raw_bound[0]), float(raw_bound[1]))
                statistic_defined = statistic_value is not None and math.isfinite(float(statistic_value))
                p_defined = raw_p_value is not None and math.isfinite(float(raw_p_value))
                if statistic_defined and p_defined:
                    p_value = float(raw_p_value)
                    conclusion = REJECT if p_value < alpha else TWO_SAMPLE_FAIL_TO_REJECT
                    status = TESTED
                    reason = None
                else:
                    reason = UNDEFINED_STATISTIC
        rows.append(
            {
                "Test": name,
                "p-value": p_value,
                "Conclusion": conclusion,
                "status": status,
                "reason": reason,
                "n_1": n_1,
                "n_2": n_2,
                "p_value_bound": bound,
                "method": CURRENT,
                "divergences": divergences,
                "route": battery.name,
            }
        )
    return pd.DataFrame(rows, columns=list(BATTERY_COLUMNS))


@pair_side(pair="generator-validation.two-sample-tests", side="pre_refactor")
def legacy_perform_two_sample_tests(sample1, sample2, alpha=0.05):
    """The legacy battery of seven two-sample tests, one test after another, returned as the table of its results."""
    sample1 = numpy.asarray(sample1, dtype=float)
    sample2 = numpy.asarray(sample2, dtype=float)

    results = {}

    cvm_result = stats.cramervonmises_2samp(sample1, sample2)
    cvm_pvalue = cvm_result.pvalue
    results["Cramer-von Mises"] = (cvm_pvalue, "reject" if cvm_pvalue < alpha else "fail_to_reject")

    ks_stat, ks_pvalue = stats.ks_2samp(sample1, sample2)
    results["Kolmogorov-Smirnov"] = (ks_pvalue, "reject" if ks_pvalue < alpha else "fail_to_reject")

    mannwhitney_stat, mannwhitney_pvalue = stats.mannwhitneyu(sample1, sample2, alternative="two-sided")
    results["Mann-Whitney U"] = (mannwhitney_pvalue, "reject" if mannwhitney_pvalue < alpha else "fail_to_reject")

    wilcoxon_stat, wilcoxon_pvalue = stats.ranksums(sample1, sample2)
    results["Wilcoxon rank-sum"] = (wilcoxon_pvalue, "reject" if wilcoxon_pvalue < alpha else "fail_to_reject")

    ttest_stat, ttest_pvalue = stats.ttest_ind(sample1, sample2, equal_var=True)
    results["Student’s t-test (equal variances)"] = (
        ttest_pvalue,
        "reject" if ttest_pvalue < alpha else "fail_to_reject",
    )

    welch_stat, welch_pvalue = stats.ttest_ind(sample1, sample2, equal_var=False)
    results["Welch’s t-test (unequal variances)"] = (
        welch_pvalue,
        "reject" if welch_pvalue < alpha else "fail_to_reject",
    )

    anderson_stat = stats.anderson_ksamp([sample1, sample2])
    anderson_pvalue = anderson_stat.pvalue
    results["Anderson-Darling"] = (anderson_pvalue, "reject" if anderson_pvalue < alpha else "fail_to_reject")
    return pd.DataFrame(
        {
            "Test": list(results.keys()),
            "p-value": [result[0] for result in results.values()],
            "Conclusion": [result[1] for result in results.values()],
        }
    )
