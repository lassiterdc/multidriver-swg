"""The census of the plotting positions and of the empirical estimator's callers.

THE RULE (T-13). Over every module under `src/multidriver_swg/`, an AST census refuses two forms outside the vendored
module `event_frequency_assessment/empirical.py` and outside the registered pre-refactor functions:

1. a call whose callee resolves to `scipy.stats.mstats.plotting_positions`, however the import is spelled;
2. a division whose denominator adds the constant 1 to a name or a `len(...)` call, with or without subtracting two
   names from the same sum, so `n + 1`, `len(x) + 1`, `n - a - b + 1` and `n + 1 - a - b` all fail.

A registered pre-refactor function is a function whose decorator is `pair_side` with the literal keyword
`side="pre_refactor"`, the marker the pair registry reads, and the exemption covers that function's own body and nothing else. Three
divisions are excepted from the denominator arm: the calibrated p-value inside the function `gof-calibration` names,
recorded here by the module path and qualified name its plan will state, and the two p-value denominators of
`dependence_modelling/cvm.py` (gate G1, question 10, of run `multidriver-swg_12-12_1322_efa-fit`). The last two are
keyed by the line the division opens on, as the ruling reads them, and a recorded exception that matches no division is
a finding, so a shift of those lines is reported rather than silently excused.

THE RULE (T-3). Over the modules the plans of this registry add, the same census refuses a caller of the vendored
empirical module outside the `diagnostics` subpackage, and a `1 / (p * r)` conversion assigned to a name containing
`return_period` or returned from a function whose name contains it, outside a registered pre-refactor body, because a
published return period is not converted from an empirical assignment outside the pre-refactor sides.

WHAT THE ARMS MISS, so no round prices this as proof. The denominator arm reads a sum whose constant term is 1, so
`2 * (n + 1)`, `(n + 1) * k`, a denominator held in a name, and `data.shape[0] + 1` are not sites; that last form is
what `cvm.empirical_joint_cdf` divides by, and the ruling names a name or a `len(...)` call and reads no attribute. The
caller arm reads a call, so a module that only re-exports the primitive (this package's own `__init__.py`) is not a
caller. The conversion arm is syntactic and keyed on `return_period` in an assignment target or a function name, so
`(1 / p) / r`, `np.reciprocal` and a conversion assigned to another name are not sites; its recall is measured on the
two incoming legacy sites and on the fixtures below and on no other form.
"""

from __future__ import annotations

import ast
import inspect
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from pathlib import Path

import pytest

from multidriver_swg.event_frequency_assessment import empirical

REPO_ROOT = Path(__file__).resolve().parents[2]
PACKAGE = REPO_ROOT / "src" / "multidriver_swg"
REGISTRY = PACKAGE / "event_frequency_assessment"
VENDORED_RELATIVE = "event_frequency_assessment/empirical.py"
VENDORED_MODULE = "multidriver_swg.event_frequency_assessment.empirical"
REGISTRY_PREFIX = "multidriver_swg.event_frequency_assessment"
DIAGNOSTICS = "diagnostics"

PLOTTING_POSITIONS = "scipy.stats.mstats.plotting_positions"

# The calibrated p-value of `gof-calibration`: the module path and qualified name the plan that builds it records, as
# `T-13` states. The module arrives with `mdf-fit-metrics-and-calibration`, so on this tree the exception matches no
# division and the exception reports nothing.
CALIBRATION = ("marginal_distribution_fitting/gof_calibration.py", "calibrated_p_value")

# The p-value divisions the census excepts: the two of `dependence_modelling/cvm.py` (`cvm_test` and `margin_screen`) and
# the two Monte Carlo forms of `generator_validation/routes.py` (`monte_carlo_p_value` and `percentile_only`), each at
# the line it opens on; each routes form holds two `(1 + count) / (m + 1)` divisions on that one line. A recorded
# exception that matches no division is a finding, so the next shift is reported rather than silently excused.
P_VALUE_DIVISIONS = (
    ("dependence_modelling/cvm.py", 258),
    ("dependence_modelling/cvm.py", 356),
    ("generator_validation/routes.py", 340),
    ("generator_validation/routes.py", 371),
)

# Legacy helpers that carry no `pair_side` decorator of their own: the function that holds the legacy fit's Gringorten
# plotting positions is the body a registered pre-refactor function wraps, so the exemption is keyed by the module path
# and qualified name, covers that function's own body and nothing else, and is a finding when it names no function.
LEGACY_HELPERS = (("marginal_distribution_fitting/candidate_fitting.py", "legacy_fit_row"),)

# Legacy helpers of the two univariate pre-refactor bodies in this registry that carry no `pair_side` decorator of
# their own: `compute_return_periods` reaches the vendored empirical module and `calculate_return_period` converts an
# empirical assignment into a return period. `T-3` exempts their own bodies on the same terms as T-13's helpers.
PRE_REFACTOR_HELPERS = (
    ("pre_refactor.py", "calculate_return_period"),
    ("pre_refactor.py", "compute_return_periods"),
)

# The helper of the multivariate pre-refactor side that carries the modern port's empirical multivariate
# plotting-position denominators `(count - alpha) / (n_samples + 1 - alpha - beta)` and no `pair_side`
# decorator of its own: it is the body the registered pre-refactor side `empirical_multivariate_labels` calls,
# so `T-13` exempts the two divisions on the same terms as its legacy helpers.
MULTIVARIATE_PRE_REFACTOR_HELPERS = (
    ("event_frequency_assessment/pre_refactor_multivariate.py", "empirical_multivariate_return_periods"),
)

# Defensible plotting-position conventions held as registry rows, each a function that calls scipy's
# `plotting_positions` on purpose. The hydrology registry's standing rule is that every defensible convention is a row
# whose `(alpha, beta)` the operator names rather than a default: the statistic-evidence view's `scipy` tie rule is the
# row for scipy's own order of tied values, which only scipy's call reproduces (a stable or input-order rank would
# change the positions of tied values, so the vendored module cannot stand in for it). The `alpha` and `beta` it passes
# are its arguments, drawn from the view's `PLOTTING_POSITIONS` table. The exemption covers that function's own body
# and nothing else, and a row naming no function is a finding.
CONVENTION_ROWS = (("interactive_decision_support/statistic_evidence.py", "_scipy_positions"),)


@dataclass(frozen=True)
class Site:
    """One site a run reads, by the module it sits in, the line it opens on and the function that owns it."""

    module: str
    line: int
    owner: str
    detail: str

    def __str__(self) -> str:
        return f"{self.module}:{self.line}: {self.owner or 'module level'} {self.detail}"


@dataclass
class Census:
    """What one run measured: the modules it read, the sites it found, and every refusal."""

    modules: list[str] = field(default_factory=list)
    calls: list[Site] = field(default_factory=list)
    divisions: list[Site] = field(default_factory=list)
    callers: list[Site] = field(default_factory=list)
    exempt: list[str] = field(default_factory=list)
    excepted: list[Site] = field(default_factory=list)
    findings: list[str] = field(default_factory=list)

    def line(self) -> str:
        """The run's denominators, so a zero finding is distinguishable from an empty scan."""
        return (
            f"modules scanned: {len(self.modules)}; plotting-position calls found: {len(self.calls)}; "
            f"denominator forms found: {len(self.divisions)}; callers of the vendored module found: "
            f"{len(self.callers)}; exempt functions found: {len(self.exempt)}; excepted divisions found: "
            f"{len(self.excepted)}"
        )


# ---- the engine ---------------------------------------------------------------------------------------------------


def _modules(root: Path) -> list[tuple[str, Path]]:
    """Every module under `root`, by its path relative to `root`, in a fixed order."""
    return sorted((path.relative_to(root).as_posix(), path) for path in root.rglob("*.py"))


def _module_name(relative: str) -> str:
    """The dotted name of a package-relative module path."""
    return "multidriver_swg." + relative[: -len(".py")].replace("/", ".")


def _package_of(module: str) -> str:
    """The package a module's relative imports resolve against."""
    return module[: -len(".__init__")] if module.endswith(".__init__") else module.rsplit(".", 1)[0]


def _from_base(node: ast.ImportFrom, module: str) -> str:
    """The absolute module an `import from` names, its dots counted against the importing module's package."""
    base = node.module or ""
    if not node.level:
        return base
    parts = _package_of(module).split(".")
    keep = len(parts) - (node.level - 1)
    if keep <= 0:
        return ""
    return ".".join(parts[:keep] + ([base] if base else []))


def _imports(tree: ast.Module, module: str) -> dict[str, str]:
    """The dotted target each name the module binds by import stands for, so a call resolves however it is spelled."""
    bound: dict[str, str] = {}
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                head = alias.name.split(".")[0]
                bound[alias.asname or head] = alias.name if alias.asname else head
        elif isinstance(node, ast.ImportFrom):
            base = _from_base(node, module)
            if not base:
                continue
            for alias in node.names:
                if alias.name != "*":
                    bound[alias.asname or alias.name] = f"{base}.{alias.name}"
    return bound


def _dotted(node: ast.expr) -> str | None:
    """The dotted name an expression spells, or `None` when it is not a name or an attribute of one."""
    if isinstance(node, ast.Name):
        return node.id
    if isinstance(node, ast.Attribute):
        base = _dotted(node.value)
        return None if base is None else f"{base}.{node.attr}"
    return None


def _resolve(node: ast.expr, bound: Mapping[str, str]) -> str | None:
    """The dotted target a callee resolves to through the module's imports."""
    dotted = _dotted(node)
    if dotted is None:
        return None
    head, _, rest = dotted.partition(".")
    target = bound.get(head)
    if target is None:
        return None
    return f"{target}.{rest}" if rest else target


def _is_pre_refactor(decorator: ast.expr) -> bool:
    """`pair_side(..., side="pre_refactor")`, however `pair_side` is reached."""
    if not isinstance(decorator, ast.Call):
        return False
    function = decorator.func
    name = (
        function.id if isinstance(function, ast.Name) else function.attr if isinstance(function, ast.Attribute) else ""
    )
    return name == "pair_side" and any(
        keyword.arg == "side" and isinstance(keyword.value, ast.Constant) and keyword.value.value == "pre_refactor"
        for keyword in decorator.keywords
    )


def _functions(tree: ast.Module) -> dict[str, ast.FunctionDef | ast.AsyncFunctionDef]:
    """The module's functions and methods by qualified name; a class contributes its name as a prefix."""
    found: dict[str, ast.FunctionDef | ast.AsyncFunctionDef] = {}

    def visit(body: list[ast.stmt], prefix: str) -> None:
        for statement in body:
            if isinstance(statement, ast.FunctionDef | ast.AsyncFunctionDef):
                found[f"{prefix}{statement.name}"] = statement
                visit(statement.body, f"{prefix}{statement.name}.")
            elif isinstance(statement, ast.ClassDef):
                visit(statement.body, f"{prefix}{statement.name}.")

    visit(tree.body, "")
    return found


def _owned(tree: ast.Module) -> list[tuple[str, ast.AST]]:
    """Every node of the module with the innermost function that holds it; module-level code's owner is empty."""
    owned: list[tuple[str, ast.AST]] = []

    def visit(node: ast.AST, prefix: str) -> None:
        if isinstance(node, ast.FunctionDef | ast.AsyncFunctionDef):
            for child in node.body:
                visit(child, f"{prefix}{node.name}.")
            return
        if isinstance(node, ast.ClassDef):
            for child in node.body:
                visit(child, f"{prefix}{node.name}.")
            return
        owned.append((prefix.rstrip("."), node))
        for child in ast.iter_child_nodes(node):
            visit(child, prefix)

    for statement in tree.body:
        visit(statement, "")
    return owned


def _terms(node: ast.expr) -> list[tuple[int, ast.expr]]:
    """The additive terms of `node` with their signs, so `n + 1 - a - b` reads as n, +1, -a, -b."""
    if isinstance(node, ast.BinOp) and isinstance(node.op, ast.Add):
        return _terms(node.left) + _terms(node.right)
    if isinstance(node, ast.BinOp) and isinstance(node.op, ast.Sub):
        return _terms(node.left) + [(-sign, term) for sign, term in _terms(node.right)]
    return [(1, node)]


def _is_count(node: ast.expr) -> bool:
    """A count the denominator arm reads: a name, or a `len(...)` call."""
    if isinstance(node, ast.Name):
        return True
    return isinstance(node, ast.Call) and isinstance(node.func, ast.Name) and node.func.id == "len"


def _adds_one(node: ast.expr) -> bool:
    """Whether a denominator adds the constant 1 to a name or a `len(...)` call, with or without subtractions.

    The count has to carry a positive sign: `1 - r` subtracts a name from the constant and adds nothing to a count, so
    the complement of a ratio is not a plotting convention, while `n + 1`, `n - a - b + 1` and `n + 1 - a - b` are.
    """
    terms = _terms(node)
    return any(
        sign > 0 and isinstance(term, ast.Constant) and not isinstance(term.value, bool) and term.value == 1
        for sign, term in terms
    ) and any(_is_count(term) for sign, term in terms if sign > 0)


def _is_one(node: ast.expr) -> bool:
    """The constant 1 of the conversion arm's numerator."""
    return isinstance(node, ast.Constant) and not isinstance(node.value, bool) and node.value == 1


def _is_product(node: ast.expr) -> bool:
    """The product the conversion arm's denominator must be."""
    return isinstance(node, ast.BinOp) and isinstance(node.op, ast.Mult)


def _named_for_a_return_period(target: ast.expr) -> bool:
    """Whether an assignment target names a return period, as the conversion arm keys it."""
    if isinstance(target, ast.Name):
        return "return_period" in target.id
    if isinstance(target, ast.Attribute):
        return "return_period" in target.attr
    return False


def census(
    root: Path,
    *,
    vendored: str = VENDORED_RELATIVE,
    calibration: tuple[str, str] = CALIBRATION,
    exceptions: tuple[tuple[str, int], ...] = (),
    legacy_helpers: tuple[tuple[str, str], ...] = (),
    convention_rows: tuple[tuple[str, str], ...] = (),
) -> Census:
    """Run `T-13` over the modules under `root`: the plotting-position call arm and the denominator arm."""
    run = Census()
    modules = _modules(root)
    run.modules = [relative for relative, _ in modules]
    if not modules:
        run.findings.append(f"{root} holds no module, so the census measured nothing")
        return run
    calibration_module, calibration_function = calibration
    matched: set[tuple[str, int]] = set()
    matched_helpers: set[tuple[str, str]] = set()
    for relative, path in modules:
        tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
        bound = _imports(tree, _module_name(relative))
        functions = _functions(tree)
        pre = {name for name, node in functions.items() if any(_is_pre_refactor(d) for d in node.decorator_list)}
        helpers = {
            name for module, name in (*legacy_helpers, *convention_rows) if module == relative and name in functions
        }
        matched_helpers.update((relative, name) for name in helpers)
        run.exempt.extend(f"{relative}:{name}" for name in sorted(pre | helpers))
        pre |= helpers
        excepted_function = relative == calibration_module and calibration_function in functions
        if excepted_function:
            run.exempt.append(f"{relative}:{calibration_function}")
        for owner, node in _owned(tree):
            if isinstance(node, ast.Call) and _resolve(node.func, bound) == PLOTTING_POSITIONS:
                run.calls.append(Site(relative, node.lineno, owner, f"calls {PLOTTING_POSITIONS}"))
                if relative != vendored and owner not in pre:
                    run.findings.append(str(run.calls[-1]))
            if isinstance(node, ast.BinOp) and isinstance(node.op, ast.Div) and _adds_one(node.right):
                site = Site(relative, node.lineno, owner, f"divides by {ast.unparse(node.right)!r}")
                run.divisions.append(site)
                if relative == vendored or owner in pre:
                    continue
                if (relative, node.lineno) in exceptions:
                    matched.add((relative, node.lineno))
                    run.excepted.append(site)
                elif excepted_function and owner == calibration_function:
                    run.excepted.append(site)
                else:
                    run.findings.append(str(site))
    run.findings.extend(
        f"{relative}:{line}: a recorded exception matches no division, so the exception is stale"
        for relative, line in exceptions
        if (relative, line) not in matched
    )
    run.findings.extend(
        f"{relative}:{name}: a recorded legacy helper matches no function, so the exception is stale"
        for relative, name in (*legacy_helpers, *convention_rows)
        if (relative, name) not in matched_helpers
    )
    return run


def estimator_census(
    root: Path,
    *,
    vendored: str = VENDORED_MODULE,
    diagnostics: str = DIAGNOSTICS,
    legacy_helpers: tuple[tuple[str, str], ...] = (),
) -> Census:
    """Run `T-3` over the modules under `root`: the caller arm and the return-period conversion arm.

    A registered pre-refactor body and each recorded legacy helper of one are excused inside their own bodies and
    nowhere else; a recorded helper naming no function is a finding.
    """
    run = Census()
    modules = _modules(root)
    run.modules = [relative for relative, _ in modules]
    if not modules:
        run.findings.append(f"{root} holds no module, so the census measured nothing")
        return run
    matched_helpers: set[tuple[str, str]] = set()
    for relative, path in modules:
        tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
        module = f"{REGISTRY_PREFIX}.{relative[: -len('.py')].replace('/', '.')}"
        bound = _imports(tree, module)
        functions = _functions(tree)
        pre = {name for name, node in functions.items() if any(_is_pre_refactor(d) for d in node.decorator_list)}
        helpers = {name for module, name in legacy_helpers if module == relative and name in functions}
        matched_helpers.update((relative, name) for name in helpers)
        run.exempt.extend(f"{relative}:{name}" for name in sorted(pre | helpers))
        pre |= helpers
        caller = next(
            (
                (owner, node)
                for owner, node in _owned(tree)
                if isinstance(node, ast.Call) and (_resolve(node.func, bound) or "").startswith(f"{vendored}.")
            ),
            None,
        )
        if caller is not None:
            site = Site(relative, caller[1].lineno, caller[0], f"calls into {vendored}")
            run.callers.append(site)
            if not relative.startswith(f"{diagnostics}/") and caller[0] not in pre:
                run.findings.append(f"{site} and is not a module of the {diagnostics} subpackage")
        conversions = {
            id(node): Site(relative, node.lineno, owner, f"converts 1 / {ast.unparse(node.right)}")
            for owner, node in _owned(tree)
            if isinstance(node, ast.BinOp)
            and isinstance(node.op, ast.Div)
            and _is_one(node.left)
            and _is_product(node.right)
        }
        run.divisions.extend(conversions.values())
        reported: set[int] = set()
        for owner, node in _owned(tree):
            targets: list[ast.expr] = []
            value: ast.expr | None = None
            if isinstance(node, ast.Assign):
                targets, value = node.targets, node.value
            elif isinstance(node, ast.AnnAssign):
                targets, value = [node.target], node.value
            if (
                value is not None
                and id(value) in conversions
                and any(_named_for_a_return_period(target) for target in targets)
            ):
                reported.add(id(value))
            if isinstance(node, ast.Return) and node.value is not None and "return_period" in owner.rsplit(".", 1)[-1]:
                reported.update(id(descendant) for descendant in ast.walk(node.value) if id(descendant) in conversions)
        run.findings.extend(
            str(conversions[key])
            for key in sorted(reported, key=lambda key: conversions[key].line)
            if conversions[key].owner not in pre
        )
    run.findings.extend(
        f"{relative}:{name}: a recorded legacy helper matches no function, so the exception is stale"
        for relative, name in legacy_helpers
        if (relative, name) not in matched_helpers
    )
    return run


def signature_findings(functions: Mapping[str, Callable[..., object]] | None = None) -> list[str]:
    """`T-13`'s signature check: each vendored function takes `alpha` and `beta` with no default value."""
    checked: Mapping[str, Callable[..., object]] = (
        functions
        if functions is not None
        else {"calculate_positions": empirical.calculate_positions, "empirical_cdf": empirical.empirical_cdf}
    )
    findings: list[str] = []
    for name, function in checked.items():
        parameters = inspect.signature(function).parameters
        for parameter in ("alpha", "beta"):
            if parameter not in parameters:
                findings.append(f"{name} takes no {parameter}")
            elif parameters[parameter].default is not inspect.Parameter.empty:
                findings.append(f"{name} gives {parameter} the default {parameters[parameter].default!r}")
    return findings


# ---- section 1 of the tests: the engine, on source written here ---------------------------------------------------

EVERY_FORM = """\
from scipy.stats import mstats
from scipy.stats.mstats import plotting_positions as positions
import scipy.stats.mstats as statistics


def by_name(x, n):
    return x / (n + 1)


def by_length(x, values):
    return x / (len(values) + 1)


def subtracting_first(x, n, a, b):
    return x / (n - a - b + 1)


def subtracting_last(x, n, a, b):
    return x / (n + 1 - a - b)


def by_alias(values):
    return positions(values, alpha=0.0, beta=0.0)


def through_the_module(values):
    return statistics.plotting_positions(values, alpha=0.0, beta=0.0)


def through_the_package(values):
    return mstats.plotting_positions(values, alpha=0.4, beta=0.4)
"""

NO_FORM = """\
def shares(total, n):
    return total / n


def one_over_a_product(values, rate):
    return 1 / (rate * len(values))


def adding_a_name(x, n, a):
    return x / (n + a)


def over_rows(data):
    return data.sum(axis=0) / (data.shape[0] + 1)
"""

PRE_REFACTOR = """\
from multidriver_swg.pairs import pair_side


@pair_side(pair="x.y", side="pre_refactor")
def kept(n):
    return 1 / (n + 1)


@pair_side(pair="x.y", side="current")
def moved(n):
    return 1 / (n + 1)


def bare(n):
    return 1 / (n + 1)
"""

CALIBRATION_SOURCE = """\
def calibrated_p_value(replicates, count):
    return (1 + count) / (replicates + 1)


def another_measure(replicates, count):
    return (1 + count) / (replicates + 1)
"""

CONVERSION_WRITER = """\
import numpy as np

from multidriver_swg.event_frequency_assessment.empirical import empirical_cdf


def return_periods(probability, events_per_year, values):
    share = empirical_cdf(np.asarray(values, dtype=float), 0.0, 0.0, "average")
    return_period_yrs = 1 / (probability * events_per_year)
    return share, return_period_yrs
"""

INLINE_CONVERSION = """\
def calculate_return_period(probability, events_per_year):
    return 1 / (probability * events_per_year)
"""

DIAGNOSTICS_READER = """\
import numpy as np

from multidriver_swg.event_frequency_assessment.empirical import empirical_cdf


def fitted_share(values):
    return empirical_cdf(np.asarray(values, dtype=float), 0.0, 0.0, "average")
"""

REGISTERED_CONVERSION = """\
from multidriver_swg.pairs import pair_side


@pair_side(pair="x.y", side="pre_refactor")
def legacy_return_period(probability, events_per_year):
    return_period = 1 / (probability * events_per_year)
    return return_period
"""

FITTED_FORM = """\
def return_period_from_cdf(cdf):
    return 1 / (1 - cdf)
"""

LEVEL_INVERSE = """\
def inverse_level(u, scale, rate, period):
    level = u + scale * (1 - 1 / (rate * period))
    return level
"""


def _written(tmp_path: Path, modules: dict[str, str]) -> Path:
    """Write `modules` (package-relative path to source) under `tmp_path` and return the root a census reads."""
    for relative, source in modules.items():
        path = tmp_path / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(source, encoding="utf-8")
    return tmp_path


def test_every_plotting_position_and_denominator_form_is_refused(tmp_path: Path) -> None:
    """Property: each spelling of the scipy call and each adding-one denominator is a finding.

    Class: one source holding every form the arm reads. Why: the arm is a census of syntax, so every spelling the
    code may take has to reach it, and a resolver that read only the `from ... import` form would pass the tree for
    the wrong reason. Kills: an arm reading one import form, a denominator arm that reads only `name + 1`, or one
    that drops the subtractions.
    Second implementation: more spellings; the found sites are set against the findings.
    """
    run = census(_written(tmp_path, {"snippet.py": EVERY_FORM}))
    assert [site.owner for site in run.calls] == ["by_alias", "through_the_module", "through_the_package"]
    assert [site.owner for site in run.divisions] == [
        "by_name",
        "by_length",
        "subtracting_first",
        "subtracting_last",
    ]
    assert set(run.findings) == {str(site) for site in run.calls + run.divisions}
    assert run.line().startswith("modules scanned: 1;")


def test_a_source_holding_no_form_reports_nothing(tmp_path: Path) -> None:
    """Property: a module with neither arm's form reports no site, and an attribute denominator is not one.

    Class: the shapes that must stay quiet. Why: `cvm.empirical_joint_cdf` divides by `data.shape[0] + 1`, so an arm
    that read any adding-one sum as a count would red the tree on the empirical CDF the ruling leaves alone. Kills: an
    arm that treats a product, a name without 1, or an attribute as a count.
    Second implementation: more quiet shapes; the three lists are all empty.
    """
    run = census(_written(tmp_path, {"snippet.py": NO_FORM}))
    assert (run.calls, run.divisions, run.findings) == ([], [], [])


def test_the_pre_refactor_exemption_covers_the_registered_body_and_nothing_else(tmp_path: Path) -> None:
    """Property: the `side="pre_refactor"` body is excused, the `side="current"` body and the undecorated one are not.

    Class: the three fixtures the pre-refactor exemption names. Why: the exemption is the legacy code's, and a census that
    excused a current side or an undecorated function would let the refactor back in. Kills: an exemption read from
    any `pair_side` decorator, or one that spread to the functions around it.
    Second implementation: more decorated functions; the exempt set and the divisions are both asserted.
    """
    run = census(_written(tmp_path, {"snippet.py": PRE_REFACTOR}))
    assert run.exempt == ["snippet.py:kept"]
    assert [site.owner for site in run.divisions] == ["kept", "moved", "bare"]
    assert len(run.findings) == 2
    assert "kept" not in " ".join(run.findings)


def test_the_calibration_exception_covers_the_named_function_only(tmp_path: Path) -> None:
    """Property: the `(1 + count) / (B + 1)` division is excepted inside the named function and refused in another.

    Class: the two fixtures `T-13` names for the exception, both in the module that holds `gof-calibration`. Why: the
    exception covers that function's own body and nothing else, and the same division in a neighbouring function is
    exactly what a widened exception would hide. Kills: an exception keyed on the module rather than the function.
    Second implementation: a third function holding it; only these two are pinned.
    """
    run = census(_written(tmp_path, {CALIBRATION[0]: CALIBRATION_SOURCE}), calibration=CALIBRATION)
    assert [site.owner for site in run.divisions] == ["calibrated_p_value", "another_measure"]
    assert [site.owner for site in run.excepted] == ["calibrated_p_value"]
    assert len(run.findings) == 1 and "another_measure" in run.findings[0]


def test_a_recorded_exception_that_matches_no_division_is_refused(tmp_path: Path) -> None:
    """Property: a recorded exception at a line that holds no division is a finding, and one that holds a division is used.

    Class: the exception list against the code. Why: the exceptions are keyed by the line they open on, so an edit
    above them moves the divisions and the ruling's exception would otherwise excuse nothing while the census read
    green. Kills: an exception list applied without checking it matched anything.
    Second implementation: more exceptions; the matching half asserts the site is printed as excepted.
    """
    stale = census(
        _written(tmp_path / "stale", {"snippet.py": "def f(n):\n    return 1 / n\n"}), exceptions=(("snippet.py", 1),)
    )
    assert stale.findings == ["snippet.py:1: a recorded exception matches no division, so the exception is stale"]
    used = census(
        _written(tmp_path / "used", {"snippet.py": "def f(x, n):\n    return x / (n + 1)\n"}),
        exceptions=(("snippet.py", 2),),
    )
    assert used.findings == [] and [site.line for site in used.excepted] == [2]


def test_a_recorded_legacy_helper_covers_its_own_body_and_a_stale_one_is_refused(tmp_path: Path) -> None:
    """Property: a plotting-position call and a denominator inside a recorded legacy helper are excused, the same forms in its neighbour are not, and a helper naming no function is a finding.

    Class: one module holding the helper and a neighbour, then the same module with the helper recorded under a name it does not hold. Why: the helper carries no decorator, so the exemption is the record's alone, and a record keyed on the module would excuse a new call beside it while a record left behind by a rename would excuse nothing and read green. Kills: an exemption keyed on the module, one that spread to the next function, and a record that was never matched against the code.
    Second implementation: more neighbours; the helper's own two forms and the neighbour's two are all pinned.
    """
    source = (
        "from scipy.stats.mstats import plotting_positions\n\n\n"
        "def helper(x, n):\n    return plotting_positions(x, 0.44, 0.44), x / (n + 1)\n\n\n"
        "def neighbour(x, n):\n    return plotting_positions(x, 0.44, 0.44), x / (n + 1)\n"
    )
    relative = "snippet.py"
    root = _written(tmp_path, {relative: source})
    covered = census(root, legacy_helpers=((relative, "helper"),))
    assert [site.owner for site in covered.calls] == ["helper", "neighbour"]
    assert covered.exempt == [f"{relative}:helper"]
    assert len(covered.findings) == 2 and all("neighbour" in finding for finding in covered.findings)
    stale = census(root, legacy_helpers=((relative, "renamed"),))
    assert (
        f"{relative}:renamed: a recorded legacy helper matches no function, so the exception is stale" in stale.findings
    )


def test_an_empty_tree_is_refused(tmp_path: Path) -> None:
    """Property: a run over no module is a finding, on both arms, so a zero result cannot stand for an empty scan.

    Class: an empty root. Why: every count this census prints is zero on an empty scan, and the ruling makes that a
    violating fixture rather than a pass. Kills: a scan that reported nothing when it read nothing.
    Second implementation: an empty subdirectory; only the root is passed here.
    """
    for run in (census(tmp_path), estimator_census(tmp_path)):
        assert run.modules == []
        assert len(run.findings) == 1 and "holds no module" in run.findings[0]


# ---- section 2 of the tests: the estimator's two arms -------------------------------------------------------------


@pytest.mark.parametrize(
    ("relative", "source", "findings", "examined"),
    [
        ("fit/metrics.py", CONVERSION_WRITER, 2, 1),
        ("fit/inline.py", INLINE_CONVERSION, 1, 1),
        ("measures.py", DIAGNOSTICS_READER, 1, 0),
    ],
)
def test_a_violating_estimator_fixture_is_refused(
    tmp_path: Path, relative: str, source: str, findings: int, examined: int
) -> None:
    """Property: a caller outside `diagnostics` and a return-period conversion are refused, one finding each.

    Class: a return-period writer importing the primitive, one inlining the conversion, and a diagnostics-shaped
    reader standing at the package root. Why: the two arms are independent, so a writer that does both is two
    findings and a reader in the wrong place is one. Kills: an arm that read an import as a call, one that missed the
    returned division, or one that excused the caller by its own shape.
    Second implementation: more writers; the counts are asserted per arm's fixture.
    """
    run = estimator_census(_written(tmp_path, {relative: source}))
    assert len(run.findings) == findings, run.line() + "; " + "; ".join(run.findings)
    assert len(run.divisions) == examined


@pytest.mark.parametrize(
    ("relative", "source", "examined"),
    [
        ("diagnostics/measures.py", DIAGNOSTICS_READER, 0),
        ("registered.py", REGISTERED_CONVERSION, 1),
        ("annual.py", FITTED_FORM, 0),
        ("inverse.py", LEVEL_INVERSE, 1),
    ],
)
def test_a_satisfying_estimator_fixture_reports_nothing(
    tmp_path: Path, relative: str, source: str, examined: int
) -> None:
    """Property: the diagnostics reader, the registered conversion, the fitted annual form and the level inverse are quiet.

    Class: the four satisfying fixtures `T-3` names. Why: the fitted annual form's denominator is a difference and the
    level inverse's division is assigned to no `return_period` name, so an arm reading any `1 / product` would refuse
    both; the registered body is the pre-refactor exemption on this arm. Kills: an arm keyed on the division alone.
    Second implementation: more satisfying shapes; the divisions examined show each fixture was read.
    """
    run = estimator_census(_written(tmp_path, {relative: source}))
    assert run.findings == [], run.line() + "; " + "; ".join(run.findings)
    assert len(run.divisions) == examined


def test_the_signature_check_refuses_a_defaulted_convention() -> None:
    """Property: the vendored functions take `alpha` and `beta` with no default, and a defaulted one is named.

    Class: the signature arm of `T-13`. Why: a default is the survival of a plotting convention no operator chose,
    which is the one thing the vendoring exists to prevent. Kills: a signature that gave either argument a default.
    Second implementation: one defaulted function per arm; only this stub is checked.
    """

    def defaulted(data: object, alpha: float = 0.4, beta: float = 0.4) -> object:
        return data

    assert signature_findings() == []
    assert signature_findings({"defaulted": defaulted}) == [
        "defaulted gives alpha the default 0.4",
        "defaulted gives beta the default 0.4",
    ]


# ---- section 3 of the tests: the real tree ------------------------------------------------------------------------


def test_the_tree_holds_no_plotting_position_call_and_no_denominator_outside_the_exceptions() -> None:
    """Property: `T-13` over the whole package reports nothing and excepts the p-value divisions `P_VALUE_DIVISIONS` states.

    Class: the real package. Why: the census is what keeps a second plotting convention out of the system, so a run
    over the tree has to find the one call the vendored module makes and no other, or the arm is vacuous.
    Kills: a new adding-one denominator, a call of scipy's plotting-position function outside the vendored module, a
    resolver that stops reading an import, and a recorded exception left behind by a shift.
    Second implementation: the exceptions are the ones `P_VALUE_DIVISIONS` states, so a repaired tree states them once.
    """
    run = census(
        PACKAGE,
        exceptions=P_VALUE_DIVISIONS,
        legacy_helpers=(*LEGACY_HELPERS, *MULTIVARIATE_PRE_REFACTOR_HELPERS),
        convention_rows=CONVENTION_ROWS,
    )
    assert run.findings == [], run.line() + "; " + "; ".join(run.findings)
    assert [(site.module, site.owner) for site in run.calls] == [
        (VENDORED_RELATIVE, "calculate_positions"),
        *CONVENTION_ROWS,
        *LEGACY_HELPERS,
    ]
    assert sorted({(site.module, site.line) for site in run.excepted}) == sorted(P_VALUE_DIVISIONS)
    assert sorted({(site.module, site.owner) for site in run.excepted}) == [
        ("dependence_modelling/cvm.py", "cvm_test"),
        ("dependence_modelling/cvm.py", "margin_screen"),
        ("generator_validation/routes.py", "monte_carlo_p_value"),
        ("generator_validation/routes.py", "percentile_only"),
    ]
    assert "dependence_modelling/legacy_fit_tests.py:empirical_multivariate_cdf" in run.exempt
    assert "event_frequency_assessment/pre_refactor_multivariate.py:empirical_multivariate_return_periods" in run.exempt
    assert signature_findings() == []
    assert run.modules


def test_the_registry_modules_hold_no_caller_outside_diagnostics_and_no_conversion() -> None:
    """Property: `T-3` over the modules this registry adds reports nothing, and `cvm.py` is outside its population.

    Class: the real registry package. Why: `dependence_modelling/cvm.py` reads the primitive and lies outside the
    population, so an arm scanning the whole package would refuse it; and a conversion of an empirical assignment into
    a published return period is what the arm exists to refuse. Kills: a population widened to the package root, a
    caller arm that reads a re-export as a call, and a conversion added to a module of this package.
    Second implementation: more modules as the plans land; the population is asserted by `cvm.py`'s absence.
    """
    run = estimator_census(REGISTRY, legacy_helpers=PRE_REFACTOR_HELPERS)
    assert run.findings == [], run.line() + "; " + "; ".join(run.findings)
    assert run.modules and "dependence_modelling/cvm.py" not in run.modules
    assert run.callers
    assert all(
        site.module.startswith(f"{DIAGNOSTICS}/") or (site.module, site.owner) in PRE_REFACTOR_HELPERS
        for site in run.callers
    )
    assert any(site.module.startswith(f"{DIAGNOSTICS}/") for site in run.callers)
    assert "pre_refactor.py:calculate_return_period" in run.exempt
    assert "pre_refactor.py:compute_return_periods" in run.exempt
    # A division of 1 by a product is recorded whether or not it converts anything. The three outside the
    # pre-refactor side are none of them a conversion the arm refuses, and the set is pinned exactly so a fourth
    # one fails this test: the Cramer-von Mises constant 1/(12 n) is a statistic's own constant, and the two
    # fit-library inverses turn a return period into the exceedance share the fit's own law states (its `p0` and
    # `rate`, never an empirical assignment), which is the forward/inverse pair the arm sends every caller to.
    # The fourth is the legacy conversion inside the pre-refactor helper the univariate empirical assignment
    # reaches, recorded and exempt.
    assert [(site.module, site.owner) for site in run.divisions] == [
        ("diagnostics/measures.py", "_cramer_von_mises"),
        ("fit.py", "AnnualMaximaFit.annual_level"),
        ("fit.py", "PeaksOverThresholdFit.average_recurrence_level"),
        ("pre_refactor.py", "calculate_return_period"),
    ]
