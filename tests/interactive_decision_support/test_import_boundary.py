"""AST scan of the interactive-decision-support package: what it imports, and what it may call to sample, fit or draw.

The package may import its own modules and `multidriver_swg.workflow` (the rule-body interface and context it
registers against); it may import no other `multidriver_swg` system. A view shows what the producing systems published,
so it samples nothing and fits nothing, and its adapters draw nothing. Five rules hold that, each one function over the
parsed source of every module of the package:

(a) `scipy.stats` is imported only by `statistic_evidence.py` and `distributions.py`;
(b) no attribute named `random`, `rvs`, `fit`, `default_rng`, `Generator`, `RandomState` or `SeedSequence` is
    reached, called or not, no such name is imported (before aliasing), and `numpy.random` is not imported;
(c) in `distributions.py`, a method called on a `scipy.stats` object is one of `pdf`, `logpdf`, `cdf`, `sf`, `ppf`,
    `isf`. A `scipy.stats` object there is a name reached from `stats`, the name `frozen`, a value `_frozen` returns, or
    the `distribution` of a family row, and a name assigned from one;
(d) `from scipy.stats import ...` and `from scipy.stats.<sub> import ...` are refused everywhere except the four names
    `statistic_evidence.py` imports today, pinned as an exact set;
(e) no module under `adapters/` imports matplotlib or the figures package (`figures` or a submodule of it), because an
    adapter names its figures through `figure_names` and the engine calls the row's renderer.

Each rule is checked against parsed source strings (the forms it refuses and the form it accepts) and then over the
package. Not detected, and left to review: a generator object handed in from outside the package, and an attribute
reached by `getattr` with a computed string.
"""

from __future__ import annotations

import ast
from collections.abc import Callable
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[2]
PACKAGE = REPO_ROOT / "src" / "multidriver_swg" / "interactive_decision_support"
ALLOWED_PROJECT_PACKAGES = frozenset({"interactive_decision_support", "workflow"})
# The two modules that write to and read from the other systems' published surfaces (the staged table updates and their
# loaders, the event-set and identifier readers) may import those systems; no page module may.
APPLY_MODULE_PACKAGES = frozenset({"run_configuration", "combined_event_identification", "event_frequency_assessment"})
APPLY_MODULES = frozenset({"apply.py", "candidates.py"})
# The statistic evidence ranks and correlates the published event statistics with scipy's own routines; the
# distributions module evaluates a published distribution. Neither fits or samples.
SCIPY_STATS_MODULES = frozenset({"statistic_evidence.py", "distributions.py"})
STATISTIC_EVIDENCE_IMPORTS = frozenset(
    {
        ("scipy.stats", "kendalltau"),
        ("scipy.stats", "rankdata"),
        ("scipy.stats", "spearmanr"),
        ("scipy.stats.mstats", "plotting_positions"),
    }
)
SAMPLING_NAMES = frozenset({"random", "rvs", "fit", "default_rng", "Generator", "RandomState", "SeedSequence"})
EVALUATION_METHODS = frozenset({"pdf", "logpdf", "cdf", "sf", "ppf", "isf"})
SCIPY_ROOT_NAMES = frozenset({"stats", "frozen", "_frozen"})
FIGURES_MODULE = "multidriver_swg.interactive_decision_support.figures"

Rule = Callable[[str, ast.Module], list[str]]


def _is_stats_module(name: str) -> bool:
    return name == "scipy.stats" or name.startswith("scipy.stats.")


def rule_a_scipy_stats_importers(module: str, tree: ast.Module) -> list[str]:
    """`scipy.stats` is imported only by the modules in `SCIPY_STATS_MODULES`."""
    if Path(module).name in SCIPY_STATS_MODULES:
        return []
    found: list[str] = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            found += [f"{module} imports {alias.name}" for alias in node.names if _is_stats_module(alias.name)]
        elif isinstance(node, ast.ImportFrom) and node.level == 0 and node.module is not None:
            if _is_stats_module(node.module):
                found.append(f"{module} imports from {node.module}")
            elif node.module == "scipy":
                found += [f"{module} imports scipy.stats" for alias in node.names if alias.name == "stats"]
    return found


def rule_b_sampling_and_fitting_names(module: str, tree: ast.Module) -> list[str]:
    """No sampling or fitting attribute is reached, no such name imported, and `numpy.random` is not imported."""
    found: list[str] = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Attribute) and node.attr in SAMPLING_NAMES:
            found.append(f"{module}:{node.lineno} reaches the attribute {node.attr}")
        elif isinstance(node, ast.Import):
            found += [
                f"{module}:{node.lineno} imports {alias.name}"
                for alias in node.names
                if alias.name == "numpy.random" or alias.name.startswith("numpy.random.")
            ]
        elif isinstance(node, ast.ImportFrom) and node.level == 0:
            origin = node.module or ""
            if origin == "numpy.random" or origin.startswith("numpy.random."):
                found.append(f"{module}:{node.lineno} imports from {origin}")
            found += [
                f"{module}:{node.lineno} imports the name {alias.name} from {origin}"
                for alias in node.names
                if alias.name in SAMPLING_NAMES
            ]
    return found


def _scipy_rooted(node: ast.AST, rooted: set[str]) -> bool:
    for part in ast.walk(node):
        if isinstance(part, ast.Name) and (part.id in SCIPY_ROOT_NAMES or part.id in rooted):
            return True
        if isinstance(part, ast.Attribute) and part.attr == "distribution":
            return True
    return False


def rule_c_evaluation_methods_only(module: str, tree: ast.Module) -> list[str]:
    """In `distributions.py`, only the evaluation methods are called on a `scipy.stats` object."""
    if Path(module).name != "distributions.py":
        return []
    rooted: set[str] = set()
    assignments = sorted(
        (n for n in ast.walk(tree) if isinstance(n, ast.Assign)), key=lambda n: (n.lineno, n.col_offset)
    )
    for node in assignments:
        if _scipy_rooted(node.value, rooted):
            rooted |= {target.id for target in node.targets if isinstance(target, ast.Name)}
    found: list[str] = []
    for node in ast.walk(tree):
        if not (isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute)):
            continue
        receiver = node.func.value
        if isinstance(receiver, ast.Name) and receiver.id == "stats":
            continue  # `stats.norm(...)` builds a distribution; it is the methods called on the result that are checked
        if node.func.attr not in EVALUATION_METHODS and _scipy_rooted(receiver, rooted):
            found.append(f"{module}:{node.lineno} calls {node.func.attr} on a scipy.stats object")
    return found


def rule_d_scipy_stats_names(module: str, tree: ast.Module) -> list[str]:
    """`from scipy.stats[.sub] import ...` is refused, but for the pinned names of `statistic_evidence.py`."""
    allowed = STATISTIC_EVIDENCE_IMPORTS if Path(module).name == "statistic_evidence.py" else frozenset()
    found: list[str] = []
    for node in ast.walk(tree):
        if isinstance(node, ast.ImportFrom) and node.level == 0 and node.module and _is_stats_module(node.module):
            found += [
                f"{module}:{node.lineno} imports {alias.name} from {node.module}"
                for alias in node.names
                if (node.module, alias.name) not in allowed
            ]
    return found


def _imported_names(node: ast.Import | ast.ImportFrom) -> list[str]:
    """Every module name an import statement can bring in: the module itself and each imported name under it."""
    if isinstance(node, ast.Import):
        return [alias.name for alias in node.names]
    origin = "." * node.level + (node.module or "")
    joiner = "" if origin.endswith(".") else "."
    return [origin, *(f"{origin}{joiner}{alias.name}" for alias in node.names)]


def rule_e_adapters_draw_nothing(module: str, tree: ast.Module) -> list[str]:
    """No module under `adapters/` imports matplotlib or the figures package."""
    if "adapters" not in Path(module).parts[:-1]:
        return []
    found: list[str] = []
    for node in ast.walk(tree):
        if not isinstance(node, ast.Import | ast.ImportFrom):
            continue
        for name in _imported_names(node):
            bare = name.lstrip(".")
            in_package = bare == FIGURES_MODULE or bare.startswith(FIGURES_MODULE + ".")
            relative = name.startswith(".") and (bare == "figures" or bare.startswith("figures."))
            if bare.split(".")[0] == "matplotlib" or in_package or relative:
                found.append(f"{module}:{node.lineno} imports {name}")
    return found


RULES: dict[str, Rule] = {
    "a": rule_a_scipy_stats_importers,
    "b": rule_b_sampling_and_fitting_names,
    "c": rule_c_evaluation_methods_only,
    "d": rule_d_scipy_stats_names,
    "e": rule_e_adapters_draw_nothing,
}

# Each refused form: (the rule that refuses it, the module it is written in, its source).
REFUSED_FORMS = {
    "a generator built and drawn from": (
        "b",
        "views.py",
        "import numpy as np\nnp.random.default_rng(0).normal(size=3)\n",
    ),
    "a distribution's sampler reached through a name": ("b", "distributions.py", "d = stats.norm\ns = d.rvs\n"),
    "a generator held in a name": ("b", "views.py", "rng = np.random.default_rng()\nrng.normal()\n"),
    "the scipy.stats fit function": ("d", "figures/marginal.py", "from scipy.stats import fit\nfit(norm, data)\n"),
    "the scipy.stats fit function, aliased": (
        "d",
        "figures/marginal.py",
        "from scipy.stats import fit as f\nf(norm, data)\n",
    ),
    "a method outside the evaluation methods": (
        "c",
        "distributions.py",
        "from scipy import stats\nd = stats.norm(0, 1)\nd.entropy()\n",
    ),
}
ACCEPTED_FORM = "from scipy import stats\n\n\ndef evaluate(loc, scale, x):\n    return stats.norm(loc, scale).cdf(x)\n"
ADAPTER_IMPORTING_A_FIGURE = (
    "from multidriver_swg.interactive_decision_support.figures.marginal import marginal\n\n"
    "def figures(records):\n    return marginal(records)\n"
)


def _package_files() -> list[Path]:
    files = sorted(PACKAGE.rglob("*.py"))
    assert files, f"no Python module found under {PACKAGE}"
    return files


def _relative(path: Path) -> str:
    return path.relative_to(PACKAGE).as_posix()


def _scan(rule: Rule) -> list[str]:
    found: list[str] = []
    for path in _package_files():
        found += rule(_relative(path), ast.parse(path.read_text(encoding="utf-8"), filename=str(path)))
    return found


def _violations(rule_name: str, module: str, source: str) -> list[str]:
    return RULES[rule_name](module, ast.parse(source))


def test_each_refused_form_is_refused_by_the_rule_named_for_it() -> None:
    for form, (rule_name, module, source) in REFUSED_FORMS.items():
        assert _violations(rule_name, module, source), f"rule ({rule_name}) accepted {form}"


def test_the_adapter_that_imports_a_figure_module_is_refused_by_rule_e() -> None:
    assert _violations("e", "adapters/marginal.py", ADAPTER_IMPORTING_A_FIGURE)
    assert _violations("e", "adapters/marginal.py", "import matplotlib.pyplot as plt\n")
    assert _violations(
        "e", "adapters/marginal.py", "from multidriver_swg.interactive_decision_support import figures\n"
    )
    assert _violations("e", "adapters/marginal.py", "from ..figures import statistic_pair\n")
    assert _violations("e", "views.py", ADAPTER_IMPORTING_A_FIGURE) == [], "rule (e) governs adapters only"


def test_an_adapter_may_import_the_figure_names() -> None:
    source = "from multidriver_swg.interactive_decision_support.figure_names import figure_name\n"
    assert _violations("e", "adapters/statistics.py", source) == []


def test_evaluating_a_distribution_through_scipy_stats_is_accepted_by_every_rule() -> None:
    for rule_name in RULES:
        assert _violations(rule_name, "distributions.py", ACCEPTED_FORM) == [], rule_name


def test_a_module_that_is_not_listed_may_not_import_scipy_stats() -> None:
    assert _violations("a", "views.py", "from scipy import stats\n")
    assert _violations("a", "views.py", "import scipy.stats\n")
    assert _violations("a", "distributions.py", "from scipy import stats\n") == []


def test_rule_d_pins_the_names_statistic_evidence_imports_as_an_exact_set() -> None:
    path = PACKAGE / "statistic_evidence.py"
    tree = ast.parse(path.read_text(encoding="utf-8"))
    imported = {
        (node.module, alias.name)
        for node in ast.walk(tree)
        if isinstance(node, ast.ImportFrom) and node.module is not None and _is_stats_module(node.module)
        for alias in node.names
    }
    assert imported == STATISTIC_EVIDENCE_IMPORTS
    assert _violations("d", "statistic_evidence.py", "from scipy.stats import norm\n")


def test_no_module_samples_or_fits_by_name() -> None:
    assert _scan(rule_b_sampling_and_fitting_names) == []


def test_no_module_but_the_two_imports_scipy_stats() -> None:
    assert _scan(rule_a_scipy_stats_importers) == []


def test_distributions_calls_only_evaluation_methods_on_scipy_objects() -> None:
    assert _scan(rule_c_evaluation_methods_only) == []


def test_no_module_imports_a_scipy_stats_name_but_the_pinned_four() -> None:
    assert _scan(rule_d_scipy_stats_names) == []


def test_no_adapter_imports_a_drawing_module() -> None:
    assert _scan(rule_e_adapters_draw_nothing) == []


def test_no_module_imports_another_project_system() -> None:
    violations: list[str] = []
    for path in _package_files():
        tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
        for node in ast.walk(tree):
            names = (
                [alias.name for alias in node.names]
                if isinstance(node, ast.Import)
                else [node.module or ""]
                if isinstance(node, ast.ImportFrom) and node.level == 0
                else []
            )
            for name in names:
                if name == "multidriver_swg" or name.startswith("multidriver_swg."):
                    parts = name.split(".")
                    system = parts[1] if len(parts) > 1 else ""
                    allowed = ALLOWED_PROJECT_PACKAGES | (
                        APPLY_MODULE_PACKAGES if path.name in APPLY_MODULES else frozenset()
                    )
                    if system not in allowed:
                        violations.append(
                            f"{_relative(path)} imports {name}, outside "
                            "interactive_decision_support and multidriver_swg.workflow"
                        )
    assert violations == [], violations


def test_the_scan_reaches_the_engine_the_adapters_and_the_figures() -> None:
    names = {_relative(path) for path in _package_files()}
    assert {
        "__init__.py",
        "judgements.py",
        "views.py",
        "distributions.py",
        "figure_names.py",
        "adapters/statistics.py",
        "figures/_svg.py",
        "figures/statistic_pair.py",
    } <= names, sorted(names)
