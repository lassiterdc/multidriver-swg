"""AST scan of the interactive-decision-support package's imports.

The package may import its own modules and `multidriver_swg.workflow` (the rule-body interface and context it
registers against); it may import no other `multidriver_swg` system, no `numpy.random` sampling surface and no
`scipy.stats` fitting surface. Fitting and sampling belong to the producing systems, whose published records this
package reads.
"""

from __future__ import annotations

import ast
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[2]
PACKAGE = REPO_ROOT / "src" / "multidriver_swg" / "interactive_decision_support"
ALLOWED_PROJECT_PACKAGES = frozenset({"interactive_decision_support", "workflow"})
# The two modules that write to and read from the other systems' published surfaces (the staged table updates and their
# loaders, the event-set and identifier readers) may import those systems; no page module may.
APPLY_MODULE_PACKAGES = frozenset({"run_configuration", "combined_event_identification", "event_frequency_assessment"})
APPLY_MODULES = frozenset({"apply.py", "candidates.py"})
# The statistic evidence ranks and correlates the published event statistics with scipy's own routines; it fits and samples nothing.
SCIPY_STATS_MODULES = frozenset({"statistic_evidence.py"})
FORBIDDEN_MODULE_PREFIXES = (
    "numpy.random",
    "scipy.stats",
)


def _package_files() -> list[Path]:
    files = sorted(PACKAGE.rglob("*.py"))
    assert files, f"no Python module found under {PACKAGE}"
    return files


def _imports(path: Path) -> list[tuple[str, str]]:
    """Every absolute import of `path` as `(module, imported_name)`, plus relative imports as `(module, name)`."""
    tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
    imports: list[tuple[str, str]] = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                imports.append((alias.name, alias.name))
        elif isinstance(node, ast.ImportFrom):
            module = "." * node.level + (node.module or "")
            for alias in node.names:
                imports.append((module, alias.name))
    return imports


def test_no_module_imports_another_project_system_or_a_fitting_or_sampling_surface() -> None:
    violations: list[str] = []
    for path in _package_files():
        for module, imported in _imports(path):
            if module.startswith("."):
                continue
            for prefix in FORBIDDEN_MODULE_PREFIXES:
                if prefix == "scipy.stats" and path.name in SCIPY_STATS_MODULES:
                    continue
                if module == prefix or module.startswith(prefix + "."):
                    violations.append(f"{path.relative_to(REPO_ROOT)} imports {module}")
            if module == "numpy" and imported == "random":
                violations.append(f"{path.relative_to(REPO_ROOT)} imports numpy.random")
            if module == "scipy" and imported == "stats" and path.name not in SCIPY_STATS_MODULES:
                violations.append(f"{path.relative_to(REPO_ROOT)} imports scipy.stats")
            if module == "multidriver_swg" or module.startswith("multidriver_swg."):
                parts = module.split(".")
                system = parts[1] if len(parts) > 1 else ""
                allowed = ALLOWED_PROJECT_PACKAGES | (
                    APPLY_MODULE_PACKAGES if path.name in APPLY_MODULES else frozenset()
                )
                if system not in allowed:
                    violations.append(
                        f"{path.relative_to(REPO_ROOT)} imports {module}, outside "
                        "interactive_decision_support and multidriver_swg.workflow"
                    )
    assert violations == [], violations


def test_the_packages_three_engine_modules_are_in_the_scan() -> None:
    names = {path.name for path in _package_files()}
    assert {"__init__.py", "judgements.py", "views.py"} <= names, sorted(names)
