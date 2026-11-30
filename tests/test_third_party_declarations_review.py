"""Check the third-party declaration test against packages written as literal text, and the shipped declaration against the package's own source.

The checks here are written against implementations the author's own checks could pass while being wrong: a scan
that handles only the import forms the one real package uses, a scan that cannot tell a declared name nothing
imports from a missing one, a draw detector that reads only a bare call, and a shipped declaration compared only
with itself. Every fixture package is literal source text, so no helper shared with the code under check can hide a
defect, and the shipped package is read here with a line pattern rather than a syntax tree.
"""

from __future__ import annotations

import re
import sys
from pathlib import Path

import multidriver_swg.observed_record_assembly as assembly
from multidriver_swg.run_configuration import resolve_package_versions
from tests.test_third_party_declarations import (
    PACKAGE_ROOT,
    DeclarationError,
    _declared,
    declaration_faults,
    graph_packages,
)

_SEED_IMPORT = "from multidriver_swg.run_configuration.seed_propagation import seeded_generator\n"


def _package(tmp_path: Path, name: str, declaration: str | None, **modules: str) -> Path:
    """Write a package `name` whose `__init__.py` holds `declaration` (or nothing) and whose modules hold `modules`."""
    package = tmp_path / name
    package.mkdir(parents=True)
    (package / "__init__.py").write_text("" if declaration is None else declaration + "\n", encoding="utf-8")
    for module, text in modules.items():
        target = package / (module.replace("__", "/") + ".py")
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(text, encoding="utf-8")
    return package


def _line_imports(package: Path) -> set[str]:
    """Top-level names the package's import lines carry, read with a line pattern and not a syntax tree."""
    names: set[str] = set()
    for path in package.rglob("*.py"):
        for line in path.read_text(encoding="utf-8").splitlines():
            match = re.match(r"\s*(?:from\s+([A-Za-z_][\w]*)[\w.]*\s+import|import\s+([A-Za-z_][\w]*))", line)
            if match:
                names.add(match.group(1) or match.group(2))
    return names


def test_the_shipped_declaration_is_the_set_its_own_import_lines_name() -> None:
    """The declaration the package ships equals the third-party names its import lines carry, and no `numpy`.

    Read with a line pattern, so a defect in the syntax-tree scan of the declaration test cannot be shared here.

    Killed by: a declaration that omits `matplotlib` or `pandas`, one that adds a name no module imports, and one
    that adds `numpy` for a package no module of which calls the drawing function.
    """
    package = PACKAGE_ROOT / "observed_record_assembly"
    third_party = _line_imports(package) - set(sys.stdlib_module_names) - {"__future__", "multidriver_swg"}
    assert third_party == {"matplotlib", "pandas"}, sorted(third_party)
    assert set(assembly.THIRD_PARTY_PACKAGES) == third_party
    assert len(assembly.THIRD_PARTY_PACKAGES) == len(set(assembly.THIRD_PARTY_PACKAGES))
    assert not re.search(r"seeded_generator\s*\(", "\n".join(p.read_text() for p in package.rglob("*.py")))


def test_the_declaration_is_a_public_name_and_resolves_to_installed_versions() -> None:
    """The constant is listed in `__all__`, is a tuple of strings, and resolves to one version per name, sorted."""
    assert "THIRD_PARTY_PACKAGES" in assembly.__all__
    assert isinstance(assembly.THIRD_PARTY_PACKAGES, tuple)
    assert all(isinstance(name, str) for name in assembly.THIRD_PARTY_PACKAGES)
    resolved = resolve_package_versions(assembly.THIRD_PARTY_PACKAGES)
    assert [name for name, _ in resolved] == sorted(assembly.THIRD_PARTY_PACKAGES)
    assert all(version for _, version in resolved)
    assert _declared(PACKAGE_ROOT / "observed_record_assembly") == assembly.THIRD_PARTY_PACKAGES


def test_a_declared_name_no_module_imports_is_refused_naming_it(tmp_path: Path) -> None:
    """`numpy` declared beside `pandas` by a package that imports only `pandas` and draws nothing is refused.

    Killed by: a scan that checks only that every import is declared and never that every declaration is imported.
    """
    body = "import pandas\n\nFRAME = pandas.DataFrame()\n"
    exact = _package(tmp_path, "exact", 'THIRD_PARTY_PACKAGES = ("pandas",)', frames=body)
    padded = _package(tmp_path, "padded", 'THIRD_PARTY_PACKAGES = ("pandas", "numpy")', frames=body)

    assert declaration_faults(exact) == []
    faults = declaration_faults(padded)
    assert any("numpy" in fault for fault in faults), faults


def test_a_declared_name_that_is_not_installed_is_refused_naming_it(tmp_path: Path) -> None:
    """A name no environment provides is refused with that name in the line, whatever the imports say."""
    package = _package(
        tmp_path,
        "ghost",
        'THIRD_PARTY_PACKAGES = ("pandas", "no-such-distribution-installed")',
        frames="import pandas\n",
    )
    faults = declaration_faults(package)
    assert any("no-such-distribution-installed" in fault for fault in faults), faults


def test_a_package_with_no_declaration_or_a_computed_one_is_refused(tmp_path: Path) -> None:
    """An absent constant and one bound to a call are each refused naming the constant, never read as clean."""
    absent = _package(tmp_path, "absent", None, frames="import pandas\n")
    computed = _package(tmp_path, "computed", 'THIRD_PARTY_PACKAGES = tuple(["pandas"])', frames="import pandas\n")
    for package in (absent, computed):
        faults = declaration_faults(package)
        assert faults, package.name
        assert all("THIRD_PARTY_PACKAGES" in fault for fault in faults), faults
    try:
        _declared(absent)
    except DeclarationError:
        pass
    else:  # pragma: no cover - the arm reddens here
        raise AssertionError("an absent declaration was read as an empty one")


def test_every_import_form_is_counted_and_every_non_third_party_form_is_not(tmp_path: Path) -> None:
    """Plain, aliased, dotted, from-, function-level and subpackage imports of `pandas` each demand a declaration.

    Standard-library, `__future__`, first-party and relative imports demand none, so the same package with
    `pandas` declared is clean.

    Killed by: a scan that reads only top-level `import x` lines, one that skips imports inside a function or a
    subpackage, and one that reports a standard-library, first-party or relative import as undeclared.
    """
    modules = {
        "plain": "import pandas\n",
        "aliased": "import pandas as pd\n",
        "dotted": "import pandas.api.types\n",
        "fromform": "from pandas import DataFrame\n",
        "nested": "def f():\n    import pandas\n    return pandas\n",
        "sub__deep": "from pandas.api import types\n",
        "quiet": (
            "from __future__ import annotations\n"
            "import os\n"
            "import collections.abc\n"
            "from pathlib import Path\n"
            "import multidriver_swg.pairs\n"
            "from multidriver_swg import dispatch\n"
            "from . import plain\n"
            "from .aliased import x\n"
        ),
    }
    for name, text in modules.items():
        if name == "quiet":
            continue
        alone = _package(tmp_path, f"alone_{name}", "THIRD_PARTY_PACKAGES = ()", **{name: text})
        assert any("pandas" in fault for fault in declaration_faults(alone)), name
    quiet = _package(tmp_path, "quiet_only", "THIRD_PARTY_PACKAGES = ()", quiet=modules["quiet"])
    assert declaration_faults(quiet) == []
    full = _package(tmp_path, "full", "THIRD_PARTY_PACKAGES = ['pandas']", **modules)
    assert declaration_faults(full) == []


def test_a_draw_through_a_module_attribute_is_refused_without_numpy(tmp_path: Path) -> None:
    """`seed_propagation.seeded_generator(...)` is a call of the drawing function, so `numpy` must be declared."""
    text = (
        "from multidriver_swg.run_configuration import seed_propagation\n"
        "\n"
        "def draw(seed):\n"
        '    return seed_propagation.seeded_generator(seed, "r", {})\n'
    )
    silent = _package(tmp_path, "attr_silent", "THIRD_PARTY_PACKAGES = ()", draw=text)
    declaring = _package(tmp_path, "attr_declaring", 'THIRD_PARTY_PACKAGES = ("numpy",)', draw=text)
    assert any("numpy" in fault for fault in declaration_faults(silent))
    assert declaration_faults(declaring) == []


def test_importing_the_drawing_function_without_calling_it_demands_no_numpy(tmp_path: Path) -> None:
    """A package that names the function in an import and a string, and never calls it, declares nothing."""
    text = _SEED_IMPORT + '\nNAME = "seeded_generator"\n'
    package = _package(tmp_path, "names_only", "THIRD_PARTY_PACKAGES = ()", draw=text)
    assert declaration_faults(package) == []


def test_a_drawing_package_declaring_numpy_with_its_other_imports_is_clean(tmp_path: Path) -> None:
    """Draw plus `pandas` declared as both is clean; declaring only `pandas` is refused naming `numpy` alone."""
    text = _SEED_IMPORT + "import pandas\n\ndef draw(seed):\n    return pandas, seeded_generator(seed, 'r', {})\n"
    both = _package(tmp_path, "both", 'THIRD_PARTY_PACKAGES = ("numpy", "pandas")', draw=text)
    only = _package(tmp_path, "only", 'THIRD_PARTY_PACKAGES = ("pandas",)', draw=text)
    assert declaration_faults(both) == []
    faults = declaration_faults(only)
    assert faults and any("numpy" in fault for fault in faults)
    assert not any("pandas" in fault and "does not declare" in fault for fault in faults)


def test_a_draw_through_an_aliased_import_is_refused_without_numpy(tmp_path: Path) -> None:
    """`from ... import seeded_generator as make` then `make(...)` draws through numpy, so it demands `numpy`.

    Killed by: a draw detector that matches the call's spelling and not the function the name is bound to.
    """
    text = (
        "from multidriver_swg.run_configuration.seed_propagation import seeded_generator as make\n"
        "\n"
        "def draw(seed):\n"
        '    return make(seed, "r", {})\n'
    )
    silent = _package(tmp_path, "alias_silent", "THIRD_PARTY_PACKAGES = ()", draw=text)
    assert any("numpy" in fault for fault in declaration_faults(silent))


def test_the_population_is_the_graph_systems_that_hold_a_package(tmp_path: Path) -> None:
    """A root holding one graph system's package, a stray package and a hyphen-named directory yields only the first."""
    (tmp_path / "observed_record_assembly").mkdir()
    (tmp_path / "observed_record_assembly" / "__init__.py").write_text("", encoding="utf-8")
    (tmp_path / "stray_package").mkdir()
    (tmp_path / "stray_package" / "__init__.py").write_text("", encoding="utf-8")
    (tmp_path / "observed-record-assembly").mkdir()
    (tmp_path / "observed-record-assembly" / "__init__.py").write_text("", encoding="utf-8")
    assert graph_packages(tmp_path) == (tmp_path / "observed_record_assembly",)
    assert tmp_path / "observed_record_assembly" in graph_packages(tmp_path)
    assert graph_packages(tmp_path / "missing") == ()
