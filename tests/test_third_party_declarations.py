"""Hold each system's third-party distribution declaration true against the imports of its own package.

A rule's persisted identity carries the installed versions of the distributions its system declares, and that
field is worth reading only when the declaration is the set of libraries the package actually imports. Two ways
it can disagree, and both are refused here: a declaration that omits a distribution a module imports, so the
recorded versions describe another environment than the one that produced the output; and a declaration naming
a distribution no module imports, so a version is recorded for a library that produced nothing.

A DRAWING RULE DECLARES `numpy` WITHOUT IMPORTING IT. `seeded_generator` builds a drawing rule's generator from
`numpy`, and a package reaches that call through a toolkit module it imports by name, so the package's own
import statements name `multidriver_swg` and never `numpy`. A scan of import statements alone therefore
under-counts the distributions of exactly the packages whose reproducibility turns on the one it misses, so a
module that CALLS the drawing function is expected to declare `numpy` beside its imports, and a package that
calls it and does not declare `numpy` is refused.

A CALL IS MATCHED BY THE FUNCTION AND NOT BY ITS SPELLING. A module may import `seeded_generator` under another name
and draw through that name, which is the same call and the same dependency; so the scan resolves each module's own
`ImportFrom` aliases of the function first and matches a call of any bound name, beside the attribute spelling a
module-alias import produces. A function that merely shares the name, imported from somewhere else, is not this call
and demands nothing.

A system's package is its graph name with the hyphens turned into underscores, and the population is the run's
rule table: every system owning at least one rule, and of those the ones a package directory exists for. Only
the systems that hold a package can declare anything, so the scan visits each of those and no other directory.

THE STANDARD EVERY CHECK HERE CARRIES, stated once because the statements are the same for all of them and a
per-check repetition would be the restating comment the commenting standard refuses:

- **Class — NEW CAPABILITY.** Neither the declaration nor this check exists on the pre-change tree, so a
  pre-fix run is a collection error rather than a regression, and each check instead names the plausible wrong
  implementation it is red under.
- **Reachability.** Each check's input is a package this scan reads: the checkout's own package, a copy of it
  with one declaration narrowed, or a fixture package written for the arm. No check asserts on a branch no
  package can enter.
- **Both-states anchor.** Every assertion turns on the set of distribution names the contract fixes — a name a
  declaration omits, a name declared and not imported, `numpy` for a drawing package — never on wording, so a
  second implementation that sorts or formats its refusals differently still satisfies every check.
- **Invocation isolation.** A red here cannot be reproduced under a second tree, so the discrimination arm
  applies: each check's `Killed by:` names a change to what the code DOES on that check's own input.

The scan reads files rather than importing them, so neither the copy nor the fixture has to be importable from
this interpreter for it to be judged, and a package that will not parse raises rather than reading as clean.
"""

from __future__ import annotations

import ast
import importlib.metadata
import shutil
import sys
from pathlib import Path

from multidriver_swg.run_configuration import ProvenanceError, resolve_package_versions
from multidriver_swg.workflow.graph import GRAPH

# The module constant a package declares its distributions in, and the function whose call makes `numpy` a
# distribution of the calling package. Both are read as text, because the package a check scans may be a copy or
# a fixture that this interpreter never imports.
DECLARATION = "THIRD_PARTY_PACKAGES"
# Both job-generator entry points require the caller to declare numpy.
DRAWING_CALLS = ("seeded_generator", "seed_keyring")

# The top-level name this package's absolute imports of the toolkit carry: a first-party import, not a
# distribution.
FIRST_PARTY = "multidriver_swg"

# The module that defines the drawing function, and the two path tails an import of it ends in: the
# `run_configuration` package that re-exports it and that module itself. An import whose module path ENDS in one of
# the tails binds this function, which reads an absolute import and a relative one from anywhere in this package tree
# with one rule; a same-named function imported from anywhere else keeps its own spelling and demands no `numpy`.
DRAWING_SOURCE = f"{FIRST_PARTY}.run_configuration.seed_propagation"
DRAWING_SOURCE_TAILS = ("run_configuration", DRAWING_SOURCE)

# This checkout's package directory, which holds every system's package at its underscore name.
PACKAGE_ROOT = Path(__file__).resolve().parents[1] / "src" / "multidriver_swg"

# `__future__` is a standard-library module that no installed distribution provides, so it is filtered with the
# standard library rather than reported as an import nothing declares.
STANDARD = set(sys.stdlib_module_names) | {"__future__"}

# Top-level module name -> the distributions whose installed files provide it. Read once, because the mapping is
# one fact about this interpreter's environment and a per-package read would be the same lookup repeated.
_DISTRIBUTIONS = importlib.metadata.packages_distributions()


class DeclarationError(ValueError):
    """A package whose declaration cannot be read: absent, bound to something that is not a literal, or not a package.

    Deliberately NOT a refusal of a declaration that disagrees with the imports: an unreadable declaration is a
    fact about one file, and the disagreement is what `declaration_faults` reports beside it.
    """


def graph_packages(root: Path = PACKAGE_ROOT) -> tuple[Path, ...]:
    """The package directory of every system in the run's rule table that has one, in system-name order."""
    packages = []
    for system in sorted({rule.system for rule in GRAPH}):
        package = root / system.replace("-", "_")
        if (package / "__init__.py").is_file():
            packages.append(package)
    return tuple(packages)


def _module_trees(package: Path) -> tuple[tuple[Path, ast.Module], ...]:
    """Parse every module of `package`, its subdirectories included, so a scan reads what is written there."""
    trees = []
    for path in sorted(package.rglob("*.py")):
        trees.append((path, ast.parse(path.read_text(encoding="utf-8"), filename=str(path))))
    return tuple(trees)


def _text_sequence(value: ast.expr | None) -> tuple[str, ...] | None:
    """The strings a literal tuple or list holds, or `None` when `value` is any other expression."""
    if not isinstance(value, ast.Tuple | ast.List):
        return None
    names = []
    for element in value.elts:
        if not (isinstance(element, ast.Constant) and isinstance(element.value, str)):
            return None
        names.append(element.value)
    return tuple(names)


def _declared(package: Path) -> tuple[str, ...]:
    """Return the tuple `THIRD_PARTY_PACKAGES` assigns at the top level of `package`'s `__init__.py`."""
    init = package / "__init__.py"
    where = f"the package {package.name} at {package}"
    tree = ast.parse(init.read_text(encoding="utf-8"), filename=str(init))
    for node in tree.body:
        if isinstance(node, ast.AnnAssign) and isinstance(node.target, ast.Name) and node.target.id == DECLARATION:
            value: ast.expr | None = node.value
        elif isinstance(node, ast.Assign) and any(
            isinstance(target, ast.Name) and target.id == DECLARATION for target in node.targets
        ):
            value = node.value
        else:
            continue
        names = _text_sequence(value)
        if names is None:
            raise DeclarationError(
                f"{where} binds {DECLARATION} to something other than a literal tuple or list of distribution "
                f"names ({ast.unparse(value)}): the declaration is read from a tree that imports it neither, so a "
                "value computed at import time is one this scan cannot read"
            )
        return names
    raise DeclarationError(
        f"{where} binds no {DECLARATION}: a system whose package imports a library outside the toolkit declares "
        "the distributions it imports, so that a rule persisting its identity records the versions that produced "
        "its output"
    )


def _imported_modules(trees: tuple[tuple[Path, ast.Module], ...]) -> set[str]:
    """Every top-level module the package's own import statements name, a relative import aside."""
    named: set[str] = set()
    for _, tree in trees:
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                named.update(alias.name.split(".", 1)[0] for alias in node.names)
            elif isinstance(node, ast.ImportFrom) and node.level == 0 and node.module:
                named.add(node.module.split(".", 1)[0])
    return named


def _drawing_names(tree: ast.Module) -> set[str]:
    """Every name one module can call the drawing function by: its own, and each alias it imports it under.

    An alias is read off the module's own `ImportFrom` nodes, and only for an import of `seeded_generator` from one
    of `DRAWING_SOURCE_TAILS`: the function has one home, and a function that merely shares its name elsewhere is
    not this call. A module that imports the function and never calls it therefore binds a name nothing calls, which
    is why the name list alone never makes a package a drawing one.
    """
    names = set(DRAWING_CALLS)
    for node in ast.walk(tree):
        if not isinstance(node, ast.ImportFrom) or not (node.module or "").endswith(DRAWING_SOURCE_TAILS):
            continue
        names.update(alias.asname or alias.name for alias in node.names if alias.name in DRAWING_CALLS)
    return names


def _drawing_modules(trees: tuple[tuple[Path, ast.Module], ...]) -> tuple[str, ...]:
    """The modules of the package that call the drawing function, by file name, an aliased call included.

    A call counts when the callee is one of the names the module binds the function to (`_drawing_names`) or an
    attribute of that name on anything, which is what `seed_propagation.seeded_generator(...)` and the module-alias
    spelling both are. An alias BOUND AGAIN by a plain assignment (`make = seeded_generator`) is not followed: the
    import node is where the function's identity is written down, and a chain of assignments is a second statement a
    scan of imports would have to reconstruct.
    """
    drawing = []
    for path, tree in trees:
        names = _drawing_names(tree)
        for node in ast.walk(tree):
            if not isinstance(node, ast.Call):
                continue
            function = node.func
            called = (isinstance(function, ast.Name) and function.id in names) or (
                isinstance(function, ast.Attribute) and function.attr in DRAWING_CALLS
            )
            if called:
                drawing.append(path.name)
                break
    return tuple(drawing)


def declaration_faults(package: Path) -> list[str]:
    """Every way `package`'s declaration disagrees with the imports of its own modules.

    Empty when the declaration names exactly the distributions the package's import statements are provided by
    plus `numpy` when a module of it calls the drawing function, and every declared distribution resolves in this
    environment. One line per fault, each naming the package and the distribution or module it is about.
    """
    where = f"the package {package.name} at {package}"
    try:
        declared = _declared(package)
    except DeclarationError as error:
        return [str(error)]

    trees = _module_trees(package)
    drawing = _drawing_modules(trees)
    faults: list[str] = []

    imported: set[str] = set()
    for module in sorted(_imported_modules(trees)):
        if module in STANDARD or module == FIRST_PARTY:
            continue
        providers = _DISTRIBUTIONS.get(module)
        if not providers:
            faults.append(
                f"{where} imports the module {module}, which no installed distribution provides, so the import "
                "cannot be declared: declare the distribution the module belongs to, or remove the import"
            )
            continue
        imported.update(providers)

    if drawing and "numpy" not in declared:
        faults.append(
            f"{where} calls {DRAWING_CALLS} in {', '.join(drawing)} and does not declare numpy: the generator the "
            "call returns is numpy's, reached through a toolkit module the package imports by name, so an identity "
            "resolved from this declaration would record no version for the one distribution the draw depends on"
        )

    expected = imported | ({"numpy"} if drawing else set())
    undeclared = sorted(imported - set(declared))
    if undeclared:
        faults.append(
            f"{where} declares {list(declared)} and its modules import the distributions {undeclared}, which it "
            "does not declare: a version set resolved from this declaration would describe another environment "
            "than the one that produced the output"
        )
    unimported = sorted(set(declared) - expected)
    if unimported:
        faults.append(
            f"{where} declares {unimported} and no module of it imports that distribution: a version would be "
            "recorded for a library that produced nothing"
        )

    try:
        resolve_package_versions(declared)
    except ProvenanceError as error:
        faults.append(f"{where} declares a distribution that does not resolve in this environment: {error}")
    return faults


def test_every_graph_system_with_a_package_declares_what_its_imports_name() -> None:
    """Each package a graph system holds declares exactly the distributions its modules import.

    Killed by: a module importing a distribution its package does not declare, a declaration naming a
    distribution no module imports, a declaration holding a name that is not installed, and a package that binds
    no declaration at all — each of those makes `declaration_faults` non-empty for that package.
    """
    packages = graph_packages()
    checked = [package.name for package in packages]
    assert "observed_record_assembly" in checked, (
        f"the packages found were {checked}: the check is vacuous unless it reaches the system whose import "
        "statements this declaration exists for, and a scan that silently reached no package would pass"
    )

    faults = {package.name: declaration_faults(package) for package in packages}
    refused = [fault for found in faults.values() for fault in found]
    assert not refused, "\n".join(refused)


def test_a_declaration_that_omits_an_imported_distribution_is_refused(tmp_path: Path) -> None:
    """A copy of the observed-record package declaring every distribution but `matplotlib` is refused, naming it.

    The copy differs from the checkout's package in its declaration and in nothing else, so what the arm judges is
    the omission: the copied modules keep the import statements that name `matplotlib`.

    Killed by: a scan that compares nothing, or that reads the declaration without reading the imports — the copy's
    declaration is the checkout's minus one name, so a scan answering by the package's name rather than by its own
    files would find the copy clean.
    """
    copy = tmp_path / "src" / "multidriver_swg" / "observed_record_assembly"
    shutil.copytree(PACKAGE_ROOT / "observed_record_assembly", copy)
    declared = _declared(copy)
    assert "matplotlib" in declared, (
        f"the package declares {list(declared)}: this arm narrows a declaration holding `matplotlib`, and a "
        "declaration without it would leave the copy saying exactly what the checkout's package says"
    )
    narrowed = tuple(name for name in declared if name != "matplotlib")
    (copy / "__init__.py").write_text(f"{DECLARATION}: tuple[str, ...] = {narrowed!r}\n", encoding="utf-8")

    faults = declaration_faults(copy)

    assert any("matplotlib" in fault for fault in faults), "\n".join(faults)


def test_a_package_that_draws_without_declaring_numpy_is_refused(tmp_path: Path) -> None:
    """A fixture package calling the drawing function with no `numpy` declared is refused, naming `numpy`.

    Three fixtures, each differing in one thing. The first calls the function under its own name; the second calls
    it through an alias the module imports it under, which is the same call; the third is the second with `numpy`
    declared, so the arm is about the declaration rather than about drawing at all.

    Killed by: a scan that reads import statements alone, which finds no `numpy` in any of them because the package
    imports the toolkit module the function comes from and never the library behind it; a scan that matches the call
    by its spelling, which finds nothing in the aliased fixture; and a scan that refuses a drawing package whatever
    it declares, which would fail on the third.
    """

    def fixture(name: str, declared: str, call: str, alias: str | None = None) -> Path:
        """Write a fixture package that draws through the function, under `alias` when one is given."""
        bound = alias or call
        imported = f"{call} as {alias}" if alias else call
        package = tmp_path / "src" / "multidriver_swg" / name
        package.mkdir(parents=True)
        (package / "__init__.py").write_text(f"{DECLARATION}: tuple[str, ...] = {declared}\n", encoding="utf-8")
        (package / "drawing.py").write_text(
            f"from {DRAWING_SOURCE} import {imported}\n"
            "\n"
            "\n"
            "def draw(seed: int) -> object:\n"
            f'    return {bound}(seed, "rule", {{}})\n',
            encoding="utf-8",
        )
        return package

    for call in DRAWING_CALLS:
        silent = declaration_faults(fixture(f"silent_{call}", "()", call))
        aliased = declaration_faults(fixture(f"aliased_{call}", "()", call, alias="make"))
        declaring = declaration_faults(fixture(f"declaring_{call}", '("numpy",)', call, alias="make"))

        assert any("numpy" in fault for fault in silent), "\n".join(silent)
        assert any("numpy" in fault for fault in aliased), "\n".join(aliased)
        assert not declaring, "\n".join(declaring)
