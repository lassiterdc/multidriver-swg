"""The seed census: an AST census of every random draw in the event-occurrence-modelling package.

THE RULE. Over every module of `src/multidriver_swg/event_occurrence_modelling/`, each call that draws or builds a source
of randomness is read as syntax and held to five clauses:

1. GENERATOR. A draw by a generator method (`integers`, `poisson`, `choice`, `random` and the like) is made on the
   function's own required parameter `rng`. A draw on any other name is a generator the caller never handed over.
2. CONSTRUCTOR. A function builds no source of randomness: no `default_rng`, `RandomState`, `SeedSequence` or `seed` call.
   The generator is the caller's argument, so this package holds no seed and the run's one seed reaches it through the
   keyring.
3. GLOBAL STATE. No call goes through `numpy.random` (the module-level draws and seeds of the library's global state).
4. LITERAL. No `random_state`, `seed` or `seeds` keyword is a whole-number literal.
5. LIBRARY. A library draw that takes its own seed (`.sample` of a pandas frame, `.rvs` of a scipy distribution) is
   legal only inside a PRE-REFACTOR SIDE, and there it names a `random_state` that is not `None`.

A PRE-REFACTOR SIDE is a function decorated `pair_side(pair=..., side="pre_refactor")`, or one reached only from such
functions in its own module. It reproduces the legacy script, which names its seed as a literal and draws with the
libraries' own seeded calls, so clauses 1 to 4 are not held against it; clause 5 holds there, because a legacy draw with no seed would
reproduce nothing. Its helpers are excused by reachability, as the dependence-modelling census excuses its own: a helper
that a current side also reaches is held to every clause.

Not established: that a draw the engine cannot see is seeded. A generator reached through an alias (`draw = rng.integers`)
or through `getattr` is not a call of a method name, so the census is a floor under the package's own convention and not
a proof about every draw.
"""

from __future__ import annotations

import ast
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path

import pytest

from tests.dependence_modelling.test_seed_census import pre_refactor_functions

REPO_ROOT = Path(__file__).resolve().parents[2]
PACKAGE = REPO_ROOT / "src" / "multidriver_swg" / "event_occurrence_modelling"

GENERATOR_METHODS = frozenset(
    {
        "integers",
        "poisson",
        "choice",
        "random",
        "permutation",
        "shuffle",
        "normal",
        "standard_normal",
        "uniform",
        "binomial",
        "exponential",
        "multinomial",
    }
)
CONSTRUCTORS = frozenset({"default_rng", "RandomState", "SeedSequence", "seed"})
LIBRARY_DRAWS = frozenset({"sample", "rvs"})
SEED_KEYWORDS = frozenset({"random_state", "seed", "seeds"})
GENERATOR_NAME = "rng"
GLOBAL_STATE_ROOTS = frozenset({"np", "numpy"})


@dataclass(frozen=True)
class Finding:
    """One clause a call breaks."""

    module: str
    line: int
    owner: str
    clause: str
    detail: str

    def __str__(self) -> str:
        return f"{self.module}:{self.line} in {self.owner}: {self.clause} clause: {self.detail}"


@dataclass(frozen=True)
class Draw:
    """One call the census reads: where it is, which function owns it, and what it is."""

    module: str
    line: int
    owner: str
    kind: str  # "generator", "constructor", "global", "library"
    name: str
    node: ast.Call


def _owners(tree: ast.Module) -> dict[int, tuple[str, ast.FunctionDef]]:
    """Each node's outermost function (a method is `Class.name`), keyed by node id; module-level code has none."""
    owners: dict[int, tuple[str, ast.FunctionDef]] = {}

    def visit(body: list[ast.stmt], prefix: str) -> None:
        for statement in body:
            if isinstance(statement, ast.FunctionDef):
                for child in ast.walk(statement):
                    owners.setdefault(id(child), (f"{prefix}{statement.name}", statement))
            elif isinstance(statement, ast.ClassDef):
                visit(statement.body, f"{prefix}{statement.name}.")

    visit(tree.body, "")
    return owners


def _required_parameters(function: ast.FunctionDef) -> set[str]:
    """The names of the parameters a caller must pass: those with no default."""
    arguments = function.args
    positional = [argument.arg for argument in (*arguments.posonlyargs, *arguments.args)]
    defaulted = set(positional[len(positional) - len(arguments.defaults) :])
    required = set(positional) - defaulted
    required |= {a.arg for a, d in zip(arguments.kwonlyargs, arguments.kw_defaults, strict=True) if d is None}
    return required


def _chain(node: ast.expr) -> list[str]:
    """The dotted names of an attribute chain from its root, or an empty list when the root is not a plain name."""
    names: list[str] = []
    while isinstance(node, ast.Attribute):
        names.append(node.attr)
        node = node.value
    if isinstance(node, ast.Name):
        return [node.id, *reversed(names)]
    return []


def draws_of(module: str, tree: ast.Module) -> list[Draw]:
    """Every call of a draw, a constructor, a library draw or the library's global state in a module."""
    owners = _owners(tree)
    found: list[Draw] = []
    for node in ast.walk(tree):
        if not isinstance(node, ast.Call):
            continue
        function = node.func
        name = (
            function.attr
            if isinstance(function, ast.Attribute)
            else function.id
            if isinstance(function, ast.Name)
            else ""
        )
        chain = _chain(function)
        if name in CONSTRUCTORS:
            kind = "constructor"
        elif len(chain) >= 3 and chain[0] in GLOBAL_STATE_ROOTS and chain[1] == "random":
            kind = "global"
        elif isinstance(function, ast.Attribute) and name in LIBRARY_DRAWS:
            kind = "library"
        elif isinstance(function, ast.Attribute) and name in GENERATOR_METHODS:
            kind = "generator"
        else:
            continue
        owner = owners.get(id(node), ("<module>", None))[0]
        found.append(Draw(module, node.lineno, owner, kind, name, node))
    return found


def _keyword(call: ast.Call, name: str) -> ast.expr | None:
    for keyword in call.keywords:
        if keyword.arg == name:
            return keyword.value
    return None


def census(sources: Mapping[str, str]) -> tuple[list[Finding], list[Draw]]:
    """Run the census over `sources` (module path to source text); return the findings and every draw seen."""
    findings: list[Finding] = []
    seen: list[Draw] = []
    for module, source in sources.items():
        tree = ast.parse(source)
        pre = pre_refactor_functions(tree)
        owners = _owners(tree)
        for draw in draws_of(module, tree):
            seen.append(draw)
            owner_node = next((fn for name, fn in owners.values() if name == draw.owner), None)
            excused = draw.owner in pre

            def flag(clause: str, detail: str, draw: Draw = draw) -> None:
                findings.append(Finding(draw.module, draw.line, draw.owner, clause, detail))

            if draw.kind == "library":
                if not excused:
                    flag("library", f".{draw.name}() draws with the library's own seed outside a pre-refactor side")
                else:
                    state = _keyword(draw.node, "random_state")
                    if state is None or (isinstance(state, ast.Constant) and state.value is None):
                        flag("library", f".{draw.name}() on a pre-refactor side names no random_state")
            elif not excused:
                if draw.kind == "global":
                    flag("global", f"{ast.unparse(draw.node.func)}() reaches the library's global random state")
                elif draw.kind == "constructor":
                    flag("constructor", f"{draw.name}() builds a source of randomness the caller did not hand over")
                elif draw.kind == "generator":
                    receiver = draw.node.func.value  # type: ignore[attr-defined]
                    required = _required_parameters(owner_node) if owner_node is not None else set()
                    if not (
                        isinstance(receiver, ast.Name) and receiver.id == GENERATOR_NAME and GENERATOR_NAME in required
                    ):
                        flag(
                            "generator",
                            f".{draw.name}() is called on {ast.unparse(receiver)}, not on the required parameter "
                            f"{GENERATOR_NAME!r}",
                        )
        for node in ast.walk(tree):
            if not isinstance(node, ast.Call):
                continue
            owner = owners.get(id(node), ("<module>", None))[0]
            if owner in pre:
                continue
            for keyword in node.keywords:
                if (
                    keyword.arg in SEED_KEYWORDS
                    and isinstance(keyword.value, ast.Constant)
                    and isinstance(keyword.value.value, int)
                    and not isinstance(keyword.value.value, bool)
                ):
                    findings.append(
                        Finding(
                            module,
                            node.lineno,
                            owner,
                            "literal",
                            f"{keyword.arg}={keyword.value.value} is a seed literal on the current side",
                        )
                    )
    return findings, seen


def _population() -> dict[str, str]:
    """Every module of the package, by its repository-relative path."""
    return {
        path.relative_to(REPO_ROOT).as_posix(): path.read_text(encoding="utf-8")
        for path in sorted(PACKAGE.glob("*.py"))
    }


def _run(source: str) -> list[Finding]:
    """The findings of one module written in a test."""
    return census({"module.py": source})[0]


# ---- the engine, on source written here ----

CURRENT = "def draw(observed, years, rng):\n    return rng.integers(0, 5, size=years)\n"


def test_a_draw_on_the_required_generator_parameter_is_not_a_finding():
    """A method draw on the owner's required `rng` parameter passes every clause.

    Class: the shape the package's own routes take.
    Killed by: a census that reads every draw as a finding.
    Second correct implementation: any engine that accepts a draw on the handed-over generator.
    """
    assert _run(CURRENT) == []


@pytest.mark.parametrize(
    ("source", "clause"),
    [
        pytest.param(
            "def f(x, rng):\n    return np.random.default_rng(1).integers(0, 5)\n",
            "constructor",
            id="builds-a-generator",
        ),
        pytest.param(
            "def f(x, rng):\n    return np.random.default_rng().integers(0, 5)\n",
            "constructor",
            id="builds-an-unseeded-generator",
        ),
        pytest.param("def f(x, rng):\n    return np.random.poisson(3.0)\n", "global", id="global-state"),
        pytest.param("def f(x, rng):\n    numpy.random.seed(3)\n", "constructor", id="seeds-global-state"),
        pytest.param(
            "def f(x):\n    generator = make()\n    return generator.integers(0, 5)\n",
            "generator",
            id="draws-on-another-name",
        ),
        pytest.param("def f(x, rng=None):\n    return rng.integers(0, 5)\n", "generator", id="generator-is-optional"),
        pytest.param("def f(x, other):\n    return other.poisson(2.0)\n", "generator", id="generator-not-named-rng"),
        pytest.param(
            "def f(frame):\n    return frame.sample(n=3, replace=True, random_state=24)\n",
            "library",
            id="library-sample-on-current-side",
        ),
        pytest.param(
            "def f(x):\n    return poisson.rvs(2.0, size=3, random_state=24)\n",
            "library",
            id="library-rvs-on-current-side",
        ),
        pytest.param(
            "def f(x, rng):\n    return helper(rng.integers(0, 5, size=3), random_state=7)\n",
            "literal",
            id="seed-literal-keyword",
        ),
    ],
)
def test_each_way_to_break_a_clause_is_a_finding_naming_the_clause(source, clause):
    """Each construct below is a finding of the clause it breaks, and of no other kind of draw.

    Class: ten shapes: a built generator, global state, a draw on another name, an optional generator, a library
    draw on the current side and a seed literal.
    Killed by: an engine that reads only the method name, only the receiver's name, or only the keywords.
    Second correct implementation: any engine that reaches the same ten verdicts.
    """
    assert clause in {finding.clause for finding in _run(source)}


def test_a_pre_refactor_side_may_name_a_literal_seed_and_draw_with_the_library_but_must_name_a_seed():
    """A pre-refactor side draws with `.sample` and `.rvs` under a literal seed, and the same call with no seed is a finding.

    Class: a decorated function with a literal seed, one with no `random_state`, one with `random_state=None`.
    Killed by: excusing the whole side from the seed, or holding it to the current side's clauses.
    Second correct implementation: any engine that excuses the literal and holds the seed's presence.
    """
    header = "@pair_side(pair='p', side='pre_refactor')\ndef legacy(frame):\n"
    assert _run(header + "    return frame.sample(n=3, replace=True, random_state=24)\n") == []
    assert _run(header + "    return poisson.rvs(2.0, size=3, random_state=24)\n") == []
    assert {f.clause for f in _run(header + "    return frame.sample(n=3, replace=True)\n")} == {"library"}
    assert {f.clause for f in _run(header + "    return frame.sample(n=3, random_state=None)\n")} == {"library"}


def test_a_helper_reached_only_from_pre_refactor_sides_is_excused_and_any_other_caller_removes_the_excuse():
    """A helper is a pre-refactor function while every function that references it is one, and a current-side caller makes it a finding.

    Class: a helper drawing with a seed literal, called from a pre-refactor side alone, then also from a current side.
    Killed by: an excuse by name, or no excuse for a helper the pre-refactor side needs.
    Second correct implementation: any reachability reading of the module.
    """
    legacy = "@pair_side(pair='p', side='pre_refactor')\ndef legacy(frame):\n    return helper(frame)\n\n"
    helper = "def helper(frame):\n    return frame.sample(n=3, replace=True, random_state=24)\n"
    assert _run(legacy + helper) == []
    current_too = legacy + helper + "\ndef current(frame, rng):\n    return helper(frame)\n"
    assert {f.clause for f in _run(current_too)} == {"library", "literal"}


# ---- the real tree ----


def test_the_census_finds_no_draw_that_breaks_a_clause_in_the_package():
    """No module of the package holds an unseeded draw, a built generator, global state, a current-side seed literal or an unseeded legacy draw.

    Class: every module of `src/multidriver_swg/event_occurrence_modelling/`, read as syntax.
    Killed by: a route that builds its own generator, a literal seed on a current side, or a legacy draw with no seed.
    Second correct implementation: the same draws through any call the clauses allow.
    """
    findings, _ = census(_population())

    assert [str(finding) for finding in findings] == []


def test_the_population_is_the_package_and_the_census_sees_its_draws():
    """The census reads every module of the package and finds both generator draws and both library draws of the count routes.

    Class: the module list and the draws of `count_routes.py`.
    Killed by: a census over an empty or wrong directory, which would pass every clause for want of a call.
    Second correct implementation: any population that is the package and any engine that sees the four draws.
    """
    population = _population()
    _, seen = census(population)

    assert "src/multidriver_swg/event_occurrence_modelling/count_routes.py" in population
    assert {(d.kind, d.name) for d in seen if d.module.endswith("count_routes.py")} >= {
        ("generator", "integers"),
        ("generator", "poisson"),
        ("library", "sample"),
        ("library", "rvs"),
    }


def test_every_library_draw_of_the_package_is_on_a_pre_refactor_side():
    """The only draws that take the library's own seed are in pre-refactor sides or in functions only they reach.

    Class: each `sample` and `rvs` call of the package, against the module's pre-refactor set.
    Killed by: a legacy helper that a current side also reaches, which would carry a seed literal into current code.
    Second correct implementation: any partition of the module that keeps the same property.
    """
    for module, source in _population().items():
        pre = pre_refactor_functions(ast.parse(source))
        library = [d for d in draws_of(module, ast.parse(source)) if d.kind == "library"]
        assert all(d.owner in pre for d in library), [(d.line, d.owner) for d in library if d.owner not in pre]
