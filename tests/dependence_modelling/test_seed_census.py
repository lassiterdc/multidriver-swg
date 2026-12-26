"""The seed census: an AST census of every call that draws or evaluates a vine copula in the dependence-modelling and generator-validation code.

THE RULE. Over every module of `src/multidriver_swg/dependence_modelling/` and `src/multidriver_swg/generator_validation/`, each call of
`sample`, `simulate`, `cdf`, `sample_conditional`, `rosenblatt` or `inverse_rosenblatt` is read as syntax and held to two clauses:

1. SEED. A call carries a seed that comes from a generator: a vine-library call passes `seeds=` a call of `vine_seeds(...)`
   (directly, or through a name the same function assigned from one); a pandas resampling `.sample` (told apart by the
   keywords only pandas takes) passes a `random_state` that is not `None`; a call of the package's own `sample` or
   `sample_conditional` passes the generator its signature requires. A call with no seed is a finding, except inside a
   PRE-REFACTOR SIDE: a function decorated `pair_side(pair=..., side="pre_refactor")`, or reached only from such functions
   in its own module. The legacy code names no seed, or a literal one, and a pre-refactor side reproduces it.
2. THREADS. A call of `sample`, `simulate`, `cdf` or `sample_conditional` that reaches the vine library names
   `num_threads=DRAW_THREADS`, on the current side and on a pre-refactor side alike: one thread is what the legacy call's
   default is, so no equivalence moves. `rosenblatt` and `inverse_rosenblatt` take `num_threads` in the library too, and no
   code of this system calls them, so the clause is stated for the four methods the ruling names and the two are held to
   the seed clause alone, where any call at all would be a finding because neither takes a seed.

WHAT THE CENSUS EXEMPTS, and why, is the table `EXEMPTIONS` below, one row per function with the clause it is excused from. Every
row is checked on every run: it must excuse a call that is in the code, and the call must still have the shape its reason
states, so a row cannot outlive the code it was written for and cannot widen quietly. The rule's own two exemptions (the
pre-refactor sides and the functions reached only from them) are not rows; they are read from the decorators.

HOW TO EXTEND. The module has the census engine and the table of exemptions first, then three sections of tests: section 1 tests
the engine on source written in the tests, section 2 runs the census over the real tree, and section 3 is left for tests that
add a further clause or a further population. A new module of either package joins the population by existing; a new
exemption is a row of `EXEMPTIONS` with its reason.

Not established: that a call the engine cannot see is seeded or threaded. A vine drawn through an alias of the library's method
(`draw = vine.sample; draw(...)`) or through `getattr` is not a call of a callee name, and a seed built by a helper other than
`vine_seeds` is read as no seed: the census is a floor under the code's own convention, not a proof about every call.
"""

from __future__ import annotations

import ast
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parents[2]
PACKAGE = REPO_ROOT / "src" / "multidriver_swg"
POPULATION_DIRECTORIES = (PACKAGE / "dependence_modelling", PACKAGE / "generator_validation")

CALLEES = ("sample", "simulate", "cdf", "sample_conditional", "rosenblatt", "inverse_rosenblatt")
THREADED_CALLEES = ("sample", "simulate", "cdf", "sample_conditional")
SEED_HELPER = "vine_seeds"
THREAD_CONSTANT = "DRAW_THREADS"

# The keywords only pandas' `DataFrame.sample` takes. A vine `sample` takes `qrng`, `seeds` and `num_threads`.
PANDAS_KEYWORDS = frozenset({"replace", "random_state", "frac", "weights", "axis", "ignore_index"})

SEED_CLAUSE = "seed"
THREAD_CLAUSE = "threads"


@dataclass(frozen=True)
class Call:
    """One call of a census callee: where it is, which function owns it, and which kind of call it is."""

    module: str
    line: int
    owner: str
    callee: str
    kind: str  # "vine" (the library's method), "pandas" (a DataFrame resampling) or "internal" (the package's own function)
    node: ast.Call


@dataclass(frozen=True)
class Finding:
    """One clause a call breaks."""

    module: str
    line: int
    owner: str
    callee: str
    clause: str
    detail: str

    def __str__(self) -> str:
        return f"{self.module}:{self.line} in {self.owner}: {self.callee}() {self.clause} clause: {self.detail}"


@dataclass(frozen=True)
class Exemption:
    """A function excused from one clause for one callee, with the reason and the shape its call must keep."""

    module: str
    owner: str
    callee: str
    clauses: tuple[str, ...]
    reason: str
    shape: str  # one of the names in `SHAPES`


# ---- the engine --------------------------------------------------------------------------------------------------------


def _is_pre_refactor_decorator(decorator: ast.expr) -> bool:
    """`pair_side(..., side="pre_refactor")`, however `pair_side` is reached."""
    if not isinstance(decorator, ast.Call):
        return False
    function = decorator.func
    name = (
        function.id if isinstance(function, ast.Name) else function.attr if isinstance(function, ast.Attribute) else ""
    )
    if name != "pair_side":
        return False
    return any(
        keyword.arg == "side" and isinstance(keyword.value, ast.Constant) and keyword.value.value == "pre_refactor"
        for keyword in decorator.keywords
    )


@dataclass
class _Function:
    qualname: str
    node: ast.FunctionDef | ast.AsyncFunctionDef
    pre_refactor: bool


def _functions(tree: ast.Module) -> dict[str, _Function]:
    """The module's functions and methods by qualified name; a function nested in another belongs to its owner."""
    found: dict[str, _Function] = {}

    def visit(body: list[ast.stmt], prefix: str) -> None:
        for statement in body:
            if isinstance(statement, ast.FunctionDef | ast.AsyncFunctionDef):
                qualname = f"{prefix}{statement.name}"
                found[qualname] = _Function(
                    qualname, statement, any(_is_pre_refactor_decorator(d) for d in statement.decorator_list)
                )
            elif isinstance(statement, ast.ClassDef):
                visit(statement.body, f"{prefix}{statement.name}.")

    visit(tree.body, "")
    return found


def _references(node: ast.AST) -> set[str]:
    """Every simple name a subtree loads or reaches as an attribute: the names it could call or hand on."""
    names: set[str] = set()
    for child in ast.walk(node):
        if isinstance(child, ast.Name) and isinstance(child.ctx, ast.Load):
            names.add(child.id)
        elif isinstance(child, ast.Attribute):
            names.add(child.attr)
    return names


def pre_refactor_functions(tree: ast.Module) -> set[str]:
    """The qualified names of the pre-refactor sides of a module and of the functions reached only from them.

    A function not decorated is reached only from pre-refactor sides when it is referenced by at least one other function of
    the module (or by module-level code, which counts as a caller that is no pre-refactor side) and every one of its
    referencing functions is itself one. The reading is by name, over loads and attributes, so a function passed on as a value
    counts as reached from where it is passed.
    """
    functions = _functions(tree)
    module_level = ast.Module(
        body=[s for s in tree.body if not isinstance(s, ast.FunctionDef | ast.AsyncFunctionDef | ast.ClassDef)],
        type_ignores=[],
    )
    class_level_references: set[str] = set()
    for statement in tree.body:
        if isinstance(statement, ast.ClassDef):
            for member in statement.body:
                if not isinstance(member, ast.FunctionDef | ast.AsyncFunctionDef):
                    class_level_references |= _references(member)
    module_references = _references(module_level) | class_level_references
    references = {qualname: _references(function.node) for qualname, function in functions.items()}
    pre = {qualname for qualname, function in functions.items() if function.pre_refactor}
    changed = True
    while changed:
        changed = False
        for qualname, function in functions.items():
            if qualname in pre:
                continue
            simple = function.node.name
            callers = {other for other, names in references.items() if other != qualname and simple in names}
            if simple in module_references or not callers:
                continue
            if callers <= pre:
                pre.add(qualname)
                changed = True
    return pre


def _generator_slots(sources: Mapping[str, str]) -> dict[str, tuple[int, str]]:
    """For each module-level function of the population that takes a required `generator`: its position and its name.

    These are the package's own `sample` and `sample_conditional`: a call by name reaches one of them, and it is seeded when
    it hands the generator over, because the signature has no default for it.
    """
    slots: dict[str, tuple[int, str]] = {}
    for source in sources.values():
        for statement in ast.parse(source).body:
            if isinstance(statement, ast.FunctionDef) and statement.name in CALLEES:
                arguments = statement.args
                positional = [argument.arg for argument in (*arguments.posonlyargs, *arguments.args)]
                defaulted = set(positional[len(positional) - len(arguments.defaults) :])
                if "generator" in positional and "generator" not in defaulted:
                    slots[statement.name] = (positional.index("generator"), "generator")
    return slots


def calls_of(module: str, tree: ast.Module, generator_slots: Mapping[str, tuple[int, str]]) -> list[Call]:
    """Every call of a census callee in a module, with its owner function and its kind."""
    found: list[Call] = []
    functions = _functions(tree)
    owners: dict[int, str] = {}
    for qualname, function in functions.items():
        for child in ast.walk(function.node):
            owners.setdefault(id(child), qualname)
    # A nested function's nodes were seen first from the owner only if the owner was visited first; `functions` is in
    # source order and nested functions are not listed, so each node maps to its outermost listed function.
    for node in ast.walk(tree):
        if not isinstance(node, ast.Call):
            continue
        function = node.func
        if isinstance(function, ast.Attribute) and function.attr in CALLEES:
            keywords = {keyword.arg for keyword in node.keywords if keyword.arg}
            kind = "pandas" if function.attr == "sample" and keywords & PANDAS_KEYWORDS else "vine"
            callee = function.attr
        elif isinstance(function, ast.Name) and function.id in CALLEES:
            kind, callee = "internal", function.id
        else:
            continue
        found.append(Call(module, node.lineno, owners.get(id(node), "<module>"), callee, kind, node))
    return found


def _keyword(call: ast.Call, name: str) -> ast.expr | None:
    for keyword in call.keywords:
        if keyword.arg == name:
            return keyword.value
    return None


def _is_seed_helper_call(value: ast.expr | None) -> bool:
    return (
        isinstance(value, ast.Call)
        and (
            (isinstance(value.func, ast.Name) and value.func.id == SEED_HELPER)
            or (isinstance(value.func, ast.Attribute) and value.func.attr == SEED_HELPER)
        )
        and len(value.args) == 1
    )


def _names_assigned_from_seed_helper(function: ast.AST) -> set[str]:
    names: set[str] = set()
    for node in ast.walk(function):
        if isinstance(node, ast.Assign) and _is_seed_helper_call(node.value):
            names.update(target.id for target in node.targets if isinstance(target, ast.Name))
    return names


def _names_thread_constant(value: ast.expr | None) -> bool:
    if isinstance(value, ast.Name):
        return value.id == THREAD_CONSTANT
    return isinstance(value, ast.Attribute) and value.attr == THREAD_CONSTANT


def seed_problem(call: Call, owner_node: ast.AST, generator_slots: Mapping[str, tuple[int, str]]) -> str | None:
    """Why a call is not seeded from a generator, or `None` when it is."""
    node = call.node
    if call.kind == "pandas":
        value = _keyword(node, "random_state")
        if value is None:
            return "names no random_state"
        if isinstance(value, ast.Constant) and value.value is None:
            return "passes random_state=None"
        return None
    if call.kind == "internal":
        slot = generator_slots.get(call.callee)
        if slot is None:
            return f"calls a {call.callee} the population defines no required-generator function for"
        position, name = slot
        supplied = len(node.args) > position or _keyword(node, name) is not None
        return None if supplied else f"does not hand over the generator ({name}) that {call.callee} requires"
    if call.callee in {"rosenblatt", "inverse_rosenblatt"}:
        return "calls a transform that takes no seed"
    value = _keyword(node, "seeds")
    if value is None:
        return "names no seeds"
    if _is_seed_helper_call(value):
        return None
    if isinstance(value, ast.Name) and value.id in _names_assigned_from_seed_helper(owner_node):
        return None
    return f"passes seeds that {SEED_HELPER}() of a generator did not produce ({ast.unparse(value)})"


def thread_problem(call: Call) -> str | None:
    """Why a vine-library call does not name `num_threads=DRAW_THREADS`, or `None` when it does or the clause does not bind it."""
    if call.callee not in THREADED_CALLEES or call.kind != "vine":
        return None
    value = _keyword(call.node, "num_threads")
    if value is None:
        return "names no num_threads"
    if not _names_thread_constant(value):
        return f"passes num_threads={ast.unparse(value)}, not {THREAD_CONSTANT}"
    return None


# The shapes an exemption's call must keep. Each answers whether a call still looks like what its reason says.
def _forwards_keywords(call: Call) -> bool:
    """A call that hands on the caller's own keywords (`**kwargs`), so the caller's call is the one that names them."""
    return any(keyword.arg is None for keyword in call.node.keywords)


def _legacy_literal_seed(call: Call) -> bool:
    """A call seeded with the one-element list of the module's literal legacy seed, on the named thread constant."""
    seeds = _keyword(call.node, "seeds")
    return (
        isinstance(seeds, ast.List)
        and len(seeds.elts) == 1
        and isinstance(seeds.elts[0], ast.Name)
        and seeds.elts[0].id == "LEGACY_SEED"
        and _names_thread_constant(_keyword(call.node, "num_threads"))
    )


def _threaded_without_seeds(call: Call) -> bool:
    """A call on the named thread constant that names no seeds, as a deterministic pair-copula evaluation does."""
    return _keyword(call.node, "seeds") is None and _names_thread_constant(_keyword(call.node, "num_threads"))


SHAPES = {
    "forwards-keywords": _forwards_keywords,
    "legacy-literal-seed": _legacy_literal_seed,
    "threaded-without-seeds": _threaded_without_seeds,
}


def census(
    sources: Mapping[str, str], exemptions: tuple[Exemption, ...] = ()
) -> tuple[list[Finding], list[Call], set[Exemption]]:
    """Run the census over `sources` (module path to source text); return the findings, every call seen, and the exemptions used."""
    slots = _generator_slots(sources)
    findings: list[Finding] = []
    seen: list[Call] = []
    used: set[Exemption] = set()
    for module, source in sources.items():
        tree = ast.parse(source)
        functions = _functions(tree)
        pre = pre_refactor_functions(tree)
        for call in calls_of(module, tree, slots):
            seen.append(call)
            owner = functions[call.owner].node if call.owner in functions else tree
            problems = {
                SEED_CLAUSE: None if call.owner in pre else seed_problem(call, owner, slots),
                THREAD_CLAUSE: thread_problem(call),
            }
            for clause, problem in problems.items():
                if problem is None:
                    continue
                excusing = next(
                    (
                        row
                        for row in exemptions
                        if (row.module, row.owner, row.callee) == (module, call.owner, call.callee)
                        and clause in row.clauses
                        and SHAPES[row.shape](call)
                    ),
                    None,
                )
                if excusing is not None:
                    used.add(excusing)
                    continue
                findings.append(Finding(module, call.line, call.owner, call.callee, clause, problem))
    return findings, seen, used


# ---- the exemptions of the real tree ----------------------------------------------------------------------------------

EXEMPTIONS = (
    Exemption(
        module="src/multidriver_swg/dependence_modelling/legacy_fit_tests.py",
        owner="LegacyVine.cdf",
        callee="cdf",
        clauses=(SEED_CLAUSE, THREAD_CLAUSE),
        reason=(
            "the adapter that gives the installed library the legacy copula's interface forwards its caller's keywords "
            "(`**kwargs`) to the library, so the seeds and `num_threads` are named, or deliberately not named, by the caller's "
            "own call, and those calls are in the census: the legacy sides name `num_threads=DRAW_THREADS` and the current "
            "side's callers pass seeds from `vine_seeds`"
        ),
        shape="forwards-keywords",
    ),
    Exemption(
        module="src/multidriver_swg/dependence_modelling/legacy_fit_tests.py",
        owner="LegacyVine.simulate",
        callee="simulate",
        clauses=(SEED_CLAUSE, THREAD_CLAUSE),
        reason=(
            "the same adapter's `simulate` forwards the caller's keywords, and takes the seeds as its own argument, named only "
            "when the caller names them, because the legacy call is unseeded unless its caller says otherwise; the callers "
            "(`legacy_draw.simulate_from_copula` and the legacy sides) are in the census and name `num_threads=DRAW_THREADS`"
        ),
        shape="forwards-keywords",
    ),
    Exemption(
        module="src/multidriver_swg/dependence_modelling/pre_refactor_models.py",
        owner="legacy_draws",
        callee="simulate",
        clauses=(SEED_CLAUSE,),
        reason=(
            "it regenerates the original run's draws, and the original run seeded the library with the literal legacy seed "
            "(`LEGACY_SEED`, the one-element list the legacy script passed); the draws are the evidence the stored models are "
            "compared on, so a seed from a generator would be a different draw. It is not a registered pair side, which is "
            "why it is a row here and not read from a decorator; it still names `num_threads=DRAW_THREADS`"
        ),
        shape="legacy-literal-seed",
    ),
    Exemption(
        module="src/multidriver_swg/dependence_modelling/regular_exceedance.py",
        owner="_evaluate_closed_form_pair",
        callee="cdf",
        clauses=(SEED_CLAUSE,),
        reason=(
            "the closed-form evaluator reads the distribution function of one fitted pair copula, a closed-form evaluation "
            "with no draw and no quasi-random sequence, so the library's pair `cdf` takes no seeds; it still names "
            "`num_threads=DRAW_THREADS`"
        ),
        shape="threaded-without-seeds",
    ),
)


# ---- section 1 of the tests: the engine, on source written here ---------------------------------------------------------


def _run(source: str, exemptions: tuple[Exemption, ...] = ()):
    return census({"snippet.py": source}, exemptions)


SEEDED = "def f(vine, generator):\n    return vine.sample(3, seeds=vine_seeds(generator), num_threads=DRAW_THREADS)\n"


def test_a_seeded_call_that_names_the_thread_constant_is_not_a_finding() -> None:
    """Property: `seeds=vine_seeds(...)` with `num_threads=DRAW_THREADS` raises no finding, and the call is seen.

    Class: the one call form the current side uses. Why: a census that flagged it would be red on every run.
    Kills: a clause that rejects the seed helper or the thread constant. Second implementation: a seed held in a name assigned from the helper.
    """
    findings, seen, _ = _run(SEEDED)
    assert findings == []
    assert [(call.callee, call.kind) for call in seen] == [("sample", "vine")]


@pytest.mark.parametrize(
    ("source", "clause", "needle"),
    [
        ("def f(vine):\n    return vine.sample(3, num_threads=DRAW_THREADS)\n", SEED_CLAUSE, "names no seeds"),
        (
            "def f(vine):\n    return vine.simulate(3, seeds=[24], num_threads=DRAW_THREADS)\n",
            SEED_CLAUSE,
            "did not produce",
        ),
        ("def f(vine, g):\n    return vine.cdf(t, seeds=vine_seeds(g))\n", THREAD_CLAUSE, "names no num_threads"),
        (
            "def f(vine, g):\n    return vine.cdf(t, seeds=vine_seeds(g), num_threads=4)\n",
            THREAD_CLAUSE,
            "not DRAW_THREADS",
        ),
        (
            "def f(vine, g):\n    return vine.sample_conditional(t, seeds=vine_seeds(g), num_threads=0)\n",
            THREAD_CLAUSE,
            "not DRAW_THREADS",
        ),
        ("def f(vine):\n    return vine.rosenblatt(t, num_threads=DRAW_THREADS)\n", SEED_CLAUSE, "takes no seed"),
        ("def f(vine):\n    return vine.inverse_rosenblatt(t)\n", SEED_CLAUSE, "takes no seed"),
        ("def f(df):\n    return df.sample(n=3, replace=True)\n", SEED_CLAUSE, "random_state"),
        ("def f(df):\n    return df.sample(n=3, replace=True, random_state=None)\n", SEED_CLAUSE, "random_state=None"),
    ],
    ids=[
        "no-seeds",
        "literal-seeds",
        "no-threads",
        "wrong-threads",
        "sample-conditional-threads",
        "rosenblatt",
        "inverse-rosenblatt",
        "pandas-unseeded",
        "pandas-none",
    ],
)
def test_each_way_to_break_a_clause_is_a_finding_naming_the_clause(source: str, clause: str, needle: str) -> None:
    """Property: a call that breaks the seed clause or the thread clause is reported under that clause, with its reason.

    Class: one source per way the clause can be broken, for each of the six callees and the pandas resampling.
    Why: a census that found nothing in a tree that has these would pass for the wrong reason.
    Kills: a clause dropped, a callee missing from the list, or a seed read from any keyword called `seeds`.
    Second implementation: a finding that names the line and callee differently; only the clause and the reason are pinned.
    """
    findings, _, _ = _run(source)
    assert any(finding.clause == clause and needle in finding.detail for finding in findings), findings


def test_a_seed_held_in_a_name_assigned_from_the_helper_counts_and_one_held_elsewhere_does_not() -> None:
    """Property: `seeds=name` is seeded when the same function assigned `name` from `vine_seeds(...)`, and not otherwise.

    Class: the two-line form `sampling.sample_conditional` uses. Why: it is the one place the seed is built before the call.
    Kills: reading every Name as a seed, or none. Second implementation: following the assignment through a tuple.
    """
    held = "def f(vine, g):\n    s = vine_seeds(g)\n    return vine.sample(1, seeds=s, num_threads=DRAW_THREADS)\n"
    elsewhere = "def f(vine, s):\n    return vine.sample(1, seeds=s, num_threads=DRAW_THREADS)\n"
    assert _run(held)[0] == []
    assert [finding.clause for finding in _run(elsewhere)[0]] == [SEED_CLAUSE]


def test_a_pre_refactor_side_is_excused_the_seed_clause_and_never_the_thread_clause() -> None:
    """Property: inside a function decorated `pair_side(..., side="pre_refactor")` an unseeded call is no finding and an unthreaded one is.

    Class: the decorated function, and the same body decorated `side="current"`. Why: the legacy call is unseeded and one
    thread, so the seed clause yields on the pre-refactor side and the thread clause does not.
    Kills: excusing both clauses, or excusing the current side. Second implementation: the decorator reached as `pairs.pair_side`.
    """
    template = '@pair_side(pair="x.y", side="{side}")\ndef f(vine):\n    return vine.simulate(3{threads})\n'
    legacy = template.format(side="pre_refactor", threads=", num_threads=DRAW_THREADS")
    legacy_unthreaded = template.format(side="pre_refactor", threads="")
    current = template.format(side="current", threads=", num_threads=DRAW_THREADS")
    assert _run(legacy)[0] == []
    assert [finding.clause for finding in _run(legacy_unthreaded)[0]] == [THREAD_CLAUSE]
    assert [finding.clause for finding in _run(current)[0]] == [SEED_CLAUSE]
    qualified = legacy.replace("@pair_side", "@pairs.pair_side")
    assert _run(qualified)[0] == []


def test_a_function_reached_only_from_pre_refactor_sides_is_one_and_any_other_caller_removes_it() -> None:
    """Property: a helper called only from decorated functions of its module is excused the seed clause; one more caller that is no pre-refactor side, or a module-level reference, ends it.

    Class: a helper, with one, two and a module-level caller. Why: the design reads "reached only from such a function in the same module".
    Kills: reading reach across modules, reading a single caller as enough, or ignoring module-level references.
    Second implementation: a transitive helper (the helper's helper) is excused the same way.
    """
    base = (
        '@pair_side(pair="x.y", side="pre_refactor")\ndef side(vine):\n    return helper(vine)\n\n'
        "def helper(vine):\n    return deeper(vine)\n\n"
        "def deeper(vine):\n    return vine.simulate(3, num_threads=DRAW_THREADS)\n"
    )
    assert _run(base)[0] == []
    other_caller = base + "\ndef other(vine):\n    return helper(vine)\n"
    assert _run(other_caller)[0], "a caller that is no pre-refactor side must remove the exemption"
    module_level = base + "\nRESULT = deeper\n"
    assert _run(module_level)[0], "a module-level reference must remove the exemption"
    unreferenced = "def lonely(vine):\n    return vine.simulate(3, num_threads=DRAW_THREADS)\n"
    assert _run(unreferenced)[0], "a function nobody calls is not reached from a pre-refactor side"


def test_a_call_of_the_packages_own_function_is_seeded_by_handing_over_the_generator() -> None:
    """Property: a call of the population's own `sample` is seeded when it passes the generator its signature requires, and not otherwise.

    Class: `sample(artifact, n, generator)` called positionally, by keyword, and without the generator.
    Why: the package's draws go through its own surface, whose generator has no default, so handing it over is the seed.
    Kills: reading a by-name call as unseeded, or as seeded whatever it passes. Second implementation: the generator as a keyword.
    """
    definition = "def sample(artifact, n, generator):\n    return artifact\n\n"
    assert _run(definition + "def f(a, g):\n    return sample(a, 3, g)\n")[0] == []
    assert _run(definition + "def f(a, g):\n    return sample(a, 3, generator=g)\n")[0] == []
    broken = _run(definition + "def f(a):\n    return sample(a, 3)\n")[0]
    assert [(finding.clause, finding.callee) for finding in broken] == [(SEED_CLAUSE, "sample")]


def test_an_exemption_excuses_only_the_call_in_its_shape_and_is_reported_used() -> None:
    """Property: an exemption row excuses its owner's call of its callee for its clauses while the call keeps its shape, and is returned as used.

    Class: a keyword-forwarding adapter, and the same method after it stops forwarding. Why: a row must not outlive its reason.
    Kills: matching an exemption by owner alone. Second implementation: the row matched by line, which this census avoids because lines move.
    """
    source = "class Adapter:\n    def cdf(self, u, **kwargs):\n        return self.fitted.cdf(u, **kwargs)\n"
    row = Exemption("snippet.py", "Adapter.cdf", "cdf", (SEED_CLAUSE, THREAD_CLAUSE), "forwards", "forwards-keywords")
    findings, _, used = _run(source, (row,))
    assert findings == [] and used == {row}
    changed = source.replace("(u, **kwargs)", "(u)")
    assert {finding.clause for finding in _run(changed, (row,))[0]} == {SEED_CLAUSE, THREAD_CLAUSE}


# ---- section 2 of the tests: the real tree -------------------------------------------------------------------------------


def _population() -> dict[str, str]:
    """Every module of the two packages, keyed by its path from the repository root."""
    sources: dict[str, str] = {}
    for directory in POPULATION_DIRECTORIES:
        for path in sorted(directory.rglob("*.py")):
            sources[path.relative_to(REPO_ROOT).as_posix()] = path.read_text(encoding="utf-8")
    return sources


def test_the_census_finds_no_call_without_a_seed_from_a_generator_outside_a_pre_refactor_side_and_no_unthreaded_call() -> (
    None
):
    """Property: over the real population, no call of a census callee breaks the seed clause or the thread clause, beyond the named exemptions.

    Class: every module of `dependence_modelling/` and `generator_validation/`, as they are on the tree under test.
    Why: a draw nobody can replay, or a library call on the library's own thread count, is what the legacy code did and the design forbids.
    Kills: a new `simulate(...)` with no seed on the current side, a `cdf` call without `num_threads=DRAW_THREADS`, a pandas resampling
    with no `random_state`. Second implementation: a call moved into a helper reached only from a pre-refactor side, which is excused by rule.
    """
    findings, _, _ = census(_population(), EXEMPTIONS)
    assert findings == [], "\n" + "\n".join(str(finding) for finding in findings)


def test_the_population_is_the_two_packages_and_the_census_sees_their_calls() -> None:
    """Property: the census reads every module of both packages and sees calls of every vine-library method the design names that the code makes.

    Class: the population and the calls seen. Why: a census over an empty or moved population passes by finding nothing.
    Kills: a directory renamed out from under the glob, or a callee list that no longer matches the code.
    Second implementation: more modules or more calls; the pins are floors.
    """
    sources = _population()
    assert any(name.endswith("dependence_modelling/sampling.py") for name in sources)
    assert any(name.endswith("generator_validation/shared_tests.py") for name in sources)
    _, seen, _ = census(sources, EXEMPTIONS)
    callees = {call.callee for call in seen}
    assert {"sample", "simulate", "cdf", "sample_conditional"} <= callees
    assert len(seen) >= 20
    assert {call.kind for call in seen} == {"vine", "pandas", "internal"}


def test_every_exemption_excuses_a_call_that_is_in_the_code() -> None:
    """Property: each row of `EXEMPTIONS` is used by the census of the real tree, so none is stale.

    Class: the table against the tree. Why: a row for code that was deleted or rewritten would excuse a later call by coincidence.
    Kills: a row left behind by a refactor. Second implementation: a row narrowed to one clause; it is still used.
    """
    _, _, used = census(_population(), EXEMPTIONS)
    assert set(EXEMPTIONS) - used == set(), "unused exemptions: " + ", ".join(
        f"{row.module}:{row.owner}" for row in set(EXEMPTIONS) - used
    )


def test_each_exemption_states_a_reason_and_names_a_known_shape() -> None:
    """Property: every exemption carries a reason of substance, a clause the census has, and a shape the engine can check.

    Class: the table's form. Why: the census states which functions are exempt and why, and a row without a why is a hole.
    Kills: a row with an empty reason or an unknown shape, which the engine would then fail to look up.
    Second implementation: more rows; only each row's form is pinned.
    """
    for row in EXEMPTIONS:
        assert len(row.reason) > 80
        assert row.shape in SHAPES
        assert set(row.clauses) <= {SEED_CLAUSE, THREAD_CLAUSE}
        assert row.module in _population()


def test_no_code_of_the_population_calls_the_rosenblatt_transforms() -> None:
    """Property: no module of the population calls `rosenblatt` or `inverse_rosenblatt`.

    Class: the two callees of the list that the design says no chunk calls. Why: the seed clause cannot be met by a transform that
    takes no seed, so the first call is a decision, not a drift; this test makes it one.
    Kills: a call added without the clause being revisited. Second implementation: an exemption row with its reason, after which this test is edited with it.
    """
    _, seen, _ = census(_population(), EXEMPTIONS)
    assert [call for call in seen if call.callee in {"rosenblatt", "inverse_rosenblatt"}] == []


# ---- section 3 of the tests: for the reviewer's additions ----------------------------------------------------------------


# Reviewer's additions. Each test below mutates the REAL source of the population in memory and reruns the census, so
# it fails when the census would miss a violation, not only when its own snippets happen to be wrong.


class _StripKeyword(ast.NodeTransformer):
    """Remove one keyword from the one call at a given position."""

    def __init__(self, line: int, column: int, keyword: str) -> None:
        self.target = (line, column)
        self.keyword = keyword

    def visit_Call(self, node: ast.Call) -> ast.AST:  # noqa: N802  (the name is the ast visitor protocol's)
        self.generic_visit(node)
        if (node.lineno, node.col_offset) == self.target:
            node.keywords = [keyword for keyword in node.keywords if keyword.arg != self.keyword]
        return node


def _without(source: str, call: Call, keyword: str) -> str:
    return ast.unparse(_StripKeyword(call.node.lineno, call.node.col_offset, keyword).visit(ast.parse(source)))


def _mutated_findings(module: str, source: str) -> list[Finding]:
    sources = {**_population(), module: source}
    return census(sources, EXEMPTIONS)[0]


def _real_calls() -> tuple[dict[str, str], set[tuple[str, str]], list[Call]]:
    sources = _population()
    _, seen, _ = census(sources, EXEMPTIONS)
    pre = {(module, name) for module, source in sources.items() for name in pre_refactor_functions(ast.parse(source))}
    return sources, pre, seen


def test_removing_num_threads_from_any_real_call_is_a_finding_on_both_sides() -> None:
    """Property: for every call of `sample`, `simulate`, `cdf` or `sample_conditional` in the real tree that names `num_threads`, deleting that keyword makes the census report the thread clause for that owner and callee, in a pre-refactor side as much as on the current side.

    Class: every real call site of the four methods, not a sample of them. Why: the thread clause is the one that binds the pre-refactor sides, so a census that excused them from it would pass every snippet and miss every real call.
    Kills: a thread clause excused by the pre-refactor rule, a clause that reads only the first call of an owner, or an owner map that loses a call in a nested function.
    Second implementation: more calls; the count is a floor.
    """
    sources, _, seen = _real_calls()
    targets = [
        call
        for call in seen
        if call.kind == "vine"
        and call.callee in THREADED_CALLEES
        and "num_threads" in {k.arg for k in call.node.keywords}
    ]
    assert len(targets) >= 15
    for call in targets:
        findings = _mutated_findings(call.module, _without(sources[call.module], call, "num_threads"))
        assert any((f.owner, f.callee, f.clause) == (call.owner, call.callee, THREAD_CLAUSE) for f in findings), call


def test_removing_the_seeds_from_any_real_current_side_call_is_a_finding_and_from_a_pre_refactor_side_is_not() -> None:
    """Property: deleting `seeds` (or a pandas `random_state`) from a real call outside every pre-refactor side gives a seed finding for that owner; deleting it inside a pre-refactor side gives none.

    Class: every real seeded call of the population. Why: the seed clause is the rule's whole point and its one excuse is the pre-refactor rule; both halves must hold on the real code or the excuse is wider or narrower than the rule the census states.
    Kills: a seed clause that accepts any keyword, an excuse that reaches every function of a module that has a decorated one, or one that reaches none.
    Second implementation: a call seeded through a name assigned from `vine_seeds`; it is also a `seeds=` keyword and is stripped the same way.
    """
    sources, pre, seen = _real_calls()
    current, excused = [], []
    for call in seen:
        keyword = "random_state" if call.kind == "pandas" else "seeds" if call.kind == "vine" else None
        if keyword is None or keyword not in {k.arg for k in call.node.keywords}:
            continue
        (excused if (call.module, call.owner) in pre else current).append((call, keyword))
    assert len(current) >= 8 and len(excused) >= 3
    for call, keyword in current:
        findings = _mutated_findings(call.module, _without(sources[call.module], call, keyword))
        assert any((f.owner, f.callee, f.clause) == (call.owner, call.callee, SEED_CLAUSE) for f in findings), call
    for call, keyword in excused:
        findings = _mutated_findings(call.module, _without(sources[call.module], call, keyword))
        assert not [f for f in findings if f.clause == SEED_CLAUSE], call


def test_an_unseeded_call_hidden_in_a_new_helper_of_a_real_module_is_found_unless_only_a_pre_refactor_side_reaches_it() -> (
    None
):
    """Property: a new unseeded `simulate` in a helper that a current-side function also calls is a finding in the real module that already holds a pre-refactor side; with only the pre-refactor side calling it, it is not.

    Class: the module `manuscript_cvm_rule.py`, which has both kinds of function. Why: the excuse is by reachability, and a helper is the usual place a violation hides.
    Kills: an excuse that covers a whole module, or a reachability that ignores a second caller.
    Second implementation: the helper reached through an attribute (`self.helper`); the reading is by name.
    """
    module = "src/multidriver_swg/dependence_modelling/manuscript_cvm_rule.py"
    base = _population()[module]
    helper = "\n\ndef _hidden(vine):\n    return vine.simulate(3, num_threads=DRAW_THREADS)\n"
    from_current = base + helper + "\n\ndef _current(vine):\n    return _hidden(vine)\n"
    from_rule = base + helper + "\n\ndef _more(vine):\n    return _hidden(vine)\n"
    from_rule = from_rule.replace("_more", "_more_rule").replace(
        "def _more_rule", '@pair_side(pair="x.y", side="pre_refactor")\ndef _more_rule'
    )
    assert any(f.owner == "_hidden" and f.clause == SEED_CLAUSE for f in _mutated_findings(module, from_current))
    assert not [f for f in _mutated_findings(module, from_rule) if f.owner == "_hidden"]


def test_a_helper_reached_from_a_pre_refactor_side_of_another_module_only_is_not_excused() -> None:
    """Property: the reading is by module, so an unseeded call in a helper that no function of its own module calls is a finding even when a pre-refactor side of another module is its only caller.

    Class: the rule's own words, "reached only from such a function in the same module". Why: reaching across modules would excuse every public helper that a legacy side happens to import.
    Kills: a reachability computed over the population instead of the module.
    Second implementation: the same helper reached from a decorated function of its own module; it is excused (the test above).
    """
    helper = "def helper(vine):\n    return vine.simulate(3, num_threads=DRAW_THREADS)\n"
    user = 'from helper_module import helper\n\n@pair_side(pair="x.y", side="pre_refactor")\ndef side(vine):\n    return helper(vine)\n'
    findings, _, _ = census({"helper_module.py": helper, "user_module.py": user})
    assert [(f.module, f.owner, f.clause) for f in findings] == [("helper_module.py", "helper", SEED_CLAUSE)]


@pytest.mark.parametrize(
    ("module", "old", "new", "expected", "unused_owners"),
    [
        (
            "src/multidriver_swg/dependence_modelling/pre_refactor_models.py",
            "seeds=[LEGACY_SEED]",
            "seeds=[24]",
            {SEED_CLAUSE},
            {"legacy_draws"},
        ),
        (
            "src/multidriver_swg/dependence_modelling/pre_refactor_models.py",
            "def legacy_draws(",
            "def legacy_draws_renamed(",
            {SEED_CLAUSE},
            {"legacy_draws"},
        ),
        (
            "src/multidriver_swg/dependence_modelling/legacy_fit_tests.py",
            "return self.fitted.cdf(np.asfortranarray(np.asarray(u, dtype=float)), **kwargs)",
            "return self.fitted.cdf(np.asfortranarray(np.asarray(u, dtype=float)), seeds=[3])",
            {SEED_CLAUSE, THREAD_CLAUSE},
            {"LegacyVine.cdf"},
        ),
        (
            "src/multidriver_swg/dependence_modelling/legacy_fit_tests.py",
            "        return self.fitted.simulate(n=n, **kwargs)",
            "        self.fitted.simulate(n=n, seeds=[3])\n        return self.fitted.simulate(n=n, **kwargs)",
            {SEED_CLAUSE, THREAD_CLAUSE},
            set(),
        ),
    ],
    ids=[
        "legacy-seed-literal-changed",
        "legacy-draws-renamed",
        "vine-cdf-stops-forwarding",
        "vine-simulate-gains-a-second-call",
    ],
)
def test_an_exemption_whose_code_changed_stops_excusing_and_names_the_clauses_it_held(
    module: str, old: str, new: str, expected: set[str], unused_owners: set[str]
) -> None:
    """Property: after the code an exemption row was written for changes (the literal seed, the owner's name, the forwarding of keywords, a second call beside the forwarding one), the census reports the clauses the row excused, and the row is no longer used when its owner is gone.

    Class: each of the three real rows, mutated in the real source. Why: a row that kept excusing changed code would turn the one place the census trusts the author's reason into a hole.
    Kills: a row matched by owner and callee alone, or a shape check that reads the module rather than the call.
    Second implementation: a call that still forwards `**kwargs` beside the forwarding one is excused; only calls of another shape are findings.
    """
    source = _population()[module]
    assert old in source
    mutated = source.replace(old, new, 1)
    sources = {**_population(), module: mutated}
    findings, _, used = census(sources, EXEMPTIONS)
    assert {f.clause for f in findings} == expected, findings
    unused = {row.owner for row in EXEMPTIONS if row.module == module} - {row.owner for row in used}
    assert unused == unused_owners


@pytest.mark.parametrize(
    ("threads", "accepted"),
    [
        ("DRAW_THREADS", True),
        ("cvm.DRAW_THREADS", True),
        ("n_threads", False),
        ("cvm.FIT_THREADS", False),
        ("FIT_THREADS", False),
        ("1", False),
    ],
)
def test_num_threads_is_accepted_only_as_the_constant_by_name_and_not_as_another_name_or_a_literal(
    threads: str, accepted: bool
) -> None:
    """Property: `num_threads=` a name or an attribute is a finding unless it is `DRAW_THREADS`, bare or reached through a module; a literal `1` is a finding too.

    Class: the forms a thread count takes in a call. Why: the ruling names the constant so that one place sets the count; another constant that happens to be 1 (the fit's `FIT_THREADS`) would pass a looser check and diverge the day either changes.
    Kills: a thread clause that accepts any name, any attribute, or any value equal to one.
    Second implementation: the constant imported under its own name from another module; it is the bare form.
    """
    source = f"def f(vine, g):\n    return vine.cdf(t, seeds=vine_seeds(g), num_threads={threads})\n"
    findings, _, _ = _run(source)
    assert (findings == []) is accepted, findings
