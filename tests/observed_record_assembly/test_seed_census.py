"""The seed census: every random draw of the observed-record-assembly package is a method of the Generator the caller handed over.

THE RULE. Over every module of `src/multidriver_swg/observed_record_assembly/`, read as syntax:

1. A call into numpy's random module, however numpy was imported, is a draw outside a Generator method (the scan of
   `tests/test_seed_contract.py`).
2. A call that builds a source of randomness (`default_rng`, `RandomState`, `SeedSequence`, `seed`) is a draw outside a
   Generator method: the package holds no seed, and the run's seed reaches it through the Generator it is given.
3. A library draw that takes its own seed (pandas `.sample`, scipy `.rvs`) is a draw outside a Generator method.
4. A Generator method call (`integers`, `choice`, `normal` and the like) is made on the function's required `rng`
   parameter, or on a child Generator that function took from `rng.spawn(...)`; a draw on any other name is a generator
   the caller never handed over.

And every function of the package that takes a parameter named `rng` passes `require_seed`: it names the parameter and
gives it no default.

Not established: that a draw reached through an alias (`draw = rng.integers`) or `getattr` is seeded. A call of a method
name is what the census reads, so it is a floor under the package's convention and not a proof about every draw.
"""

from __future__ import annotations

import ast
import importlib
import inspect
import pkgutil
from pathlib import Path

import pytest

import multidriver_swg.observed_record_assembly as package
from multidriver_swg.run_configuration.seed_contract import require_seed
from tests.test_seed_contract import _dotted, _draw_call_lines

PACKAGE_DIRECTORY = Path(package.__file__ or "").parent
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
GENERATOR_NAME = "rng"


def _required_parameters(function: ast.FunctionDef | ast.AsyncFunctionDef) -> set[str]:
    """The names of the parameters a caller must pass: those with no default."""
    arguments = function.args
    positional = [argument.arg for argument in (*arguments.posonlyargs, *arguments.args)]
    defaulted = set(positional[len(positional) - len(arguments.defaults) :])
    required = set(positional) - defaulted
    required |= {a.arg for a, d in zip(arguments.kwonlyargs, arguments.kw_defaults, strict=True) if d is None}
    return required


def _children_of_rng(function: ast.FunctionDef | ast.AsyncFunctionDef) -> set[str]:
    """The names `function` binds from `rng.spawn(...)`: the child Generators it draws from."""
    names: set[str] = set()
    pending: list[ast.AST] = list(function.body)
    while pending:
        node = pending.pop()
        if isinstance(node, ast.FunctionDef | ast.AsyncFunctionDef | ast.ClassDef | ast.Lambda):
            continue
        pending.extend(ast.iter_child_nodes(node))
        if (
            isinstance(node, ast.Assign)
            and isinstance(node.value, ast.Call)
            and _dotted(node.value.func) == f"{GENERATOR_NAME}.spawn"
        ):
            for target in node.targets:
                names |= {leaf.id for leaf in ast.walk(target) if isinstance(leaf, ast.Name)}
    return names


def census(source: str) -> list[str]:
    """The draws of `source` that are not a method of the handed-over Generator, each as one line naming where and what."""
    tree = ast.parse(source)
    findings = [f"line {line}: a call into numpy's random module" for line in _draw_call_lines(source)]
    pending: list[tuple[ast.AST, set[str]]] = [(tree, set())]
    while pending:
        node, legitimate = pending.pop()
        if isinstance(node, ast.FunctionDef | ast.AsyncFunctionDef):
            names = {GENERATOR_NAME} & _required_parameters(node)
            if names:
                names |= _children_of_rng(node)
            pending.extend((child, names if child in node.body else legitimate) for child in ast.iter_child_nodes(node))
            continue
        pending.extend((child, legitimate) for child in ast.iter_child_nodes(node))
        if not isinstance(node, ast.Call):
            continue
        callee = node.func
        name = callee.attr if isinstance(callee, ast.Attribute) else callee.id if isinstance(callee, ast.Name) else ""
        if name in CONSTRUCTORS:
            findings.append(f"line {node.lineno}: {name}() builds a source of randomness")
        elif isinstance(callee, ast.Attribute) and name in LIBRARY_DRAWS:
            findings.append(f"line {node.lineno}: .{name}() draws with the library's own seed")
        elif isinstance(callee, ast.Attribute) and name in GENERATOR_METHODS:
            receiver = callee.value
            if not (isinstance(receiver, ast.Name) and receiver.id in legitimate):
                findings.append(f"line {node.lineno}: .{name}() is drawn on {ast.unparse(receiver)}")
    return findings


def _modules() -> dict[str, str]:
    """Every module of the package, by dotted name, with its source."""
    return {
        f"{package.__name__}.{info.name}": (PACKAGE_DIRECTORY / f"{info.name}.py").read_text(encoding="utf-8")
        for info in pkgutil.iter_modules([str(PACKAGE_DIRECTORY)])
    }


@pytest.mark.parametrize(
    ("source", "found"),
    [
        pytest.param("import numpy as np\n\n\ndef f(rng):\n    return np.random.normal()\n", True, id="global-state"),
        pytest.param("def f(rng):\n    return default_rng(1).integers(0, 3)\n", True, id="built-generator"),
        pytest.param("def f(frame, rng):\n    return frame.sample(n=3)\n", True, id="library-sample"),
        pytest.param("result = pd.Series([1, 2]).sample(n=1)\n", True, id="module-sample"),
        pytest.param("async def f(frame):\n    return frame.sample(n=1)\n", True, id="async-sample"),
        pytest.param("async def f(rng):\n    return rng.integers(0, 3)\n", False, id="async-handed-over-generator"),
        pytest.param("def f(x):\n    generator = make()\n    return generator.integers(0, 3)\n", True, id="other-name"),
        pytest.param("def f(x, rng=None):\n    return rng.integers(0, 3)\n", True, id="optional-generator"),
        pytest.param("def f(rng):\n    return rng.integers(0, 3)\n", False, id="the-handed-over-generator"),
        pytest.param(
            "def f(rng):\n    a, b = rng.spawn(2)\n    return a.integers(0, 3), b.integers(0, 3)\n",
            False,
            id="spawned-children",
        ),
    ],
)
def test_the_census_reads_each_way_to_draw_outside_the_handed_over_generator(source: str, found: bool) -> None:
    """Each construct below is a finding or is not, as its name says.

    Class: global state, a built generator, a library draw, a draw on another name and an optional generator, against the
    required `rng` and the children it spawns.
    Killed by: a census that reads only method names, or one that reads every draw as a finding.
    Second correct implementation: any engine that reaches the same verdicts.
    """
    assert bool(census(source)) is found


def test_no_module_of_the_package_draws_outside_the_generator_it_was_given() -> None:
    """The package holds zero draw sites that are not a method of the handed-over Generator (DR-4).

    Class: every module of `observed_record_assembly`, read as syntax.
    Killed by: a module that builds its own generator, draws through numpy's global state or resamples with pandas.
    Second correct implementation: the same draws through any call the rule allows.
    """
    modules = _modules()
    assert "multidriver_swg.observed_record_assembly.pooling_licence" in modules
    assert {name: found for name, source in modules.items() if (found := census(source))} == {}


def test_every_function_taking_a_generator_passes_the_seed_contract() -> None:
    """Every function of the package with a parameter named `rng` names it with no default, and at least one such function exists.

    Class: the functions of every module of the package.
    Killed by: a stochastic function whose generator is optional, which would draw unseeded when a caller omits it.
    Second correct implementation: the generator as a required keyword-only or positional parameter.
    """
    functions = []
    for name in _modules():
        module = importlib.import_module(name)
        for _, function in inspect.getmembers(module, inspect.isfunction):
            if function.__module__ == name and "rng" in inspect.signature(function).parameters:
                functions.append(function)
    assert functions, "the package holds no function that takes a generator, so the census read nothing"
    for function in functions:
        require_seed(function)
