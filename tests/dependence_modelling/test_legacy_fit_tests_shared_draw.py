"""The legacy copula-sampling function has one body in the package, and the fit-check units call that one.

`legacy_draw.simulate_from_copula` is the pre-refactor side of the pair `dependence-modelling.simulate-from-copula`.
`legacy_fit_tests` imports it instead of keeping a copy, so its four callers draw through the registered side, and
no ledger fingerprint closure names a second body.
"""

from __future__ import annotations

import ast
import inspect
import tomllib
from pathlib import Path

import numpy as np
import pandas as pd

from multidriver_swg.dependence_modelling import legacy_draw, legacy_fit_tests
from tests.correspondence.pair_scan import closure

ROOT = Path(__file__).resolve().parents[2]
PACKAGE = ROOT / "src" / "multidriver_swg"
CALLERS = {
    "evaluate_copula_fit_based_on_comparing_kendalltaus_for_each_variable_pair",
    "evaluate_copula_fit_based_on_comparing_simulated_marginals_with_obervations",
    "compare_emp_cvm_criterion_to_dist_from_copula_sims",
    "create_vinecop_gof_plots",
}
SHARED = "multidriver_swg.dependence_modelling.legacy_fit_tests:simulate_from_copula"


def _body(function: ast.FunctionDef) -> str:
    statements = function.body[1:] if isinstance(function.body[0], ast.Expr) else function.body
    return ast.dump(ast.Module(body=statements, type_ignores=[]))


def test_the_fit_checks_module_holds_no_second_body_of_the_sampling_function():
    """Property: `legacy_fit_tests.simulate_from_copula` is the registered function, and no top-level function of the module has its name or its parsed body.

    Class: the module's own source, so a copy kept under another name is refused too.
    Why it is required: two bodies of one legacy function would each need to be kept equal to the legacy code and the ledger would fingerprint whichever the closure reached.
    Killed by: restoring the copy, or keeping one under a new name.
    """
    assert legacy_fit_tests.simulate_from_copula is legacy_draw.simulate_from_copula
    shared = ast.parse(inspect.getsource(legacy_draw.simulate_from_copula)).body[0]
    module = ast.parse(inspect.getsource(legacy_fit_tests))
    duplicates = [
        node.name
        for node in module.body
        if isinstance(node, ast.FunctionDef) and (node.name == shared.name or _body(node) == _body(shared))
    ]
    assert duplicates == []


def test_each_caller_reaches_the_sampling_function_through_the_module_name():
    """Property: exactly the four fit-check functions call `simulate_from_copula`, by the module-level name the import binds.

    Class: the module's syntax tree.
    Why it is required: a caller that drew with an inlined draw would leave the registered side unused by that unit and the pair's fingerprint blind to it.
    Killed by: a caller replacing the call with its own draw, or the import being dropped.
    """
    module = ast.parse(inspect.getsource(legacy_fit_tests))
    callers = {
        node.name
        for node in module.body
        if isinstance(node, ast.FunctionDef)
        and any(
            isinstance(call, ast.Call) and isinstance(call.func, ast.Name) and call.func.id == "simulate_from_copula"
            for call in ast.walk(node)
        )
    }
    assert callers == CALLERS
    imports = [
        node
        for node in module.body
        if isinstance(node, ast.ImportFrom)
        and node.module == "multidriver_swg.dependence_modelling.legacy_draw"
        and any(alias.name == "simulate_from_copula" and alias.asname is None for alias in node.names)
    ]
    assert len(imports) == 1


class _Copula:
    """A copula that records the keyword arguments of the library calls the legacy unit makes."""

    def __init__(self):
        self.simulate_calls = []
        self.cdf_calls = []

    def simulate(self, n, **kwargs):
        self.simulate_calls.append((n, kwargs))
        return np.full((n, 2), 0.5)

    def cdf(self, u, **kwargs):
        self.cdf_calls.append(kwargs)
        return np.full(len(u), 0.5)


def test_the_monte_carlo_test_draws_through_the_registered_side_on_one_thread_with_no_seed():
    """Property: the legacy Monte Carlo test draws each simulated table with one call that names one thread and no seeds, as the registered side does.

    Class: one caller of the sampling function, run to a result on a recording copula.
    Why it is required: the draw is the one place the legacy unit's randomness enters, so a caller whose draw changed its seeds or its thread count moves the unit's result with no failing line.
    Killed by: a caller drawing through a body that names seeds or a different thread count.
    """
    observations = pd.DataFrame({"a": [0.1, 0.4, 0.7, 0.9], "b": [0.2, 0.3, 0.8, 0.6]})
    copula = _Copula()

    legacy_fit_tests.compare_emp_cvm_criterion_to_dist_from_copula_sims(3, observations, copula, 0.05)

    assert copula.simulate_calls == [(4, {"num_threads": 1})] * 3


def test_no_ledger_fingerprint_closure_names_a_second_sampling_body_and_each_matches_its_entry():
    """Property: for every pair entry, the closure of each side (computed as the divergence check computes it) neither names the removed copy nor differs from the entry's fingerprint.

    Class: the ledger's own pair entries read from the tree, so the rule holds whichever order a sibling chunk that also writes the ledger lands in.
    Why it is required: a closure that still reached a second body, or a fingerprint left from before the consolidation, would let the ledger describe code the pair does not run.
    Killed by: restoring the copy (two entries then name it), or leaving an entry's fingerprint at its earlier value.
    """
    ledger = tomllib.loads((PACKAGE / "divergence_ledger.toml").read_text(encoding="utf-8"))
    naming, differing = [], []
    for pair in ledger["pair"]:
        for side in ("pre_refactor", "current"):
            module, function = pair[side]["function"].split(":")
            relative = Path(module.replace(".", "/") + ".py")
            path = ROOT / "src" / relative if (ROOT / "src" / relative).exists() else ROOT / relative
            found = closure(path, function, PACKAGE)
            if SHARED in found.functions:
                naming.append((pair["id"], side))
            if found.combined != pair[side]["combined"]:
                differing.append((pair["id"], side))
    assert naming == []
    assert differing == []
