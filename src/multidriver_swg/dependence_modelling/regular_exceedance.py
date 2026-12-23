"""The regular joint exceedance of a fitted copula: a registry of evaluators and the one function that selects among them.

A REGULAR JOINT EXCEEDANCE is the probability, computed from the fitted copula alone and with no sample drawn, that every
statistic of a subset exceeds its level (`AND`) or that at least one does (`OR`). The levels are marginal probabilities:
`u[i]` is the non-exceedance probability of the subset's i-th statistic, so the evaluator never sees a marginal fit.
Alongside the probability `g`, an evaluator returns the gradient of `g` with respect to `u`, which is what a caller
placing a vector at a target probability needs. This module is not `query.exceedance`: that function counts events in a
sample and stays the benchmark this one is compared with. Nothing here falls back to it.

THE REGISTRY. An `Evaluator` declares its `name`, an `admits(artifact, subset)` predicate, an `error_bound` (the largest
absolute error in `g` the evaluator can contribute, 0.0 for a closed form) and `evaluate(artifact, subset, kind, u)`,
which returns `(g, gradient)`. `register` adds an evaluator to the end of the registry and refuses a name already held.
`regular_joint_exceedance` takes the first registered evaluator that admits the subset, or the one named by the caller
when it admits the subset, and refuses by name when none does. A further evaluator, such as numerical integration,
registers beside the default with no change outside this registry.

THE DEFAULT, `closed_form_pair`, admits a two-statistic subset that is a first-tree edge of the artifact's vine, which is
the whole vine when it is bivariate. The pair of a first-tree edge is unconditional, so its copula is the joint
distribution of the two statistics and
    AND: g = 1 - u_a - u_b + C(u_a, u_b)            gradient = (h1 - 1, h2 - 1)
    OR:  g = 1 - C(u_a, u_b)                        gradient = (-h1, -h2)
with `C` the pair copula's CDF and `h1`, `h2` its h-functions, the partial derivatives of `C` with respect to its first
and second argument. The library names the variables of the first-tree edge `e` as `order[e]` and
`struct_array(0, e)` (both counted from one), in that argument order; the order is measured against sampled data in
the tests, not assumed. A vine truncated at level zero has independent pairs, and the evaluator then uses the product.
"""

from __future__ import annotations

from collections.abc import Callable, Sequence
from dataclasses import dataclass

import numpy as np
import pyvinecopulib as pv

from multidriver_swg.dependence_modelling.artifact import JointModelArtifact

AND = "AND"
OR = "OR"
KINDS = (AND, OR)

CLOSED_FORM_PAIR = "closed_form_pair"
DRAW_THREADS = 1


class RegularExceedanceError(ValueError):
    """A regular joint exceedance that cannot be evaluated or registered, with the reason in its message."""


@dataclass(frozen=True)
class Evaluator:
    """One way of computing a regular joint exceedance, with the subsets it admits and the error it can add."""

    name: str
    admits: Callable[[JointModelArtifact, Sequence[str]], bool]
    error_bound: float
    evaluate: Callable[[JointModelArtifact, Sequence[str], str, Sequence[float]], tuple[float, np.ndarray]]


def _first_tree_pair(
    artifact: JointModelArtifact, subset: Sequence[str]
) -> tuple[pv.Vinecop, int, tuple[str, str]] | None:
    """The vine, the first-tree edge joining exactly `subset`, and that edge's variables in argument order."""
    if len(subset) != 2 or len(set(subset)) != 2 or not set(subset) <= set(artifact.statistics):
        return None
    vine = artifact.vinecop()
    names = artifact.statistics
    if vine.trunc_lvl == 0:
        # A vine truncated at level 0 holds no tree, so every pair is independent and any two statistics qualify.
        return vine, -1, (subset[0], subset[1])
    order = list(vine.order)
    for edge in range(len(names) - 1):
        first = names[order[edge] - 1]
        second = names[int(vine.structure.struct_array(0, edge, False)) - 1]
        if {first, second} == set(subset):
            return vine, edge, (first, second)
    return None


def _admits_closed_form_pair(artifact: JointModelArtifact, subset: Sequence[str]) -> bool:
    return _first_tree_pair(artifact, subset) is not None


def _levels(subset: Sequence[str], kind: str, u: Sequence[float]) -> np.ndarray:
    if kind not in KINDS:
        raise RegularExceedanceError(f"kind is {kind!r}, and the kinds are {list(KINDS)}")
    levels = np.asarray(u, dtype=float)
    if levels.shape != (len(subset),):
        raise RegularExceedanceError(f"u holds {levels.size} levels for the {len(subset)} statistics {list(subset)}")
    if not np.all((levels > 0.0) & (levels < 1.0)):
        raise RegularExceedanceError(f"u is {levels.tolist()}, and every level is a probability strictly inside (0, 1)")
    return levels


def _evaluate_closed_form_pair(
    artifact: JointModelArtifact, subset: Sequence[str], kind: str, u: Sequence[float]
) -> tuple[float, np.ndarray]:
    levels = _levels(subset, kind, u)
    found = _first_tree_pair(artifact, subset)
    if found is None:
        raise RegularExceedanceError(
            f"{CLOSED_FORM_PAIR} does not admit {list(subset)}: it is not a first-tree edge of the vine of "
            f"{list(artifact.statistics)}"
        )
    vine, edge, (first, second) = found
    copula = vine.get_pair_copula(0, edge) if vine.trunc_lvl > 0 else pv.Bicop()
    by_name = dict(zip(subset, levels, strict=True))
    point = np.array([[by_name[first], by_name[second]]])
    cdf = float(copula.cdf(point, num_threads=DRAW_THREADS)[0])
    partial = {first: float(copula.hfunc1(point)[0]), second: float(copula.hfunc2(point)[0])}
    partials = np.array([partial[name] for name in subset])
    if kind == AND:
        return 1.0 - float(levels.sum()) + cdf, partials - 1.0
    return 1.0 - cdf, -partials


CLOSED_FORM_PAIR_EVALUATOR = Evaluator(
    name=CLOSED_FORM_PAIR,
    admits=_admits_closed_form_pair,
    error_bound=0.0,
    evaluate=_evaluate_closed_form_pair,
)

_REGISTRY: dict[str, Evaluator] = {CLOSED_FORM_PAIR: CLOSED_FORM_PAIR_EVALUATOR}


def register(evaluator: Evaluator) -> None:
    """Add `evaluator` after the evaluators already registered; refuse a name that is held."""
    if not isinstance(evaluator, Evaluator):
        raise RegularExceedanceError(f"register takes an Evaluator, and was given {type(evaluator).__name__}")
    if not evaluator.name or not isinstance(evaluator.name, str):
        raise RegularExceedanceError(f"an evaluator is named by non-empty text, not {evaluator.name!r}")
    if evaluator.name in _REGISTRY:
        raise RegularExceedanceError(f"an evaluator named {evaluator.name!r} is already registered")
    if not evaluator.error_bound >= 0.0:
        raise RegularExceedanceError(f"evaluator {evaluator.name!r} declares error_bound {evaluator.error_bound!r}")
    _REGISTRY[evaluator.name] = evaluator


def unregister(name: str) -> None:
    """Remove the evaluator `name`; the default cannot be removed."""
    if name == CLOSED_FORM_PAIR:
        raise RegularExceedanceError(f"the default evaluator {CLOSED_FORM_PAIR!r} cannot be unregistered")
    if name not in _REGISTRY:
        raise RegularExceedanceError(f"no evaluator named {name!r} is registered")
    del _REGISTRY[name]


def registered() -> tuple[str, ...]:
    """The names of the registered evaluators, in the order they are tried."""
    return tuple(_REGISTRY)


def select(artifact: JointModelArtifact, subset: Sequence[str], evaluator: str | None = None) -> Evaluator:
    """The first registered evaluator that admits `subset`, or the one named `evaluator` when it admits it."""
    subset = tuple(subset)
    if evaluator is not None:
        if evaluator not in _REGISTRY:
            raise RegularExceedanceError(
                f"no evaluator named {evaluator!r} is registered; the names are {registered()}"
            )
        chosen = _REGISTRY[evaluator]
        if not chosen.admits(artifact, subset):
            raise RegularExceedanceError(f"evaluator {evaluator!r} does not admit the subset {list(subset)}")
        return chosen
    for candidate in _REGISTRY.values():
        if candidate.admits(artifact, subset):
            return candidate
    raise RegularExceedanceError(
        f"no registered evaluator admits the subset {list(subset)} of the {len(artifact.statistics)} statistics "
        f"{list(artifact.statistics)} of class {artifact.event_class!r}; the evaluators tried are {registered()}"
    )


def regular_joint_exceedance(
    artifact: JointModelArtifact,
    subset: Sequence[str],
    kind: str,
    u: Sequence[float],
    *,
    evaluator: str | None = None,
) -> tuple[float, np.ndarray]:
    """`(g, gradient)` of the joint exceedance of `subset` at the marginal levels `u`, for `kind` AND or OR.

    The evaluator is the first registered one that admits `subset`, or the one `evaluator` names. `gradient` is
    ordered as `subset`. A subset no evaluator admits is refused by name.
    """
    subset = tuple(subset)
    return select(artifact, subset, evaluator).evaluate(artifact, subset, kind, u)


__all__ = [
    "AND",
    "CLOSED_FORM_PAIR",
    "KINDS",
    "OR",
    "Evaluator",
    "RegularExceedanceError",
    "regular_joint_exceedance",
    "register",
    "registered",
    "select",
    "unregister",
]
