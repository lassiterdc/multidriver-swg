"""Tests of the regular joint exceedance: the default closed-form evaluator, its admission rule and the registry.

Every artifact here is a vine built by the installed library from a stated structure and Gumbel pair copulas, so the
embedded model is real library output. The closed form is checked against a finite difference of itself and against
the exceedance counted in a large sample drawn from the same vine, which fixes the argument order of each pair.
"""

from __future__ import annotations

import json

import numpy as np
import pytest
import pyvinecopulib as pv

from multidriver_swg.dependence_modelling import JointModelArtifact
from multidriver_swg.dependence_modelling import regular_exceedance as rex
from multidriver_swg.dependence_modelling.artifact import fit_controls_record
from multidriver_swg.dependence_modelling.regular_exceedance import (
    AND,
    CLOSED_FORM_PAIR,
    OR,
    Evaluator,
    RegularExceedanceError,
    regular_joint_exceedance,
)

CONTROLS = pv.FitControlsVinecop(num_threads=1)


def _gumbel(theta: float) -> pv.Bicop:
    return pv.Bicop(pv.BicopFamily.gumbel, parameters=np.array([[theta]]))


def _artifact(statistics, vine: pv.Vinecop) -> JointModelArtifact:
    return JointModelArtifact(
        event_class="wet",
        statistics=tuple(statistics),
        fit_setting={
            "selection_criterion": "aic",
            "parametric_method": "mle",
            "tree_criterion": "tau",
            "select_trunc_lvl": False,
        },
        fit_controls=fit_controls_record(CONTROLS),
        fit_threads=1,
        model=json.loads(vine.to_json()),
    )


def _pair():
    vine = pv.Vinecop.from_structure(structure=pv.DVineStructure([1, 2]), pair_copulas=[[_gumbel(3.0)]])
    return _artifact(("A", "B"), vine)


def _d_vine():
    """A-B and B-C are first-tree edges with unequal strength; A-C is conditional on B."""
    structure = pv.DVineStructure([1, 2, 3])
    pair_copulas = [[_gumbel(4.0), _gumbel(1.5)], [_gumbel(1.2)]]
    vine = pv.Vinecop.from_structure(structure=structure, pair_copulas=pair_copulas)
    return _artifact(("A", "B", "C"), vine), vine


def _counted(vine: pv.Vinecop, columns, kind, u):
    sample = vine.simulate(400_000, seeds=[1, 2, 3])
    above = sample[:, columns] > np.asarray(u)
    return float((above.all(axis=1) if kind == AND else above.any(axis=1)).mean())


@pytest.mark.parametrize("kind", [AND, OR])
def test_g_and_the_gradient_of_a_fitted_gumbel_pair_match_a_finite_difference(kind):
    artifact = _pair()
    u = np.array([0.7, 0.4])
    g, gradient = regular_joint_exceedance(artifact, ("A", "B"), kind, u)
    step = 1e-6
    for i in range(2):
        up, down = u.copy(), u.copy()
        up[i] += step
        down[i] -= step
        slope = (
            regular_joint_exceedance(artifact, ("A", "B"), kind, up)[0]
            - regular_joint_exceedance(artifact, ("A", "B"), kind, down)[0]
        ) / (2 * step)
        assert gradient[i] == pytest.approx(slope, abs=1e-7)
    assert 0.0 < g < 1.0


def test_and_and_or_are_complements_of_one_another_through_the_marginals():
    artifact = _pair()
    u = [0.7, 0.4]
    g_and, _ = regular_joint_exceedance(artifact, ("A", "B"), AND, u)
    g_or, _ = regular_joint_exceedance(artifact, ("A", "B"), OR, u)
    # P(A > a or B > b) = P(A > a) + P(B > b) - P(A > a and B > b)
    assert g_or == pytest.approx((1 - u[0]) + (1 - u[1]) - g_and, abs=1e-12)


@pytest.mark.parametrize("subset", [("A", "B"), ("B", "A"), ("B", "C"), ("C", "B")])
@pytest.mark.parametrize("kind", [AND, OR])
def test_a_first_tree_edge_of_a_vine_equals_the_exceedance_counted_in_a_sample_in_either_subset_order(subset, kind):
    artifact, vine = _d_vine()
    u = [0.6, 0.8]
    columns = [artifact.statistics.index(name) for name in subset]
    g, _ = regular_joint_exceedance(artifact, subset, kind, u)
    assert g == pytest.approx(_counted(vine, columns, kind, u), abs=4e-3)


def test_the_gradient_follows_the_order_of_the_subset_given():
    artifact, _ = _d_vine()
    _, forward = regular_joint_exceedance(artifact, ("A", "B"), AND, [0.6, 0.8])
    _, reverse = regular_joint_exceedance(artifact, ("B", "A"), AND, [0.8, 0.6])
    assert reverse == pytest.approx(forward[::-1])


def test_a_vine_a_b_c_with_a_b_a_first_tree_edge_admits_the_a_b_subset():
    artifact, _ = _d_vine()
    assert rex.select(artifact, ("A", "B")).name == CLOSED_FORM_PAIR


@pytest.mark.parametrize(
    "structure",
    [
        pv.DVineStructure([3, 1, 2]),
        pv.DVineStructure([2, 3, 1]),
        pv.CVineStructure([2, 1, 3]),
        pv.CVineStructure([3, 1, 2]),
    ],
    ids=["d312", "d231", "c213", "c312"],
)
@pytest.mark.parametrize("kind", [AND, OR])
def test_an_asymmetric_pair_copula_in_a_permuted_vine_matches_the_sample_in_either_subset_order(structure, kind):
    """Gumbel is exchangeable, so only an asymmetric family and a non-identity variable order fix the argument order."""
    tawn = pv.Bicop(pv.BicopFamily.tawn, parameters=np.array([[0.8], [0.3], [4.0]]))
    vine = pv.Vinecop.from_structure(structure=structure, pair_copulas=[[tawn, tawn], [_gumbel(1.5)]])
    artifact = _artifact(("A", "B", "C"), vine)
    u = [0.3, 0.8]
    sample = vine.simulate(200_000, seeds=[1, 2, 3])
    checked = 0
    for subset in [("A", "B"), ("B", "A"), ("B", "C"), ("C", "B"), ("A", "C"), ("C", "A")]:
        if not rex.CLOSED_FORM_PAIR_EVALUATOR.admits(artifact, subset):
            continue
        columns = [artifact.statistics.index(name) for name in subset]
        above = sample[:, columns] > np.asarray(u)
        counted = float((above.all(axis=1) if kind == AND else above.any(axis=1)).mean())
        g, gradient = regular_joint_exceedance(artifact, subset, kind, u)
        assert g == pytest.approx(counted, abs=6e-3)
        for i in range(2):
            up, down = list(u), list(u)
            up[i] += 1e-6
            down[i] -= 1e-6
            slope = (
                regular_joint_exceedance(artifact, subset, kind, up)[0]
                - regular_joint_exceedance(artifact, subset, kind, down)[0]
            ) / 2e-6
            assert gradient[i] == pytest.approx(slope, abs=1e-6)
        checked += 1
    assert checked == 4, "a three-statistic vine has two first-tree edges, each asked in both orders"


def test_a_three_statistic_subset_no_evaluator_admits_is_refused_by_name():
    artifact, _ = _d_vine()
    with pytest.raises(RegularExceedanceError, match=r"no registered evaluator admits.*\['A', 'B', 'C'\]"):
        regular_joint_exceedance(artifact, ("A", "B", "C"), AND, [0.5, 0.5, 0.5])


def test_a_pair_that_is_not_a_first_tree_edge_is_refused_and_never_counted_from_a_sample():
    artifact, _ = _d_vine()
    with pytest.raises(RegularExceedanceError, match=r"no registered evaluator admits.*\['A', 'C'\]"):
        regular_joint_exceedance(artifact, ("A", "C"), AND, [0.5, 0.5])


@pytest.mark.parametrize("subset", [("A",), ("A", "A"), ("A", "Z")])
def test_a_subset_that_is_not_two_distinct_statistics_of_the_artifact_is_not_admitted(subset):
    artifact, _ = _d_vine()
    with pytest.raises(RegularExceedanceError, match="no registered evaluator admits"):
        regular_joint_exceedance(artifact, subset, AND, [0.5] * len(subset))


@pytest.mark.parametrize("u", [[0.0, 0.5], [0.5, 1.0], [0.5], [0.2, 0.3, 0.4]])
def test_levels_outside_the_open_unit_interval_or_of_the_wrong_length_are_refused(u):
    with pytest.raises(RegularExceedanceError, match=r"strictly inside \(0, 1\)|levels for"):
        regular_joint_exceedance(_pair(), ("A", "B"), AND, u)


def test_a_kind_other_than_and_or_is_refused_by_name():
    with pytest.raises(RegularExceedanceError, match="XOR"):
        regular_joint_exceedance(_pair(), ("A", "B"), "XOR", [0.5, 0.5])


def test_a_vine_truncated_at_level_zero_has_independent_pairs_and_the_product_is_returned():
    vine = pv.Vinecop.from_structure(
        structure=pv.DVineStructure([1, 2, 3]), pair_copulas=[[_gumbel(4.0), _gumbel(1.5)], [_gumbel(1.2)]]
    )
    vine.truncate(0)
    artifact = _artifact(("A", "B", "C"), vine)
    g, gradient = regular_joint_exceedance(artifact, ("A", "B"), AND, [0.6, 0.8])
    assert g == pytest.approx(0.4 * 0.2)
    assert gradient == pytest.approx([0.8 - 1.0, 0.6 - 1.0])


class _Probe:
    """A test evaluator registered through the contract: it admits any subset and records what it was handed."""

    def __init__(self):
        self.calls = []

    def evaluator(self, name="probe", admits=lambda artifact, subset: True):
        def evaluate(artifact, subset, kind, u):
            self.calls.append((tuple(subset), kind, tuple(u)))
            return 0.25, np.zeros(len(subset))

        return Evaluator(name=name, admits=admits, error_bound=1e-3, evaluate=evaluate)


@pytest.fixture
def probe():
    state = _Probe()
    yield state
    for name in rex.registered():
        if name != CLOSED_FORM_PAIR:
            rex.unregister(name)


def test_a_test_evaluator_registered_through_the_contract_is_selectable_by_name(probe):
    rex.register(probe.evaluator())
    artifact, _ = _d_vine()
    g, _ = regular_joint_exceedance(artifact, ("A", "B", "C"), OR, [0.5, 0.5, 0.5], evaluator="probe")
    assert g == 0.25
    assert probe.calls == [(("A", "B", "C"), OR, (0.5, 0.5, 0.5))]


def test_the_default_is_tried_first_so_a_later_evaluator_serves_only_what_it_does_not_admit(probe):
    rex.register(probe.evaluator())
    artifact, _ = _d_vine()
    assert rex.registered() == (CLOSED_FORM_PAIR, "probe")
    assert rex.select(artifact, ("A", "B")).name == CLOSED_FORM_PAIR
    assert rex.select(artifact, ("A", "B", "C")).name == "probe"
    regular_joint_exceedance(artifact, ("A", "B"), AND, [0.5, 0.5])
    assert probe.calls == []


def test_a_named_evaluator_that_does_not_admit_the_subset_is_refused_and_is_not_replaced_by_another(probe):
    rex.register(probe.evaluator(admits=lambda artifact, subset: False))
    artifact, _ = _d_vine()
    with pytest.raises(RegularExceedanceError, match="'probe' does not admit"):
        regular_joint_exceedance(artifact, ("A", "B"), AND, [0.5, 0.5], evaluator="probe")
    with pytest.raises(RegularExceedanceError, match="no evaluator named 'missing'"):
        regular_joint_exceedance(artifact, ("A", "B"), AND, [0.5, 0.5], evaluator="missing")


def test_the_registry_refuses_a_held_name_an_invalid_bound_and_the_removal_of_the_default(probe):
    rex.register(probe.evaluator())
    with pytest.raises(RegularExceedanceError, match="already registered"):
        rex.register(probe.evaluator())
    with pytest.raises(RegularExceedanceError, match="error_bound"):
        rex.register(Evaluator("bad", lambda a, s: True, -1.0, lambda a, s, k, u: (0.0, np.zeros(1))))
    with pytest.raises(RegularExceedanceError, match="cannot be unregistered"):
        rex.unregister(CLOSED_FORM_PAIR)
    assert rex.registered() == (CLOSED_FORM_PAIR, "probe")
    rex.unregister("probe")
    with pytest.raises(RegularExceedanceError, match="no evaluator named 'probe'"):
        rex.unregister("probe")
