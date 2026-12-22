"""Tests of the occurrence-conversion registry (DR-3) and the forward joint-exceedance function.

The registry is checked through its default routes first (`poisson_annual`, `fixed_annual_count`), then every
registered route, then a test route registered through the contract alone (DR-12, T-15). The forward function is
checked against the regular joint exceedance it dispatches to.
"""

from __future__ import annotations

import json
import math
from types import MappingProxyType

import numpy as np
import pytest
import pyvinecopulib as pv

from multidriver_swg.dependence_modelling import JointModelArtifact
from multidriver_swg.dependence_modelling import regular_exceedance as rex
from multidriver_swg.dependence_modelling.artifact import fit_controls_record
from multidriver_swg.event_frequency_assessment import conversions, multivariate
from multidriver_swg.event_frequency_assessment.conversions import (
    AVERAGE_RECURRENCE,
    FIXED_ANNUAL_COUNT,
    POISSON_ANNUAL,
    Conversion,
    ConversionError,
)
from multidriver_swg.event_frequency_assessment.multivariate import (
    MultivariateError,
    annual_period,
    joint_exceedance_probability,
)
from multidriver_swg.run_configuration.routes import RouteEntry

GRID = [(p, lam) for p in (0.001, 0.01, 0.05, 0.2, 0.5) for lam in (0.5, 1.0, 2.5, 8.0)]


def _former_annual_period(probability: float, rate: float) -> float:
    """The annual_period of multivariate.py as it stood before DR-3 moved it into the registry."""
    denominator = -math.expm1(-float(rate) * float(probability))
    if denominator <= 0.0:
        return math.inf
    return 1.0 / denominator


def _artifact() -> JointModelArtifact:
    gumbel = pv.Bicop(pv.BicopFamily.gumbel, parameters=np.array([[3.0]]))
    vine = pv.Vinecop.from_structure(structure=pv.DVineStructure([1, 2]), pair_copulas=[[gumbel]])
    return JointModelArtifact(
        event_class="wet",
        statistics=("A", "B"),
        fit_setting={
            "selection_criterion": "aic",
            "parametric_method": "mle",
            "tree_criterion": "tau",
            "select_trunc_lvl": False,
        },
        fit_controls=fit_controls_record(pv.FitControlsVinecop(num_threads=1)),
        fit_threads=1,
        model=json.loads(vine.to_json()),
    )


def test_poisson_annual_forward_equals_the_former_annual_period_at_twenty_grid_points() -> None:
    assert len(GRID) == 20
    for probability, rate in GRID:
        assert conversions.forward(POISSON_ANNUAL, probability, rate) == _former_annual_period(probability, rate)
        assert annual_period(probability, rate) == _former_annual_period(probability, rate)


def test_poisson_annual_inverse_round_trips_to_1e_12() -> None:
    for probability, rate in GRID:
        period = conversions.forward(POISSON_ANNUAL, probability, rate)
        recovered = conversions.inverse(POISSON_ANNUAL, period, rate)
        assert recovered == pytest.approx(probability, rel=1e-12, abs=1e-12)
        assert conversions.forward(POISSON_ANNUAL, recovered, rate) == pytest.approx(period, rel=1e-12)


def test_poisson_annual_reads_two_point_five_four_years_at_rate_times_probability_one_half() -> None:
    assert conversions.forward(POISSON_ANNUAL, 0.25, 2.0) == pytest.approx(2.541494, rel=1e-6)
    assert conversions.forward(POISSON_ANNUAL, 0.0, 2.0) == math.inf


def test_fixed_annual_count_forward_is_the_closed_form_and_its_inverse_round_trips() -> None:
    assert conversions.forward(FIXED_ANNUAL_COUNT, 0.1, 3) == pytest.approx(1.0 / (1.0 - 0.9**3), rel=1e-14)
    assert conversions.forward(FIXED_ANNUAL_COUNT, 0.1, 1) == pytest.approx(10.0, rel=1e-14)
    assert conversions.forward(FIXED_ANNUAL_COUNT, 0.0, 3) == math.inf
    assert conversions.forward(FIXED_ANNUAL_COUNT, 1.0, 3) == 1.0
    for probability in (0.001, 0.02, 0.3):
        for count in (1, 2, 12):
            period = conversions.forward(FIXED_ANNUAL_COUNT, probability, count)
            assert conversions.inverse(FIXED_ANNUAL_COUNT, period, count) == pytest.approx(probability, rel=1e-12)


@pytest.mark.parametrize(
    ("period", "rate", "fragment"),
    [
        (10.0, 0.0, "event rate"),
        (10.0, -1.0, "event rate"),
        (1.0, 2.0, "return period"),
        (0.5, 2.0, "return period"),
        (math.inf, 2.0, "return period"),
        (1.5, 0.3, "strictly inside"),
    ],
)
def test_the_poisson_inverse_refuses_a_bad_rate_a_bad_period_and_a_probability_outside_zero_one_by_name(
    period: float, rate: float, fragment: str
) -> None:
    # (1.5, 0.3) gives p* = -log(1/3)/0.3 > 1: refused, and never clipped to the endpoint 1.
    with pytest.raises(ConversionError, match=fragment):
        conversions.inverse(POISSON_ANNUAL, period, rate)


@pytest.mark.parametrize(
    ("period", "count"),
    [(1.0, 3), (10.0, 0), (10.0, 2.5), (10.0, -1), (10.0, math.inf), (10.0, math.nan), (10.0, 10**400)],
)
def test_the_fixed_count_inverse_refuses_a_bad_period_and_a_bad_count_by_name(period: float, count: float) -> None:
    with pytest.raises(ConversionError):
        conversions.inverse(FIXED_ANNUAL_COUNT, period, count)


@pytest.mark.parametrize("count", [math.inf, -math.inf, math.nan, 10**400])
def test_a_non_finite_count_is_refused_naming_the_count_by_both_directions(count: float) -> None:
    with pytest.raises(ConversionError, match="annual event count"):
        conversions.forward(FIXED_ANNUAL_COUNT, 0.1, count)
    with pytest.raises(ConversionError, match="annual event count"):
        conversions.inverse(FIXED_ANNUAL_COUNT, 10.0, count)


@pytest.mark.parametrize("rate", [math.inf, math.nan, 10**400])
def test_a_non_finite_rate_is_refused_naming_the_rate_by_both_directions(rate: float) -> None:
    with pytest.raises(ConversionError, match="event rate"):
        conversions.forward(POISSON_ANNUAL, 0.1, rate)
    with pytest.raises(ConversionError, match="event rate"):
        conversions.inverse(POISSON_ANNUAL, 10.0, rate)


def test_average_recurrence_with_poisson_annual_is_refused_by_name_and_fixed_count_admits_it() -> None:
    with pytest.raises(ConversionError, match=f"{POISSON_ANNUAL}.*{AVERAGE_RECURRENCE}"):
        conversions.forward(POISSON_ANNUAL, 0.1, 2.0, target=AVERAGE_RECURRENCE)
    with pytest.raises(ConversionError, match=AVERAGE_RECURRENCE):
        conversions.inverse(POISSON_ANNUAL, 10.0, 2.0, target=AVERAGE_RECURRENCE)
    assert conversions.forward(FIXED_ANNUAL_COUNT, 0.1, 2, target=AVERAGE_RECURRENCE) > 1.0


def test_an_unknown_conversion_is_refused_naming_the_registered_names() -> None:
    with pytest.raises(ConversionError, match="no conversion named 'nope'.*poisson_annual"):
        conversions.conversion("nope")


def test_a_test_conversion_registers_through_the_contract_and_touches_no_other_module() -> None:
    entry = Conversion(
        name="test_reciprocal",
        inputs=("scale",),
        forward=lambda p, scale: 1.0 / p / scale,
        inverse=lambda t, scale: 1.0 / t / scale,
        domain="p in (0, 1]",
        check=float,
    )
    conversions.register(entry)
    try:
        assert "test_reciprocal" in conversions.registered()
        assert conversions.forward("test_reciprocal", 0.25, 2.0) == 2.0
        assert conversions.inverse("test_reciprocal", 2.0, 2.0) == 0.25
        with pytest.raises(ConversionError, match="already registered"):
            conversions.register(entry)
    finally:
        conversions.unregister("test_reciprocal")
    assert "test_reciprocal" not in conversions.registered()


def test_registration_refuses_an_incomplete_declaration_and_the_shipped_entries_stay() -> None:
    base = {"forward": lambda p, s: p, "inverse": lambda t, s: t, "domain": "d", "check": float}
    with pytest.raises(ConversionError, match="error_bound"):
        conversions.register(Conversion(name="bad_bound", inputs=("rate",), error_bound=-1.0, **base))  # type: ignore[arg-type]
    with pytest.raises(ConversionError, match="inputs"):
        conversions.register(Conversion(name="bad_inputs", inputs=(), **base))  # type: ignore[arg-type]
    with pytest.raises(ConversionError, match="cannot be unregistered"):
        conversions.unregister(POISSON_ANNUAL)
    assert {POISSON_ANNUAL, FIXED_ANNUAL_COUNT} <= set(conversions.registered())
    assert "bad_bound" not in conversions.registered() and "bad_inputs" not in conversions.registered()


def test_the_forward_function_routes_to_the_regular_joint_exceedance_and_annualises_through_the_conversion() -> None:
    artifact = _artifact()
    u = [0.7, 0.4]
    for kind in (rex.AND, rex.OR):
        direct, gradient = rex.regular_joint_exceedance(artifact, ("A", "B"), kind, u)
        result = joint_exceedance_probability(artifact, ("A", "B"), kind, u, conversion=POISSON_ANNUAL, scale=2.5)
        assert result.probability == direct
        np.testing.assert_array_equal(result.gradient, gradient)
        assert result.period == pytest.approx(_former_annual_period(direct, 2.5), rel=1e-14)
        counted = joint_exceedance_probability(
            artifact, ("A", "B"), kind, {"B": 0.4, "A": 0.7}, conversion=FIXED_ANNUAL_COUNT, scale=3
        )
        assert counted.probability == direct
        assert counted.period == pytest.approx(1.0 / (1.0 - (1.0 - direct) ** 3), rel=1e-12)
    assert joint_exceedance_probability(artifact, ("A", "B"), rex.AND, u).period is None


def test_the_forward_function_refuses_a_target_a_route_and_a_missing_scale_by_name() -> None:
    artifact = _artifact()
    with pytest.raises(MultivariateError, match=f"{POISSON_ANNUAL}.*{AVERAGE_RECURRENCE}"):
        joint_exceedance_probability(
            artifact, ("A", "B"), rex.AND, [0.7, 0.4], conversion=POISSON_ANNUAL, scale=2.0, target=AVERAGE_RECURRENCE
        )
    with pytest.raises(MultivariateError, match="no_such_route"):
        joint_exceedance_probability(artifact, ("A", "B"), rex.AND, [0.7, 0.4], route="no_such_route")
    with pytest.raises(MultivariateError, match="needs its rate"):
        joint_exceedance_probability(artifact, ("A", "B"), rex.AND, [0.7, 0.4], conversion=POISSON_ANNUAL)
    with pytest.raises(MultivariateError, match="no conversion"):
        joint_exceedance_probability(artifact, ("A", "B"), rex.AND, [0.7, 0.4], scale=2.0)
    with pytest.raises(MultivariateError, match="holds no level"):
        joint_exceedance_probability(artifact, ("A", "B"), rex.AND, {"A": 0.7})
    with pytest.raises(MultivariateError, match="no registered evaluator admits"):
        joint_exceedance_probability(artifact, ("A", "Z"), rex.AND, [0.7, 0.4])


def test_a_test_joint_route_registers_through_the_route_mapping_alone(monkeypatch: pytest.MonkeyPatch) -> None:
    calls: list[str] = []

    def test_route(fit, subset, kind, vector, *, evaluator=None):
        calls.append(kind)
        return 0.25, np.zeros(len(subset))

    routes = MappingProxyType(
        {**multivariate.JOINT_EXCEEDANCE_ROUTES, "test_route": RouteEntry("DR-3", "test_route", test_route)}
    )
    monkeypatch.setattr(multivariate, "JOINT_EXCEEDANCE_ROUTES", routes)
    result = joint_exceedance_probability(
        _artifact(), ("A", "B"), rex.OR, [0.7, 0.4], "test_route", conversion=POISSON_ANNUAL, scale=2.0
    )
    assert calls == [rex.OR]
    assert result.probability == 0.25
    assert result.period == pytest.approx(_former_annual_period(0.25, 2.0), rel=1e-14)
