"""Tests of the most likely design storm (T-13, sampler half): the modal product, once per target, from the copula alone.

Each maximum is compared with one an optimiser finds without the code under test: `scipy.optimize` over the level set
parametrised by one coordinate (the independence copula's `uv = c` curve has the closed form `v = c / u`), and over the
companion's physical value with the vine's own density. A product is computed once and carries no attempt index.
"""

from __future__ import annotations

import math
from dataclasses import replace

import numpy as np
import pytest
from scipy import optimize

from multidriver_swg.monte_carlo_design_storms import most_likely, routes
from multidriver_swg.monte_carlo_design_storms.companions import sample_target, solve_target_level_set
from multidriver_swg.monte_carlo_design_storms.sampling_config import design_event_id, modal_event_id
from multidriver_swg.monte_carlo_design_storms.target_level import resolve_target_level
from tests.monte_carlo_design_storms import (
    DESIGN_COPULA,
    NTR,
    OCCURRENCE,
    PAIR_COPULA,
    RAIN,
    SEED,
    VOLUME,
    admitted,
    design_inputs,
    design_triple,
    gumbel_pair,
    independent_pair,
    occurrence,
    target,
)

PERIOD = 50.0
UV = 0.10


def _inputs_at_uv(copula, **kwargs):
    """Inputs whose occurrence rate makes the per-event probability of a 50-year target `1 - UV`, so the OR level is `uv = UV`."""
    rate = -math.log1p(-1.0 / PERIOD) / (1.0 - UV)
    return design_inputs(
        copulas={PAIR_COPULA: copula}, occurrence_records={OCCURRENCE: replace(occurrence(), rate=rate)}, **kwargs
    )


def _modal(raw, inputs):
    prepared = admitted(raw, inputs=inputs)
    level = resolve_target_level(prepared)
    level_set, refusal = solve_target_level_set(prepared, level)
    return prepared, level_set, most_likely.modal_product(prepared, level, level_set, refusal)


def _oracle(prepared):
    """The maximum of the physical joint density on `uv = UV` by an optimiser over the first coordinate alone."""
    a, b = prepared.margins[RAIN], prepared.margins[NTR]

    def negative(u):
        return -(a.pdf(a.quantile(u)) * b.pdf(b.quantile(UV / u)))

    grid = np.linspace(UV * 1.001, 0.9999, 4001)
    best = grid[int(np.argmin([negative(u) for u in grid]))]
    step = grid[1] - grid[0]
    refined = optimize.minimize_scalar(
        negative, bounds=(best - step, best + step), method="bounded", options={"xatol": 1e-13}
    )
    return refined.x, -refined.fun


def test_the_modal_point_of_the_independence_or_level_set_is_the_density_maximum_an_optimiser_finds():
    """T-13: on `uv = 0.10` the product's joint density is the optimiser's maximum, to the configured tolerance."""
    raw = target(routes.MCDS_OR, design_products=[routes.MOST_LIKELY_DESIGN_STORM], realizations=0)
    prepared, level_set, product = _modal(raw, _inputs_at_uv(independent_pair()))
    u_best, density = _oracle(prepared)
    assert product.outcome == most_likely.ADMITTED and product.reason is None
    assert product.joint_density == pytest.approx(density, rel=1e-6)
    assert product.probabilities[RAIN] == pytest.approx(u_best, abs=1e-4)
    assert product.probabilities[RAIN] * product.probabilities[NTR] == pytest.approx(UV, abs=1e-9)
    assert product.values == {name: prepared.margins[name].quantile(u) for name, u in product.probabilities.items()}
    assert product.companion_values == {}


def test_the_product_is_one_per_target_with_no_attempt_and_outside_the_sample_of_the_target():
    """T-13: no attempt index, an identity of its own, no hand-off envelope, and it is cached across calls."""
    raw = target(routes.MCDS_OR, design_products=[routes.MOST_LIKELY_DESIGN_STORM], realizations=0)
    prepared, level_set, product = _modal(raw, _inputs_at_uv(independent_pair()))
    assert sample_target(prepared, SEED) == ()
    assert product.design_event_id == modal_event_id(prepared.target)
    assert product.design_event_id not in {design_event_id(prepared.target, index) for index in range(50)}
    assert "attempt_index" not in product.to_dict()
    spent = level_set.evaluations
    again = most_likely.modal_product(prepared, resolve_target_level(prepared), level_set)
    assert again == product and level_set.evaluations == spent
    sample = admitted(
        {**raw, "design_products": [routes.MONTE_CARLO_SAMPLE, routes.MOST_LIKELY_DESIGN_STORM], "realizations": 3},
        inputs=_inputs_at_uv(independent_pair()),
    )
    envelopes = sample_target(sample, SEED)
    assert len(envelopes) == 3 and product.design_event_id not in {e.design_event_id for e in envelopes}


def test_an_mcds_u_target_with_a_companion_publishes_its_univariate_level_with_the_companion_at_its_conditional_mode():
    """T-13: the univariate level and the companion maximising the conditional density in physical units, per an optimiser."""
    raw = target(
        routes.MCDS_U,
        companions=[NTR],
        copula=PAIR_COPULA,
        design_products=[routes.MOST_LIKELY_DESIGN_STORM],
        realizations=0,
    )
    inputs = design_inputs(copulas={PAIR_COPULA: gumbel_pair(3.0)})
    prepared, _, product = _modal(raw, inputs)
    assert sample_target(prepared, SEED) == ()
    level = prepared.margins[RAIN].annual_inverse(PERIOD)
    assert product.outcome == most_likely.ADMITTED and product.values == {RAIN: level}
    u_rain = prepared.margins[RAIN].cdf(level)
    vine, ntr = prepared.copula.vinecop(), prepared.margins[NTR]

    def negative(x):
        return -float(vine.pdf(np.array([[u_rain, ntr.cdf(x)]]))[0]) * ntr.pdf(x)

    grid = np.exp(np.linspace(math.log(1e-3), math.log(20.0), 4001))
    start = grid[int(np.argmin([negative(x) for x in grid]))]
    refined = optimize.minimize_scalar(
        negative, bounds=(start * 0.99, start * 1.01), method="bounded", options={"xatol": 1e-12}
    )
    assert product.companion_values[NTR] == pytest.approx(refined.x, rel=1e-4)
    assert product.joint_density is None


def test_the_conditional_mode_of_a_companion_given_a_high_target_sits_above_the_mode_given_a_low_target():
    """The mode moves with the dependence: a 100-year target conditions the companion higher than a 2-year one."""
    modes = {}
    for period in (2.0, 100.0):
        raw = target(
            routes.MCDS_U,
            companions=[NTR],
            copula=PAIR_COPULA,
            return_period=period,
            design_products=[routes.MOST_LIKELY_DESIGN_STORM],
            realizations=0,
        )
        modes[period] = _modal(raw, design_inputs(copulas={PAIR_COPULA: gumbel_pair(3.0)}))[2].companion_values[NTR]
    assert modes[100.0] > modes[2.0]


def test_a_joint_target_with_a_companion_sets_the_companion_at_its_conditional_mode_given_the_modal_point():
    """The joint product holds the level-set modal point for its targets and a companion drawn by no stream."""
    raw = target(
        routes.MCDS_OR,
        companions=[VOLUME],
        copula=DESIGN_COPULA,
        design_products=[routes.MOST_LIKELY_DESIGN_STORM],
        realizations=0,
    )
    inputs = design_inputs(copulas={DESIGN_COPULA: design_triple()})
    _, _, product = _modal(raw, inputs)
    assert product.outcome == most_likely.ADMITTED
    assert set(product.values) == {RAIN, NTR} and set(product.companion_values) == {VOLUME}
    assert product.joint_density > 0.0 and 0.0 < product.probabilities[VOLUME] < 1.0


def test_a_modal_point_that_cannot_be_computed_is_recorded_as_modal_point_refused_with_its_reason():
    """A margin without a density, a companion set that leaves a statistic out and an unsolved level set are each refused."""
    raw = target(routes.MCDS_OR, design_products=[routes.MOST_LIKELY_DESIGN_STORM], realizations=0)
    inputs = _inputs_at_uv(independent_pair())
    margins = {m.statistic: m for m in inputs.margins.values()}
    margins[RAIN] = replace(margins[RAIN], pdf=None)
    densityless = replace(inputs, margins={m.identifier: m for m in margins.values()})
    product = _modal(raw, densityless)[2]
    assert product.outcome == most_likely.MODAL_POINT_REFUSED and "density" in product.reason
    assert product.values is None and product.joint_density is None
    leaves_out = target(
        routes.MCDS_U,
        companions=[NTR],
        copula=DESIGN_COPULA,
        design_products=[routes.MOST_LIKELY_DESIGN_STORM],
        realizations=0,
    )
    refused = _modal(leaves_out, design_inputs(copulas={DESIGN_COPULA: design_triple()}))[2]
    assert refused.outcome == most_likely.MODAL_POINT_REFUSED and VOLUME in refused.reason
    prepared = admitted(raw, inputs=inputs)
    unsolved = most_likely.modal_product(prepared, resolve_target_level(prepared), None, "the level set is flat")
    assert unsolved.outcome == most_likely.MODAL_POINT_REFUSED and unsolved.reason == "the level set is flat"


def test_most_likely_point_is_a_placement_law_that_places_every_realization_at_the_modal_point_and_draws_nothing():
    """T-13: under `most_likely_point` all attempts sit at the modal point, and no variate is taken from the stream."""
    raw = target(routes.MCDS_OR, placement=routes.MOST_LIKELY_POINT, realizations=4)
    inputs = _inputs_at_uv(independent_pair())
    prepared = admitted(raw, inputs=inputs)
    envelopes = sample_target(prepared, SEED)
    modal = _modal({**raw, "design_products": [routes.MOST_LIKELY_DESIGN_STORM], "realizations": 0}, inputs)[2]
    assert {tuple(e.coordinates.items()) for e in envelopes} == {tuple(modal.probabilities.items())}
    level_set, _ = solve_target_level_set(prepared, resolve_target_level(prepared))
    generator = np.random.default_rng(1)
    before = generator.bit_generator.state
    routes.PLACEMENT_LAWS.get(routes.MOST_LIKELY_POINT).place(level_set, generator)
    assert generator.bit_generator.state == before


def test_most_likely_point_differs_from_the_conditional_thin_band_placement():
    """The modal point is one point, and the thin-band law places a spread of points over the level set."""
    inputs = _inputs_at_uv(independent_pair())
    modal = sample_target(
        admitted(target(routes.MCDS_OR, placement=routes.MOST_LIKELY_POINT, realizations=6), inputs=inputs), SEED
    )
    thin = sample_target(admitted(target(routes.MCDS_OR, realizations=6), inputs=inputs), SEED)
    assert len({e.coordinates[RAIN] for e in modal}) == 1
    assert len({e.coordinates[RAIN] for e in thin}) == len(thin)


def test_the_modal_density_is_the_physical_density_and_not_the_density_in_copula_coordinates():
    """With margins of unequal scale the modal point is not the copula-density mode, which is flat for the independence copula."""
    raw = target(routes.MCDS_OR, design_products=[routes.MOST_LIKELY_DESIGN_STORM], realizations=0)
    prepared, level_set, product = _modal(raw, _inputs_at_uv(independent_pair()))
    assert float(np.ptp(level_set.copula_density)) == pytest.approx(0.0, abs=1e-6)
    a, b = prepared.margins[RAIN], prepared.margins[NTR]
    u = product.probabilities[RAIN]
    assert product.joint_density == pytest.approx(a.pdf(a.quantile(u)) * b.pdf(b.quantile(UV / u)), rel=1e-6)
