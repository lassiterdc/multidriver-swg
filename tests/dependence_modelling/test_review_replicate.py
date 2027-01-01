"""Review checks: a replicate under `fitted-marginal` is built from its refits as the observed table was built."""

from __future__ import annotations

from types import SimpleNamespace

import numpy as np
import pytest

from multidriver_swg.dependence_modelling import cvm
from multidriver_swg.marginal_distribution_fitting.candidate_fitting import ChainSpec, fit_single_sample
from multidriver_swg.marginal_distribution_fitting.copula_input import copula_input_table, legacy_unclipped_table

# A location fixed at the sample minimum puts one cell of each refitted column at exactly 0, which only the clip moves.
CHAINS = {
    "depth": ("weibull_min_fixed_loc", ChainSpec()),
    "peak": ("gamma", ChainSpec(upper_bound=60.0, boxcox=True)),
    "duration": ("norm", ChainSpec(standardize=True, boxcox=True)),
}


def _entry(values, family, spec):
    fit = fit_single_sample(values, family, spec)
    return fit.chain_map, {
        "family": family,
        "chain": list(spec.steps),
        "parameters": list(fit.parameters),
        "chain_constants": dict(fit.constants),
        "bound": spec.upper_bound,
    }


@pytest.mark.parametrize("clipped", [True, False])
def test_a_replicate_table_equals_the_copula_input_built_from_the_refits_of_its_values(clipped):
    generator = np.random.default_rng(3)
    statistics = tuple(CHAINS)
    accepted, entries = {}, {}
    for name, (family, spec) in CHAINS.items():
        accepted[name], entries[name] = _entry(generator.gamma(4.0, 3.0, 40), family, spec)
    drawn = generator.uniform(0.02, 0.98, (25, len(statistics)))

    cells = cvm._refitted_observations(statistics, drawn, cvm.fitted_marginals(entries, clipped))

    values = {name: accepted[name].inverse(drawn[:, column]) for column, name in enumerate(statistics)}
    refits = {name: fit_single_sample(values[name], *CHAINS[name]).chain_map for name in statistics}
    events = [
        SimpleNamespace(identifier=str(row), event_class="rain", values={n: float(values[n][row]) for n in statistics})
        for row in range(len(drawn))
    ]
    if clipped:
        expected = copula_input_table(events, "rain", statistics, "fitted-marginal", refits)
    else:
        expected = legacy_unclipped_table(events, "rain", statistics, refits)
    np.testing.assert_allclose(cells, np.array(expected.rows), rtol=0, atol=1e-12)
    assert (cells == 0.0).any() != clipped
