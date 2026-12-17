"""The marginal-distribution-fitting system: the marginal each modelled statistic of each event class is fitted to and accepted by.

Today the package holds the chain maps (`chain_maps`): a fitted family and the transformation chain it was fitted
through as one forward and inverse map on the family truncated to the chain's interval, with the interval, `m_out`,
the fitted constants and the log-derivative, the legacy inverse that truncates nothing as the other side of its pair,
and the check that refuses a run selecting the pre-refactor side and naming the `rank` copula-input route. Its public
names are the ones `__all__` lists. The distributions its modules import from outside the toolkit and the standard
library are declared in `THIRD_PARTY_PACKAGES`. `fit_boxcox` and `fit_chain` fit the chain's constants to a sample in the legacy order.
"""

from multidriver_swg.marginal_distribution_fitting.chain_maps import (
    COPULA_INPUT_PAIR,
    FITTED_MARGINAL_ROUTE,
    RANK_ROUTE,
    TRUNCATED_INVERSE_PAIR,
    BoxCox,
    Chain,
    ChainMap,
    ChainMapsError,
    Interval,
    Reflect,
    Shift,
    Standardize,
    Step,
    fit_boxcox,
    fit_chain,
    legacy_inverse,
    refuse_rank_on_pre_refactor_side,
    require_m_out_within,
    truncated_inverse,
)

THIRD_PARTY_PACKAGES: tuple[str, ...] = ("numpy", "scipy")

__all__ = [
    "COPULA_INPUT_PAIR",
    "FITTED_MARGINAL_ROUTE",
    "RANK_ROUTE",
    "THIRD_PARTY_PACKAGES",
    "TRUNCATED_INVERSE_PAIR",
    "BoxCox",
    "Chain",
    "ChainMap",
    "ChainMapsError",
    "Interval",
    "Reflect",
    "Shift",
    "Standardize",
    "Step",
    "fit_boxcox",
    "fit_chain",
    "legacy_inverse",
    "refuse_rank_on_pre_refactor_side",
    "require_m_out_within",
    "truncated_inverse",
]
