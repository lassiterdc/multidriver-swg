"""The legacy draw from a fitted vine copula and its inverse transform to real space, as the pre-refactor sides of their units.

The legacy simulation script draws, for each event type, a table from the fitted vine copula with one literal seed and
then sends each column back through the inverse of the transformation chain its marginal was fitted under. Two units are
reproduced here with the legacy computation and the legacy seeding: the copula-sampling function (`_utils.py` lines
421-434) and the draw with its inverse transform (`_b6_simulate_from_vincop.py` lines 522-548). The legacy calls name no
thread count; each call here names one thread, which is the library's own default, so no result moves.

THE LEGACY SEED. The script seeds every draw of every event type with the literal 24, so the three types draw from three
vines with one seed each. That literal is the pre-refactor side's and no other side's: it is the form that regenerates the
legacy draws, and the current side takes one seed per library call from the run's generator. `simulate_from_copula` itself
takes the seeds its caller names, as the legacy function does, and draws with no seed when it is given none.

THE REFLECTION OF A BOUNDED STATISTIC. A statistic whose upper bound was applied during its marginal fit was fitted on its
reflection, so its draw is flipped (`1 - u`) before the quantile function and the chain's inverse puts the bound back. The
flip is done here, in the legacy order, on the table the vine drew.

THE CURRENT SIDE of the copula-sampling pair is `sample_from_vine`, the sampling surface in the call shape of the legacy
function: it draws the table with one seed taken from the run's generator instead of the seeds its caller names.
"""

from __future__ import annotations

import numpy as np
import pandas as pd
from scipy import stats

from multidriver_swg.dependence_modelling.artifact import JointModelArtifact
from multidriver_swg.dependence_modelling.pre_refactor_models import LEGACY_SEED
from multidriver_swg.dependence_modelling.sampling import sample
from multidriver_swg.pairs import pair_side

# Every call of the vine library that draws runs on one thread, as the legacy call did by the library's default.
DRAW_THREADS = 1

# The literal the legacy script seeded every draw with, and the factor by which it over-simulates each event type.
RANDOM_SEED = LEGACY_SEED
OVERSIMULATE_MULTIPLIER = 2


# ---- the called legacy functions of the transformation chain ----


def inverse_boxcox(s_data_transformed, lmbda, scalar_shift_for_boxcox):
    """The values before a Box-Cox transformation of exponent `lmbda`, less the shift that made them positive."""
    if lmbda == 0:
        s_data_untransformed = np.exp(s_data_transformed)
    else:
        s_data_untransformed = np.power((s_data_transformed * lmbda) + 1, 1 / lmbda)
    s_data_untransformed = s_data_untransformed - scalar_shift_for_boxcox
    return s_data_untransformed


def inverse_normalize(s_data_transformed, mean, std):
    """The values before a standardisation by `mean` and `std`."""
    s_data_untransformed = s_data_transformed * std + mean
    return s_data_untransformed


def unshift_data(s_data_shifted, scalar_shift):
    """The values before a shift by `scalar_shift`."""
    s_data_unshifted = s_data_shifted - scalar_shift
    return s_data_unshifted


def backtransform_data(s_data_transformed, s_fit):
    """The values of a statistic before the transformation chain `s_fit` records, undone in the reverse order."""
    s_data_untransformed = s_data_transformed.copy()
    if s_fit["boxcox"] == True:  # noqa: E712  (the legacy comparison, which a stored cell of any truthy kind would pass)
        s_data_untransformed = inverse_boxcox(s_data_untransformed, s_fit["lambda"], s_fit["scalar_shift_for_boxcox"])
    if s_fit["normalize"] == True:  # noqa: E712
        s_data_untransformed = inverse_normalize(s_data_untransformed, s_fit["mean"], s_fit["std"])
    s_data_untransformed = unshift_data(s_data_untransformed, s_fit["scalar_shift"])
    if not np.isnan(s_fit["upper_bound"]):
        s_data_untransformed = s_data_untransformed * -1 + s_fit["upper_bound"]
    return pd.Series(s_data_untransformed)


# ---- the two units ----


@pair_side(pair="dependence-modelling.simulate-from-copula", side="pre_refactor")
def simulate_from_copula(df_obs, n, cop_fitted, seeds=None):
    """`n` draws from the fitted copula as a table with the observations' columns, seeded by the seeds the caller names."""
    if seeds is not None:
        try:
            seeds = list(seeds)
        except TypeError:
            seeds = [seeds]
        simulated_data = cop_fitted.simulate(n=n, seeds=seeds, num_threads=DRAW_THREADS)
    else:
        simulated_data = cop_fitted.simulate(n=n, num_threads=DRAW_THREADS)
    df_simulated = pd.DataFrame(simulated_data)
    df_simulated.columns = df_obs.columns
    return df_simulated


def real_space_over_simulation(
    event_type_key,
    cop_fitted,
    n_events,
    df_marginal_fits,
    df_obs,
    seeds=RANDOM_SEED,
    n_oversimulate_multiplier=OVERSIMULATE_MULTIPLIER,
):
    """The over-simulation of one event type in real space: `n_events` times the multiplier draws, each column inverted.

    The table is drawn from `cop_fitted` with `seeds`, the legacy literal by default. Each column is sent through the
    quantile function of its fitted distribution, reflected first when its fit applied an upper bound, and then through
    the inverse of its transformation chain. A value outside what the chain can invert is not a number, and no row is
    dropped.
    """
    n_to_simulate = n_events * n_oversimulate_multiplier
    df_simulated_cdf = simulate_from_copula(df_obs=df_obs, n=n_to_simulate, cop_fitted=cop_fitted, seeds=seeds)
    df_simulated_realspace = pd.DataFrame(index=df_simulated_cdf.index, columns=df_simulated_cdf.columns)
    for _, fitted_row in df_marginal_fits.iterrows():
        dataset = fitted_row["data"]
        s_data_sim = df_simulated_cdf[dataset]
        # if there is an upper bound, the simulated cdf values are flipped before they go back to real space
        if not np.isnan(fitted_row["upper_bound"]):
            print(
                f"Flipping cdf values for copula simluated {event_type_key} {dataset} because an upper bound "
                "transformation was applied to this dataset"
            )
            s_data_sim = 1 - s_data_sim
        n_params = fitted_row["n_params"]
        fx = getattr(stats, fitted_row.loc["distribution"])
        if n_params == 3:
            x_sim = pd.Series(
                fx.ppf(s_data_sim, fitted_row["shape"], fitted_row["loc"], fitted_row["scale"]),
                name="x_fit_at_empirical_cdf_val",
            )
        if n_params == 2:
            x_sim = pd.Series(
                fx.ppf(s_data_sim, fitted_row["loc"], fitted_row["scale"]), name="x_fit_at_empirical_cdf_val"
            )
        x_sim_realspace = backtransform_data(x_sim, fitted_row)
        df_simulated_realspace.loc[:, dataset] = x_sim_realspace
    return df_simulated_realspace


# ---- the current side, in the call shape of the legacy function it replaces ----


@pair_side(pair="dependence-modelling.simulate-from-copula", side="current")
def sample_from_vine(df_obs, n, artifact: JointModelArtifact, generator):
    """`n` draws from the fitted vine as a table with the observations' columns, seeded from the run's generator."""
    df_simulated = pd.DataFrame(sample(artifact, n, generator))
    df_simulated.columns = df_obs.columns
    return df_simulated


__all__ = [
    "DRAW_THREADS",
    "OVERSIMULATE_MULTIPLIER",
    "RANDOM_SEED",
    "backtransform_data",
    "inverse_boxcox",
    "inverse_normalize",
    "real_space_over_simulation",
    "sample_from_vine",
    "simulate_from_copula",
    "unshift_data",
]
