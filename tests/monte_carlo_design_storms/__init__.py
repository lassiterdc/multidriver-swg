"""Shared fixtures of the Monte Carlo design-storm sampler's tests: real vines, per-event margins and sampling designs.

Every copula here is a vine built by the installed library from a stated structure and Gumbel pair copulas, so the
embedded model is real library output; every margin is a `scipy.stats` distribution, so a test's expectation can be
computed without the code under test.
"""

from __future__ import annotations

import json
from collections.abc import Callable, Mapping
from dataclasses import replace
from typing import Any

import numpy as np
import pyvinecopulib as pv
from scipy import stats

from multidriver_swg.dependence_modelling import JointModelArtifact
from multidriver_swg.dependence_modelling.artifact import (
    AUXILIARY_TIMING_ROLE,
    DESIGN_STORM_ROLE,
    fit_controls_record,
)
from multidriver_swg.dependence_modelling.sampling import admissible_sets
from multidriver_swg.monte_carlo_design_storms import routes
from multidriver_swg.monte_carlo_design_storms.design_inputs import (
    PER_EVENT,
    DesignInputs,
    MarginFit,
    OccurrenceBasis,
    admit_target,
)
from multidriver_swg.monte_carlo_design_storms.sampling_config import SamplingConfig, parse_sampling_design

RAIN = "rain"
NTR = "ntr"
VOLUME = "volume"
LAG = "peak_lag_hours"
POPULATION = "all_events"
RATE = 4.0
SEED = 20261221

DESIGN_COPULA = "design-storm-copula"
PAIR_COPULA = "design-storm-pair"
TIMING_COPULA = "timing-copula"
DONOR_INDEX = "donor-index"
OCCURRENCE = "occurrence-record"
CONTROLS = pv.FitControlsVinecop(num_threads=1)


def gumbel(theta: float) -> pv.Bicop:
    """A Gumbel pair copula of parameter `theta`."""
    return pv.Bicop(pv.BicopFamily.gumbel, parameters=np.array([[theta]]))


def independence() -> pv.Bicop:
    """The independence pair copula."""
    return pv.Bicop(pv.BicopFamily.indep)


def artifact(
    statistics: tuple[str, ...],
    vine: pv.Vinecop,
    *,
    role: str = DESIGN_STORM_ROLE,
    population: str | None = POPULATION,
    event_class: str = "wet",
) -> JointModelArtifact:
    """A saved joint model of `vine`, carrying its role, population and the conditioning sets the library admits."""
    bare = JointModelArtifact(
        event_class=event_class,
        statistics=statistics,
        fit_setting={
            "selection_criterion": "aic",
            "parametric_method": "mle",
            "tree_criterion": "tau",
            "select_trunc_lvl": False,
        },
        fit_controls=fit_controls_record(CONTROLS),
        fit_threads=1,
        model=json.loads(vine.to_json()),
        model_role=role,
    )
    if population is None:
        return bare
    return replace(bare, population=population, admissible_sets=admissible_sets(bare))


def pair_vine(first: pv.Bicop) -> pv.Vinecop:
    """A bivariate vine holding the pair copula `first`."""
    return pv.Vinecop.from_structure(structure=pv.DVineStructure([1, 2]), pair_copulas=[[first]])


def independent_pair(statistics: tuple[str, str] = (RAIN, NTR), **kwargs: Any) -> JointModelArtifact:
    """The bivariate design-storm copula of two independent statistics."""
    return artifact(statistics, pair_vine(independence()), **kwargs)


def gumbel_pair(theta: float = 3.0, statistics: tuple[str, str] = (RAIN, NTR), **kwargs: Any) -> JointModelArtifact:
    """The bivariate design-storm copula of a Gumbel pair."""
    return artifact(statistics, pair_vine(gumbel(theta)), **kwargs)


def _triple_vine() -> pv.Vinecop:
    return pv.Vinecop.from_structure(
        structure=pv.DVineStructure([1, 2, 3]), pair_copulas=[[gumbel(3.0), gumbel(1.5)], [gumbel(1.2)]]
    )


def design_triple(**kwargs: Any) -> JointModelArtifact:
    """A three-statistic D-vine `rain - ntr - volume`: `rain, ntr` is a first-tree edge and a conditioning set it admits."""
    return artifact((RAIN, NTR, VOLUME), _triple_vine(), **kwargs)


def timing_triple(**kwargs: Any) -> JointModelArtifact:
    """An auxiliary timing copula holding the lag beside the two return-period statistics."""
    kwargs.setdefault("role", AUXILIARY_TIMING_ROLE)
    return artifact((RAIN, NTR, LAG), _triple_vine(), **kwargs)


def margin(
    statistic: str,
    distribution: Any,
    *,
    identifier: str | None = None,
    rate: float = RATE,
    basis: str = PER_EVENT,
    population: str | None = POPULATION,
) -> MarginFit:
    """A per-event margin of a frozen `scipy.stats` distribution, with its annual inverse at the event `rate`."""

    def annual_inverse(period: float) -> float:
        if not period > 1.0:
            raise ValueError(f"the return period {period!r} is not above one year")
        p = -np.log1p(-1.0 / period) / rate
        if not 0.0 < p < 1.0:
            raise ValueError(f"the return period {period!r} names the per-event probability {p!r}, outside (0, 1)")
        return float(distribution.isf(p))

    return MarginFit(
        statistic=statistic,
        identifier=identifier or f"fit-{statistic}",
        basis=basis,
        population=population,
        annual_inverse=annual_inverse,
        cdf=lambda x: float(distribution.cdf(x)),
        quantile=lambda u: float(distribution.ppf(u)),
        pdf=lambda x: float(distribution.pdf(x)),
    )


MARGINS: Mapping[str, Callable[[], MarginFit]] = {
    RAIN: lambda: margin(RAIN, stats.gamma(a=2.0, scale=12.0)),
    NTR: lambda: margin(NTR, stats.lognorm(s=0.5, scale=0.4)),
    VOLUME: lambda: margin(VOLUME, stats.gamma(a=3.0, scale=2.0)),
}


def occurrence(model: str | None = "poisson_annual", population: str | None = POPULATION) -> OccurrenceBasis:
    """The observed occurrence record of the fixtures: forty record years at four events a year."""
    return OccurrenceBasis(OCCURRENCE, model, 40, RATE, population)


def design_inputs(**overrides: Any) -> DesignInputs:
    """The inputs of the fixtures: three margins, the three copulas and the occurrence record, each replaceable by name."""
    held: dict[str, Any] = {
        "return_period_set": (RAIN, NTR, VOLUME),
        "margins": {name: build() for name, build in MARGINS.items()},
        "copulas": {DESIGN_COPULA: design_triple(), PAIR_COPULA: gumbel_pair(), TIMING_COPULA: timing_triple()},
        "occurrence_records": {OCCURRENCE: occurrence()},
    }
    held.update(overrides)
    held["margins"] = {m.identifier: m for m in held["margins"].values()}
    return DesignInputs(**held)


def target(formulation: str = routes.MCDS_OR, **fields: Any) -> dict[str, Any]:
    """One target of a design: a joint `rain, ntr` target at 50 years, three realizations, with the fixtures' fits."""
    joint = formulation != routes.MCDS_U
    base: dict[str, Any] = {
        "formulation": formulation,
        "return_period": 50.0,
        "statistics": [RAIN, NTR] if joint else [RAIN],
        "realizations": 3,
        "fits": {RAIN: f"fit-{RAIN}", NTR: f"fit-{NTR}", VOLUME: f"fit-{VOLUME}"},
        "copula": PAIR_COPULA if joint else None,
        "occurrence_record": OCCURRENCE if joint else None,
    }
    base.update(fields)
    return {key: value for key, value in base.items() if value is not None}


def config(targets: list[dict[str, Any]], *, seed: int = SEED, **selections: Any) -> SamplingConfig:
    """The `SamplingConfig` of a design holding `targets`."""
    design: dict[str, Any] = {"targets": targets}
    if selections:
        design["selections"] = selections
    return parse_sampling_design(design, seed=seed)


def admitted(raw: dict[str, Any], *, seed: int = SEED, inputs: DesignInputs | None = None, **selections: Any):
    """The admitted target of a one-target design."""
    parsed = config([raw], seed=seed, **selections)
    return admit_target(parsed.targets[0], inputs or design_inputs())
