"""The event-frequency-assessment system: the return-period fits and the empirical primitives they are read against.

`empirical` holds the plotting positions and the empirical distribution function. `sample` builds the per-duration
samples a fit is estimated on, `fit` fits them, `levels` reads return levels off the fits, `artifact` writes and reads
`exceedance_fits.json` and reads the assembled record, and `checkpoint` holds the reader of the fit row's checkpoint.
The fit row's body lives with the other rows' bodies in `workflow.rule_bodies`. Those modules are imported by name,
never from here, so that importing this package, which `dependence_modelling` does for the empirical primitives,
loads none of the fit library. `THIRD_PARTY_PACKAGES` declares the libraries this system's code reaches beyond the
standard library, and the repository's third-party census reads it.
"""

from multidriver_swg.event_frequency_assessment.empirical import (
    TIES,
    EmpiricalError,
    calculate_positions,
    empirical_cdf,
)

THIRD_PARTY_PACKAGES: tuple[str, ...] = ("lmoments3", "numpy", "pandas", "scipy", "xarray")

__all__ = ["EmpiricalError", "THIRD_PARTY_PACKAGES", "TIES", "calculate_positions", "empirical_cdf"]
