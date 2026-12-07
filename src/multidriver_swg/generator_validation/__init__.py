"""Checks of a generator against its observed record, starting with the two tests the dependence model shares.

The package's public names are the surface a consumer imports from here. `shared_tests` holds the pairwise
rank-correlation test and the battery of two-sample tests, each registered as the current side of a pair with the
legacy test it replaces. `figures` compares a source's simulated events with its observed ones pair by pair and saves
one figure for each pair into a folder of the source's own.
"""

from multidriver_swg.generator_validation.figures import (
    colour_scale_top,
    figure_path,
    pair_figure,
    pairwise_folder,
    pairwise_realspace_comparison,
)
from multidriver_swg.generator_validation.shared_tests import (
    TauTestResult,
    bootstrap_draw,
    pairwise_tau_test,
    two_sample_tests,
)

# The distributions this package's modules import from outside the toolkit and the standard library, under the names
# their installed metadata carries: `matplotlib`, which draws the comparison's figures, `numpy`, for the generator the
# tests take and the arrays they hand the library, `pandas`, whose tables the tests read and return, and `scipy`, which
# supplies the rank correlation, the two-sample tests and the density of the figures' contours. A rule that persists its identity resolves this tuple into that identity's package versions, and a test holds
# it against the import statements of every module here, so a module importing a library this tuple omits is refused
# instead of recording the versions of another environment.
THIRD_PARTY_PACKAGES: tuple[str, ...] = ("matplotlib", "numpy", "pandas", "scipy")

__all__ = [
    "THIRD_PARTY_PACKAGES",
    "TauTestResult",
    "bootstrap_draw",
    "colour_scale_top",
    "figure_path",
    "pair_figure",
    "pairwise_folder",
    "pairwise_realspace_comparison",
    "pairwise_tau_test",
    "two_sample_tests",
]
