"""The Monte Carlo design-storm sampler: configured targets placed on fitted levels, one hand-off envelope per attempt.

One flat package holds one module per component. `sampling_config` reads the sampling design and keys its streams,
`routes` holds the registries of every method choice, `design_inputs` admits the copula, fits and occurrence record,
`target_level` resolves a target's fitted level, `placement` places joint points on a level set, `companions` draws the
companions and emits the envelope of each attempt, and `most_likely` computes the modal product. The route
implementations register themselves into `routes` when their module is imported, and importing this package imports them
all, so every shipped route is registered wherever any module of the package is used.

`catalog_set` joins a run's files into the set the catalog publisher takes. It reads the synthesis files, so it is
imported by name by its caller and not here.
"""

from multidriver_swg.monte_carlo_design_storms import routes  # noqa: I001  (the registries, first)
from multidriver_swg.monte_carlo_design_storms import sampling_config
from multidriver_swg.monte_carlo_design_storms import design_inputs
from multidriver_swg.monte_carlo_design_storms import target_level
from multidriver_swg.monte_carlo_design_storms import placement
from multidriver_swg.monte_carlo_design_storms import most_likely
from multidriver_swg.monte_carlo_design_storms import companions

# The distributions this package's modules import from outside the toolkit and the standard library, and `numpy`, which
# the drawing modules reach through the seed interface; a test holds this tuple against the imports of every module here.
THIRD_PARTY_PACKAGES: tuple[str, ...] = ("numpy", "scipy")

__all__ = [
    "THIRD_PARTY_PACKAGES",
    "companions",
    "design_inputs",
    "most_likely",
    "placement",
    "routes",
    "sampling_config",
    "target_level",
]
