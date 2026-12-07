"""Joint dependence model of each event class: its saved form, and in later modules its fit, draws and diagnostics.

One package holds every component of the joint model. Its public names are the surface a consumer imports from
here; a consumer imports no private module and does not parse the `model` field of a saved artifact.
"""

from multidriver_swg.dependence_modelling.artifact import ArtifactError, JointModelArtifact
from multidriver_swg.dependence_modelling.artifact import read as read_artifact
from multidriver_swg.dependence_modelling.fit import final_fit, refit
from multidriver_swg.dependence_modelling.query import exceedance
from multidriver_swg.dependence_modelling.sampling import sample, sample_conditional

# The distributions this package's modules import from outside the toolkit and the standard library, under the
# names their installed metadata carries: `pyvinecopulib`, the vine library the artifact embeds the JSON of;
# `numpy`, which turns the library's controls record into JSON values and holds the generators; `pandas`, whose tables
# the source comparison reads and returns; `matplotlib`, which draws its figures; and `scipy`, which supplies the kernel
# density of its histograms. A rule that persists its identity resolves this tuple into that identity's package
# versions, and a test holds it against the import statements of every module here, so a module importing a library
# this tuple omits is refused instead of recording the versions of another environment.
THIRD_PARTY_PACKAGES: tuple[str, ...] = ("matplotlib", "numpy", "pandas", "pyvinecopulib", "scipy")

__all__ = [
    "THIRD_PARTY_PACKAGES",
    "ArtifactError",
    "JointModelArtifact",
    "exceedance",
    "final_fit",
    "read_artifact",
    "refit",
    "sample",
    "sample_conditional",
]
