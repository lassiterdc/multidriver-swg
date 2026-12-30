"""The boundary-condition-output system: the publication container and the registries that declare its contents.

`registry` loads the attribute registry (`attribute_registry.toml`) and the artifact table (`artifact_table.toml`)
and refuses an attribute or an artifact kind either file does not declare. `synthesis` adapts a synthesis run's
`SynthesisOutputs` to a publication (`publication_from_synthesis`), and `event_layout` lays that publication out by
event and time step for the gate (`lay_out_events`) and builds its occurrence table (`occurrence_table`). `THIRD_PARTY_PACKAGES` declares the
libraries this system's code reaches beyond the standard library, and the repository's third-party census reads it.
"""

from multidriver_swg.boundary_condition_output.synthesis import STATISTICS_TABLE, publication_from_synthesis

THIRD_PARTY_PACKAGES: tuple[str, ...] = ("numpy", "pandas", "xarray", "zarr")

__all__ = ["STATISTICS_TABLE", "THIRD_PARTY_PACKAGES", "publication_from_synthesis"]
