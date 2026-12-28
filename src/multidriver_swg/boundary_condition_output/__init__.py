"""The boundary-condition-output system: the publication container and the registries that declare its contents.

`registry` loads the attribute registry (`attribute_registry.toml`) and the artifact table (`artifact_table.toml`)
and refuses an attribute or an artifact kind either file does not declare. `THIRD_PARTY_PACKAGES` declares the
libraries this system's code reaches beyond the standard library, and the repository's third-party census reads it.
"""

THIRD_PARTY_PACKAGES: tuple[str, ...] = ("numpy", "pandas", "xarray", "zarr")

__all__ = ["THIRD_PARTY_PACKAGES"]
