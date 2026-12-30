"""The attribute registry and the artifact table: what each file declares and what each refusal names.

Class: NEW CAPABILITY. Neither file nor loader exists on the pre-change tree, so a pre-change run is a collection
error; each test instead names the plausible wrong implementation it is red under.

The expected attribute names and artifact rows below are written from the design's tables T1 and T2, not read back
from the shipped files, so a row dropped from either file turns a test red.
"""

from __future__ import annotations

from pathlib import Path

import numpy as np
import pytest
import xarray as xr

from multidriver_swg.boundary_condition_output import registry
from multidriver_swg.boundary_condition_output.registry import (
    RegistryError,
    attributes_for,
    check_artifact,
    check_attributes,
    load_artifact_table,
    load_attribute_registry,
)

# T1: every attribute the registry declares, with its scope.
T1_ROOT = {
    "Conventions",
    "title",
    "summary",
    "source",
    "product_version",
    "id",
    "naming_authority",
    "id_scheme",
    "parent_id",
    "n_synthetic_years",
    "scenario_id",
    "references",
    "license",
    "processing_level",
    "method_citation_record",
}
T1_VARIABLE = {
    "units",
    "long_name",
    "standard_name",
    "source_units",
    "source_units_factor",
    "calendar",
    "comment",
    "vertical_datum",
    "tidal_epoch",
    "elevation_meaning",
    "dtype",
    "nullable",
}
# T2: the requesters of the artifact rows.
T2_REQUESTERS = {
    "timeseries-synthesis",
    "event-occurrence-modelling",
    "event-frequency-assessment",
    "method-attribution",
    "combined-event-identification",
    "hhemt configuration",
}
WALL_CLOCK = ("date_created", "date_modified", "history", "time_coverage_start", "geospatial_lat_min")

_ARTIFACT = '[artifacts.a]\nrequester = "r"\ncontract = "c"\nproduced = true\n'
_ATTRIBUTE = 'scope = "root"\ntier = "minimum"\nkinds = ["a"]\nvalue = "v"\n'


def _series_kind() -> str:
    """The artifact kind of the generated series, found by its contract rather than by the file's spelling."""
    (kind,) = [k for k, row in load_artifact_table().items() if row.contract == "root group of the publication"]
    return kind


def _declared_root(kind: str) -> dict[str, str]:
    """A value for every written root attribute of `kind`."""
    return {row.name: "x" for row in attributes_for(kind) if row.scope == "root" and row.tier != "registry_only"}


def _dataset(kind: str) -> xr.Dataset:
    """A dataset that carries only attributes `kind` declares."""
    dataset = xr.Dataset(
        {"water_level": ("timestep", np.zeros(3))},
        coords={"timestep": np.arange(3)},
        attrs=_declared_root(kind),
    )
    dataset["water_level"].attrs.update({"units": "m", "long_name": "water level", "vertical_datum": "NAVD88"})
    dataset["timestep"].attrs.update({"calendar": "proleptic_gregorian"})
    return dataset


def _write(path: Path, text: str) -> Path:
    path.write_text(text, encoding="utf-8")
    return path


def test_the_registry_holds_every_row_of_t1_and_the_table_every_row_of_t2():
    """Property: the shipped registry declares exactly T1's attributes at their scopes and the table T2's rows.

    Plausible wrong implementations: a row dropped or invented in the registry, a scope swapped between root and
    variable, an artifact row omitted from the table, or the not-produced row marked produced.

    Killed by: deleting any one `[attributes.*]` block, or changing one row's scope.
    """
    loaded = load_attribute_registry()
    assert {name for name, row in loaded.items() if row.scope == "root"} == T1_ROOT
    assert {name for name, row in loaded.items() if row.scope == "variable"} == T1_VARIABLE

    table = load_artifact_table()
    assert len(table) == 8, sorted(table)
    requesters = {part.strip().split(" (")[0] for row in table.values() for part in row.requester.split(",")}
    assert requesters >= T2_REQUESTERS, requesters
    assert len([row for row in table.values() if not row.produced]) == 1

    assert {kind for row in loaded.values() for kind in row.kinds} <= set(table)


def test_an_unknown_key_in_either_file_is_refused_at_load(tmp_path: Path):
    """Property: a misspelled key, an unknown top-level table or a foreign artifact kind is an error at load.

    Plausible wrong implementation: a loader that reads the keys it knows and ignores the rest, so a typo such as
    `tiers` leaves an attribute silently untiered.

    Killed by: dropping the unknown-key check in either loader.
    """
    with pytest.raises(RegistryError, match="extra"):
        load_artifact_table(_write(tmp_path / "table.toml", _ARTIFACT + "extra = 1\n"))
    with pytest.raises(RegistryError, match="other"):
        load_artifact_table(_write(tmp_path / "stray.toml", _ARTIFACT + "\n[other]\nx = 1\n"))

    good = load_artifact_table(_write(tmp_path / "good.toml", _ARTIFACT))
    assert set(good) == {"a"}

    ok = load_attribute_registry(_write(tmp_path / "ok.toml", f"[attributes.t]\n{_ATTRIBUTE}"), good)
    assert set(ok) == {"t"}
    with pytest.raises(RegistryError, match="tiers"):
        load_attribute_registry(_write(tmp_path / "typo.toml", f"[attributes.t]\n{_ATTRIBUTE}tiers = 1\n"), good)
    with pytest.raises(RegistryError, match="not in the table"):
        load_attribute_registry(
            _write(tmp_path / "kind.toml", "[attributes.t]\n" + _ATTRIBUTE.replace('["a"]', '["zz"]')), good
        )
    with pytest.raises(RegistryError, match="scope"):
        load_attribute_registry(
            _write(tmp_path / "scope.toml", f"[attributes.t]\n{_ATTRIBUTE.replace('root', 'global')}"), good
        )
    with pytest.raises(RegistryError, match="lacks"):
        load_attribute_registry(
            _write(tmp_path / "missing.toml", '[attributes.t]\nscope = "root"\ntier = "minimum"\nkinds = ["a"]\n'),
            good,
        )


def test_check_attributes_accepts_a_dataset_that_carries_only_declared_attributes():
    """Property: a dataset limited to the declared attributes passes, so the refusals below are not a blanket no.

    Plausible wrong implementation: a check that refuses every attribute, or one that applies the root rows to
    variables.

    Killed by: making `check_attributes` raise unconditionally.
    """
    check_attributes(_dataset(_series_kind()), _series_kind())


def test_check_attributes_refuses_an_undeclared_attribute_and_names_it():
    """Property: an attribute the registry does not declare is refused at the root and on a variable, named.

    Plausible wrong implementations: only the root attributes are checked, the refusal does not name the offender,
    or a variable's attribute is accepted because another variable declares it (`vertical_datum` is declared for
    the water-level variables only).

    Killed by: skipping the variable loop, or matching a variable attribute against the union of all variables.
    """
    kind = _series_kind()

    root = _dataset(kind)
    root.attrs["not_declared_anywhere"] = "x"
    with pytest.raises(RegistryError, match="not_declared_anywhere"):
        check_attributes(root, kind)

    variable = _dataset(kind)
    variable["water_level"].attrs["not_declared_either"] = "x"
    with pytest.raises(RegistryError, match="not_declared_either"):
        check_attributes(variable, kind)

    wrong_variable = xr.Dataset({"rain": ("timestep", np.zeros(3))}, attrs=_declared_root(kind))
    wrong_variable["rain"].attrs.update({"units": "mm", "long_name": "rain", "vertical_datum": "NAVD88"})
    with pytest.raises(RegistryError, match="vertical_datum"):
        check_attributes(wrong_variable, kind)

    declaration = _dataset(kind)
    declaration["water_level"].attrs["dtype"] = "float64"
    with pytest.raises(RegistryError, match="dtype"):
        check_attributes(declaration, kind)


@pytest.mark.parametrize("name", WALL_CLOCK)
def test_check_attributes_refuses_each_wall_clock_attribute_at_the_root_and_on_a_variable(name: str):
    """Property: a wall-clock or coverage attribute is refused wherever it sits, naming it.

    Plausible wrong implementations: only the exact names are matched and the `time_coverage_*` and `geospatial_*`
    families slip through, or only the root is scanned.

    Killed by: removing the prefix match, or the variable scan.
    """
    kind = _series_kind()

    root = _dataset(kind)
    root.attrs[name] = "2026-01-01"
    with pytest.raises(RegistryError, match=name):
        check_attributes(root, kind)

    variable = _dataset(kind)
    variable["water_level"].attrs[name] = "2026-01-01"
    with pytest.raises(RegistryError, match=name):
        check_attributes(variable, kind)


def test_check_attributes_names_every_refused_attribute_in_one_error():
    """Property: one error names every refused attribute, not only the first found.

    Plausible wrong implementation: raising at the first offender, so a producer fixes faults one run at a time.

    Killed by: raising inside the loops.
    """
    kind = _series_kind()
    dataset = _dataset(kind)
    dataset.attrs["date_created"] = "2026-01-01"
    dataset.attrs["stray"] = "x"
    dataset["water_level"].attrs["other_stray"] = "x"
    with pytest.raises(RegistryError) as raised:
        check_attributes(dataset, kind)
    for name in ("date_created", "stray", "other_stray"):
        assert name in str(raised.value)


def test_an_attribute_is_refused_for_a_kind_that_does_not_declare_it():
    """Property: declarations are per artifact kind: `parent_id` belongs to the generated series alone.

    Plausible wrong implementation: one registry-wide set of names, applied to every kind.

    Killed by: ignoring `kind` in `check_attributes`.
    """
    series = _series_kind()
    other = next(kind for kind, row in load_artifact_table().items() if row.produced and kind != series)
    assert "parent_id" in {row.name for row in attributes_for(series)}
    assert "parent_id" not in {row.name for row in attributes_for(other)}

    dataset = _dataset(other)
    dataset.attrs["parent_id"] = "sha256:" + "0" * 64
    with pytest.raises(RegistryError, match="parent_id"):
        check_attributes(dataset, other)


def test_check_artifact_refuses_a_kind_outside_the_table():
    """Property: a kind not in the table is refused naming it, by `check_artifact`, `attributes_for` and `check_attributes`.

    Plausible wrong implementation: an unknown kind quietly has no declared attributes, so the refusal that follows
    blames an attribute and not the kind.

    Killed by: returning an empty row for an unknown kind.
    """
    assert check_artifact(_series_kind()).produced is True
    with pytest.raises(RegistryError, match="no_such_artifact"):
        check_artifact("no_such_artifact")
    with pytest.raises(RegistryError, match="no_such_artifact"):
        attributes_for("no_such_artifact")
    with pytest.raises(RegistryError, match="no_such_artifact"):
        check_attributes(xr.Dataset(), "no_such_artifact")


def test_the_default_paths_are_the_package_data_files():
    """Property: the default paths are the package's own TOML files, resolved from the module and not the cwd.

    Plausible wrong implementation: a path resolved against the working directory.

    Killed by: a relative default path.
    """
    assert registry.ATTRIBUTE_REGISTRY_PATH.is_file()
    assert registry.ARTIFACT_TABLE_PATH.is_file()
    assert registry.ATTRIBUTE_REGISTRY_PATH.parent == Path(registry.__file__).resolve().parent


def test_the_mean_sea_level_term_carries_the_declared_water_level_attributes():
    """Property: the mean-sea-level term is one of the water-level variables the registry declares the three vertical
    attributes for, so a publication of the sampled form passes `check_attributes`."""
    kind = _series_kind()
    dataset = xr.Dataset(
        {"mean_sea_level_term": ("timestep", np.zeros(3))},
        coords={"timestep": np.arange(3)},
        attrs=_declared_root(kind),
    )
    dataset["mean_sea_level_term"].attrs.update(
        {
            "units": "m",
            "long_name": "mean sea level term",
            "vertical_datum": "NAVD88",
            "tidal_epoch": "1983-2001",
            "elevation_meaning": "absolute",
        }
    )
    check_attributes(dataset, kind)
