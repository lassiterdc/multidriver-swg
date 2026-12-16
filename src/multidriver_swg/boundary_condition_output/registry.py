"""The attribute registry and the artifact table, and the refusals that read them.

`attribute_registry.toml` declares every attribute a publication may carry, and `artifact_table.toml` declares the
artifact kinds the system publishes. Both are package data read by one loader each, and each loader refuses a key it
does not know, so a typo in a file is an error at load and not an attribute that silently never applies.

`check_attributes` is the gate a dataset passes before it is written: an attribute the registry does not declare for
the artifact kind is refused, and so is any attribute that records when or where the file was made, because such an
attribute changes between two runs of the same inputs and would make the file's content identity depend on the clock.
`check_artifact` refuses a kind that is not in the table.
"""

from __future__ import annotations

import tomllib
from dataclasses import dataclass
from functools import cache
from pathlib import Path
from typing import TYPE_CHECKING, Any

from multidriver_swg.boundary_condition_output.writer import PublicationRefusal

if TYPE_CHECKING:
    import xarray as xr

    from multidriver_swg.boundary_condition_output.writer import GateInputs, Publication

PACKAGE_DIR = Path(__file__).resolve().parent
ATTRIBUTE_REGISTRY_PATH = PACKAGE_DIR / "attribute_registry.toml"
ARTIFACT_TABLE_PATH = PACKAGE_DIR / "artifact_table.toml"

SCOPES = ("root", "variable")
# `registry_only` rows are declarations the registry holds and no file carries: a variable's dtype and whether a text
# column may be missing. `check_attributes` therefore refuses them as written attributes.
TIERS = ("minimum", "recommended", "identity", "carried", "registry_only")
WRITTEN_TIERS = tuple(tier for tier in TIERS if tier != "registry_only")

# Attributes that record when or where a file was made. Each differs between two runs of the same inputs.
WALL_CLOCK_ATTRIBUTES = ("date_created", "date_modified", "history")
WALL_CLOCK_PREFIXES = ("time_coverage_", "geospatial_")

_ATTRIBUTE_KEYS = {"scope", "tier", "kinds", "variables", "value", "dtype"}
_REQUIRED_ATTRIBUTE_KEYS = {"scope", "tier", "kinds", "value"}
_ARTIFACT_KEYS = {"requester", "contract", "produced"}


class RegistryError(ValueError):
    """A registry or table file that cannot be read, or a dataset or kind the registry refuses."""


@dataclass(frozen=True)
class ArtifactRow:
    """One row of the artifact table."""

    kind: str
    requester: str
    contract: str
    produced: bool


@dataclass(frozen=True)
class AttributeRow:
    """One row of the attribute registry.

    `variables` is `None` for a variable-scope row that applies to every variable of the artifact.
    """

    name: str
    scope: str
    tier: str
    kinds: tuple[str, ...]
    variables: tuple[str, ...] | None
    value: str
    dtype: str | None


def _read(path: Path, table: str) -> dict[str, Any]:
    """The one table `table` of the TOML file at `path`, refusing any other top-level key."""
    with path.open("rb") as handle:
        document = tomllib.load(handle)
    unknown = sorted(set(document) - {table})
    if unknown:
        raise RegistryError(f"{path.name} has the unknown top-level key(s) {unknown}; it holds only [{table}]")
    rows = document.get(table)
    if not isinstance(rows, dict) or not rows:
        raise RegistryError(f"{path.name} declares no rows under [{table}]")
    return rows


def _strings(path: Path, owner: str, key: str, value: object) -> tuple[str, ...]:
    """`value` as a non-empty tuple of text, refusing anything else."""
    if not isinstance(value, list) or not value or not all(isinstance(item, str) for item in value):
        raise RegistryError(f"{path.name}: {owner} key {key!r} must be a non-empty list of text, not {value!r}")
    return tuple(value)


def _text(path: Path, owner: str, key: str, value: object) -> str:
    """`value` as text, refusing anything else."""
    if not isinstance(value, str):
        raise RegistryError(f"{path.name}: {owner} key {key!r} must be text, not {value!r}")
    return value


def _check_keys(path: Path, owner: str, row: dict[str, Any], allowed: set[str], required: set[str]) -> None:
    """Refuse a row with a key outside `allowed` or without a key of `required`."""
    unknown = sorted(set(row) - allowed)
    if unknown:
        raise RegistryError(
            f"{path.name}: {owner} has the unknown key(s) {unknown}; the known keys are {sorted(allowed)}"
        )
    missing = sorted(required - set(row))
    if missing:
        raise RegistryError(f"{path.name}: {owner} lacks the required key(s) {missing}")


def load_artifact_table(path: Path = ARTIFACT_TABLE_PATH) -> dict[str, ArtifactRow]:
    """Every row of the artifact table at `path`, keyed by artifact kind, refusing an unknown key."""
    artifacts: dict[str, ArtifactRow] = {}
    for kind, row in _read(path, "artifacts").items():
        owner = f"artifact {kind!r}"
        if not isinstance(row, dict):
            raise RegistryError(f"{path.name}: {owner} is not a table")
        _check_keys(path, owner, row, _ARTIFACT_KEYS, _ARTIFACT_KEYS)
        if not isinstance(row["produced"], bool):
            raise RegistryError(f"{path.name}: {owner} key 'produced' must be true or false, not {row['produced']!r}")
        artifacts[kind] = ArtifactRow(
            kind=kind,
            requester=_text(path, owner, "requester", row["requester"]),
            contract=_text(path, owner, "contract", row["contract"]),
            produced=row["produced"],
        )
    return artifacts


def load_attribute_registry(
    path: Path = ATTRIBUTE_REGISTRY_PATH, artifacts: dict[str, ArtifactRow] | None = None
) -> dict[str, AttributeRow]:
    """Every row of the attribute registry at `path`, keyed by attribute name, refusing an unknown key.

    Each kind a row names must be a kind of `artifacts`, which defaults to the shipped artifact table.
    """
    known_kinds = load_artifact_table() if artifacts is None else artifacts
    registry: dict[str, AttributeRow] = {}
    for name, row in _read(path, "attributes").items():
        owner = f"attribute {name!r}"
        if not isinstance(row, dict):
            raise RegistryError(f"{path.name}: {owner} is not a table")
        _check_keys(path, owner, row, _ATTRIBUTE_KEYS, _REQUIRED_ATTRIBUTE_KEYS)
        scope = _text(path, owner, "scope", row["scope"])
        if scope not in SCOPES:
            raise RegistryError(f"{path.name}: {owner} has the scope {scope!r}; the scopes are {list(SCOPES)}")
        tier = _text(path, owner, "tier", row["tier"])
        if tier not in TIERS:
            raise RegistryError(f"{path.name}: {owner} has the tier {tier!r}; the tiers are {list(TIERS)}")
        kinds = _strings(path, owner, "kinds", row["kinds"])
        outside = sorted(set(kinds) - set(known_kinds))
        if outside:
            raise RegistryError(
                f"{path.name}: {owner} names the artifact kind(s) {outside}, which are not in the table"
            )
        variables = None
        if "variables" in row:
            if scope != "variable":
                raise RegistryError(f"{path.name}: {owner} is root scope and cannot name variables")
            variables = _strings(path, owner, "variables", row["variables"])
        registry[name] = AttributeRow(
            name=name,
            scope=scope,
            tier=tier,
            kinds=kinds,
            variables=variables,
            value=_text(path, owner, "value", row["value"]),
            dtype=_text(path, owner, "dtype", row["dtype"]) if "dtype" in row else None,
        )
    return registry


@cache
def _shipped_table() -> dict[str, ArtifactRow]:
    """The artifact table this package ships, read once."""
    return load_artifact_table()


@cache
def _shipped_registry() -> dict[str, AttributeRow]:
    """The attribute registry this package ships, read once."""
    return load_attribute_registry(artifacts=_shipped_table())


def check_artifact(kind: str) -> ArtifactRow:
    """The artifact table's row for `kind`, refusing a kind outside the table."""
    table = _shipped_table()
    if kind not in table:
        raise RegistryError(f"{kind!r} is not an artifact kind of the table; the kinds are {sorted(table)}")
    return table[kind]


def attributes_for(kind: str) -> tuple[AttributeRow, ...]:
    """The registry's declared attributes of `kind`, in file order, `registry_only` declarations included."""
    check_artifact(kind)
    return tuple(row for row in _shipped_registry().values() if kind in row.kinds)


def _is_wall_clock(name: str) -> bool:
    """Whether `name` records when or where a file was made."""
    return name in WALL_CLOCK_ATTRIBUTES or name.startswith(WALL_CLOCK_PREFIXES)


def check_attributes(dataset: xr.Dataset, kind: str) -> None:
    """Refuse a dataset that carries an attribute the registry does not declare for `kind`.

    A wall-clock or coverage attribute is refused first, named as such, wherever it sits. Every other attribute must
    be declared with a written tier: a root attribute against the root rows of `kind`, and a variable's attribute
    against the variable rows of `kind` that apply to that variable. Every refusal is collected, so one error names
    them all.
    """
    rows = attributes_for(kind)
    root = {row.name for row in rows if row.scope == "root" and row.tier in WRITTEN_TIERS}
    refused: list[str] = []
    for name in dataset.attrs:
        if _is_wall_clock(name):
            refused.append(f"the root attribute {name!r} records when or where the file was made")
        elif name not in root:
            refused.append(f"the root attribute {name!r} is not declared for {kind!r}")
    for variable_name, variable in dataset.variables.items():
        declared = {
            row.name
            for row in rows
            if row.scope == "variable"
            and row.tier in WRITTEN_TIERS
            and (row.variables is None or variable_name in row.variables)
        }
        for name in variable.attrs:
            if _is_wall_clock(name):
                refused.append(
                    f"the attribute {name!r} of variable {variable_name!r} records when or where the file was made"
                )
            elif name not in declared:
                refused.append(f"the attribute {name!r} of variable {variable_name!r} is not declared for {kind!r}")
    if refused:
        raise RegistryError("; ".join(refused))


class AttributeRefusal(PublicationRefusal):
    """A publication carrying an attribute its artifact kind does not declare."""


def check_publication_attributes(publication: Publication, inputs: GateInputs) -> None:
    """The gate's attribute check: `check_attributes` of the publication's root dataset for its `kind`.

    Raises `AttributeRefusal` carrying every refusal `check_attributes` collected, and refuses an unknown kind.
    """
    del inputs
    try:
        check_attributes(publication.dataset, publication.kind)
    except RegistryError as error:
        raise AttributeRefusal(str(error)) from error
