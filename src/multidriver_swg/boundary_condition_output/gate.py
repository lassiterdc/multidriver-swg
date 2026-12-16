"""The publication gate: the one route that writes a publication to a final path.

`publish(publication, destination, container)` runs every check the publication's kind requires (`checks.toml`), writes
the publication to a private sibling name `{destination}.staging-{uuid4}`, and commits it with no clobber. Nothing
reaches the destination unless every required check has passed.

The check table is declared data. `load_check_table` reads `checks.toml`, which names per artifact kind the required
checks and per check the function it calls, and refuses, before any check runs, a kind the artifact table does not
declare, a required check with no row, a function that does not import and a row no kind requires. A kind the table
does not list has no required set and is refused, so a smaller check set is never the silent outcome of a deleted row.

The commit is no-clobber at the commit itself. The gate creates `{destination}.lock` with `O_CREAT | O_EXCL`, refuses if
the lock or the destination exists, renames the staging name to the destination while holding the lock, and removes the
lock. A destination that exists, or that appears between the checks and the commit, is refused with its bytes unchanged,
and a lock left by a crashed publisher is refused naming its path. Every refusal removes only this publisher's own
staging name and its own lock: a destination absent before the call stays absent and a destination another publisher
owns is not touched. `commit_no_clobber`, `lock_path`, `staging_path` and `refuse_if_present` are the steps `publish`
is built from and the ones the Zarr container's region commit (`zarr_store.commit_regions`) shares, so both routes to a
final path commit under one rule.
"""

from __future__ import annotations

import importlib
import os
import shutil
import tomllib
import uuid
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Any

from multidriver_swg.boundary_condition_output.registry import PACKAGE_DIR, load_artifact_table
from multidriver_swg.boundary_condition_output.writer import PublicationRefusal, write_file

if TYPE_CHECKING:
    from collections.abc import Callable

    from multidriver_swg.boundary_condition_output.container import Container
    from multidriver_swg.boundary_condition_output.writer import Publication

CHECKS_PATH = PACKAGE_DIR / "checks.toml"

_TOP_LEVEL_KEYS = {"kinds", "checks"}
_KIND_KEYS = {"required"}
_CHECK_KEYS = {"function"}


class CheckTableError(PublicationRefusal):
    """A check table the gate cannot use, or a publication whose kind the table gives no required checks."""


class DestinationRefusal(PublicationRefusal):
    """A destination that exists, or that another publisher created, which the gate never overwrites."""


class LockRefusal(PublicationRefusal):
    """A lock file at `{destination}.lock`, left by a crashed publisher or held by a concurrent one."""


@dataclass(frozen=True)
class CheckTable:
    """The loaded check table: each kind's required check names in run order, and each check's resolved function."""

    required: dict[str, tuple[str, ...]]
    functions: dict[str, Callable[[Publication, Any], None]]


def _table(path: Path, owner: str, document: dict[str, Any], key: str) -> dict[str, Any]:
    """The sub-table `key` of `document`, refusing anything that is not a table of tables."""
    rows = document.get(key)
    if not isinstance(rows, dict) or not rows:
        raise CheckTableError(f"{path.name}: declares no rows under [{key}]")
    for name, row in rows.items():
        if not isinstance(row, dict):
            raise CheckTableError(f"{path.name}: {owner} {name!r} under [{key}] is not a table")
    return rows


def _resolve(path: Path, name: str, spec: object) -> Callable[[Publication, Any], None]:
    """The function `module:attribute` names, refusing text that is not of that form or does not import."""
    if not isinstance(spec, str) or spec.count(":") != 1 or not all(spec.split(":")):
        raise CheckTableError(f"{path.name}: check {name!r} function must be text 'module:attribute', not {spec!r}")
    module_name, attribute = spec.split(":")
    try:
        function = getattr(importlib.import_module(module_name), attribute)
    except (ImportError, AttributeError) as error:
        raise CheckTableError(f"{path.name}: check {name!r} function {spec!r} does not import: {error}") from error
    if not callable(function):
        raise CheckTableError(f"{path.name}: check {name!r} function {spec!r} is not callable")
    return function


def load_check_table(path: Path | None = None) -> CheckTable:
    """The check table at `path` (`CHECKS_PATH` when omitted), validated whole before any check runs.

    Refuses an unknown key, a kind outside the artifact table, a kind with no required check, a required check with no
    row, a row no kind requires, and a function that does not import.
    """
    path = CHECKS_PATH if path is None else path
    with path.open("rb") as handle:
        document = tomllib.load(handle)
    unknown = sorted(set(document) - _TOP_LEVEL_KEYS)
    if unknown:
        raise CheckTableError(f"{path.name} has the unknown top-level key(s) {unknown}; it holds [kinds] and [checks]")
    kinds = _table(path, "kind", document, "kinds")
    checks = _table(path, "check", document, "checks")
    artifacts = load_artifact_table()
    required: dict[str, tuple[str, ...]] = {}
    for kind, row in kinds.items():
        if kind not in artifacts:
            raise CheckTableError(f"{path.name}: the kind {kind!r} is not in the artifact table {sorted(artifacts)}")
        if set(row) - _KIND_KEYS or "required" not in row:
            raise CheckTableError(f"{path.name}: kind {kind!r} must hold exactly the key 'required'")
        names = row["required"]
        if not isinstance(names, list) or not names or not all(isinstance(name, str) for name in names):
            raise CheckTableError(f"{path.name}: kind {kind!r} 'required' must be a non-empty list of text")
        absent = [name for name in names if name not in checks]
        if absent:
            raise CheckTableError(f"{path.name}: kind {kind!r} requires {absent}, which have no [checks] row")
        required[kind] = tuple(names)
    unrequired = sorted(set(checks) - {name for names in required.values() for name in names})
    if unrequired:
        raise CheckTableError(f"{path.name}: the [checks] row(s) {unrequired} are required by no kind")
    functions: dict[str, Callable[[Publication, Any], None]] = {}
    for name, row in checks.items():
        if set(row) - _CHECK_KEYS or "function" not in row:
            raise CheckTableError(f"{path.name}: check {name!r} must hold exactly the key 'function'")
        functions[name] = _resolve(path, name, row["function"])
    return CheckTable(required=required, functions=functions)


def remove_path(path: Path) -> None:
    """Remove `path` if it exists, as a file or as a store directory."""
    if path.is_dir() and not path.is_symlink():
        shutil.rmtree(path, ignore_errors=True)
    else:
        path.unlink(missing_ok=True)


def run_checks(publication: Publication, table: CheckTable) -> None:
    """Run each check `table` requires of `publication.kind`, in order, stopping at the first refusal."""
    try:
        names = table.required[publication.kind]
    except KeyError:
        raise CheckTableError(
            f"the check table has no required checks for the kind {publication.kind!r}; its kinds are {sorted(table.required)}"
        ) from None
    for name in names:
        table.functions[name](publication, publication.inputs)


def lock_path(destination: Path) -> Path:
    """The lock file `{destination}.lock` a publisher holds while it commits to `destination`."""
    return destination.with_name(f"{destination.name}.lock")


def staging_path(destination: Path) -> Path:
    """A fresh private sibling name `{destination}.staging-{uuid4}`, in the destination's own directory."""
    return destination.with_name(f"{destination.name}.staging-{uuid.uuid4()}")


def refuse_if_present(destination: Path) -> None:
    """Refuse a destination or a lock that already exists."""
    lock = lock_path(destination)
    if lock.exists():
        raise LockRefusal(f"the lock {lock} exists: another publisher holds it or a crashed publisher left it")
    if destination.exists():
        raise DestinationRefusal(f"the destination {destination} exists and is not overwritten")


def commit_no_clobber(staging: Path, destination: Path) -> None:
    """Rename `staging` to `destination` while holding `{destination}.lock`, refusing a destination that exists.

    The lock is created with `O_CREAT | O_EXCL` and removed on every exit. A lock or a destination that exists is
    refused, and `staging` is left for the caller to remove: this function removes nothing but its own lock.
    """
    lock = lock_path(destination)
    try:
        os.close(os.open(lock, os.O_CREAT | os.O_EXCL | os.O_WRONLY))
    except FileExistsError:
        raise LockRefusal(
            f"the lock {lock} exists: another publisher holds it or a crashed publisher left it"
        ) from None
    try:
        if destination.exists():
            raise DestinationRefusal(f"the destination {destination} exists and is not overwritten")
        os.rename(staging, destination)
    finally:
        lock.unlink(missing_ok=True)


def publish(publication: Publication, destination: Path, container: Container) -> None:
    """Check `publication`, write it to a private sibling name and commit it to `destination` with no clobber.

    Raises a `PublicationRefusal` naming the check and what failed. A refusal leaves a destination that was absent
    absent and one that exists byte-identical, and removes only the staging name and the lock this call created.
    """
    destination = Path(destination)
    refuse_if_present(destination)
    run_checks(publication, load_check_table())

    staging = staging_path(destination)
    try:
        write_file(publication, staging, container)
        commit_no_clobber(staging, destination)
    except BaseException:
        remove_path(staging)
        raise


__all__ = [
    "CHECKS_PATH",
    "CheckTable",
    "CheckTableError",
    "DestinationRefusal",
    "LockRefusal",
    "commit_no_clobber",
    "load_check_table",
    "lock_path",
    "publish",
    "refuse_if_present",
    "remove_path",
    "run_checks",
    "staging_path",
]
