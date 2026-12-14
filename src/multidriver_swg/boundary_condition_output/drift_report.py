"""The drift report: how the published contract departs from the input hhemt reads, and the gate that says it is stale.

The report has two tiers, both read from one pinned hhemt commit with `git show` and `git grep` and never from a working
tree. Tier 1 is reflected from hhemt's `analysis_config`: every field named `weather_*` or `water_level_boundary_*`, and
`rainfall_units`. Tier 2 is `drift_register.toml`, the curated register of the invariants hhemt enforces at its weather
read sites, each row citing one `# FORCING-READ:` marker line at the pin. The census is every such marker line under
`src/` at a commit, as sorted (path, line text) pairs, so a marker that only moves to another line number does not move it.

`drift_pin.toml` records the pin commit, the digest of the sorted tier-1 field names and the digest of the census at that
commit, and the names of the reference analysis and system configurations. `generate_report` builds the report at the pin
and refuses a register that does not match what the pin reads. `snapshot_status` is the gate: it resolves the clone's
HEAD once, computes both digests at that one commit and compares them with the pin's, so a later commit that changes
neither tier is `current`. This system takes no hhemt dependency: it runs `git` against a clone and nothing else.

`resolve_clone` finds the clone through the estate's path-binding document, which the environment names the way the
estate tests of this repository already do. The report only ever states a departure. Nothing here changes what is published.
"""

from __future__ import annotations

import ast
import hashlib
import os
import subprocess
import tomllib
from collections.abc import Iterable
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from multidriver_swg.boundary_condition_output.registry import RegistryError, check_artifact
from multidriver_swg.run_configuration.path_resolver import (
    PathKey,
    PathResolutionError,
    load_bindings,
    resolve,
)

PACKAGE_DIR = Path(__file__).resolve().parent
REGISTER_PATH = PACKAGE_DIR / "drift_register.toml"
PIN_PATH = PACKAGE_DIR / "drift_pin.toml"

BINDINGS_VARIABLE = "MULTIDRIVER_SWG_PATH_BINDINGS"
CLONE_KEY_VARIABLE = "MULTIDRIVER_SWG_HHEMT_CLONE_KEY"
REQUIRE_ESTATE_VARIABLE = "MULTIDRIVER_SWG_REQUIRE_ESTATE"

ANALYSIS_PATH = "src/hhemt/config/analysis.py"
ANALYSIS_CLASS = "analysis_config"
TIER1_PREFIXES = ("weather_", "water_level_boundary_")
TIER1_EXTRA_FIELDS = ("rainfall_units",)
SOURCE_ROOT = "src"
MARKER = "# FORCING-READ:"

STATUSES = ("conforms", "departs", "declared-not-read")
CURRENT = "current"
STALE_TIER_1 = "stale-tier-1"
STALE_CENSUS = "stale-census"
STALE_BOTH = "stale-both"

TIER_1 = "tier 1"
TIER_2 = "tier 2"
COLUMNS = ("artifact", "variable or property", "tier", "hhemt site", "published value", "status")

_PIN_KEYS = {"commit", "tier1_sha256", "census_sha256", "reference_analysis", "reference_system"}
_TIER1_ROW_KEYS = {"artifact", "published", "status"}
_TIER2_ROW_KEYS = {"artifact", "requirement", "site", "published", "status"}
_CONTAINER_ROW_KEYS = _TIER2_ROW_KEYS
_REGISTER_TABLES = {"tier1", "tier2", "containers"}


class DriftReportError(ValueError):
    """A pin, register or hhemt commit the report cannot be built from."""


class CloneAbsentError(Exception):
    """The estate names no usable hhemt clone; the message names the document, the key and every path tried."""


@dataclass(frozen=True)
class Pin:
    """The hhemt commit the report is generated at, and the two digests it must still reproduce."""

    commit: str
    tier1_sha256: str
    census_sha256: str
    reference_analysis: str
    reference_system: str


@dataclass(frozen=True)
class CensusEntry:
    """One `# FORCING-READ:` marker line of hhemt's `src/` at a commit."""

    path: str
    line: int
    text: str

    @property
    def site(self) -> str:
        return f"{self.path}:{self.line}"


@dataclass(frozen=True)
class RegisterRow:
    """One curated row of the register: a published value against one hhemt requirement.

    `site` is `None` for a tier-1 row, whose hhemt site is the field's own line in the analysis configuration.
    """

    key: str
    artifact: str
    published: str
    status: str
    requirement: str | None = None
    site: str | None = None


@dataclass(frozen=True)
class Register:
    tier1: dict[str, RegisterRow]
    tier2: dict[str, RegisterRow]
    containers: dict[str, RegisterRow]


@dataclass(frozen=True)
class ReportRow:
    """One row of the drift report."""

    artifact: str
    item: str
    tier: str
    hhemt_site: str
    published: str
    status: str


@dataclass(frozen=True)
class SnapshotStatus:
    """The gate's verdict on a clone's HEAD against the pin.

    `verdict` is `current`, `stale-tier-1`, `stale-census` or `stale-both`. `message` names the tier that moved, the pin
    commit and the HEAD commit, and is what a failing gate shows.
    """

    verdict: str
    head: str
    pin_commit: str
    message: str

    @property
    def current(self) -> bool:
        return self.verdict == CURRENT


# ---- reading hhemt through git ----------------------------------------------------------------------------------------


def _git(clone: str | Path, *args: str, allow_status: tuple[int, ...] = (0,)) -> str:
    """The standard output of `git -C clone args`, refusing a status outside `allow_status`."""
    completed = subprocess.run(
        ["git", "-C", str(clone), *args], capture_output=True, text=True, encoding="utf-8", check=False
    )
    if completed.returncode not in allow_status:
        raise DriftReportError(
            f"git -C {clone} {' '.join(args)} exited {completed.returncode}: {completed.stderr.strip()}"
        )
    return completed.stdout


def resolve_commit(clone: str | Path, revision: str) -> str:
    """The full commit hash of `revision` in `clone`."""
    return _git(clone, "rev-parse", "--verify", f"{revision}^{{commit}}").strip()


def show_file(clone: str | Path, commit: str, path: str) -> str:
    """The text of `path` at `commit`, read from the object store."""
    return _git(clone, "show", f"{commit}:{path}")


def tier1_fields(clone: str | Path, commit: str) -> dict[str, int]:
    """Tier 1 at `commit`: each reflected field name of `analysis_config`, with its line in the analysis configuration."""
    tree = ast.parse(show_file(clone, commit, ANALYSIS_PATH), filename=ANALYSIS_PATH)
    classes = [node for node in tree.body if isinstance(node, ast.ClassDef) and node.name == ANALYSIS_CLASS]
    if len(classes) != 1:
        raise DriftReportError(f"{ANALYSIS_PATH} at {commit} defines {len(classes)} classes named {ANALYSIS_CLASS!r}")
    fields: dict[str, int] = {}
    for node in classes[0].body:
        if isinstance(node, ast.AnnAssign) and isinstance(node.target, ast.Name):
            name = node.target.id
            if name.startswith(TIER1_PREFIXES) or name in TIER1_EXTRA_FIELDS:
                fields[name] = node.lineno
    return dict(sorted(fields.items()))


def tier1_digest(field_names: Iterable[str]) -> str:
    """The sha256 of the sorted tier-1 field names, one per line."""
    text = "".join(f"{name}\n" for name in sorted(field_names))
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def census(clone: str | Path, commit: str) -> tuple[CensusEntry, ...]:
    """Every `# FORCING-READ:` line under `src/` at `commit`, sorted by path then line text then line."""
    output = _git(clone, "grep", "-n", "-I", "-F", "--no-color", MARKER, commit, "--", SOURCE_ROOT, allow_status=(0, 1))
    prefix = f"{commit}:"
    entries: list[CensusEntry] = []
    for raw in output.splitlines():
        if not raw.startswith(prefix):
            raise DriftReportError(f"unreadable git grep line {raw!r} at {commit}")
        path, number, text = raw[len(prefix) :].split(":", 2)
        entries.append(CensusEntry(path=path, line=int(number), text=text.strip()))
    return tuple(sorted(entries, key=lambda entry: (entry.path, entry.text, entry.line)))


def census_digest(entries: tuple[CensusEntry, ...]) -> str:
    """The sha256 of the sorted (path, line text) pairs of `entries`, line numbers excluded."""
    pairs = sorted((entry.path, entry.text) for entry in entries)
    text = "".join(f"{path}\t{line}\n" for path, line in pairs)
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


# ---- the pin and the register -----------------------------------------------------------------------------------------


def _load_toml(path: Path) -> dict[str, Any]:
    with path.open("rb") as handle:
        return tomllib.load(handle)


def _row_text(path: Path, owner: str, row: dict[str, Any], key: str) -> str:
    value = row[key]
    if not isinstance(value, str) or not value:
        raise DriftReportError(f"{path.name}: {owner} key {key!r} must be non-empty text, not {value!r}")
    return value


def load_pin(path: Path = PIN_PATH) -> Pin:
    """The pin recorded in `path`, refusing an unknown or missing key."""
    document = _load_toml(path)
    if set(document) != {"pin"}:
        raise DriftReportError(f"{path.name} holds only [pin]; found {sorted(document)}")
    row = document["pin"]
    unknown, missing = sorted(set(row) - _PIN_KEYS), sorted(_PIN_KEYS - set(row))
    if unknown or missing:
        raise DriftReportError(f"{path.name}: [pin] has unknown key(s) {unknown} and lacks key(s) {missing}")
    return Pin(**{key: _row_text(path, "[pin]", row, key) for key in sorted(_PIN_KEYS)})


def _load_rows(path: Path, table: str, rows: object, allowed: set[str]) -> dict[str, RegisterRow]:
    if not isinstance(rows, dict) or not rows:
        raise DriftReportError(f"{path.name} declares no rows under [{table}]")
    loaded: dict[str, RegisterRow] = {}
    for key, row in rows.items():
        owner = f"[{table}.{key}]"
        if not isinstance(row, dict):
            raise DriftReportError(f"{path.name}: {owner} is not a table")
        unknown, missing = sorted(set(row) - allowed), sorted(allowed - set(row))
        if unknown or missing:
            raise DriftReportError(f"{path.name}: {owner} has unknown key(s) {unknown} and lacks key(s) {missing}")
        status = _row_text(path, owner, row, "status")
        if status not in STATUSES:
            raise DriftReportError(f"{path.name}: {owner} has the status {status!r}; the statuses are {list(STATUSES)}")
        artifact = _row_text(path, owner, row, "artifact")
        try:
            check_artifact(artifact)
        except RegistryError as error:
            raise DriftReportError(f"{path.name}: {owner} {error}") from error
        loaded[key] = RegisterRow(
            key=key,
            artifact=artifact,
            published=_row_text(path, owner, row, "published"),
            status=status,
            requirement=_row_text(path, owner, row, "requirement") if "requirement" in allowed else None,
            site=_row_text(path, owner, row, "site") if "site" in allowed else None,
        )
    return loaded


def load_register(path: Path = REGISTER_PATH) -> Register:
    """The curated register in `path`, refusing an unknown table, key or status and an artifact outside the table."""
    document = _load_toml(path)
    unknown = sorted(set(document) - _REGISTER_TABLES)
    if unknown:
        raise DriftReportError(
            f"{path.name} has the unknown top-level table(s) {unknown}; it holds {sorted(_REGISTER_TABLES)}"
        )
    return Register(
        tier1=_load_rows(path, "tier1", document.get("tier1"), _TIER1_ROW_KEYS),
        tier2=_load_rows(path, "tier2", document.get("tier2"), _TIER2_ROW_KEYS),
        containers=_load_rows(path, "containers", document.get("containers"), _CONTAINER_ROW_KEYS),
    )


# ---- the report -------------------------------------------------------------------------------------------------------


def _cited(site: str, owner: str, by_site: dict[str, CensusEntry]) -> CensusEntry:
    if site not in by_site:
        raise DriftReportError(
            f"{owner} cites {site}, which is not a {MARKER} line at the pin; the marker lines are {sorted(by_site)}"
        )
    return by_site[site]


def generate_report(clone: str | Path, pin: Pin | None = None, register: Register | None = None) -> list[ReportRow]:
    """The drift report at the pin: tier 1 in field order, then the containers and tier 2 in register order.

    Both pinned digests are reproduced at the pin commit first, so a pin that no longer describes its own commit is
    refused. The register must hold one tier-1 row for each reflected field and one tier-2 or container row citing each
    marker line of the census, and every cited site must carry a marker at the pin.
    """
    pin = load_pin() if pin is None else pin
    register = load_register() if register is None else register
    commit = resolve_commit(clone, pin.commit)
    fields = tier1_fields(clone, commit)
    entries = census(clone, commit)
    if tier1_digest(fields) != pin.tier1_sha256:
        raise DriftReportError(f"the tier-1 field names at {commit} do not hash to the pin's {pin.tier1_sha256}")
    if census_digest(entries) != pin.census_sha256:
        raise DriftReportError(f"the {MARKER} census at {commit} does not hash to the pin's {pin.census_sha256}")
    for name in (pin.reference_analysis, pin.reference_system):
        show_file(clone, commit, name)

    unregistered = sorted(set(fields) - set(register.tier1))
    unreflected = sorted(set(register.tier1) - set(fields))
    if unregistered or unreflected:
        raise DriftReportError(
            f"the register's tier-1 rows differ from the fields at {commit}: no row for {unregistered}; "
            f"a row for no field {unreflected}"
        )
    by_site = {entry.site: entry for entry in entries}
    rows: list[ReportRow] = []
    for name, line in fields.items():
        row = register.tier1[name]
        rows.append(ReportRow(row.artifact, name, TIER_1, f"{ANALYSIS_PATH}:{line}", row.published, row.status))
    cited: set[str] = set()
    for group, label in ((register.containers, "container"), (register.tier2, "tier 2 row")):
        for key, row in group.items():
            assert row.site is not None and row.requirement is not None
            entry = _cited(row.site, f"the {label} {key!r}", by_site)
            cited.add(entry.site)
            item = f"container {key}: {row.requirement}" if group is register.containers else row.requirement
            rows.append(
                ReportRow(
                    row.artifact,
                    item,
                    TIER_2,
                    f"{entry.site} ({entry.text.removeprefix(MARKER).strip()})",
                    row.published,
                    row.status,
                )
            )
    uncited = sorted(set(by_site) - cited)
    if uncited:
        raise DriftReportError(f"no register row cites the {MARKER} line(s) {uncited} of the census at {commit}")
    return rows


def render_markdown(rows: list[ReportRow], status: SnapshotStatus | None = None) -> str:
    """The report as one markdown table, with the gate's last state above it when `status` is given."""
    lines: list[str] = []
    if status is not None:
        lines += [f"Gate state: {status.verdict}. {status.message}", ""]
    lines.append("| " + " | ".join(COLUMNS) + " |")
    lines.append("|" + "---|" * len(COLUMNS))
    for row in rows:
        cells = (row.artifact, row.item, row.tier, row.hhemt_site, row.published, row.status)
        lines.append("| " + " | ".join(cell.replace("|", "\\|") for cell in cells) + " |")
    return "\n".join(lines) + "\n"


# ---- the gate ---------------------------------------------------------------------------------------------------------


def snapshot_status(clone: str | Path, pin: Pin | None = None) -> SnapshotStatus:
    """Compare the clone's current committed snapshot with the pin, tier by tier.

    HEAD is resolved once and both digests are computed at that one commit. The working tree is never read.
    """
    pin = load_pin() if pin is None else pin
    head = resolve_commit(clone, "HEAD")
    tier1_moved = tier1_digest(tier1_fields(clone, head)) != pin.tier1_sha256
    census_moved = census_digest(census(clone, head)) != pin.census_sha256
    if tier1_moved and census_moved:
        verdict, moved = STALE_BOTH, f"both tier 1 (the field names) and the {MARKER} census"
    elif tier1_moved:
        verdict, moved = STALE_TIER_1, "tier 1 (the field names of analysis_config)"
    elif census_moved:
        verdict, moved = STALE_CENSUS, f"the {MARKER} census"
    else:
        return SnapshotStatus(CURRENT, head, pin.commit, f"both digests at {head} equal the pin at {pin.commit}.")
    return SnapshotStatus(
        verdict,
        head,
        pin.commit,
        f"{moved} moved between the pin {pin.commit} and HEAD {head}; regenerate the report and re-pin.",
    )


# ---- finding the clone ------------------------------------------------------------------------------------------------


def _git_probe(path: Path, *args: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(["git", "-C", str(path), "rev-parse", *args], capture_output=True, text=True, check=False)


def resolve_clone(environ: dict[str, str] | None = None) -> Path:
    """The root of the hhemt checkout the estate's binding document names, or `CloneAbsentError` naming what was tried.

    The document comes from `MULTIDRIVER_SWG_PATH_BINDINGS` and the key from `MULTIDRIVER_SWG_HHEMT_CLONE_KEY`. The
    resolved path must be the root of a checkout with a commit: `git rev-parse --show-toplevel` must print a path whose
    canonical form equals the resolved path's, and `git rev-parse --verify HEAD` must succeed.
    """
    env = os.environ if environ is None else environ
    document, key = env.get(BINDINGS_VARIABLE), env.get(CLONE_KEY_VARIABLE)
    if not document or not key:
        raise CloneAbsentError(
            f"the hhemt clone is not bound: {BINDINGS_VARIABLE} (document {document!r}) and {CLONE_KEY_VARIABLE} "
            f"(key {key!r}) must both be set"
        )
    try:
        path = resolve(PathKey.parse(key), load_bindings(document), document)
    except PathResolutionError as error:
        raise CloneAbsentError(
            f"the key {key!r} does not resolve in the binding document {document}: {error}"
        ) from error
    tried = f"document {document}, key {key!r}, path {path}"
    if not path.is_dir():
        raise CloneAbsentError(f"the resolved path is not a directory ({tried})")
    top, head = _git_probe(path, "--show-toplevel"), _git_probe(path, "--verify", "HEAD")
    if top.returncode != 0 or Path(top.stdout.strip()).resolve() != path.resolve():
        raise CloneAbsentError(
            f"the resolved path is not the root of a git checkout ({tried}); git printed {top.stdout.strip()!r}"
        )
    if head.returncode != 0:
        raise CloneAbsentError(
            f"git rev-parse --verify HEAD rejects the resolved path ({tried}): {head.stderr.strip()}"
        )
    return path


def main() -> int:
    """Print the report at the pin, with the gate's state against the clone's HEAD, for the clone the estate binds."""
    clone = resolve_clone()
    print(render_markdown(generate_report(clone), snapshot_status(clone)), end="")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
