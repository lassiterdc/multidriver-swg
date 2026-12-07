"""Keep a value a lift computed once, say what built it, and report how it compares with the value computed now.

An equivalence test decides on the value its lift recomputes in the same run, so a library difference
cannot explain a mismatch between the two sides. A value stored earlier is a second opinion only: it says
what the lift gave on some run, and it is trusted for nothing unless the inputs it was built from are the
inputs of this run. This module stores such a value beside the key it was built from, and compares it with
the recomputed value only when every part of the key still matches, as a report that is never `pass` or `fail`.

A stored value is `tests/correspondence/reference_values/{system}/{unit key slug}[__{part}].toml` beside its
codec payload (`.npz`). The key is the cut digests of the unit's stored texts, the lift digest, the digests
of the lift's fixtures and the environment identity, which is `UNCHARACTERIZED` until a container image and a
lockfile digest both exist. The stored-value comparison does not read the interpreter and library versions
recorded as diagnostics; `tests/test_test_environment.py` checks them against the test environment.
`store` is the separate act of regeneration and nothing here calls it while comparing.

`compare_stored` returns exactly one report and raises nothing. It never calls a `require_*` gate, because
each skips by raising and it runs inside an equivalence test, where a skip would suppress the verdict that
the recomputed value is given. It returns `NOT MEASURED {cause}` instead when the corpus record, the key
resolution or this unit's own stored texts report a finding. The stored-value state check, which decides no
verdict, calls `require_extractions` first.

Run as `python -m tests.correspondence.reference_values` with every stored value recorded under the running
interpreter, it prints one summary line and exits 0. When a stored value records another interpreter it migrates
the store instead: it recomputes each value under the running interpreter, compares it with the stored payload by
the comparison the equivalence tests use, and rewrites the store only when every move is one that
`tests/correspondence/reference_values_migration.toml` records and, for a rounding unit, stays within its bound.
"""

from __future__ import annotations

import contextlib
import importlib.metadata
import json
import re
import sys
import tomllib
import warnings
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd
import xarray as xr

from tests.correspondence import (
    compare,
    corpus_record,
    extent,
    extraction,
    extraction_check,
    fixtures,
    lift,
    value_codec,
)

REPO_ROOT = extraction.REPO_ROOT
STORE = Path("tests/correspondence/reference_values")
UNCHARACTERIZED = "UNCHARACTERIZED"
MIGRATION_RECORD = Path("tests/correspondence/reference_values_migration.toml")
FIELDS = ("cuts", "lift", "fixtures", "environment")


class ReferenceValueError(Exception):
    """A stored value that cannot be written, with the reason in the message."""


class ReferenceValueReport(UserWarning):
    """The report of a comparison with a stored value; a warning, never a pass or a fail."""


def environment_identity(container_digest: str | None = None, lockfile_digest: str | None = None) -> str:
    """Return `UNCHARACTERIZED` unless both a container digest and a lockfile digest are given, else their joined text."""
    if container_digest and lockfile_digest:
        return f"container={container_digest};lockfile={lockfile_digest}"
    return UNCHARACTERIZED


def _slug(unit: str, part: str | None) -> str:
    """The file stem of a stored value: the unit key with every character outside letters, digits, `.` and `-` made `_`."""
    stem = re.sub(r"[^A-Za-z0-9.-]", "_", unit)
    return f"{stem}__{part}" if part else stem


def _directory(declaration: lift.LiftDeclaration) -> Path:
    return declaration.root / STORE / fixtures.system_directory_name(declaration.system)


def _paths(declaration: lift.LiftDeclaration) -> tuple[Path, Path]:
    stem = _slug(declaration.unit, declaration.part)
    return _directory(declaration) / f"{stem}.toml", _directory(declaration) / f"{stem}.npz"


def key_of(declaration: lift.LiftDeclaration, environment: str = UNCHARACTERIZED) -> dict[str, Any]:
    """Build the key from the inputs of this run: the cut digests, the lift digest, the fixtures' digests, the environment.

    Refuses by raising when an input cannot be read (a missing stored text or an unrecorded fixture), so
    that the caller names the cause.
    """
    name, _ = lift._section(declaration)
    cuts = [
        extraction.label(extraction.CUT_RULE, extraction.cut(declaration.root, name, file, first, last))
        for file, first, last in lift._ranges(declaration)
    ]
    rows = fixtures._read_record(
        declaration.root / fixtures.FIXTURES / fixtures.system_directory_name(declaration.system)
    )
    recorded = []
    for fixture in declaration.fixtures:
        if fixture not in rows:
            raise ReferenceValueError(f"the fixture {fixture!r} of system {declaration.system!r} is not recorded")
        recorded.append(f"{fixture}={rows[fixture]['digest']}")
    return {"cuts": cuts, "lift": lift.lift_digest(declaration), "fixtures": recorded, "environment": environment}


def _diagnostics() -> dict[str, str]:
    """The interpreter and library versions recorded beside a stored value; the comparison here does not read them."""
    import numpy
    import pandas
    import xarray

    found = {
        "python": ".".join(map(str, sys.version_info[:3])),
        "numpy": numpy.__version__,
        "pandas": pandas.__version__,
        "xarray": xarray.__version__,
    }
    for name in ("scipy", "pyvinecopulib"):
        with contextlib.suppress(importlib.metadata.PackageNotFoundError):
            found[name] = importlib.metadata.version(name)
    return found


def _quote(text: str) -> str:
    return json.dumps(text)


def _render(declaration: lift.LiftDeclaration, key: dict[str, Any], payload_name: str, payload_digest: str) -> str:
    """The text of a stored value's descriptor."""
    lines = [f"unit = {_quote(declaration.unit)}"]
    if declaration.part:
        lines.append(f"part = {_quote(declaration.part)}")
    lines += ["", "[key]"]
    for field in ("cuts", "fixtures"):
        lines.append(f"{field} = [{', '.join(_quote(item) for item in key[field])}]")
    lines += [f"lift = {_quote(key['lift'])}", f"environment = {_quote(key['environment'])}", "", "[diagnostics]"]
    lines += [f"{name} = {_quote(version)}" for name, version in _diagnostics().items()]
    lines += ["", "[payload]", f"file = {_quote(payload_name)}", f"digest = {_quote(payload_digest)}", ""]
    return "\n".join(lines)


def store(declaration: lift.LiftDeclaration, value: Any, environment: str = UNCHARACTERIZED) -> Path:
    """Write `value` and its descriptor for the declared lift, replacing any earlier ones; return the descriptor's path.

    This is the separate act of regeneration. The comparison never calls it, and no test run does.
    """
    data = value_codec.encode(value)
    descriptor, payload = _paths(declaration)
    descriptor.parent.mkdir(parents=True, exist_ok=True)
    payload.write_bytes(data)
    descriptor.write_text(
        _render(declaration, key_of(declaration, environment), payload.name, value_codec.label(data)), encoding="utf-8"
    )
    return descriptor


def _read(declaration: lift.LiftDeclaration) -> dict | None:
    """The parsed descriptor of the declared lift's stored value, or None when there is none."""
    descriptor, _ = _paths(declaration)
    return tomllib.loads(descriptor.read_text(encoding="utf-8")) if descriptor.is_file() else None


def _moved_field(stored: dict, current: dict[str, Any]) -> str | None:
    """The first key field whose stored value is not the current one, or None when every field matches."""
    recorded = stored.get("key", {})
    return next((field for field in FIELDS if recorded.get(field) != current[field]), None)


def _not_measured(declaration: lift.LiftDeclaration) -> str | None:
    """The cause when the inputs of a comparison cannot be trusted: the corpus record, the key resolution or this unit's texts."""
    root = declaration.root
    if corpus_record.record_findings(root):
        return corpus_record.NOT_MEASURED
    if extent.check(root)[0]:
        return extent.NOT_MEASURED
    if extraction_check.extraction_findings(root, declaration.unit):
        return extraction_check.NOT_MEASURED
    return None


def _report(declaration: lift.LiftDeclaration, recomputed: Any) -> str:
    """Decide the one report, in the order: NOT MEASURED, EXCLUDED, ABSENT, STALE, then the comparison."""
    cause = _not_measured(declaration)
    if cause:
        return f"NOT MEASURED {cause}"
    if declaration.draws == "unseeded":
        return "EXCLUDED unseeded draw"
    stored = _read(declaration)
    if stored is None:
        return "ABSENT"
    moved = _moved_field(stored, key_of(declaration, environment_identity()))
    if moved:
        return f"STALE {moved}"
    _, payload = _paths(declaration)
    if not payload.is_file() or value_codec.label(payload.read_bytes()) != stored.get("payload", {}).get("digest"):
        return "STALE payload"
    agrees = compare.Exact().admits(value_codec.decode(payload.read_bytes()), recomputed)
    return "CHARACTERIZED DIVERGENCE: agrees" if agrees else "CHARACTERIZED DIVERGENCE: moved environment"


def compare_stored(declaration: lift.LiftDeclaration, recomputed: Any) -> str:
    """Return exactly one report about the stored value, warn it as a `ReferenceValueReport`, and raise nothing.

    The reports are `ABSENT`, `STALE {field}`, `EXCLUDED unseeded draw`, `NOT MEASURED {cause}`, and, with every
    key part matching, `CHARACTERIZED DIVERGENCE: agrees` or `: moved environment` under `compare.Exact`. None is
    `pass` or `fail`: the verdict belongs to the recomputed value.
    """
    try:
        report = _report(declaration, recomputed)
    except Exception as exc:  # the report must never replace the recomputed value's verdict with an error
        report = f"NOT MEASURED {type(exc).__name__}: {exc}"
    warnings.warn(ReferenceValueReport(f"{declaration.unit}: {report}"), stacklevel=2)
    return report


def _stored_descriptors(root: Path) -> list[Path]:
    base = Path(root) / STORE
    return sorted(base.glob("*/*.toml")) if base.is_dir() else []


def _match(root: Path, descriptor: Path, declarations: list[lift.LiftDeclaration]) -> lift.LiftDeclaration | None:
    """The declaration that a descriptor belongs to, by its system directory, unit and part."""
    data = tomllib.loads(descriptor.read_text(encoding="utf-8"))
    return next(
        (
            d
            for d in declarations
            if fixtures.system_directory_name(d.system) == descriptor.parent.name
            and d.unit == data.get("unit")
            and (d.part or None) == data.get("part")
        ),
        None,
    )


def stored_value_findings(root: Path = REPO_ROOT) -> list[str]:
    """Return one finding per stored value that is stale, has no declared lift, or whose payload is not its record's."""
    declarations = lift.discover(root)
    findings = []
    for descriptor in _stored_descriptors(root):
        name = descriptor.relative_to(root).as_posix()
        stored = tomllib.loads(descriptor.read_text(encoding="utf-8"))
        declaration = _match(root, descriptor, declarations)
        if declaration is None:
            findings.append(f"{name}: STALE lift; no declared lift has this unit and part")
            continue
        try:
            moved = _moved_field(stored, key_of(declaration, environment_identity()))
        except Exception as exc:
            findings.append(f"{name}: STALE inputs; the key cannot be built ({type(exc).__name__}: {exc})")
            continue
        if moved:
            findings.append(f"{name}: STALE {moved}")
        payload = descriptor.with_name(stored.get("payload", {}).get("file", "?"))
        if not payload.is_file() or value_codec.label(payload.read_bytes()) != stored.get("payload", {}).get("digest"):
            findings.append(f"{name}: payload {payload.name} is not the one its record names (missing or edited)")
    return findings


def summary(root: Path = REPO_ROOT) -> dict[str, int]:
    """Count stored values, the uncharacterized ones, the stale ones, and declared lifts with no stored value."""
    declarations = lift.discover(root)
    descriptors = _stored_descriptors(root)
    uncharacterized = sum(
        1
        for d in descriptors
        if tomllib.loads(d.read_text(encoding="utf-8")).get("key", {}).get("environment") == UNCHARACTERIZED
    )
    stale = sum(1 for finding in stored_value_findings(root) if ": STALE" in finding)
    stored_units = {
        (
            d.parent.name,
            tomllib.loads(d.read_text(encoding="utf-8")).get("unit"),
            tomllib.loads(d.read_text(encoding="utf-8")).get("part"),
        )
        for d in descriptors
    }
    missing = sum(
        1
        for d in declarations
        if (fixtures.system_directory_name(d.system), d.unit, d.part or None) not in stored_units
    )
    return {"stored": len(descriptors), "uncharacterized": uncharacterized, "stale": stale, "no_stored_value": missing}


def _interpreter() -> str:
    """The running interpreter's major and minor version, the granularity at which a stored value is migrated."""
    return ".".join(map(str, sys.version_info[:2]))


def _major_minor(version: str) -> str:
    return ".".join(version.split(".")[:2])


def _recorded_interpreter(descriptor: Path) -> str:
    """The major and minor version of the interpreter a descriptor records, or an empty string when it records none."""
    recorded = tomllib.loads(descriptor.read_text(encoding="utf-8")).get("diagnostics", {}).get("python", "")
    return _major_minor(recorded)


# ---- the migration to another interpreter ----

_NUMBER = re.compile(r"-?\d+\.\d+(?:e[-+]?\d+)?")
ROUNDING = "rounding"
SAMPLING = "sampling"


class Movement:
    """How a recomputed value differs from its stored payload, leaf by leaf.

    `numeric` and `text` map the path of each differing numeric or text leaf to its largest distance in
    units in the last place (for a text leaf, over the numbers the text holds). `unconfined` lists every difference that
    is not a move of numbers: another structure (leaf paths, shapes, dtypes), another missing-value pattern,
    another number count or other non-number text in a text leaf, or a differing leaf of any other kind.
    `figures` has one line per differing leaf: its path, differing elements, largest absolute and relative
    difference and largest ulp distance.
    """

    def __init__(self) -> None:
        self.numeric: dict[str, float] = {}
        self.text: dict[str, float] = {}
        self.unconfined: list[str] = []
        self.figures: list[str] = []


def _variable_metadata_changes(path: str, stored: xr.Variable, now: xr.Variable) -> list[str]:
    changes = []
    if stored.dims != now.dims:
        changes.append(f"{path}: dimensions {stored.dims!r} then {now.dims!r}")
    if not compare._attrs_admit(stored.attrs, now.attrs):
        changes.append(f"{path}: attributes differ")
    return changes


def _xarray_metadata_changes(stored: Any, now: Any) -> list[str]:
    """Refuse changes to xarray structure and metadata, apart from the values measured by the leaf walk."""
    if isinstance(stored, xr.Dataset):
        if not isinstance(now, xr.Dataset):
            return ["$: the value kind differs"]
        if set(stored.data_vars) != set(now.data_vars) or set(stored.coords) != set(now.coords):
            return ["$: data variable or coordinate names differ"]
        changes = [] if compare._attrs_admit(stored.attrs, now.attrs) else ["$: dataset attributes differ"]
        for name, variable in stored.variables.items():
            changes.extend(_variable_metadata_changes(f"$.{name}", variable, now.variables[name]))
        return changes
    if isinstance(stored, xr.DataArray):
        if not isinstance(now, xr.DataArray):
            return ["$: the value kind differs"]
        changes = _variable_metadata_changes("$", stored.variable, now.variable)
        if not compare._attr_value_admits(stored.name, now.name):
            changes.append("$: the array name differs")
        if set(stored.coords) != set(now.coords):
            changes.append("$: coordinate names differ")
        else:
            for name, variable in stored.coords.variables.items():
                changes.extend(_variable_metadata_changes(f"$.coords[{name!r}]", variable, now.coords.variables[name]))
        return changes
    return ["$: the value kind differs"] if isinstance(now, xr.Dataset | xr.DataArray) else []


def _pandas_axis(path: str, stored: pd.Index, now: pd.Index, movement: Movement) -> None:
    """Compare axis structure and nonnumeric labels exactly; measure floating labels."""
    if (
        len(stored) != len(now)
        or isinstance(stored, pd.MultiIndex) != isinstance(now, pd.MultiIndex)
        or len(stored.names) != len(now.names)
        or not all(compare._attr_value_admits(a, b) for a, b in zip(stored.names, now.names, strict=True))
    ):
        movement.unconfined.append(f"{path}: axis shape, level structure or names differ")
        return
    if isinstance(stored, pd.MultiIndex) and isinstance(now, pd.MultiIndex):
        for i, (a, b) in enumerate(zip(stored.levels, now.levels, strict=True)):
            level_path = f"{path}.level[{i}]"
            left, right = stored.codes[i], now.codes[i]
            present = left != -1
            if not np.array_equal(present, right != -1):
                movement.unconfined.append(f"{level_path}: the missing-value pattern differs")
            else:
                _pandas_axis(level_path, a.take(left[present]), b.take(right[present]), movement)
        return
    if stored.dtype != now.dtype:
        movement.unconfined.append(f"{path}: dtype {stored.dtype} then {now.dtype}")
    elif pd.api.types.is_float_dtype(stored.dtype):
        if not np.array_equal(stored.isna(), now.isna()):
            movement.unconfined.append(f"{path}: the missing-value pattern differs")
        else:
            _numeric_leaf(path, stored.to_numpy(), now.to_numpy(), movement)
    elif not compare._index_admits(stored, now):
        movement.unconfined.append(f"{path}: non-floating labels differ")


def _pandas_changes(stored: Any, now: Any, movement: Movement) -> None:
    """Check both DataFrame axes or the Series index and name."""
    pandas_types = pd.DataFrame | pd.Series
    if not isinstance(stored, pandas_types) and not isinstance(now, pandas_types):
        return
    if type(stored) is not type(now):
        movement.unconfined.append("$: the value kind differs")
        return
    _pandas_axis("$.index", stored.index, now.index, movement)
    if isinstance(stored, pd.DataFrame):
        _pandas_axis("$.columns", stored.columns, now.columns, movement)
    elif not compare._attr_value_admits(stored.name, now.name):
        movement.unconfined.append("$: the series name differs")


def _leaves(value: Any, path: str = "$"):
    """Yield (path, array-like) for every leaf of a stored or recomputed value."""
    if isinstance(value, dict):
        for key in sorted(value, key=str):
            yield from _leaves(value[key], f"{path}[{key!r}]")
    elif isinstance(value, list | tuple):
        for index, item in enumerate(value):
            yield from _leaves(item, f"{path}[{index}]")
    elif isinstance(value, xr.Dataset):
        for name in sorted(value.variables, key=repr):
            yield f"{path}.{name}", compare._variable_leaf(value.variables[name])
    elif isinstance(value, xr.DataArray):
        yield path, compare._variable_leaf(value.variable)
        for name in sorted(value.coords, key=repr):
            yield f"{path}.coords[{name!r}]", compare._variable_leaf(value.coords.variables[name])
    elif isinstance(value, pd.DataFrame):
        for i in range(value.shape[1]):
            yield f"{path}.column[{i}]", compare._pandas_leaf(value.iloc[:, i])
    elif isinstance(value, pd.Series):
        yield path, compare._pandas_leaf(value)
    else:
        yield path, value


def _largest_differences(stored: np.ndarray, now: np.ndarray) -> tuple[float, float, float]:
    """Largest absolute, relative and ULP differences of finite values."""
    difference = np.abs(stored - now)
    scale = np.abs(stored)
    relative = difference / np.maximum(scale, np.finfo(float).tiny)
    ulp = difference / np.spacing(scale)
    return float(difference.max()), float(relative.max()), float(ulp.max())


def _numeric_leaf(path: str, stored: np.ndarray, now: np.ndarray, movement: Movement) -> None:
    missing_stored, missing_now = np.isnan(stored), np.isnan(now)
    if (missing_stored != missing_now).any():
        movement.unconfined.append(f"{path}: the missing-value pattern differs")
    changed = ~(missing_stored | missing_now) & (stored != now)
    differing = int(changed.sum())
    if not differing:
        return
    a, b = stored[changed], now[changed]
    if not (np.isfinite(a).all() and np.isfinite(b).all()):
        movement.unconfined.append(f"{path}: a non-finite value differs")
        return
    absolute, relative, ulp = _largest_differences(a, b)
    movement.numeric[path] = ulp
    movement.figures.append(
        f"{path}: {differing} of {stored.size} differ, max abs {absolute:.3e}, "
        f"max rel {relative:.3e}, max {ulp:.1f} ulp"
    )


def _text_leaf(path: str, stored: np.ndarray, now: np.ndarray, movement: Movement) -> None:
    differing = 0
    absolute = relative = ulp = 0.0
    same_text = True
    for x, y in zip(stored.ravel(), now.ravel(), strict=True):
        if not (isinstance(x, str) and isinstance(y, str)):
            if not (x == y or (compare._missing(x) and compare._missing(y))):
                movement.unconfined.append(f"{path}: a non-text element differs")
            continue
        if x == y:
            continue
        fa, fb = np.array(_NUMBER.findall(x), float), np.array(_NUMBER.findall(y), float)
        if fa.shape != fb.shape or _NUMBER.sub("", x) != _NUMBER.sub("", y):
            same_text = False
            movement.unconfined.append(f"{path}: the text around its numbers or the number count differs")
            continue
        changed = fa != fb
        if changed.any():
            differing += int(changed.sum())
            da, dr, du = _largest_differences(fa[changed], fb[changed])
            absolute, relative, ulp = max(absolute, da), max(relative, dr), max(ulp, du)
    if differing or not same_text:
        movement.text[path] = ulp
        movement.figures.append(
            f"{path}: {differing} numbers differ, max abs {absolute:.3e}, max rel {relative:.3e}, "
            f"max {ulp:.1f} ulp; non-number text {'equal' if same_text else 'differs'}"
        )


def characterise(stored: Any, now: Any) -> Movement:
    """Walk both values leaf by leaf and report how `now` moved from `stored`; two equal values give an empty report."""
    movement = Movement()
    movement.unconfined.extend(_xarray_metadata_changes(stored, now))
    _pandas_changes(stored, now, movement)
    left, right = list(_leaves(stored)), list(_leaves(now))
    if [path for path, _ in left] != [path for path, _ in right]:
        movement.unconfined.append("the leaf paths differ")
        return movement
    for (path, a), (_, b) in zip(left, right, strict=True):
        # Extension arrays carry logical dtype and missingness that NumPy conversion can erase.
        if isinstance(a, pd.api.extensions.ExtensionArray) or isinstance(b, pd.api.extensions.ExtensionArray):
            if compare._leaf_admits(None, a, b):
                continue
            if type(a) is not type(b) or a.dtype != b.dtype or not pd.api.types.is_float_dtype(a.dtype):
                movement.unconfined.append(f"{path}: extension dtype or non-floating extension values differ")
                continue
            if not np.array_equal(a.isna(), b.isna()):
                movement.unconfined.append(f"{path}: the missing-value pattern differs")
                continue
        try:
            a, b = np.asarray(a), np.asarray(b)
        except Exception:
            if not compare.Exact().admits(a, b):
                movement.unconfined.append(f"{path}: an opaque leaf differs")
            continue
        if a.shape != b.shape:
            movement.unconfined.append(f"{path}: shape {a.shape} then {b.shape}")
        elif a.dtype != b.dtype and not (a.dtype.kind in "US" and b.dtype.kind in "US"):
            movement.unconfined.append(f"{path}: dtype {a.dtype} then {b.dtype}")
        elif a.dtype.kind == "f":
            _numeric_leaf(path, a, b, movement)
        elif a.dtype.kind in "USO":
            _text_leaf(path, a, b, movement)
        elif not compare.Exact().admits(a, b):
            movement.unconfined.append(f"{path}: a {a.dtype} leaf differs")
    return movement


def _unit_key(system: str, unit: str | None, part: str | None) -> tuple[str, str | None, str | None]:
    return system, unit, part or None


def _read_record(root: Path) -> dict[str, Any] | None:
    path = Path(root) / MIGRATION_RECORD
    return tomllib.loads(path.read_text(encoding="utf-8")) if path.is_file() else None


def _judge(entry: dict[str, Any] | None, movement: Movement) -> list[str]:
    """The reasons a moved unit is refused under its record entry, or an empty list when it is admitted."""
    if entry is None:
        return ["moved and has no entry in the migration record: " + "; ".join(movement.figures or movement.unconfined)]
    if entry.get("class") == SAMPLING:
        return []
    if entry.get("class") != ROUNDING:
        return [f"its entry names the class {entry.get('class')!r}, which is neither {ROUNDING!r} nor {SAMPLING!r}"]
    reasons = list(movement.unconfined)
    bound = entry["bound_ulp"]
    for leaves, kind in ((movement.numeric, "a numeric leaf"), (movement.text, "a number in a text leaf")):
        for path, ulp in leaves.items():
            if ulp > bound:
                reasons.append(f"{kind} {path} moved {ulp:.1f} ulp, past its bound of {bound}")
    return reasons


def _migrate(root: Path, descriptors: list[Path]) -> int:
    """Recompute every stored value under the running interpreter; rewrite the store only when every move is recorded.

    Every descriptor must have a lift declaration (no match is a refusal) and its named payload file must exist.
    `stored_value_findings` checks the payload digest; this migration checks only file presence. A value
    that compares equal under `compare.Exact`, the comparison the equivalence tests make, is carried over. A value
    that differs is characterised by `characterise` and judged against its entry in the migration record: a unit
    that moved with no entry, a listed unit that did not move, a `rounding` unit past its own bound or moving
    anything but numbers, and a record whose interpreters are not the stored and the running one, are each printed
    as one line and the function returns 1 having written nothing. Otherwise each descriptor is rewritten through
    `store` and the function returns 0.
    """
    declarations = lift.discover(root)
    record = _read_record(root)
    entries = {_unit_key(e.get("system", ""), e.get("unit"), e.get("part")): e for e in (record or {}).get("unit", [])}
    lines: list[str] = []
    if record is not None:
        if _major_minor(record.get("target_interpreter", "")) != _interpreter():
            lines.append(f"{MIGRATION_RECORD}: target_interpreter is not the running interpreter {_interpreter()}")
        for descriptor in descriptors:
            if _recorded_interpreter(descriptor) not in (
                _major_minor(record.get("source_interpreter", "")),
                _interpreter(),
            ):
                lines.append(
                    f"{descriptor.relative_to(root).as_posix()}: records an interpreter the record does not name"
                )
    recomputed: list[tuple[lift.LiftDeclaration, Any]] = []
    seen: set[tuple[str, str | None, str | None]] = set()
    for descriptor in descriptors:
        name = descriptor.relative_to(root).as_posix()
        declaration = _match(root, descriptor, declarations)
        if declaration is None:
            lines.append(f"{name}: no declared lift has this unit and part")
            continue
        stored = tomllib.loads(descriptor.read_text(encoding="utf-8"))
        payload = descriptor.with_name(stored.get("payload", {}).get("file", "?"))
        if not payload.is_file():
            lines.append(f"{name}: payload {payload.name} is missing")
            continue
        value = lift.run_lift(declaration)
        recomputed.append((declaration, value))
        before = value_codec.decode(payload.read_bytes())
        if compare.Exact().admits(before, value):
            continue
        key = _unit_key(descriptor.parent.name, declaration.unit, declaration.part)
        seen.add(key)
        lines += [f"{name}: {reason}" for reason in _judge(entries.get(key), characterise(before, value))]
    for key in entries:
        if key not in seen:
            lines.append(f"{key[0]}/{key[1]} part {key[2]!r}: listed in the migration record and did not move")
    if lines:
        print("\n".join(lines))
        return 1
    for declaration, value in recomputed:
        store(declaration, value)
    return 0


def main(root: Path = REPO_ROOT) -> int:
    """Migrate the store when a stored value records another interpreter, else print the one summary line and return 0.

    The migration is `_migrate`: exit 1 with one line per refusal and nothing written, or exit 0 once every
    descriptor is rewritten under the running interpreter. The summary decides nothing.
    """
    stale = [d for d in _stored_descriptors(root) if _recorded_interpreter(d) != _interpreter()]
    if stale:
        return _migrate(root, _stored_descriptors(root))
    figures = summary(root)
    print(
        f"reference values: {figures['stored']} stored, {figures['uncharacterized']} {UNCHARACTERIZED}, "
        f"{figures['stale']} stale, {figures['no_stored_value']} declared lift(s) with no stored value"
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
