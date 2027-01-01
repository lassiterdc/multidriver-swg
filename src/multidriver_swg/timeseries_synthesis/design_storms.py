"""The design-storm catalog, the `surge_source` decision and the preflight checks of the design-storm composition.

`read_design_storm_catalog(path)` reads a JSON catalog (numbers parsed as `decimal.Decimal`, so weights are the decimals
written) holding `entries` and `patterns`, and, when the run uses them, a top-level `surge_event_set` and
`supplied_ntr_shape`. It refuses what the catalog itself gets wrong and raises `DesignStormError(entry, field, detail)`:
a duplicate or blank design-event identifier, an unknown family, method, arm or source kind, a missing required field,
a field of another family, a placement of an undeclared pattern, and weights that are not positive or whose exact sum is
not one. What depends on the run's configuration or on a pattern's geometry is the preflight's.

Entries (`DesignStormEntry`) carry `design_event_id`, `target_family` (`rainfall_target`, `combined_target`,
`coastal_only`), `coastal_method` (`component_sum`, `constant_boundary`), `arm`, `month` (1 to 12, required under
`component_sum`), `configured_lag_hours` (a combined target's, NTR peak minus rain peak), `duration_hours` and
`step_hours` (rain-bearing entries) or `event_length_hours` and `step_hours` (a coastal-only entry), `placements` (each
`pattern`, `weight`, `offset_hours` and, for a normalized-axis pattern, `duration_hours`) and, under `constant_boundary`,
`value`, `value_units`, `static_datum`, `elevation_meaning` (`absolute`, `scenario_relative`), `epoch` or `scenario`,
`base_above_mean_sea_level`, `reference_time` and `value_source`.

`patterns` is a list of named blocks (or a mapping from name to block) whose `source_kind` is one of `supplied` (`path`
to a CSV relative to the catalog with columns `hours` or `fraction`, by axis, and `value`; `form`, `axis`, `source`,
`licence`), `shipped` (`manifest_name`), `huff_derived` (`event_set`, the path of the rain event-set CSV) and `chicago`
(`a`, `b`, `c`, `r`, `duration_hours`, `step_hours`, `idf_time_unit`, `source`). `build_pattern` makes the `UnitPattern`
of a declaration.

The module registers at import the `surge_source` decision, with routes `derived_ntr_pattern` and `supplied_ntr_pattern`
and no parameters of their own, and one preflight contribution, `ts-design-storm-composition`, with the package's
`CONTRIBUTIONS`. The contribution reads `PreflightInputs.design_storm_catalog` and judges nothing when it is absent or is
not a `DesignStormCatalog`. It refuses, naming the entry: a pattern outside the entry's duration or off its step, a
Chicago storm with an invalid coefficient, a rain peak plus the configured lag outside the event, a combined target or
an NTR role under `constant_boundary` (reason `surge_target_under_constant_boundary`), and a `scenario_relative` base not
declared above mean sea level or without a scenario; and, for the run, `multiplier_time_stretch` as the rainfall route of
a catalog holding a conventional entry and an NTR shape source the configuration selects and the catalog lacks, or
declares and the configuration does not select. The basis of a declared shape source is the `ntr_basis` check's.

`pattern_rain(entry, catalog, huff_selection)` is the deterministic pattern construction: it superposes an entry's placed
patterns and returns the unscaled composite fractions, the peak and the pattern records. It makes no route call: the
shared attempt (`attempt.attempt`) is the only caller of a selected route's function, and the module registers, with
`replay.register_rebuild` (in `attempt.py`), a rebuild handler for each `(form, arm)` pair an entry composes, each recomposing through that
attempt. A handler refuses a rebuild that lacks a recorded outcome, so a rebuild draws nothing.

Not established: that a catalog's patterns, event sets or constants describe any real storm; the module checks their
declared shape and consistency, and draws nothing.
"""

from __future__ import annotations

import csv
import dataclasses
import hashlib
import io
import json
import math
import os
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from decimal import Decimal
from fractions import Fraction
from pathlib import Path

import numpy
import pandas

from multidriver_swg.run_configuration.routes import RouteEntry
from multidriver_swg.timeseries_synthesis import forms
from multidriver_swg.timeseries_synthesis.admission import (
    CONTRIBUTIONS,
    DERIVED_NTR_ROUTE,
    HUFF_DECISION,
    NTR_DECISION,
    RAINFALL_DECISION,
    SUPPLIED_NTR_ROUTE,
    SURGE_SOURCE_DECISION,
    PreflightContext,
    PreflightRefusal,
    _supplied,
)
from multidriver_swg.timeseries_synthesis.decisions import (
    DECISIONS,
    Decision,
    DecisionRegistry,
    RouteDeclaration,
    RouteSelection,
    RouteSelectionError,
)
from multidriver_swg.timeseries_synthesis.patterns import (
    AXIS_HOURS,
    AXIS_NORMALIZED,
    FORM_CUMULATIVE,
    FORM_INCREMENTAL,
    DerivationProvenance,
    PatternError,
    Placement,
    SurgeShape,
    UnitPattern,
    _digest_floats,
    check_placements,
    chicago_pattern,
    derive_huff_curve,
    derive_surge_shape,
    read_event_set,
    read_pattern_csv,
    shipped_pattern,
    superpose,
)
from multidriver_swg.timeseries_synthesis.rain import MULTIPLIER_TIME_STRETCH

__all__ = [
    "COMBINED_TARGET",
    "COMPONENT_SUM",
    "CONSTANT_BOUNDARY",
    "COASTAL_ONLY",
    "DESIGN_STORM_PLAN",
    "RAINFALL_TARGET",
    "SURGE_SOURCE_RECORD",
    "SURGE_TARGET_UNDER_CONSTANT_BOUNDARY",
    "ConstantBoundary",
    "DesignStormCatalog",
    "DesignStormEntry",
    "DesignStormError",
    "NtrSource",
    "PatternDeclaration",
    "PatternRain",
    "PatternRecord",
    "PlacementDeclaration",
    "build_pattern",
    "catalog_digests",
    "derived_ntr_pattern",
    "event_grid",
    "pattern_rain",
    "rain_peak_hours",
    "read_design_storm_catalog",
    "read_supplied_ntr_shape",
    "register_surge_source_decision",
    "supplied_ntr_pattern",
    "surge_source_decision",
]

DESIGN_STORM_PLAN = "ts-design-storm-composition"
CATALOG_DECISION = "design_storm_catalog"
SURGE_TARGET_UNDER_CONSTANT_BOUNDARY = "surge_target_under_constant_boundary"

RAINFALL_TARGET = "rainfall_target"
COMBINED_TARGET = "combined_target"
COASTAL_ONLY = "coastal_only"
COMPONENT_SUM = "component_sum"
CONSTANT_BOUNDARY = "constant_boundary"
ABSOLUTE = "absolute"
SCENARIO_RELATIVE = "scenario_relative"

SOURCE_SUPPLIED = "supplied"
SOURCE_SHIPPED = "shipped"
SOURCE_HUFF_DERIVED = "huff_derived"
SOURCE_CHICAGO = "chicago"

_FAMILIES = (RAINFALL_TARGET, COMBINED_TARGET, COASTAL_ONLY)
_METHODS = (COMPONENT_SUM, CONSTANT_BOUNDARY)
_MEANINGS = (ABSOLUTE, SCENARIO_RELATIVE)
_SOURCE_KINDS = (SOURCE_SUPPLIED, SOURCE_SHIPPED, SOURCE_HUFF_DERIVED, SOURCE_CHICAGO)

_RAIN_EVENT_VALUE_COLUMN = "rain_mm_per_hr"
_SURGE_EVENT_VALUE_COLUMN = "separated_ntr"
_SHAPE_TIME_COLUMN = "hours"
_SHAPE_VALUE_COLUMN = "value"
_PATTERN_VALUE_COLUMN = "value"
_PATTERN_TIME_COLUMNS = {AXIS_HOURS: "hours", AXIS_NORMALIZED: "fraction"}

# (family, method) -> (the form the entry composes, the arms the form admits for it); a combined target under a
# constant boundary has no form: the preflight refuses it.
_FORM_OF = {
    (RAINFALL_TARGET, COMPONENT_SUM): (forms.SAMPLED_COMPONENTS, ("conventional_rainfall_target",)),
    (COMBINED_TARGET, COMPONENT_SUM): (forms.SAMPLED_COMPONENTS, ("conventional_combined_target",)),
    (RAINFALL_TARGET, CONSTANT_BOUNDARY): (forms.RAINFALL_CONSTANT_BOUNDARY, _MEANINGS),
    (COASTAL_ONLY, CONSTANT_BOUNDARY): (forms.COASTAL_ONLY_CONSTANT, _MEANINGS),
}

_ENTRY_FIELDS = frozenset(
    {
        "design_event_id",
        "target_family",
        "coastal_method",
        "arm",
        "month",
        "configured_lag_hours",
        "duration_hours",
        "step_hours",
        "event_length_hours",
        "placements",
        "value",
        "value_units",
        "static_datum",
        "elevation_meaning",
        "epoch",
        "scenario",
        "base_above_mean_sea_level",
        "reference_time",
        "value_source",
    }
)
_CONSTANT_FIELDS = (
    "value",
    "value_units",
    "static_datum",
    "elevation_meaning",
    "epoch",
    "scenario",
    "base_above_mean_sea_level",
    "reference_time",
    "value_source",
)
_CONSTANT_REQUIRED = ("value", "value_units", "static_datum", "elevation_meaning", "value_source")
_PLACEMENT_FIELDS = frozenset({"pattern", "weight", "offset_hours", "duration_hours"})
_PATTERN_FIELDS = {
    SOURCE_SUPPLIED: frozenset({"name", "source_kind", "path", "form", "axis", "source", "licence"}),
    SOURCE_SHIPPED: frozenset({"name", "source_kind", "manifest_name"}),
    SOURCE_HUFF_DERIVED: frozenset({"name", "source_kind", "event_set"}),
    SOURCE_CHICAGO: frozenset(
        {"name", "source_kind", "a", "b", "c", "r", "duration_hours", "step_hours", "idf_time_unit", "source"}
    ),
}
_NTR_SOURCE_FIELDS = frozenset({"path", "basis"})
_CATALOG_FIELDS = frozenset({"entries", "patterns", "surge_event_set", "supplied_ntr_shape"})


class DesignStormError(ValueError):
    """A catalog, entry or field the reader refuses; `entry` names the design-event identifier (None for the catalog), `field` the field and `detail` the reason."""

    def __init__(self, entry: str | None, field: str | None, detail: str) -> None:
        where = ", ".join(
            part
            for part in (
                f"entry {entry!r}" if entry is not None else "",
                f"field {field!r}" if field is not None else "",
            )
            if part
        )
        super().__init__(f"{where}: {detail}" if where else detail)
        self.entry = entry
        self.field = field
        self.detail = detail


@dataclass(frozen=True)
class PlacementDeclaration:
    """One placement of a catalog entry: the pattern's name, its weight (an exact `Decimal`), its start offset in hours and, on a normalized-axis pattern, its duration."""

    pattern: str
    weight: Decimal
    offset_hours: float
    duration_hours: float | None


@dataclass(frozen=True)
class ConstantBoundary:
    """The constant-boundary fields of an entry: the level, its unit, datum and meaning, and what the `scenario_relative` form reads."""

    value: float
    value_units: str
    static_datum: str
    elevation_meaning: str
    value_source: str
    epoch: str | None
    scenario: str | None
    base_above_mean_sea_level: bool | None
    reference_time: float | None


@dataclass(frozen=True)
class DesignStormEntry:
    """One design storm of the catalog, keyed by its design-event identifier; fields not of its family are None or empty."""

    design_event_id: str
    target_family: str
    coastal_method: str
    arm: str
    month: int | None
    configured_lag_hours: float | None
    duration_hours: float | None
    step_hours: float
    event_length_hours: float | None
    placements: tuple[PlacementDeclaration, ...]
    constant_boundary: ConstantBoundary | None

    @property
    def form_name(self) -> str | None:
        """The event form the entry composes, or None for a combined target under `constant_boundary`, which no form admits."""
        found = _FORM_OF.get((self.target_family, self.coastal_method))
        return None if found is None else found[0]

    @property
    def has_rainfall(self) -> bool:
        """Whether the entry composes rainfall from patterns: every family but a coastal-only one."""
        return self.target_family != COASTAL_ONLY


@dataclass(frozen=True)
class PatternDeclaration:
    """One named pattern of the catalog: its `source_kind` and the fields that kind declares, the others None.

    `path` and `event_set` are resolved against the catalog's directory.
    """

    name: str
    source_kind: str
    path: Path | None = None
    form: str | None = None
    axis: str | None = None
    source: str | None = None
    licence: str | None = None
    manifest_name: str | None = None
    event_set: Path | None = None
    chicago: Mapping[str, object] | None = None


@dataclass(frozen=True)
class NtrSource:
    """A top-level NTR shape source of the catalog: the CSV path (resolved against the catalog) and the basis it declares."""

    path: Path
    basis: str


@dataclass(frozen=True)
class DesignStormCatalog:
    """A read catalog: its entries and patterns in file order, its optional NTR sources and the sha256 of its bytes.

    It implements the preflight's `CatalogView`.
    """

    path: Path
    sha256: str
    entries: tuple[DesignStormEntry, ...]
    patterns: Mapping[str, PatternDeclaration]
    surge_event_set: NtrSource | None = None
    supplied_ntr_shape: NtrSource | None = None

    @property
    def surge_event_set_basis(self) -> str | None:
        """The basis the catalog's `surge_event_set` declares, None when it holds none."""
        return None if self.surge_event_set is None else self.surge_event_set.basis

    @property
    def supplied_ntr_shape_basis(self) -> str | None:
        """The basis the catalog's `supplied_ntr_shape` declares, None when it holds none."""
        return None if self.supplied_ntr_shape is None else self.supplied_ntr_shape.basis

    @property
    def pattern_source_kinds(self) -> frozenset[str]:
        """The `source_kind` of every pattern the catalog declares."""
        return frozenset(declaration.source_kind for declaration in self.patterns.values())

    def entry(self, design_event_id: str) -> DesignStormEntry:
        """Return the entry with identifier `design_event_id`, refusing one the catalog does not hold."""
        for entry in self.entries:
            if entry.design_event_id == design_event_id:
                return entry
        raise DesignStormError(design_event_id, "design_event_id", "the catalog holds no such entry")


# ---- the reader ----


def _fail(entry: str | None, field: str | None, detail: str) -> DesignStormError:
    return DesignStormError(entry, field, detail)


def _mapping(value: object, entry: str | None, field: str | None, what: str) -> Mapping[str, object]:
    if not isinstance(value, dict):
        raise _fail(entry, field, f"{what} is a JSON object, not {value!r}")
    return value


def _refuse_unknown(block: Mapping[str, object], known: Iterable[str], entry: str | None, what: str) -> None:
    unknown = sorted(set(block) - set(known))
    if unknown:
        raise _fail(entry, unknown[0], f"{what} has no field {unknown[0]!r}; its fields are {sorted(known)}")


def _require(block: Mapping[str, object], names: Iterable[str], entry: str | None, what: str) -> None:
    for name in names:
        if name not in block:
            raise _fail(entry, name, f"{what} states {name!r}, and no default is assumed")


def _text(block: Mapping[str, object], name: str, entry: str | None) -> str:
    value = block.get(name)
    if not isinstance(value, str) or not value.strip():
        raise _fail(entry, name, f"{name} {value!r} is non-blank text")
    return value


def _optional_text(block: Mapping[str, object], name: str, entry: str | None) -> str | None:
    return None if name not in block else _text(block, name, entry)


def _number(value: object, entry: str | None, field: str) -> float:
    """Return a finite JSON number (an int or a `Decimal`) as a float; a bool, a string and a non-finite number are refused."""
    if isinstance(value, bool) or not isinstance(value, int | Decimal) or not math.isfinite(value):
        raise _fail(entry, field, f"{field} {value!r} is a finite number")
    return float(value)


def _positive(block: Mapping[str, object], name: str, entry: str | None) -> float:
    number = _number(block.get(name), entry, name)
    if number <= 0:
        raise _fail(entry, name, f"{name} {number!r} is positive")
    return number


def _choice(block: Mapping[str, object], name: str, options: Sequence[str], entry: str | None) -> str:
    value = block.get(name)
    if value not in options:
        raise _fail(entry, name, f"{name} {value!r} is one of {list(options)}")
    return value  # pyright: ignore[reportReturnType]


def _placement(raw: object, entry: str, patterns: Mapping[str, PatternDeclaration]) -> PlacementDeclaration:
    block = _mapping(raw, entry, "placements", "a placement")
    _refuse_unknown(block, _PLACEMENT_FIELDS, entry, "a placement")
    _require(block, ("pattern", "weight", "offset_hours"), entry, "a placement")
    name = _text(block, "pattern", entry)
    if name not in patterns:
        raise _fail(entry, "pattern", f"placement of pattern {name!r}, which the catalog does not declare")
    weight = block["weight"]
    if isinstance(weight, bool) or not isinstance(weight, int | Decimal) or not weight > 0:
        raise _fail(entry, "weight", f"pattern {name!r}: weight {weight!r} is a positive decimal written as such")
    duration = None if "duration_hours" not in block else _positive(block, "duration_hours", entry)
    return PlacementDeclaration(name, Decimal(weight), _number(block["offset_hours"], entry, "offset_hours"), duration)


def _constant_boundary(block: Mapping[str, object], entry: str) -> ConstantBoundary:
    _require(block, _CONSTANT_REQUIRED, entry, "a constant-boundary entry")
    flag = block.get("base_above_mean_sea_level")
    if flag is not None and not isinstance(flag, bool):
        raise _fail(entry, "base_above_mean_sea_level", f"base_above_mean_sea_level {flag!r} is true or false")
    return ConstantBoundary(
        value=_number(block["value"], entry, "value"),
        value_units=_text(block, "value_units", entry),
        static_datum=_text(block, "static_datum", entry),
        elevation_meaning=_choice(block, "elevation_meaning", _MEANINGS, entry),
        value_source=_text(block, "value_source", entry),
        epoch=_optional_text(block, "epoch", entry),
        scenario=_optional_text(block, "scenario", entry),
        base_above_mean_sea_level=flag,
        reference_time=None
        if "reference_time" not in block
        else _number(block["reference_time"], entry, "reference_time"),
    )


def _entry(raw: object, patterns: Mapping[str, PatternDeclaration]) -> DesignStormEntry:
    block = _mapping(raw, None, "entries", "an entry")
    identifier = block.get("design_event_id")
    if not isinstance(identifier, str) or not identifier.strip():
        raise _fail(None, "design_event_id", f"design_event_id {identifier!r} is non-blank text")
    _refuse_unknown(block, _ENTRY_FIELDS, identifier, "an entry")
    _require(block, ("target_family", "coastal_method", "arm", "step_hours"), identifier, "an entry")
    family = _choice(block, "target_family", _FAMILIES, identifier)
    method = _choice(block, "coastal_method", _METHODS, identifier)
    arm = _text(block, "arm", identifier)
    step = _positive(block, "step_hours", identifier)
    if family == COASTAL_ONLY and method != CONSTANT_BOUNDARY:
        raise _fail(identifier, "coastal_method", f"a coastal-only entry has no components: it is {CONSTANT_BOUNDARY}")
    admitted = _FORM_OF.get((family, method))
    if admitted is not None and arm not in admitted[1]:
        raise _fail(identifier, "arm", f"arm {arm!r} of form {admitted[0]!r} is one of {list(admitted[1])}")
    if method == CONSTANT_BOUNDARY:
        _require(block, _CONSTANT_REQUIRED, identifier, "a constant-boundary entry")
        if admitted is not None and block.get("elevation_meaning") != arm:
            raise _fail(
                identifier, "arm", f"arm {arm!r} is the entry's elevation_meaning {block.get('elevation_meaning')!r}"
            )
    else:
        for name in _CONSTANT_FIELDS:
            if name in block:
                raise _fail(identifier, name, f"{name} belongs to a {CONSTANT_BOUNDARY} entry, and this is {method}")
    month = block.get("month")
    if method == COMPONENT_SUM and "month" not in block:
        raise _fail(identifier, "month", f"an entry under {COMPONENT_SUM} states its month, and no default is assumed")
    if "month" in block and (isinstance(month, bool) or not isinstance(month, int) or not 1 <= month <= 12):
        raise _fail(identifier, "month", f"month {month!r} is an integer from 1 to 12")
    if family == COMBINED_TARGET:
        _require(block, ("configured_lag_hours",), identifier, "a combined-target entry")
        lag: float | None = _number(block["configured_lag_hours"], identifier, "configured_lag_hours")
    elif "configured_lag_hours" in block:
        raise _fail(identifier, "configured_lag_hours", f"a {family} entry carries no lag")
    else:
        lag = None
    if family == COASTAL_ONLY:
        for name in ("duration_hours", "placements"):
            if name in block:
                raise _fail(identifier, name, "a coastal-only entry composes no rainfall: it states event_length_hours")
        _require(block, ("event_length_hours",), identifier, "a coastal-only entry")
        duration = None
        length: float | None = _positive(block, "event_length_hours", identifier)
        placements: tuple[PlacementDeclaration, ...] = ()
    else:
        if "event_length_hours" in block:
            raise _fail(identifier, "event_length_hours", f"a {family} entry states duration_hours")
        _require(block, ("duration_hours", "placements"), identifier, f"a {family} entry")
        duration = _positive(block, "duration_hours", identifier)
        length = None
        raw_placements = block["placements"]
        if not isinstance(raw_placements, list) or not raw_placements:
            raise _fail(identifier, "placements", "placements is a non-empty list")
        placements = tuple(_placement(item, identifier, patterns) for item in raw_placements)
        total = sum((Fraction(item.weight) for item in placements), Fraction(0))
        if total != 1:
            raise _fail(identifier, "weight", f"weights sum to {total} exactly, and one is required")
    return DesignStormEntry(
        design_event_id=identifier,
        target_family=family,
        coastal_method=method,
        arm=arm,
        month=month if "month" in block else None,  # pyright: ignore[reportArgumentType]
        configured_lag_hours=lag,
        duration_hours=duration,
        step_hours=step,
        event_length_hours=length,
        placements=placements,
        constant_boundary=_constant_boundary(block, identifier) if method == CONSTANT_BOUNDARY else None,
    )


def _pattern(raw: object, name: str | None, base: Path) -> PatternDeclaration:
    block = _mapping(raw, None, "patterns", "a pattern")
    if name is not None:
        block = {"name": name, **block}
    pattern_name = block.get("name")
    if not isinstance(pattern_name, str) or not pattern_name.strip():
        raise _fail(None, "patterns", f"a pattern's name {pattern_name!r} is non-blank text")
    kind = block.get("source_kind")
    if kind not in _SOURCE_KINDS:
        raise _fail(
            None, "source_kind", f"pattern {pattern_name!r}: source_kind {kind!r} is one of {list(_SOURCE_KINDS)}"
        )
    where = f"pattern {pattern_name!r}"
    _refuse_unknown(block, _PATTERN_FIELDS[kind], None, where)
    if kind == SOURCE_SUPPLIED:
        _require(block, ("path", "form", "axis", "source", "licence"), None, where)
        return PatternDeclaration(
            pattern_name,
            kind,
            path=base / _text(block, "path", None),
            form=_choice(block, "form", (FORM_CUMULATIVE, FORM_INCREMENTAL), None),
            axis=_choice(block, "axis", (AXIS_NORMALIZED, AXIS_HOURS), None),
            source=_text(block, "source", None),
            licence=_text(block, "licence", None),
        )
    if kind == SOURCE_SHIPPED:
        _require(block, ("manifest_name",), None, where)
        return PatternDeclaration(pattern_name, kind, manifest_name=_text(block, "manifest_name", None))
    if kind == SOURCE_HUFF_DERIVED:
        _require(block, ("event_set",), None, where)
        return PatternDeclaration(pattern_name, kind, event_set=base / _text(block, "event_set", None))
    _require(block, _PATTERN_FIELDS[SOURCE_CHICAGO] - {"name", "source_kind"}, None, where)
    coefficients: dict[str, object] = {
        key: _number(block[key], None, key) for key in ("a", "b", "c", "r", "duration_hours", "step_hours")
    }
    coefficients["idf_time_unit"] = _text(block, "idf_time_unit", None)
    coefficients["source"] = _text(block, "source", None)
    return PatternDeclaration(pattern_name, kind, chicago=coefficients)


def _patterns(raw: object, base: Path) -> dict[str, PatternDeclaration]:
    if isinstance(raw, dict):
        items = [_pattern(block, name, base) for name, block in raw.items()]
    elif isinstance(raw, list):
        items = [_pattern(block, None, base) for block in raw]
    else:
        raise _fail(None, "patterns", "patterns is a list of named blocks or an object keyed by name")
    declared: dict[str, PatternDeclaration] = {}
    for declaration in items:
        if declaration.name in declared:
            raise _fail(None, "patterns", f"pattern {declaration.name!r} is declared twice")
        declared[declaration.name] = declaration
    return declared


def _ntr_source(raw: object, field: str, base: Path) -> NtrSource:
    block = _mapping(raw, None, field, field)
    _refuse_unknown(block, _NTR_SOURCE_FIELDS, None, field)
    _require(block, _NTR_SOURCE_FIELDS, None, field)
    return NtrSource(base / _text(block, "path", None), _text(block, "basis", None))


def read_design_storm_catalog(path: str | Path) -> DesignStormCatalog:
    """Read the JSON catalog at `path`, refusing what it gets wrong with a `DesignStormError`.

    Numbers are parsed as `Decimal`, so a weight is the decimal written and their sum is tested exactly against one. The
    file's sha256 is carried for provenance; paths inside it resolve against its directory.
    """
    location = Path(path)
    data = location.read_bytes()
    try:
        document = json.loads(data.decode("utf-8"), parse_float=Decimal)
    except (UnicodeDecodeError, json.JSONDecodeError) as error:
        raise _fail(None, None, f"{str(location)!r} is not a JSON catalog: {error}") from None
    block = _mapping(document, None, None, "the catalog")
    _refuse_unknown(block, _CATALOG_FIELDS, None, "the catalog")
    _require(block, ("entries", "patterns"), None, "the catalog")
    base = location.parent
    patterns = _patterns(block["patterns"], base)
    raw_entries = block["entries"]
    if not isinstance(raw_entries, list):
        raise _fail(None, "entries", "entries is a list")
    entries = tuple(_entry(item, patterns) for item in raw_entries)
    seen: set[str] = set()
    for entry in entries:
        if entry.design_event_id in seen:
            raise _fail(entry.design_event_id, "design_event_id", "the design-event identifier is used by two entries")
        seen.add(entry.design_event_id)
    return DesignStormCatalog(
        path=location,
        sha256=hashlib.sha256(data).hexdigest(),
        entries=entries,
        patterns=patterns,
        surge_event_set=_ntr_source(block["surge_event_set"], "surge_event_set", base)
        if "surge_event_set" in block
        else None,
        supplied_ntr_shape=_ntr_source(block["supplied_ntr_shape"], "supplied_ntr_shape", base)
        if "supplied_ntr_shape" in block
        else None,
    )


def catalog_digests(catalog: DesignStormCatalog) -> dict[str, str]:
    """The sha256 of the storm list and of each file it names, keyed by the file's path relative to the list's folder."""
    base = catalog.path.parent
    named = [path for declaration in catalog.patterns.values() for path in (declaration.path, declaration.event_set)]
    named += [source.path for source in (catalog.surge_event_set, catalog.supplied_ntr_shape) if source is not None]
    digests = {catalog.path.name: catalog.sha256}
    for path in named:
        if path is None:
            continue
        key = os.path.relpath(path, base)
        if key not in digests:
            digests[key] = hashlib.sha256(path.read_bytes()).hexdigest()
    return digests


# ---- patterns from declarations ----


def build_pattern(
    declaration: PatternDeclaration, entry: str | None = None, *, huff_selection: RouteSelection | None = None
) -> UnitPattern:
    """Make the `UnitPattern` a declaration describes, naming `entry` in a refusal.

    A `huff_derived` declaration needs `huff_selection`, the run's `huff_derivation` selection, and is refused without it.
    A shipped pattern is returned under the declaration's name.
    """
    name = declaration.name
    if declaration.source_kind == SOURCE_SUPPLIED:
        assert declaration.path is not None and declaration.axis is not None and declaration.form is not None
        return read_pattern_csv(
            declaration.path,
            name=name,
            source=declaration.source or "",
            licence=declaration.licence or "",
            form=declaration.form,
            axis=declaration.axis,
            time_column=_PATTERN_TIME_COLUMNS[declaration.axis],
            value_column=_PATTERN_VALUE_COLUMN,
        )
    if declaration.source_kind == SOURCE_SHIPPED:
        assert declaration.manifest_name is not None
        return dataclasses.replace(shipped_pattern(declaration.manifest_name), name=name)
    if declaration.source_kind == SOURCE_HUFF_DERIVED:
        assert declaration.event_set is not None
        if huff_selection is None:
            raise PatternError(
                entry, name, f"a {SOURCE_HUFF_DERIVED} pattern needs the run's {HUFF_DECISION} selection"
            )
        events = read_event_set(declaration.event_set, value_column=_RAIN_EVENT_VALUE_COLUMN)
        return derive_huff_curve(events, huff_selection, name=name)
    assert declaration.chicago is not None
    settings = declaration.chicago
    return chicago_pattern(
        name,
        settings["a"],  # pyright: ignore[reportArgumentType]
        settings["b"],  # pyright: ignore[reportArgumentType]
        settings["c"],  # pyright: ignore[reportArgumentType]
        settings["r"],  # pyright: ignore[reportArgumentType]
        settings["duration_hours"],  # pyright: ignore[reportArgumentType]
        settings["step_hours"],  # pyright: ignore[reportArgumentType]
        settings["idf_time_unit"],  # pyright: ignore[reportArgumentType]
        settings["source"],  # pyright: ignore[reportArgumentType]
        entry=entry,
    )


def rain_peak_hours(series: numpy.ndarray, step_hours: float) -> float:
    """The hours from the start of the grid to the first step of greatest rain: the instant the composite's NTR peak is placed against."""
    return float(int(numpy.argmax(series))) * step_hours


# ---- the surge_source decision ----


def read_supplied_ntr_shape(path: str | Path, basis: str) -> SurgeShape:
    """Read a CSV with columns `hours` and `value` as a unit surge shape of declared `basis`.

    Hours must strictly increase from at least two rows and values be finite and zero or more with a peak above zero. The
    shape's hours are made relative to its first maximum and its values divided by that maximum, so the peak is 1 at
    `peak_index`; the file's sha256 and the shape's digest enter the provenance.
    """
    data = Path(path).read_bytes()
    reader = csv.DictReader(io.StringIO(data.decode("utf-8")))
    fields = reader.fieldnames or []
    for column in (_SHAPE_TIME_COLUMN, _SHAPE_VALUE_COLUMN):
        if column not in fields:
            raise PatternError(
                None, None, f"supplied NTR shape {str(path)!r} has no column {column!r}; its columns are {fields}"
            )
    hours: list[float] = []
    values: list[float] = []
    for line, row in enumerate(reader, start=2):
        try:
            hour, value = float(row[_SHAPE_TIME_COLUMN].strip()), float(row[_SHAPE_VALUE_COLUMN].strip())
        except (ValueError, AttributeError):
            raise PatternError(
                None, None, f"supplied NTR shape {str(path)!r} line {line} holds a cell that is not a number: {row!r}"
            ) from None
        hours.append(hour)
        values.append(value)
    where = f"supplied NTR shape {str(path)!r}"
    if len(hours) < 2:
        raise PatternError(None, None, f"{where} holds at least two rows")
    times, heights = numpy.array(hours), numpy.array(values)
    if not (numpy.all(numpy.isfinite(times)) and numpy.all(numpy.isfinite(heights))):
        raise PatternError(None, None, f"{where} holds a non-finite number")
    if numpy.any(numpy.diff(times) <= 0):
        raise PatternError(None, None, f"{where} has strictly increasing hours")
    if numpy.any(heights < 0) or float(heights.max()) <= 0:
        raise PatternError(None, None, f"{where} has values of zero or more and a peak above zero")
    peak_index = int(numpy.argmax(heights))
    relative = times - times[peak_index]
    shape = heights / heights[peak_index]
    provenance = DerivationProvenance(
        SUPPLIED_NTR_ROUTE, (), hashlib.sha256(data).hexdigest(), _digest_floats(relative, shape)
    )
    return SurgeShape(
        times_hours=tuple(float(t) for t in relative),
        values=tuple(float(v) for v in shape),
        peak_index=peak_index,
        basis=basis,
        provenance=provenance,
    )


def derived_ntr_pattern(catalog: DesignStormCatalog, surge_shape_selection: RouteSelection) -> SurgeShape:
    """The surge shape of the catalog's `surge_event_set`, derived by the run's `surge_shape_derivation` selection.

    The set is read from the catalog's declared path and basis; a catalog with no `surge_event_set` is refused.
    """
    source = catalog.surge_event_set
    if source is None:
        raise PatternError(None, None, "the catalog declares no surge_event_set, which derived_ntr_pattern reads")
    events = read_event_set(source.path, value_column=_SURGE_EVENT_VALUE_COLUMN, basis=source.basis)
    return derive_surge_shape(events, surge_shape_selection)


def supplied_ntr_pattern(catalog: DesignStormCatalog) -> SurgeShape:
    """The surge shape of the catalog's `supplied_ntr_shape`; a catalog with none is refused."""
    source = catalog.supplied_ntr_shape
    if source is None:
        raise PatternError(None, None, "the catalog declares no supplied_ntr_shape, which supplied_ntr_pattern reads")
    return read_supplied_ntr_shape(source.path, source.basis)


def surge_source_decision() -> Decision:
    """The `surge_source` decision: routes `derived_ntr_pattern` and `supplied_ntr_pattern`, neither with parameters, no default."""
    return Decision(
        name=SURGE_SOURCE_DECISION,
        routes=(
            RouteDeclaration(
                entry=RouteEntry(SURGE_SOURCE_DECISION, DERIVED_NTR_ROUTE, derived_ntr_pattern),
                outcome_type=SurgeShape,
                applicability="the shape derived by surge_shape_derivation from the catalog's surge_event_set",
            ),
            RouteDeclaration(
                entry=RouteEntry(SURGE_SOURCE_DECISION, SUPPLIED_NTR_ROUTE, supplied_ntr_pattern),
                outcome_type=SurgeShape,
                applicability="the shape the catalog's supplied_ntr_shape holds",
            ),
        ),
    )


def register_surge_source_decision(registry: DecisionRegistry = DECISIONS) -> Decision:
    """Register `surge_source` with `registry` and return it."""
    return registry.register(surge_source_decision())


SURGE_SOURCE_RECORD = register_surge_source_decision()


# ---- the preflight contribution ----


def _refusal(field: str, value: object, reason: str, decision: str = CATALOG_DECISION) -> PreflightRefusal:
    return PreflightRefusal(decision, field, value, reason)


def _rainfall_route_refusals(context: PreflightContext, catalog: DesignStormCatalog) -> list[PreflightRefusal]:
    if context.configuration is None:
        return []
    route, _ = _supplied(context.configuration, RAINFALL_DECISION)
    conventional = [entry.design_event_id for entry in catalog.entries if entry.has_rainfall]
    if route != MULTIPLIER_TIME_STRETCH or not conventional:
        return []
    return [
        _refusal(
            "route",
            route,
            f"route {route!r} stretches the time axis of a donor storm, and the catalog's conventional entries "
            f"{conventional} are scaled in place by one multiplier",
            RAINFALL_DECISION,
        )
    ]


def _surge_source_refusals(context: PreflightContext, catalog: DesignStormCatalog) -> list[PreflightRefusal]:
    route = None if context.configuration is None else _supplied(context.configuration, SURGE_SOURCE_DECISION)[0]
    refusals = []
    for selected, field, source in (
        (DERIVED_NTR_ROUTE, "surge_event_set", catalog.surge_event_set),
        (SUPPLIED_NTR_ROUTE, "supplied_ntr_shape", catalog.supplied_ntr_shape),
    ):
        if route == selected and source is None:
            refusals.append(
                _refusal(
                    field,
                    None,
                    f"route {route!r} reads the catalog's {field}, which it does not declare",
                    SURGE_SOURCE_DECISION,
                )
            )
        elif route != selected and source is not None:
            shown = "no route" if route is None else f"route {route!r}"
            refusals.append(
                _refusal(
                    field, route, f"the catalog declares {field}, which {shown} does not use", SURGE_SOURCE_DECISION
                )
            )
        elif source is not None and not source.path.is_file():
            refusals.append(
                _refusal(
                    field,
                    str(source.path),
                    f"the catalog's {field} file {str(source.path)!r} does not exist",
                    SURGE_SOURCE_DECISION,
                )
            )
    return refusals


def _constant_boundary_refusals(context: PreflightContext, catalog: DesignStormCatalog) -> list[PreflightRefusal]:
    refusals = []
    for entry in catalog.entries:
        constant = entry.constant_boundary
        if entry.target_family == COMBINED_TARGET and entry.coastal_method == CONSTANT_BOUNDARY:
            refusals.append(
                _refusal(
                    "target_family",
                    entry.target_family,
                    f"{SURGE_TARGET_UNDER_CONSTANT_BOUNDARY}: entry {entry.design_event_id!r} selects "
                    f"{CONSTANT_BOUNDARY} for the {entry.target_family} family, whose vectors carry the NTR peak target role",
                    NTR_DECISION,
                )
            )
        if constant is not None and constant.elevation_meaning == SCENARIO_RELATIVE:
            missing = []
            if constant.base_above_mean_sea_level is not True:
                missing.append("declares no base above mean sea level (base_above_mean_sea_level is true)")
            if constant.scenario is None:
                missing.append("includes no scenario")
            if constant.reference_time is None:
                missing.append("declares no reference time")
            if missing:
                refusals.append(
                    _refusal(
                        "elevation_meaning",
                        constant.elevation_meaning,
                        f"entry {entry.design_event_id!r} is {SCENARIO_RELATIVE} and " + ", ".join(missing),
                        "sea_level_scenario",
                    )
                )
    if context.inputs.form in (forms.RAINFALL_CONSTANT_BOUNDARY, forms.COASTAL_ONLY_CONSTANT):
        for vector in context.inputs.vectors:
            if vector.ntr_peak_target is not None:
                refusals.append(
                    _refusal(
                        "ntr_peak_target",
                        vector.identity,
                        f"{SURGE_TARGET_UNDER_CONSTANT_BOUNDARY}: vector {vector.identity!r} carries the NTR peak "
                        f"target role {vector.ntr_peak_target!r} under {CONSTANT_BOUNDARY} (form {context.inputs.form!r})",
                        NTR_DECISION,
                    )
                )
    return refusals


def _huff_selection(context: PreflightContext) -> RouteSelection | None:
    if context.configuration is None:
        return None
    route, parameters = _supplied(context.configuration, HUFF_DECISION)
    try:
        return context.decisions.select(HUFF_DECISION, route, parameters)
    except RouteSelectionError:
        return None


def _entry_refusals(
    entry: DesignStormEntry,
    catalog: DesignStormCatalog,
    built: dict[str, UnitPattern],
    huff: RouteSelection | None,
) -> list[PreflightRefusal]:
    if not entry.has_rainfall or entry.duration_hours is None:
        return []
    identifier = entry.design_event_id
    try:
        placements = []
        for declared in entry.placements:
            declaration = catalog.patterns[declared.pattern]
            if declaration.source_kind == SOURCE_HUFF_DERIVED and huff is None:
                return []  # the selection check refuses the missing huff_derivation; nothing here can be judged
            key = declared.pattern if declaration.source_kind != SOURCE_CHICAGO else f"{declared.pattern}\0{identifier}"
            if key not in built:
                try:
                    built[key] = build_pattern(declaration, identifier, huff_selection=huff)
                except UnicodeDecodeError as error:
                    raise PatternError(
                        identifier, declared.pattern, f"a pattern file is not valid UTF-8: {error}"
                    ) from None
            placements.append(Placement(built[key], declared.weight, declared.offset_hours, declared.duration_hours))
        check_placements(identifier, placements, entry.duration_hours, entry.step_hours)
        if entry.configured_lag_hours is None:
            return []
        series = superpose(identifier, placements, entry.duration_hours, entry.step_hours)
    except PatternError as error:
        return [_refusal("placements", identifier, str(error))]
    except OSError as error:
        return [_refusal("placements", identifier, f"entry {identifier!r}: a pattern file cannot be read: {error}")]
    peak = rain_peak_hours(series, entry.step_hours)
    target = peak + entry.configured_lag_hours
    if not 0 <= target <= entry.duration_hours:
        return [
            _refusal(
                "configured_lag_hours",
                entry.configured_lag_hours,
                f"entry {identifier!r}: the rain peak at {peak} h plus the configured lag {entry.configured_lag_hours} h "
                f"is {target} h, outside the event's [0, {entry.duration_hours}] h",
            )
        ]
    return []


def _design_storm_check(context: PreflightContext) -> list[PreflightRefusal]:
    """Refuse what this plan's catalog gets wrong against the run's configuration, before any computation or draw; judge nothing when no catalog is given."""
    catalog = context.inputs.design_storm_catalog
    if not isinstance(catalog, DesignStormCatalog):
        return []
    refusals = _rainfall_route_refusals(context, catalog)
    refusals += _surge_source_refusals(context, catalog)
    refusals += _constant_boundary_refusals(context, catalog)
    built: dict[str, UnitPattern] = {}
    huff = _huff_selection(context)
    for entry in catalog.entries:
        refusals += _entry_refusals(entry, catalog, built, huff)
    return refusals


CONTRIBUTIONS.register(DESIGN_STORM_PLAN, _design_storm_check)


# ---- the deterministic pattern construction ----


@dataclass(frozen=True)
class PatternRecord:
    """The replay-token record of one placed pattern: its name, source, licence, kind, form, axis and placement."""

    name: str
    source: str
    licence: str
    source_kind: str
    form: str
    axis: str
    weight: Decimal
    offset_hours: float
    duration_hours: float | None


@dataclass(frozen=True)
class PatternRain:
    """The unscaled composite rainfall of one entry: depth fractions per step, the hours of the first greatest step, and the pattern records.

    `fractions` holds one fraction of the event's depth for each step of the entry's duration (a length of the duration
    over the step), so a step's rate is its fraction over the step. The scaling that attains a rain statistic is the
    attempt's.
    """

    fractions: numpy.ndarray
    peak_hours: float
    records: tuple[PatternRecord, ...]


def event_grid(length_hours: float, step_hours: float, ident: str) -> pandas.TimedeltaIndex:
    """The grid of `length_hours` on `step_hours`, both endpoints included, indexed by elapsed time."""
    steps = round(length_hours / step_hours)
    if steps < 1 or not math.isclose(steps * step_hours, length_hours, rel_tol=0, abs_tol=1e-9):
        raise DesignStormError(
            ident, "step_hours", f"a length of {length_hours} h is not a whole number of {step_hours} h steps"
        )
    step_us = round(step_hours * 3_600_000_000)
    return pandas.to_timedelta(numpy.arange(steps + 1) * step_us, unit="us").rename("time")


def pattern_rain(
    entry: DesignStormEntry, catalog: DesignStormCatalog, huff_selection: RouteSelection | None
) -> PatternRain:
    """The entry's composite rainfall before any scaling: its placed patterns superposed on its duration and step, the peak in hours and the pattern records."""
    ident = entry.design_event_id
    assert entry.duration_hours is not None
    placements: list[Placement] = []
    records: list[PatternRecord] = []
    for declared in entry.placements:
        declaration = catalog.patterns[declared.pattern]
        pattern = build_pattern(declaration, ident, huff_selection=huff_selection)
        placements.append(Placement(pattern, declared.weight, declared.offset_hours, declared.duration_hours))
        records.append(
            PatternRecord(
                name=declared.pattern,
                source=pattern.source,
                licence=pattern.licence,
                source_kind=declaration.source_kind,
                form=pattern.form,
                axis=pattern.axis,
                weight=declared.weight,
                offset_hours=declared.offset_hours,
                duration_hours=declared.duration_hours,
            )
        )
    fractions = superpose(ident, placements, entry.duration_hours, entry.step_hours)
    return PatternRain(fractions, rain_peak_hours(fractions, entry.step_hours), tuple(records))
