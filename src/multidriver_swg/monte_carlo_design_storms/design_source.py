"""Where a run's sampling design comes from: a registry of design sources, and the `[monte_carlo_design_storms]` table that names one.

A flood modeller states a design-storm study in more than one defensible way: the targets typed into the run's own
configuration, a design file kept beside the project and shared between runs, or a catalogue another tool exports.
Each way is a DESIGN SOURCE, a registry entry that declares its name, the keys of the table it reads (`inputs`), the
check of those keys' values (`check`) and the function that returns the sampling design (`load`). The registry is
`DESIGN_SOURCES`, built in the style of `routes` (the same `Registry`, the same registration contract): a further source
is added by one `register` call in whatever module implements it, and neither the configuration reader, the graph nor the
sampler row changes, because each looks a source up by the name the table selects.

THE TABLE. `[monte_carlo_design_storms]` holds `source` (the source's name; `inline` when omitted), the keys the selected
source declares in `inputs`, and, for every source, `composition_catalog` (the path of the storm list synthesis composes design
storms from, resolved against the directory of the run configuration) and `coordinates`: the attainable roles of the selected synthesis route
and the statistic specifications each target coordinate binds to (the identity of the statistic, its unit and its
duration), which the vector contract needs and no upstream producer states. A key the selected source does not declare is
refused by name, because a key nothing reads is a setting its writer believes is live.

THE SOURCES BUILT HERE.

- `inline`: the design itself is the table's `selections` and `targets` keys, typed in the run configuration.
- `file`: the table's `path` names a JSON or TOML file holding the design (the same `selections` and `targets` keys);
  a relative path is resolved against the directory of the run configuration.

EXTENSION POINTS are sources a modeller may plausibly want and this run does not build (a design assembled from a
return-period table, one exported by a design-storm catalogue tool). Registering one needs only a `DesignSource` whose
`load` returns the `{"selections": ..., "targets": [...]}` mapping `parse_sampling_design` reads.
"""

from __future__ import annotations

import json
import tomllib
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from multidriver_swg.combined_event_identification.configuration import ConfigurationError
from multidriver_swg.combined_event_identification.statistics import StatisticKey
from multidriver_swg.monte_carlo_design_storms.routes import Registry, RouteError
from multidriver_swg.monte_carlo_design_storms.sampling_config import (
    SamplingConfig,
    parse_sampling_design,
)
from multidriver_swg.monte_carlo_design_storms.vectors import AttainableRole, StatisticSpec, bind_coordinates
from multidriver_swg.timeseries_synthesis.design_run_inputs import DesignStatistic, DesignTarget
from multidriver_swg.timeseries_synthesis.design_storms import (
    DesignStormCatalog,
    catalog_digests,
    read_design_storm_catalog,
)

SOURCE_KEY = "source"
COORDINATES_KEY = "coordinates"
COMPOSITION_KEY = "composition_catalog"
ENTRY_KEY = "entry"
DEFAULT_SOURCE = "inline"
COMMON_KEYS = (SOURCE_KEY, COORDINATES_KEY, COMPOSITION_KEY)
COORDINATE_KEYS = frozenset({"statistic", "unit", "duration_hours", "quantity", "role", "driver"})


class DesignSourceError(ValueError):
    """A `[monte_carlo_design_storms]` table the run refuses, naming the key and the value received."""


@dataclass(frozen=True)
class DesignSource:
    """The registration contract of a design source.

    `inputs` are the table keys the source reads. `check(table)` returns the problems the values of those keys have, empty
    when they are fine. `load(table, base)` returns the design mapping `parse_sampling_design` reads; `base` is the
    directory a relative path in the table is resolved against.
    """

    name: str
    inputs: tuple[str, ...]
    check: Callable[[Mapping[str, Any]], list[str]]
    load: Callable[[Mapping[str, Any], Path], Mapping[str, Any]]

    def contract_problems(self) -> list[str]:
        """What this entry leaves undeclared or declares outside its contract."""
        problems = []
        if (
            not isinstance(self.inputs, tuple)
            or not self.inputs
            or not all(isinstance(k, str) and k for k in self.inputs)
        ):
            problems.append(f"inputs is {self.inputs!r}, a non-empty tuple of key names")
        elif set(self.inputs) & set(COMMON_KEYS):
            problems.append(
                f"inputs holds {sorted(set(self.inputs) & set(COMMON_KEYS))}, which every source already has"
            )
        if not callable(self.check):
            problems.append("check is not callable")
        if not callable(self.load):
            problems.append("load is not callable")
        return problems


DESIGN_SOURCES: Registry[DesignSource] = Registry("design_source", DEFAULT_SOURCE, DesignSource)


def _inline_check(table: Mapping[str, Any]) -> list[str]:
    if "targets" not in table:
        return ["the inline source reads the design's `targets` from this table, and it holds none"]
    return []


def _inline_load(table: Mapping[str, Any], base: Path) -> Mapping[str, Any]:
    return {key: table[key] for key in ("selections", "targets") if key in table}


def _file_check(table: Mapping[str, Any]) -> list[str]:
    path = table.get("path")
    if not isinstance(path, str) or not path:
        return [f"the file source reads `path`, which is {path!r}: a non-empty path"]
    if Path(path).suffix.lower() not in (".json", ".toml"):
        return [f"the design file {path!r} is neither .json nor .toml"]
    return []


def _file_load(table: Mapping[str, Any], base: Path) -> Mapping[str, Any]:
    path = Path(table["path"])
    path = path if path.is_absolute() else base / path
    try:
        if path.suffix.lower() == ".toml":
            document = tomllib.loads(path.read_text(encoding="utf-8"))
        else:
            document = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError) as error:
        raise DesignSourceError(f"the sampling design file {str(path)!r} cannot be read: {error}") from error
    if not isinstance(document, Mapping):
        raise DesignSourceError(f"the sampling design file {str(path)!r} holds {type(document).__name__}, not a table")
    return document


DESIGN_SOURCES.register(DesignSource("inline", ("selections", "targets"), _inline_check, _inline_load), shipped=True)
DESIGN_SOURCES.register(DesignSource("file", ("path",), _file_check, _file_load), shipped=True)


def _source_of(table: Mapping[str, Any]) -> DesignSource:
    name = table.get(SOURCE_KEY, DEFAULT_SOURCE)
    if not isinstance(name, str):
        raise DesignSourceError(f"[monte_carlo_design_storms] source is {name!r}: it names a registered design source")
    try:
        return DESIGN_SOURCES.get(name)
    except RouteError as error:
        raise DesignSourceError(
            f"[monte_carlo_design_storms] source {name!r} is not registered; the sources are {list(DESIGN_SOURCES.names())}"
        ) from error


def check_table(table: Mapping[str, Any]) -> None:
    """Refuse a table that names an unregistered source, a key its source does not read, or a value its source's check refuses."""
    if not isinstance(table, Mapping):
        raise DesignSourceError(f"[monte_carlo_design_storms] is {table!r}: a table")
    source = _source_of(table)
    unknown = sorted(set(table) - {*COMMON_KEYS, *source.inputs})
    if unknown:
        raise DesignSourceError(
            f"[monte_carlo_design_storms] carries {unknown}, and the source {source.name!r} reads "
            f"{sorted(source.inputs)} beside {list(COMMON_KEYS)}"
        )
    problems = source.check(table)
    if problems:
        raise DesignSourceError(f"[monte_carlo_design_storms]: {'; '.join(problems)}")
    path = table.get(COMPOSITION_KEY)
    if COMPOSITION_KEY in table and (not isinstance(path, str) or not path):
        raise DesignSourceError(f"[monte_carlo_design_storms] {COMPOSITION_KEY} is {path!r}: a non-empty path")
    coordinates_of(table)


def composition_of(table: Mapping[str, Any] | None, *, base: Path) -> DesignStormCatalog | None:
    """The storm list the table names, or None when it names none; a list or a file it names that cannot be read is refused."""
    if table is None or COMPOSITION_KEY not in table:
        return None
    path = Path(table[COMPOSITION_KEY])
    path = path if path.is_absolute() else base / path
    try:
        catalog = read_design_storm_catalog(path)
        catalog_digests(catalog)
    except (OSError, ValueError) as error:
        raise DesignSourceError(f"the storm list {str(path)!r} cannot be read: {error}") from error
    return catalog


def synthesis_targets(design: SamplingConfig, table: Mapping[str, Any]) -> tuple[DesignTarget, ...]:
    """What synthesis reads of each target: its storm-list entry and the statistics bound to synthesis roles.

    A `synthesis` key other than `entry` is refused, every one of every target together.
    """
    specs, roles = coordinates_of(table)
    problems = [
        f"target {target.target_id!r} synthesis holds the key {key!r}, and it takes only {ENTRY_KEY!r}"
        for target in design.targets
        for key, _ in target.synthesis
        if key != ENTRY_KEY
    ]
    if problems:
        raise DesignSourceError("; ".join(problems))
    targets = []
    for target in design.targets:
        binding = bind_coordinates(
            (*target.statistics, *target.companions), specs, roles, target.coordinate_scope.value
        )
        statistics = []
        for bound in binding.bound:
            try:
                key = StatisticKey.parse(bound.statistic)
            except ConfigurationError as error:
                raise DesignSourceError(f"target {target.target_id!r}: {error}") from error
            statistics.append(DesignStatistic(bound.role.name, bound.role.driver, key, bound.spec.unit))
        targets.append(
            DesignTarget(
                target.target_id,
                target.temporal_structure.value,
                dict(target.synthesis).get(ENTRY_KEY),
                tuple(statistics),
            )
        )
    return tuple(targets)


def resolve_design(table: Mapping[str, Any] | None, *, base: Path, seed: int) -> SamplingConfig | None:
    """The sampling design a run's table configures, or `None` for a run that configures none."""
    if table is None:
        return None
    check_table(table)
    return parse_sampling_design(_source_of(table).load(table, base), seed=seed)


def coordinates_of(table: Mapping[str, Any] | None) -> tuple[dict[str, StatisticSpec], tuple[AttainableRole, ...]]:
    """The statistic specifications and attainable roles the table's `coordinates` state, each coordinate once."""
    if table is None or COORDINATES_KEY not in table:
        return {}, ()
    entries = table[COORDINATES_KEY]
    if isinstance(entries, str) or not isinstance(entries, Sequence):
        raise DesignSourceError(f"[monte_carlo_design_storms] coordinates is {entries!r}: a list of coordinates")
    specs: dict[str, StatisticSpec] = {}
    roles: list[AttainableRole] = []
    for index, entry in enumerate(entries):
        where = f"[monte_carlo_design_storms] coordinates[{index}]"
        if not isinstance(entry, Mapping) or not set(entry) <= COORDINATE_KEYS:
            raise DesignSourceError(f"{where} is {entry!r}: a table of {sorted(COORDINATE_KEYS)}")
        for required in ("statistic", "unit", "role", "driver"):
            if not isinstance(entry.get(required), str) or not entry[required]:
                raise DesignSourceError(f"{where} names no {required}: it is non-empty text")
        statistic = entry["statistic"]
        if statistic in specs:
            raise DesignSourceError(f"{where} repeats the statistic {statistic!r}")
        duration = entry.get("duration_hours")
        try:
            specs[statistic] = StatisticSpec(statistic, entry["unit"], duration, entry.get("quantity"))
            roles.append(AttainableRole(entry["role"], entry["driver"], statistic, entry["unit"], duration))
        except ValueError as error:
            raise DesignSourceError(f"{where}: {error}") from error
    return specs, tuple(roles)


__all__ = [
    "COORDINATES_KEY",
    "DEFAULT_SOURCE",
    "DESIGN_SOURCES",
    "DesignSource",
    "DesignSourceError",
    "check_table",
    "composition_of",
    "coordinates_of",
    "resolve_design",
    "synthesis_targets",
]
