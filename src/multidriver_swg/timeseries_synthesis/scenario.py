"""The sea-level scenario decision: the mean-sea-level term a composed storm tide adds, and the record that makes it replayable.

A scenario is one registered decision with three routes, none of them a default:

- `observed_epoch` is the declared observed baseline itself, the mean sea level of a stated observed epoch on the static
  datum, with no rise;
- `configured_rise` is that baseline plus a rise the run configures;
- `supplied_projection` is a projection the run supplies, read at the study's reference time. A projection is either an
  absolute mean-sea-level elevation, used as the term directly, or a rise relative to an identified baseline, added to
  that baseline; the baseline must be the run's declared one, and neither the baseline nor the rise is added twice.

`SeaLevelScenario` holds the route, its settings and the inputs it reads, and refuses at construction a datum, epoch or
unit that differs between the scenario and an input, a value that is not finite, an input the route does not read, and
a rise relative to a baseline other than the declared one. `msl_term(scenario, event)` returns one scalar per event, the
`MeanSeaLevelTerm`, which records the route, its settings, the digest of the inputs it read and the event's reference
time. An event with no reference time is refused before any term is formed. `replay_term` recomputes a recorded term
from the record's own route, settings and reference time, draws nothing, and refuses a scenario whose inputs no longer
have the recorded digest.

The scenario changes only the term; it touches no rainfall, tide, NTR or lag. A route of the tide decision that applies
no scenario is refused together with one by the preflight, and is not this module's concern.

Not established: that a baseline's or projection's digest is the digest of the bytes it was read from; the producer of the
input states it, and this module compares it.
"""

from __future__ import annotations

import hashlib
import json
import math
import numbers
from collections.abc import Mapping
from dataclasses import dataclass, field
from types import MappingProxyType

from multidriver_swg.run_configuration.routes import RouteEntry
from multidriver_swg.timeseries_synthesis.admission import SCENARIO_DECISION
from multidriver_swg.timeseries_synthesis.decisions import DECISIONS, Decision, RouteDeclaration

__all__ = [
    "ABSOLUTE",
    "CONFIGURED_RISE",
    "OBSERVED_EPOCH",
    "RELATIVE",
    "SCENARIO_DECISION_RECORD",
    "SUPPLIED_PROJECTION",
    "MeanSeaLevelTerm",
    "ObservedBaseline",
    "ScenarioError",
    "ScenarioEvent",
    "SeaLevelProjection",
    "SeaLevelScenario",
    "configured_rise",
    "msl_term",
    "observed_epoch",
    "replay_term",
    "supplied_projection",
]

OBSERVED_EPOCH = "observed_epoch"
CONFIGURED_RISE = "configured_rise"
SUPPLIED_PROJECTION = "supplied_projection"
ABSOLUTE = "absolute"
RELATIVE = "relative"
RISE_SETTING = "rise"


class ScenarioError(ValueError):
    """A scenario, event or recorded term the module refuses; `decision` and `field` name what was refused."""

    def __init__(self, field: str, message: str) -> None:
        super().__init__(f"decision {SCENARIO_DECISION!r}, field {field!r}: {message}")
        self.decision = SCENARIO_DECISION
        self.field = field


def _finite(value: object, field: str) -> float:
    if isinstance(value, bool) or not isinstance(value, numbers.Real) or not math.isfinite(value):
        raise ScenarioError(field, f"{value!r} is not a finite number")
    return float(value)


def _text(value: object, field: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise ScenarioError(field, f"{value!r} is not non-empty text")
    return value


def _digest(*parts: object) -> str:
    return hashlib.sha256(json.dumps(parts, sort_keys=True, default=repr).encode()).hexdigest()


@dataclass(frozen=True)
class ObservedBaseline:
    """The declared observed baseline: the mean sea level of a stated epoch on the static datum, with its identity and digest."""

    level: float
    datum: str
    epoch: str
    units: str
    identity: str
    digest: str

    def __post_init__(self) -> None:
        """Refuse a level that is not finite and a blank datum, epoch, unit, identity or digest."""
        object.__setattr__(self, "level", _finite(self.level, "baseline.level"))
        for name in ("datum", "epoch", "units", "identity", "digest"):
            _text(getattr(self, name), f"baseline.{name}")


@dataclass(frozen=True)
class SeaLevelProjection:
    """A supplied projection: its value at each study reference time, its kind and the datum, epoch and units it states.

    `kind` is `absolute` (each value is a mean-sea-level elevation on `datum`) or `relative` (each value is a rise over
    the baseline named by `baseline_identity`). An absolute projection names no baseline.
    """

    kind: str
    values: Mapping[int | float, float]
    datum: str
    epoch: str
    units: str
    digest: str
    baseline_identity: str | None = None

    def __post_init__(self) -> None:
        """Refuse a kind that is neither, a baseline named by an absolute projection or missing from a relative one, a blank datum, epoch, unit or digest, and a value that is not finite."""
        if self.kind not in (ABSOLUTE, RELATIVE):
            raise ScenarioError("projection.kind", f"kind {self.kind!r} is one of {[ABSOLUTE, RELATIVE]}")
        for name in ("datum", "epoch", "units", "digest"):
            _text(getattr(self, name), f"projection.{name}")
        if self.kind == ABSOLUTE and self.baseline_identity is not None:
            raise ScenarioError("projection.baseline_identity", "an absolute projection binds no baseline")
        if self.kind == RELATIVE:
            _text(self.baseline_identity, "projection.baseline_identity")
        if not self.values:
            raise ScenarioError("projection.values", "a projection holds a value for at least one reference time")
        frozen = {}
        for time, value in self.values.items():
            frozen[_finite(time, "projection.reference_time")] = _finite(value, "projection.values")
        object.__setattr__(self, "values", MappingProxyType(frozen))


@dataclass(frozen=True)
class ScenarioEvent:
    """The event a term is formed for: the study reference time its consuming arm declares."""

    reference_time: int | float | None

    def __post_init__(self) -> None:
        """Refuse an event that declares no reference time, or one that is not finite."""
        if self.reference_time is None:
            raise ScenarioError("reference_time", "the consuming arm declares no study reference time")
        object.__setattr__(self, "reference_time", _finite(self.reference_time, "reference_time"))


@dataclass(frozen=True)
class SeaLevelScenario:
    """A scenario route with its settings and the inputs it reads, checked at construction.

    `datum`, `epoch` and `units` are the static datum, the reference epoch and the units the composed series are
    stated in; every input must state the same. `settings` holds a route's configured values (`rise` for
    `configured_rise`).
    """

    route: str
    datum: str
    epoch: str
    units: str
    baseline: ObservedBaseline | None = None
    projection: SeaLevelProjection | None = None
    settings: Mapping[str, float] = field(default_factory=dict)

    def __post_init__(self) -> None:
        """Refuse an unregistered route, an input the route does not read or lacks, a mismatched datum, epoch or unit, and a baseline other than the declared one."""
        for name in ("datum", "epoch", "units"):
            _text(getattr(self, name), name)
        selection = DECISIONS.select(SCENARIO_DECISION, self.route, self.settings)
        object.__setattr__(
            self, "settings", MappingProxyType({k: _finite(v, k) for k, v in selection.parameters.items()})
        )
        reads_baseline = self.route in (OBSERVED_EPOCH, CONFIGURED_RISE)
        if self.route == SUPPLIED_PROJECTION:
            if self.projection is None:
                raise ScenarioError(
                    "projection", f"route {self.route!r} reads a supplied projection and none was given"
                )
            if self.projection.kind == RELATIVE:
                reads_baseline = True
                if self.baseline is None:
                    raise ScenarioError(
                        "baseline", "a projection relative to a baseline needs the run's declared baseline"
                    )
                if self.projection.baseline_identity != self.baseline.identity:
                    raise ScenarioError(
                        "projection.baseline_identity",
                        f"the projection is relative to baseline {self.projection.baseline_identity!r} and the declared "
                        f"baseline is {self.baseline.identity!r}",
                    )
        elif self.projection is not None:
            raise ScenarioError("projection", f"route {self.route!r} reads no projection")
        if reads_baseline and self.baseline is None:
            raise ScenarioError(
                "baseline", f"route {self.route!r} reads the declared observed baseline and none was given"
            )
        for label, given in (("baseline", self.baseline if reads_baseline else None), ("projection", self.projection)):
            if given is None:
                continue
            for name in ("datum", "epoch", "units"):
                if getattr(given, name) != getattr(self, name):
                    raise ScenarioError(
                        f"{label}.{name}",
                        f"the {label} states {name} {getattr(given, name)!r} and the scenario {getattr(self, name)!r}",
                    )

    @property
    def source_digest(self) -> str:
        """The digest of the inputs the route reads: the baseline's, the projection's, or both for a relative projection."""
        parts: list[str] = []
        if self.route in (OBSERVED_EPOCH, CONFIGURED_RISE) or (
            self.projection is not None and self.projection.kind == RELATIVE
        ):
            parts.append(self.baseline.digest)
        if self.projection is not None:
            parts.append(self.projection.digest)
        return _digest(self.route, parts)


@dataclass(frozen=True)
class MeanSeaLevelTerm:
    """One event's mean-sea-level term and the record that recomputes it: route, settings, source digest and reference time."""

    value: float
    route: str
    settings: tuple[tuple[str, float], ...]
    source_digest: str
    reference_time: float
    datum: str
    epoch: str
    units: str

    def __post_init__(self) -> None:
        """Refuse a term that is not finite."""
        object.__setattr__(self, "value", _finite(self.value, "msl_term"))


def observed_epoch(scenario: SeaLevelScenario, event: ScenarioEvent) -> float:
    """The term of the declared observed baseline: its level, with no rise."""
    return scenario.baseline.level


def configured_rise(scenario: SeaLevelScenario, event: ScenarioEvent) -> float:
    """The term of the declared observed baseline plus the configured rise, the same for every reference time."""
    return scenario.baseline.level + scenario.settings[RISE_SETTING]


def supplied_projection(scenario: SeaLevelScenario, event: ScenarioEvent) -> float:
    """The term of the supplied projection at the event's reference time; a relative projection adds its rise to the declared baseline."""
    projection = scenario.projection
    if event.reference_time not in projection.values:
        raise ScenarioError(
            "reference_time",
            f"the projection holds no value at reference time {event.reference_time!r}; it holds {sorted(projection.values)}",
        )
    value = projection.values[event.reference_time]
    return scenario.baseline.level + value if projection.kind == RELATIVE else value


_ROUTE_FUNCTIONS = {
    OBSERVED_EPOCH: observed_epoch,
    CONFIGURED_RISE: configured_rise,
    SUPPLIED_PROJECTION: supplied_projection,
}


def msl_term(scenario: SeaLevelScenario, event: ScenarioEvent) -> MeanSeaLevelTerm:
    """Form the scalar mean-sea-level term of one event under the scenario's route, with the record that recomputes it."""
    value = _ROUTE_FUNCTIONS[scenario.route](scenario, event)
    return MeanSeaLevelTerm(
        value=value,
        route=scenario.route,
        settings=tuple(sorted(scenario.settings.items())),
        source_digest=scenario.source_digest,
        reference_time=event.reference_time,
        datum=scenario.datum,
        epoch=scenario.epoch,
        units=scenario.units,
    )


def replay_term(scenario: SeaLevelScenario, recorded: MeanSeaLevelTerm) -> MeanSeaLevelTerm:
    """Recompute a recorded term from its own route, settings and reference time, drawing nothing, and return it.

    The scenario supplies the inputs only. A scenario of another route, other settings, another datum, epoch or unit,
    or whose inputs no longer have the recorded digest (a baseline's bytes changed), is refused before any term is formed;
    the reference time is the record's, whatever time the run's own events declare.
    """
    if scenario.route != recorded.route:
        raise ScenarioError("route", f"the record names route {recorded.route!r} and the scenario {scenario.route!r}")
    if tuple(sorted(scenario.settings.items())) != recorded.settings:
        raise ScenarioError(
            "settings", f"the record names settings {recorded.settings!r} and the scenario {dict(scenario.settings)!r}"
        )
    for name in ("datum", "epoch", "units"):
        if getattr(scenario, name) != getattr(recorded, name):
            raise ScenarioError(
                name, f"the record names {getattr(recorded, name)!r} and the scenario {getattr(scenario, name)!r}"
            )
    if scenario.source_digest != recorded.source_digest:
        raise ScenarioError("source_digest", "the scenario's inputs no longer have the digest the record names")
    replayed = msl_term(scenario, ScenarioEvent(recorded.reference_time))
    if replayed.value != recorded.value:
        raise ScenarioError(
            "msl_term", f"the record names term {recorded.value!r} and its inputs give {replayed.value!r}"
        )
    return replayed


SCENARIO_DECISION_RECORD = DECISIONS.register(
    Decision(
        name=SCENARIO_DECISION,
        routes=(
            RouteDeclaration(
                entry=RouteEntry(SCENARIO_DECISION, OBSERVED_EPOCH, observed_epoch),
                outcome_type=MeanSeaLevelTerm,
                applicability="every form arm that consumes the mean-sea-level term; reads the declared observed baseline",
            ),
            RouteDeclaration(
                entry=RouteEntry(SCENARIO_DECISION, CONFIGURED_RISE, configured_rise),
                outcome_type=MeanSeaLevelTerm,
                parameters={RISE_SETTING: float},
                applicability="every form arm that consumes the mean-sea-level term; reads the declared observed baseline",
            ),
            RouteDeclaration(
                entry=RouteEntry(SCENARIO_DECISION, SUPPLIED_PROJECTION, supplied_projection),
                outcome_type=MeanSeaLevelTerm,
                applicability="every form arm that consumes the mean-sea-level term; reads a supplied projection and, if relative, the declared baseline",
            ),
        ),
    )
)
