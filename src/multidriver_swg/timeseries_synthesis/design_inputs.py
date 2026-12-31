"""The return-level design inputs of synthesis: the two vector files, the temporal-structure registry and the candidates they yield.

`read_design_vectors` reads `design_storm_attempts.json` and `design_storm_modal_vectors.json`, the files the Monte Carlo
design-storm sampler writes, and returns one `DesignVector` for each entry that was handed on: its design-event
identifier, its role values, its NTR peak target and, for an entry that carries one, its `CarriedDelay`. An attempt the
sampler refused is terminal there and yields nothing here. A vector maps one-to-one onto the admission input
(`DesignVector.synthesis_input`) and onto the lag decision's view (`DesignVector.lag_vector`).

CARRIED DELAY. An entry carrying a `CarriedDelay` supplies its lag through the lag method `carried_delay` of `timing`: the
candidate's selections hold the delay (`vector_selections`), the attempt places the NTR peak at the rain peak plus the lag
that delay asks for under its own sign convention, and the lag is recorded in the replay token keyed on the design-event
identifier. A replay applies the recorded lag and draws nothing. A delay on an entry whose temporal structure is not
`timing_copula` is refused: only that structure draws a delay.

THE TEMPORAL-STRUCTURE REGISTRY . `TEMPORAL_STRUCTURES` holds each temporal structure a return-level event
can be composed under, with the registration contract: its name, its draw law and the provenance fields it
records. `conventional_shapes` is the default; `pattern_draw`, `observed_event_rescaling` and `timing_copula` are
registered beside it. `register` takes a further route through the same contract, and the reader accepts the names the
registry holds. The Monte Carlo design-storm package reads these four names from here and states none of them.

- `pattern_draw`: `draw_pattern_entry` draws the event's pattern from the catalog's patterns on a stream keyed on the
  design-event identifier and places it alone on the template entry; the drawn name is recorded on the event;
- `observed_event_rescaling`: `rescaling_candidate` draws, from the observed donor index, a donor event for each trace the
  vector carries (`rain`, and `surge` for an NTR target), and each attempt records the donor index identifier and digest it
  read and, for each trace, the donor event and the role it fills; the caller binds the composition of a donor unit.

COMBINED FAMILY. A vector that targets one coordinate composes under the family of that coordinate (rainfall or
coastal). Composing it under the combined rainfall-and-NTR family changes what the event is, so it needs a recorded
`FamilyConsent` for its target, and the consent is recorded on the emitted event.

Not established: that the sampler's vectors are attainable on the catalog's patterns, or that a donor event of the index is
observed data of the run's record; the reader judges the files it is handed.
"""

from __future__ import annotations

import json
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field, replace
from decimal import Decimal
from pathlib import Path
from typing import Any

import numpy

from multidriver_swg.timeseries_synthesis import donors
from multidriver_swg.timeseries_synthesis.admission import SynthesisInput
from multidriver_swg.timeseries_synthesis.attempt import CompositionSelections
from multidriver_swg.timeseries_synthesis.design_storms import (
    COASTAL_ONLY,
    COMBINED_TARGET,
    RAINFALL_TARGET,
    DesignStormCatalog,
    DesignStormEntry,
    PlacementDeclaration,
)
from multidriver_swg.timeseries_synthesis.gate import GateInput, StatisticTarget
from multidriver_swg.timeseries_synthesis.orchestrator import Candidate, Compose, design_storm_candidate
from multidriver_swg.timeseries_synthesis.patterns import AXIS_NORMALIZED, draw_pattern
from multidriver_swg.timeseries_synthesis.timing import CarriedDelay, LagVector

ATTEMPTS_FILE = "design_storm_attempts.json"
MODAL_FILE = "design_storm_modal_vectors.json"
ATTEMPTS_KIND = "design_storm_attempts"
MODAL_KIND = "design_storm_modal_vectors"
SCHEMA = 1
HANDED_ON = "handed_on"
ATTEMPT_PRODUCT = "attempt"
MODAL_PRODUCT = "modal"

TEMPORAL_STRUCTURE = "temporal_structure"
CONVENTIONAL_SHAPES = "conventional_shapes"
PATTERN_DRAW = "pattern_draw"
OBSERVED_EVENT_RESCALING = "observed_event_rescaling"
TIMING_COPULA = "timing_copula"

RAIN_COORDINATE = "rain"
NTR_COORDINATE = "ntr"


class DesignInputError(ValueError):
    """A vector file, vector, family or route the return-level reader refuses, by name."""


class ConsentError(DesignInputError):
    """A combined-family composition of a one-coordinate target that no recorded consent covers."""


# ---- the temporal-structure registry ----


@dataclass(frozen=True)
class TemporalStructureRoute:
    """The registration contract of a temporal structure: its name, the law it draws its temporal values by and what it records."""

    name: str
    draw_law: str
    provenance_fields: tuple[str, ...]

    def contract_problems(self) -> list[str]:
        """What this entry leaves undeclared."""
        problems = []
        if not isinstance(self.name, str) or not self.name:
            problems.append(f"name is {self.name!r}: a route is named by non-empty text")
        if not isinstance(self.draw_law, str) or not self.draw_law:
            problems.append("draw_law is empty")
        if not self.provenance_fields or not all(isinstance(item, str) and item for item in self.provenance_fields):
            problems.append("provenance_fields is empty or holds a blank name")
        return problems


class TemporalStructureRegistry:
    """The temporal structures of return-level synthesis, by name, with the default a vector that names none takes."""

    decision = TEMPORAL_STRUCTURE

    def __init__(self, default: str) -> None:
        self.default = default
        self._entries: dict[str, TemporalStructureRoute] = {}
        self._shipped: set[str] = set()

    def register(self, route: TemporalStructureRoute, *, shipped: bool = False) -> TemporalStructureRoute:
        """Add `route`; refuse a route that is not an entry of this contract, leaves a field empty or holds a taken name."""
        if not isinstance(route, TemporalStructureRoute):
            raise DesignInputError(
                f"{self.decision}: register takes a TemporalStructureRoute, and was given {type(route).__name__}"
            )
        problems = route.contract_problems()
        if problems:
            raise DesignInputError(
                f"{self.decision}: route {route.name!r} does not meet its registration contract: {'; '.join(problems)}"
            )
        if route.name in self._entries:
            raise DesignInputError(f"{self.decision}: a route named {route.name!r} is already registered")
        self._entries[route.name] = route
        if shipped:
            self._shipped.add(route.name)
        return route

    def unregister(self, name: str) -> None:
        """Remove the route `name`; a shipped route cannot be removed."""
        if name in self._shipped:
            raise DesignInputError(f"{self.decision}: the shipped route {name!r} cannot be unregistered")
        if name not in self._entries:
            raise DesignInputError(
                f"{self.decision}: no route named {name!r} is registered; the names are {self.names()}"
            )
        del self._entries[name]

    def names(self) -> tuple[str, ...]:
        """The registered names, in registration order."""
        return tuple(self._entries)

    def routes(self) -> tuple[TemporalStructureRoute, ...]:
        """The registered entries, in registration order."""
        return tuple(self._entries.values())

    def __contains__(self, name: object) -> bool:
        return name in self._entries

    def get(self, name: str) -> TemporalStructureRoute:
        """The route `name`, refused by name with the registered ones."""
        try:
            return self._entries[name]
        except (KeyError, TypeError):
            raise DesignInputError(
                f"{self.decision} {name!r} is not registered; the registered names are {list(self.names())}"
            ) from None


TEMPORAL_STRUCTURES = TemporalStructureRegistry(CONVENTIONAL_SHAPES)

TEMPORAL_STRUCTURES.register(
    TemporalStructureRoute(
        CONVENTIONAL_SHAPES,
        "no temporal value is drawn: the synthesis route's conventional hyetograph shapes apply",
        (TEMPORAL_STRUCTURE,),
    ),
    shipped=True,
)
TEMPORAL_STRUCTURES.register(
    TemporalStructureRoute(
        PATTERN_DRAW,
        "synthesis draws a pattern from its own stream keyed on the design event identifier",
        (TEMPORAL_STRUCTURE, "pattern_identifier"),
    ),
    shipped=True,
)
TEMPORAL_STRUCTURES.register(
    TemporalStructureRoute(
        OBSERVED_EVENT_RESCALING,
        "synthesis rescales an observed donor event drawn from the observed donor index",
        (TEMPORAL_STRUCTURE, "donor_index_identifier", "donor_index_digest", "event_identifier", "role"),
    ),
    shipped=True,
)
TEMPORAL_STRUCTURES.register(
    TemporalStructureRoute(
        TIMING_COPULA,
        "the lag is drawn from the auxiliary timing copula given the placed values, on the timing substream",
        (TEMPORAL_STRUCTURE, "timing_copula_identifier", "lag", "lag_sign_convention"),
    ),
    shipped=True,
)


# ---- the vector files ----


@dataclass(frozen=True)
class DesignVector:
    """One handed-on design event: its identity, role values, NTR peak target and carried delay.

    `product` is `attempt` or `modal`, `temporal_structure` the route its target selected, and `audit_values` the
    coordinates that were audited and never constrain the forcing.
    """

    identity: str
    target_id: str
    product: str
    temporal_structure: str
    rain_values: Mapping[str, float]
    ntr_role: str | None
    ntr_peak_target: float | None
    delay: CarriedDelay | None
    audit_values: Mapping[str, float] = field(default_factory=dict)

    def synthesis_input(self) -> SynthesisInput:
        """The admission input of this event: its identity, rain roles and NTR peak target."""
        return SynthesisInput(self.identity, tuple(self.rain_values), self.ntr_peak_target)

    def lag_vector(self) -> LagVector:
        """The lag decision's view: the carried delay, and whether the vector places a lag (it carries an NTR target)."""
        return LagVector(delay=self.delay, places_lag=self.ntr_peak_target is not None)


@dataclass(frozen=True)
class VectorFiles:
    """What the two files hold: the vectors handed on, and the identifiers of the entries refused with their reasons."""

    vectors: tuple[DesignVector, ...]
    refused: tuple[tuple[str, str | None], ...]


def _document(path: Path, kind: str) -> list[dict[str, Any]]:
    try:
        document = json.loads(Path(path).read_text(encoding="utf-8"))
    except (OSError, ValueError) as error:
        raise DesignInputError(f"the {kind} file {str(path)!r} cannot be read: {error}") from error
    if not isinstance(document, dict) or document.get("kind") != kind or document.get("schema") != SCHEMA:
        raise DesignInputError(f"{str(path)!r} is not a {kind} document of schema {SCHEMA}")
    rows = document.get("rows")
    if not isinstance(rows, list) or not all(isinstance(row, dict) for row in rows):
        raise DesignInputError(f"the {kind} file {str(path)!r} holds no list of rows")
    return rows


def _number(value: object, where: str) -> float:
    if isinstance(value, bool) or not isinstance(value, int | float):
        raise DesignInputError(f"{where} is {value!r}: a number")
    return float(value)


def _vector(row: Mapping[str, Any], product: str) -> DesignVector:
    identity = row.get("design_event_id")
    body = row.get("vector")
    if not isinstance(identity, str) or not isinstance(body, Mapping):
        raise DesignInputError(f"a handed-on row names no design_event_id and vector: {identity!r}")
    where = f"design event {identity!r}"
    structure = (row.get("timing") or {}).get(TEMPORAL_STRUCTURE) if product == ATTEMPT_PRODUCT else None
    if structure is None:
        structure = (row.get("routes") or {}).get(TEMPORAL_STRUCTURE)
    if structure not in TEMPORAL_STRUCTURES:
        TEMPORAL_STRUCTURES.get(structure)  # refuses by name, with the registered routes
    rain = {str(name): _number(value, f"{where} rain value {name!r}") for name, value in body["rain_values"].items()}
    target = body.get("synthesis_input", {}).get("ntr_peak_target")
    ntr = None if target is None else _number(target, f"{where} NTR peak target")
    declared = body.get("synthesis_input", {})
    if tuple(declared.get("rain_roles", ())) != tuple(rain) or declared.get("identity") != identity:
        raise DesignInputError(
            f"{where}: the synthesis_input of the vector does not match its identity and rain values"
        )
    carried = body.get("carried_delay")
    delay = None
    if carried is not None:
        if structure != TIMING_COPULA:
            raise DesignInputError(
                f"{where} carries a delay under temporal structure {structure!r}, and only {TIMING_COPULA!r} draws one"
            )
        delay = CarriedDelay(_number(carried["value_hours"], f"{where} delay"), carried["sign_convention"])
    audit = {
        name: _number(item["value"], f"{where} audit value {name!r}")
        for name, item in (body.get("audit_values") or {}).items()
    }
    return DesignVector(
        identity,
        str(body.get("target_id", row.get("target_id"))),
        product,
        structure,
        rain,
        body.get("ntr_role"),
        ntr,
        delay,
        audit,
    )


def read_design_vectors(attempts_path: str | Path, modal_path: str | Path | None = None) -> VectorFiles:
    """The vectors of `design_storm_attempts.json` (and, when given, `design_storm_modal_vectors.json`) that were handed on.

    A refused row is listed in `refused` and yields no vector; a design-event identifier held twice is refused.
    """
    sources = [(Path(attempts_path), ATTEMPTS_KIND, ATTEMPT_PRODUCT)]
    if modal_path is not None:
        sources.append((Path(modal_path), MODAL_KIND, MODAL_PRODUCT))
    vectors: list[DesignVector] = []
    refused: list[tuple[str, str | None]] = []
    seen: set[str] = set()
    for path, kind, product in sources:
        for row in _document(path, kind):
            identity = row.get("design_event_id")
            if identity in seen:
                raise DesignInputError(f"design event {identity!r} is held twice in the vector files")
            seen.add(identity)
            if row.get("outcome") == HANDED_ON:
                vectors.append(_vector(row, product))
            else:
                refused.append((identity, row.get("reason")))
    return VectorFiles(tuple(vectors), tuple(refused))


# ---- the combined family ----


@dataclass(frozen=True)
class FamilyConsent:
    """The recorded consent to compose a one-coordinate target under the combined rainfall-and-NTR family.

    `target_id` is the configured target it covers, `coordinate` the one coordinate it targets (`rain` or `ntr`) and
    `statement` the words in which the consent was recorded.
    """

    target_id: str
    coordinate: str
    statement: str

    def __post_init__(self) -> None:
        """Refuse a coordinate that is neither, and a blank statement."""
        if self.coordinate not in (RAIN_COORDINATE, NTR_COORDINATE) or not self.statement.strip():
            raise ConsentError(
                f"a consent names the coordinate {RAIN_COORDINATE!r} or {NTR_COORDINATE!r} and states its words: "
                f"{self.coordinate!r}, {self.statement!r}"
            )


def family_of(vector: DesignVector) -> str:
    """The family the coordinates a vector targets compose under: rainfall, coastal, or combined when it targets both."""
    rain, ntr = bool(vector.rain_values), vector.ntr_peak_target is not None
    if rain and ntr:
        return COMBINED_TARGET
    if rain:
        return RAINFALL_TARGET
    if ntr:
        return COASTAL_ONLY
    raise DesignInputError(f"design event {vector.identity!r} targets no coordinate")


def resolve_family(
    vector: DesignVector, requested: str, consents: Mapping[str, FamilyConsent] | None = None
) -> FamilyConsent | None:
    """The consent a composition of `vector` under the family `requested` rests on, or None when it needs none.

    The family a vector's coordinates compose under needs no consent. The combined family for a vector that targets one
    coordinate needs the recorded consent of its target, naming that coordinate; any other family is refused, because it
    would drop or invent a target.
    """
    natural = family_of(vector)
    if requested == natural:
        return None
    if requested == COMBINED_TARGET:
        coordinate = RAIN_COORDINATE if natural == RAINFALL_TARGET else NTR_COORDINATE
        consent = (consents or {}).get(vector.target_id)
        if consent is None or consent.coordinate != coordinate:
            raise ConsentError(
                f"design event {vector.identity!r} targets the {coordinate} coordinate alone, and composing it under the "
                f"{COMBINED_TARGET} family needs a recorded consent of target {vector.target_id!r} for that coordinate"
            )
        return consent
    raise DesignInputError(
        f"design event {vector.identity!r} targets the {natural} family, and its entry composes the {requested} family"
    )


# ---- candidates ----


def gate_input(vector: DesignVector, statistics: Sequence[StatisticTarget], **fields: Any) -> GateInput:
    """The gate's input of `vector`: its admission input, the statistics to attain and the carried delay the lag bound reads."""
    return GateInput(
        vector.identity,
        tuple(vector.rain_values),
        vector.ntr_peak_target,
        statistics=tuple(statistics),
        carried_delay_hours=None if vector.delay is None else vector.delay.value_hours,
        **fields,
    )


def vector_selections(selections: CompositionSelections, vector: DesignVector) -> CompositionSelections:
    """`selections` with the vector's own rain target and carried delay, which the attempt scales and places by."""
    target = selections.rain_target
    if selections.rain_role is not None:
        if selections.rain_role not in vector.rain_values:
            raise DesignInputError(
                f"design event {vector.identity!r} carries no value for the rain role {selections.rain_role!r}; "
                f"its roles are {list(vector.rain_values)}"
            )
        target = vector.rain_values[selections.rain_role]
    return replace(selections, rain_target=target, carried_delay=vector.delay)


def draw_pattern_entry(
    vector: DesignVector,
    template: DesignStormEntry,
    catalog: DesignStormCatalog,
    generator: numpy.random.Generator,
    recorded: str | None = None,
) -> tuple[DesignStormEntry, str]:
    """The entry of `vector` under `pattern_draw`: `template` with its placements replaced by one drawn pattern.

    The pattern is drawn from the catalog's patterns by `generator`, a stream keyed on the design-event identifier, and
    placed alone at weight one and offset zero; a `recorded` name replays it with no draw. Returns the entry and the
    pattern identifier to record.
    """
    if vector.temporal_structure != PATTERN_DRAW:
        raise DesignInputError(
            f"design event {vector.identity!r} selects {vector.temporal_structure!r}, not {PATTERN_DRAW!r}"
        )
    name = draw_pattern(tuple(catalog.patterns), generator, recorded)
    axis = catalog.patterns[name].axis
    duration = template.duration_hours if axis == AXIS_NORMALIZED else None
    placement = PlacementDeclaration(name, Decimal(1), 0.0, duration)
    return replace(template, design_event_id=vector.identity, placements=(placement,)), name


def vector_candidate(
    vector: DesignVector,
    template: DesignStormEntry,
    input: GateInput,  # noqa: A002
    selections: CompositionSelections,
    *,
    provenance_record_id: str,
    provenance_record_sha256: str,
    consents: Mapping[str, FamilyConsent] | None = None,
    entry: DesignStormEntry | None = None,
    attributes: Mapping[str, str | int | float] | None = None,
) -> Candidate:
    """The return-level candidate of `vector` on the catalog entry `template` (or the `entry` a route derived from it).

    The entry takes the vector's identity; the family it composes under is checked against the vector's coordinates and
    the consent that covers it is recorded on the emitted event, with the temporal structure.
    """
    entry = replace(entry or template, design_event_id=vector.identity)
    consent = resolve_family(vector, entry.target_family, consents)
    recorded: dict[str, str | int | float] = {TEMPORAL_STRUCTURE: vector.temporal_structure}
    if consent is not None:
        recorded["combined_family_consent"] = consent.statement
    recorded.update(attributes or {})
    return design_storm_candidate(
        entry,
        input,
        vector_selections(selections, vector),
        provenance_record_id=provenance_record_id,
        provenance_record_sha256=provenance_record_sha256,
        attributes=recorded,
    )


def rescaling_candidate(
    vector: DesignVector,
    index: donors.ObservedDonorIndex,
    generator: numpy.random.Generator,
    compose: Compose,
    input: GateInput,  # noqa: A002
    *,
    form: str,
    arm: str,
    provenance_record_id: str,
    provenance_record_sha256: str,
    attempt_limit: int,
    recorded: Sequence[Mapping[str, str]] | None = None,
    attributes: Mapping[str, str | int | float] | None = None,
) -> Candidate:
    """The return-level candidate of `vector` under `observed_event_rescaling`.

    Its units are `donors.RescalingUnit`s: each names the donor index identifier and digest read and, for each trace of
    the vector, the donor event and the role the trace fills (`rain`, and `surge` for an NTR target). `compose(unit)` is
    the composition of one donor unit, bound by the caller to the run's routes as for any donor unit. `attributes` are
    what the emitted variables carry beside the donor index, such as the datum, epoch and elevation meaning.
    """
    if vector.temporal_structure != OBSERVED_EVENT_RESCALING:
        raise DesignInputError(
            f"design event {vector.identity!r} selects {vector.temporal_structure!r}, not {OBSERVED_EVENT_RESCALING!r}"
        )
    roles = (*(("rain",) if vector.rain_values else ()), *(("surge",) if vector.ntr_peak_target is not None else ()))
    units = donors.observed_rescaling_units(index, roles, generator, attempt_limit, recorded=recorded)
    return Candidate(
        form=form,
        arm=arm,
        input=input,
        provenance_record_id=provenance_record_id,
        provenance_record_sha256=provenance_record_sha256,
        compose=compose,
        design_event_id=vector.identity,
        observed_event_dataset_id=index.identifier,
        units=units,
        attributes={
            **(attributes or {}),
            TEMPORAL_STRUCTURE: OBSERVED_EVENT_RESCALING,
            "donor_index_identifier": index.identifier,
            "donor_index_digest": index.digest,
        },
    )


__all__ = [
    "ATTEMPTS_FILE",
    "CONVENTIONAL_SHAPES",
    "MODAL_FILE",
    "OBSERVED_EVENT_RESCALING",
    "PATTERN_DRAW",
    "TEMPORAL_STRUCTURE",
    "TEMPORAL_STRUCTURES",
    "TIMING_COPULA",
    "ConsentError",
    "DesignInputError",
    "DesignVector",
    "FamilyConsent",
    "TemporalStructureRegistry",
    "TemporalStructureRoute",
    "VectorFiles",
    "draw_pattern_entry",
    "family_of",
    "gate_input",
    "read_design_vectors",
    "rescaling_candidate",
    "resolve_family",
    "vector_candidate",
    "vector_selections",
]
