"""The route registries of the Monte Carlo design-storm sampler: every method choice is a named entry with a contract.

A METHOD CHOICE IS A REGISTRY ENTRY. The sampler makes five choices that a flood modeller could settle in more than one
defensible way, and each is a `Registry` here, with its own entry type and its own registration contract (table T3):

- the FORMULATION of a target (`MCDS-U`, `MCDS-AND`, `MCDS-OR`): its name, how many target statistics it names and
  whether its level is a univariate annual inverse or a joint level set; it has no default, every target names one;
- the TARGET DEFINITION (`fitted_level` by default, `componentwise_marginal_levels`): its name, the kinds of input it
  reads for each level read, its label, its check and the function that resolves a target's level;
- the PLACEMENT LAW (`conditional_thin_band` by default, `density_arc_length`, `most_likely_point`): its name, its law in
  stated coordinates, the samplers admitted for it, its benchmark and the function that places a point;
- the COORDINATE SCOPE (`attained_roles` by default, `audit_coordinates`): its name and its binding rule;
- the TEMPORAL STRUCTURE the sampler passes to synthesis (`conventional_shapes` by default, `pattern_draw`,
  `observed_event_rescaling`, `timing_copula`): its name, the kinds of input it adds to a target's read set, its draw
  law and the provenance fields it records. The registry of the synthesis routes themselves belongs to
  `timeseries_synthesis`; what is registered here is the selection the sampler passes and the reads it implies.

THE REGISTRATION CONTRACT. `Registry.register` takes an entry that declares every field of its contract, refuses one
that leaves a field empty or a name already held, and adds it. Nothing else changes: the configuration reader, the
read-set function and every dispatch in this package look a route up by the name a target selects, and no module but
this one names a route. A route's own implementation module registers it through the same call, with the name constants
below, so a further route is added by one `register` call in whatever module implements it. The census test of
`tests/monte_carlo_design_storms/test_routes.py` holds this: it registers a test route for each registry and reads the
source of every module of the package, and none changed and none but this one holds a route name as text.

EXTENSION POINTS are defensible routes this run does not build. Each is named in `EXTENSION_POINTS` with the contract
that enabling it states, and selecting one is refused by name with that contract, never silently ignored.
"""

from __future__ import annotations

from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from typing import Generic, TypeVar

from multidriver_swg.dependence_modelling.regular_exceedance import AND, KINDS, OR

# The decisions, as a configuration and a refusal name them.
FORMULATION = "formulation"
TARGET_DEFINITION = "target_definition"
PLACEMENT_LAW = "placement"
COORDINATE_SCOPE = "coordinate_scope"
TEMPORAL_STRUCTURE = "temporal_structure"
OCCURRENCE_CONVERSION = "occurrence_conversion"
RETURN_PERIOD_SCALE = "return_period_scale"

# Formulations.
MCDS_U = "MCDS-U"
MCDS_AND = "MCDS-AND"
MCDS_OR = "MCDS-OR"
UNIVARIATE = "univariate"
JOINT = "joint"
LEVEL_READS = (UNIVARIATE, JOINT)

# Target definitions.
FITTED_LEVEL = "fitted_level"
COMPONENTWISE_MARGINAL_LEVELS = "componentwise_marginal_levels"

# Placement laws and the samplers admitted for them.
CONDITIONAL_THIN_BAND = "conditional_thin_band"
DENSITY_ARC_LENGTH = "density_arc_length"
MOST_LIKELY_POINT = "most_likely_point"
QUADRATURE_INVERSE_CDF = "quadrature_inverse_cdf"
MODAL_OPTIMISER = "modal_optimiser"

# Coordinate scopes.
ATTAINED_ROLES = "attained_roles"
AUDIT_COORDINATES = "audit_coordinates"

# Temporal structures.
CONVENTIONAL_SHAPES = "conventional_shapes"
PATTERN_DRAW = "pattern_draw"
OBSERVED_EVENT_RESCALING = "observed_event_rescaling"
TIMING_COPULA = "timing_copula"

# Return-period scales.
ANNUAL_EXCEEDANCE = "annual_exceedance"
AVERAGE_RECURRENCE = "average_recurrence"

# The product selector `design_products`.
MONTE_CARLO_SAMPLE = "monte_carlo_sample"
MOST_LIKELY_DESIGN_STORM = "most_likely_design_storm"
DESIGN_PRODUCTS = (MONTE_CARLO_SAMPLE, MOST_LIKELY_DESIGN_STORM)

# The kinds of input a target reads, which `resolve_target_reads` returns one `Read` of each for.
MARGINAL_FIT = "marginal_fit"
DESIGN_STORM_COPULA = "design_storm_copula"
OCCURRENCE_RECORD = "occurrence_record"
TIMING_COPULA_READ = "timing_copula"
OBSERVED_DONOR_INDEX = "observed_donor_index"
READ_KINDS = (MARGINAL_FIT, DESIGN_STORM_COPULA, OCCURRENCE_RECORD, TIMING_COPULA_READ, OBSERVED_DONOR_INDEX)


class RouteError(ValueError):
    """A route that is not registered, or a registration that does not meet its contract, naming the decision and value."""


@dataclass(frozen=True)
class Formulation:
    """The registration contract of a formulation: its name, its statistic count and whether its level is joint or univariate.

    A joint formulation also names the kind (`AND` or `OR`) of regular joint exceedance its level set is drawn on.
    """

    name: str
    statistic_count: int
    level_read: str
    kind: str | None = None

    def contract_problems(self) -> list[str]:
        """What this entry leaves undeclared or declares outside its contract."""
        problems = []
        if (
            isinstance(self.statistic_count, bool)
            or not isinstance(self.statistic_count, int)
            or self.statistic_count < 1
        ):
            problems.append(f"statistic_count is {self.statistic_count!r}, a whole number of at least one")
        if self.level_read not in LEVEL_READS:
            problems.append(f"level_read is {self.level_read!r}, and the reads are {list(LEVEL_READS)}")
        if self.level_read == JOINT:
            if self.kind not in KINDS:
                problems.append(
                    f"a joint formulation names its kind, one of {list(KINDS)}, and this one names {self.kind!r}"
                )
            if isinstance(self.statistic_count, int) and self.statistic_count != 2:
                problems.append("a joint level set is placed on a pair of statistics, so its statistic_count is 2")
        elif self.kind is not None:
            problems.append(f"a univariate formulation names no kind, and this one names {self.kind!r}")
        return problems


@dataclass(frozen=True)
class TargetDefinition:
    """The registration contract of a target definition.

    `inputs` maps each level read the definition serves to the kinds of input it reads for it, `formulations` names the
    formulations it applies to, `label` states what a target of this definition is labelled with, `resolve(admitted)`
    returns the target's `TargetLevel` and `check(level, admitted)` raises when that level fails its own check.
    """

    name: str
    inputs: Mapping[str, tuple[str, ...]]
    formulations: tuple[str, ...]
    label: str
    check: Callable[..., None]
    resolve: Callable[..., object]

    def contract_problems(self) -> list[str]:
        """What this entry leaves undeclared or declares outside its contract."""
        problems = []
        if not isinstance(self.inputs, Mapping) or not self.inputs:
            problems.append("inputs is empty: it maps a level read to the kinds of input read")
        else:
            for level_read, kinds in self.inputs.items():
                if level_read not in LEVEL_READS:
                    problems.append(
                        f"inputs names the level read {level_read!r}, and the reads are {list(LEVEL_READS)}"
                    )
                unknown = [kind for kind in kinds if kind not in READ_KINDS]
                if unknown or MARGINAL_FIT not in kinds:
                    problems.append(
                        f"inputs for {level_read!r} are {list(kinds)}: they hold {MARGINAL_FIT!r} and kinds of {list(READ_KINDS)}"
                    )
        if not self.formulations:
            problems.append("formulations is empty: it names the formulations the definition applies to")
        if not isinstance(self.label, str) or not self.label:
            problems.append("label is empty")
        for member in ("check", "resolve"):
            if not callable(getattr(self, member)):
                problems.append(f"{member} cannot be called")
        return problems


@dataclass(frozen=True)
class PlacementLaw:
    """The registration contract of a placement law.

    `law` states the law in its coordinates, `samplers` names the samplers admitted for it, `benchmark` states how the
    law is checked and `place(level_set, generator)` returns the placed point of one attempt.
    """

    name: str
    law: str
    samplers: tuple[str, ...]
    benchmark: str
    place: Callable[..., object]

    def contract_problems(self) -> list[str]:
        """What this entry leaves undeclared or declares outside its contract."""
        problems = []
        for member in ("law", "benchmark"):
            if not isinstance(getattr(self, member), str) or not getattr(self, member):
                problems.append(f"{member} is empty")
        if not self.samplers:
            problems.append("samplers is empty: it names the samplers admitted for the law")
        if not callable(self.place):
            problems.append("place cannot be called")
        return problems


@dataclass(frozen=True)
class CoordinateScope:
    """The registration contract of a coordinate scope: its name and the rule that binds a coordinate to a role."""

    name: str
    binding_rule: str

    def contract_problems(self) -> list[str]:
        """What this entry leaves undeclared."""
        return [] if isinstance(self.binding_rule, str) and self.binding_rule else ["binding_rule is empty"]


@dataclass(frozen=True)
class TemporalStructure:
    """The registration contract of the temporal-structure selection the sampler passes to synthesis.

    `inputs` are the kinds of input the structure adds to a target's read set, `draw_law` states the law it draws its
    temporal values by and `provenance_fields` names what it records.
    """

    name: str
    inputs: tuple[str, ...]
    draw_law: str
    provenance_fields: tuple[str, ...]

    def contract_problems(self) -> list[str]:
        """What this entry leaves undeclared or declares outside its contract."""
        problems = []
        unknown = [kind for kind in self.inputs if kind not in READ_KINDS]
        if unknown:
            problems.append(f"inputs names {unknown}, and the kinds are {list(READ_KINDS)}")
        if not isinstance(self.draw_law, str) or not self.draw_law:
            problems.append("draw_law is empty")
        if not self.provenance_fields:
            problems.append("provenance_fields is empty")
        return problems


E = TypeVar("E")


@dataclass
class Registry(Generic[E]):
    """The entries of one decision, by name, with the decision's default (None where a selection is explicit)."""

    decision: str
    default: str | None
    entry_type: type
    _entries: dict[str, E] = field(default_factory=dict)
    _protected: set[str] = field(default_factory=set)

    def register(self, entry: E, *, shipped: bool = False) -> E:
        """Add `entry`; refuse an entry of another type, a held name or an incomplete contract. `shipped` protects it."""
        if not isinstance(entry, self.entry_type):
            raise RouteError(
                f"{self.decision}: register takes a {self.entry_type.__name__}, and was given {type(entry).__name__}"
            )
        name = entry.name  # type: ignore[attr-defined]
        if not isinstance(name, str) or not name:
            raise RouteError(f"{self.decision}: a route is named by non-empty text, not {name!r}")
        if name in self._entries:
            raise RouteError(f"{self.decision}: a route named {name!r} is already registered")
        problems = entry.contract_problems()  # type: ignore[attr-defined]
        if problems:
            raise RouteError(
                f"{self.decision}: route {name!r} does not meet its registration contract: {'; '.join(problems)}"
            )
        self._entries[name] = entry
        if shipped:
            self._protected.add(name)
        return entry

    def unregister(self, name: str) -> None:
        """Remove the route `name`; a shipped route cannot be removed."""
        if name in self._protected:
            raise RouteError(f"{self.decision}: the shipped route {name!r} cannot be unregistered")
        if name not in self._entries:
            raise RouteError(f"{self.decision}: no route named {name!r} is registered; the names are {self.names()}")
        del self._entries[name]

    def names(self) -> tuple[str, ...]:
        """The registered names, in registration order."""
        return tuple(self._entries)

    def __contains__(self, name: object) -> bool:
        return name in self._entries

    def get(self, name: str) -> E:
        """The entry `name`, refused by name with the decision, the value received and the registered names."""
        try:
            return self._entries[name]
        except (KeyError, TypeError):
            pass
        message = f"{self.decision} {name!r} is not registered; the registered names are {list(self.names())}"
        contract = EXTENSION_POINTS.get((self.decision, name)) if isinstance(name, str) else None
        if contract is not None:
            message += f"; {name!r} is an extension point, not a shipped route, and enabling it states: {contract}"
        raise RouteError(message)


EXTENSION_POINTS: dict[tuple[str, str], str] = {
    (TARGET_DEFINITION, "ensemble_empirical_nearest"): (
        "register a target resolver that reads a generated ensemble, declaring its name, inputs, label and check; "
        "it needs the project's generator-independence constraint amended and adds generator ancestry that the graph's no-generator ancestry check "
        "excludes only for targets of other routes"
    ),
    (COORDINATE_SCOPE, "extended_attainment"): (
        "register a binding rule that reads a synthesis role declaration; it is enabled by that declaration"
    ),
}

FORMULATIONS: Registry[Formulation] = Registry(FORMULATION, None, Formulation)
TARGET_DEFINITIONS: Registry[TargetDefinition] = Registry(TARGET_DEFINITION, FITTED_LEVEL, TargetDefinition)
PLACEMENT_LAWS: Registry[PlacementLaw] = Registry(PLACEMENT_LAW, CONDITIONAL_THIN_BAND, PlacementLaw)
COORDINATE_SCOPES: Registry[CoordinateScope] = Registry(COORDINATE_SCOPE, ATTAINED_ROLES, CoordinateScope)
TEMPORAL_STRUCTURES: Registry[TemporalStructure] = Registry(TEMPORAL_STRUCTURE, CONVENTIONAL_SHAPES, TemporalStructure)

REGISTRIES: Mapping[str, Registry] = {
    FORMULATION: FORMULATIONS,
    TARGET_DEFINITION: TARGET_DEFINITIONS,
    PLACEMENT_LAW: PLACEMENT_LAWS,
    COORDINATE_SCOPE: COORDINATE_SCOPES,
    TEMPORAL_STRUCTURE: TEMPORAL_STRUCTURES,
}

FORMULATIONS.register(Formulation(MCDS_U, 1, UNIVARIATE), shipped=True)
FORMULATIONS.register(Formulation(MCDS_AND, 2, JOINT, AND), shipped=True)
FORMULATIONS.register(Formulation(MCDS_OR, 2, JOINT, OR), shipped=True)

COORDINATE_SCOPES.register(
    CoordinateScope(
        ATTAINED_ROLES,
        "a coordinate binds to the attainable role of the selected synthesis route that carries its statistic "
        "identity, unit and duration, and a coordinate no role attains is refused",
    ),
    shipped=True,
)
COORDINATE_SCOPES.register(
    CoordinateScope(
        AUDIT_COORDINATES,
        "every coordinate is audited against the roles of the selected synthesis route and reported, and a "
        "coordinate no role attains is recorded and not refused",
    ),
    shipped=True,
)

TEMPORAL_STRUCTURES.register(
    TemporalStructure(
        CONVENTIONAL_SHAPES,
        (),
        "no temporal value is drawn: the synthesis route's conventional hyetograph shapes apply",
        ("temporal_structure",),
    ),
    shipped=True,
)
TEMPORAL_STRUCTURES.register(
    TemporalStructure(
        PATTERN_DRAW,
        (),
        "synthesis draws a pattern from its own stream keyed on the design event identifier",
        ("temporal_structure", "pattern_identifier"),
    ),
    shipped=True,
)
TEMPORAL_STRUCTURES.register(
    TemporalStructure(
        OBSERVED_EVENT_RESCALING,
        (OBSERVED_DONOR_INDEX,),
        "synthesis rescales an observed donor event drawn from the observed donor index",
        ("temporal_structure", "donor_index_identifier", "donor_index_digest", "donor_event_identifier"),
    ),
    shipped=True,
)
TEMPORAL_STRUCTURES.register(
    TemporalStructure(
        TIMING_COPULA,
        (TIMING_COPULA_READ,),
        "the lag is drawn from the auxiliary timing copula given the placed values, on the timing substream",
        ("temporal_structure", "timing_copula_identifier", "lag", "lag_sign_convention"),
    ),
    shipped=True,
)

__all__ = [
    "ANNUAL_EXCEEDANCE",
    "ATTAINED_ROLES",
    "AUDIT_COORDINATES",
    "AVERAGE_RECURRENCE",
    "CONDITIONAL_THIN_BAND",
    "CONVENTIONAL_SHAPES",
    "COORDINATE_SCOPE",
    "COORDINATE_SCOPES",
    "COMPONENTWISE_MARGINAL_LEVELS",
    "DENSITY_ARC_LENGTH",
    "DESIGN_PRODUCTS",
    "DESIGN_STORM_COPULA",
    "EXTENSION_POINTS",
    "FITTED_LEVEL",
    "FORMULATION",
    "FORMULATIONS",
    "JOINT",
    "LEVEL_READS",
    "MARGINAL_FIT",
    "MCDS_AND",
    "MCDS_OR",
    "MCDS_U",
    "MODAL_OPTIMISER",
    "MONTE_CARLO_SAMPLE",
    "MOST_LIKELY_DESIGN_STORM",
    "MOST_LIKELY_POINT",
    "OBSERVED_DONOR_INDEX",
    "OBSERVED_EVENT_RESCALING",
    "OCCURRENCE_CONVERSION",
    "OCCURRENCE_RECORD",
    "PATTERN_DRAW",
    "PLACEMENT_LAW",
    "PLACEMENT_LAWS",
    "QUADRATURE_INVERSE_CDF",
    "READ_KINDS",
    "REGISTRIES",
    "RETURN_PERIOD_SCALE",
    "TARGET_DEFINITION",
    "TARGET_DEFINITIONS",
    "TEMPORAL_STRUCTURE",
    "TEMPORAL_STRUCTURES",
    "TIMING_COPULA",
    "TIMING_COPULA_READ",
    "UNIVARIATE",
    "CoordinateScope",
    "Formulation",
    "PlacementLaw",
    "Registry",
    "RouteError",
    "TargetDefinition",
    "TemporalStructure",
]
