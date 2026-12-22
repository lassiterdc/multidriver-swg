"""Admission of one input, and the whole-run preflight as the union of every plan's contributions.

`preflight` runs before any computation or draw. It runs every registered contribution once, in registration order,
and raises one `PreflightError` listing every refusal (the plan that registered the check, the decision, the field and
the value received), so an operator repairs a configuration in one pass. A contribution is a function of a
`PreflightContext` returning its refusals; a plan adds its own checks with `ContributionRegistry.register(plan, check)`
and the preflight is the union of what is registered. `system_contributions()` builds the registry holding this
package's own contributions:

- `event_form`: the input's form and arm are declared in the form registry;
- `selection`: every registered decision has a route and parameters in the configuration that its route declares, a
  configured decision is registered, and the configuration table exists;
- `admission`: every input vector passes `admit`;
- `ntr_basis`: an NTR artifact the form reads, and the NTR shape source an arm reading an NTR pattern selects, declare the NTR basis the form's row requires;
- `tide_scenario`: the legacy tide route is not selected together with a sea-level scenario.

`admit` is the one admission implementation. The preflight's `admission` contribution calls it for each vector, and a
caller that admits one input before attempting it calls the same function.

Not established: that a configuration's values are valid for the routes (a route validates its own parameters when it
runs) or that the observed data a run reads exist; the preflight judges selections, declared bases and the inputs it
is handed.
"""

from __future__ import annotations

import math
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass, replace
from enum import Enum
from typing import TYPE_CHECKING, Protocol, runtime_checkable

from multidriver_swg.timeseries_synthesis import forms
from multidriver_swg.timeseries_synthesis.decisions import (
    DECISIONS,
    DecisionRegistry,
    RouteSelection,
    RouteSelectionError,
)

if TYPE_CHECKING:
    from multidriver_swg.run_configuration.main_configuration import TimeseriesSynthesisConfiguration

__all__ = [
    "CONTRIBUTIONS",
    "UNSUPPORTED_ROLES",
    "Admitted",
    "CatalogView",
    "ContributionRegistry",
    "NtrArtifact",
    "PreflightContext",
    "PreflightError",
    "PreflightInputs",
    "PreflightMode",
    "PreflightRefusal",
    "Refusal",
    "SynthesisInput",
    "admit",
    "preflight",
    "return_level_refusal",
    "system_contributions",
]

UNSUPPORTED_ROLES = "unsupported_roles"

RAINFALL_DECISION = "rainfall"
NTR_DECISION = "ntr"
TIDE_DECISION = "tide"
SCENARIO_DECISION = "sea_level_scenario"
LAG_SUPPLY_DECISION = "lag_supply"
ORDERED_LAG_ROUTE = "ordered_lag_methods"
LAG_METHODS_PARAMETER = "methods"
DONOR_DECISION = "donor"
LAG_DECISIONS = (LAG_SUPPLY_DECISION, "lag_measurement", "lag_truncation")
PATTERN_RESAMPLING_DECISION = "pattern_resampling"
SURGE_SOURCE_DECISION = "surge_source"
HUFF_DECISION = "huff_derivation"
SURGE_SHAPE_DECISION = "surge_shape_derivation"
DERIVED_NTR_ROUTE = "derived_ntr_pattern"
SUPPLIED_NTR_ROUTE = "supplied_ntr_pattern"
HUFF_DERIVED_SOURCE_KIND = "huff_derived"
NONPOSITIVE_SETTINGS = ("refuse", "apply_unscaled")

PEAK_RATIO_ROUTE = "peak_ratio"
NONPOSITIVE_TARGET_HANDLING = "nonpositive_target_handling"
REFUSE_NONPOSITIVE = "refuse"
LEGACY_TIDE_ROUTE = "legacy_recent_years"

_OMITTED = "<omitted>"


class PreflightMode(Enum):
    """How the run draws: `STOCHASTIC` draws every outcome, `INJECTED_OUTCOMES` is supplied them and draws none."""

    STOCHASTIC = "stochastic"
    INJECTED_OUTCOMES = "injected_outcomes"


@dataclass(frozen=True)
class SynthesisInput:
    """What `admit` reads of one input vector: its identity, the rain roles it carries and its NTR peak target.

    `ntr_peak_target` is None for an input that carries no NTR target.
    """

    identity: str
    rain_roles: tuple[str, ...] = ()
    ntr_peak_target: float | None = None

    def __post_init__(self) -> None:
        """Freeze the roles as a tuple."""
        object.__setattr__(self, "rain_roles", tuple(self.rain_roles))


@dataclass(frozen=True)
class NtrArtifact:
    """An NTR artifact a run reads: its name, its kind (modelled statistic, donor statistic or pattern) and the basis it declares, None if none."""

    name: str
    kind: str
    declared_basis: str | None


@runtime_checkable
class CatalogView(Protocol):
    """What the preflight reads of a design-storm catalog: the declared basis of each NTR shape source and the kinds of its patterns.

    The catalog reader of ts-design-storm-composition implements this contract, so the preflight imports nothing of it.
    """

    @property
    def surge_event_set_basis(self) -> str | None:
        """The basis the catalog's `surge_event_set` declares, None if it declares none or holds no such set."""
        ...

    @property
    def supplied_ntr_shape_basis(self) -> str | None:
        """The basis the catalog's `supplied_ntr_shape` declares, None if it declares none or holds no such shape."""
        ...

    @property
    def pattern_source_kinds(self) -> frozenset[str]:
        """The `source_kind` of every pattern the catalog declares."""
        ...


@dataclass(frozen=True)
class PreflightInputs:
    """What the preflight is handed of the run's inputs: the candidate's event form and arm, its vectors, its NTR artifacts and its design-storm catalog."""

    form: str
    arm: str
    vectors: tuple[SynthesisInput, ...] = ()
    ntr_artifacts: tuple[NtrArtifact, ...] = ()
    design_storm_catalog: CatalogView | None = None

    def __post_init__(self) -> None:
        """Freeze the vectors and artifacts as tuples."""
        object.__setattr__(self, "vectors", tuple(self.vectors))
        object.__setattr__(self, "ntr_artifacts", tuple(self.ntr_artifacts))


@dataclass(frozen=True)
class Admitted:
    """The result of `admit` for an input the form and the selected routes can run."""

    form: str


@dataclass(frozen=True)
class Refusal:
    """The result of `admit` for an input they cannot run: the `reason`, the decision and field concerned, and the detail."""

    reason: str
    decision: str
    field: str
    detail: str


def admit(input: SynthesisInput, form: str, selections: Mapping[str, RouteSelection]) -> Admitted | Refusal:  # noqa: A002
    """Return `Admitted(form)` if `input` can be run under `form` and the selected routes, else the `Refusal` that says why.

    This is the only admission implementation. It reads the input, the form's row and the selected routes, and nothing
    else, so it draws nothing and runs before any attempt. It refuses `unsupported_roles` for a rain role the selected
    rainfall route's signature lacks (when the form publishes rainfall), and for a nonpositive NTR peak target under
    `peak_ratio` with `nonpositive_target_handling = refuse` (when the form reads an NTR basis). A decision absent
    from `selections` is not judged here; the selection checks of the preflight refuse its omission.
    """
    row = forms.form(form)
    rainfall = selections.get(RAINFALL_DECISION)
    if rainfall is not None and row.publishes(forms.RAINFALL) and rainfall.declaration.role_signature is not None:
        signature = rainfall.declaration.role_signature
        missing = [role for role in input.rain_roles if role not in signature]
        if missing:
            return Refusal(
                UNSUPPORTED_ROLES,
                RAINFALL_DECISION,
                "roles",
                f"input {input.identity!r} carries rain roles {missing} that route {rainfall.entry.name!r} "
                f"does not take; its signature is {list(signature)}",
            )
    ntr_target = input.ntr_peak_target
    if (
        selections.get(NTR_DECISION) is not None
        and row.ntr_basis != forms.NTR_NOT_APPLICABLE
        and ntr_target is not None
        and not math.isfinite(ntr_target)
    ):
        return Refusal(
            UNSUPPORTED_ROLES,
            NTR_DECISION,
            "ntr_peak_target",
            f"input {input.identity!r} carries NTR peak target {ntr_target!r}, which is not a finite number",
        )
    ntr = selections.get(NTR_DECISION)
    if (
        ntr is not None
        and row.ntr_basis != forms.NTR_NOT_APPLICABLE
        and ntr.entry.name == PEAK_RATIO_ROUTE
        and ntr.parameters.get(NONPOSITIVE_TARGET_HANDLING) == REFUSE_NONPOSITIVE
        and input.ntr_peak_target is not None
        and input.ntr_peak_target <= 0
    ):
        return Refusal(
            UNSUPPORTED_ROLES,
            NTR_DECISION,
            "ntr_peak_target",
            f"input {input.identity!r} carries NTR peak target {input.ntr_peak_target!r}, which route "
            f"{PEAK_RATIO_ROUTE!r} cannot scale to under {NONPOSITIVE_TARGET_HANDLING} = {REFUSE_NONPOSITIVE!r}",
        )
    return Admitted(form)


def return_level_refusal(input: SynthesisInput, form: str, selections: Mapping[str, RouteSelection]) -> Refusal | None:  # noqa: A002
    """The refusal of a return-level input whose NTR peak target would take the `apply_unscaled` waiver, else None.

    A return-level event is a design event: its NTR peak is a target of the return period, so a target the `peak_ratio`
    route cannot scale to (nonpositive) and would waive under `nonpositive_target_handling = apply_unscaled` is refused
    here, before any composition, and nothing is emitted for it. Stochastic inputs are not judged by this function.
    """
    ntr = selections.get(NTR_DECISION)
    if (
        ntr is not None
        and forms.form(form).ntr_basis != forms.NTR_NOT_APPLICABLE
        and ntr.entry.name == PEAK_RATIO_ROUTE
        and ntr.parameters.get(NONPOSITIVE_TARGET_HANDLING) == "apply_unscaled"
        and input.ntr_peak_target is not None
        and input.ntr_peak_target <= 0
    ):
        return Refusal(
            UNSUPPORTED_ROLES,
            NTR_DECISION,
            "ntr_peak_target",
            f"return-level input {input.identity!r} carries NTR peak target {input.ntr_peak_target!r}, which route "
            f"{PEAK_RATIO_ROUTE!r} would apply unscaled under {NONPOSITIVE_TARGET_HANDLING} = 'apply_unscaled': "
            "a return-level event never takes that waiver",
        )
    return None


@dataclass(frozen=True)
class PreflightRefusal:
    """One refusal: the decision and field concerned, the value received and the reason; `plan` is set by the preflight to the registering plan."""

    decision: str
    field: str
    value: object
    reason: str
    plan: str = ""

    def __str__(self) -> str:
        """State the refusal as one line naming plan, decision, field and value."""
        return f"[{self.plan}] decision {self.decision!r}, field {self.field!r}, value {self.value!r}: {self.reason}"


class PreflightError(ValueError):
    """The one error a preflight raises, holding every refusal of every contribution in registration order."""

    def __init__(self, refusals: Iterable[PreflightRefusal]) -> None:
        self.refusals = tuple(refusals)
        lines = "\n".join(f"  - {refusal}" for refusal in self.refusals)
        super().__init__(f"the preflight refused the run with {len(self.refusals)} refusal(s):\n{lines}")


@dataclass(frozen=True)
class PreflightContext:
    """What every contribution reads: the configuration table, the inputs, the mode and the decision registry."""

    configuration: TimeseriesSynthesisConfiguration | None
    inputs: PreflightInputs
    mode: PreflightMode
    decisions: DecisionRegistry


Check = Callable[[PreflightContext], Iterable[PreflightRefusal]]


class ContributionRegistry:
    """The preflight checks each plan registered, in registration order; the preflight is their union."""

    def __init__(self) -> None:
        self._contributions: list[tuple[str, Check]] = []

    def register(self, plan: str, check: Check) -> None:
        """Register `check` under `plan`, refusing a blank plan name and a check that cannot be called."""
        if not isinstance(plan, str) or not plan.strip():
            raise ValueError(f"plan name {plan!r} is non-empty text")
        if not callable(check):
            raise ValueError(f"plan {plan!r} registers {check!r}: a preflight check is callable")
        self._contributions.append((plan, check))

    def contributions(self) -> tuple[tuple[str, Check], ...]:
        """Return every registered (plan, check) pair in registration order."""
        return tuple(self._contributions)


def preflight(
    configuration: TimeseriesSynthesisConfiguration | None,
    inputs: PreflightInputs,
    mode: PreflightMode,
    *,
    decisions: DecisionRegistry = DECISIONS,
    contributions: ContributionRegistry | None = None,
) -> None:
    """Run every registered contribution once before any computation or draw; raise one `PreflightError` listing every refusal.

    `contributions` defaults to `CONTRIBUTIONS`, this package's own. A contribution runs even when an earlier one has
    refused, so the error lists every refusal. Nothing here computes a series or builds a generator, in either mode.
    """
    if not isinstance(mode, PreflightMode):
        raise TypeError(f"mode {mode!r} is a PreflightMode: one of {list(PreflightMode)}")
    context = PreflightContext(configuration, inputs, mode, decisions)
    registry = CONTRIBUTIONS if contributions is None else contributions
    refusals: list[PreflightRefusal] = []
    for plan, check in registry.contributions():
        refusals.extend(replace(refusal, plan=plan) for refusal in check(context))
    if refusals:
        raise PreflightError(refusals)


def _form_row(context: PreflightContext) -> forms.FormRow | None:
    """The row of the inputs' form when the form and arm are declared, else None (the `event_form` contribution refuses)."""
    try:
        row = forms.form(context.inputs.form)
    except forms.FormError:
        return None
    return row if context.inputs.arm in row.arms else None


def _event_form_check(context: PreflightContext) -> Iterable[PreflightRefusal]:
    """Refuse a form not in the form registry and an arm the form does not have."""
    try:
        row = forms.form(context.inputs.form)
    except forms.FormError as error:
        return [PreflightRefusal("event_form", "form", context.inputs.form, str(error))]
    if context.inputs.arm not in row.arms:
        return [
            PreflightRefusal(
                "event_form", "arm", context.inputs.arm, f"form {row.name!r} has the arms {list(row.arms)}"
            )
        ]
    return []


def _supplied(configuration: TimeseriesSynthesisConfiguration, name: str) -> tuple[str | None, Mapping[str, object]]:
    """The route and parameters the configuration states for decision `name`; `lag_supply` is its one ordered method list."""
    if name == LAG_SUPPLY_DECISION:
        methods = configuration.lag_supply_methods
        if methods is None:
            return None, {}
        return ORDERED_LAG_ROUTE, {LAG_METHODS_PARAMETER: methods}
    for entry in configuration.decisions:
        if entry.decision == name:
            return entry.route, entry.parameters
    return None, {}


def _reached(row: forms.FormRow, arm: str, decision: str, context: PreflightContext) -> bool:
    """Whether the form's `arm` reaches `decision`; a decision the form contract does not tie to its rows is always reached.

    The form lists what it publishes and reads, and nothing it does not list is requested: a rainfall route is reached
    where rainfall is published, the donor and NTR decisions where a modelled-statistic artifact is read, the lag
    decisions where a modelled-statistic artifact or an NTR pattern is read, the tide route where a tide is published,
    and the sea-level scenario where the mean-sea-level term is. Of the design-storm decisions, pattern resampling is
    reached where a rainfall pattern is read, the surge source where an NTR pattern is read, the Huff derivation where
    the catalog declares a `huff_derived` pattern, and the surge-shape derivation where the configuration selects
    `derived_ntr_pattern` for the surge source. A decision the configuration names is checked whether or not the form
    reaches it.
    """
    if decision == RAINFALL_DECISION:
        return row.publishes(forms.RAINFALL, arm)
    if decision in (DONOR_DECISION, NTR_DECISION):
        return row.reaches(forms.MODELLED_STATISTIC_INPUT, arm)
    if decision in LAG_DECISIONS:
        return row.reaches(forms.MODELLED_STATISTIC_INPUT, arm) or row.reaches(forms.NTR_PATTERN_INPUT, arm)
    if decision == TIDE_DECISION:
        return row.publishes("predicted_tide", arm) or row.publishes("tide", arm)
    if decision == SCENARIO_DECISION:
        return row.publishes(forms.MEAN_SEA_LEVEL_TERM, arm)
    if decision == PATTERN_RESAMPLING_DECISION:
        return row.reaches(forms.RAINFALL_PATTERN_INPUT, arm)
    if decision == SURGE_SOURCE_DECISION:
        return row.reaches(forms.NTR_PATTERN_INPUT, arm)
    if decision == HUFF_DECISION:
        catalog = context.inputs.design_storm_catalog
        return catalog is not None and HUFF_DERIVED_SOURCE_KIND in catalog.pattern_source_kinds
    if decision == SURGE_SHAPE_DECISION:
        route, _ = _supplied(context.configuration, SURGE_SOURCE_DECISION) if context.configuration else (None, {})
        return route == DERIVED_NTR_ROUTE
    return True


def _resolve(context: PreflightContext) -> tuple[dict[str, RouteSelection], list[PreflightRefusal]]:
    """Select each registered decision from the configuration, returning the selections that resolved and the refusals of the rest."""
    configuration = context.configuration
    if configuration is None:
        return {}, [
            PreflightRefusal(
                "timeseries_synthesis",
                "timeseries_synthesis",
                _OMITTED,
                "the run exercises the system, so its configuration states the [timeseries_synthesis] table",
            )
        ]
    row = _form_row(context)
    registered = {decision.name for decision in context.decisions.decisions()}
    selections: dict[str, RouteSelection] = {}
    refusals: list[PreflightRefusal] = []
    named_decisions = {entry.decision for entry in configuration.decisions}
    if configuration.lag_supply_methods is not None:
        named_decisions.add(LAG_SUPPLY_DECISION)
    for decision in context.decisions.decisions():
        name = decision.name
        if name not in named_decisions and row is not None and not _reached(row, context.inputs.arm, name, context):
            continue
        route, parameters = _supplied(configuration, name)
        try:
            selection = context.decisions.select(name, route, parameters)
        except RouteSelectionError as error:
            value = route if error.field == "route" else parameters.get(error.field, _OMITTED)
            refusals.append(PreflightRefusal(error.decision, error.field, value, str(error)))
            continue
        selections[name] = selection
        if name == NTR_DECISION and selection.entry.name == PEAK_RATIO_ROUTE:
            setting = selection.parameters.get(NONPOSITIVE_TARGET_HANDLING)
            if setting not in NONPOSITIVE_SETTINGS:
                refusals.append(
                    PreflightRefusal(
                        NTR_DECISION,
                        NONPOSITIVE_TARGET_HANDLING,
                        setting,
                        f"{NONPOSITIVE_TARGET_HANDLING} is one of {list(NONPOSITIVE_SETTINGS)}",
                    )
                )
    named = [entry.decision for entry in configuration.decisions]
    if configuration.lag_supply_methods is not None:
        named.append(LAG_SUPPLY_DECISION)
    for name in named:
        if name not in registered:
            route, _ = _supplied(configuration, name)
            refusals.append(
                PreflightRefusal(
                    name,
                    "decision",
                    route,
                    f"the configuration names decision {name!r}, which no module of the system registers; "
                    f"the registered decisions are {sorted(registered)}",
                )
            )
    return selections, refusals


def _selection_check(context: PreflightContext) -> Iterable[PreflightRefusal]:
    """Refuse an omitted table, an omitted or unregistered route, an omitted or extra parameter, and a configured decision no module registers."""
    return _resolve(context)[1]


def _admission_check(context: PreflightContext) -> Iterable[PreflightRefusal]:
    """Refuse each input vector that `admit` refuses, naming the vector as the value."""
    if _form_row(context) is None:
        return []
    selections, _ = _resolve(context)
    refusals: list[PreflightRefusal] = []
    for vector in context.inputs.vectors:
        result = admit(vector, context.inputs.form, selections)
        if isinstance(result, Refusal):
            refusals.append(
                PreflightRefusal(result.decision, result.field, vector.identity, f"{result.reason}: {result.detail}")
            )
    return refusals


def _ntr_basis_check(context: PreflightContext) -> Iterable[PreflightRefusal]:
    """Refuse an NTR artifact or NTR pattern source whose declared basis differs from the one the form requires, or that declares none."""
    row = _form_row(context)
    arm = context.inputs.arm
    if row is None or row.ntr_basis == forms.NTR_NOT_APPLICABLE:
        return []
    refusals = []
    if row.reaches(forms.OBSERVED_RESIDUAL_INPUT, arm) or row.reaches(forms.MODELLED_STATISTIC_INPUT, arm):
        for artifact in context.inputs.ntr_artifacts:
            if artifact.declared_basis != row.ntr_basis:
                refusals.append(_basis_refusal(row, artifact.name, artifact.kind, artifact.declared_basis))
    if row.reaches(forms.NTR_PATTERN_INPUT, arm) and context.configuration is not None:
        route, _ = _supplied(context.configuration, SURGE_SOURCE_DECISION)
        catalog = context.inputs.design_storm_catalog
        if route == DERIVED_NTR_ROUTE:
            source, basis = "surge_event_set", None if catalog is None else catalog.surge_event_set_basis
        elif route == SUPPLIED_NTR_ROUTE:
            source, basis = "supplied_ntr_shape", None if catalog is None else catalog.supplied_ntr_shape_basis
        else:
            return refusals
        if basis != row.ntr_basis:
            refusals.append(_basis_refusal(row, source, "pattern", basis))
    return refusals


def _basis_refusal(row: forms.FormRow, name: str, kind: str, basis: str | None) -> PreflightRefusal:
    declared = "no basis" if basis is None else f"the {basis} basis"
    return PreflightRefusal(
        NTR_DECISION,
        "ntr_basis",
        basis,
        f"artifact {name!r} ({kind}) declares {declared}; form {row.name!r} reads "
        f"the {row.ntr_basis} basis, and no artifact is converted at run time",
    )


def _tide_scenario_check(context: PreflightContext) -> Iterable[PreflightRefusal]:
    """Refuse the legacy tide route selected together with a sea-level scenario: the legacy route applies none."""
    configuration = context.configuration
    if configuration is None:
        return []
    route, _ = _supplied(configuration, TIDE_DECISION)
    scenario_route, _ = _supplied(configuration, SCENARIO_DECISION)
    if route == LEGACY_TIDE_ROUTE and scenario_route is not None:
        return [
            PreflightRefusal(
                TIDE_DECISION,
                "route",
                route,
                f"route {LEGACY_TIDE_ROUTE!r} applies no sea-level scenario, and the configuration selects "
                f"scenario {scenario_route!r} for decision {SCENARIO_DECISION!r}",
            )
        ]
    return []


def system_contributions() -> ContributionRegistry:
    """Return a new registry holding this package's own contributions, in the order the preflight runs them."""
    registry = ContributionRegistry()
    registry.register("event_form", _event_form_check)
    registry.register("selection", _selection_check)
    registry.register("admission", _admission_check)
    registry.register("ntr_basis", _ntr_basis_check)
    registry.register("tide_scenario", _tide_scenario_check)
    return registry


CONTRIBUTIONS = system_contributions()
