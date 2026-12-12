"""The event-form registry: the one table of what each kind of synthesized event publishes, reads and is checked by.

Every emitted event has exactly one form. A form is one row of this table, and each consumer of the table (the
preflight, the window rule, the acceptance gate, the series publisher, the tide composition) reads its own slice of
the row through `form(name)` and `slice(name, consumer)` and holds no form table of its own. A new form is one new row
plus the slice each consumer handles; no consumer is edited to learn that a form exists.

A row's `published_variables`, `not_applicable` and `reached_inputs` differ by ARM, the structural variant of a form:
the conventional rainfall-target arm of the sampled form carries a zero NTR, and each constant form publishes a
different set of variables when its sea-level scenario is applied than when it is not. Those three fields therefore map
an arm name to a tuple; the other fields hold one value for the whole form.

Not established: that a consumer's handling of a slice is correct, or that a row's content matches the design
statement it was written from; the registry holds what the rows say and refuses a malformed row.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from types import MappingProxyType

__all__ = [
    "COASTAL_ONLY_CONSTANT",
    "CONSUMERS",
    "FORMS",
    "LEGACY_COMPONENTS",
    "RAINFALL_CONSTANT_BOUNDARY",
    "SAMPLED_COMPONENTS",
    "FormError",
    "FormRegistry",
    "FormRow",
    "form",
    "slice",
]

SAMPLED_COMPONENTS = "sampled_components"
LEGACY_COMPONENTS = "legacy_components"
RAINFALL_CONSTANT_BOUNDARY = "rainfall_constant_boundary"
COASTAL_ONLY_CONSTANT = "coastal_only_constant"

NTR_SEPARATED = "separated"
NTR_RAW = "raw"
NTR_NOT_APPLICABLE = "not_applicable"
_NTR_BASES = (NTR_SEPARATED, NTR_RAW, NTR_NOT_APPLICABLE)

OBSERVED_PARENT_BOUND = "bound"
OBSERVED_PARENT_BOUND_FOR_RAINFALL_UNITS = "bound_for_rainfall_units"
OBSERVED_PARENT_NOT_APPLICABLE = "not_applicable"
_OBSERVED_PARENTS = (
    OBSERVED_PARENT_BOUND,
    OBSERVED_PARENT_BOUND_FOR_RAINFALL_UNITS,
    OBSERVED_PARENT_NOT_APPLICABLE,
)

MEAN_SEA_LEVEL_TERM = "mean_sea_level_term"
RAINFALL = "rainfall"

PREDICTED_TIDE_INPUT = "predicted_tide"
OBSERVED_RESIDUAL_INPUT = "observed_residual_series"
MODELLED_STATISTIC_INPUT = "modelled_statistic_artifact"
OBSERVED_BASELINE_INPUT = "observed_baseline"
SCENARIO_SOURCE_INPUT = "scenario_source"
RAINFALL_PATTERN_INPUT = "rainfall_pattern"
NTR_PATTERN_INPUT = "ntr_pattern"

# The slice each consumer reads: the row fields it is handed, and no others.
CONSUMERS: Mapping[str, tuple[str, ...]] = MappingProxyType(
    {
        "preflight": ("reached_inputs", "ntr_basis", "observed_parent", "published_variables"),
        "window_rule": ("window_kind", "observed_parent"),
        "acceptance_gate": ("gate_checks",),
        "series_publisher": ("published_variables", "not_applicable"),
        "tide_composition": ("reached_inputs", "ntr_basis", "published_variables"),
    }
)

_ARM_FIELDS = ("published_variables", "not_applicable", "reached_inputs")


class FormError(ValueError):
    """A form row, form name or consumer the registry refuses; `form` names the form concerned."""

    def __init__(self, form: str, message: str) -> None:
        super().__init__(f"form {form!r}: {message}")
        self.form = form


@dataclass(frozen=True)
class FormRow:
    """One event form: its window, its gate, its variables, its inputs, its parent binding and its NTR basis.

    `published_variables`, `not_applicable` and `reached_inputs` map each arm of the form to a tuple of names; every
    arm appears in all three. `not_applicable` names fields recorded as metadata with the form as the reason, never as
    a variable or a null series. `ntr_basis` is `separated`, `raw` or `not_applicable`, and is the basis an NTR
    artifact reached by the form must declare.
    """

    name: str
    window_kind: str
    gate_checks: tuple[str, ...]
    published_variables: Mapping[str, tuple[str, ...]]
    not_applicable: Mapping[str, tuple[str, ...]]
    reached_inputs: Mapping[str, tuple[str, ...]]
    observed_parent: str
    ntr_basis: str

    def __post_init__(self) -> None:
        """Refuse a blank name or window, a basis or parent outside the closed values, and arm mappings that disagree on their arms."""
        _text(self.name, self.name, "name")
        _text(self.window_kind, self.name, "window_kind")
        if self.ntr_basis not in _NTR_BASES:
            raise FormError(self.name, f"ntr_basis {self.ntr_basis!r} is one of {list(_NTR_BASES)}")
        if self.observed_parent not in _OBSERVED_PARENTS:
            raise FormError(self.name, f"observed_parent {self.observed_parent!r} is one of {list(_OBSERVED_PARENTS)}")
        object.__setattr__(self, "gate_checks", _names(self.gate_checks, self.name, "gate_checks"))
        arms: set[str] | None = None
        for field_name in _ARM_FIELDS:
            by_arm = getattr(self, field_name)
            if not isinstance(by_arm, Mapping) or not by_arm:
                raise FormError(self.name, f"{field_name} maps each arm to its names; it holds {by_arm!r}")
            frozen = {
                _text(arm, self.name, f"{field_name} arm"): _names(names, self.name, f"{field_name}[{arm!r}]")
                for arm, names in by_arm.items()
            }
            if arms is None:
                arms = set(frozen)
            elif set(frozen) != arms:
                raise FormError(
                    self.name,
                    f"{field_name} names arms {sorted(frozen)} where the other arm fields name {sorted(arms)}",
                )
            object.__setattr__(self, field_name, MappingProxyType(frozen))
            object.__setattr__(self, field_name, MappingProxyType(frozen))
        for arm in self.published_variables:
            both = sorted(set(self.published_variables[arm]) & set(self.not_applicable[arm]))
            if both:
                raise FormError(self.name, f"arm {arm!r} publishes {both} and also records it as not applicable")

    @property
    def arms(self) -> tuple[str, ...]:
        """The arms of the form, in the order its variables name them."""
        return tuple(self.published_variables)

    def publishes(self, variable: str, arm: str | None = None) -> bool:
        """Whether `variable` is published by the form, in `arm` or, with no arm, in any arm."""
        return any(variable in self.published_variables[a] for a in self._arms_of(arm))

    def reaches(self, input_kind: str, arm: str | None = None) -> bool:
        """Whether the form reads an input of kind `input_kind`, in `arm` or, with no arm, in any arm."""
        return any(input_kind in self.reached_inputs[a] for a in self._arms_of(arm))

    def _arms_of(self, arm: str | None) -> tuple[str, ...]:
        if arm is None:
            return self.arms
        if arm not in self.published_variables:
            raise FormError(self.name, f"arm {arm!r} is not one of {list(self.arms)}")
        return (arm,)


class FormRegistry:
    """A table of form rows read by name, and by consumer slice; built from rows, never mutated."""

    def __init__(self, rows: Iterable[FormRow]) -> None:
        table: dict[str, FormRow] = {}
        for row in rows:
            if not isinstance(row, FormRow):
                raise FormError(str(row), "a registry is built from FormRow values")
            if row.name in table:
                raise FormError(row.name, "the form is declared twice")
            table[row.name] = row
        self._rows = MappingProxyType(table)

    def names(self) -> tuple[str, ...]:
        """Every form name, in declaration order."""
        return tuple(self._rows)

    def with_row(self, row: FormRow) -> FormRegistry:
        """Return a registry holding these rows and `row`, refusing a form already declared."""
        return FormRegistry((*self._rows.values(), row))

    def form(self, name: str) -> FormRow:
        """Return the row of `name`, refusing a form the registry does not hold and naming the value received."""
        try:
            return self._rows[name]
        except (KeyError, TypeError):
            raise FormError(str(name), f"not a declared form; the declared forms are {list(self._rows)}") from None

    def slice(self, name: str, consumer: str) -> Mapping[str, object]:
        """Return the fields of `name`'s row that `consumer` reads, refusing a consumer the registry does not know."""
        if consumer not in CONSUMERS:
            raise FormError(name, f"{consumer!r} is not a form consumer; the consumers are {list(CONSUMERS)}")
        row = self.form(name)
        return MappingProxyType({field_name: getattr(row, field_name) for field_name in CONSUMERS[consumer]})


def _text(value: object, form_name: str, label: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise FormError(form_name, f"{label} is {value!r}: it is non-empty text")
    return value


def _names(value: object, form_name: str, label: str) -> tuple[str, ...]:
    if isinstance(value, str) or not isinstance(value, Iterable):
        raise FormError(form_name, f"{label} is {value!r}: it is a sequence of names")
    names = tuple(value)
    for name in names:
        _text(name, form_name, f"{label} entry")
    repeated = sorted({name for name in names if names.count(name) > 1})
    if repeated:
        raise FormError(form_name, f"{label} lists {repeated} more than once")
    return names


FORMS = FormRegistry(
    (
        FormRow(
            name=SAMPLED_COMPONENTS,
            window_kind="rain_and_peak_anchored",
            gate_checks=("integrity", "feasibility", "attainment", "length", "enabled_optional_checks"),
            published_variables={
                "stochastic": ("rainfall", "predicted_tide", "separated_ntr", MEAN_SEA_LEVEL_TERM, "storm_tide"),
                "conventional_rainfall_target": (
                    "rainfall",
                    "predicted_tide",
                    "separated_ntr",
                    MEAN_SEA_LEVEL_TERM,
                    "storm_tide",
                ),
                "conventional_combined_target": (
                    "rainfall",
                    "predicted_tide",
                    "separated_ntr",
                    MEAN_SEA_LEVEL_TERM,
                    "storm_tide",
                ),
            },
            not_applicable={
                "stochastic": (),
                "conventional_rainfall_target": ("ntr_target", "ntr_donor", "lag"),
                "conventional_combined_target": ("ntr_donor",),
            },
            reached_inputs={
                "stochastic": (
                    PREDICTED_TIDE_INPUT,
                    OBSERVED_RESIDUAL_INPUT,
                    MODELLED_STATISTIC_INPUT,
                    OBSERVED_BASELINE_INPUT,
                ),
                "conventional_rainfall_target": (PREDICTED_TIDE_INPUT, OBSERVED_BASELINE_INPUT, RAINFALL_PATTERN_INPUT),
                "conventional_combined_target": (
                    PREDICTED_TIDE_INPUT,
                    OBSERVED_BASELINE_INPUT,
                    RAINFALL_PATTERN_INPUT,
                    NTR_PATTERN_INPUT,
                ),
            },
            observed_parent=OBSERVED_PARENT_BOUND,
            ntr_basis=NTR_SEPARATED,
        ),
        FormRow(
            name=LEGACY_COMPONENTS,
            window_kind="legacy_route",
            gate_checks=("legacy_policy",),
            published_variables={"legacy": ("rainfall", "raw_ntr", "tide", "storm_tide")},
            not_applicable={"legacy": (MEAN_SEA_LEVEL_TERM,)},
            reached_inputs={"legacy": (PREDICTED_TIDE_INPUT, OBSERVED_RESIDUAL_INPUT, MODELLED_STATISTIC_INPUT)},
            observed_parent=OBSERVED_PARENT_BOUND,
            ntr_basis=NTR_RAW,
        ),
        FormRow(
            name=RAINFALL_CONSTANT_BOUNDARY,
            window_kind="rain_anchored",
            gate_checks=(
                "integrity",
                "rainfall_feasibility",
                "rainfall_attainment",
                "constancy",
                "equation",
                "length",
            ),
            published_variables={
                "absolute": ("rainfall", "boundary"),
                "scenario_relative": ("rainfall", "base", MEAN_SEA_LEVEL_TERM, "boundary"),
            },
            not_applicable={
                "absolute": ("tide", "ntr", MEAN_SEA_LEVEL_TERM),
                "scenario_relative": ("tide", "ntr"),
            },
            reached_inputs={"absolute": (), "scenario_relative": (SCENARIO_SOURCE_INPUT,)},
            observed_parent=OBSERVED_PARENT_BOUND_FOR_RAINFALL_UNITS,
            ntr_basis=NTR_NOT_APPLICABLE,
        ),
        FormRow(
            name=COASTAL_ONLY_CONSTANT,
            window_kind="configured_event_length",
            gate_checks=("integrity", "constancy", "equation", "length"),
            published_variables={
                "absolute": ("boundary",),
                "scenario_relative": ("base", MEAN_SEA_LEVEL_TERM, "boundary"),
            },
            not_applicable={
                "absolute": ("rainfall", "tide", "ntr", MEAN_SEA_LEVEL_TERM),
                "scenario_relative": ("rainfall", "tide", "ntr"),
            },
            reached_inputs={"absolute": (), "scenario_relative": (SCENARIO_SOURCE_INPUT,)},
            observed_parent=OBSERVED_PARENT_NOT_APPLICABLE,
            ntr_basis=NTR_NOT_APPLICABLE,
        ),
    )
)


def form(name: str) -> FormRow:
    """Return the row of the form `name` from the registry the package reads."""
    return FORMS.form(name)


def slice(name: str, consumer: str) -> Mapping[str, object]:  # noqa: A001 — the name is the registry's reading interface
    """Return the fields of the form `name` that `consumer` reads, from the registry the package reads."""
    return FORMS.slice(name, consumer)
