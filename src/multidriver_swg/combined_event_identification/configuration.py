"""The event-definition configuration of the combined-event identification, and the one reader of it.

What counts as an event is decided by per-variable parameters, and this module is their only statement: each of `rain` and
`surge` is a table carrying its separation, its inactive level, its treatment of an event longer than a configured length
and its treatment of a step the product holds no reading for. `read_configuration` reads one mapping into an
`EventDefinitionConfiguration` holding one `VariableDefinition` per variable, and every module of this package that decides
an event reads that type rather than a raw mapping. Each definition names the variable whose rules it states, set from the
table the reader took it from, so a rule that differs between the two variables reads which one it serves from the definition
it is handed rather than from an argument beside it.

The key set is closed and every key is required. A key the reader does not name is refused, because a setting outside the
closed set is one its writer believes is live while no rule of this system reads it, and an absent key is refused because
each parameter is a decision the run has to make: none of them has a default, so a run that names none is refused before any
rule of this system runs. Every refusal is a `ConfigurationError` naming the key's dotted path (`rain.long_event.length`), so
an operator repairs the configuration without reading this module.

A duration is text `pandas.Timedelta` parses, such as `12h` or `48h`, and it is positive: a duration of zero or less names
no window. Whether a duration is a whole number of a series' steps is a question only a series can answer, so it is asked
where the duration meets a series and never here.

The `combination` table names the rule that joins a product's rain events with the surge events into combined events. It
holds one key, `rule`, and the rule is a methodological route with selection required: the reader is handed the registry
of combination rules, refuses a table, a key or a name outside it, and applies no rule when the run names none.

The `exclusions` table is the one table whose keys are optional, because its absence is a decision this package states: an
event that touches a gap in the record is kept by default, so a run that names no exclusion keeps every event its
criterion selects and publishes each one's missing-data measure instead. Its two keys are a percent-missing threshold and
a list of event identifiers, and a list entry is refused unless it is written `<variable>:<product>:<start>`, the form the
`missing_data` module's `event_identifier` builds; whether a listed identifier names an event of the run is a question
only the selection can answer, so it is refused there and not here.

The `threshold_sweep` table states the candidate thresholds a sweep counts each variable's events at: `rain` in
millimetres and `surge` in feet, each a non-empty list of finite numbers without repeats. The table and both of its keys
are optional, because a candidate decides nothing about the run's events: an absent key takes the five values of the
legacy threshold experiment.

The `commensurability` table states the three decisions of the commensurability test, none of which has a default: `interval`,
the name of the route that computes the per-class interval of the diagonal proportion, `confidence_level`, the confidence
level of that interval, and `unmodelled_count`, the name of the route that counts the observed events only durations outside
the modelled set would have selected. Each route is a methodological route with selection required, so the reader is handed
the two registries, refuses a name outside them and applies no route when the run names none. The confidence level is a
number strictly between 0 and 1.

The reader also takes the statistics each variable's fit models. A method's declared statistics are read through its
registry before any fit exists, and a statistic the method declares that the variable's fit does not model is refused naming
the variable, the key and the variable's modelled set, because a criterion over a statistic no fit models resolves to no
threshold and would be refused only when a fit arrives, long after the configuration was accepted.

An inactive level is a finite number. A NaN compares false against every step and an infinity stands above or below every
one, so either leaves the rule "a step is inactive at or below the level" with no step it can decide while the reading looks
like a configured value: a NaN makes every step active and an infinity makes every step inactive, and neither refusal would
ever reach the run. Both are refused where the level is read and again where a definition is built, and a negative level
stays a level, because a boundary below every observed value is a choice a run may make.

The two method registries are arguments of the reader. The tables that name a selection method are read here, and a table
is checked against the parameter type its method declares at registration, in the registry passed in. Accepting the
registries here is what keeps this module from importing a selection module, and each variable's table is read against its
own registry, so a surge table can name no rain method. A parameter type that states no `read` of its own — the return-period
parameters one multi-duration method of each variable declares, whose keys live in the module that names them — is read
through the reader that module registers for it at import, so one reader serves every table of that type and this module
still imports no module that names a method.

The two treatments are closed vocabularies. `LongEventTreatment` names whether an event longer than the configured length is
kept whole or cut to that length, and the length is the field beside it on `VariableDefinition`, which is why the reader
refuses a length under `none` and a missing length under `cut`. `MissingStepTreatment` names how a step with no reading
bears on an event boundary: `INACTIVE` reads it as inactive for the separation, `LEGACY` reads it the way the pre-refactor
rule of that variable did, and `NEITHER` makes it neither active nor inactive, so a stretch of missing steps does not count
toward the separation.

The file's own edit lives here too, because this module states the keys it writes. `stage_event_definition_table` sets one
variable's threshold at `threshold_address` (the key path that variable's selected method states it at) and replaces the
whole `exclusions` table, in the `[combined_event_identification]` table of a main-configuration file, keeping every other
byte; the caller injects the validator that checks the proposed file, so this system imports no other compute system. Its
handle is `run_configuration.selection_update.StagedWrite`, the one handle both owners of an edited file return.
`read_exclusion_identifier` is the one statement of the identifier grammar the loader, a selection's scope match and the
interactive candidate reader share.

The run's production caller of `read_configuration` is the fit row's body in `workflow.rule_bodies`. It reads the
`[combined_event_identification]` table the run-start record carries as the plain mapping the main configuration
stored, with the two variables' method registries, so each variable's separation and inactive level reach a fit
sample through this reader and no second reading of the table exists.
"""

from __future__ import annotations

import enum
import shutil
import tomllib
from collections.abc import Callable, Collection, Iterator, Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import pandas as pd
import tomlkit
from tomlkit.exceptions import TOMLKitError

from multidriver_swg.run_configuration.selection_update import StagedWrite

__all__ = [
    "EVENT_DEFINITION_TABLE",
    "ConfigurationError",
    "EventDefinitionConfiguration",
    "LongEventTreatment",
    "MissingStepTreatment",
    "VariableDefinition",
    "read_configuration",
    "read_exclusion_identifier",
    "stage_event_definition_table",
    "threshold_address",
    "update_event_definition_table",
]

# The table of a main-configuration file these variables' event definitions are stated in.
EVENT_DEFINITION_TABLE = "combined_event_identification"

RAIN = "rain"
SURGE = "surge"
EXCLUSIONS = "exclusions"
COMBINATION = "combination"
COMMENSURABILITY = "commensurability"
THRESHOLD_SWEEP = "threshold_sweep"

# The legacy threshold experiment's five values per variable, evenly spaced: millimetres for rain, feet for surge.
_LEGACY_RAIN_THRESHOLD_SWEEP = (40.0, 45.0, 50.0, 55.0, 60.0)
_LEGACY_SURGE_THRESHOLD_SWEEP = (3.5, 3.175, 2.85, 2.525, 2.2)

# The closed key set. A module that adds a key of this configuration adds it to the tuple it belongs to in the same change,
# so the reader refuses an unknown key rather than leaving a setting nothing reads. A variable's table is closed over the
# keys that variable's modules read, so a variable's method keys are admitted by the change that reads them: `surge`'s two
# arrive with the surge methods, just as `rain`'s arrived with the rain method.
_VARIABLE_NAMES = (RAIN, SURGE)
_CONFIGURATION_KEYS = (*_VARIABLE_NAMES, COMBINATION, COMMENSURABILITY, EXCLUSIONS, THRESHOLD_SWEEP)
_VARIABLE_KEYS = {
    RAIN: ("inactive_level", "long_event", "method", "methods", "missing_step", "separation"),
    SURGE: ("inactive_level", "long_event", "method", "methods", "missing_step", "separation"),
}
_LONG_EVENT_KEYS = ("length", "treatment")
_EXCLUSION_KEYS = ("events", "percent_missing")
_COMBINATION_KEYS = ("rule",)
_COMMENSURABILITY_KEYS = ("confidence_level", "interval", "unmodelled_count")


class ConfigurationError(ValueError):
    """A configuration this module refuses: a key outside the closed set, a key left unset, or a value of another type."""


# The readers of the parameter types that state none of their own. A method's table is read into the type its
# registration declares, and a type shared by more than one variable's method states the reader in the module that names
# its keys, which registers it here at import: this module then reads that table without importing anything the type's
# own module imports back, and one reader serves every variable's table of that type.
_TABLE_READERS: dict[type, Callable[..., object]] = {}


def _register_table_reader(parameter_type: type, reader: Callable[..., object]) -> None:
    """Register `reader` as the reader of `parameter_type`'s method tables, for a type that states none of its own.

    `reader` takes a method's table and the key's dotted path as `path`, and returns the parameter object the table
    states. It is called in the place a `read` class method would be, so a type may state either one and nothing else
    changes. A later registration for one type replaces the earlier one, because the module that declares the type's
    table registers it once at import and a second import of that module is the same statement.
    """
    if not isinstance(parameter_type, type):
        raise ConfigurationError(
            f"parameter type {parameter_type!r} is a {type(parameter_type).__name__}: it is the type a method's "
            "parameters are read into"
        )
    if not callable(reader):
        raise ConfigurationError(
            f"reader {reader!r} is not callable: it reads a method's table into the parameter object the method declares"
        )
    _TABLE_READERS[parameter_type] = reader


class _ReadOnlyTables(Mapping[str, object]):
    """The method tables a frozen configuration holds, which no caller may add to or replace.

    A frozen dataclass freezes its FIELDS and not the object a field points at, so a plain `dict` here would accept
    `configuration.rain_method_parameters["single_duration"] = ...` and leave a configuration a run has already read
    stating parameters it did not read. `Mapping` supplies no item assignment, so every such write raises `TypeError`.
    Deliberately NOT `types.MappingProxyType`: this module's import surface is closed to the standard-library modules it
    already names, and a check refuses a wider set, so the read-only mapping is stated here.
    """

    __slots__ = ("_tables",)

    def __init__(self, tables: Mapping[str, object]) -> None:
        """Hold a copy of `tables`, so a caller's later edit to the mapping it passed changes nothing."""
        self._tables = dict(tables)

    def __getitem__(self, name: str) -> object:
        """The parameters `name` holds, refusing a name no table was read for."""
        return self._tables[name]

    def __iter__(self) -> Iterator[str]:
        """Every method name a table was read for, in the order the reader read them."""
        return iter(self._tables)

    def __len__(self) -> int:
        """How many method tables the configuration holds."""
        return len(self._tables)

    def __repr__(self) -> str:
        """The tables as their own dictionary reads, so a message naming them states what they hold."""
        return repr(self._tables)


class LongEventTreatment(enum.Enum):
    """The closed treatments of an event longer than a configured length: `none`, or `cut` to that length."""

    NONE = "none"
    CUT = "cut"


class MissingStepTreatment(enum.Enum):
    """The closed treatments of a step with no reading, where the independence rule meets an event's boundary."""

    INACTIVE = "inactive"
    LEGACY = "legacy"
    NEITHER = "neither"


@dataclass(frozen=True)
class VariableDefinition:
    """One variable's event definition: the variable it defines, its separation, its inactive level and its two treatments.

    `variable` names the variable whose rules the definition states, `rain` or `surge`, and the reader sets it from the table
    it read the definition from: the two variables' missing-step rules differ, so a rule reads which one it applies from the
    definition rather than from an argument beside it. `separation` is the shortest inactive stretch that makes two runs of
    active steps two events, and `inactive_level` is the finite value at or below which a step is inactive: millimetres per
    step for rain, feet for surge. `long_event` names the treatment of an over-long event and `long_event_length` the length a
    `CUT` keeps, `None` under `NONE`. `missing_step` names how a step with no reading bears on an event boundary.
    """

    variable: str
    separation: pd.Timedelta
    inactive_level: float
    long_event: LongEventTreatment
    long_event_length: pd.Timedelta | None
    missing_step: MissingStepTreatment

    def __post_init__(self) -> None:
        """Refuse a field the definition cannot hold, a variable outside the two, and a length disagreeing with its treatment."""
        if self.variable not in _VARIABLE_NAMES:
            closed = ", ".join(repr(name) for name in _VARIABLE_NAMES)
            raise ConfigurationError(
                f"variable {self.variable!r} is not one of {closed}: a definition names the variable whose rules it states, "
                "and no configuration states another one"
            )
        if not isinstance(self.separation, pd.Timedelta) or pd.isna(self.separation):
            raise ConfigurationError(f"separation {self.separation!r} is not a pandas.Timedelta")
        if self.separation <= pd.Timedelta(0):
            raise ConfigurationError(f"separation {self.separation!r} is not positive: a zero separation merges no run")
        if isinstance(self.inactive_level, bool) or not isinstance(self.inactive_level, int | float):
            raise ConfigurationError(f"inactive_level {self.inactive_level!r} is not a number")
        if not _is_finite(self.inactive_level):
            raise ConfigurationError(
                f"inactive_level {self.inactive_level!r} is not a finite number, so no step is ever at or below it"
            )
        if not isinstance(self.long_event, LongEventTreatment):
            raise ConfigurationError(f"long_event {self.long_event!r} is not a LongEventTreatment")
        if not isinstance(self.missing_step, MissingStepTreatment):
            raise ConfigurationError(f"missing_step {self.missing_step!r} is not a MissingStepTreatment")
        if self.long_event is LongEventTreatment.CUT:
            if not isinstance(self.long_event_length, pd.Timedelta) or self.long_event_length <= pd.Timedelta(0):
                raise ConfigurationError(
                    f"long_event_length {self.long_event_length!r} is not the positive pandas.Timedelta a cut keeps"
                )
        elif self.long_event_length is not None:
            raise ConfigurationError(
                f"long_event_length {self.long_event_length!r} is stated under {self.long_event.value!r}, which cuts nothing"
            )
        object.__setattr__(self, "inactive_level", float(self.inactive_level))


@dataclass(frozen=True)
class EventDefinitionConfiguration:
    """One run's configuration: the event definition of each variable, the method each selection runs, and its exclusions.

    Each definition names its own variable. `combination_rule` is the name of the combination rule that joins a product's
    rain events with the surge events into combined events; a configuration states it, because a run that names no rule
    is refused and the rule is a methodological route with no default. `rain_method` and `surge_method` are the names of
    the methods the run's two selections run, absent when the run names none, and `rain_method_parameters` and
    `surge_method_parameters` hold the parameter object read for each method of that variable whose table the run states,
    by the method's name: a run names one method per variable and may state tables beside it, and a multi-duration method
    is the one a table is stated for without being the method a run selects through. `exclusion_percent_missing` is the
    percent-missing threshold above which an event is excluded, absent when the run configures none, and
    `exclusion_identifiers` is the events the run names to exclude whatever their measure states, which the
    `exclusions.events` key states. `rain_threshold_sweep` and `surge_threshold_sweep` are the candidate thresholds of the
    two variables' sweeps, which `threshold_sweep.rain` and `threshold_sweep.surge` state.

    `interval_route` and `unmodelled_count_route` name the two routes of the commensurability test and `confidence_level` is
    the level of the interval the first computes; each is a decision the run makes, so each is required and none has a
    default.
    """

    rain: VariableDefinition
    surge: VariableDefinition
    combination_rule: str
    interval_route: str
    confidence_level: float
    unmodelled_count_route: str
    rain_method: str | None = None
    rain_method_parameters: Mapping[str, object] = field(default_factory=dict)
    surge_method: str | None = None
    surge_method_parameters: Mapping[str, object] = field(default_factory=dict)
    exclusion_percent_missing: float | None = None
    exclusion_identifiers: tuple[str, ...] = ()
    rain_threshold_sweep: tuple[float, ...] = _LEGACY_RAIN_THRESHOLD_SWEEP
    surge_threshold_sweep: tuple[float, ...] = _LEGACY_SURGE_THRESHOLD_SWEEP

    def __post_init__(self) -> None:
        """Refuse a variable given anything but a `VariableDefinition` naming that same variable, and a method it cannot read."""
        if not isinstance(self.combination_rule, str) or not self.combination_rule:
            raise ConfigurationError(
                f"the combination rule {self.combination_rule!r} is not text: a rule is named by the name its registration "
                "states"
            )
        for attribute, noun in (
            ("interval_route", "interval route"),
            ("unmodelled_count_route", "unmodelled-count route"),
        ):
            stated = getattr(self, attribute)
            if not isinstance(stated, str) or not stated:
                raise ConfigurationError(
                    f"the {noun} {stated!r} is not text: a route is named by the name its registration states"
                )
        object.__setattr__(
            self, "confidence_level", _confidence_level(self.confidence_level, f"{COMMENSURABILITY}.confidence_level")
        )
        for field_name in (RAIN, SURGE):
            definition = getattr(self, field_name)
            if not isinstance(definition, VariableDefinition):
                raise ConfigurationError(f"{field_name} {definition!r} is not a VariableDefinition")
            if definition.variable != field_name:
                raise ConfigurationError(
                    f"{field_name} holds the definition of {definition.variable!r}: each variable's table is read into the "
                    "definition that names it, because the definition decides which variable's rules apply"
                )
        for variable in _VARIABLE_NAMES:
            name_attr = f"{variable}_method"
            tables_attr = f"{variable}_method_parameters"
            name = getattr(self, name_attr)
            if name is not None and (not isinstance(name, str) or not name):
                raise ConfigurationError(
                    f"the {variable} method {name!r} is not text: a method is named by the name its registration states"
                )
            held = dict(getattr(self, tables_attr))
            for method_name, parameters in held.items():
                if not isinstance(method_name, str) or not method_name:
                    raise ConfigurationError(
                        f"the {variable} method {method_name!r} is not text: a method is named by its registered name"
                    )
                if parameters is None:
                    raise ConfigurationError(
                        f"the parameters of {variable} method {method_name!r} are None: a method's table is read into the "
                        "object its own registration declares"
                    )
            if name is not None and name not in held:
                raise ConfigurationError(
                    f"the {variable} method {name!r} holds no parameters: a configuration states the table of the "
                    f"method it names, and it holds the tables of {', '.join(repr(held_name) for held_name in held) or 'none'}"
                )
            object.__setattr__(self, tables_attr, _ReadOnlyTables(held))
        object.__setattr__(
            self,
            "exclusion_percent_missing",
            _percent_missing(self.exclusion_percent_missing, f"{EXCLUSIONS}.percent_missing"),
        )
        object.__setattr__(
            self, "exclusion_identifiers", _identifiers(self.exclusion_identifiers, f"{EXCLUSIONS}.events")
        )
        for variable in _VARIABLE_NAMES:
            field_name = f"{variable}_threshold_sweep"
            object.__setattr__(
                self,
                field_name,
                _candidate_thresholds(getattr(self, field_name), f"{THRESHOLD_SWEEP}.{variable}"),
            )


def read_configuration(
    mapping: Mapping[str, object],
    *,
    rain_methods: Mapping[str, object],
    surge_methods: Mapping[str, object],
    combination_rules: Mapping[str, object],
    interval_routes: Mapping[str, object],
    unmodelled_count_routes: Mapping[str, object],
    modelled: Mapping[str, Collection[object]],
) -> EventDefinitionConfiguration:
    """Read one configuration mapping into the two variables' event definitions, their methods and the exclusions.

    `rain_methods` and `surge_methods` are the registries of the two variables' selection methods. A variable's table that
    states a method table is checked against the registry passed for that variable: each table is read into the parameter
    type its own method declares at registration, so this module imports no selection module and no method's parameters are
    restated here. A registry that offers neither statement is refused when a table states one, because a table cannot be
    read without the registry that holds its method.

    `combination_rules` is the registry of combination rules, and the `combination` table's one key, `rule`, names the rule
    that joins rain and surge events. The rule is a methodological route with selection required: a configuration that
    states no `combination` table, no `rule`, or a rule the registry does not hold is refused, and no rule is applied by
    default.

    `interval_routes` and `unmodelled_count_routes` are the registries of the two routes the `commensurability` table names,
    which are read as `combination_rules` is: each name is a methodological route with selection required, and the table's
    `confidence_level` is a number strictly between 0 and 1.

    `modelled` maps each variable (`rain`, `surge`) to the statistics that variable's fit models. For each variable whose
    table names a method, the statistics the method declares from its parameters are read through the variable's registry
    and every one outside `modelled[variable]` is refused with a `ConfigurationError` naming the variable, the key and that
    variable's modelled set. The refusal needs no fit.

    A configuration whose table names no method is read, and a configuration that names one whose table it states is
    read too: whether the registry holds the name is the selection's question, and each entry point refuses a name no
    method answers to with `UnknownMethodError`, the error an absent name draws. The `exclusions` table is optional in both
    of its keys: a run that configures neither excludes nothing, the events it selects being kept by default, and a table
    present with one key read states one exclusion. The `threshold_sweep` table is optional in both of its keys too.
    """
    if not isinstance(mapping, Mapping):
        raise ConfigurationError(
            f"the configuration is a {type(mapping).__name__}: it is a mapping of one table per variable, and a value of "
            "another kind carries no key this reader names"
        )
    held = _modelled_sets(modelled)
    _refuse_keys_outside(mapping, _CONFIGURATION_KEYS, prefix="")
    percent_missing, identifiers = _exclusions(mapping)
    combination_rule = _combination_rule(mapping, combination_rules)
    interval_route, confidence_level, unmodelled_count_route = _commensurability(
        mapping, interval_routes, unmodelled_count_routes
    )
    rain = _read_variable(mapping, RAIN)
    rain_method, rain_parameters = _read_methods(mapping[RAIN], RAIN, rain_methods)
    _refuse_unmodelled(RAIN, rain_method, rain_parameters, rain_methods, held[RAIN])
    surge = _read_variable(mapping, SURGE)
    surge_method, surge_parameters = _read_methods(mapping[SURGE], SURGE, surge_methods)
    _refuse_unmodelled(SURGE, surge_method, surge_parameters, surge_methods, held[SURGE])
    return EventDefinitionConfiguration(
        rain=rain,
        combination_rule=combination_rule,
        interval_route=interval_route,
        confidence_level=confidence_level,
        unmodelled_count_route=unmodelled_count_route,
        surge=surge,
        rain_method=rain_method,
        rain_method_parameters=rain_parameters,
        surge_method=surge_method,
        surge_method_parameters=surge_parameters,
        exclusion_percent_missing=percent_missing,
        exclusion_identifiers=identifiers,
        **_threshold_sweep(mapping),
    )


def _combination_rule(mapping: Mapping[str, object], registry: Mapping[str, object]) -> str:
    """Read the `combination` table into the name of a rule `registry` holds, refusing a table, a key or a name it cannot."""
    table = _table_at(mapping, COMBINATION, prefix="")
    _refuse_keys_outside(table, _COMBINATION_KEYS, prefix=COMBINATION)
    return _route_name(table, "rule", registry, prefix=COMBINATION, noun="combination rule")


def _route_name(
    table: Mapping[str, object], key: str, registry: Mapping[str, object], *, prefix: str, noun: str
) -> str:
    """Read `key` of `table` into the name of a route `registry` holds, refusing a name of another kind and one it lacks.

    A route is a methodological route with selection required, so no name is a default: an absent key, a value that is no
    text and a name outside the registry are each refused by the key's dotted path.
    """
    path = f"{prefix}.{key}"
    name = _value_at(table, key, prefix=prefix)
    if not isinstance(name, str) or not name:
        raise ConfigurationError(
            f"key {path!r} is {name!r}: the {noun} is named by the name its registration states, and a value of another "
            "kind names none"
        )
    if name not in registry:
        held = ", ".join(repr(held_name) for held_name in registry) or "none"
        raise ConfigurationError(
            f"key {path!r} names {name!r}, which no {noun} answers to: the registry holds {held}, and the {noun} is a "
            "decision the run makes, so there is no default"
        )
    return name


def _commensurability(
    mapping: Mapping[str, object], interval_routes: Mapping[str, object], unmodelled_count_routes: Mapping[str, object]
) -> tuple[str, float, str]:
    """Read the `commensurability` table into its interval route, its confidence level and its unmodelled-count route."""
    table = _table_at(mapping, COMMENSURABILITY, prefix="")
    _refuse_keys_outside(table, _COMMENSURABILITY_KEYS, prefix=COMMENSURABILITY)
    interval = _route_name(table, "interval", interval_routes, prefix=COMMENSURABILITY, noun="interval route")
    level = _confidence_level(
        _value_at(table, "confidence_level", prefix=COMMENSURABILITY), f"{COMMENSURABILITY}.confidence_level"
    )
    count = _route_name(
        table, "unmodelled_count", unmodelled_count_routes, prefix=COMMENSURABILITY, noun="unmodelled-count route"
    )
    return interval, level, count


def _confidence_level(value: object, path: str) -> float:
    """Return `value` as the confidence level it is, refusing a number outside the open interval (0, 1) and no number at all."""
    level = _number(value, path)
    if not 0.0 < level < 1.0:
        raise ConfigurationError(
            f"key {path!r} is {level}: a confidence level is a number strictly between 0 and 1, such as 0.95"
        )
    return level


def _modelled_sets(modelled: object) -> dict[str, Collection[object]]:
    """Return `modelled` as one collection of statistics per variable, refusing a mapping that is not exactly that.

    `StatisticKey` carries no variable, so the modelled statistics are stated per variable: an unqualified set would accept
    a surge criterion reading a statistic only rain models.
    """
    if not isinstance(modelled, Mapping):
        raise ConfigurationError(
            f"modelled is a {type(modelled).__name__}: it maps each variable to the statistics that variable's fit models"
        )
    unknown = [name for name in modelled if name not in _VARIABLE_NAMES]
    absent = [name for name in _VARIABLE_NAMES if name not in modelled]
    if unknown or absent:
        raise ConfigurationError(
            f"modelled holds the variables {sorted(map(str, modelled))}: it holds exactly {', '.join(_VARIABLE_NAMES)}, "
            "one set of modelled statistics each"
        )
    held: dict[str, Collection[object]] = {}
    for variable in _VARIABLE_NAMES:
        statistics = modelled[variable]
        if isinstance(statistics, str | bytes) or not isinstance(statistics, Collection):
            raise ConfigurationError(
                f"modelled[{variable!r}] is a {type(statistics).__name__}: it is the collection of statistics the "
                f"{variable} fit models"
            )
        held[variable] = statistics
    return held


def _refuse_unmodelled(
    variable: str,
    method: str | None,
    parameters: Mapping[str, object],
    registry: Mapping[str, object],
    modelled: Collection[object],
) -> None:
    """Refuse a statistic the selected method declares that `modelled` does not hold, naming the variable and the key.

    The declared statistics are read from the method's own parameters through its registry, so the refusal needs no fit.
    A variable whose table names no method declares none.
    """
    if method is None:
        return
    statistics = getattr(registry, "statistics", None)
    if not callable(statistics):
        raise ConfigurationError(
            f"key {f'{variable}.method'!r} states a method and the {variable} registry states no statistics for it: the "
            "statistics a method declares are read through its registry"
        )
    for key in statistics(method)(parameters[method]):
        if key not in modelled:
            held = ", ".join(sorted(str(candidate) for candidate in modelled)) or "none"
            raise ConfigurationError(
                f"{variable} method {method!r} declares the statistic {str(key)!r}, which the {variable} fit does not "
                f"model: the {variable} fit models {held}, and a criterion over a statistic no fit models resolves to no "
                "threshold"
            )


def _read_variable(mapping: Mapping[str, object], variable: str) -> VariableDefinition:
    """Read `variable`'s table in `mapping` into the definition that names it, refusing every key and value it cannot read."""
    table = _table_at(mapping, variable, prefix="")
    _refuse_keys_outside(table, _VARIABLE_KEYS[variable], prefix=variable)
    long_event_table = _table_at(table, "long_event", prefix=variable)
    _refuse_keys_outside(long_event_table, _LONG_EVENT_KEYS, prefix=f"{variable}.long_event")
    long_event, long_event_length = _long_event(long_event_table, variable)
    return VariableDefinition(
        variable=variable,
        separation=_duration(_value_at(table, "separation", prefix=variable), f"{variable}.separation"),
        inactive_level=_number(_value_at(table, "inactive_level", prefix=variable), f"{variable}.inactive_level"),
        long_event=long_event,
        long_event_length=long_event_length,
        missing_step=_missing_step(_value_at(table, "missing_step", prefix=variable), variable),
    )


def _read_methods(
    table: Mapping[str, object], variable: str, registry: Mapping[str, object]
) -> tuple[str | None, dict[str, object]]:
    """Read `variable`'s table into the method it names and the parameter object of every table it states.

    A table that states neither `method` nor `methods` names no method of this variable, and is read as it is. The name a
    run states is kept as text: whether a registry holds it is the selection's question, and the rain entry point refuses a
    name no method answers to with `UnknownMethodError`, the error an absent name draws too. Each table under `methods` is
    read by the parameter type its own method declares at registration, so a table for a method no registration holds is
    refused by the registry itself and a method's own keys are refused by that method's type and not here. A run that names
    a method and states no table for it is refused, because the table is the only place its parameters are stated.
    """
    if not any(key in table for key in ("method", "methods")):
        return None, {}
    name: str | None = None
    if "method" in table:
        stated = table["method"]
        if not isinstance(stated, str) or not stated:
            raise ConfigurationError(
                f"key {f'{variable}.method'!r} is {stated!r}: a method is named by the name its registration states, and a "
                "value of another kind names none"
            )
        name = stated
    parameters: dict[str, object] = {}
    source: Callable[[str], type] | None = None
    if name is not None:
        # The name is looked up before any table is read, so a run that names a method no registry holds is refused as
        # an unknown METHOD rather than as a missing key: the registry raises its own `UnknownMethodError` for a name it
        # does not hold, and a name with no table is the milder fault of a table its writer forgot to state.
        source = _method_source(registry, variable)
        source(name)
    if "methods" in table:
        if source is None:
            source = _method_source(registry, variable)
        tables = _table_at(table, "methods", prefix=variable)
        for method, method_table in tables.items():
            parameters[method] = _parameter_object(source, method, method_table, f"{variable}.methods.{method}")
    if name is not None and name not in parameters:
        raise ConfigurationError(
            f"key {f'{variable}.method'!r} names {name!r} and key {f'{variable}.methods.{name}'!r} is absent: the table "
            "of the method a run names is what its parameters are read from, so a named method with no table states no "
            "parameters at all"
        )
    return name, parameters


def _method_source(registry: object, variable: str) -> Callable[[str], type]:
    """The parameter-type lookup of `variable`'s method registry, refusing one that offers none.

    A registry is one variable's `MethodRegistry`, and this module reaches it through the one statement it needs — the
    type a method declares its parameters as — rather than by its type, so that no selection module is imported here and
    the registry stays the one reader of which names it holds: calling it with a name it does not hold raises the
    registry's own `UnknownMethodError`, which this module re-raises rather than translating.
    """
    parameters = getattr(registry, "parameters", None)
    if callable(parameters):
        return parameters
    raise ConfigurationError(
        f"key {f'{variable}.method'!r} states a method and the {variable} registry states no method: a configuration is "
        "read against each variable's method registry, which states the names a run may choose and the parameters each "
        "one declares"
    )


def _parameter_object(parameters: Callable[[str], type], name: str, table: object, path: str) -> object:
    """Read `table` into the parameter object the method `name` declares, refusing a table it cannot read.

    The type is the one that method declares at registration. It is read through its own `read` class method where it
    states one, and through the reader registered for it where it states none: a type shared by more than one variable's
    method carries its keys' reader in the module that names them, so one reader serves every table of that type, and a
    type with neither is refused rather than read by a guess about its fields.
    """
    if not isinstance(table, Mapping):
        raise ConfigurationError(
            f"key {path!r} is {table!r}: it is the table of the method's own parameters, and a value of another kind "
            "carries none of them"
        )
    declared = parameters(name)
    read = getattr(declared, "read", None)
    if read is not None:
        return read(table, path=path)
    reader = _TABLE_READERS.get(declared)
    if reader is None:
        raise ConfigurationError(
            f"method {name!r} declares no way to read its parameter table, and no reader is registered for "
            f"{declared!r}, so key {path!r} cannot be read: a parameter type states a `read` class method taking the "
            "table and the key's path, or the module that declares its table registers a reader for it"
        )
    return reader(table, path=path)


def _exclusions(mapping: Mapping[str, object]) -> tuple[float | None, tuple[str, ...]]:
    """Read the optional `exclusions` table of `mapping` into its percent-missing threshold and its identifier list."""
    if EXCLUSIONS not in mapping:
        return None, ()
    table = _table_at(mapping, EXCLUSIONS, prefix="")
    _refuse_keys_outside(table, _EXCLUSION_KEYS, prefix=EXCLUSIONS)
    percent_missing = (
        _percent_missing(table["percent_missing"], f"{EXCLUSIONS}.percent_missing")
        if "percent_missing" in table
        else None
    )
    identifiers = _identifiers(table["events"], f"{EXCLUSIONS}.events") if "events" in table else ()
    return percent_missing, identifiers


def _threshold_sweep(mapping: Mapping[str, object]) -> dict[str, Any]:
    """Read the optional `threshold_sweep` table of `mapping` into the configuration fields its keys fill."""
    if THRESHOLD_SWEEP not in mapping:
        return {}
    table = _table_at(mapping, THRESHOLD_SWEEP, prefix="")
    _refuse_keys_outside(table, _VARIABLE_NAMES, prefix=THRESHOLD_SWEEP)
    return {f"{variable}_threshold_sweep": table[variable] for variable in _VARIABLE_NAMES if variable in table}


def _candidate_thresholds(value: object, path: str) -> tuple[float, ...]:
    """Return `value` as the candidate thresholds it lists: a non-empty list of finite numbers without repeats."""
    if isinstance(value, str | bytes) or not isinstance(value, Sequence) or not value:
        raise ConfigurationError(f"key {path!r} is {value!r}: it is a non-empty list of candidate thresholds")
    thresholds = tuple(_number(entry, f"{path}[{index}]") for index, entry in enumerate(value))
    if len(set(thresholds)) != len(thresholds):
        raise ConfigurationError(f"key {path!r} is {value!r}: a candidate threshold is stated once")
    return thresholds


def _percent_missing(value: object, path: str) -> float | None:
    """Return `value` as the percent-missing threshold it is, refusing a value outside `[0, 100]` and no number at all.

    The threshold is the largest percentage a kept event may hold, so both ends are read: zero excludes every event
    whose widened span misses a step, and one hundred excludes no event the measure can produce.
    """
    if value is None:
        return None
    if isinstance(value, bool) or not isinstance(value, int | float):
        raise ConfigurationError(
            f"key {path!r} is {value!r}: a percent-missing threshold is a number in [0, 100], and a value of another "
            "kind states no percentage"
        )
    if pd.isna(value) or not 0 <= value <= 100:
        raise ConfigurationError(
            f"key {path!r} is {value!r}: it is a percentage, so it lies in [0, 100], and a value outside that range "
            "excludes either every event or none while reading like a threshold"
        )
    return float(value)


def _identifiers(value: object, path: str) -> tuple[str, ...]:
    """Return `value` as the identifiers it lists, refusing a value that is no list and an entry that is no identifier."""
    if isinstance(value, str | bytes) or not isinstance(value, Sequence):
        raise ConfigurationError(
            f"key {path!r} is {value!r}: it is a list of identifiers, each written '<variable>:<product>:<start>', and a "
            "value of another kind lists none"
        )
    return tuple(_identifier(entry, f"{path}[{index}]") for index, entry in enumerate(value))


def read_exclusion_identifier(text: object, *, path: str = f"{EXCLUSIONS}.events") -> tuple[str, str, str]:
    """Return the `(variable, product, start)` an exclusion identifier spells, refusing text that is not that form.

    The form is the one `event_identifier` writes, stated once in that function: a variable, the source product, and the
    instant the event starts, each separated by a colon and the last read as an ISO 8601 instant. The variable is the text
    before the first colon, the product the text before the second, and the start is the rest, so an identifier whose rest
    holds another colon is read as one start and refused when that text is no instant. The loader, a selection's scope
    match and the interactive candidate reader all parse an identifier here, so no second statement of the grammar exists.
    This function reads the form and does not build it, because a configuration may name an event this run's record no
    longer states, which is a selection's refusal to make rather than this reader's. `path` is the key the refusal names.
    """
    if not isinstance(text, str):
        raise ConfigurationError(
            f"key {path!r} is {text!r}: an identifier is text of the form '<variable>:<product>:<start>', and a value "
            "of another kind names no event"
        )
    parts = text.split(":", 2)
    if len(parts) != 3 or not parts[0] or not parts[1]:
        raise ConfigurationError(
            f"key {path!r} is {text!r}: an identifier states a variable, a product and an instant separated by colons, "
            "and this text does not"
        )
    variable, product, start = parts
    try:
        instant = pd.Timestamp(start)
    except (TypeError, ValueError) as error:
        raise ConfigurationError(
            f"key {path!r} is {text!r}: its start {start!r} is no ISO 8601 instant, so it names no event of any record"
        ) from error
    if pd.isna(instant):
        raise ConfigurationError(f"key {path!r} is {text!r}: its start states no instant, so it names no event")
    return variable, product, start


def _identifier(value: object, path: str) -> str:
    """Return `value` as the identifier it spells, refusing text `read_exclusion_identifier` does not read."""
    read_exclusion_identifier(value, path=path)
    return str(value)


def threshold_address(mapping: Mapping[str, object], variable: str) -> tuple[str, ...]:
    """The key path, within the event-definition table `mapping`, of the threshold `variable`'s selected method states.

    A threshold is the one number of a stop rule that selects on a level: `rain.methods.single_duration.threshold` and
    `surge.methods.peak_threshold.threshold` are examples, and which key path it is depends on the method the variable's
    `method` key names, so the answer is read from the table and not restated per method. The method must be named, its
    table must be stated, and that table must state `threshold`: a method that stops on a count (`target_events_per_year`,
    `events_per_year`) or on a return-period table states no threshold, and is refused naming the key path that is absent.
    """
    if variable not in _VARIABLE_NAMES:
        closed = ", ".join(repr(name) for name in _VARIABLE_NAMES)
        raise ConfigurationError(f"variable {variable!r} is not one of {closed}: only these have a threshold to set")
    table = _table_at(mapping, variable, prefix="")
    if "method" not in table:
        raise ConfigurationError(
            f"key {f'{variable}.method'!r} is absent: a threshold belongs to the method a variable selects"
        )
    method = table["method"]
    if not isinstance(method, str) or not method:
        raise ConfigurationError(
            f"key {f'{variable}.method'!r} is {method!r}: a method is named by its registered name"
        )
    methods = _table_at(table, "methods", prefix=variable)
    method_table = _table_at(methods, method, prefix=f"{variable}.methods")
    if "threshold" not in method_table:
        raise ConfigurationError(
            f"key {f'{variable}.methods.{method}.threshold'!r} is absent: the {variable} method {method!r} states no "
            "threshold, so there is none to set"
        )
    return (variable, "methods", method, "threshold")


def stage_event_definition_table(
    path: str | Path,
    *,
    threshold: tuple[str, object] | None = None,
    exclusions: Mapping[str, object] | None = None,
    validate: Callable[[Path], object],
) -> StagedWrite:
    """Write and validate the `.partial` file of one main-configuration edit and return its handle; `path` is unchanged.

    `threshold` is `(variable, value)`: the variable's threshold is set at `threshold_address` in the file's
    `[combined_event_identification]` table, to a finite number. `exclusions` replaces the whole `exclusions` table with
    the mapping given, so a key it omits (`percent_missing` when only `events` is given) is no longer stated; the mapping is
    read by this module's own `exclusions` reader before anything is written. Either or both may be given, and one edit
    states at least one. Every other byte of the file stays as it was, comments and layout included, because the edit is
    made on the parsed document and the result is read back and compared with the original at the changed key paths alone.

    `validate` is the caller's check of the proposed file (`validate(staged_path)`), supplied by the caller so that this
    system imports no other compute system. Whatever it raises is raised here after the `.partial` file is removed. The
    handle's `commit()` renames the file over `path` and `discard()` removes it.
    """
    target = Path(path)
    if threshold is None and exclusions is None:
        raise ConfigurationError(
            "an edit of the event-definition table states a threshold, exclusions or both, and this one states neither"
        )
    original = target.read_bytes().decode("utf-8")
    table = _table_at(tomllib.loads(original), EVENT_DEFINITION_TABLE, prefix="")
    replacements: dict[tuple[str, ...], object] = {}
    if threshold is not None:
        variable, value = threshold
        address = threshold_address(table, variable)
        replacements[(EVENT_DEFINITION_TABLE, *address)] = _number(value, ".".join(address))
    if exclusions is not None:
        _exclusions({EXCLUSIONS: exclusions})
        replacements[(EVENT_DEFINITION_TABLE, EXCLUSIONS)] = _plain_table(exclusions)
    staged = target.with_name(target.name + ".partial")
    try:
        staged.write_bytes(_edited(original, replacements, target).encode("utf-8"))
        shutil.copymode(target, staged)
        validate(staged)
    except BaseException:
        staged.unlink(missing_ok=True)
        raise
    return StagedWrite(target, staged)


def update_event_definition_table(
    path: str | Path,
    *,
    threshold: tuple[str, object] | None = None,
    exclusions: Mapping[str, object] | None = None,
    validate: Callable[[Path], object],
) -> None:
    """Stage the edit `stage_event_definition_table` states and commit it, or change nothing when it is refused."""
    stage_event_definition_table(path, threshold=threshold, exclusions=exclusions, validate=validate).commit()


def _plain_table(value: Mapping[str, object]) -> dict[str, object]:
    """`value` as plain dicts and lists, so the document stores no object it did not make."""
    return {
        key: _plain_table(item)
        if isinstance(item, Mapping)
        else list(item)
        if isinstance(item, Sequence) and not isinstance(item, str)
        else item
        for key, item in value.items()
    }


def _edited(original: str, replacements: Mapping[tuple[str, ...], object], target: Path) -> str:
    """The text of `original` with each key path of `replacements` set, read back and checked against `original`."""
    where = ", ".join(".".join(key_path) for key_path in replacements)
    expected = tomllib.loads(original)
    try:
        document = tomlkit.parse(original)
        for key_path, value in replacements.items():
            held: Any = document
            wanted: Any = expected
            for segment in key_path[:-1]:
                held, wanted = held[segment], wanted[segment]
            held[key_path[-1]] = value
            wanted[key_path[-1]] = value
        text = document.as_string()
        crlf = original.count("\r\n")
        if crlf > original.count("\n") - crlf:
            text = text.replace("\r\n", "\n").replace("\n", "\r\n")
        read_back = tomllib.loads(text)
    except (TOMLKitError, tomllib.TOMLDecodeError, TypeError, ValueError, KeyError) as error:
        raise ConfigurationError(
            f"the edit of {where} cannot be written into {target}, which is left as it was: {error}"
        ) from error
    if read_back != expected:
        raise ConfigurationError(
            f"the edit of {where} reads back as other values than it states, so {target} is left as it was"
        )
    return text


def _table_at(mapping: Mapping[str, object], key: str, *, prefix: str) -> Mapping[str, object]:
    """Return the table `mapping` carries at `key`, refusing its absence and a value that is not a mapping."""
    path = _path(prefix, key)
    value = _value_at(mapping, key, prefix=prefix)
    if not isinstance(value, Mapping):
        raise ConfigurationError(
            f"key {path!r} is {value!r}: it is a table of the keys this configuration reads for it, and a value of another "
            "kind carries none of them"
        )
    return value


def _value_at(table: Mapping[str, object], key: str, *, prefix: str) -> object:
    """Return the value `table` carries at `key`, refusing its absence by the key's dotted path."""
    if key not in table:
        raise ConfigurationError(
            f"key {_path(prefix, key)!r} is absent: every parameter of an event definition is stated, because none of them "
            "has a default and an absent one is a decision the run cannot make"
        )
    return table[key]


def _refuse_keys_outside(table: Mapping[str, object], names: tuple[str, ...], *, prefix: str) -> None:
    """Refuse a key of `table` that is not one of `names`, naming the key's dotted path and the closed set."""
    closed = ", ".join(repr(name) for name in names)
    for key in table:
        if key not in names:
            raise ConfigurationError(
                f"key {_path(prefix, str(key))!r} is outside the closed key set ({closed}): a key this reader does not name "
                "is a setting its writer believes is live while no rule of this system reads it"
            )


def _duration(value: object, path: str) -> pd.Timedelta:
    """Return `value` as the positive duration it spells, refusing text `pandas.Timedelta` does not parse."""
    if not isinstance(value, str):
        raise ConfigurationError(
            f"key {path!r} is {value!r}: a duration is text `pandas.Timedelta` parses, such as '12h' or '48h', and a value "
            "of another kind states none"
        )
    try:
        duration = pd.Timedelta(value)
    except ValueError as error:
        raise ConfigurationError(
            f"key {path!r} is {value!r}: `pandas.Timedelta` does not parse it, so it states no duration"
        ) from error
    if pd.isna(duration) or duration <= pd.Timedelta(0):
        raise ConfigurationError(f"key {path!r} is {value!r}: a duration is positive, and zero or less names no window")
    return duration


def _number(value: object, path: str) -> float:
    """Return `value` as the finite number it is, refusing text, a boolean, a NaN and either infinity."""
    if isinstance(value, bool) or not isinstance(value, int | float):
        raise ConfigurationError(
            f"key {path!r} is {value!r}: a level is a number — millimetres per step for rain, feet for surge — and a value "
            "of another kind names no level"
        )
    if not _is_finite(value):
        raise ConfigurationError(
            f"key {path!r} is {value!r}: a level is a finite number, and a NaN or an infinity names no level, so no step is "
            "ever at or below it"
        )
    return float(value)


def _is_finite(level: float) -> bool:
    """Whether `level` is a finite number: a NaN equals nothing, and either infinity is beyond every step's value.

    Written from `pandas.isna` and two equality comparisons rather than `math.isfinite`, because this module's import
    surface is deliberately narrow and the two clauses state the same property without widening it.
    """
    return not pd.isna(level) and level not in (float("inf"), float("-inf"))


def _long_event(table: Mapping[str, object], variable: str) -> tuple[LongEventTreatment, pd.Timedelta | None]:
    """Return the treatment and the length `table` states, refusing a length under `none` and no length under `cut`."""
    prefix = f"{variable}.long_event"
    text = _value_at(table, "treatment", prefix=prefix)
    if not isinstance(text, str):
        raise ConfigurationError(
            f"key {prefix + '.treatment'!r} is {text!r}: it is one of the words {_words(LongEventTreatment)}, and a value of "
            "another kind states no treatment"
        )
    try:
        treatment = LongEventTreatment(text)
    except ValueError as error:
        raise ConfigurationError(
            f"key {prefix + '.treatment'!r} is {text!r}: it is one of the words {_words(LongEventTreatment)}, and another "
            "word states no treatment"
        ) from error
    if treatment is LongEventTreatment.CUT:
        return treatment, _duration(_value_at(table, "length", prefix=prefix), f"{prefix}.length")
    if "length" in table:
        raise ConfigurationError(
            f"key {prefix + '.length'!r} is {table['length']!r}: it is stated under {text!r}, which cuts no event, so the "
            "length the run would cut to is not the length this configuration states"
        )
    return treatment, None


def _missing_step(value: object, variable: str) -> MissingStepTreatment:
    """Return `value` as one of the closed missing-step treatments, naming the key's path when it is not."""
    path = f"{variable}.missing_step"
    if not isinstance(value, str):
        raise ConfigurationError(
            f"key {path!r} is {value!r}: it is one of the words {_words(MissingStepTreatment)}, and a value of another kind "
            "states no treatment"
        )
    try:
        return MissingStepTreatment(value)
    except ValueError as error:
        raise ConfigurationError(
            f"key {path!r} is {value!r}: it is one of the words {_words(MissingStepTreatment)}, and another word states no "
            "treatment"
        ) from error


def _words(treatment: type[enum.Enum]) -> str:
    """The members of `treatment`, as the quoted words a configuration may state."""
    return ", ".join(repr(member.value) for member in treatment)


def _path(prefix: str, key: str) -> str:
    """The dotted path of `key` under `prefix`, which is the key itself at the top level."""
    return f"{prefix}.{key}" if prefix else key
