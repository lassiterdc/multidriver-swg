"""Tests of the event-definition configuration: its closed key set, its per-variable parameters and every refusal it makes.

Each mapping below is invented in the form a run states one variable's event definition: `rain` and `surge` are tables, and
every key of each table except a cut's length is stated. A refusal test reads the message as well as the exception's type,
because the dotted key path the message carries is the whole of what an operator repairs the configuration from.
"""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any, cast

import pandas as pd
import pytest
from scipy import stats

from multidriver_swg import combined_event_identification
from multidriver_swg.combined_event_identification import (
    INTERVAL_ROUTES,
    RAIN_METHODS,
    SURGE_METHODS,
    UNMODELLED_COUNT_ROUTES,
    ConfigurationError,
    EventDefinitionConfiguration,
    LongEventTreatment,
    MissingStepTreatment,
    StatisticKey,
    VariableDefinition,
    configuration,
    modelled_statistics,
    read_configuration,
)
from multidriver_swg.combined_event_identification.pairing import COMBINATION_RULES
from multidriver_swg.run_configuration.selection_artifact import SelectionArtifact

NO_METHODS: dict[str, object] = {}

# The commensurability table and the registries and modelled statistics a complete read of the configuration takes, which the
# other test files of this package share. Every statistic the shipped methods declare over a whole number of half-hours is modelled.
COMMENSURABILITY_TABLE: dict[str, Any] = {
    "interval": "exact",
    "confidence_level": 0.95,
    "unmodelled_count": "re_resolve",
}
_EVERY_STATISTIC = frozenset(
    [
        StatisticKey("peak"),
        *(
            StatisticKey(name, f"{minutes}min")
            for name in ("trailing_mean", "window_depth", "window_mean")
            for minutes in range(30, 96 * 60 + 1, 30)
        ),
    ]
)
COMMENSURABILITY_ROUTES: dict[str, Any] = {
    "interval_routes": INTERVAL_ROUTES,
    "unmodelled_count_routes": UNMODELLED_COUNT_ROUTES,
    "modelled": {"rain": _EVERY_STATISTIC, "surge": _EVERY_STATISTIC},
}


def _variable(**changes: Any) -> dict[str, Any]:
    """One variable's table, with any key replaced or added by `changes`."""
    table: dict[str, Any] = {
        "separation": "12h",
        "inactive_level": 0.0,
        "long_event": {"treatment": "none"},
        "missing_step": "inactive",
    }
    table.update(changes)
    return table


def _surge_table() -> dict[str, Any]:
    """The second variable's table, which states a cut and the legacy treatment so both members are read at least once."""
    return _variable(
        separation="6h",
        inactive_level=1.5,
        long_event={"treatment": "cut", "length": "48h"},
        missing_step="legacy",
    )


def _configuration(**changes: Any) -> dict[str, Any]:
    """A complete configuration of both variables, with either table or a top-level key replaced by `changes`."""
    document: dict[str, Any] = {"rain": _variable(), "surge": _surge_table()}
    document.update(changes)
    return document


def _read(document: object) -> EventDefinitionConfiguration:
    """Read `document` with the two empty method registries, which is what a configuration stating no method table has."""
    stated = (
        {"combination": {"rule": "time_step_overlap"}, "commensurability": COMMENSURABILITY_TABLE, **document}
        if isinstance(document, Mapping)
        else document
    )
    return read_configuration(
        cast(Mapping[str, object], stated),
        rain_methods=NO_METHODS,
        surge_methods=NO_METHODS,
        combination_rules=COMBINATION_RULES,
        **COMMENSURABILITY_ROUTES,
    )


def _refusal(document: object) -> str:
    """The message of the refusal reading `document` makes, asserting that the refusal is a `ConfigurationError`."""
    with pytest.raises(ConfigurationError) as refusal:
        _read(document)
    return str(refusal.value)


def test_the_keys_of_both_variables_are_read_into_two_definitions():
    """The reader returns one definition per variable, each holding the values its own table states."""
    definitions = _read(_configuration())

    assert isinstance(definitions, EventDefinitionConfiguration)
    assert isinstance(definitions.rain, VariableDefinition)
    assert isinstance(definitions.surge, VariableDefinition)
    assert definitions.rain == VariableDefinition(
        variable="rain",
        separation=pd.Timedelta(hours=12),
        inactive_level=0.0,
        long_event=LongEventTreatment.NONE,
        long_event_length=None,
        missing_step=MissingStepTreatment.INACTIVE,
    )
    assert definitions.surge == VariableDefinition(
        variable="surge",
        separation=pd.Timedelta(hours=6),
        inactive_level=1.5,
        long_event=LongEventTreatment.CUT,
        long_event_length=pd.Timedelta(hours=48),
        missing_step=MissingStepTreatment.LEGACY,
    )


def test_each_definition_names_the_variable_of_the_table_it_was_read_from():
    """The reader takes each definition's variable from the table it reads, so a differing rule reads which one it serves."""
    definitions = _read(_configuration())

    assert definitions.rain.variable == "rain"
    assert definitions.surge.variable == "surge"


def test_the_two_variables_read_their_own_values():
    """One configuration states different separations and levels for the two variables, and each definition follows its own."""
    document = _configuration(rain=_variable(separation="12h", inactive_level=0.2, missing_step="neither"))
    definitions = _read(document)

    assert definitions.rain.separation == pd.Timedelta(hours=12)
    assert definitions.rain.inactive_level == pytest.approx(0.2)
    assert definitions.rain.missing_step is MissingStepTreatment.NEITHER
    assert definitions.surge.separation == pd.Timedelta(hours=6)
    assert definitions.surge.inactive_level == pytest.approx(1.5)


def test_a_variable_whose_table_is_absent_is_refused_by_its_name():
    """A configuration that states no table for a variable names no definition for it, so the reader refuses the absence."""
    document = _configuration()
    del document["surge"]
    message = _refusal(document)

    assert "'surge'" in message
    assert "absent" in message


def test_a_variable_table_that_is_not_a_table_is_refused_by_its_name():
    """A variable's value of another kind carries none of the keys the reader names."""
    assert "'rain'" in _refusal(_configuration(rain="12h"))


def test_a_long_event_treatment_left_unset_is_refused_by_its_key_path():
    """No treatment has a default, so a table omitting one is refused at the key that is missing."""
    document = _configuration()
    del document["surge"]["long_event"]["treatment"]
    message = _refusal(document)

    assert "surge.long_event.treatment" in message
    assert "absent" in message


def test_a_key_outside_the_closed_set_is_refused_by_its_key_path():
    """A top-level key no rule of this system reads is refused rather than ignored."""
    assert "'snow'" in _refusal(_configuration(snow={"separation": "12h"}))


def test_a_variable_key_outside_the_closed_set_is_refused_by_its_key_path():
    """A key inside a variable's table that the reader does not name is refused by its dotted path."""
    document = _configuration()
    document["rain"]["pause"] = "6h"

    assert "rain.pause" in _refusal(document)


def test_a_long_event_key_outside_the_closed_set_is_refused_by_its_key_path():
    """The long-event table has a closed set of two keys, and a third is refused by its dotted path."""
    document = _configuration()
    document["rain"]["long_event"] = {"treatment": "cut", "length": "48h", "window": "largest"}

    assert "rain.long_event.window" in _refusal(document)


def test_a_treatment_word_outside_the_closed_set_is_refused_by_its_key_path():
    """The two treatments are a closed vocabulary, and another word states no treatment."""
    document = _configuration()
    document["rain"]["long_event"] = {"treatment": "trim"}
    message = _refusal(document)

    assert "rain.long_event.treatment" in message
    assert "'trim'" in message


def test_a_length_stated_under_none_is_refused_by_its_key_path():
    """`none` cuts nothing, so a length beside it is a window the run would never keep."""
    document = _configuration()
    document["rain"]["long_event"] = {"treatment": "none", "length": "48h"}

    assert "rain.long_event.length" in _refusal(document)


def test_a_cut_with_no_length_is_refused_by_its_key_path():
    """`cut` keeps a window of a stated length, so a cut without one is refused at the missing key."""
    document = _configuration()
    document["rain"]["long_event"] = {"treatment": "cut"}

    assert "rain.long_event.length" in _refusal(document)


def test_a_cut_with_a_length_that_is_not_a_duration_is_refused_by_its_key_path():
    """A cut's length is a duration like every other, so text `pandas.Timedelta` does not parse is refused."""
    document = _configuration()
    document["surge"]["long_event"] = {"treatment": "cut", "length": "a while"}

    assert "surge.long_event.length" in _refusal(document)


@pytest.mark.parametrize("separation", ["soon", "", "0h", "-6h", 12, None])
def test_a_separation_that_is_not_a_positive_duration_is_refused_by_its_key_path(separation):
    """A separation is positive text `pandas.Timedelta` parses, and every other value is refused at its key."""
    document = _configuration()
    document["rain"]["separation"] = separation

    assert "rain.separation" in _refusal(document)


@pytest.mark.parametrize("level", ["wet", "0.0", None, True, [0.0], float("nan"), float("inf"), float("-inf")])
def test_an_inactive_level_that_is_not_a_finite_number_is_refused_by_its_key_path(level):
    """An inactive level is a finite number, so text (even text spelling one), a boolean and a list are each refused.

    A NaN and either infinity are refused with them: each is a float, and each leaves the rule "a step is inactive at or
    below the level" with no step it can decide, so a run built from one would carry a level that reads as configured.
    """
    document = _configuration()
    document["surge"]["inactive_level"] = level

    assert "surge.inactive_level" in _refusal(document)


def test_a_definition_cannot_hold_a_variable_the_configuration_names_no_table_for():
    """The variable is the closed set of the two tables, so a definition built directly refuses any other value."""
    for variable in ("snow", "Rain", "", None):
        with pytest.raises(ConfigurationError):
            VariableDefinition(
                variable=variable,
                separation=pd.Timedelta(hours=12),
                inactive_level=0.0,
                long_event=LongEventTreatment.NONE,
                long_event_length=None,
                missing_step=MissingStepTreatment.INACTIVE,
            )


def test_a_configuration_cannot_hold_a_definition_under_the_other_variables_key():
    """Each definition names its variable, so a configuration refuses one filed under the other variable's key."""
    definitions = _read(_configuration())

    with pytest.raises(ConfigurationError):
        EventDefinitionConfiguration(
            rain=definitions.surge,
            surge=definitions.rain,
            combination_rule="time_step_overlap",
            interval_route="exact",
            confidence_level=0.95,
            unmodelled_count_route="re_resolve",
        )


def test_a_definition_cannot_hold_a_non_finite_level():
    """The definition refuses a NaN or an infinity even when it is built directly, so no reader can hold one."""
    for level in (float("nan"), float("inf"), float("-inf")):
        with pytest.raises(ConfigurationError):
            VariableDefinition(
                variable="rain",
                separation=pd.Timedelta(hours=12),
                inactive_level=level,
                long_event=LongEventTreatment.NONE,
                long_event_length=None,
                missing_step=MissingStepTreatment.INACTIVE,
            )


def test_a_missing_step_word_outside_the_closed_set_is_refused_by_its_key_path():
    """The three missing-step treatments are a closed vocabulary, and `zero` is not one of them."""
    document = _configuration()
    document["surge"]["missing_step"] = "zero"
    message = _refusal(document)

    assert "surge.missing_step" in message
    assert "'zero'" in message


def test_a_configuration_that_is_not_a_mapping_is_refused():
    """A value of another kind is refused by the reader rather than failing on an attribute it does not have."""
    with pytest.raises(ConfigurationError):
        _read(["rain", "surge"])


def test_a_cut_definition_cannot_be_built_without_its_length():
    """The definition refuses a cut with no positive length even when it is built directly, so no reader can hold one."""
    with pytest.raises(ConfigurationError):
        VariableDefinition(
            variable="surge",
            separation=pd.Timedelta(hours=12),
            inactive_level=0.0,
            long_event=LongEventTreatment.CUT,
            long_event_length=None,
            missing_step=MissingStepTreatment.INACTIVE,
        )


def test_a_definition_cannot_hold_a_length_under_none():
    """The definition refuses a length under `none`, which is the same disagreement the reader refuses by its key path."""
    with pytest.raises(ConfigurationError):
        VariableDefinition(
            variable="rain",
            separation=pd.Timedelta(hours=12),
            inactive_level=0.0,
            long_event=LongEventTreatment.NONE,
            long_event_length=pd.Timedelta(hours=48),
            missing_step=MissingStepTreatment.INACTIVE,
        )


def test_the_package_publishes_every_name_the_module_publishes():
    """Each name the module declares is bound on the subpackage and listed in its `__all__`, with one object behind both."""
    assert configuration.__all__
    for name in configuration.__all__:
        assert name in combined_event_identification.__all__
        assert getattr(combined_event_identification, name) is getattr(configuration, name)


def _combination(table: Any) -> dict[str, Any]:
    """A complete configuration whose `combination` table is `table`."""
    return _configuration(combination=table)


def test_a_configuration_with_no_combination_table_is_refused_naming_the_key():
    """The combination rule is a route with selection required: a configuration stating no table gets no default rule."""
    with pytest.raises(ConfigurationError) as refusal:
        read_configuration(
            _configuration(),
            rain_methods=NO_METHODS,
            surge_methods=NO_METHODS,
            combination_rules=COMBINATION_RULES,
            **COMMENSURABILITY_ROUTES,
        )
    assert "'combination'" in str(refusal.value)


def test_a_combination_table_with_no_rule_is_refused_naming_the_key():
    """A `combination` table that names no `rule` is refused by the dotted path of the missing key."""
    assert "'combination.rule'" in _refusal(_combination({}))


def test_a_configuration_naming_an_unregistered_rule_is_refused_naming_the_rules_the_registry_holds():
    """A rule the registry does not hold is refused, and the refusal names the rules that are registered."""
    message = _refusal(_combination({"rule": "surge_first"}))
    assert "'surge_first'" in message
    assert all(f"'{name}'" in message for name in COMBINATION_RULES)


def test_a_combination_table_holding_another_key_is_refused():
    """The `combination` table is closed over its one key, so a second key is refused rather than left unread."""
    assert "combination.window" in _refusal(_combination({"rule": "time_step_overlap", "window": "1h"}))


@pytest.mark.parametrize("rule", sorted(COMBINATION_RULES))
def test_each_registered_rule_is_read_into_the_configuration(rule):
    """A rule the registry holds is read, and the configuration states the name the run gave."""
    assert _read(_combination({"rule": rule})).combination_rule == rule


def _commensurability(**changes: Any) -> dict[str, Any]:
    """A complete configuration whose `commensurability` table is the shared one with `changes` applied."""
    return _configuration(commensurability={**COMMENSURABILITY_TABLE, **changes})


def _read_without(document: dict[str, Any], key: str) -> EventDefinitionConfiguration:
    """Read `document` with `key` removed, nothing standing in for it."""
    stated = {"combination": {"rule": "time_step_overlap"}, "commensurability": COMMENSURABILITY_TABLE, **document}
    del stated[key]
    return read_configuration(
        stated,
        rain_methods=NO_METHODS,
        surge_methods=NO_METHODS,
        combination_rules=COMBINATION_RULES,
        **COMMENSURABILITY_ROUTES,
    )


def test_commensurability_is_read_into_the_configuration():
    """The table's two routes and its confidence level are the fields the configuration holds."""
    read = _read(_commensurability(interval="wilsoncc", confidence_level=0.9, unmodelled_count="any_unmodelled"))
    assert (read.interval_route, read.confidence_level, read.unmodelled_count_route) == (
        "wilsoncc",
        0.9,
        "any_unmodelled",
    )


def test_commensurability_table_absent_is_refused_naming_the_key_and_no_default_is_applied():
    """A configuration with no `commensurability` table is refused: neither route nor the level has a default."""
    with pytest.raises(ConfigurationError, match="'commensurability'"):
        _read_without(_configuration(), "commensurability")


@pytest.mark.parametrize("key", ["interval", "confidence_level", "unmodelled_count"])
def test_commensurability_key_left_unset_is_refused_naming_its_path(key):
    """Each of the three keys is a decision the run makes, so each absent key is refused by its dotted path."""
    table = {name: value for name, value in COMMENSURABILITY_TABLE.items() if name != key}
    assert f"'commensurability.{key}'" in _refusal(_configuration(commensurability=table))


@pytest.mark.parametrize(
    ("key", "value"),
    [("interval", "bootstrap"), ("unmodelled_count", "guess"), ("interval", 3), ("unmodelled_count", None)],
)
def test_commensurability_route_the_registry_does_not_hold_is_refused_naming_the_registry_contents(key, value):
    """A route name outside its registry, or no name at all, is refused, and the refusal lists the routes the registry holds."""
    message = _refusal(_commensurability(**{key: value}))
    assert f"'commensurability.{key}'" in message
    registry = INTERVAL_ROUTES if key == "interval" else UNMODELLED_COUNT_ROUTES
    if isinstance(value, str):
        assert all(f"'{name}'" in message for name in registry)


@pytest.mark.parametrize("level", [0, 1, 0.0, 1.0, -0.5, 1.5, "0.95", True, float("nan")])
def test_commensurability_confidence_level_outside_the_open_unit_interval_is_refused(level):
    """A confidence level is a number strictly between 0 and 1, and the refusal names the key."""
    assert "'commensurability.confidence_level'" in _refusal(_commensurability(confidence_level=level))


def test_commensurability_table_holding_another_key_is_refused():
    """The `commensurability` table is closed over its three keys."""
    assert "commensurability.method" in _refusal(_commensurability(method="exact"))


def test_commensurability_wilson_is_scipys_wilson_interval():
    """Naming `wilson` selects the Wilson interval, which differs from the exact interval the default route would state."""
    wilson = INTERVAL_ROUTES.method(_read(_commensurability(interval="wilson")).interval_route).function(3, 10, 0.9)
    expected = stats.binomtest(3, 10).proportion_ci(confidence_level=0.9, method="wilson")
    assert wilson == pytest.approx((expected.low, expected.high))
    assert wilson != pytest.approx(INTERVAL_ROUTES.method("exact").function(3, 10, 0.9))


def _surge_with_trailing_mean_one_hour() -> dict[str, Any]:
    """A surge table naming the multi-duration method over a one-hour and a six-hour duration."""
    return {
        "separation": "12h",
        "inactive_level": 0.0,
        "long_event": {"treatment": "none"},
        "missing_step": "inactive",
        "method": "multi_duration_return_period",
        "methods": {
            "multi_duration_return_period": {
                "durations": ["1h", "6h"],
                "return_period": 2.0,
                "threshold_sources": {"trailing_mean@1h": "fitted", "trailing_mean@6h": "fitted"},
                "candidate_floor": 0.5,
            }
        },
    }


def _read_with_modelled(modelled: Any) -> EventDefinitionConfiguration:
    """The surge multi-duration configuration read against the real registries with `modelled` as the fits' statistics."""
    document = {
        "combination": {"rule": "time_step_overlap"},
        "commensurability": COMMENSURABILITY_TABLE,
        **_configuration(surge=_surge_with_trailing_mean_one_hour()),
    }
    routes = {**COMMENSURABILITY_ROUTES, "modelled": modelled}
    return read_configuration(
        document, rain_methods=RAIN_METHODS, surge_methods=SURGE_METHODS, combination_rules=COMBINATION_RULES, **routes
    )


def test_modelled_statistic_a_surge_method_declares_that_only_rain_models_is_refused_naming_the_variable_and_key():
    """Rain modelling `trailing_mean@1h` does not admit a surge criterion reading it: the key carries no variable."""
    one_hour = StatisticKey("trailing_mean", "1h")
    modelled = {"rain": _EVERY_STATISTIC, "surge": _EVERY_STATISTIC - {one_hour}}

    with pytest.raises(ConfigurationError) as refusal:
        _read_with_modelled(modelled)

    message = str(refusal.value)
    assert "surge" in message
    assert "'trailing_mean@1h'" in message
    assert "trailing_mean@6h" in message


def test_modelled_the_same_configuration_is_read_when_the_surge_fit_models_the_statistic():
    """With `trailing_mean@1h` modelled for surge too, the configuration is read, and no fit was supplied to read it."""
    read = _read_with_modelled({"rain": _EVERY_STATISTIC, "surge": _EVERY_STATISTIC})
    assert read.surge_method == "multi_duration_return_period"


def test_modelled_is_required_and_holds_exactly_the_two_variables():
    """The `modelled` argument has no default, and a mapping that lacks a variable or adds another is refused."""
    with pytest.raises(TypeError):
        read_configuration(  # type: ignore[call-arg]
            {}, rain_methods=NO_METHODS, surge_methods=NO_METHODS, combination_rules=COMBINATION_RULES
        )
    for modelled in ({"rain": frozenset()}, {"rain": frozenset(), "surge": frozenset(), "tide": frozenset()}, []):
        with pytest.raises(ConfigurationError, match="modelled"):
            _read_with_modelled(modelled)


def test_modelled_statistics_from_a_selection_document_decide_the_refusal():
    """The modelled mapping built from a selection document's frequency table is what `read_configuration` refuses against."""
    document = {
        "rule": "modelled-selection:4",
        "frequency": {
            "rain_peak": {"step": {"family": "gev"}},
            "surge_trailing_mean": {"6h": {"family": "gev"}},
            "surge_peak": {"step": {"family": "gev"}},
        },
        "stamp": {
            "inputs": {"mrms": "mrms-2020"},
            "seeds": {},
            "identities": {
                "swg": {
                    "system": "swg",
                    "implementation": "frequency",
                    "code_version": "0.2.0.dev0",
                    "package_versions": {"numpy": "2.4.6"},
                }
            },
        },
    }
    modelled = modelled_statistics(SelectionArtifact(document).frequency)

    with pytest.raises(ConfigurationError, match="trailing_mean@1h"):
        _read_with_modelled(modelled)
    document["frequency"]["surge_trailing_mean"]["1h"] = {"family": "gev"}
    assert _read_with_modelled(modelled_statistics(SelectionArtifact(document).frequency)).surge_method
