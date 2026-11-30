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

from multidriver_swg import combined_event_identification
from multidriver_swg.combined_event_identification import (
    ConfigurationError,
    EventDefinitionConfiguration,
    LongEventTreatment,
    MissingStepTreatment,
    VariableDefinition,
    configuration,
    read_configuration,
)

NO_METHODS: dict[str, object] = {}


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
    return read_configuration(cast(Mapping[str, object], document), rain_methods=NO_METHODS, surge_methods=NO_METHODS)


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
        EventDefinitionConfiguration(rain=definitions.surge, surge=definitions.rain)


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
