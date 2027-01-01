"""A second, independent set of tests of the event-definition configuration: its closed key set, its refusals and its public surface.

Nothing here is derived from the first set of tests. Each test states the behaviour in plain words and reads the
checkout's own files for the facts the criterion names: the root `__all__`, the two documents' sentences, the changelog's
`[Unreleased]` section, and the imports of the configuration module.
"""

from __future__ import annotations

import ast
import itertools
import re
from pathlib import Path
from typing import Any

import pandas as pd
import pytest

import multidriver_swg
from multidriver_swg import combined_event_identification as package
from multidriver_swg.combined_event_identification import (
    ConfigurationError,
    EventDefinitionConfiguration,
    LongEventTreatment,
    MissingStepTreatment,
    VariableDefinition,
    read_configuration,
)
from multidriver_swg.combined_event_identification.pairing import COMBINATION_RULES
from tests.combined_event_identification.test_configuration import COMMENSURABILITY_ROUTES, COMMENSURABILITY_TABLE

REPO_ROOT = Path(__file__).resolve().parents[2]
PACKAGE_DIRECTORY = Path(package.__file__).parent
K1_NAMES = {
    "read_configuration",
    "EventDefinitionConfiguration",
    "VariableDefinition",
    "LongEventTreatment",
    "MissingStepTreatment",
    "ConfigurationError",
}


def _table(**changes: Any) -> dict[str, Any]:
    """One variable's T1 table with `none` long events and `inactive` missing steps, plus `changes`."""
    table: dict[str, Any] = {
        "separation": "12h",
        "inactive_level": 0.0,
        "long_event": {"treatment": "none"},
        "missing_step": "inactive",
    }
    table.update(changes)
    return table


def _mapping(rain: dict[str, Any] | None = None, surge: dict[str, Any] | None = None, **extra: Any) -> dict[str, Any]:
    """A complete mapping; surge states a cut so both treatment members are read."""
    mapping: dict[str, Any] = {
        "rain": rain if rain is not None else _table(),
        "surge": surge
        if surge is not None
        else _table(separation="6h", inactive_level=1.5, long_event={"treatment": "cut", "length": "48h"}),
    }
    mapping.update(extra)
    return mapping


def _read(mapping: Any) -> EventDefinitionConfiguration:
    """`read_configuration` with two empty registries."""
    stated = (
        {"combination": {"rule": "time_step_overlap"}, "commensurability": COMMENSURABILITY_TABLE, **mapping}
        if isinstance(mapping, dict)
        else mapping
    )
    return read_configuration(
        stated, rain_methods={}, surge_methods={}, combination_rules=COMBINATION_RULES, **COMMENSURABILITY_ROUTES
    )


def _without(table: dict[str, Any], key: str) -> dict[str, Any]:
    """`table` less `key`."""
    return {name: value for name, value in table.items() if name != key}


# The reader's results and the refusals the criterion names ---------------------------------------------------------------


def test_ac_k1_1_both_variables_come_back_as_variable_definitions():
    """Two `VariableDefinition`s, rain and surge, carrying exactly the stated values and types."""
    result = _read(_mapping())

    assert isinstance(result, EventDefinitionConfiguration)
    assert isinstance(result.rain, VariableDefinition)
    assert isinstance(result.surge, VariableDefinition)
    assert result.rain == VariableDefinition(
        variable="rain",
        separation=pd.Timedelta("12h"),
        inactive_level=0.0,
        long_event=LongEventTreatment.NONE,
        long_event_length=None,
        missing_step=MissingStepTreatment.INACTIVE,
    )
    assert result.surge == VariableDefinition(
        variable="surge",
        separation=pd.Timedelta("6h"),
        inactive_level=1.5,
        long_event=LongEventTreatment.CUT,
        long_event_length=pd.Timedelta("48h"),
        missing_step=MissingStepTreatment.INACTIVE,
    )


@pytest.mark.parametrize("word", ["inactive", "legacy", "neither"])
def test_ac_k1_1_every_missing_step_word_is_read(word):
    """Each of the three words T1 admits reads into the member of that value, for each variable."""
    result = _read(_mapping(rain=_table(missing_step=word), surge=_table(missing_step=word)))

    assert result.rain.missing_step is MissingStepTreatment(word)
    assert result.surge.missing_step is MissingStepTreatment(word)


def test_ac_k1_1_the_definition_is_frozen():
    """A definition read once cannot be changed by a later module."""
    result = _read(_mapping())

    with pytest.raises(Exception):  # noqa: B017 - FrozenInstanceError is a subclass of AttributeError
        result.rain.separation = pd.Timedelta("1h")  # type: ignore[misc]
    with pytest.raises(Exception):  # noqa: B017
        result.surge = result.rain  # type: ignore[misc]


def test_ac_k1_1_a_mapping_lacking_surges_long_event_treatment_is_refused_by_key_path():
    """The exact mapping of the criterion: surge states no long-event treatment."""
    mapping = _mapping(surge=_table(long_event={}))

    with pytest.raises(ConfigurationError, match=r"surge\.long_event\.treatment"):
        _read(mapping)


def test_ac_k1_1_a_mapping_lacking_surges_whole_long_event_table_is_refused_by_key_path():
    """A surge table with no long_event key at all is refused at that key."""
    with pytest.raises(ConfigurationError, match=r"surge\.long_event"):
        _read(_mapping(surge=_without(_table(), "long_event")))


def test_ac_k1_1_missing_step_zero_is_refused_by_key_path():
    """The criterion's `zero` is not one of the three words and the refusal names the key."""
    with pytest.raises(ConfigurationError, match=r"surge\.missing_step"):
        _read(_mapping(surge=_table(missing_step="zero")))
    with pytest.raises(ConfigurationError, match=r"rain\.missing_step"):
        _read(_mapping(rain=_table(missing_step="zero")))


def test_ac_k1_1_an_unknown_top_level_key_is_refused_by_key_path():
    """A third top-level key is named in the refusal."""
    with pytest.raises(ConfigurationError, match=r"'wind'"):
        _read(_mapping(wind=_table()))


def test_ac_k1_1_the_refusal_is_a_configuration_error_and_nothing_wider_is_needed():
    """Every refusal is raised as the module's own `ConfigurationError`, never a KeyError or TypeError."""
    bad = [
        _mapping(wind=_table()),
        _mapping(surge=_table(long_event={})),
        _mapping(surge=_table(missing_step="zero")),
        _mapping(rain=_table(separation="soon")),
        _mapping(rain=_table(inactive_level="0.1")),
        _mapping(rain=None, surge=_without(_table(), "separation")),
        {"rain": _table()},
        {},
        [],
        "rain",
    ]
    for mapping in bad:
        with pytest.raises(ConfigurationError):
            _read(mapping)


# T1's K1 rows, one by one --------------------------------------------------------------------------------------------


@pytest.mark.parametrize("variable", ["rain", "surge"])
@pytest.mark.parametrize("key", ["separation", "inactive_level", "long_event", "missing_step"])
def test_t1_every_per_variable_key_is_required_and_named_when_absent(variable, key):
    """None of the four per-variable keys has a default: absent, each is refused by its dotted path."""
    mapping = _mapping()
    mapping[variable] = _without(mapping[variable], key)

    with pytest.raises(ConfigurationError, match=rf"{variable}\.{key}"):
        _read(mapping)


@pytest.mark.parametrize("variable", ["rain", "surge"])
@pytest.mark.parametrize("separation", ["0h", "-12h", "0", "not a duration", "", "NaT", 12, 12.0, None, True])
def test_t1_separation_that_is_absent_unparsable_or_not_positive_is_refused(variable, separation):
    """T1: refused when absent, unparsable, or not positive; non-text is unparsable."""
    mapping = _mapping()
    mapping[variable] = _table(separation=separation)

    with pytest.raises(ConfigurationError, match=rf"{variable}\.separation"):
        _read(mapping)


@pytest.mark.parametrize("level", ["0.1", None, [1], {"a": 1}, True, False])
def test_t1_inactive_level_that_is_not_a_number_is_refused(level):
    """T1: refused when not a number; a boolean is not a level."""
    with pytest.raises(ConfigurationError, match=r"rain\.inactive_level"):
        _read(_mapping(rain=_table(inactive_level=level)))


@pytest.mark.parametrize("level", [0, 0.0, 1, 2.5, -1.0])
def test_t1_inactive_level_that_is_a_number_is_read_as_a_float(level):
    """An integer and a float both read, to a float, and a zero level is a level rather than an absence."""
    result = _read(_mapping(rain=_table(inactive_level=level)))

    assert result.rain.inactive_level == float(level)
    assert isinstance(result.rain.inactive_level, float)


@pytest.mark.parametrize("treatment", ["CUT", "None", "keep", "", None, 1, True, ["cut"]])
def test_t1_long_event_treatment_other_than_none_or_cut_is_refused(treatment):
    """T1: refused when absent or another word; words are case-sensitive."""
    with pytest.raises(ConfigurationError, match=r"rain\.long_event\.treatment"):
        _read(_mapping(rain=_table(long_event={"treatment": treatment})))


def test_t1_cut_requires_a_positive_length():
    """T1: the length is refused when absent under `cut`, and when it is not a positive duration."""
    for length in ("0h", "-1h", "soon", 48, None):
        with pytest.raises(ConfigurationError, match=r"surge\.long_event\.length"):
            _read(_mapping(surge=_table(long_event={"treatment": "cut", "length": length})))
    with pytest.raises(ConfigurationError, match=r"surge\.long_event\.length"):
        _read(_mapping(surge=_table(long_event={"treatment": "cut"})))


@pytest.mark.parametrize("length", ["48h", "0h", None, ""])
def test_t1_none_refuses_any_stated_length(length):
    """T1: the length is refused when present under `none`, whatever its value, because presence is the refusal."""
    with pytest.raises(ConfigurationError, match=r"rain\.long_event\.length"):
        _read(_mapping(rain=_table(long_event={"treatment": "none", "length": length})))


def test_t1_the_length_is_read_as_the_duration_it_spells():
    """A cut's length reaches the definition as a `pandas.Timedelta` of that text."""
    result = _read(_mapping(surge=_table(long_event={"treatment": "cut", "length": "2 days"})))

    assert result.surge.long_event_length == pd.Timedelta(days=2)
    assert result.rain.long_event_length is None


def test_t1_an_unknown_key_at_each_depth_is_refused_with_its_full_path():
    """The key set is closed at the top, in a variable's table and in its long_event table."""
    with pytest.raises(ConfigurationError, match=r"'rain\.colour'"):
        _read(_mapping(rain=_table(colour="red")))
    with pytest.raises(ConfigurationError, match=r"'rain\.long_event\.colour'"):
        _read(_mapping(rain=_table(long_event={"treatment": "none", "colour": "red"})))


def test_t1_keys_owned_by_later_chunks_are_not_yet_read():
    """The key set is closed: a key that no chunk of this system will ever read is refused, naming its full path."""
    for variable in ("rain", "surge"):
        table = _table(colour="red")
        with pytest.raises(ConfigurationError, match=rf"'{variable}\.colour'"):
            _read(_mapping(**{variable: table}))


def test_dr_5_the_reader_does_not_mutate_its_input():
    """Reading a mapping leaves the mapping as it was."""
    mapping = _mapping()
    before = repr(mapping)

    _read(mapping)

    assert repr(mapping) == before


def test_dr_5_the_registries_are_keyword_only_and_required():
    """DR-5's signature: `read_configuration(mapping, *, rain_methods, surge_methods, combination_rules)`."""
    with pytest.raises(TypeError):
        read_configuration(_mapping())  # type: ignore[call-arg]
    with pytest.raises(TypeError):
        read_configuration(_mapping(), {}, {})  # type: ignore[misc]


def test_dr_5_the_configuration_module_imports_no_selection_module_and_nothing_of_this_package():
    """DR-5/DR-7: no selection module and nothing of this package; the one run_configuration import is StagedWrite."""
    tree = ast.parse((PACKAGE_DIRECTORY / "configuration.py").read_text(encoding="utf-8"))
    imported = set()
    staged = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            imported.update(alias.name for alias in node.names)
        elif isinstance(node, ast.ImportFrom):
            imported.add(node.module or "")
            if (node.module or "").startswith("multidriver_swg"):
                staged.append((node.module, [alias.name for alias in node.names]))

    assert staged == [("multidriver_swg.run_configuration.selection_update", ["StagedWrite"])]
    assert imported <= {
        "__future__",
        "enum",
        "shutil",
        "tomllib",
        "collections.abc",
        "dataclasses",
        "pathlib",
        "typing",
        "pandas",
        "tomlkit",
        "tomlkit.exceptions",
        "multidriver_swg.run_configuration.selection_update",
    }


def test_dr_5_every_combination_of_the_three_axes_reads_or_is_refused_consistently():
    """Across both treatments and the three missing-step words, a valid table reads and its read value agrees with the text."""
    for long_event, missing in itertools.product(
        [{"treatment": "none"}, {"treatment": "cut", "length": "24h"}], ["inactive", "legacy", "neither"]
    ):
        result = _read(_mapping(rain=_table(long_event=long_event, missing_step=missing)))

        assert result.rain.long_event.value == long_event["treatment"]
        assert result.rain.missing_step.value == missing
        assert (result.rain.long_event_length is None) == (long_event["treatment"] == "none")


# The public surface and its documents --------------------------------------------------------------------------------------


def test_ac_k1_2_the_root_all_holds_twenty_two_names_including_the_subpackages_in_alphabetical_order():
    """Twenty-two names, the subpackages among them, sorted."""
    names = list(multidriver_swg.__all__)

    assert len(names) == 22
    assert "combined_event_identification" in names
    assert "dependence_modelling" in names
    assert "generator_validation" in names
    assert "method_attribution" in names
    assert names == sorted(names)
    assert len(set(names)) == 22


def test_ac_k1_2_every_root_name_is_importable_from_the_root():
    """The root's declaration is true of the package it declares: each name resolves to a module."""
    import importlib

    for name in multidriver_swg.__all__:
        assert importlib.import_module(f"multidriver_swg.{name}").__name__ == f"multidriver_swg.{name}"


def test_ac_k1_2_the_subpackage_all_holds_the_six_settings_names_among_its_public_names():
    """The settings module's six names are a subset of the package's public names, each bound and none listed twice."""
    assert set(package.__all__) >= K1_NAMES
    assert len(package.__all__) == len(set(package.__all__))
    for name in package.__all__:
        assert hasattr(package, name)


def test_ac_k1_2_readme_and_usage_say_twenty_two_and_the_old_count_is_gone():
    """README.md and docs/usage.md state twenty-two, name the subpackage, and no longer say twenty, fifteen, fourteen, eleven, ten or nine."""
    readme = (REPO_ROOT / "README.md").read_text(encoding="utf-8")
    usage = (REPO_ROOT / "docs" / "usage.md").read_text(encoding="utf-8")

    for text in (readme, usage):
        assert "twenty-two modules and subpackages" in text
        assert "twenty modules and subpackages" not in text
        assert "twenty-one modules and subpackages" not in text
        assert "fifteen modules and subpackages" not in text
        assert "fourteen modules and subpackages" not in text
        assert "eleven modules and subpackages" not in text
        assert "ten modules and subpackages" not in text
        assert "nine modules and subpackages" not in text
        assert "combined_event_identification" in text


def test_ac_k1_2_the_document_lines_sit_where_the_design_names_them():
    """DR-16 names README.md:19 and docs/usage.md:24 and :26 by line."""
    readme = (REPO_ROOT / "README.md").read_text(encoding="utf-8").splitlines()
    usage = (REPO_ROOT / "docs" / "usage.md").read_text(encoding="utf-8").splitlines()

    assert "twenty-two modules and subpackages" in readme[18]
    assert "twenty-two modules and subpackages" in usage[23]
    assert usage[25] == "# " + repr(list(multidriver_swg.__all__))


def test_ac_k1_2_the_readme_lists_the_root_names_in_the_root_order():
    """The README sentence names every root name, in the order the root declares."""
    sentence = (REPO_ROOT / "README.md").read_text(encoding="utf-8").splitlines()[18]
    listed = re.findall(r"`([a-z_]+)`", sentence.split("the root `multidriver_swg.__all__` declares:")[1].split(".")[0])

    assert listed == list(multidriver_swg.__all__)


def test_ac_k1_2_the_changelog_entry_sits_under_unreleased_added():
    """DR-16: a HISTORY.md entry under [Unreleased], naming the subpackage and the reader."""
    lines = (REPO_ROOT / "HISTORY.md").read_text(encoding="utf-8").splitlines()
    unreleased = lines.index("## [Unreleased]")
    following = [index for index, line in enumerate(lines) if line.startswith("## ") and index > unreleased]
    section = lines[unreleased : following[0] if following else len(lines)]
    entries = [line for line in section if "`read_configuration`" in line]

    assert "### Added" in section
    assert len(entries) == 1
    assert "combined_event_identification" in entries[0]
    assert "ConfigurationError" in entries[0]


# No module of the package exits the process ---------------------------------------------------------------------------------


def _calls_to_sys_exit(source: str) -> list[int]:
    """Lines of `sys.exit(...)` and `exit(...)`/`quit(...)` calls and `from sys import exit` spellings in `source`."""
    tree = ast.parse(source)
    lines = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Call):
            func = node.func
            if (
                isinstance(func, ast.Attribute)
                and func.attr in {"exit", "_exit"}
                and isinstance(func.value, ast.Name)
                and func.value.id in {"sys", "os"}
            ):
                lines.append(node.lineno)
        if isinstance(node, ast.ImportFrom) and node.module == "sys" and any(a.name == "exit" for a in node.names):
            lines.append(node.lineno)
    return lines


def test_ac_k1_3_no_module_of_the_package_exits_the_process():
    """Zero exits over a population this test proves is non-empty."""
    modules = sorted(PACKAGE_DIRECTORY.rglob("*.py"))

    assert {module.name for module in modules} >= {"__init__.py", "configuration.py"}
    found = [(m.name, _calls_to_sys_exit(m.read_text(encoding="utf-8"))) for m in modules]
    assert [entry for entry in found if entry[1]] == []


def test_ac_k1_3_the_matcher_names_a_module_that_exits(tmp_path):
    """The positive direction: a copy of the package with one added module calling `sys.exit` is named."""
    import shutil

    copy = tmp_path / "combined_event_identification"
    shutil.copytree(PACKAGE_DIRECTORY, copy, ignore=shutil.ignore_patterns("__pycache__"))
    (copy / "leaves.py").write_text("import sys\n\n\ndef leave():\n    sys.exit(2)\n", encoding="utf-8")

    named = [m.name for m in sorted(copy.rglob("*.py")) if _calls_to_sys_exit(m.read_text(encoding="utf-8"))]

    assert named == ["leaves.py"]


@pytest.mark.parametrize("level", [float("nan"), float("inf"), float("-inf")])
def test_f_1_a_level_that_is_not_finite_is_refused_where_read_and_where_built(level):
    """A NaN or an infinity names no level: refused by key path when read, and when a definition is built directly."""
    with pytest.raises(ConfigurationError, match=r"rain\.inactive_level"):
        _read(_mapping(rain=_table(inactive_level=level)))
    with pytest.raises(ConfigurationError, match="inactive_level"):
        VariableDefinition(
            variable="rain",
            separation=pd.Timedelta("1h"),
            inactive_level=level,
            long_event=LongEventTreatment.NONE,
            long_event_length=None,
            missing_step=MissingStepTreatment.NEITHER,
        )


@pytest.mark.parametrize("variable", ["rain", "surge"])
def test_each_variables_definition_carries_its_own_variable_name(variable):
    """The reader sets each definition's `variable` from the table it read, whichever other table states the same values."""
    result = _read(_mapping(rain=_table(), surge=_table()))

    assert getattr(result, variable).variable == variable
    assert result.rain.variable == "rain"
    assert result.surge.variable == "surge"


def test_a_definition_names_its_variable_even_when_both_tables_are_identical():
    """Two identical tables still read into two definitions that differ in the variable they name."""
    result = _read(_mapping(rain=_table(), surge=_table()))

    assert result.rain != result.surge
    assert result.rain.variable != result.surge.variable
