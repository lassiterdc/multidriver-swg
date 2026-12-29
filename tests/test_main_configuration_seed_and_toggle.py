"""Check the two values the run configuration gained: the seed every draw derives from, and the pre-refactor toggle.

Each check here is written against the easier implementation it is red under. For the seed that
implementation is a field with a default — `seed: int = 0` — or one read as `int(value)`, which admits
a missing seed, a negative one and `seed = true` as a stream the operator never chose. For the toggle
it is two keys read where they are used, without checking a side against the two a pair has or a pair
identifier against the registry the toolkit fills at import, which runs the current side of a pair
whose author asked for the legacy one and reports that it switched it.

The loading checks go through a real file, because the property that matters to an operator is that a
refusal names the FILE as well as the field. The registry checks run the walk that fills the pairs, so
they assert the population is the call's act and not an import-time side effect of this module.
"""

from __future__ import annotations

import json
import os
import re
import subprocess
import sys
from collections.abc import Mapping
from pathlib import Path

import pytest

import multidriver_swg.run_configuration.main_configuration as main_configuration
from multidriver_swg import pairs
from multidriver_swg.run_configuration.main_configuration import (
    MAIN_CONFIGURATION_RULE,
    MainConfiguration,
    MainConfigurationError,
    require_registered_pairs,
)

# A sentinel for a check that removes a key from the conforming document. `None` cannot serve: it is
# a value a malformed document can legitimately carry, so the refusal for an absent key and the one
# for a null value would be the same input.
_ABSENT = object()

# One pair identifier the toolkit registers, for the checks that need a name the registry holds.
A_REGISTERED_PAIR = "observed-record-assembly.joint-calendar"

# The page that states the form's keys for an operator.
_PAGE = Path(__file__).resolve().parents[1] / "docs" / "main-configuration.md"


def _document(**overrides: object) -> dict[str, object]:
    """A conforming local configuration, with `overrides` applied and `_ABSENT` removing a key."""
    document: dict[str, object] = {
        "rule": MAIN_CONFIGURATION_RULE,
        "estate_root": "/estate",
        "bindings": "config/paths_this_machine.toml",
        "project": "somewhere.river",
        "mode": "local",
        "seed": 12345,
        "local": {"cores": 4},
        "marginal_distribution_fitting": {
            "fit_metric_set": "legacy-scales",
            "gof_pvalue_calibration": "legacy-screen",
            "pvalue_thresholds": [0.05, 0.1],
        },
        "event_occurrence_modelling": {
            "year_start": "01-01",
            "missing_day_limit": 10,
            "synthetic_years": 1000,
            "reserve": 0.5,
            "draw_limit": 1000000,
        },
    }
    for key, value in overrides.items():
        if value is _ABSENT:
            document.pop(key, None)
        else:
            document[key] = value
    return document


def _route_derived_sides() -> dict[str, str]:
    """The side each registered route pair takes from the conforming document's route values."""
    routes = _document()["marginal_distribution_fitting"]
    assert isinstance(routes, dict)
    registered = pairs.registered_pairs()
    return {
        pair: main_configuration.ROUTE_SIDES[routes[field]]
        for field, pair in main_configuration.ROUTE_PAIRS.items()
        if pair in registered
    }


def _toml_scalar(value: object) -> str:
    """Render one value as a TOML scalar, or an array of scalars for a list or tuple.

    Strings go through `json.dumps`, whose basic-string escapes coincide with a TOML basic string's for
    every value these checks write; a value outside that overlap would need a real writer, and carrying
    a dependency for a fixture is not worth it.
    """
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, int | float):
        return repr(value) if isinstance(value, float) else str(value)
    if isinstance(value, list | tuple):
        return "[" + ", ".join(_toml_scalar(item) for item in value) + "]"
    return json.dumps(value)


def _table_key(key: object) -> str:
    """`key` as a TOML key: bare when it is letters, digits, underscores and hyphens, quoted otherwise."""
    text = str(key)
    return text if re.fullmatch(r"[A-Za-z0-9_-]+", text) else json.dumps(text)


def _toml(document: Mapping[str, object]) -> str:
    """Render `document` as the TOML this form uses, scalars before tables and nested tables recursively."""
    lines: list[str] = []

    def render(table: Mapping[str, object], prefix: str) -> None:
        for key, value in table.items():
            if not isinstance(value, dict):
                lines.append(f"{_table_key(key)} = {_toml_scalar(value)}")
        for key, value in table.items():
            if isinstance(value, dict):
                lines.append("")
                lines.append(f"[{prefix}{_table_key(key)}]")
                render(value, f"{prefix}{_table_key(key)}.")

    render(document, "")
    return "\n".join(lines) + "\n"


def _written(tmp_path: Path, document: Mapping[str, object]) -> Path:
    """Write `document` to a file in `tmp_path` and return the path."""
    path = tmp_path / "run_configuration.toml"
    path.write_text(_toml(document), encoding="utf-8")
    return path


def _refused(tmp_path: Path, document: Mapping[str, object]) -> str:
    """Load `document` from a file, assert a refusal was raised, and return its message."""
    path = _written(tmp_path, document)
    with pytest.raises(MainConfigurationError) as caught:
        MainConfiguration.load(path)
    return str(caught.value)


@pytest.mark.parametrize(
    "seed",
    [
        pytest.param(_ABSENT, id="absent"),
        pytest.param(-1, id="negative"),
        pytest.param(True, id="boolean"),
        pytest.param(1.5, id="float"),
        pytest.param("12345", id="text"),
    ],
)
def test_the_seed_is_required_and_refused_unless_it_is_a_non_negative_integer(tmp_path: Path, seed: object) -> None:
    """Property: a document without `seed`, and one whose `seed` is negative, a boolean, a float or text, is refused naming the field and the file.

    Class: the absent field and four values of the wrong kind, against the same document with a seed
    as the admitted control.
    Why it is required: every draw a run makes is derived from this one value, so a default would let an
    unconfigured run draw from a stream its operator never chose and record a seed no file holds.
    What kills it: a defaulted field, `int(value)` or `float(value)` coercion, and an integer test that
    admits a boolean, which is an `int` subclass in this language and reads as a seed of one.
    Second correct implementation: the range and the type checked in the constructor while the absence
    is refused in the loader; the same five documents are refused and the control loads.
    """
    message = _refused(tmp_path, _document(seed=seed))

    assert "'seed'" in message
    assert str(tmp_path / "run_configuration.toml") in message

    admitted = MainConfiguration.load(_written(tmp_path, _document(seed=0)))
    assert admitted.seed == 0


def test_seed_zero_is_a_seed_in_its_own_right(tmp_path: Path) -> None:
    """Property: `seed = 0` loads and is carried as zero, which is a value no falsy default could be told apart from.

    Class: the conforming document with `seed = 0`, and a second one with a large value.
    Why it is required: zero is the one seed an operator can name without looking one up, so refusing it
    (as a positive-integer check would) refuses a choice the form states.
    What kills it: `value >= 1`, or a falsy check such as `if not seed` in the constructor.
    Second correct implementation: `isinstance(value, int) and value >= 0`; both documents load with the
    values written.
    """
    zero = MainConfiguration.load(_written(tmp_path, _document(seed=0)))
    large = MainConfiguration.load(_written(tmp_path, _document(seed=2**63 - 1)))

    assert zero.seed == 0
    assert large.seed == 2**63 - 1


def test_the_absent_toggle_runs_the_current_side_of_every_pair(tmp_path: Path) -> None:
    """Property: with neither toggle key written, the converted selection is the empty override over the current side.

    Class: the conforming document, which states no toggle key.
    Why it is required: the absent state is the one every existing run is in, so it must be the state a
    run that asks for no legacy code is in — not an error and not the legacy side.
    What kills it: a default of `True`, or a selector whose default side is the legacy one.
    Second correct implementation: converting the two keys in the loader rather than in `side_selection`;
    the same selection results.
    """
    configuration = MainConfiguration.load(_written(tmp_path, _document()))

    selection = configuration.side_selection()

    assert selection.default_side == pairs.CURRENT
    assert dict(selection.per_pair) == _route_derived_sides()


def test_the_run_wide_toggle_selects_the_legacy_side_of_every_pair(tmp_path: Path) -> None:
    """Property: `pre_refactor_method = true` makes the legacy side the selection's default, and leaves every pair to it.

    Class: the conforming document with the run-wide toggle set.
    Why it is required: a whole-run reproduction against the legacy code is the case the toggle exists
    for, and it is one value rather than one entry per pair.
    What kills it: reading the field only when a pair entry is also present, or dropping the field.
    Second correct implementation: a mapping from the boolean to the side name; the same default results.
    """
    configuration = MainConfiguration.load(_written(tmp_path, _document(pre_refactor_method=True)))

    selection = configuration.side_selection()

    assert selection.default_side == pairs.PRE_REFACTOR
    assert dict(selection.per_pair) == _route_derived_sides()


def test_a_pair_entry_overrides_the_run_wide_side(tmp_path: Path) -> None:
    """Property: a `[pre_refactor_pairs]` entry names the side that pair runs, whatever the run-wide value is.

    Class: the run-wide toggle set to the legacy side with one pair set to the current one, and the same
    pair with the run-wide value absent.
    Why it is required: a measurement of one pair against the current code while the rest of the run
    reproduces the legacy code is the reason the table exists at all; the entry must win.
    What kills it: building the selector from the run-wide value alone, or letting the default overwrite
    the entry.
    Second correct implementation: `{**per_pair}` merged after the default at lookup, which is what the
    selector already does; both documents give the entry's side.
    """
    wide = MainConfiguration.load(
        _written(tmp_path, _document(pre_refactor_method=True, pre_refactor_pairs={"p": "current"}))
    )
    narrow = MainConfiguration.load(_written(tmp_path, _document(pre_refactor_pairs={"p": pairs.PRE_REFACTOR})))

    assert wide.side_selection().default_side == pairs.PRE_REFACTOR
    assert dict(wide.side_selection().per_pair) == {**_route_derived_sides(), "p": pairs.CURRENT}
    assert narrow.side_selection().default_side == pairs.CURRENT
    assert dict(narrow.side_selection().per_pair) == {**_route_derived_sides(), "p": pairs.PRE_REFACTOR}


@pytest.mark.parametrize(
    "side",
    [
        pytest.param("legacy", id="not-a-side"),
        pytest.param("", id="empty"),
        pytest.param(1, id="not-text"),
    ],
)
def test_a_side_outside_the_two_is_refused_naming_the_pair_and_the_file(tmp_path: Path, side: object) -> None:
    """Property: a side that is neither `pre_refactor` nor `current` is refused at load, naming `pre_refactor_pairs.p` and the file.

    Class: a third side name, an empty value, and a non-text value, each under the entry for pair `p`.
    Why it is required: a pair has exactly two sides, so a third value selects no function, and the
    refusal must name the key the operator wrote rather than the table it sits in.
    What kills it: passing the value through to the selector, whose refusal names its own argument and
    not the field; or accepting any text.
    Second correct implementation: checking the value against the package's side tuple in the loader;
    the same three documents are refused.
    """
    message = _refused(tmp_path, _document(pre_refactor_pairs={"p": side}))

    assert "'pre_refactor_pairs.p'" in message
    assert str(tmp_path / "run_configuration.toml") in message


@pytest.mark.parametrize(
    ("value", "field_name"),
    [
        pytest.param("true", "pre_refactor_method", id="text-flag"),
        pytest.param(1, "pre_refactor_method", id="integer-flag"),
        pytest.param("not-a-table", "pre_refactor_pairs", id="table-as-scalar"),
    ],
)
def test_the_toggle_is_refused_when_a_key_is_of_the_wrong_kind(tmp_path: Path, value: object, field_name: str) -> None:
    """Property: a run-wide value that is not a boolean, and an override table that is not a table, are each refused naming the field.

    Class: the flag as text and as `1`, and the table as a scalar.
    Why it is required: `1` is a truthy integer that a boolean check written as `bool(value)` admits, and
    a scalar table would either raise an uncaught attribute error or be ignored while the operator
    believed their per-pair choices were read.
    What kills it: `bool(value)` instead of a type test, and `document.get(key, {})` without a type check.
    Second correct implementation: one helper that narrows each value's type; the same three documents
    are refused.
    """
    message = _refused(tmp_path, _document(**{field_name: value}))

    assert repr(field_name) in message


def test_the_pair_registry_is_empty_until_the_walk_fills_it(tmp_path: Path) -> None:
    """Property: a fresh interpreter that imports the configuration module alone holds no registered pair, and the walk then fills every pair the package declares.

    Class: a child interpreter importing nothing but the package's pair registry and this module, then
    the same process after `require_registered_pairs`.
    Why it is required: the registry is filled by importing a module that carries a pair decorator, and
    the configuration module imports none of them — so an override's registration can only be checked
    after something has walked the package. A registry filled as a side effect of importing the
    configuration would make the check vacuous.
    What kills it: importing the modules that register pairs at the top of the configuration module, or
    checking an override before the walk.
    Second correct implementation: a walk that imports each module by name in any order; the declared
    count of pairs and the same empty registry before it.
    """
    source_root = Path(main_configuration.__file__).resolve().parents[2]
    child = subprocess.run(
        [
            sys.executable,
            "-c",
            "from multidriver_swg import pairs; import multidriver_swg.run_configuration.main_configuration; "
            "print(len(pairs.registered_pairs()))",
        ],
        env={**os.environ, "PYTHONPATH": str(source_root)},
        capture_output=True,
        text=True,
        check=False,
    )

    assert child.returncode == 0, child.stderr
    assert child.stdout.strip() == "0"

    configuration = MainConfiguration.load(_written(tmp_path, _document()))
    require_registered_pairs(configuration.side_selection())

    assert len(pairs.registered_pairs()) == pairs.EXPECTED_PAIR_COUNT


def test_an_override_naming_a_registered_pair_is_accepted_and_one_naming_no_pair_is_refused(tmp_path: Path) -> None:
    """Property: `require_registered_pairs` admits an override of a pair the registry holds and refuses one that names no pair, at `pre_refactor_pairs.{pair}`.

    Class: the run-wide toggle plus one entry for a pair the package registers, and the same document
    with the identifier misspelt.
    Why it is required: an unknown identifier is almost always a misspelt one, and ignoring it would run
    the default side for the pair its author meant to switch while the run reported the switch.
    What kills it: checking only the side's spelling, which admits any pair identifier, or refusing every
    override once the registry is non-empty.
    Second correct implementation: comparing the overrides' keys with the registry's as sets; the same
    admitted key and the same refused message result.
    """
    admitted = MainConfiguration.load(
        _written(tmp_path, _document(pre_refactor_pairs={A_REGISTERED_PAIR: pairs.PRE_REFACTOR}))
    )
    require_registered_pairs(admitted.side_selection())

    assert dict(admitted.side_selection().per_pair) == {**_route_derived_sides(), A_REGISTERED_PAIR: pairs.PRE_REFACTOR}

    misspelt = f"{A_REGISTERED_PAIR}s"
    refused = MainConfiguration.load(_written(tmp_path, _document(pre_refactor_pairs={misspelt: pairs.PRE_REFACTOR})))
    with pytest.raises(MainConfigurationError) as caught:
        require_registered_pairs(refused.side_selection())

    assert f"'pre_refactor_pairs.{misspelt}'" in str(caught.value)


def test_the_overrides_a_configuration_holds_are_read_only(tmp_path: Path) -> None:
    """Property: the configuration's override table cannot be changed after it is built, whatever the caller passed.

    Class: a document with one override whose returned table is assigned to.
    Why it is required: the configuration states what the run will do, and a table that a later caller
    can edit leaves the run doing something no file states.
    What kills it: storing the mapping the loader built, which is still the caller's dict.
    Second correct implementation: a copy into an immutable mapping, which is what the selector also does
    for the same reason; the assignment is refused either way.
    """
    configuration = MainConfiguration.load(_written(tmp_path, _document(pre_refactor_pairs={"p": pairs.CURRENT})))

    with pytest.raises(TypeError):
        configuration.pre_refactor_pairs["p"] = pairs.PRE_REFACTOR  # type: ignore[index]


def test_the_page_names_every_key_the_toggle_and_the_seed_are_read_through() -> None:
    """Property: the configuration page names `seed`, `pre_refactor_method`, `pre_refactor_pairs` and `version_stacking`, and shows the seed in its skeleton.

    Class: the page's text, searched whole.
    Why it is required: the page IS the contract an operator writes against, and it documented no
    `[version_stacking]` table while the loader refused a key inside one — so a reader could not learn
    what the form accepts from the form's own page.
    What kills it: documenting the new keys only in the module, or dropping the table the loader already
    read.
    Second correct implementation: the names at any position in any prose, or in the field table; the
    check asserts containment, so it constrains neither order nor wording.
    """
    page = _PAGE.read_text(encoding="utf-8")

    for name in ("seed", "pre_refactor_method", "pre_refactor_pairs", "version_stacking"):
        assert name in page
    assert "seed = {" in page


def test_the_toggle_and_the_seed_load_beside_every_table_the_form_names(tmp_path: Path) -> None:
    """Property: one document carrying the seed, the run-wide toggle, an override, every table and each conditional field loads.

    Class: a document with `[judgement]`, `[local]`, `[slurm]`, `[version_stacking]` and
    `[pre_refactor_pairs]` present at once, its mode being the one that reads the most.
    Why it is required: the new keys sit in the same document as the existing ones, so a form that read
    them only when the document was otherwise minimal would refuse a real configuration.
    What kills it: reading the new keys before the closed key set is checked, or rejecting a table
    because the new keys are present.
    Second correct implementation: any order of the reader's checks that admits the same document; the
    values arrive as written.
    """
    document = _document(
        mode="1_job_many_srun_tasks",
        local=_ABSENT,
        slurm={
            "partition": "standard",
            "account": "allocation",
            "default": {"cpus": 1, "memory_mb": 1000, "time_minutes": 30},
            "allocation": {
                "cpus": 2,
                "memory_mb": 4000,
                "time_minutes": 30,
                "engine_cpus": 1,
                "engine_memory_mb": 1000,
            },
        },
        judgement={"automatic_selection": "nearest"},
        version_stacking={"rerun_rules": ["observed_record_assembly"], "allow_mixed_versions": True},
        pre_refactor_method=True,
        pre_refactor_pairs={"p": pairs.CURRENT},
    )

    configuration = MainConfiguration.load(_written(tmp_path, document))

    assert configuration.seed == 12345
    assert configuration.pre_refactor_method is True
    assert configuration.mode == "1_job_many_srun_tasks"
    assert configuration.version_stacking.allow_mixed_versions is True
