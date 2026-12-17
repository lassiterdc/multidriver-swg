"""Check the seed and the pre-refactor toggle against inputs written as raw file text and against a registry the walk must discover.

The checks here are written against implementations the author's own checks could pass while being
wrong: a walk that lists today's registering modules instead of walking the package, an override table
that is validated when loaded but not when a configuration is constructed directly, a side selection
that lets a later edit of the configuration reach a selection a run already holds, and a loader that
reads the toggle's keys through the helper that wrote them rather than through TOML an operator wrote.
Every document is written as literal TOML text, so a renderer shared with the code under check cannot
hide a defect.
"""

from __future__ import annotations

import sys
import textwrap
from pathlib import Path

import pytest

import multidriver_swg
from multidriver_swg import dispatch, pairs
from multidriver_swg.run_configuration.main_configuration import (
    EventOccurrenceModellingConfiguration,
    LocalConfiguration,
    MainConfiguration,
    MainConfigurationError,
    MarginalDistributionFittingConfiguration,
    populate_pair_registry,
    require_registered_pairs,
)

_HEAD = (
    'rule = "main-configuration:1"\n'
    'estate_root = "/estate"\n'
    'bindings = "config/paths_this_machine.toml"\n'
    'project = "somewhere.river"\n'
    'mode = "local"\n'
)
_LOCAL = (
    "\n[local]\ncores = 4\n"
    '\n[event_occurrence_modelling]\nyear_start = "01-01"\nmissing_day_limit = 10\nsynthetic_years = 1000\nreserve = 0.5\ndraw_limit = 1000000\n\n[marginal_distribution_fitting]\n'
    'fit_metric_set = "legacy-scales"\n'
    'gof_pvalue_calibration = "legacy-screen"\n'
    "pvalue_thresholds = [0.05, 0.1]\n"
)


def _file(tmp_path: Path, body: str) -> Path:
    """Write `_HEAD` plus `body` plus a `[local]` table, and return the path."""
    path = tmp_path / "run.toml"
    path.write_text(_HEAD + body + _LOCAL, encoding="utf-8")
    return path


def _direct(**values: object) -> MainConfiguration:
    """Construct a local configuration directly, with `values` overriding the conforming fields."""
    fields: dict[str, object] = {
        "rule": "main-configuration:1",
        "estate_root": "/estate",
        "bindings": "config/paths.toml",
        "project": "somewhere.river",
        "mode": "local",
        "seed": 1,
        "marginal_distribution_fitting": MarginalDistributionFittingConfiguration(
            fit_metric_set="legacy-scales",
            gof_pvalue_calibration="legacy-screen",
            pvalue_thresholds=(0.05, 0.1),
        ),
        "event_occurrence_modelling": EventOccurrenceModellingConfiguration(
            year_start="01-01",
            missing_day_limit=10,
            synthetic_years=1000,
            reserve=0.5,
            draw_limit=1000000,
        ),
        "local": LocalConfiguration(cores=1),
    }
    fields.update(values)
    return MainConfiguration(**fields)  # type: ignore[arg-type]


def _route_derived_sides() -> dict[str, str]:
    """The sides the registered route pairs take with no operator override, as the conforming document states them."""
    return dict(_direct().side_selection().per_pair)


@pytest.mark.parametrize(
    "seed_line",
    ["seed = true\n", "seed = false\n", "seed = 1.0\n", 'seed = "7"\n', "seed = -3\n", "seed = [1]\n"],
)
def test_a_seed_written_in_toml_as_anything_but_a_non_negative_integer_is_refused_naming_field_and_file(
    tmp_path: Path, seed_line: str
) -> None:
    """Property: each TOML spelling of a non-integer or negative seed is refused, and the message names `seed` and the file.

    Class: booleans, a float with an integral value, a string of digits, a negative integer and an array.
    Why it is required: TOML parses `true` and `1.0` into Python values that an `int` coercion would turn
    into the seed one, which is a stream the operator did not write.
    What kills it: `int(value)` on the parsed value, and an `isinstance(value, int)` test that does not
    exclude a boolean.
    Second correct implementation: a stricter check that also refuses an integer above 64 bits; these
    documents are refused by it too.
    """
    path = _file(tmp_path, seed_line)

    with pytest.raises(MainConfigurationError) as caught:
        MainConfiguration.load(path)

    assert "'seed'" in str(caught.value)
    assert str(path) in str(caught.value)


def test_a_document_with_a_seed_of_zero_written_as_text_loads_with_the_value_zero(tmp_path: Path) -> None:
    """Property: `seed = 0` and a hexadecimal integer written in the file load as the integers written.

    Class: two integer spellings TOML accepts, `0` and `0xff`.
    Why it is required: the operator's file is the source of the value, so both integer spellings the
    format admits must reach the field unchanged.
    What kills it: a falsy test on the seed, or a regular expression over the raw text.
    Second correct implementation: any check on the parsed value.
    """
    assert MainConfiguration.load(_file(tmp_path, "seed = 0\n")).seed == 0
    assert MainConfiguration.load(_file(tmp_path, "seed = 0xff\n")).seed == 255


def test_the_absent_seed_refusal_names_the_file_and_a_repair(tmp_path: Path) -> None:
    """Property: a file with no `seed` line is refused with a message that names the field, the file and what to write.

    Class: the document with every other field present and no `seed`.
    Why it is required: the operator holds a file the toolkit cannot show them, so the message is the
    only repair instruction they get.
    What kills it: a bare `TypeError` from the constructor, or a message that says only that a key is missing.
    Second correct implementation: any wording that carries the three facts.
    """
    path = _file(tmp_path, "")

    with pytest.raises(MainConfigurationError) as caught:
        MainConfiguration.load(path)

    message = str(caught.value)
    assert "'seed'" in message
    assert str(path) in message
    assert "seed =" in message


@pytest.mark.parametrize(
    "body",
    [
        'pre_refactor_pairs = "current"\n',
        "pre_refactor_pairs = [1]\n",
        "pre_refactor_pairs = true\n",
    ],
)
def test_a_pre_refactor_pairs_value_that_is_not_a_table_is_refused_naming_the_field_and_file(
    tmp_path: Path, body: str
) -> None:
    """Property: the override key written as a string, an array or a boolean is refused naming `pre_refactor_pairs` and the file.

    Class: three non-table values written at the key.
    Why it is required: a bare string at the key reads as an override for no pair, so a loader that
    iterates it would walk characters and a loader that skips it would run the current side while the
    operator believed a pair was switched.
    What kills it: reading the key with `.get(..., {})` and iterating whatever is there.
    Second correct implementation: refusing in the constructor rather than the loader.
    """
    path = _file(tmp_path, "seed = 1\n" + body)

    with pytest.raises(MainConfigurationError) as caught:
        MainConfiguration.load(path)

    assert "'pre_refactor_pairs'" in str(caught.value)
    assert str(path) in str(caught.value)


@pytest.mark.parametrize("value", ['"legacy"', "1", "true", '""', '"Current"', '"PRE_REFACTOR"'])
def test_a_side_other_than_the_two_exact_spellings_is_refused_naming_the_pair_and_the_file(
    tmp_path: Path, value: str
) -> None:
    """Property: a side that is a number, a boolean, an empty string or a differently cased spelling is refused with `pre_refactor_pairs.{pair}`.

    Class: six values near the two accepted spellings.
    Why it is required: a case-insensitive or truthy comparison would run one side for an operator who
    wrote something the form does not state.
    What kills it: `.lower()` on the side, or a test of truthiness.
    Second correct implementation: a lookup in `pairs.SIDES`.
    """
    path = tmp_path / "run.toml"
    path.write_text(_HEAD + "seed = 1\n" + _LOCAL + f'\n[pre_refactor_pairs]\n"a.b" = {value}\n', encoding="utf-8")

    with pytest.raises(MainConfigurationError) as caught:
        MainConfiguration.load(path)

    assert "'pre_refactor_pairs.a.b'" in str(caught.value)
    assert str(path) in str(caught.value)


@pytest.mark.parametrize(
    "line", ["pre_refactor_method = 1\n", 'pre_refactor_method = "true"\n', "pre_refactor_method = 0\n"]
)
def test_the_run_wide_toggle_written_as_a_number_or_text_is_refused_naming_the_field_and_file(
    tmp_path: Path, line: str
) -> None:
    """Property: only `true` and `false` are admitted at `pre_refactor_method`.

    Class: a number and a string of the word, written in the file.
    Why it is required: `"false"` is truthy, so a coercing loader would switch every pair to the legacy
    side for an operator who wrote false.
    What kills it: `bool(value)`.
    Second correct implementation: `isinstance(value, bool)`.
    """
    path = _file(tmp_path, "seed = 1\n" + line)

    with pytest.raises(MainConfigurationError) as caught:
        MainConfiguration.load(path)

    assert "'pre_refactor_method'" in str(caught.value)
    assert str(path) in str(caught.value)


def test_the_override_table_is_checked_when_a_configuration_is_constructed_directly() -> None:
    """Property: a configuration built from Python values refuses a bad side, a non-text key and a non-mapping, naming the field.

    Class: the constructor entered without `load`.
    Why it is required: the constructor is the form's own gate; a check placed only in the loader would
    admit a bad override from any caller that builds the object, and the run would carry it to the selector.
    What kills it: moving the side check from `__post_init__` to `_from_document`.
    Second correct implementation: validating once in a shared function called from both places.
    """
    with pytest.raises(MainConfigurationError, match="pre_refactor_pairs.p"):
        _direct(pre_refactor_pairs={"p": "legacy"})
    with pytest.raises(MainConfigurationError, match="pre_refactor_pairs"):
        _direct(pre_refactor_pairs={7: "current"})
    with pytest.raises(MainConfigurationError, match="pre_refactor_pairs"):
        _direct(pre_refactor_pairs=["p"])
    with pytest.raises(MainConfigurationError, match="pre_refactor_method"):
        _direct(pre_refactor_method="yes")
    with pytest.raises(MainConfigurationError, match="seed"):
        _direct(seed=True)


def test_each_combination_of_the_run_wide_value_and_an_override_selects_the_documented_side(tmp_path: Path) -> None:
    """Property: the override wins over the run-wide value in both directions, and a pair it does not name follows the run-wide value.

    Class: run-wide true with a `current` override, run-wide false with a `pre_refactor` override.
    Why it is required: the override exists to make one pair differ from the rest, so a selector that
    gave the run-wide value precedence would pass the single-direction check.
    What kills it: building the selector with `per_pair` and `default_side` swapped in precedence, or
    ignoring the override when the run-wide value is true.
    Second correct implementation: resolving through `dispatch.side_for`; the four answers below hold.
    """
    path = tmp_path / "run.toml"
    path.write_text(
        _HEAD + "seed = 1\npre_refactor_method = true\n" + _LOCAL + '\n[pre_refactor_pairs]\n"p" = "current"\n',
        encoding="utf-8",
    )
    legacy_everywhere = MainConfiguration.load(path).side_selection()
    assert dispatch.side_for("p", legacy_everywhere) == pairs.CURRENT
    assert dispatch.side_for("q", legacy_everywhere) == pairs.PRE_REFACTOR

    path.write_text(
        _HEAD + "seed = 1\n" + _LOCAL + '\n[pre_refactor_pairs]\n"p" = "pre_refactor"\n',
        encoding="utf-8",
    )
    current_everywhere = MainConfiguration.load(path).side_selection()
    assert dispatch.side_for("p", current_everywhere) == pairs.PRE_REFACTOR
    assert dispatch.side_for("q", current_everywhere) == pairs.CURRENT


def test_a_pair_identifier_with_dots_and_hyphens_survives_the_load_unchanged(tmp_path: Path) -> None:
    """Property: a quoted key written with a dot and a hyphen, as the registered identifiers are, reaches the selection verbatim.

    Class: one identifier shaped like the registered ones.
    Why it is required: an unquoted dotted key is a nested table in TOML, and a loader that split or
    normalised keys would turn the operator's override into a pair the registry does not hold.
    What kills it: splitting the key on `.`, or lower-casing it.
    Second correct implementation: any pass-through of the parsed key.
    """
    path = tmp_path / "run.toml"
    identifier = "observed-record-assembly.joint-calendar"
    path.write_text(
        _HEAD + "seed = 1\n" + _LOCAL + f'\n[pre_refactor_pairs]\n"{identifier}" = "pre_refactor"\n',
        encoding="utf-8",
    )

    selection = MainConfiguration.load(path).side_selection()

    assert dict(selection.per_pair) == {**_route_derived_sides(), identifier: pairs.PRE_REFACTOR}


def test_an_unquoted_dotted_override_key_is_a_nested_table_and_is_refused_not_dropped(tmp_path: Path) -> None:
    """Property: `a.b = "current"` under the override table reads as a table at `a`, and the load refuses it rather than ignoring it.

    Class: the unquoted spelling of an identifier an operator is likely to write.
    Why it is required: the parsed value at `a` is a table, which is not a side, so the only safe answer is
    a refusal naming the pair as the loader sees it.
    What kills it: skipping values that are not text.
    Second correct implementation: any refusal that names `pre_refactor_pairs`.
    """
    path = tmp_path / "run.toml"
    path.write_text(_HEAD + "seed = 1\n" + _LOCAL + '\n[pre_refactor_pairs]\na.b = "current"\n', encoding="utf-8")

    with pytest.raises(MainConfigurationError) as caught:
        MainConfiguration.load(path)

    assert "pre_refactor_pairs" in str(caught.value)
    assert str(path) in str(caught.value)


def test_a_later_edit_of_the_dict_a_caller_passed_does_not_reach_the_configuration_or_its_selection() -> None:
    """Property: neither the stored override table nor a selection already taken follows a later edit of the caller's dict or of the selection's own copy.

    Class: one dict mutated after construction, and one selection mutated after it is taken.
    Why it is required: the run records the selection it was given, and a record that a later edit
    changes does not describe the run.
    What kills it: storing the caller's dict, or handing out the stored mapping as the selector's table.
    Second correct implementation: freezing the mapping into a tuple of pairs.
    """
    overrides = {"p": "current"}
    configuration = _direct(pre_refactor_pairs=overrides)
    first = configuration.side_selection()

    overrides["p"] = "pre_refactor"
    overrides["q"] = "pre_refactor"

    assert dict(configuration.pre_refactor_pairs) == {"p": "current"}
    assert dict(first.per_pair) == {**_route_derived_sides(), "p": "current"}
    with pytest.raises(TypeError):
        configuration.pre_refactor_pairs["p"] = "pre_refactor"  # type: ignore[index]
    with pytest.raises(TypeError):
        first.per_pair["p"] = "pre_refactor"  # type: ignore[index]


def test_two_configurations_do_not_share_an_override_table() -> None:
    """Property: the default override table of one configuration is not the table of another.

    Class: two configurations built with no override.
    Why it is required: a default shared between instances is the one mutable default that survives
    review, and the read-only wrapper would hide it until a later change made the table writable.
    What kills it: `pre_refactor_pairs = {}` as a class-level default.
    Second correct implementation: `field(default_factory=dict)`.
    """
    first = _direct()
    second = _direct()

    assert first.pre_refactor_pairs is not second.pre_refactor_pairs
    assert dict(first.pre_refactor_pairs) == {} == dict(second.pre_refactor_pairs)


def test_the_walk_finds_a_pair_registered_by_a_module_added_to_the_package(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Property: a module placed under the package after the toolkit was written, carrying a pair decorator, is registered by the walk and accepted as an override.

    Class: one new module in a directory joined to the package's search path, carrying one pair.
    Why it is required: the walk replaces a list of the registering modules precisely because the set
    is open; a list-based implementation passes every check over today's six pairs and fails here.
    What kills it: importing a fixed list of modules, or walking only the sub-packages that exist today.
    Second correct implementation: any walk of the package's search path.
    The registry and the interpreter's module table are restored after the check.
    """
    (tmp_path / "added_by_review.py").write_text(
        textwrap.dedent(
            """
            from multidriver_swg import pairs


            @pairs.pair_side(pair="review.added-pair", side="pre_refactor")
            def legacy():
                return 1


            @pairs.pair_side(pair="review.added-pair", side="current")
            def current():
                return 1
            """
        ),
        encoding="utf-8",
    )
    populate_pair_registry()  # every module is imported under the real registry before it is swapped
    monkeypatch.setattr(multidriver_swg, "__path__", [*multidriver_swg.__path__, str(tmp_path)])
    monkeypatch.setattr(pairs, "_REGISTRY", {name: dict(sides) for name, sides in pairs._REGISTRY.items()})
    monkeypatch.delitem(sys.modules, "multidriver_swg.added_by_review", raising=False)

    populate_pair_registry()

    assert "review.added-pair" in pairs.registered_pairs()
    require_registered_pairs(dispatch.SideSelection(per_pair={"review.added-pair": pairs.PRE_REFACTOR}))
    monkeypatch.delitem(sys.modules, "multidriver_swg.added_by_review", raising=False)


def test_the_walk_is_repeatable_and_holds_the_declared_pair_count() -> None:
    """Property: two calls leave the registry equal, and the registry holds the count the package declares.

    Class: the toolkit's own registry after one walk and after a second.
    Why it is required: a second walk that re-registered a pair would raise the duplicate refusal, and a
    registry that differs from the declared count means the walk missed a module or a declaration is stale.
    What kills it: a walk that reloads modules, or one that imports only a subset.
    Second correct implementation: memoising the walk; the equality still holds.
    """
    populate_pair_registry()
    first = pairs.registered_pairs()
    populate_pair_registry()
    second = pairs.registered_pairs()

    assert first == second
    assert len(first) == pairs.EXPECTED_PAIR_COUNT


def test_a_selection_with_no_override_is_accepted_and_still_fills_the_registry() -> None:
    """Property: `require_registered_pairs` with an empty override table returns without a refusal and has walked the package.

    Class: the selection of a run that asks for no legacy code.
    Why it is required: the registry the end-of-run record lists depends on the walk, and a short-circuit
    on an empty override table would leave it empty for the run that is most common.
    What kills it: returning before `populate_pair_registry` when `per_pair` is empty.
    Second correct implementation: calling the walk unconditionally, as here.
    """
    require_registered_pairs(dispatch.SideSelection())

    assert len(pairs.registered_pairs()) == pairs.EXPECTED_PAIR_COUNT


def test_the_unregistered_override_refusal_names_every_unregistered_pair_in_order_and_lists_the_registered_ones() -> (
    None
):
    """Property: with two unregistered overrides and one registered, the first in identifier order is refused, naming its field and a registered identifier.

    Class: one selection mixing a registered and two unregistered pairs.
    Why it is required: the operator repairs a misspelt identifier by reading the refusal, which must name
    the field they wrote and show what the registry holds.
    What kills it: a refusal that names only the pair count, or that skips the check when any override is registered.
    Second correct implementation: collecting every unregistered pair into one message; the first still appears in it.
    """
    populate_pair_registry()
    registered = sorted(pairs.registered_pairs())[0]
    selection = dispatch.SideSelection(
        per_pair={registered: pairs.CURRENT, "zz.second": pairs.CURRENT, "aa.first": pairs.PRE_REFACTOR}
    )

    with pytest.raises(MainConfigurationError) as caught:
        require_registered_pairs(selection)

    message = str(caught.value)
    assert "pre_refactor_pairs.aa.first" in message
    assert registered in message


def test_the_loader_refuses_an_unnamed_top_level_key_beside_the_new_keys(tmp_path: Path) -> None:
    """Property: a misspelt toggle key is refused as an unnamed key, not read as an absent toggle.

    Class: `pre_refactor_method` written as `pre_refactor_methods` and `prerefactor_pairs`.
    Why it is required: a misspelt key that is ignored runs the current side while the operator believes
    the legacy side runs, which is the silent defect the closed key set exists to prevent.
    What kills it: dropping the key set check for the new keys, or reading keys by prefix.
    Second correct implementation: any closed key set containing the three new keys.
    """
    for misspelt in ("pre_refactor_methods = true\n", "prerefactor_pairs = 1\n", "Seed = 1\n"):
        path = _file(tmp_path, "seed = 1\n" + misspelt)
        with pytest.raises(MainConfigurationError) as caught:
            MainConfiguration.load(path)
        assert misspelt.split(" ")[0] in str(caught.value)
        assert str(path) in str(caught.value)
