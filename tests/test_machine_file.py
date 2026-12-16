"""The `machine:1` form: one file of every machine value, whose bindings the shipped loader reads unchanged.

The estate holds one machine file per machine. `load_bindings` reads its `[bindings]` table as a complete
`path-bindings:1` document, so a path resolves from a machine file exactly as it does from a bindings
file, and the loader refuses a key outside the form's closed set, including `estate_root`, which no
machine file may hold.
"""

from __future__ import annotations

from pathlib import Path

import pytest

from multidriver_swg.run_configuration.path_resolver import (
    MACHINE_KEYS,
    MACHINE_RULE,
    PathKey,
    PathResolutionError,
    load_bindings,
    resolve,
)

KEY = PathKey.parse("domain.project.run_output")

_PATHS = '"domain.project.run_output" = "/abs/out"\n"domain.project.selection" = "/abs/selection.json"\n'

_BINDINGS_ONLY = f'rule = "path-bindings:1"\n[paths]\n{_PATHS}'

_MACHINE_HEAD = f'rule = "{MACHINE_RULE}"\nmode = "local"\n\n'

_MACHINE = _MACHINE_HEAD + f'[local]\ncores = 4\n\n[bindings]\nrule = "path-bindings:1"\n\n[bindings.paths]\n{_PATHS}'


def _written(tmp_path: Path, text: str, name: str = "machine.toml") -> Path:
    path = tmp_path / name
    path.write_text(text, encoding="utf-8")
    return path


def test_a_machine_file_binds_exactly_as_the_same_table_in_a_bindings_file(tmp_path: Path) -> None:
    """Property: a machine file's bindings resolve to the same paths as a bindings file's.

    Class: every `[bindings.paths]` table, resolved through `load_bindings` and `resolve`.
    Why it is required: the entry form hands a machine file to the readers that today take a bindings
    file, so any difference in what resolves would change a run's paths when an estate migrates.
    What kills it: a machine branch that rebuilt the table, dropped a key or resolved against another
    document.
    """
    machine = _written(tmp_path, _MACHINE)
    from_machine = load_bindings(machine)
    from_bindings = load_bindings(_written(tmp_path, _BINDINGS_ONLY, "paths.toml"))

    assert dict(from_machine.paths) == dict(from_bindings.paths)
    assert resolve(KEY, from_machine, machine) == Path("/abs/out")


@pytest.mark.parametrize(
    "tail",
    [
        pytest.param("", id="absent"),
        pytest.param('bindings = "not a table"\n', id="not-a-table"),
    ],
)
def test_a_machine_file_whose_bindings_is_not_a_table_is_refused_naming_the_file(tmp_path: Path, tail: str) -> None:
    """Property: a machine file whose `bindings` is absent or is not a table is refused naming the file.

    Class: a machine file with no `bindings` key and one binding a string.
    Why it is required: without the table the file binds no path key, and a lookup would miss for a
    reason unrelated to the key asked for.
    What kills it: defaulting the table to an empty one.
    """
    path = _written(tmp_path, _MACHINE_HEAD + tail)
    with pytest.raises(PathResolutionError) as caught:
        load_bindings(path)

    assert str(path) in str(caught.value)


@pytest.mark.parametrize(
    "key",
    [
        pytest.param("estate_root", id="estate_root"),
        pytest.param("seed", id="a-run-key"),
        pytest.param("machine", id="a-machine-name"),
    ],
)
def test_a_machine_file_with_a_key_outside_the_closed_set_is_refused_naming_the_file(tmp_path: Path, key: str) -> None:
    """Property: a top-level key outside `MACHINE_KEYS` is refused, and the refusal names the machine file.

    Class: `estate_root` (held by each run entry, never a machine file), a run key, and a machine name.
    Why it is required: the closed set is what keeps a value stated in one file only, and the machine
    file's filename is its identity, so a machine field would be a second statement of it.
    What kills it: iterating only the keys the form names.
    """
    path = _written(tmp_path, f'{key} = "x"\n' + _MACHINE)
    with pytest.raises(PathResolutionError) as caught:
        load_bindings(path)
    message = str(caught.value)

    assert str(path) in message
    assert repr(key) in message


def test_a_bindings_table_missing_its_rule_is_refused_naming_the_machine_file(tmp_path: Path) -> None:
    """Property: the `[bindings]` table must itself be a complete `path-bindings:1` document.

    Class: a `[bindings]` table that holds `paths` and no `rule`.
    Why it is required: the unchanged resolver's own check supplies the refusal, so the machine file
    can carry no weaker binding form than a bindings file.
    What kills it: passing only `bindings["paths"]` to the resolver, which would not see the missing rule.
    """
    path = _written(tmp_path, _MACHINE_HEAD + f"[bindings.paths]\n{_PATHS}")
    with pytest.raises(PathResolutionError) as caught:
        load_bindings(path)
    message = str(caught.value)

    assert str(path) in message
    assert "path-bindings:1" in message


@pytest.mark.parametrize("rule_line", ['rule = "machine:2"\n', 'rule = "run-entry:1"\n', ""])
def test_a_third_rule_is_refused_naming_the_two_the_loader_accepts(tmp_path: Path, rule_line: str) -> None:
    """Property: a rule that is neither `path-bindings:1` nor `machine:1` is refused naming both.

    Class: a later machine version, another form's rule, and an absent rule.
    Why it is required: the rule is the version header, and a loader that guessed the form from its
    keys would read a later form as this one.
    What kills it: treating any unknown rule as `path-bindings:1`.
    """
    path = _written(tmp_path, rule_line + f"[paths]\n{_PATHS}")
    with pytest.raises(PathResolutionError) as caught:
        load_bindings(path)
    message = str(caught.value)

    assert str(path) in message
    assert "path-bindings:1" in message
    assert "machine:1" in message


def test_the_machine_key_set_names_the_launch_values_and_the_bindings() -> None:
    """Property: the machine file's closed set is the rule, the launch values and the bindings.

    Class: the one tuple the bindings loader and the configuration loader both read.
    Why it is required: the configuration loader derives its machine-value keys from this tuple, so
    the two readers cannot admit different keys.
    What kills it: a second spelling of the set in another module.
    """
    assert set(MACHINE_KEYS) == {"rule", "mode", "local", "slurm", "bindings"}
