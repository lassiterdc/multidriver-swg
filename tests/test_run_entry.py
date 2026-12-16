"""The `run-entry:1` form: a project's pointer-only entry composes into the main configuration it replaces.

An estate holds one machine file per machine (`machine:1`), one run definition per project
(`run-definition:1`) and, per project and machine, a run entry of three relative pointers. `MainConfiguration.load`
composes the flat `main-configuration:1` value from them, so the tests below build a real estate directory
in a temporary path and assert on the loader's observable result and refusals.
"""

from __future__ import annotations

import os
from pathlib import Path

import pytest

from multidriver_swg.run_configuration import MainConfiguration, MainConfigurationError
from multidriver_swg.run_configuration.main_configuration import (
    _ENTRY_SUPPLIED_KEYS,
    _MACHINE_VALUE_KEYS,
    _RUN_DEFINITION_KEYS,
    _TOP_LEVEL_KEYS,
    MAIN_CONFIGURATION_RULE,
    RUN_DEFINITION_RULE,
    RUN_ENTRY_RULE,
)

_RUN_TABLES = """
[marginal_distribution_fitting]
fit_metric_set = "legacy-scales"
gof_pvalue_calibration = "legacy-screen"
pvalue_thresholds = [0.05, 0.1]

[event_occurrence_modelling]
year_start = "01-01"
missing_day_limit = 10
synthetic_years = 1000
reserve = 0.5
draw_limit = 1000000
"""

_ENTRY = f'rule = "{RUN_ENTRY_RULE}"\nestate = "../../.."\nmachine = "config/desk.toml"\nrun = "../run.toml"\n'


def _run_definition(project: str = "dom.proj", extra: str = "") -> str:
    return f'rule = "{RUN_DEFINITION_RULE}"\nproject = "{project}"\nseed = 12345\n{extra}{_RUN_TABLES}'


def _machine(project_directory: str, extra: str = "", bindings_project: str = "dom.proj") -> str:
    return (
        f'rule = "machine:1"\nmode = "local"\n{extra}\n[local]\ncores = 4\n\n'
        f'[bindings]\nrule = "path-bindings:1"\n\n[bindings.paths]\n'
        f'"{bindings_project}.project_directory" = "{project_directory}"\n'
        f'"{bindings_project}.run_output" = "/scratch/out"\n'
        f'"{bindings_project}.selection" = "/scratch/selection.json"\n'
    )


class _Estate:
    """One estate directory with a project's entry, run definition and machine file, each rewritable."""

    def __init__(self, root: Path) -> None:
        self.root = root.resolve()
        self.project = self.root / "dom" / "proj"
        self.entry = self.project / "machines" / "desk.toml"
        self.run = self.project / "run.toml"
        self.machine = self.root / "config" / "desk.toml"
        self.entry.parent.mkdir(parents=True)
        self.machine.parent.mkdir(parents=True)
        self.entry.write_text(_ENTRY, encoding="utf-8")
        self.run.write_text(_run_definition(), encoding="utf-8")
        self.machine.write_text(_machine(str(self.project)), encoding="utf-8")

    def refusal(self) -> str:
        with pytest.raises(MainConfigurationError) as caught:
            MainConfiguration.load(self.entry)
        return str(caught.value)


@pytest.fixture
def estate(tmp_path: Path) -> _Estate:
    return _Estate(tmp_path / "estate")


def test_a_run_entry_composes_to_the_flat_configuration_of_the_same_values(estate: _Estate, tmp_path: Path) -> None:
    """Property: the composed value equals the `main-configuration:1` file stating the same values.

    Class: one entry, run definition and machine file against the flat file that holds every value.
    Why it is required: every consumer of `MainConfiguration` reads the composed value, so any field
    the composition lost or changed would change a run that migrated to the entry form.
    What kills it: a composition that dropped a run table, took `mode` from the wrong file, or wrote
    the pointer text instead of the resolved estate root.
    """
    flat = tmp_path / "flat.toml"
    flat.write_text(
        f'rule = "{MAIN_CONFIGURATION_RULE}"\nestate_root = "{estate.root}"\nbindings = "config/desk.toml"\n'
        f'project = "dom.proj"\nmode = "local"\nseed = 12345\n\n[local]\ncores = 4\n{_RUN_TABLES}',
        encoding="utf-8",
    )

    composed = MainConfiguration.load(estate.entry)

    assert composed == MainConfiguration.load(flat)
    assert composed.estate_root == str(estate.root)


def test_the_estate_root_is_read_from_the_entry_and_not_the_working_directory(
    estate: _Estate, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Property: the composed estate root is the entry's own `estate` pointer resolved against the entry.

    Class: loading the same entry from two working directories, by a path relative to each.
    Why it is required: no tracked file holds an absolute estate path, so a root taken from anywhere
    ambient would silently move with the operator's shell.
    What kills it: resolving the pointer against the current working directory.
    """
    elsewhere = tmp_path / "elsewhere"
    elsewhere.mkdir()
    monkeypatch.chdir(elsewhere)

    loaded = MainConfiguration.load(os.path.relpath(estate.entry, elsewhere))

    assert loaded.estate_root == str(estate.root)


@pytest.mark.parametrize("key", ["estate", "machine", "run"])
@pytest.mark.parametrize("value", ["", "/abs/place"])
def test_an_empty_or_absolute_pointer_is_refused_naming_the_entry_and_the_field(
    estate: _Estate, key: str, value: str
) -> None:
    """Property: each of the entry's three pointers is refused when empty or absolute.

    Class: `estate`, `machine` and `run`, each empty and each absolute.
    Why it is required: the entry holds only relative pointers, so an absolute one would put a
    machine's path into a tracked file and an empty one points nowhere.
    What kills it: validating only one pointer, or resolving an absolute pointer as written.
    """
    text = estate.entry.read_text(encoding="utf-8")
    original = next(line for line in text.splitlines() if line.startswith(f"{key} = "))
    estate.entry.write_text(text.replace(original, f'{key} = "{value}"'), encoding="utf-8")

    message = estate.refusal()

    assert str(estate.entry) in message
    assert f"'{key}'" in message


def test_a_key_the_entry_does_not_name_is_refused(estate: _Estate) -> None:
    """Property: a machine value or any other key in the entry is refused naming the entry.

    Class: `mode` and `estate_root`, which belong to the machine file and to the entry's pointer.
    Why it is required: an entry that could carry a machine value would state it a second time.
    What kills it: ignoring unknown entry keys.
    """
    for key in ("mode", "estate_root"):
        estate.entry.write_text(_ENTRY + f'{key} = "x"\n', encoding="utf-8")
        message = estate.refusal()

        assert str(estate.entry) in message
        assert repr(key) in message


def test_a_machine_key_in_the_run_definition_is_refused_naming_the_run_definition(estate: _Estate) -> None:
    """Property: a key the machine file owns is refused in the run definition, naming the file and the owner.

    Class: each of `mode`, `local` and `slurm` written into the run definition.
    Why it is required: a value stated in both files would let one win silently.
    What kills it: a run-definition key set that admitted every key of the flat form.
    """
    for key in _MACHINE_VALUE_KEYS:
        estate.run.write_text(_run_definition(extra=f"{key} = 1\n"), encoding="utf-8")
        message = estate.refusal()

        assert str(estate.run) in message
        assert repr(key) in message
        assert "machine file" in message


def test_a_run_key_in_the_machine_file_is_refused_naming_the_machine_file(estate: _Estate) -> None:
    """Property: a key the run definition owns is refused in the machine file, naming the file and the owner.

    Class: `seed` written into the machine file.
    Why it is required: the seed is the same on every machine, so a machine file holding it would
    give one project different runs on different machines.
    What kills it: a machine-file key set that admitted every key of the flat form.
    """
    estate.machine.write_text(
        _machine(str(estate.project)).replace('mode = "local"', 'mode = "local"\nseed = 7'), encoding="utf-8"
    )

    message = estate.refusal()

    assert str(estate.machine) in message
    assert "'seed'" in message
    assert "run definition" in message


@pytest.mark.parametrize("which", ["machine", "run"])
def test_a_missing_pointed_at_file_is_refused_naming_it(estate: _Estate, which: str) -> None:
    """Property: an entry pointing at a file that does not exist is refused naming that file.

    Class: the machine file and the run definition, each removed.
    Why it is required: the operating system's error would name a path the operator never wrote.
    What kills it: letting `FileNotFoundError` escape, which is not a `MainConfigurationError`.
    """
    target = estate.machine if which == "machine" else estate.run
    target.unlink()

    assert str(target) in estate.refusal()


def test_a_run_definition_naming_another_project_is_refused_naming_it(estate: _Estate) -> None:
    """Property: the run definition's `project` must be the project the entry lives in.

    Class: an entry of `dom/proj` pointing at a run definition whose `project` is `dom.other`.
    Why it is required: the entry names the directory the revision gate reads its declaration from,
    so a run definition for another project would run it against this project's estate directory.
    What kills it: composing without comparing the two.
    """
    estate.run.write_text(_run_definition(project="dom.other"), encoding="utf-8")

    message = estate.refusal()

    assert str(estate.run) in message
    assert "dom.other" in message
    assert "dom.proj" in message


def test_a_machine_file_binding_another_projects_directory_is_refused_naming_it(
    estate: _Estate, tmp_path: Path
) -> None:
    """Property: the machine file's `project_directory` binding must be the entry's own project directory.

    Class: a machine file binding this project's `project_directory` to a sibling directory.
    Why it is required: the revision gate reads `toolkit_revision.toml` from the bound directory, so a
    project with no declaration would read another project's and pass.
    What kills it: composing without resolving the bound path against the entry's directory.
    """
    other = estate.root / "dom" / "other"
    other.mkdir()
    estate.machine.write_text(_machine(str(other)), encoding="utf-8")

    message = estate.refusal()

    assert str(estate.machine) in message
    assert str(other) in message


def test_a_machine_file_binding_no_project_directory_is_refused_naming_it(estate: _Estate) -> None:
    """Property: a machine file that binds no `project_directory` for the project is refused.

    Class: a machine file binding only another project's keys.
    Why it is required: without the binding the entry's project cannot be tied to its directory, and
    the declaration would be read from wherever the run found one.
    What kills it: treating an unbound key as a pass.
    """
    estate.machine.write_text(_machine(str(estate.project), bindings_project="dom.other"), encoding="utf-8")

    assert str(estate.machine) in estate.refusal()


def test_an_entry_outside_a_machines_directory_is_refused(estate: _Estate) -> None:
    """Property: an entry's project is its directory's parent, so the directory must be `machines`.

    Class: the same entry moved into the project directory itself.
    Why it is required: the project the entry binds is read from its location, so an entry in any other
    directory would bind the wrong one.
    What kills it: taking the entry's parent's parent without checking the name.
    """
    moved = estate.project / "desk.toml"
    moved.write_text(_ENTRY, encoding="utf-8")

    with pytest.raises(MainConfigurationError) as caught:
        MainConfiguration.load(moved)

    assert str(moved) in str(caught.value)


def test_the_two_loader_key_sets_partition_the_form_exactly() -> None:
    """Property: the machine, run and entry-supplied keys, with `rule`, are `_TOP_LEVEL_KEYS` exactly once each.

    Class: the whole top-level key set of `main-configuration:1`.
    Why it is required: a key the form gains must be assigned to one file, and a key held by both or
    by neither would be stated twice or be unloadable from the entry form.
    What kills it: adding a top-level key to the form without assigning it.
    """
    assigned = [*_MACHINE_VALUE_KEYS, *_RUN_DEFINITION_KEYS, *_ENTRY_SUPPLIED_KEYS]
    # `rule` is in the run definition's key set (its own header) and is also the composed value's header.
    assigned.remove("rule")

    assert len(assigned) == len(set(assigned))
    assert set(assigned) | {"rule"} == set(_TOP_LEVEL_KEYS)
