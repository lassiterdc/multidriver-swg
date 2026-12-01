"""Tests of the worked example's setup step, run in this process over a scratch destination.

The tests beside the step run it as a script inside a committed copy of the toolkit. These tests hold
what a reader's preparation depends on without a copy or a run: that every refusal happens before
anything is written, that the written documents load through the readers the run uses and bind what the
step says they bind, and that preparing the same destination twice leaves the same bytes. Each test
replaces the step's writer where a wrongly accepted destination would otherwise write into this checkout.
"""

from __future__ import annotations

import hashlib
import importlib.util
import shutil
from pathlib import Path

import pytest

from multidriver_swg.run_configuration.main_configuration import MainConfiguration
from multidriver_swg.run_configuration.path_resolver import PathBindings, PathKey, load_bindings, resolve
from multidriver_swg.run_configuration.revision_gate import load_declared_revision, running_revision

REPOSITORY = Path(__file__).resolve().parents[2]
SETUP_PATH = REPOSITORY / "examples" / "worked_example" / "setup.py"
KINDS = ("project_directory", "run_output", "selection")


def _step():
    """The setup step, loaded from its path because `examples/` is a tree no install provides."""
    spec = importlib.util.spec_from_file_location("review_worked_example_setup", SETUP_PATH)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


STEP = _step()


@pytest.fixture
def nothing_is_written(monkeypatch):
    """Replace the step's writer so a destination wrongly accepted fails the test and writes nothing."""

    def refuse_to_write(destination):
        raise AssertionError(f"the step went on to prepare {destination}")

    monkeypatch.setattr(STEP, "prepare", refuse_to_write)


def _contents(directory: Path) -> dict[str, bytes]:
    """Every file beneath `directory`, as relative path -> bytes."""
    return {
        str(path.relative_to(directory)): path.read_bytes() for path in sorted(directory.rglob("*")) if path.is_file()
    }


def test_a_destination_carrying_a_brace_is_refused_naming_it_before_anything_is_written(
    tmp_path, capsys, nothing_is_written
):
    """A destination whose absolute path carries `{` is refused, naming that character, with the parent untouched.

    Why: the configuration and the binding document quote the destination, and a template would rewrite
    the brace before the run read it back.
    What kills it: a check on `$` alone, a refusal that names no character, and one raised after a directory was made.
    """
    destination = tmp_path / "run{1}"

    code = STEP.main([str(destination)])

    assert code == 2
    assert "'{'" in capsys.readouterr().err
    assert list(tmp_path.iterdir()) == []


def test_a_relative_destination_is_prepared_as_the_absolute_path_it_names(tmp_path, monkeypatch, capsys):
    """A destination given relative to the working directory is written into the documents as an absolute path.

    Why: the run is started from another directory than the one the step was, so a relative path in the
    configuration or the bindings would resolve somewhere the step never wrote.
    What kills it: a destination kept as typed in the configuration's `estate_root` or in a binding.
    """
    monkeypatch.chdir(tmp_path)

    code = STEP.main(["prepared"])

    assert code == 0
    capsys.readouterr()
    configuration = MainConfiguration.load(tmp_path / "prepared" / "config" / "run.toml")
    assert Path(configuration.estate_root) == tmp_path / "prepared"
    bindings = load_bindings(tmp_path / "prepared" / "config" / "paths.toml")
    for kind in KINDS:
        key = PathKey.parse(f"example.tutorial.{kind}")
        assert tmp_path / "prepared" in resolve(key, bindings, tmp_path / "prepared" / "config" / "paths.toml").parents


def test_the_clone_itself_and_a_path_back_into_it_are_refused_naming_both_paths(tmp_path, capsys, nothing_is_written):
    """The clone, a `..` path that returns into it and a symlink that points into it are all inside the clone.

    Why: the run's gate reads the checkout it executes, so any spelling of a destination that resolves
    into the checkout leaves it dirty after the first run.
    What kills it: a comparison of the spelled path in place of the resolved one.
    """
    clone = STEP.clone_root().resolve()
    link = tmp_path / "link"
    link.symlink_to(clone / "examples", target_is_directory=True)
    spellings = [clone, clone / "examples" / ".." / "newdir", link / "newdir"]

    for spelling in spellings:
        code = STEP.main([str(spelling)])

        error = capsys.readouterr().err
        assert code == 2, spelling
        assert str(clone) in error, spelling
        assert str(spelling.resolve()) in error, spelling


def test_a_directory_beside_the_clone_is_not_inside_it(monkeypatch, capsys):
    """A destination whose path merely starts with the clone's path is outside it, and is accepted.

    Why: a prefix test on the text of the path refuses a sibling directory whose name extends the clone's
    name, and the reader then cannot prepare the example next to the checkout.
    What kills it: `startswith` on the path text in place of a comparison of its parents.
    """
    clone = STEP.clone_root().resolve()
    beside = clone.with_name(clone.name + "-prepared")
    prepared = []
    monkeypatch.setattr(STEP, "prepare", lambda destination: prepared.append(destination) or [])

    code = STEP.main([str(beside)])

    assert code == 0, capsys.readouterr().err
    assert prepared == [beside]


def test_a_fixture_with_a_missing_table_is_refused_naming_it_before_anything_is_written(
    tmp_path, capsys, monkeypatch, nothing_is_written
):
    """A fixture directory that lacks a table its digests name is refused, naming the table.

    Why: a run on four of the five inputs would stop at its first rule with a refusal about a file the
    reader never deleted.
    What kills it: a digest check that skips an absent file, and a refusal that names a table that is present.
    """
    fixture = shutil.copytree(STEP.FIXTURE, tmp_path / "fixture")
    (fixture / "radar_rainfall.csv").unlink()
    monkeypatch.setattr(STEP, "FIXTURE", fixture)

    code = STEP.main([str(tmp_path / "destination")])

    assert code == 2
    assert "radar_rainfall.csv" in capsys.readouterr().err
    assert not (tmp_path / "destination").exists()


def test_the_prepared_documents_load_through_the_readers_the_run_uses(tmp_path, capsys):
    """The configuration, the bindings and the revision declaration each load, and agree with one another.

    Why: the run reads these three files through the toolkit's own loaders, so a document that parses as
    TOML and is refused by its loader leaves the reader with a failure at the first rule of the example.
    What kills it: a missing required field, a binding for a key the configuration's project does not ask
    for, and a revision declaration that names a commit other than the one running the step.
    """
    destination = tmp_path / "prepared"

    assert STEP.main([str(destination)]) == 0
    capsys.readouterr()

    configuration = MainConfiguration.load(destination / "config" / "run.toml")
    bindings = load_bindings(destination / "config" / "paths.toml")
    assert isinstance(bindings, PathBindings)
    keys = configuration.path_keys()
    assert sorted(key.kind for key in keys) == sorted(KINDS)
    assert all(key in bindings.paths for key in keys)
    declared = load_declared_revision(destination / "projects" / "example" / "toolkit_revision.toml")
    assert declared.commit == running_revision()
    assert (destination / "run").is_dir()


def test_every_path_the_step_prints_is_beneath_the_destination_and_exists(tmp_path, capsys):
    """The paths the step prints are the files and directories it wrote, all beneath the destination.

    Why: a reader reads the printed list as the whole of what was written, so a path outside the
    destination is a write the reader never agreed to and an absent one a claim nothing backs.
    What kills it: a printed path that names the clone, and a printed path that was never created.
    """
    destination = tmp_path / "prepared"

    assert STEP.main([str(destination)]) == 0

    printed = [Path(line) for line in capsys.readouterr().out.splitlines() if line.strip()]
    assert printed
    assert all(destination in path.parents and path.exists() for path in printed)


def test_preparing_a_destination_again_leaves_every_byte_as_it_was(tmp_path, capsys):
    """A second preparation of the same destination succeeds and rewrites every file identically.

    Why: a reader who repeats the command after a failed run must not be refused for the directory
    existing, and must not find the configuration changed under a run output that depends on it.
    What kills it: a step that refuses an existing destination, and one that writes a time or a counter into a document.
    """
    destination = tmp_path / "prepared"
    assert STEP.main([str(destination)]) == 0
    first = _contents(destination)

    assert STEP.main([str(destination)]) == 0

    capsys.readouterr()
    assert _contents(destination) == first


def test_the_fixture_copy_in_the_destination_verifies_under_the_generator_check(tmp_path, capsys):
    """The copy beneath the project directory holds the shipped files and every one matches its recorded digest.

    Why: the copy is what the run reads, so a copy with a file left out, or one altered in transit, is
    an input nobody can account for.
    What kills it: a copy that omits `SHA256SUMS` or `LICENCE`, and one made from another directory than the shipped fixture.
    """
    destination = tmp_path / "prepared"
    assert STEP.main([str(destination)]) == 0
    capsys.readouterr()

    copied = destination / "projects" / "example" / "fixture"

    assert _contents(copied) == _contents(STEP.FIXTURE)
    assert STEP._generator()(copied) == []
    sums = (copied / "SHA256SUMS").read_text(encoding="utf-8").splitlines()
    assert all(
        line.split("  ", 1)[0] == hashlib.sha256((copied / line.split("  ", 1)[1]).read_bytes()).hexdigest()
        for line in sums
    )
