"""Tests of the worked example's setup step, run in this process over scratch destinations.

The tests beside the step run it as a script inside a committed copy of the toolkit.  These tests hold what a reader's
preparation depends on without a copy or a run: that every refusal happens before anything is written, that the written
documents load through the readers the run uses and bind what the step says they bind, and that the destination holds
the generated tables whose digests the repository records.
"""

from __future__ import annotations

import hashlib
import importlib.util
from pathlib import Path

import pytest

from multidriver_swg.run_configuration.main_configuration import MainConfiguration
from multidriver_swg.run_configuration.path_resolver import PathBindings, PathKey, load_bindings, resolve
from multidriver_swg.run_configuration.revision_gate import load_declared_revision, running_revision

REPOSITORY = Path(__file__).resolve().parents[2]
SETUP_PATH = REPOSITORY / "examples" / "worked_example" / "setup.py"
KINDS = ("project_directory", "run_output", "selection")


def _step():
    spec = importlib.util.spec_from_file_location("review_worked_example_setup", SETUP_PATH)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


STEP = _step()


@pytest.fixture(scope="module")
def prepared(tmp_path_factory: pytest.TempPathFactory) -> Path:
    """One prepared destination, with its generated tables and written documents."""
    destination = tmp_path_factory.mktemp("prepared")
    STEP.prepare(destination)
    return destination


@pytest.fixture
def nothing_is_written(monkeypatch):
    def refuse_to_write(destination, *args, **kwargs):
        raise AssertionError(f"the step went on to prepare {destination}")

    monkeypatch.setattr(STEP, "prepare", refuse_to_write)


def test_a_destination_carrying_a_brace_is_refused_naming_it_before_anything_is_written(
    tmp_path, capsys, nothing_is_written
):
    destination = tmp_path / "run{1}"

    code = STEP.main([str(destination)])

    assert code == 2
    assert "'{'" in capsys.readouterr().err
    assert list(tmp_path.iterdir()) == []


def test_a_relative_destination_is_prepared_as_the_absolute_path_it_names(tmp_path, monkeypatch, capsys):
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
    clone = STEP.clone_root().resolve()
    beside = clone.with_name(clone.name + "-prepared")
    prepared = []
    monkeypatch.setattr(STEP, "prepare", lambda destination: prepared.append(destination) or [])

    code = STEP.main([str(beside)])

    assert code == 0, capsys.readouterr().err
    assert prepared == [beside]


def test_a_generated_table_that_differs_from_sha256sums_is_refused_naming_it(tmp_path, capsys, monkeypatch):
    real = STEP._generator()

    class Corrupted:
        np = real.np

        def write_tables(self, directory):
            paths = real.write_tables(directory)
            with paths[0].open("ab") as handle:
                handle.write(b"x")
            return paths

        def numpy_version_in(self, path):
            return real.numpy_version_in(path)

        def check_digests(self, directory, sums_path=None):
            return real.check_digests(directory, sums_path=sums_path)

    monkeypatch.setattr(STEP, "_generator", lambda: Corrupted())
    destination = tmp_path / "destination"

    code = STEP.main([str(destination)])

    assert code == 2
    assert "radar_rainfall.csv" in capsys.readouterr().err
    assert not (destination / "config" / "run.toml").exists()


def test_a_missing_generated_table_is_refused_naming_it(tmp_path, capsys, monkeypatch):
    real = STEP._generator()

    class Incomplete:
        np = real.np
        numpy_version_in = staticmethod(real.numpy_version_in)
        check_digests = staticmethod(real.check_digests)

        def write_tables(self, directory):
            paths = real.write_tables(directory)
            paths[0].unlink()
            return paths[1:]

    monkeypatch.setattr(STEP, "_generator", lambda: Incomplete())
    destination = tmp_path / "destination"

    code = STEP.main([str(destination)])

    assert code == 2
    assert "radar_rainfall.csv" in capsys.readouterr().err
    assert not (destination / "config" / "run.toml").exists()


def test_every_path_the_step_prints_is_beneath_the_destination_and_exists(tmp_path, capsys):
    destination = tmp_path / "prepared"

    assert STEP.main([str(destination)]) == 0

    printed = [Path(line) for line in capsys.readouterr().out.splitlines() if line.strip()]
    assert printed
    assert all(destination in path.parents and path.exists() for path in printed)


def test_preparing_a_destination_again_leaves_every_byte_as_it_was(tmp_path, capsys):
    destination = tmp_path / "prepared"
    assert STEP.main([str(destination)]) == 0
    first = {path: path.read_bytes() for path in sorted(destination.rglob("*")) if path.is_file()}

    assert STEP.main([str(destination)]) == 0

    capsys.readouterr()
    assert {path: path.read_bytes() for path in sorted(destination.rglob("*")) if path.is_file()} == first


def test_the_prepared_documents_load_through_the_readers_the_run_uses(prepared):
    configuration = MainConfiguration.load(prepared / "config" / "run.toml")
    bindings = load_bindings(prepared / "config" / "paths.toml")
    assert isinstance(bindings, PathBindings)
    keys = configuration.path_keys()
    assert sorted(key.kind for key in keys) == sorted(KINDS)
    assert all(key in bindings.paths for key in keys)
    for kind in KINDS:
        key = PathKey.parse(f"example.tutorial.{kind}")
        assert prepared in resolve(key, bindings, prepared / "config" / "paths.toml").parents
    declared = load_declared_revision(prepared / "projects" / "example" / "toolkit_revision.toml")
    assert declared.commit == running_revision()
    assert (prepared / "run").is_dir()
    assert (prepared / "projects" / "example" / "selection.toml").is_file()
    assert (prepared / "projects" / "example" / "design_storm_target.toml").is_file()
    assert configuration.compute_system_tables().observed_record_assembly is not None
    assert configuration.compute_system_tables().timeseries_synthesis is not None


def test_the_destination_holds_the_generated_tables_whose_digests_match_the_repository(prepared):
    fixture = prepared / "projects" / "example" / "fixture"
    generator = STEP._generator()
    names = sorted(path.name for path in fixture.iterdir())

    assert names == [
        "LICENCE",
        "SHA256SUMS",
        "gauge_rainfall.csv",
        "gridded_rainfall.csv",
        "radar_rainfall.csv",
        "water_level_6min.csv",
        "water_level_hourly.csv",
    ]
    assert generator.check_digests(fixture) == []
    assert generator.numpy_version_in(fixture / "SHA256SUMS") == generator.np.__version__
    assert hashlib.sha256((fixture / "radar_rainfall.csv").read_bytes()).hexdigest() in (
        fixture / "SHA256SUMS"
    ).read_text(encoding="utf-8")
