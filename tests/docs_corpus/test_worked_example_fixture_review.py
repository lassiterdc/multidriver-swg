"""Reviewer tests of the worked example's generated fixture: the generator as a script, its digests and its licence.

These tests hold what a reader of a clone meets: the generator run from another directory with no project
environment, the digest file read by the tool that wrote its form, the generator's one source of randomness, and the
release table that states the licence the example ships under.
"""

from __future__ import annotations

import ast
import fnmatch
import hashlib
import importlib.util
import os
import re
import shutil
import subprocess
import sys
import tomllib
from pathlib import Path

import numpy as np
import pytest

REPOSITORY = Path(__file__).resolve().parents[2]
EXAMPLES = REPOSITORY / "examples" / "worked_example"
FIXTURE = EXAMPLES / "fixture"
GENERATOR_PATH = EXAMPLES / "generate_fixture.py"
TABLE = REPOSITORY / "release_state.toml"

TABLES = (
    "gauge_rainfall.csv",
    "gridded_rainfall.csv",
    "radar_rainfall.csv",
    "water_level_6min.csv",
    "water_level_hourly.csv",
)


def _generator():
    spec = importlib.util.spec_from_file_location("review_generate_fixture", GENERATOR_PATH)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


@pytest.fixture(scope="module")
def generated(tmp_path_factory: pytest.TempPathFactory) -> Path:
    """One generated fixture directory holding the seven files."""
    directory = tmp_path_factory.mktemp("fixture")
    _generator().write_fixture(directory)
    return directory


def _bytes_of(directory: Path, names: tuple[str, ...] = TABLES) -> dict[str, bytes]:
    return {name: (directory / name).read_bytes() for name in names}


def test_the_generator_run_as_a_script_elsewhere_reproduces_the_generated_bytes(generated, tmp_path):
    """A reader's `python examples/worked_example/generate_fixture.py {directory}` writes the same tables."""
    environment = {key: value for key, value in os.environ.items() if key != "PYTHONPATH"}
    destination = tmp_path / "regenerated"

    result = subprocess.run(
        [sys.executable, str(GENERATOR_PATH), str(destination)],
        cwd=tmp_path,
        env=environment,
        capture_output=True,
        text=True,
        check=False,
    )

    assert result.returncode == 0, result.stderr
    assert _bytes_of(destination) == _bytes_of(generated)
    printed = {Path(line).name for line in result.stdout.splitlines() if line.strip()}
    assert printed == {*TABLES, "LICENCE", "SHA256SUMS"}


def test_the_committed_fixture_holds_only_the_sums_and_license():
    """The repository keeps the digests and licence, and the five tables leave it."""
    names = sorted(path.name for path in FIXTURE.iterdir())

    assert names == ["LICENCE", "SHA256SUMS"]
    assert all(path.is_file() for path in FIXTURE.iterdir())


def test_the_tables_carry_unix_line_endings_and_a_closing_newline(generated):
    """Every generated table ends each row with one line feed and no carriage return."""
    for name in TABLES:
        data = (generated / name).read_bytes()
        assert b"\r" not in data, name
        assert data.endswith(b"\n") and not data.endswith(b"\n\n"), name


def test_the_digest_file_is_in_the_form_sha256sum_writes_and_checks(generated):
    """`SHA256SUMS` names numpy first and `{digest}  {name}` per table sorted by name; `sha256sum -c` accepts it."""
    text = (generated / "SHA256SUMS").read_text(encoding="utf-8")
    lines = text.splitlines()

    assert text.endswith("\n")
    assert lines[0] == f"# numpy {np.__version__}"
    entries = lines[1:]
    assert [line.split("  ", 1)[1] for line in entries] == list(TABLES)
    assert all(re.fullmatch(r"[0-9a-f]{64}  \S+", line) for line in entries)
    assert [line.split("  ", 1)[0] for line in entries] == [
        hashlib.sha256((generated / name).read_bytes()).hexdigest() for name in TABLES
    ]
    if shutil.which("sha256sum") is not None:
        checked = subprocess.run(
            ["sha256sum", "-c", "SHA256SUMS"], cwd=generated, capture_output=True, text=True, check=False
        )
        assert checked.returncode == 0, checked.stdout + checked.stderr


def test_check_digests_names_every_changed_or_missing_table_in_the_order_of_the_sums(tmp_path):
    """Two changed tables and one absent table are all named, once each, in `SHA256SUMS` order."""
    generator = _generator()
    copy = tmp_path / "fixture"
    generator.write_fixture(copy)
    with (copy / "gauge_rainfall.csv").open("ab") as handle:
        handle.write(b"x")
    with (copy / "radar_rainfall.csv").open("ab") as handle:
        handle.write(b"x")
    (copy / "water_level_6min.csv").unlink()

    assert generator.check_digests(copy) == ["gauge_rainfall.csv", "radar_rainfall.csv", "water_level_6min.csv"]
    assert generator.check_digests(str(copy)) == generator.check_digests(copy)


def test_the_generator_imports_nothing_from_the_tests_and_draws_only_from_a_default_rng():
    """The generator reads no test module and draws every value from `numpy.random.default_rng`."""
    tree = ast.parse(GENERATOR_PATH.read_text(encoding="utf-8"))
    imported = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            imported.extend(alias.name for alias in node.names)
        elif isinstance(node, ast.ImportFrom):
            imported.append(node.module or "")
    attributes = {node.attr for node in ast.walk(tree) if isinstance(node, ast.Attribute)}

    assert not [name for name in imported if name == "tests" or name.startswith("tests.")]
    assert not [name for name in imported if name.split(".")[0] in {"random", "multidriver_swg"}]
    assert "default_rng" in attributes
    assert not attributes & {"seed", "RandomState", "rand", "randn", "random_sample"}


def test_the_licence_line_names_the_licence_identifier_of_the_examples_row():
    """The one line of `LICENCE` contains the identifier the release table states for `examples/`."""
    table = tomllib.loads(TABLE.read_text(encoding="utf-8"))
    rows = [row for row in table["class"] if any(path.startswith("examples/") for path in row["paths"])]
    text = (FIXTURE / "LICENCE").read_text(encoding="utf-8")

    assert len(rows) == 1
    assert text.count("\n") == 1 and text.endswith("\n")
    assert rows[0]["licence"] in text


def test_the_release_table_covers_every_worked_example_file_under_the_toolkit_licence():
    """Every file of the example is matched by the single released row that carries the example's licence."""
    table = tomllib.loads(TABLE.read_text(encoding="utf-8"))
    rows = [row for row in table["class"] if any(path.startswith("examples/") for path in row["paths"])]

    assert len(rows) == 1
    assert rows[0]["system"] == "documentation-and-examples"
    assert rows[0]["state"] == "released"
    assert rows[0]["licence"] == "AGPL-3.0-or-later"
    files = [path for path in EXAMPLES.rglob("*") if path.is_file() and "__pycache__" not in path.parts]
    assert files
    assert all(
        any(fnmatch.fnmatchcase(str(path.relative_to(REPOSITORY)), pattern) for pattern in rows[0]["paths"])
        for path in files
    )


def test_the_history_entry_names_the_generator_the_check_and_the_release_row():
    """The unreleased `### Added` list carries one bullet for the fixture naming its generator, its check and the row."""
    text = (REPOSITORY / "HISTORY.md").read_text(encoding="utf-8")
    unreleased = text.split("## [Unreleased]", 1)[1].split("\n## [", 1)[0]
    added = unreleased.split("### Added", 1)[1].split("\n### ", 1)[0]
    bullets = [
        block for block in re.split(r"\n(?=- )", added) if "examples/worked_example/generate_fixture.py" in block
    ]

    assert len(bullets) == 1
    assert "check_digests" in bullets[0]
    assert "release_state.toml" in bullets[0] and "AGPL-3.0-or-later" in bullets[0]


@pytest.mark.parametrize("name", TABLES)
def test_each_table_holds_more_than_a_header_and_no_blank_cell(generated, name):
    """Every table has data rows and no empty field, so no adaptor reads an absent reading as a value."""
    lines = (generated / name).read_text(encoding="utf-8").splitlines()
    width = len(lines[0].split(","))

    assert len(lines) > 2
    assert all(len(line.split(",")) == width and "" not in line.split(",") for line in lines)
