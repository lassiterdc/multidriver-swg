"""Reviewer tests of the worked example's fixture: the generator as a script, its digests and its release row.

The tests beside the generator drive it as an imported module. These tests hold what a reader of a clone
meets instead: the generator run as a script from another directory with no project environment, the
digest file read by the tool that wrote its form, the generator's one source of randomness, the bytes
a source archive of the commit carries, and the release comparison run over those bytes.
"""

from __future__ import annotations

import ast
import hashlib
import importlib.util
import json
import os
import re
import shutil
import subprocess
import sys
import tarfile
import tomllib
from pathlib import Path

import pytest

REPOSITORY = Path(__file__).resolve().parents[2]
EXAMPLES = REPOSITORY / "examples" / "worked_example"
FIXTURE = EXAMPLES / "fixture"
GENERATOR_PATH = EXAMPLES / "generate_fixture.py"
COMPARISON = REPOSITORY / "scripts" / "compare_release_state.py"
TABLE = REPOSITORY / "release_state.toml"

TABLES = (
    "gauge_rainfall.csv",
    "gridded_rainfall.csv",
    "radar_rainfall.csv",
    "water_level_6min.csv",
    "water_level_hourly.csv",
)


def _generator():
    """The generator, loaded from its path."""
    spec = importlib.util.spec_from_file_location("review_generate_fixture", GENERATOR_PATH)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _bytes_of(directory: Path) -> dict[str, bytes]:
    return {path.name: path.read_bytes() for path in directory.iterdir() if path.is_file()}


def test_the_generator_run_as_a_script_elsewhere_reproduces_the_committed_bytes(tmp_path):
    """A reader's `python examples/worked_example/generate_fixture.py {directory}` writes the committed fixture.

    Why: the reader holds a clone and may hold no installed toolkit, so a script that only works as an
    import under the test suite's path leaves the regeneration the example advertises unrunnable.
    What kills it: an import of the toolkit or of a sibling test module that the bare interpreter cannot
    resolve, a default directory that depends on the working directory, and a changed byte on the script path.
    """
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
    assert _bytes_of(destination) == _bytes_of(FIXTURE)
    printed = {Path(line).name for line in result.stdout.splitlines() if line.strip()}
    assert printed == set(_bytes_of(FIXTURE))


def test_the_fixture_directory_holds_the_five_tables_their_sums_and_their_licence_and_nothing_else():
    """The committed fixture is seven files, so the setup step copies nothing it did not check.

    Why: the digest file names the five tables only, so any further file beside them is copied and run
    unaccounted for.
    What kills it: a stray cache directory, a sixth table the sums omit, and a table the sums name that is absent.
    """
    names = sorted(path.name for path in FIXTURE.iterdir())

    assert names == sorted([*TABLES, "LICENCE", "SHA256SUMS"])
    assert all(path.is_file() for path in FIXTURE.iterdir())


def test_the_tables_carry_unix_line_endings_and_a_closing_newline():
    """Every table ends each row with one line feed and no carriage return.

    Why: the digests are over bytes, and a table written with another line ending is a table another
    platform's regeneration cannot reproduce.
    What kills it: a generator that leaves the csv module's default carriage-return line terminator.
    """
    for name in TABLES:
        data = (FIXTURE / name).read_bytes()
        assert b"\r" not in data, name
        assert data.endswith(b"\n") and not data.endswith(b"\n\n"), name


def test_the_digest_file_is_in_the_form_sha256sum_writes_and_checks():
    """`SHA256SUMS` is `{digest}  {name}` per table, sorted by name, and `sha256sum -c` accepts it.

    Why: the file is named in the form of the system tool so a reader can verify the example without
    the toolkit, and a digest in another form would be accepted by the toolkit's check and refused there.
    What kills it: a single-space separator, an upper-case digest, an unsorted list and a missing closing newline.
    """
    text = (FIXTURE / "SHA256SUMS").read_text(encoding="utf-8")
    lines = text.splitlines()

    assert text.endswith("\n")
    assert [line.split("  ", 1)[1] for line in lines] == list(TABLES)
    assert all(re.fullmatch(r"[0-9a-f]{64}  \S+", line) for line in lines)
    assert [line.split("  ", 1)[0] for line in lines] == [
        hashlib.sha256((FIXTURE / name).read_bytes()).hexdigest() for name in TABLES
    ]
    if shutil.which("sha256sum") is not None:
        checked = subprocess.run(
            ["sha256sum", "-c", "SHA256SUMS"], cwd=FIXTURE, capture_output=True, text=True, check=False
        )
        assert checked.returncode == 0, checked.stdout + checked.stderr


def test_check_digests_names_every_changed_or_missing_table_in_the_order_of_the_sums(tmp_path):
    """Two changed tables and one absent table are all named, once each, in `SHA256SUMS` order.

    Why: the setup step refuses on this answer and names what it returns, so an answer that stops at
    the first file leaves a reader to repair a fixture one refusal at a time.
    What kills it: a check that returns on the first difference, one that sorts differently from the file,
    and one that names an unchanged table.
    """
    generator = _generator()
    copy = shutil.copytree(FIXTURE, tmp_path / "fixture")
    with (copy / "gauge_rainfall.csv").open("ab") as handle:
        handle.write(b"x")
    with (copy / "radar_rainfall.csv").open("ab") as handle:
        handle.write(b"x")
    (copy / "water_level_6min.csv").unlink()

    assert generator.check_digests(copy) == ["gauge_rainfall.csv", "radar_rainfall.csv", "water_level_6min.csv"]
    assert generator.check_digests(str(copy)) == generator.check_digests(copy)


def test_the_generator_imports_nothing_from_the_tests_and_draws_only_from_a_default_rng():
    """The generator reads no test module and draws every value from `numpy.random.default_rng`.

    Why: the example ships to readers who hold no `tests/` tree, and the committed bytes are reproducible
    only while one seeded generator is their sole source of values.
    What kills it: an import from `tests`, a use of the `random` module, and a legacy `numpy.random.seed` or `RandomState`.
    """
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
    """The one line of `LICENCE` contains the identifier the release table states for `examples/`.

    Why: a reader of the archived release reads the licence of the bytes from this line, and a line
    that names a different or no identifier contradicts the table the release is checked against.
    What kills it: a line naming another licence and a line that names none.
    """
    table = tomllib.loads(TABLE.read_text(encoding="utf-8"))
    rows = [row for row in table["class"] if any(path.startswith("examples/") for path in row["paths"])]
    text = (FIXTURE / "LICENCE").read_text(encoding="utf-8")

    assert len(rows) == 1
    assert text.count("\n") == 1 and text.endswith("\n")
    assert rows[0]["licence"] in text


def test_the_source_archive_carries_the_example_and_the_comparison_conforms_over_it(tmp_path):
    """Every committed example file is an entry of `git archive`, and the real table classifies each one released once.

    Why: the example is declared released so a reader of the archived release can run it, and an
    export-ignore line, or a second class naming a path beneath `examples/`, would refuse or empty that.
    What kills it: an export-ignore line reaching `examples/`, a row whose paths do not reach a fixture
    file, and a second class that names a path under the directory.
    """
    archive = subprocess.run(
        ["git", "archive", "--format=tar", "HEAD", "examples"],
        cwd=REPOSITORY,
        capture_output=True,
        check=False,
    )
    assert archive.returncode == 0, archive.stderr.decode()
    import io

    with tarfile.open(fileobj=io.BytesIO(archive.stdout)) as tar:
        members = sorted(member.name for member in tar.getmembers() if member.isfile())
    expected = sorted(
        f"examples/worked_example/{relative}"
        for relative in ["generate_fixture.py", *(f"fixture/{name}" for name in [*TABLES, "LICENCE", "SHA256SUMS"])]
    )
    assert [name for name in members if name in expected] == expected

    entries = [
        {"set": "source-archive", "path": name, "sha256": hashlib.sha256(name.encode()).hexdigest(), "size": 1}
        for name in members
    ]
    enumeration = tmp_path / "enumeration.json"
    enumeration.write_text(json.dumps({"schema": 1, "entries": entries}), encoding="utf-8")
    result = subprocess.run(
        [sys.executable, str(COMPARISON), "--enumeration", str(enumeration), "--table", str(TABLE)],
        capture_output=True,
        text=True,
        check=False,
    )

    assert result.returncode == 0, result.stdout + result.stderr
    assert "refused:" not in result.stdout
    assert "conforms" in result.stdout


def test_the_history_entry_names_the_generator_the_check_and_the_release_row():
    """The unreleased `### Added` list carries one bullet for the fixture naming its generator, its check and the row.

    Why: the change history is where a reader of a release learns the example's inputs exist, and a bullet
    that omits the digest check or the release state leaves two of the change's three effects unrecorded.
    What kills it: no bullet, a bullet naming only the tables, and a bullet filed under another heading.
    """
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
def test_each_table_holds_more_than_a_header_and_no_blank_cell(name):
    """Every table has data rows and no empty field, so no adaptor reads an absent reading as a value.

    Why: an empty field in a legacy file reads as a missing hour, which the example would then fill or drop.
    What kills it: a header-only table and a row with an empty field.
    """
    lines = (FIXTURE / name).read_text(encoding="utf-8").splitlines()
    width = len(lines[0].split(","))

    assert len(lines) > 2
    assert all(len(line.split(",")) == width and "" not in line.split(",") for line in lines)
