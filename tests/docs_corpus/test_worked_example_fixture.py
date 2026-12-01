"""Tests of the worked example's input tables: their committed bytes, their digests and their legacy form.

The five tables beside `generate_fixture.py` are the inputs a run of the worked example reads, so each
property is held two ways: regenerating the fixture from its own seed must reproduce the committed
bytes exactly, and every committed table must read back through the observed-record adaptor that
consumes it. A fixture whose bytes drifted from its generator, or whose columns stopped matching its
adaptor, would leave the example unrunnable for a reader of the release while every unit test stayed
green. The release table's row for `examples/` is the third fact: those same bytes are what a release
carries, so the class, its state and its licence are pinned here beside the bytes they describe.

Every test here is NEW CAPABILITY: the fixture is new, so a regression bar has nothing to be red on.
Each docstring names the plausible wrong fixture this test is red under, the consequence that makes
the property required, and the production change that makes the test fail.
"""

from __future__ import annotations

import fnmatch
import hashlib
import importlib.util
import shutil
import tomllib
from pathlib import Path

import pytest

from multidriver_swg.observed_record_assembly.source_inputs import (
    LEGACY_FORMS,
    LegacyProduct,
    read_legacy_product,
)
from multidriver_swg.run_configuration.path_resolver import PathKey

REPOSITORY = Path(__file__).resolve().parents[2]
EXAMPLES = REPOSITORY / "examples" / "worked_example"
FIXTURE = EXAMPLES / "fixture"
TABLE = REPOSITORY / "release_state.toml"
KEY = PathKey.parse("example.worked_example.raw_input")


def _generator():
    """The fixture generator, loaded from its path because `examples/` is a tree no install provides."""
    spec = importlib.util.spec_from_file_location("worked_example_generate_fixture", EXAMPLES / "generate_fixture.py")
    assert spec is not None and spec.loader is not None, "the fixture generator is a module file beside the fixture"
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


GENERATOR = _generator()

# One fixture table per legacy product: its file name, the product its adaptor declares, the value
# columns the adaptor delivers and the name its index carries after the adaptor's own renaming.
TABLES = (
    ("radar_rainfall.csv", LegacyProduct.RADAR_RAINFALL, ["bias_corrected", "rain_mean"], "date_time"),
    ("gridded_rainfall.csv", LegacyProduct.GRIDDED_RAINFALL, ["rain_mean"], "date_time"),
    ("gauge_rainfall.csv", LegacyProduct.GAUGE_RAINFALL, ["HPCP"], "DATE"),
    ("water_level_6min.csv", LegacyProduct.WATER_LEVEL_6MIN, ["waterlevel_ft", "tide_ft", "surge_ft"], "date_time"),
    ("water_level_hourly.csv", LegacyProduct.WATER_LEVEL_HOURLY, ["waterlevel_ft", "tide_ft", "surge_ft"], "date_time"),
)


def _bytes_of(directory: Path) -> dict[str, bytes]:
    """Every file of `directory`, as name -> bytes."""
    return {path.name: path.read_bytes() for path in directory.iterdir() if path.is_file()}


def _copy_of_the_fixture(destination: Path) -> Path:
    """A writable copy of the committed fixture."""
    return Path(shutil.copytree(FIXTURE, destination / "fixture"))


def _example_rows() -> list[dict]:
    """The release table's classes whose paths name `examples/`."""
    table = tomllib.loads(TABLE.read_text(encoding="utf-8"))
    return [row for row in table["class"] if any(path.startswith("examples/") for path in row["paths"])]


def _fixture_paths() -> list[str]:
    """Every committed fixture file as the path a release enumeration records for it."""
    return [f"examples/worked_example/fixture/{path.name}" for path in sorted(FIXTURE.iterdir()) if path.is_file()]


def test_regenerating_the_fixture_reproduces_the_committed_bytes(tmp_path):
    """The generator writes exactly the committed files, byte for byte.

    Class: NEW CAPABILITY -- the fixture is regenerated from its seed.
    Why: the committed tables are the example's inputs, so a generator that no longer produces them
    cannot be used to repair or extend one, and a table edited by hand is bytes no rule derives.
    What kills it: a changed seed, a changed shape, a changed format, a table added to or removed
    from the generator, and a committed table edited without regenerating it.
    Materially different correct implementation: the generator writes its tables through pandas'
    `to_csv` with an explicit float format, and the comparison here is unchanged because it reads
    only the bytes on disk.
    """
    GENERATOR.write_fixture(tmp_path)

    assert _bytes_of(tmp_path) == _bytes_of(FIXTURE)


def test_check_digests_names_no_file_of_the_committed_fixture():
    """The committed bytes are the ones `SHA256SUMS` records, so the check returns nothing.

    Class: NEW CAPABILITY -- the digest check is the fixture's integrity statement.
    Why: the setup step refuses to run on a fixture whose digest check names a file, so a stale
    `SHA256SUMS` would refuse every reader of the example while the tables themselves are fine.
    What kills it: a table edited after the sums were written, and a sums file written over the
    wrong set of names.
    """
    assert GENERATOR.check_digests(FIXTURE) == []


def test_check_digests_names_the_one_file_whose_byte_changed(tmp_path):
    """One added byte in one table is that table's name and nothing else.

    Class: NEW CAPABILITY -- a changed fixture file is detected by its digest.
    Why: the example's inputs decide what a run computes, so a silently edited table would change
    the example with no record of the change anywhere a reader looks.
    What kills it: a check that compares file sizes, modification times or name sets instead of
    digests, and a check that returns every name it reads.
    """
    copy = _copy_of_the_fixture(tmp_path)
    edited = copy / "gridded_rainfall.csv"
    edited.write_bytes(edited.read_bytes() + b"\n")

    assert GENERATOR.check_digests(copy) == ["gridded_rainfall.csv"]


def test_check_digests_names_a_file_the_fixture_no_longer_holds(tmp_path):
    """A table named by the sums and absent from the directory is named, so a missing input is refusal and not silence.

    Class: NEW CAPABILITY -- an absent table is a fixture the example cannot run.
    Why: a check that skipped an absent name would report a complete fixture over four tables, and
    the run would fail later, in a rule, naming a product rather than the file.
    What kills it: a check that hashes only the files the directory happens to hold.
    """
    copy = _copy_of_the_fixture(tmp_path)
    (copy / "water_level_hourly.csv").unlink()

    assert GENERATOR.check_digests(copy) == ["water_level_hourly.csv"]


@pytest.mark.parametrize(("name", "product", "columns", "index_name"), TABLES)
def test_each_fixture_table_reads_through_the_adaptor_of_its_legacy_product(name, product, columns, index_name):
    """Every committed table is delivered by its product's adaptor under that product's declared form.

    Class: NEW CAPABILITY -- the fixture is in the legacy form the adaptors read.
    Why: the reader of the example never sees these tables' columns, so a column renamed or a step
    retimed here would stop the example at its first rule with a refusal about an input file.
    What kills it: a header renamed, a stamp sequence at another step, a water-level file whose
    hourly column names are the six-minute ones, and a gauge table with no marked hour.
    Materially different correct implementation: the tables hold other values drawn from the same
    seed, or other lengths at the same steps, and every assertion here still passes.
    """
    path = FIXTURE / name

    delivered = read_legacy_product(product, path, KEY)

    assert delivered.declaration.step == LEGACY_FORMS[product].step
    assert dict(delivered.declaration.units) == dict(LEGACY_FORMS[product].units)
    assert list(delivered.values.columns) == columns
    assert delivered.values.index.name == index_name
    assert len(delivered.values) > 1
    assert delivered.declaration.identity.version == "sha256:" + hashlib.sha256(path.read_bytes()).hexdigest()


def test_the_gauge_table_carries_one_hour_the_gauge_did_not_measure():
    """The gauge table holds the legacy marker at one hour, and its adaptor delivers that hour as missing.

    Class: NEW CAPABILITY -- the marked hour is part of the fixture's legacy form.
    Why: the marker is the one legacy behaviour the gauge adaptor must be told about, so a fixture
    without it would leave the example's delivery declared as absent rows where the real file
    declares missing values.
    What kills it: the marker dropped from the generator, or the adaptor delivering the marker as a
    depth of 999.99 inches.
    """
    delivered = read_legacy_product(LegacyProduct.GAUGE_RAINFALL, FIXTURE / "gauge_rainfall.csv", KEY)

    readings = delivered.values["HPCP"]
    assert readings.isna().sum() == 1
    assert readings.max() < 1.0


def test_the_fixture_carries_one_licence_line_naming_the_release_licence():
    """`LICENCE` is one line, and the licence it names is the one the release table states for these bytes.

    Class: NEW CAPABILITY -- the fixture's licence statement.
    Why: the fixture ships in a release, so a reader holding the archived bytes must be able to read
    which licence they carry without opening a file that states several.
    What kills it: a second licence line, and a licence line naming another licence than the row.
    """
    text = (FIXTURE / "LICENCE").read_text(encoding="utf-8")
    rows = _example_rows()

    assert text.endswith("\n") and text.count("\n") == 1
    assert text.strip().endswith(rows[0]["licence"] + ".")


def test_the_release_table_declares_the_examples_released_under_the_toolkit_licence():
    """One row names `examples/`, it is declared by the documentation system, and it ships released under the toolkit licence.

    Class: NEW CAPABILITY -- the release state of the example.
    Why: a released class must state the licence the release carries for it, and a class the table
    forgot would let the example ship with no licence statement at all; one path in two classes
    refuses the release outright.
    What kills it: the row dropped, its state set to excluded or estate-resident, its licence
    changed, another system declaring it, and a second row naming a path under the same directory.
    """
    rows = _example_rows()

    assert len(rows) == 1
    assert rows[0]["system"] == "documentation-and-examples"
    assert rows[0]["state"] == "released"
    assert rows[0]["licence"] == "AGPL-3.0-or-later"
    assert all(any(fnmatch.fnmatchcase(path, pattern) for pattern in rows[0]["paths"]) for path in _fixture_paths())
