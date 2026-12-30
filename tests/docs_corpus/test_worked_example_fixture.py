"""Tests of the worked example's generated record: its digests, its tables and their legacy form.

The repository holds the generator, its `SHA256SUMS` and its `LICENCE`; the five record tables are written by the
setup step and checked against those digests.  A new setup in a clean directory must reproduce the same bytes, the
digests must name the `numpy` version the bytes were drawn with, and every table must read back through the
observed-record adaptor that consumes its legacy product.
"""

from __future__ import annotations

import hashlib
import importlib.util
import os
import subprocess
import sys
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
GENERATOR_PATH = EXAMPLES / "generate_fixture.py"
TABLE = REPOSITORY / "release_state.toml"
KEY = PathKey.parse("example.worked_example.raw_input")

TABLES = (
    ("radar_rainfall.csv", LegacyProduct.RADAR_RAINFALL, ["bias_corrected", "rain_mean"], "date_time"),
    ("gridded_rainfall.csv", LegacyProduct.GRIDDED_RAINFALL, ["rain_mean"], "date_time"),
    ("gauge_rainfall.csv", LegacyProduct.GAUGE_RAINFALL, ["HPCP"], "DATE"),
    ("water_level_6min.csv", LegacyProduct.WATER_LEVEL_6MIN, ["waterlevel_ft", "tide_ft", "surge_ft"], "date_time"),
    ("water_level_hourly.csv", LegacyProduct.WATER_LEVEL_HOURLY, ["waterlevel_ft", "tide_ft", "surge_ft"], "date_time"),
)


def _generator():
    spec = importlib.util.spec_from_file_location("worked_example_generate_fixture", GENERATOR_PATH)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


GENERATOR = _generator()


@pytest.fixture(scope="module")
def generated(tmp_path_factory: pytest.TempPathFactory) -> Path:
    """One generated copy of the five tables, their sums and their licence."""
    directory = tmp_path_factory.mktemp("generated")
    GENERATOR.write_fixture(directory)
    return directory


def _bytes_of(directory: Path, names: tuple[str, ...]) -> dict[str, bytes]:
    return {name: (directory / name).read_bytes() for name in names}


def test_two_setups_in_clean_folders_give_the_same_bytes_equal_to_sha256sums(tmp_path):
    """Two setups in clean directories write the same tables, whose digests are the committed SHA256SUMS."""
    names = tuple(name for name, *_ in TABLES)
    destinations = [tmp_path / "first", tmp_path / "second"]
    for destination in destinations:
        environment = dict(os.environ)
        environment.pop("PYTHONPATH", None)
        completed = subprocess.run(
            [sys.executable, str(EXAMPLES / "setup.py"), str(destination)],
            cwd=REPOSITORY,
            env=environment,
            capture_output=True,
            text=True,
            timeout=300,
            check=False,
        )
        assert completed.returncode == 0, completed.stderr

    first = _bytes_of(destinations[0] / "projects" / "example" / "fixture", names)
    second = _bytes_of(destinations[1] / "projects" / "example" / "fixture", names)
    assert first == second
    sums = (FIXTURE / "SHA256SUMS").read_text(encoding="utf-8").splitlines()
    assert sums[0] == f"# numpy {GENERATOR.np.__version__}"
    recorded = {}
    for line in sums[1:]:
        digest, name = line.split("  ", 1)
        recorded[name] = digest
    assert set(recorded) == set(names)
    for name in names:
        assert hashlib.sha256(first[name]).hexdigest() == recorded[name]
    assert (destinations[0] / "projects" / "example" / "fixture" / "LICENCE").read_bytes() == (
        FIXTURE / "LICENCE"
    ).read_bytes()


def test_the_five_tables_leave_the_repository_and_only_the_digests_and_licence_stay():
    """The committed fixture holds the digest file and licence line and none of the five generated tables."""
    names = sorted(path.name for path in FIXTURE.iterdir())

    assert names == ["LICENCE", "SHA256SUMS"]


@pytest.mark.parametrize(("name", "product", "columns", "index_name"), TABLES)
def test_each_generated_table_reads_through_the_adaptor_of_its_legacy_product(
    generated, name, product, columns, index_name
):
    """Every generated table is delivered by its product's adaptor under that product's declared form."""
    path = generated / name

    delivered = read_legacy_product(product, path, KEY)

    assert delivered.declaration.step == LEGACY_FORMS[product].step
    assert dict(delivered.declaration.units) == dict(LEGACY_FORMS[product].units)
    assert list(delivered.values.columns) == columns
    assert delivered.values.index.name == index_name
    assert len(delivered.values) > 1
    assert delivered.declaration.identity.version == "sha256:" + hashlib.sha256(path.read_bytes()).hexdigest()


def test_the_gauge_table_carries_one_hour_the_gauge_did_not_measure(generated):
    """The gauge table holds the legacy marker at one dry hour, and its adaptor delivers that hour as missing."""
    delivered = read_legacy_product(LegacyProduct.GAUGE_RAINFALL, generated / "gauge_rainfall.csv", KEY)

    readings = delivered.values["HPCP"]
    assert readings.isna().sum() == 1
    assert readings.max() < 1.0


def test_check_digests_names_a_changed_or_missing_table(generated, tmp_path):
    """A changed table and an absent table are each named, so setup refuses a fixture whose bytes moved."""
    import shutil

    copy = Path(shutil.copytree(generated, tmp_path / "fixture"))
    (copy / "gridded_rainfall.csv").write_bytes((copy / "gridded_rainfall.csv").read_bytes() + b"\n")
    (copy / "water_level_hourly.csv").unlink()

    assert GENERATOR.check_digests(copy) == ["gridded_rainfall.csv", "water_level_hourly.csv"]


def test_the_licence_line_names_the_licence_identifier_of_the_examples_row():
    """The one line of `LICENCE` contains the identifier the release table states for `examples/`."""
    table = tomllib.loads(TABLE.read_text(encoding="utf-8"))
    rows = [row for row in table["class"] if any(path.startswith("examples/") for path in row["paths"])]
    text = (FIXTURE / "LICENCE").read_text(encoding="utf-8")

    assert len(rows) == 1
    assert text.count("\n") == 1 and text.endswith("\n")
    assert rows[0]["licence"] in text
