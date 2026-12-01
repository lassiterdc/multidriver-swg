#!/usr/bin/env python3
"""Write the worked example's input tables, their digests and their licence line.

The example runs on a clone that holds no estuary data, so its five input tables are committed beside
the step that prepares it: short stretches of synthetic rain and water level, each in the legacy form
the observed-record adaptor for that product reads, and each regenerated from a fixed seed so the
committed bytes are reproducible.

    python examples/worked_example/generate_fixture.py [directory]

`directory` defaults to `fixture/` beside this file, which is where the committed copy lives. Beside
the tables it writes `SHA256SUMS` — one digest per table, in the form `sha256sum` writes — and
`LICENCE`, the one line stating the licence the bytes carry.
"""

from __future__ import annotations

import argparse
import csv
import hashlib
import sys
from collections.abc import Callable
from datetime import datetime, timedelta
from pathlib import Path
from typing import Final

import numpy as np

# The one seed every table is derived from. Table `i` draws from its own stream, `(SEED, i)`, so a
# table's bytes do not move when a later table's shape changes.
SEED: Final = 20150601

# The first stamp of every table, so all five describe the same short window.
START: Final = datetime(2015, 6, 1)

SUMS_NAME: Final = "SHA256SUMS"
LICENCE_NAME: Final = "LICENCE"
LICENCE_STATEMENT: Final = "The fixture files in this directory carry the licence AGPL-3.0-or-later."

FIXTURE_DIRECTORY: Final = Path(__file__).resolve().with_name("fixture")

# One table: its file name, its header row and its data rows, all as the text a legacy file holds.
Table = tuple[str, list[str], list[list[str]]]
Builder = Callable[[np.random.Generator], Table]


def _stamps(count: int, step: timedelta) -> list[str]:
    """`count` stamps at `step` from `START`, as the text a legacy file holds."""
    return [(START + index * step).strftime("%Y-%m-%d %H:%M:%S") for index in range(count)]


def _text(value: float) -> str:
    """One reading as the text a legacy file holds, at three decimal places so no float repr reaches the bytes."""
    return f"{value:.3f}"


def _radar_rainfall(rng: np.random.Generator) -> Table:
    """Three hours of radar rainfall at a five-minute step: a mean rate in mm/h and its bias flag."""
    stamps = _stamps(36, timedelta(minutes=5))
    rate = np.round(rng.gamma(shape=0.6, scale=4.0, size=len(stamps)), 3)
    bias = np.round(rate * 1.1, 3)
    rows = [[stamp, _text(flag), _text(value)] for stamp, flag, value in zip(stamps, bias, rate, strict=True)]
    return "radar_rainfall.csv", ["time", "bias_corrected", "rain_mean"], rows


def _gridded_rainfall(rng: np.random.Generator) -> Table:
    """A day of hourly reanalysis rainfall: one mean rate in mm/h, indexed by its stamp."""
    stamps = _stamps(24, timedelta(hours=1))
    rate = np.round(rng.gamma(shape=0.6, scale=4.0, size=len(stamps)), 3)
    rows = [[stamp, _text(value)] for stamp, value in zip(stamps, rate, strict=True)]
    return "gridded_rainfall.csv", ["time", "rain_mean"], rows


def _gauge_rainfall(rng: np.random.Generator) -> Table:
    """A day of hourly gauge rainfall in inches, with one hour the gauge did not measure marked 999.99."""
    stamps = _stamps(24, timedelta(hours=1))
    depth = np.round(rng.uniform(0.0, 0.3, size=len(stamps)), 2)
    readings = [_text(value) for value in depth]
    readings[5] = "999.99"
    rows = [[stamp, reading] for stamp, reading in zip(stamps, readings, strict=True)]
    return "gauge_rainfall.csv", ["DATE", "HPCP"], rows


def _water_level_6min(rng: np.random.Generator) -> Table:
    """Three hours of water level at a six-minute step: level, tide and surge in feet."""
    stamps = _stamps(30, timedelta(minutes=6))
    tide = np.round(2.0 * np.sin(np.arange(len(stamps)) / 9.0), 3)
    surge = np.round(rng.normal(0.3, 0.2, size=len(stamps)), 3)
    rows = [
        [stamp, _text(level), _text(tide_value), _text(surge_value)]
        for stamp, level, tide_value, surge_value in zip(stamps, tide + surge, tide, surge, strict=True)
    ]
    return "water_level_6min.csv", ["date_time", "waterlevel_ft", "tide_ft", "surge_ft"], rows


def _water_level_hourly(rng: np.random.Generator) -> Table:
    """A day of hourly water level, under the two hourly column names the legacy file carries."""
    stamps = _stamps(24, timedelta(hours=1))
    tide = np.round(2.0 * np.sin(np.arange(len(stamps)) / 1.5), 3)
    surge = np.round(rng.normal(0.3, 0.2, size=len(stamps)), 3)
    rows = [
        [stamp, _text(level), _text(tide_value), _text(surge_value)]
        for stamp, level, tide_value, surge_value in zip(stamps, tide + surge, tide, surge, strict=True)
    ]
    return "water_level_hourly.csv", ["date_time", "waterlevel_ft_hrly", "tide_ft", "surge_ft_hrly"], rows


# The five tables, in the order they are written, one per legacy product an observed-record adaptor reads.
BUILDERS: Final[tuple[Builder, ...]] = (
    _radar_rainfall,
    _gridded_rainfall,
    _gauge_rainfall,
    _water_level_6min,
    _water_level_hourly,
)


def _write_table(directory: Path, table: Table) -> Path:
    """Write one table into `directory` as comma-separated text with one `\\n` per row."""
    name, header, rows = table
    path = directory / name
    with path.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.writer(handle, lineterminator="\n")
        writer.writerow(header)
        writer.writerows(rows)
    return path


def digest_of(path: Path) -> str:
    """The sha256 of `path`'s bytes, in lower-case hexadecimal."""
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def _write_sums(directory: Path, names: list[str]) -> Path:
    """Write `SHA256SUMS` over `names`, one `{digest}  {name}` line per table in file-name order."""
    path = directory / SUMS_NAME
    lines = [f"{digest_of(directory / name)}  {name}\n" for name in sorted(names)]
    path.write_text("".join(lines), encoding="utf-8")
    return path


def _sums_entries(sums: Path) -> list[tuple[str, str]]:
    """Every file `sums` names with its recorded digest, as (name, digest) in file order."""
    entries: list[tuple[str, str]] = []
    for number, line in enumerate(sums.read_text(encoding="utf-8").splitlines(), start=1):
        if not line.strip():
            continue
        fields = line.split(maxsplit=1)
        if len(fields) != 2:
            raise ValueError(f"{sums}: line {number} names no file")
        entries.append((fields[1].strip().lstrip("*"), fields[0]))
    return entries


def write_fixture(directory: Path) -> list[Path]:
    """Write the five tables, `SHA256SUMS` and `LICENCE` into `directory`, and return every path written."""
    target = Path(directory)
    target.mkdir(parents=True, exist_ok=True)
    tables = [builder(np.random.default_rng((SEED, index))) for index, builder in enumerate(BUILDERS)]
    written = [_write_table(target, table) for table in tables]
    written.append(_write_sums(target, [path.name for path in written]))
    licence = target / LICENCE_NAME
    licence.write_text(LICENCE_STATEMENT + "\n", encoding="utf-8")
    written.append(licence)
    return written


def check_digests(fixture_directory: Path) -> list[str]:
    """Every file the directory's `SHA256SUMS` names whose bytes differ from the digest it records.

    A file the sums name but the directory does not hold is one whose digest differs, so it is named
    here too: a fixture with a missing table cannot be run, and the caller refuses on this answer.
    The names are returned in `SHA256SUMS` order, and an empty list means every table is the one the
    generator writes.
    """
    directory = Path(fixture_directory)
    sums = directory / SUMS_NAME
    differing: list[str] = []
    for name, digest in _sums_entries(sums):
        path = directory / name
        if not path.is_file() or digest_of(path) != digest:
            differing.append(name)
    return differing


def _parse_arguments(argv: list[str] | None) -> argparse.Namespace:
    """The directory to write, defaulting to the committed fixture beside this file."""
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument(
        "directory",
        nargs="?",
        type=Path,
        default=FIXTURE_DIRECTORY,
        help="the directory to write the fixture into (default: fixture/ beside this file)",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    """Write the fixture into the directory named on the command line, printing every path written."""
    arguments = _parse_arguments(argv)
    for path in write_fixture(arguments.directory):
        print(path)
    return 0


if __name__ == "__main__":
    sys.exit(main())
