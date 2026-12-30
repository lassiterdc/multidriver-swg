#!/usr/bin/env python3
"""Write the worked example's multi-year record tables, their digests and their licence line.

The example runs on a clone that holds no estuary data, so its five input tables are generated from a fixed seed and
one stream per table by the step that prepares it.  The record spans complete calendar years and holds rain-only,
surge-only and combined events by construction, each far enough apart to be an independent event.  Every table is in
the legacy form the observed-record adaptor for that product reads and describes the same record.

    python examples/worked_example/generate_fixture.py [directory]

`directory` defaults to `fixture/` beside this file.  Beside the five tables it writes `SHA256SUMS`, whose first line
names the `numpy` version the bytes were drawn with, and `LICENCE`, the one line stating the licence the bytes carry.
"""

from __future__ import annotations

import argparse
import hashlib
import sys
from datetime import datetime, timedelta
from pathlib import Path
from typing import Final

import numpy as np

# The one seed every table is derived from.  Table `i` draws from its own stream, `(SEED, i)`, so a table's bytes do
# not move when a later table's shape changes.
SEED: Final = 20150601

# The first stamp of the record and the number of complete calendar years it covers.  The record is the smallest
# number of years at which every row accepts it: each event class holds two events a year, enough for the marginal
# fits, the dependence fit, the return-period fit and the donor search, and every record year is fitted.
START: Final = datetime(2015, 1, 1)
YEAR_COUNT: Final = 8

SUMS_NAME: Final = "SHA256SUMS"
LICENCE_NAME: Final = "LICENCE"
NUMPY_PREFIX: Final = "# numpy "
LICENCE_STATEMENT: Final = "The fixture files in this directory carry the licence AGPL-3.0-or-later."

FIXTURE_DIRECTORY: Final = Path(__file__).resolve().with_name("fixture")

# The calendar of one record year, as (day of year, hour of day, length in hours) for each kind of event.  Rain-only
# events carry a rain burst and a small surge bump below the surge threshold; surge-only events carry a surge burst and
# a small rain pulse below the rain threshold; combined events carry both bursts overlapping.
RAIN_ONLY: Final = ((20, 0, 24), (170, 0, 24))
SURGE_ONLY: Final = ((75, 0, 12), (220, 0, 12))
COMBINED: Final = ((120, 0, 24), (275, 0, 24))

# The configured thresholds the record is built to clear: a 24-hour rain depth of 40 mm and a surge peak of 2 ft.
RAIN_THRESHOLD_MM: Final = 40.0
SURGE_THRESHOLD_FT: Final = 2.0


def _year_starts() -> list[datetime]:
    """The first instant of each record year, and the instant after the last year."""
    return [datetime(START.year + index, 1, 1) for index in range(YEAR_COUNT + 1)]


def _hour_grid() -> np.ndarray:
    """Every hour of the record as naive `datetime64[h]` stamps."""
    stamp = np.datetime64(START, "h")
    stop = np.datetime64(_year_starts()[-1], "h")
    return np.arange(stamp, stop, np.timedelta64(1, "h"))


def _hour_index(day_of_year: int, hour: int, year: int) -> int:
    """The record hour index of `day_of_year` (one-based) and `hour` in record year `year`."""
    instant = datetime(START.year + year, 1, 1) + timedelta(days=day_of_year - 1, hours=hour)
    return int((instant - START).total_seconds() // 3600)


def _rain_depth(kind: int, year: int, slot: int) -> float:
    """The 24-hour rain depth of one constructed event, in millimetres, above the rain threshold."""
    base = 46.0 if kind == 0 else 52.0
    return base + 2.8 * year + 1.3 * ((year * 3 + slot * 5) % 4) + 0.7 * slot


def _surge_peak(kind: int, year: int, slot: int) -> float:
    """The surge peak of one constructed event, in feet, above the surge threshold."""
    base = 2.55 if kind == 0 else 2.95
    return base + 0.22 * year + 0.09 * ((year * 2 + slot * 3) % 4) + 0.05 * slot


def _small_rain(year: int, slot: int) -> float:
    """The sub-threshold 24-hour rain depth of a surge-only event, in millimetres."""
    return 1.0 + 0.15 * year + 0.1 * ((year + slot) % 3)


def _small_surge(year: int, slot: int) -> float:
    """The sub-threshold surge peak of a rain-only event, in feet."""
    return 0.22 + 0.06 * year + 0.05 * ((year * 2 + slot) % 3)


def _schedule() -> tuple[np.ndarray, np.ndarray, np.ndarray]:
    """The hourly rain rate (mm/h), surge (ft) and predicted tide (ft) of the complete record."""
    hours = _hour_grid()
    rain = np.zeros(len(hours), dtype=float)
    surge = np.zeros(len(hours), dtype=float)
    for year in range(YEAR_COUNT):
        for slot, (day, hour, length) in enumerate(RAIN_ONLY):
            start = _hour_index(day, hour, year)
            depth = _rain_depth(0, year, slot)
            rain[start : start + length] = depth / length
            surge[start + 6 : start + 18] = _small_surge(year, slot)
        for slot, (day, hour, length) in enumerate(SURGE_ONLY):
            start = _hour_index(day, hour, year)
            surge[start : start + length] = _surge_peak(0, year, slot)
            rain[start : start + length] = _small_rain(year, slot) / length
        for slot, (day, hour, length) in enumerate(COMBINED):
            start = _hour_index(day, hour, year)
            depth = _rain_depth(1, year, slot)
            rain[start : start + length] = depth / 24.0
            surge[start + 6 : start + 18] = _surge_peak(1, year, slot)
    position = np.arange(len(hours), dtype=float)
    tide = 2.0 + 1.2 * np.sin(2.0 * np.pi * position / 12.42) + 0.25 * np.sin(2.0 * np.pi * position / 25.0)
    return rain, surge, tide


def _stamp_text(stamps: np.ndarray, unit: str) -> np.ndarray:
    """`stamps` as `YYYY-MM-DD HH:MM:SS` text."""
    text = np.datetime_as_string(stamps, unit=unit)
    return np.char.add(np.char.replace(text, "T", " "), ":00" if unit == "m" else ":00:00")


def _format(values: np.ndarray, digits: int) -> np.ndarray:
    """`values` as fixed-decimal text with `digits` places."""
    return np.char.mod(f"%.{digits}f", np.asarray(values, dtype=float))


def _write_lines(path: Path, header: list[str], lines: np.ndarray) -> None:
    """Write `header` and `lines` into `path` as comma-separated text with one `\\n` per row."""
    with path.open("w", encoding="utf-8", newline="") as handle:
        handle.write(",".join(header) + "\n")
        chunk_size = 200_000
        for start in range(0, len(lines), chunk_size):
            handle.write("\n".join(lines[start : start + chunk_size].tolist()))
            handle.write("\n")


def _join(columns: list[np.ndarray]) -> np.ndarray:
    """Join the formatted column arrays with commas, keeping one string per row."""
    lines = columns[0]
    for column in columns[1:]:
        lines = np.char.add(np.char.add(lines, ","), column)
    return lines


def _radar_rainfall(
    rng: np.random.Generator, rain: np.ndarray, surge: np.ndarray, tide: np.ndarray
) -> tuple[str, list[str], np.ndarray]:
    """The five-minute radar rainfall table: the record's rain rate and its bias-correction status."""
    stamps = np.arange(np.datetime64(START, "m"), np.datetime64(_year_starts()[-1], "m"), np.timedelta64(5, "m"))
    rates = np.repeat(rain, 12)
    bias = np.round(1.0 + rng.uniform(-0.05, 0.05, size=len(rates)), 3)
    lines = _join([_stamp_text(stamps, "m"), _format(bias, 3), _format(rates, 3)])
    return "radar_rainfall.csv", ["time", "bias_corrected", "rain_mean"], lines


def _gridded_rainfall(
    rng: np.random.Generator, rain: np.ndarray, surge: np.ndarray, tide: np.ndarray
) -> tuple[str, list[str], np.ndarray]:
    """The hourly gridded rainfall table: the record's rain rate."""
    del rng
    stamps = _hour_grid()
    lines = _join([_stamp_text(stamps, "h"), _format(rain, 3)])
    return "gridded_rainfall.csv", ["time", "rain_mean"], lines


def _gauge_rainfall(
    rng: np.random.Generator, rain: np.ndarray, surge: np.ndarray, tide: np.ndarray
) -> tuple[str, list[str], np.ndarray]:
    """The hourly gauge rainfall table in inches and local standard time, with one marked dry hour."""
    del rng
    stamps = _hour_grid() - np.timedelta64(5, "h")
    inches = rain / 25.4
    marked = _hour_index(320, 5, 0) if YEAR_COUNT > 0 else -1
    if 0 <= marked < len(inches):
        inches = inches.copy()
        inches[marked] = 999.99
    lines = _join([_stamp_text(stamps, "h"), _format(inches, 6)])
    return "gauge_rainfall.csv", ["DATE", "HPCP"], lines


def _water_level_6min(
    rng: np.random.Generator, rain: np.ndarray, surge: np.ndarray, tide: np.ndarray
) -> tuple[str, list[str], np.ndarray]:
    """The six-minute water-level table: level, tide and surge in feet, constant within each hour."""
    del rng
    stamps = np.arange(np.datetime64(START, "m"), np.datetime64(_year_starts()[-1], "m"), np.timedelta64(6, "m"))
    level = np.repeat(tide + surge, 10)
    tide_values = np.repeat(tide, 10)
    surge_values = np.repeat(surge, 10)
    lines = _join(
        [
            _stamp_text(stamps, "m"),
            _format(level, 3),
            _format(tide_values, 3),
            _format(surge_values, 3),
        ]
    )
    return "water_level_6min.csv", ["date_time", "waterlevel_ft", "tide_ft", "surge_ft"], lines


def _water_level_hourly(
    rng: np.random.Generator, rain: np.ndarray, surge: np.ndarray, tide: np.ndarray
) -> tuple[str, list[str], np.ndarray]:
    """The hourly water-level table: level, tide and surge in feet."""
    del rng
    stamps = _hour_grid()
    lines = _join(
        [
            _stamp_text(stamps, "h"),
            _format(tide + surge, 3),
            _format(tide, 3),
            _format(surge, 3),
        ]
    )
    return "water_level_hourly.csv", ["date_time", "waterlevel_ft_hrly", "tide_ft", "surge_ft_hrly"], lines


def digest_of(path: Path) -> str:
    """The sha256 of `path`'s bytes, in lower-case hexadecimal."""
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def _write_sums(directory: Path, names: list[str]) -> Path:
    """Write `SHA256SUMS` over `names`, with the numpy version first and one digest line per table sorted by name."""
    path = directory / SUMS_NAME
    lines = [f"{NUMPY_PREFIX}{np.__version__}\n"]
    lines.extend(f"{digest_of(directory / name)}  {name}\n" for name in sorted(names))
    path.write_text("".join(lines), encoding="utf-8")
    return path


def _sums_entries(sums: Path) -> list[tuple[str, str]]:
    """Every table `sums` names with its recorded digest, as (name, digest) in file order."""
    entries: list[tuple[str, str]] = []
    for number, line in enumerate(sums.read_text(encoding="utf-8").splitlines(), start=1):
        if not line.strip() or line.startswith("#"):
            continue
        fields = line.split(maxsplit=1)
        if len(fields) != 2:
            raise ValueError(f"{sums}: line {number} names no file")
        entries.append((fields[1].strip().lstrip("*"), fields[0]))
    return entries


def numpy_version_in(sums: Path) -> str | None:
    """The `numpy` version the first line of `sums` names, or `None` when it names none."""
    first = sums.read_text(encoding="utf-8").splitlines()[0] if sums.is_file() else ""
    return first.removeprefix(NUMPY_PREFIX).strip() if first.startswith(NUMPY_PREFIX) else None


def _write_tables(directory: Path) -> list[Path]:
    """Write the five record tables into `directory` and return their paths in builder order."""
    target = Path(directory)
    target.mkdir(parents=True, exist_ok=True)
    rain, surge, tide = _schedule()
    written: list[Path] = []
    for index, (name, builder) in enumerate(
        (
            ("radar_rainfall.csv", _radar_rainfall),
            ("gridded_rainfall.csv", _gridded_rainfall),
            ("gauge_rainfall.csv", _gauge_rainfall),
            ("water_level_6min.csv", _water_level_6min),
            ("water_level_hourly.csv", _water_level_hourly),
        )
    ):
        rng = np.random.default_rng((SEED, index))
        table_name, header, lines = builder(rng, rain, surge, tide)
        if table_name != name:
            raise AssertionError(f"builder for {name!r} returned {table_name!r}")
        path = target / name
        _write_lines(path, header, lines)
        written.append(path)
    return written


def write_tables(directory: Path) -> list[Path]:
    """Write the five tables into `directory` and return their paths."""
    return _write_tables(directory)


def write_fixture(directory: Path) -> list[Path]:
    """Write the five tables, `SHA256SUMS` and `LICENCE` into `directory`, and return every path written."""
    target = Path(directory)
    written = _write_tables(target)
    written.append(_write_sums(target, [path.name for path in written]))
    licence = target / LICENCE_NAME
    licence.write_text(LICENCE_STATEMENT + "\n", encoding="utf-8")
    written.append(licence)
    return written


def check_digests(fixture_directory: Path, sums_path: Path | None = None) -> list[str]:
    """Every file the sums name whose bytes differ from the digest recorded, or that is absent, in sums order."""
    directory = Path(fixture_directory)
    sums = directory / SUMS_NAME if sums_path is None else Path(sums_path)
    differing: list[str] = []
    for name, digest in _sums_entries(sums):
        path = directory / name
        if not path.is_file() or digest_of(path) != digest:
            differing.append(name)
    return differing


def _parse_arguments(argv: list[str] | None) -> argparse.Namespace:
    """The directory to write, defaulting to the fixture beside this file."""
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
