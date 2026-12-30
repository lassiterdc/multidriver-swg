"""The predicted-tide record `observed_tide.json`: the one writer and one reader of its series.

The file holds one series on the record's step, in the series form the pre-selection document states:
`{start, step, unit, values}`, where `start` is an ISO naive-UTC timestamp, `step` a positive fixed pandas offset
string, `unit` the water-level product's unit (`ft`) and `values` one finite number or null per step of the regular
grid, null being a step no water-level product states a tide for. The document around the series is
`{"schema": 1, "tide": {start, step, unit, values}}`.

`write_observed_tide` writes the document with two-space indents, no NaN or infinity and one trailing newline;
`read_observed_tide` reads it back as the same `SeriesDocument`, refusing an unreadable file, a schema other than 1, a
document with no `tide` object and a series field the series constructor refuses, each naming the file or field at
fault. Nothing here draws a random number.
"""

from __future__ import annotations

import json
from collections.abc import Mapping
from pathlib import Path

import pandas as pd

from multidriver_swg.combined_event_identification.source_documents import SeriesDocument

__all__ = [
    "OBSERVED_TIDE_SCHEMA",
    "ObservedTideError",
    "read_observed_tide",
    "write_observed_tide",
]

OBSERVED_TIDE_SCHEMA = 1
"""The schema version of `observed_tide.json`."""


class ObservedTideError(ValueError):
    """A `observed_tide.json` file or value the reader or writer cannot honour, naming the field at fault."""


def write_observed_tide(path: str | Path, tide: SeriesDocument) -> None:
    """Write `tide` as `observed_tide.json` at `path`."""
    if not isinstance(tide, SeriesDocument):
        raise ObservedTideError(
            f"observed tide is {tide!r}, a {type(tide).__name__}: it is a SeriesDocument holding one regular series"
        )
    payload = {
        "schema": OBSERVED_TIDE_SCHEMA,
        "tide": {
            "start": tide.start.isoformat(),
            "step": _step_text(tide.step),
            "unit": tide.unit,
            "values": list(tide.values),
        },
    }
    target = Path(path)
    try:
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(json.dumps(payload, indent=2, allow_nan=False) + "\n", encoding="utf-8")
    except OSError as error:
        raise ObservedTideError(f"observed tide file {str(path)!r} cannot be written: {error}") from error


def read_observed_tide(path: str | Path) -> SeriesDocument:
    """Read `observed_tide.json` at `path` as one frozen `SeriesDocument`."""
    location = str(path)
    try:
        document = json.loads(Path(path).read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError, json.JSONDecodeError) as error:
        raise ObservedTideError(f"observed tide {location!r} cannot be read as JSON: {error}") from error
    if not isinstance(document, Mapping):
        raise ObservedTideError(f"observed tide {location!r} is {document!r}: it is one JSON object")
    schema = document.get("schema")
    if isinstance(schema, bool) or schema != OBSERVED_TIDE_SCHEMA:
        raise ObservedTideError(
            f"observed tide {location!r} schema is {schema!r}: the document is schema {OBSERVED_TIDE_SCHEMA}"
        )
    if "tide" not in document:
        raise ObservedTideError(f"observed tide {location!r} holds no 'tide' field: every document states the series")
    series = document["tide"]
    if not isinstance(series, Mapping):
        raise ObservedTideError(
            f"observed tide {location!r} field 'tide' is {series!r}: it is an object with 'start', 'step', 'unit' and "
            "'values'"
        )
    missing = [name for name in ("start", "step", "unit", "values") if name not in series]
    if missing:
        raise ObservedTideError(
            f"observed tide {location!r} field 'tide' misses {missing}: it states 'start', 'step', 'unit' and 'values'"
        )
    try:
        return SeriesDocument(
            start=series["start"],
            step=series["step"],
            unit=series["unit"],
            values=series["values"],
        )
    except (TypeError, ValueError) as error:
        raise ObservedTideError(f"observed tide {location!r} field 'tide' cannot be read: {error}") from error


def _step_text(step: pd.Timedelta) -> str:
    """The pandas offset text of `step` in the largest unit its integer nanoseconds divide by."""
    nanoseconds = int(step.value)
    for unit, size in (
        ("h", 3_600_000_000_000),
        ("min", 60_000_000_000),
        ("s", 1_000_000_000),
        ("ms", 1_000_000),
        ("us", 1_000),
    ):
        if nanoseconds % size == 0:
            return f"{nanoseconds // size}{unit}"
    return f"{nanoseconds}ns"
