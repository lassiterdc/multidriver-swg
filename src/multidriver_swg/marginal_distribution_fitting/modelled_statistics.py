"""The one writer and one reader of `modelled_statistics.json`: the modelled statistics of each event class.

`marginal_acceptance` publishes which statistics its accepted fits cover for each event class, and the validation
rule reads the list to build one comparison cell per modelled statistic and event class. The file is one JSON object
mapping each event class to its ordered, non-empty list of statistic names:

    {"rain": ["rainfall_depth", "peak_intensity"], "surge": ["surge_peak"]}

A reader also accepts the same table under a `classes` key, the shape an earlier input reader admitted. Each writer
refuses a value outside the form and each reader refuses a malformed file, naming the class and statistic at fault
with `ModelledStatisticsError`: a class with no list, an empty list, a statistic name that is not non-empty text, a
name holding `__` (the separator the statistics table files a realized statistic under), and a statistic repeated
within its class.
"""

from __future__ import annotations

import json
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any

__all__ = [
    "CLASSES",
    "ModelledStatisticsError",
    "read_modelled_statistics",
    "write_modelled_statistics",
]

CLASSES = "classes"


class ModelledStatisticsError(ValueError):
    """A modelled-statistics value the writer refuses, or a file the reader refuses."""


def _statistics(value: object, where: str) -> tuple[str, ...]:
    """The ordered, non-empty list of unique statistic names `value`, refused naming `where` otherwise."""
    if not isinstance(value, Sequence) or isinstance(value, str | bytes) or not value:
        raise ModelledStatisticsError(f"field {where} holds {value!r}: an ordered non-empty list of statistics")
    statistics: list[str] = []
    for statistic in value:
        if not isinstance(statistic, str) or not statistic.strip():
            raise ModelledStatisticsError(f"field {where} names {statistic!r}: a statistic is non-empty text")
        if "__" in statistic:
            raise ModelledStatisticsError(
                f"field {where} names {statistic!r}, which holds '__': a modelled statistic name carries no double "
                "underscore"
            )
        if statistic in statistics:
            raise ModelledStatisticsError(f"field {where} repeats statistic {statistic!r}")
        statistics.append(statistic)
    return tuple(statistics)


def _reject_duplicate_keys(pairs: list[tuple[str, object]]) -> dict[str, object]:
    """The `json` object-pairs hook that refuses a repeated JSON object key naming the key."""
    result: dict[str, object] = {}
    for key, value in pairs:
        if key in result:
            raise ModelledStatisticsError(f"the file repeats the JSON object key {key!r}")
        result[key] = value
    return result


def _classes(document: object) -> dict[str, tuple[str, ...]]:
    """The class-to-statistics table `document` holds, refused naming the class at fault."""
    from multidriver_swg.combined_event_identification.pairing import EventType

    if not isinstance(document, Mapping):
        raise ModelledStatisticsError(
            f"the documented value is {type(document).__name__}: an object keyed by event class"
        )
    table: object = document[CLASSES] if CLASSES in document and isinstance(document[CLASSES], Mapping) else document
    if not isinstance(table, Mapping) or not table:
        raise ModelledStatisticsError("holds no class-to-statistics mapping")
    classes = tuple(member.value for member in EventType)
    modelled: dict[str, tuple[str, ...]] = {}
    for event_class, raw in table.items():
        if not isinstance(event_class, str) or not event_class.strip():
            raise ModelledStatisticsError(f"class name {event_class!r} is not non-empty text")
        if event_class not in classes:
            raise ModelledStatisticsError(
                f"class {event_class!r} is not one of {', '.join(classes)}: a modelled statistic belongs to an event "
                "class"
            )
        modelled[event_class] = _statistics(raw, f"{event_class} statistic")
    return modelled


def _load(path: Path | str) -> object:
    """The JSON document a file holds, refusing an unreadable or non-UTF-8 file, non-JSON text or a repeated key."""
    try:
        text = Path(path).read_text(encoding="utf-8")
    except UnicodeDecodeError as error:
        raise ModelledStatisticsError(f"{path} cannot be read as UTF-8 text: {error}") from None
    except OSError as error:
        raise ModelledStatisticsError(f"{path} cannot be read: {error}") from None
    try:
        return json.loads(text, object_pairs_hook=_reject_duplicate_keys)
    except json.JSONDecodeError as error:
        raise ModelledStatisticsError(f"{path} is not JSON: {error}") from None


def write_modelled_statistics(statistics: Mapping[str, Sequence[str]], path: Path | str) -> None:
    """Write `statistics` (event class to its ordered statistics) as `modelled_statistics.json` at `path`.

    Refuses a class with an empty or non-list statistics entry, a name that is empty or holds `__`, and a repeated
    statistic within its class; nothing is written on refusal.
    """
    if not isinstance(statistics, Mapping):
        raise ModelledStatisticsError(
            f"the modelled statistics are {type(statistics).__name__}: an object keyed by event class"
        )
    from multidriver_swg.combined_event_identification.pairing import EventType

    classes = tuple(member.value for member in EventType)
    document: dict[str, list[str]] = {}
    for event_class, raw in statistics.items():
        if not isinstance(event_class, str) or not event_class.strip():
            raise ModelledStatisticsError(f"class name {event_class!r} is not non-empty text")
        if event_class not in classes:
            raise ModelledStatisticsError(
                f"class {event_class!r} is not one of {', '.join(classes)}: a modelled statistic belongs to an event "
                "class"
            )
        document[event_class] = list(_statistics(raw, f"{event_class} statistic"))
    try:
        text = json.dumps(document, indent=2, allow_nan=False)
    except (TypeError, ValueError) as error:
        raise ModelledStatisticsError(f"the modelled statistics cannot be written as JSON: {error}") from error
    Path(path).write_text(text + "\n", encoding="utf-8")


def read_modelled_statistics(path: Path | str) -> dict[str, tuple[str, ...]]:
    """The event class to its ordered statistics mapping `modelled_statistics.json` at `path` holds.

    Refuses a file that is not JSON, not an object, holds no class, a class with no non-empty list, a statistic name
    that is not non-empty text or holds `__`, and a statistic repeated within its class, naming the class and
    statistic at fault.
    """
    document: Any = _load(path)
    return _classes(document)
