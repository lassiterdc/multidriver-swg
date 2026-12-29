"""The simulated-side labels and the commensurability evidence: the one writer and the one reader of each file.

`simulated_event_typing` publishes two files and this module states both forms. `write_simulated_labels` and
`read_simulated_labels` carry `simulated_labels.json`: one JSON object under `labels` mapping every assigned slot key
to the word the simulated-side predicate typed it with, one of `rain`, `surge`, `combined` or `none`. `none` is a
stated answer — the event reached neither criterion — and a slot key with no entry is a missing label the consuming
reader refuses by its key. The reader also accepts the two other forms an earlier reader admitted, a bare mapping from
slot key to word and a list of `{slot_key, event_class}` objects, so a document of either older shape still reads.

`write_commensurability` and `read_commensurability` carry `commensurability.json`: the system's own
`CommensurabilityResult` written as its agreement over the observed events — `matrix` and `intervals`, equal to the
section `event_set.json` holds — and, apart from it, `criterion_failure_fraction`, the share of the simulated events
typed `none`. The two are never combined into one rate. The other counts the test publishes
(`unmodelled_duration_count`, `undefined_entry_count`) and the routes the intervals and the counts were computed under
are written beside them.

Each writer refuses a value outside the form and each reader refuses a malformed file, naming the field or key at fault
with `SimulatedLabelsError`: a non-mapping or non-list document, a repeated JSON object key, a repeated slot key in
list form, a word outside the four labels, a matrix whose classes, columns or counts are not the three observed classes
by the three types and `none`, an interval whose successes or trials disagree with its matrix row, and an absent
required field. A file a writer wrote reads back as the value written.
"""

from __future__ import annotations

import json
import math
from collections.abc import Mapping
from pathlib import Path
from types import MappingProxyType
from typing import Any

import pandas as pd

from multidriver_swg.combined_event_identification.commensurability import (
    OBSERVED_CLASSES,
    SIMULATED_COLUMNS,
    ClassInterval,
    CommensurabilityResult,
)
from multidriver_swg.combined_event_identification.pairing import EventType

__all__ = [
    "LABELS",
    "NONE",
    "SIMULATED_LABEL_WORDS",
    "SimulatedLabelsError",
    "read_commensurability",
    "read_simulated_labels",
    "write_commensurability",
    "write_simulated_labels",
]

# The labels field of `simulated_labels.json` and the word an event that reaches neither criterion is published under.
LABELS = "labels"
NONE = "none"
# The words a published simulated-side label takes: the three event types and `none`, in the order the type list states.
SIMULATED_LABEL_WORDS = (*(member.value for member in EventType), NONE)

MATRIX = "matrix"
INTERVALS = "intervals"
CRITERION_FAILURE_FRACTION = "criterion_failure_fraction"
CRITERION_FAILURE_REASON = "criterion_failure_reason"
UNMODELLED_DURATION_COUNT = "unmodelled_duration_count"
UNDEFINED_ENTRY_COUNT = "undefined_entry_count"
INTERVAL_ROUTE = "interval_route"
CONFIDENCE_LEVEL = "confidence_level"
UNMODELLED_COUNT_ROUTE = "unmodelled_count_route"

_OBSERVED_WORDS = tuple(member.value for member in OBSERVED_CLASSES)
_INTERVAL_FIELDS = ("successes", "trials", "proportion", "lower", "upper")
_REQUIRED_EVIDENCE_FIELDS = (
    MATRIX,
    INTERVALS,
    CRITERION_FAILURE_FRACTION,
    UNMODELLED_DURATION_COUNT,
    UNDEFINED_ENTRY_COUNT,
    INTERVAL_ROUTE,
    CONFIDENCE_LEVEL,
    UNMODELLED_COUNT_ROUTE,
)


class SimulatedLabelsError(ValueError):
    """A simulate-side label or commensurability-evidence value the writer refuses, or a file the reader refuses."""


def _label_word(value: object, where: str) -> str:
    """The label word `value`, refused naming `where` when it is not one of the four published words."""
    if not isinstance(value, str) or value not in SIMULATED_LABEL_WORDS:
        raise SimulatedLabelsError(
            f"field {where} is {value!r}: a simulated label is one of {', '.join(SIMULATED_LABEL_WORDS)}"
        )
    return value


def _reject_duplicate_keys(pairs: list[tuple[str, object]]) -> dict[str, object]:
    """The `json` object-pairs hook that refuses a repeated JSON object key naming the key."""
    result: dict[str, object] = {}
    for key, value in pairs:
        if key in result:
            raise SimulatedLabelsError(f"the file repeats the JSON object key {key!r}")
        result[key] = value
    return result


def _load(path: Path | str) -> object:
    """The JSON document a file holds, refusing an unreadable or non-UTF-8 file, non-JSON text or a repeated key."""
    try:
        text = Path(path).read_text(encoding="utf-8")
    except UnicodeDecodeError as error:
        raise SimulatedLabelsError(f"{path} cannot be read as UTF-8 text: {error}") from None
    except OSError as error:
        raise SimulatedLabelsError(f"{path} cannot be read: {error}") from None
    try:
        return json.loads(text, object_pairs_hook=_reject_duplicate_keys)
    except json.JSONDecodeError as error:
        raise SimulatedLabelsError(f"{path} is not JSON: {error}") from None


def _mapping(document: object, role: str) -> Mapping[str, Any]:
    """`document` as a mapping, refused naming `role` when it is not a JSON object."""
    if not isinstance(document, Mapping):
        raise SimulatedLabelsError(f"the document holds {type(document).__name__}: {role} is a JSON object")
    return document


def _whole(value: object, where: str) -> int:
    """The whole number `value` of at least zero, refused naming `where` otherwise."""
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        raise SimulatedLabelsError(f"field {where} is {value!r}: a whole number of at least 0")
    return value


def _finite(value: object, where: str, *, minimum: float | None = None, maximum: float | None = None) -> float:
    """The finite number `value` within the stated bounds, refused naming `where` otherwise."""
    if isinstance(value, bool) or not isinstance(value, int | float):
        raise SimulatedLabelsError(f"field {where} is {value!r}: a finite number")
    number = float(value)
    if not math.isfinite(number):
        raise SimulatedLabelsError(f"field {where} is {value!r}: a finite number")
    if minimum is not None and number < minimum:
        raise SimulatedLabelsError(f"field {where} is {value!r}: a number of at least {minimum}")
    if maximum is not None and number > maximum:
        raise SimulatedLabelsError(f"field {where} is {value!r}: a number of at most {maximum}")
    return number


def _text(value: object, where: str) -> str:
    """The non-empty text `value`, refused naming `where` otherwise."""
    if not isinstance(value, str) or not value.strip():
        raise SimulatedLabelsError(f"field {where} is {value!r}: non-empty text")
    return value


def write_simulated_labels(labels: Mapping[str, str], path: Path | str) -> None:
    """Write `labels` (slot key to label word) as `simulated_labels.json` at `path`.

    Refuses a value that is no mapping, a slot key that is not non-empty text, and a label word outside `rain`,
    `surge`, `combined` and `none`, naming the key or word at fault; nothing is written on refusal.
    """
    if not isinstance(labels, Mapping):
        raise SimulatedLabelsError(f"the labels are {type(labels).__name__}: a mapping from slot key to its label")
    document: dict[str, str] = {}
    for key, value in labels.items():
        slot_key = _text(key, "label key")
        document[slot_key] = _label_word(value, f"label for {slot_key!r}")
    try:
        text = json.dumps({LABELS: document}, indent=2, sort_keys=True, allow_nan=False)
    except (TypeError, ValueError) as error:
        raise SimulatedLabelsError(f"the labels cannot be written as JSON: {error}") from error
    Path(path).write_text(text + "\n", encoding="utf-8")


def read_simulated_labels(path: Path | str) -> dict[str, str]:
    """The slot key to label word mapping `simulated_labels.json` at `path` holds, refusing a malformed file.

    Accepts the written form `{"labels": {slot_key: word}}`, a bare `{slot_key: word}` mapping and a list of
    `{slot_key, event_class}` objects, refusing a repeated object key or slot key, an absent or non-text slot key and a
    word outside `rain`, `surge`, `combined` and `none`, each named with the key or field at fault.
    """
    document = _load(path)
    raw: object = document
    if isinstance(document, Mapping) and LABELS in document:
        raw = document[LABELS]
    labels: dict[str, str] = {}
    if isinstance(raw, Mapping):
        for key, value in raw.items():
            slot_key = _text(key, f"{LABELS} key")
            labels[slot_key] = _label_word(value, f"label for {slot_key!r}")
        return labels
    if isinstance(raw, list):
        for position, item in enumerate(raw):
            where = f"{LABELS}[{position}]"
            if not isinstance(item, Mapping):
                raise SimulatedLabelsError(f"field {where} is {item!r}: a label object")
            slot_key = _text(item.get("slot_key", item.get("emission_identity")), f"{where}.slot_key")
            label = _label_word(item.get("event_class", item.get("label")), f"label for {slot_key!r}")
            if slot_key in labels:
                raise SimulatedLabelsError(f"field {where} repeats the label for slot key {slot_key!r}")
            labels[slot_key] = label
        return labels
    raise SimulatedLabelsError(
        f"field {LABELS} is {type(raw).__name__}: the labels are a JSON object of slot keys or a list of label objects"
    )


def _evidence_matrix(result: CommensurabilityResult) -> pd.DataFrame:
    """The result's matrix, refused when it is not the three observed classes by the three types and `none`."""
    matrix = result.matrix
    if not isinstance(matrix, pd.DataFrame):
        raise SimulatedLabelsError(f"the agreement matrix is {type(matrix).__name__}: a frame")
    if list(matrix.index) != list(_OBSERVED_WORDS) or list(matrix.columns) != list(SIMULATED_COLUMNS):
        raise SimulatedLabelsError(
            f"the agreement matrix states rows {list(matrix.index)} and columns {list(matrix.columns)}: it states "
            f"rows {list(_OBSERVED_WORDS)} and columns {list(SIMULATED_COLUMNS)}"
        )
    return matrix


def _evidence_document(result: CommensurabilityResult) -> dict[str, object]:
    """The `commensurability.json` document the commensurability result `result` states."""
    if not isinstance(result, CommensurabilityResult):
        raise SimulatedLabelsError(
            f"the commensurability evidence is {type(result).__name__}: it is a CommensurabilityResult"
        )
    matrix = _evidence_matrix(result)
    intervals: dict[str, object] = {}
    for member in OBSERVED_CLASSES:
        interval = result.intervals[member]
        if interval is None:
            intervals[member.value] = None
            continue
        if not isinstance(interval, ClassInterval):
            raise SimulatedLabelsError(
                f"the interval of class {member.value!r} is {type(interval).__name__}: it is a ClassInterval or None"
            )
        intervals[member.value] = {
            "successes": _whole(interval.successes, f"intervals.{member.value}.successes"),
            "trials": _whole(interval.trials, f"intervals.{member.value}.trials"),
            "proportion": _finite(
                interval.proportion, f"intervals.{member.value}.proportion", minimum=0.0, maximum=1.0
            ),
            "lower": _finite(interval.lower, f"intervals.{member.value}.lower", minimum=0.0, maximum=1.0),
            "upper": _finite(interval.upper, f"intervals.{member.value}.upper", minimum=0.0, maximum=1.0),
        }
    fraction = result.criterion_failure_fraction
    return {
        MATRIX: {
            row: {column: int(matrix.loc[row, column]) for column in SIMULATED_COLUMNS} for row in _OBSERVED_WORDS
        },
        INTERVALS: intervals,
        CRITERION_FAILURE_FRACTION: (
            None if fraction is None else _finite(fraction, CRITERION_FAILURE_FRACTION, minimum=0.0, maximum=1.0)
        ),
        UNMODELLED_DURATION_COUNT: _whole(result.unmodelled_duration_count, UNMODELLED_DURATION_COUNT),
        UNDEFINED_ENTRY_COUNT: _whole(result.undefined_entry_count, UNDEFINED_ENTRY_COUNT),
        INTERVAL_ROUTE: _text(result.interval_route, INTERVAL_ROUTE),
        CONFIDENCE_LEVEL: _finite(result.confidence_level, CONFIDENCE_LEVEL, minimum=0.0, maximum=1.0),
        UNMODELLED_COUNT_ROUTE: _text(result.unmodelled_count_route, UNMODELLED_COUNT_ROUTE),
    }


def write_commensurability(result: CommensurabilityResult, path: Path | str) -> None:
    """Write `result` as `commensurability.json` at `path`: the agreement and, apart from it, the failure fraction."""
    document = _evidence_document(result)
    try:
        text = json.dumps(document, indent=2, allow_nan=False)
    except (TypeError, ValueError) as error:
        raise SimulatedLabelsError(f"the commensurability evidence cannot be written as JSON: {error}") from error
    Path(path).write_text(text + "\n", encoding="utf-8")


def _read_matrix(raw: object) -> pd.DataFrame:
    """The agreement matrix `raw` states, refused naming the class, column or count at fault."""
    document = _mapping(raw, f"field {MATRIX}")
    absent = [word for word in _OBSERVED_WORDS if word not in document]
    if absent:
        raise SimulatedLabelsError(f"field {MATRIX} holds no row for {', '.join(absent)}")
    extra = [str(key) for key in document if key not in _OBSERVED_WORDS]
    if extra:
        raise SimulatedLabelsError(f"field {MATRIX} names the unknown class row(s) {', '.join(extra)}")
    rows: list[list[int]] = []
    for word in _OBSERVED_WORDS:
        row = _mapping(document[word], f"field {MATRIX}.{word}")
        missing = [column for column in SIMULATED_COLUMNS if column not in row]
        if missing:
            raise SimulatedLabelsError(f"field {MATRIX}.{word} holds no column for {', '.join(missing)}")
        unexpected = [str(column) for column in row if column not in SIMULATED_COLUMNS]
        if unexpected:
            raise SimulatedLabelsError(f"field {MATRIX}.{word} names the unknown column(s) {', '.join(unexpected)}")
        rows.append([_whole(row[column], f"{MATRIX}.{word}.{column}") for column in SIMULATED_COLUMNS])
    frame = pd.DataFrame(rows, index=list(_OBSERVED_WORDS), columns=list(SIMULATED_COLUMNS), dtype=int)
    frame.index.name = "observed"
    frame.columns.name = "simulated"
    return frame


def _read_intervals(raw: object, matrix: pd.DataFrame) -> dict[EventType, ClassInterval | None]:
    """The interval per observed class `raw` states, checked against the class's row of `matrix`."""
    document = _mapping(raw, f"field {INTERVALS}")
    absent = [word for word in _OBSERVED_WORDS if word not in document]
    if absent:
        raise SimulatedLabelsError(f"field {INTERVALS} holds no entry for {', '.join(absent)}")
    extra = [str(key) for key in document if key not in _OBSERVED_WORDS]
    if extra:
        raise SimulatedLabelsError(f"field {INTERVALS} names the unknown class(es) {', '.join(extra)}")
    intervals: dict[EventType, ClassInterval | None] = {}
    for member in OBSERVED_CLASSES:
        where = f"{INTERVALS}.{member.value}"
        row = matrix.loc[member.value]
        trials = int(row.sum())
        diagonal = int(row[member.value])
        entry = document[member.value]
        if entry is None:
            if trials != 0:
                raise SimulatedLabelsError(
                    f"field {where} is null while the matrix row of {member.value!r} holds {trials} event(s)"
                )
            intervals[member] = None
            continue
        held = _mapping(entry, f"field {where}")
        missing = [name for name in _INTERVAL_FIELDS if name not in held]
        if missing:
            raise SimulatedLabelsError(f"field {where} holds no {', '.join(missing)}")
        unexpected = [str(name) for name in held if name not in _INTERVAL_FIELDS]
        if unexpected:
            raise SimulatedLabelsError(f"field {where} names the unknown field(s) {', '.join(unexpected)}")
        successes = _whole(held["successes"], f"{where}.successes")
        stated_trials = _whole(held["trials"], f"{where}.trials")
        proportion = _finite(held["proportion"], f"{where}.proportion", minimum=0.0, maximum=1.0)
        lower = _finite(held["lower"], f"{where}.lower", minimum=0.0, maximum=1.0)
        upper = _finite(held["upper"], f"{where}.upper", minimum=0.0, maximum=1.0)
        if successes != diagonal or stated_trials != trials:
            raise SimulatedLabelsError(
                f"field {where} states {successes} of {stated_trials}, while the matrix row of {member.value!r} holds "
                f"{diagonal} of {trials}"
            )
        if lower > upper:
            raise SimulatedLabelsError(f"field {where} states lower {lower!r} above upper {upper!r}")
        intervals[member] = ClassInterval(successes, trials, proportion, lower, upper)
    return intervals


def read_commensurability(path: Path | str) -> CommensurabilityResult:
    """The `CommensurabilityResult` `commensurability.json` at `path` holds, refusing a malformed file by its field.

    The matrix must be the three observed classes by the three types and `none`, with non-negative whole counts; every
    interval must agree with its matrix row; `criterion_failure_fraction` is null or a finite share; the counts are
    whole numbers and the route names are non-empty text. A value out of the form raises `SimulatedLabelsError` naming
    the field at fault.
    """
    document = _mapping(_load(path), "the commensurability evidence")
    absent = [name for name in _REQUIRED_EVIDENCE_FIELDS if name not in document]
    if absent:
        raise SimulatedLabelsError(
            f"the commensurability evidence holds no {', '.join(absent)}: every field of the evidence is stated"
        )
    unexpected = [str(name) for name in document if name not in (*_REQUIRED_EVIDENCE_FIELDS, CRITERION_FAILURE_REASON)]
    if unexpected:
        raise SimulatedLabelsError(f"the commensurability evidence names the unknown field(s) {', '.join(unexpected)}")
    matrix = _read_matrix(document[MATRIX])
    intervals = _read_intervals(document[INTERVALS], matrix)
    fraction = document[CRITERION_FAILURE_FRACTION]
    criterion_failure_fraction = (
        None if fraction is None else _finite(fraction, CRITERION_FAILURE_FRACTION, minimum=0.0, maximum=1.0)
    )
    reason = document.get(CRITERION_FAILURE_REASON)
    if reason is not None:
        _text(reason, CRITERION_FAILURE_REASON)
    return CommensurabilityResult(
        matrix=matrix,
        intervals=MappingProxyType(intervals),
        criterion_failure_fraction=criterion_failure_fraction,
        unmodelled_duration_count=_whole(document[UNMODELLED_DURATION_COUNT], UNMODELLED_DURATION_COUNT),
        undefined_entry_count=_whole(document[UNDEFINED_ENTRY_COUNT], UNDEFINED_ENTRY_COUNT),
        interval_route=_text(document[INTERVAL_ROUTE], INTERVAL_ROUTE),
        confidence_level=_finite(document[CONFIDENCE_LEVEL], CONFIDENCE_LEVEL, minimum=0.0, maximum=1.0),
        unmodelled_count_route=_text(document[UNMODELLED_COUNT_ROUTE], UNMODELLED_COUNT_ROUTE),
    )
