"""The validation record's schema, its one writer, and the contributor composition contract.

A run's generator validation publishes one JSON file, `validation_results.json`, under the versioned JSON Schema
`validation_results.schema.json` (draft 2020-12) shipped beside this module. The schema carries `schema_name`
`generator-validation.validation-results` and `schema_version` 1, defines both row kinds `test` and `statistic` by
their `row_kind` discriminator, reports in its header how many assigned simulated events the published labels mark
`none` over the number of assigned events (`unlabelled_events`: such an event enters no type's sample), and states in
the record's header that the run carries no verdict over its cells: no field of the record reads as a pass or a fail
of the run, and no count of rejections is published without its denominator.

THE WRITER IS THE ONE WRITE PATH. `write_record` validates every record with `jsonschema` before any byte is
written and refuses an invalid record naming its JSON pointer; `write_validation_results` composes the record from
rows and hands it to `write_record`. The bytes are deterministic: sorted keys, two-space indents and one trailing
newline.

THE CONTRIBUTION CONTRACT. A `RecordContributor` contributes through `contribute(inputs, generators) -> (rows,
report items)`. The rule holds one fixed-order contributor list, `compose_contributions` calls each contributor once
in that order so the record's row order cannot depend on a set or mapping iteration, and every row it returns passes
through the one writer. Report items are opaque to this module; the caller declares each on the rule's row through
its own save.
"""

from __future__ import annotations

import json
import math
import re
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Protocol

import jsonschema

from multidriver_swg.generator_validation.qualification import eligibility_document

SCHEMA_NAME = "generator-validation.validation-results"
SCHEMA_VERSION = 1
SCHEMA_FILENAME = "validation_results.schema.json"
SCHEMA_PATH = Path(__file__).resolve().parent / SCHEMA_FILENAME
RECORD_FILENAME = "validation_results.json"
UNLABELLED_EVENTS = "unlabelled_events"

CARRIES_RUN_VERDICT = False
DECISION_RULE = (
    "No run verdict is carried over the cells: every cell's evidence is published for a reader's judgement. "
    "No field of this record reads as a pass or a fail of the run, and no count of rejections is published "
    "without its denominator."
)

_QUOTED_NAME = re.compile(r"'([^']+)'")


class RecordError(ValueError):
    """A validation record, a contributor or a file this module refuses, naming the pointer or place at fault."""


@dataclass(frozen=True)
class LabelCounts:
    """How many assigned simulated events the published labels mark `none`, over the number of assigned events.

    `none` is a published label: such an event enters no type's sample, and the record reports how many there are over
    the assigned simulated events the labels cover.
    """

    unlabelled: int = 0
    simulated_events: int = 0

    def __post_init__(self) -> None:
        """Refuse a count that is no whole number of at least zero, or more than the simulated events reported."""
        for name in ("unlabelled", "simulated_events"):
            value = getattr(self, name)
            if isinstance(value, bool) or not isinstance(value, int) or value < 0:
                raise RecordError(f"label count {name} is {value!r}: a whole number of at least 0")
        if self.unlabelled > self.simulated_events:
            raise RecordError(
                f"label count unlabelled {self.unlabelled} exceeds simulated_events {self.simulated_events}"
            )

    def document(self) -> dict[str, int]:
        """The record header's `unlabelled_events` object."""
        return {"count": self.unlabelled, "simulated_events": self.simulated_events}


class ComposedRows(tuple):
    """The rows the contributors returned, carrying the `LabelCounts` the record header reports.

    `write_validation_results` receives the composed rows and no other argument, so the counts travel with the rows
    from `compose_contributions` to `record_document`; a plain tuple of rows carries zero counts.
    """

    def __new__(cls, rows: Iterable[Mapping[str, object]], label_counts: LabelCounts | None = None) -> ComposedRows:
        instance = super().__new__(cls, rows)
        instance.label_counts = LabelCounts() if label_counts is None else label_counts
        return instance


class RecordContributor(Protocol):
    """One contributor to the validation record: a callable `contribute(inputs, generators) -> (rows, report items)`."""

    def contribute(self, inputs: object, generators: object) -> tuple[Iterable[Mapping[str, object]], Iterable[object]]:
        """Return the rows this contributor adds and the report items it hands to the caller's save."""


def schema_document() -> dict[str, object]:
    """Return the shipped JSON Schema document, parsed fresh so no caller holds a mutable cached copy."""
    try:
        document = json.loads(SCHEMA_PATH.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as error:
        raise RecordError(f"the shipped validation-record schema at {SCHEMA_PATH} cannot be read: {error}") from error
    if not isinstance(document, dict):
        raise RecordError(
            f"the shipped validation-record schema at {SCHEMA_PATH} is {type(document).__name__}: it is a JSON object"
        )
    return document


def _validator() -> jsonschema.Draft202012Validator:
    """Return a validator of the shipped schema, refusing a schema the library itself cannot read."""
    document = schema_document()
    try:
        jsonschema.Draft202012Validator.check_schema(document)
    except jsonschema.SchemaError as error:
        raise RecordError(
            f"the shipped validation-record schema at {SCHEMA_PATH} is invalid: {error.message}"
        ) from error
    return jsonschema.Draft202012Validator(document)


def _escape_pointer(element: object) -> str:
    return str(element).replace("~", "~0").replace("/", "~1")


def _json_pointer(path: Iterable[object]) -> str:
    """Return `path` as a JSON pointer; the document root is `/`."""
    parts = [_escape_pointer(element) for element in path]
    return "/" + "/".join(parts) if parts else "/"


def _check_json_values(value: object, path: tuple[object, ...] = ()) -> None:
    """Refuse a value JSON cannot carry, naming its pointer: a non-finite number, a non-text key or a foreign object."""
    if value is None or isinstance(value, bool | str | int):
        return
    if isinstance(value, float):
        if not math.isfinite(value):
            raise RecordError(f"validation record at {_json_pointer((*path,))}: {value!r} is not a finite JSON number")
        return
    if isinstance(value, Mapping):
        for key, item in value.items():
            if not isinstance(key, str):
                raise RecordError(f"validation record at {_json_pointer((*path,))}: object key {key!r} is not text")
            _check_json_values(item, (*path, key))
        return
    if isinstance(value, list | tuple):
        for index, item in enumerate(value):
            _check_json_values(item, (*path, index))
        return
    raise RecordError(f"validation record at {_json_pointer((*path,))}: {type(value).__name__} is not a JSON value")


def _normalise_json(value: object) -> object:
    """Return `value` with every tuple replaced by a list recursively and every mapping copied as a plain dict."""
    if isinstance(value, Mapping):
        return {key: _normalise_json(item) for key, item in value.items()}
    if isinstance(value, tuple):
        return [_normalise_json(item) for item in value]
    if isinstance(value, list):
        return [_normalise_json(item) for item in value]
    return value


def _normalise_row(row: Mapping[str, object]) -> dict[str, object]:
    """Return `row` as a plain dict with every tuple, including nested ones, serialized as a JSON array."""
    return {key: _normalise_json(item) for key, item in row.items()}


def _violation_pointer(error: jsonschema.ValidationError) -> str:
    """Return the JSON pointer of `error`, extending an unexpected or missing member to the member's own name."""
    pointer = _json_pointer(error.absolute_path)
    if error.validator in ("additionalProperties", "required", "dependentRequired"):
        match = _QUOTED_NAME.search(error.message)
        if match is not None:
            suffix = _escape_pointer(match.group(1))
            return f"{pointer}/{suffix}" if pointer != "/" else f"/{suffix}"
    return pointer


def validate_record(record: object) -> None:
    """Validate `record` against the shipped schema, refusing a violation naming its JSON pointer.

    The record's own values are checked for JSON representability first, so a non-finite number or a foreign
    object is refused at its pointer rather than passing a schema that cannot see it. When several violations
    exist, a forbidden member's own pointer wins ahead of a rule over its parent, and among dependencies the
    missing member is named.
    """
    _check_json_values(record)
    errors = sorted(
        _validator().iter_errors(record),
        key=lambda error: (
            0 if error.validator == "not" else 1,
            -_violation_pointer(error).count("/"),
            _violation_pointer(error),
            error.message,
        ),
    )
    if errors:
        error = errors[0]
        raise RecordError(f"validation record at {_violation_pointer(error)}: {error.message}")


def record_document(rows: Iterable[Mapping[str, object]]) -> dict[str, object]:
    """Return the one validation-record document for `rows`: its header, eligibility statements and rows.

    `rows` may be a `ComposedRows` carrying the simulated-event label counts the header reports; a plain iterable of
    rows reports zero.
    """
    counts = getattr(rows, "label_counts", None)
    label_counts = counts if isinstance(counts, LabelCounts) else LabelCounts()
    listed: list[dict[str, object]] = []
    for index, row in enumerate(rows):
        if not isinstance(row, Mapping):
            raise RecordError(
                f"validation record at /rows/{index}: a row is a JSON object and was given {type(row).__name__}"
            )
        listed.append(_normalise_row(row))
    return {
        "schema_name": SCHEMA_NAME,
        "schema_version": SCHEMA_VERSION,
        "carries_run_verdict": CARRIES_RUN_VERDICT,
        "decision_rule": DECISION_RULE,
        "unlabelled_events": label_counts.document(),
        "comparison_kinds": eligibility_document(),
        "rows": listed,
    }


def write_record(path: str | Path, record: Mapping[str, object]) -> None:
    """The one writer of `validation_results.json`: validates `record`, then writes it; no byte is written on refusal."""
    validate_record(record)
    text = json.dumps(record, indent=2, sort_keys=True, allow_nan=False) + "\n"
    Path(path).write_text(text, encoding="utf-8")


def write_validation_results(path: str | Path, rows: Iterable[Mapping[str, object]]) -> None:
    """Compose the record document from `rows` and write it through `write_record`, the one writer."""
    write_record(path, record_document(rows))


def _label_counts(inputs: object) -> LabelCounts:
    """The simulated-event label counts of `inputs`, zero when it is no loaded validation input."""
    loaded = getattr(inputs, "inputs", inputs)
    events = getattr(loaded, "simulated_events", ())
    try:
        labels = [getattr(event, "event_class", None) for event in events]
    except TypeError:
        return LabelCounts()
    from multidriver_swg.combined_event_identification.simulated_labels import NONE

    return LabelCounts(unlabelled=sum(1 for label in labels if label == NONE), simulated_events=len(labels))


def compose_contributions(
    contributors: Sequence[RecordContributor], inputs: object, generators: object
) -> tuple[tuple[dict[str, object], ...], tuple[object, ...]]:
    """Call every contributor once in the fixed order `contributors` gives, collecting rows then report items.

    Each contributor returns `(rows, report items)`. The rows come back in contributor order, each as a plain
    mapping, and the report items in the same order, so the composition depends on its list and on no iteration
    order of a set or mapping. The rows are a `ComposedRows` carrying the simulated-event label counts the record
    header reports. A contributor that is not a `RecordContributor` or returns another shape is refused.
    """
    rows: list[dict[str, object]] = []
    report_items: list[object] = []
    for index, contributor in enumerate(contributors):
        contribute = getattr(contributor, "contribute", None)
        if not callable(contribute):
            if callable(contributor):
                contribute = contributor
            else:
                raise RecordError(
                    f"contributor {index} is {contributor!r}: a RecordContributor contributes through "
                    "contribute(inputs, generators)"
                )
        contributed = contribute(inputs, generators)
        if not isinstance(contributed, tuple) or len(contributed) != 2:
            raise RecordError(f"contributor {index} returned {contributed!r}: contribute returns (rows, report items)")
        contributed_rows, contributed_items = contributed
        if isinstance(contributed_rows, str | bytes | Mapping) or not isinstance(contributed_rows, Iterable):
            raise RecordError(
                f"contributor {index} returned rows {contributed_rows!r}: rows are an iterable of row mappings"
            )
        if isinstance(contributed_items, str | bytes | Mapping) or not isinstance(contributed_items, Iterable):
            raise RecordError(
                f"contributor {index} returned report items {contributed_items!r}: they are an iterable of items"
            )
        for row in contributed_rows:
            if not isinstance(row, Mapping):
                raise RecordError(f"contributor {index} contributed row {row!r}: a row is a JSON object")
            rows.append(_normalise_row(row))
        report_items.extend(contributed_items)
    return ComposedRows(rows, _label_counts(inputs)), tuple(report_items)


__all__ = [
    "CARRIES_RUN_VERDICT",
    "DECISION_RULE",
    "RECORD_FILENAME",
    "SCHEMA_FILENAME",
    "SCHEMA_NAME",
    "SCHEMA_PATH",
    "SCHEMA_VERSION",
    "UNLABELLED_EVENTS",
    "ComposedRows",
    "LabelCounts",
    "RecordContributor",
    "RecordError",
    "compose_contributions",
    "record_document",
    "schema_document",
    "validate_record",
    "write_record",
    "write_validation_results",
]
