"""Read the published conformance status table, and refuse a value its own vocabulary refuses.

The attribution body asks, of every equation one named entry concerns, whether the code that computes it is
in the BLOCKING SET. That answer is published once, as `multidriver_swg/conformance/equation_status.json`:
one JSON object keyed by equation identifier, each value an object holding exactly `verdict`, `binding` and
`defect_list`. This module is the only reader of that file. It builds each value through `Status`, so the
published vocabulary decides what a value may be and this module never restates the rule — a verdict outside
`Verdict`, a binding outside `Binding`, a class outside `DivergenceClass`, a conforming verdict carrying a
defect, or a divergent verdict naming none are each refused by the type that owns the rule.

An ABSENT file returns `None` rather than raising: the table is produced by a check that may run after a
checkout is taken, and a run that cannot read it says so in its own records ("status not readable") instead
of failing at the read. A PRESENT file must be the document above: anything else refuses the run, naming the
equation and the value, because a value this reader could not build is a value the block decision cannot be
made from, and passing over it would publish a section that silently omits a blocking equation.

`AttributionError` lives here rather than in `resolution`, and that placement is the layering rather than a
taste: both modules that raise it — this reader and the resolution that also reads this table — import THIS
module, and it imports neither, so one class can be caught where either module raises it. A second class of
the same name would let a caller catch one and miss the other, which is the failure a refusal exists to
prevent.

The path is derived from this module's own location, as `running_package_directory` derives the checkout: the
table is beside `multidriver_swg/conformance/__init__.py`, and a path taken from the working directory would
name whatever tree the engine happened to start in.

Not established: that every equation the manuscript states is in the table, that a value's verdict is true,
or that the file is current with the code that produced it — the check that writes it owns freshness.
"""

from __future__ import annotations

import json
from collections.abc import Mapping
from pathlib import Path

from multidriver_swg.conformance.status import Status, StatusVocabularyError
from multidriver_swg.conformance.taxonomy import Binding, DivergenceClass, Verdict

STATUS_TABLE_PATH = Path(__file__).resolve().parent.parent / "conformance" / "equation_status.json"
VALUE_KEYS = ("verdict", "binding", "defect_list")


class AttributionError(Exception):
    """The run's attribution step refused: a record it cannot attribute, or a value it cannot decide from.

    One class for the whole step, because every one of these refusals ends a run the same way and a caller
    that enumerated the reasons would enumerate a list this design keeps growing.
    """


def read_status_table(path: str | Path = STATUS_TABLE_PATH) -> Mapping[str, Status] | None:
    """Read the table at `path` as equation identifier to `Status`, or `None` when no table is present.

    A file that is not text, not JSON, not one object, or one whose values are not the document's form
    refuses with `AttributionError`; a value the vocabulary refuses is refused with the equation and the
    value named, so the producer that wrote it is findable from the message.
    """
    file = Path(path)
    if not file.exists():
        return None
    try:
        text = file.read_text(encoding="utf-8")
    except UnicodeDecodeError as error:
        raise AttributionError(f"{file}: is not UTF-8 text ({error}), so no value in it can be read") from None
    try:
        document = json.loads(text)
    except json.JSONDecodeError as error:
        raise AttributionError(f"{file}: is not JSON ({error})") from None
    if not isinstance(document, dict):
        raise AttributionError(
            f"{file}: is not one JSON object, and the table is one object keyed by equation identifier"
        )
    return {equation: _status(file, equation, value) for equation, value in document.items()}


def _status(file: Path, equation: str, value: object) -> Status:
    """Build one equation's `Status`, refusing a value that is not the document's form or that the vocabulary refuses."""
    if not isinstance(value, dict):
        raise AttributionError(
            f"{file}: equation {equation!r} carries {value!r}, and a value is an object holding {', '.join(VALUE_KEYS)}"
        )
    if set(value) != set(VALUE_KEYS):
        raise AttributionError(
            f"{file}: equation {equation!r} carries the keys {sorted(value)}, and exactly "
            f"{', '.join(VALUE_KEYS)} belong there: {value!r}"
        )
    try:
        return Status(
            equation,
            Verdict(value["verdict"]),
            Binding(value["binding"]),
            tuple(DivergenceClass(item) for item in value["defect_list"]),
        )
    except (TypeError, ValueError, StatusVocabularyError) as error:
        raise AttributionError(
            f"{file}: equation {equation!r} carries {value!r}, which the published vocabulary refuses ({error})"
        ) from None
