"""Write and read the citation record: what a run says about the published methods it used, as one document.

The record is the run's account of its method use, written so that the section a reader sees is rendered from
it alone: the section is one HTML page produced from the record and nothing else, so a reader who wants the
values behind the page, or a later tool that wants them without the page, reads the record rather than
parsing HTML. Every value in it is a fact of the run's inputs and its own identity, and none of them is a
time, a host or a job name, so two runs of the same copy and configuration over the same kept outputs write
the same bytes.

The header is one `rule` string, `method-citations:{MAJOR}.{MINOR}`. The MAJOR is compared as an exact string
by the reader and a MINOR is not, so a reader of this code reads a 1.x record and refuses a 2.x one instead of
misreading it, and a key it does not know travels back beside the ones it does — a field a later version adds
is data this reader carries rather than data it drops.

`entries` holds one object per named entry, ordered by identifier. Each carries the entry's own fields, the
disposition the resolution gave it, the grounds of every equation that did not conform, the two counts, the
producers that recorded it, and its `bibliographic` object — the bibliographic fields as the register states
them, so the reference a reader sees can be rendered from the record alone.

This module imports only the standard library, so the record's form can be read wherever the package's
dependencies are absent.

Not established: that a value in the record is true — that a producer's record is right, that an entry's
relation is, or that the conformance table was current. The record states what the run read, and its
`unmeasured` key names the three things no run measures.
"""

from __future__ import annotations

import json
from collections.abc import Iterable, Mapping
from pathlib import Path
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from multidriver_swg.method_attribution.resolution import Disposition

RECORD_RULE = "method-citations:1.0"
RECORD_NAME, _, RECORD_VERSION = RECORD_RULE.partition(":")
RECORD_MAJOR = RECORD_VERSION.split(".")[0]

STATUS_READ = "read"
STATUS_ABSENT = "absent"

# The relation mapping, stated once because both the record and the section's legend carry it: each relation
# this register records is NARROWER than the CiTO property a citation would otherwise use, so a reader must
# not read either as "this code uses the method in every sense `usesMethodIn` admits".
RELATION_MAPPING = (
    "`derived-from` and `converges-with` are each narrower than CiTO's `usesMethodIn`: the first names a work "
    "this code took the method from, and the second one whose method it reached without taking it from that "
    "work, while `usesMethodIn` covers every use a citation could point to."
)

# The three statements a run publishes beside its counts: the limits the register and the tags cannot settle.
# They are the same three the precision check prints, so the page and the check cannot claim different limits.
UNMEASURED = (
    "whether every implemented published method has an entry",
    "whether every implementing function is tagged",
    "whether each entry's relation kind is true",
)


class CitationRecordError(Exception):
    """A record that is not the document this form states, refused by `read_record` naming the file.

    One class rather than a leaf per defect: every one of them is repaired by finding the rule that wrote the
    file or the reader that wrote it, and a caller routing them separately would enumerate a list that grows
    with the form.
    """


def build_record(
    *,
    register_schema: str,
    register_content_revision: object,
    toolkit_version: str,
    code_version: str,
    tag_count: int,
    modules_scanned: int,
    status_table: str,
    dispositions: Iterable[Disposition],
    bibliographic: Mapping[str, Mapping[str, object]],
) -> dict[str, object]:
    """One run's record, from the register's header, the run's identity, the scan's counts and the dispositions.

    `bibliographic` maps an entry's identifier to that entry's bibliographic fields as the register states
    them, so the record's `entries` carry what the section needs to render a reference without reading the
    register. The entries are ordered by identifier, and every per-entry value is a JSON scalar, a list or an
    object, so `write_record`'s serialisation needs no encoder.
    """
    ordered = sorted(dispositions, key=lambda item: item.entry.id)
    return {
        "rule": RECORD_RULE,
        "register_schema": register_schema,
        "register_content_revision": register_content_revision,
        "toolkit_version": toolkit_version,
        "code_version": code_version,
        "relation_mapping": RELATION_MAPPING,
        "tag_count": tag_count,
        "modules_scanned": modules_scanned,
        "unmeasured": list(UNMEASURED),
        "status_table": status_table,
        "entries": [_entry_record(item, bibliographic.get(item.entry.id, {})) for item in ordered],
    }


def write_record(path: str | Path, record: Mapping[str, object]) -> None:
    """Write `record` to `path` as one JSON object, sorted by key, indented by two, with a trailing newline.

    The entries are stored ordered by identifier, whatever order the record carries them in, so a caller that
    builds a record another way still writes the stable form two runs diff. The parent directory is not
    created: the runner created the rule's directory before the body ran, and a writer that created one would
    let a mistyped path acquire a tree nothing else knows about.
    """
    entries = record.get("entries")
    if isinstance(entries, list):
        record = {**record, "entries": sorted(entries, key=_entry_identifier)}
    Path(path).write_text(json.dumps(record, sort_keys=True, indent=2) + "\n", encoding="utf-8")


def _entry_identifier(entry: object) -> str:
    """The identifier an entry object is ordered by, an entry that states none sorting first as empty text."""
    return str(entry["id"]) if isinstance(entry, Mapping) and "id" in entry else ""


def read_record(path: str | Path) -> dict[str, object]:
    """Read the record at `path`, refusing a document with no `rule` or with another MAJOR.

    The document returned is the file's own object: a key this version does not know is returned beside the
    ones it does, so a reader of 1.x reads a 1.1 record without dropping the field the later version added.
    """
    file = Path(path)
    try:
        text = file.read_text(encoding="utf-8")
    except FileNotFoundError:
        raise CitationRecordError(f"{file}: no citation record, so the run this file belongs to wrote none") from None
    except UnicodeDecodeError as error:
        raise CitationRecordError(f"{file}: is not UTF-8 text ({error}), so no value in it can be read") from None
    try:
        document = json.loads(text)
    except json.JSONDecodeError as error:
        raise CitationRecordError(f"{file}: is not JSON ({error})") from None
    if not isinstance(document, dict):
        raise CitationRecordError(f"{file}: is not one JSON object, and a record is one object")
    rule = document.get("rule")
    if not isinstance(rule, str) or not rule.strip():
        raise CitationRecordError(f"{file}: carries no rule, so no reader can say which form it is")
    name, _, version = rule.partition(":")
    if name != RECORD_NAME:
        raise CitationRecordError(f"{file}: declares rule {rule!r}, and this reader reads {RECORD_NAME!r} records")
    if version.split(".")[0] != RECORD_MAJOR:
        raise CitationRecordError(
            f"{file}: declares rule {rule!r}, and this reader reads the {RECORD_MAJOR}.x form: a MAJOR is compared "
            "as an exact string so a later version's record is refused rather than misread, while a MINOR travels"
        )
    return document


def _entry_record(item: Disposition, bibliographic: Mapping[str, object]) -> dict[str, object]:
    """One entry's object: its identifier, its register fields, its disposition, its grounds, its counts and its producers."""
    entry = item.entry
    return {
        "id": entry.id,
        "disposition": item.disposition,
        "grounds": list(item.grounds),
        "policy": entry.policy,
        "relation": entry.relation,
        "basis": entry.basis,
        "first_implemented": entry.first_implemented,
        "first_implementation": entry.first_implementation,
        "equations": list(entry.equations),
        "bound": item.bound,
        "conforming": item.conforming,
        "producers": list(item.producers),
        "bibliographic": dict(bibliographic),
    }
