"""The citation embedder: the citation record written by value, and `references` derived from it.

`embed_citations(publication, record)` writes the citation record of `method-attribution` as one UTF-8 JSON
string with sorted keys and compact separators to the root attribute `method_citation_record`, and writes the
comma-separated source identifiers of the record to the root attribute `references`. It is the one owner of that
derivation: no other module writes either attribute. The record already carries its own `method-citations:MAJOR.MINOR`
token, so embedding it by value embeds the token.

Neither attribute is read by `identity.identify` (the root attributes it serializes are listed in its docstring), so a
citation correction leaves a publication's identifier unchanged.
"""

from __future__ import annotations

import json
from collections.abc import Mapping
from dataclasses import replace
from typing import TYPE_CHECKING, Any

from multidriver_swg.boundary_condition_output.writer import PublicationRefusal

if TYPE_CHECKING:
    from multidriver_swg.boundary_condition_output.writer import Publication

CITATION_ATTRIBUTE = "method_citation_record"
REFERENCES_ATTRIBUTE = "references"
ENTRIES_KEY = "entries"
IDENTIFIER_KEY = "identifier"


class CitationRefusal(PublicationRefusal):
    """A citation record the embedder cannot write by value or derive `references` from."""


def serialize_record(record: Mapping[str, Any]) -> str:
    """The record as the one JSON string the root attribute holds: sorted keys, compact separators, UTF-8 text."""
    try:
        return json.dumps(record, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
    except (TypeError, ValueError) as error:
        raise CitationRefusal(f"the citation record is not JSON-serializable: {error}") from error


def source_identifiers(record: Mapping[str, Any]) -> tuple[str, ...]:
    """The identifier of each entry of `record`, in the record's order (the record orders its entries by identifier)."""
    entries = record.get(ENTRIES_KEY) if isinstance(record, Mapping) else None
    if not isinstance(entries, list):
        raise CitationRefusal(f"the citation record must hold a list under {ENTRIES_KEY!r}")
    identifiers: list[str] = []
    for position, entry in enumerate(entries):
        identifier = entry.get(IDENTIFIER_KEY) if isinstance(entry, Mapping) else None
        if not isinstance(identifier, str) or not identifier or "," in identifier:
            raise CitationRefusal(
                f"entry {position} of the citation record must hold a non-empty {IDENTIFIER_KEY!r} text without a comma,"
                f" not {identifier!r}"
            )
        identifiers.append(identifier)
    return tuple(identifiers)


def embed_citations(publication: Publication, record: Mapping[str, Any]) -> Publication:
    """`publication` with `record` embedded by value and `references` derived from it.

    Raises `CitationRefusal` for a record that is not JSON-serializable or whose entries do not each state an
    identifier. The caller's publication is not changed; the returned one shares its tables and replaces the root
    attributes `method_citation_record` and `references`.
    """
    serialized = serialize_record(record)
    references = ",".join(source_identifiers(record))
    dataset = publication.dataset.copy(deep=False)
    dataset.attrs = {**publication.dataset.attrs, CITATION_ATTRIBUTE: serialized, REFERENCES_ATTRIBUTE: references}
    return replace(publication, dataset=dataset)


__all__ = ["CitationRefusal", "embed_citations", "serialize_record", "source_identifiers"]
