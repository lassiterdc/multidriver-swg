"""The citation embedder: the record by value, `references` derived from it, and the identifier left unchanged.

Class: NEW CAPABILITY. `citations` does not exist on the pre-change tree, so a pre-change run is a collection error; each
test names the plausible wrong implementation it is red under.
"""

from __future__ import annotations

import json

import numpy as np
import pytest
import xarray as xr

from multidriver_swg.boundary_condition_output.citations import CitationRefusal, embed_citations
from multidriver_swg.boundary_condition_output.identity import identify
from multidriver_swg.boundary_condition_output.registry import check_attributes
from multidriver_swg.boundary_condition_output.writer import GateInputs, Publication

INPUTS = GateInputs(occurrence_record={"n_synthetic_years": 1}, route_side="current")
RECORD = {
    "schema": "method-citations:1.0",
    "entries": [
        {"identifier": "alpha-2001", "title": "Zeta é", "disposition": "derived-from"},
        {"identifier": "beta-2010", "disposition": "converges-with"},
    ],
}


def publication() -> Publication:
    dataset = xr.Dataset(
        {"depth": (("event",), np.arange(3, dtype="float64"), {"units": "mm"})},
        attrs={"scenario_id": "s1", "n_synthetic_years": np.int64(1)},
    )
    return Publication(dataset, kind="design_storm_catalog", inputs=INPUTS)


def test_the_record_is_embedded_as_sorted_key_compact_utf8_json() -> None:
    """The attribute is the exact `sort_keys`, compact-separator, non-ASCII-preserving serialization of the record.

    Killed by: default separators, unsorted keys, or `ensure_ascii` escaping, any of which changes the stored bytes.
    """
    embedded = embed_citations(publication(), RECORD).dataset.attrs["method_citation_record"]

    assert embedded == (
        '{"entries":[{"disposition":"derived-from","identifier":"alpha-2001","title":"Zeta é"},'
        '{"disposition":"converges-with","identifier":"beta-2010"}],"schema":"method-citations:1.0"}'
    )
    assert json.loads(embedded) == RECORD


def test_references_is_the_comma_separated_identifiers_of_the_record() -> None:
    """`references` lists each entry's identifier, in record order, joined by a bare comma.

    Killed by: deriving it from a different field, sorting it apart from the record, or joining with a space.
    """
    embedded = embed_citations(publication(), RECORD)

    assert embedded.dataset.attrs["references"] == "alpha-2001,beta-2010"


def test_a_correction_to_the_record_leaves_the_identifier_unchanged() -> None:
    """Embedding, and re-embedding a corrected record, changes neither the publication's identifier.

    Killed by: serializing either attribute into the identifier, so a citation correction renames the dataset.
    """
    bare = identify(publication())
    corrected = {**RECORD, "entries": [{"identifier": "gamma-1999"}]}

    first = embed_citations(publication(), RECORD)
    second = embed_citations(publication(), corrected)

    assert first.dataset.attrs["method_citation_record"] != second.dataset.attrs["method_citation_record"]
    assert identify(first) == identify(second) == bare


def test_embedding_leaves_the_callers_publication_unchanged_and_keeps_its_other_attributes() -> None:
    """The input publication keeps its attributes; the result adds the two and keeps the rest.

    Killed by: mutating the caller's dataset attributes, or replacing the attribute dict and losing `scenario_id`.
    """
    original = publication()

    embedded = embed_citations(original, RECORD)

    assert set(original.dataset.attrs) == {"scenario_id", "n_synthetic_years"}
    assert set(embedded.dataset.attrs) == {"scenario_id", "n_synthetic_years", "method_citation_record", "references"}
    assert embedded.kind == original.kind
    assert embedded.inputs is original.inputs


def test_an_embedded_catalog_still_passes_the_attribute_check_of_its_kind() -> None:
    """Both attributes are declared for the design-storm catalog, so `check_attributes` accepts them.

    Killed by: a registry row whose `kinds` omits the catalog, which makes the gate refuse every embedded publication.
    """
    check_attributes(embed_citations(publication(), RECORD).dataset, "design_storm_catalog")


@pytest.mark.parametrize(
    "record",
    [
        {"schema": "method-citations:1.0"},
        {"entries": "alpha"},
        {"entries": [{"title": "no identifier"}]},
        {"entries": [{"identifier": ""}]},
        {"entries": [{"identifier": "a,b"}]},
    ],
    ids=["no-entries", "entries-not-a-list", "no-identifier", "empty-identifier", "comma-in-identifier"],
)
def test_a_record_with_no_derivable_references_is_refused(record: dict[str, object]) -> None:
    """A record whose identifiers cannot be listed is refused rather than embedded with an empty or split `references`.

    Killed by: writing an empty `references`, or an identifier containing a comma that a reader splits in two.
    """
    with pytest.raises(CitationRefusal):
        embed_citations(publication(), record)


def test_a_record_that_is_not_json_is_refused() -> None:
    """A record holding a value JSON cannot store is refused as a citation refusal.

    Killed by: leaking a bare `TypeError` out of the gate route instead of a refusal naming the record.
    """
    with pytest.raises(CitationRefusal, match="JSON"):
        embed_citations(publication(), {"entries": [{"identifier": "a", "when": object()}]})
