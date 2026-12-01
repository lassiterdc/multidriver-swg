"""Tests of the citation section: the three tables, the legend, the counts, and where the word "independently" is earned.

The section is rendered from a record alone, so every arm builds a record here and reads the page back as text.
The three tables are asserted by their headings and by which entry falls under each, the reference by its fixed
layout, and the word "independently" by both sides of the date comparison it turns on.
"""

from __future__ import annotations

from html import escape

from multidriver_swg.method_attribution import citation_section as section_module
from multidriver_swg.method_attribution.citation_record import RELATION_MAPPING, UNMEASURED
from multidriver_swg.method_attribution.citation_section import (
    REACHED_INDEPENDENTLY,
    TAKEN_FROM,
    UNRECORDED,
    reference,
    render,
)

GUMBEL = {
    "id": "gumbel-19-58",
    "disposition": "CITED",
    "grounds": [],
    "policy": "unconditional",
    "relation": "derived-from",
    "basis": "the annual-maximum fit is his",
    "first_implemented": None,
    "first_implementation": None,
    "equations": ["E-01"],
    "bound": 1,
    "conforming": 1,
    "producers": ["observed_record_assembly"],
    "bibliographic": {
        "type": "article-journal",
        "title": "Statistics of Extremes",
        "author": [{"family": "Gumbel", "given": "E. J."}],
        "issued": {"date-parts": [[1958]]},
        "DOI": "10.1214/aoms/1177705677",
        "container-title": "The Annals of Mathematical Statistics",
        "volume": "29",
        "issue": "1",
        "page": "1-13",
    },
}
INDEPENDENT = {
    "id": "someone-19-54",
    "disposition": "CITED",
    "grounds": [],
    "policy": "unconditional",
    "relation": "converges-with",
    "basis": None,
    "first_implemented": "1954-01-31",
    "first_implementation": "the 1954 technical note",
    "equations": [],
    "bound": 0,
    "conforming": 0,
    "producers": ["marginal_distribution_fitting"],
    "bibliographic": {
        "type": "report",
        "title": "A Note on Extremes",
        "author": [{"family": "Someone", "given": "A."}],
        "issued": {"date-parts": [[1958]]},
        "URL": "https://example.org/note",
    },
}
AFTER = {**INDEPENDENT, "id": "later-19-60", "first_implemented": "1964-06-01"}
UNRELATED = {
    "id": "unrecorded-work",
    "disposition": "EXERCISED-BUT-BLOCKED",
    "grounds": ["status not readable"],
    "policy": "on-exercise",
    "relation": None,
    "basis": None,
    "first_implemented": None,
    "first_implementation": None,
    "equations": ["E-02"],
    "bound": 1,
    "conforming": 0,
    "producers": [],
    "bibliographic": {
        "type": "book",
        "title": "An Unrelated Work",
        "author": [{"family": "Other"}],
        "issued": {"date-parts": [[1900]]},
    },
}


def _table_block(page: str, heading: str) -> str:
    """The HTML of the one table whose caption carries `heading`."""
    for block in page.split('<table class="citation">')[1:]:
        if heading in block:
            return block.split("</table>")[0]
    raise AssertionError(f"no table carries the heading {heading!r}")


def _rows_of(page: str, heading: str, *, with_text: bool = False) -> list[str]:
    """The identifier cell of each row of the table under `heading`, or the whole row when `with_text` is set."""
    block = _table_block(page, heading)
    rows = [row for row in block.split("<tr>")[1:] if "<td>" in row]
    if with_text:
        return rows
    return [row.split("<td>")[1].split("</td>")[0] for row in rows]


def _record(*entries: dict[str, object]) -> dict[str, object]:
    """A record over `entries`, its counts and legend fixed for the whole file."""
    return {
        "rule": "method-citations:1.0",
        "relation_mapping": RELATION_MAPPING,
        "tag_count": 3,
        "modules_scanned": 41,
        "unmeasured": list(UNMEASURED),
        "entries": list(entries),
    }


def test_the_page_carries_the_legend_the_counts_and_the_three_headings():
    """Property: the page states the relation mapping, both counts, the three unmeasured statements and the three table headings.

    Class: one entry per relation. Why: the legend and the counts are the page's account of what it can and cannot
    claim, and the three headings are what separates a method taken from a work from one matched to it. Killed by:
    rendering one table, or dropping the unmeasured statements.
    """
    page = render(_record(GUMBEL, INDEPENDENT, UNRELATED))

    assert "are each narrower than CiTO" in page
    assert "usesMethodIn" in page
    assert "method tags read 3 over modules parsed 41" in page
    for statement in UNMEASURED:
        assert escape(statement) in page
    for heading in (TAKEN_FROM, REACHED_INDEPENDENTLY, UNRECORDED):
        assert heading in page


def test_each_entry_appears_under_the_table_of_its_relation_and_only_there():
    """Property: a `derived-from` entry is under the first heading, a `converges-with` one under the second, and an entry with no relation under the third.

    Class: the three relations, one entry each. Why: an entry under two headings would claim two relations, and an
    entry under none would vanish from a page that claims to name every work the run recorded. Killed by: one
    table over every entry. Second correct implementation: reading the rows per table rather than the page's
    whole text.
    """
    page = render(_record(GUMBEL, INDEPENDENT, UNRELATED))

    assert _rows_of(page, TAKEN_FROM) == ["gumbel-19-58"]
    assert _rows_of(page, REACHED_INDEPENDENTLY) == ["someone-19-54"]
    assert _rows_of(page, UNRECORDED) == ["unrecorded-work"]


def test_an_entry_with_no_relation_is_in_the_third_table_only():
    """Property: an entry stating no relation is under the unrecorded heading and under neither of the other two.

    Class: an entry the register records with no relation, which is every work whose relation nobody stated.
    Why: the third table exists so such a work is visible rather than dropped, and a page that also listed it
    under a relation would invent one. Killed by: a fallback row in the first table.
    """
    page = render(_record(UNRELATED))

    assert _rows_of(page, TAKEN_FROM) == []
    assert _rows_of(page, REACHED_INDEPENDENTLY) == []
    assert _rows_of(page, UNRECORDED) == ["unrecorded-work"]


def test_independently_is_rendered_only_where_the_first_implementation_precedes_the_work():
    """Property: "independently" appears for a `converges-with` entry implemented before its work's year, and not for one implemented after.

    Class: two `converges-with` entries that differ only in the order of the two dates, and a `derived-from` entry
    that carries a first date too. Why: the word is the page's strongest claim about a work, so it may appear
    only where the record's dates earn it; a page that always rendered it would say of every matched work that
    the code reached it first. Killed by: rendering the word on the relation alone, or on either date alone.
    """
    page = render(_record(GUMBEL, INDEPENDENT, AFTER))

    rows = _rows_of(page, REACHED_INDEPENDENTLY, with_text=True)
    before = next(row for row in rows if "someone-19-54" in row)
    after = next(row for row in rows if "later-19-60" in row)

    assert "independently" in before
    assert "1954-01-31" in before and "the 1954 technical note" in before
    assert "independently" not in after


def test_a_derived_work_never_carries_the_word():
    """Property: no `derived-from` row carries "independently" even when it states a first implementation.

    Class: a derived work with both first-implementation fields filled, which the register refuses but a record
    could carry. Why: a work the code took the method from cannot be one it reached independently. Killed by: a
    word rendered from the presence of the fields rather than from the relation.
    """
    derived_with_dates = {**GUMBEL, "first_implemented": "1950-01-01", "first_implementation": "an earlier note"}

    rows = _rows_of(render(_record(derived_with_dates)), TAKEN_FROM, with_text=True)

    assert len(rows) == 1
    assert "independently" not in rows[0]


def test_the_reference_is_the_fixed_layout_and_omits_what_the_work_does_not_state():
    """Property: a full reference reads `Family, Given (year). Title. Container volume(issue), page. DOI: …`, and an entry stating fewer fields renders a shorter one.

    Class: a full journal article, and an entry with a title and a year alone. Why: the layout is what a reader
    copies into a manuscript, and a segment rendered for a field the work does not state would put an empty gap
    or a bare separator in it. Killed by: joining segments that are empty.
    """
    assert (
        reference(GUMBEL)
        == "Gumbel, E. J. (1958). Statistics of Extremes. The Annals of Mathematical Statistics 29(1), 1-13. "
        "DOI: 10.1214/aoms/1177705677."
    )
    assert reference({"id": "x", "bibliographic": {"title": "Only a Title", "issued": {"date-parts": [[1900]]}}}) == (
        "(1900). Only a Title."
    )
    assert reference({"id": "bare-work"}) == "bare-work"


def test_a_row_shows_its_identifier_policy_disposition_grounds_and_counts():
    """Property: the blocked row carries its identifier, policy, disposition, its ground and both counts.

    Class: an entry with one unreadable equation. Why: the grounds are the page's only statement of why an entry
    is blocked, and a counts pair with no ground would leave a reader unable to check it. Killed by: rendering
    the disposition and dropping the grounds.
    """
    page = render(_record(UNRELATED))

    assert ">unrecorded-work<" in page
    assert "on-exercise" in page
    assert "EXERCISED-BUT-BLOCKED: status not readable" in page
    assert ">1<" in page and ">0<" in page


def test_the_page_escapes_every_value_it_prints():
    """Property: a title, an identifier and a producer name carrying markup are escaped.

    Class: values that come from files rather than from this module. Why: the page is HTML a reader's browser
    renders, and a title read from a register that carries a tag must be shown rather than interpreted. Killed
    by: composing the page with f-strings and no escaping.
    """
    hostile = {
        **UNRELATED,
        "id": "<script>id</script>",
        "producers": ["<b>rule</b>"],
        "bibliographic": {"title": "<script>title</script>"},
    }

    page = render(_record(hostile))

    assert "<script>" not in page
    assert "&lt;script&gt;title&lt;/script&gt;" in page


def test_the_page_carries_no_time_host_or_job_value():
    """Property: two renders of one record are byte-identical, and neither carries a date the record does not state.

    Class: the same record rendered twice. Why: the section is compared between two runs of one copy, so a value
    read from the clock or the environment would make that comparison meaningless. Killed by: stamping the render
    time or the process's working directory into the page.
    """
    record = _record(GUMBEL)

    first, second = render(record), render(record)

    assert first == second
    assert "generated" not in first.lower()
    assert section_module.TITLE in first
