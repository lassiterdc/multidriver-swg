"""Render one citation record as one HTML section: the legend, the counts, and three tables of works.

The section is rendered from the RECORD alone, never from the register, the run's directories or the clock, so
the page a reader sees is a function of one document: two runs that write the same record write the same
bytes, and a reader comparing two pages compares the two runs. Every value is escaped on the way in, because
identifiers, titles and producer names come from files rather than from this module.

Three tables, and an entry appears in exactly one of them by its relation: "Methods taken from these works"
for `derived-from`, "Methods that match these works and were not taken from them" for `converges-with`, and
"Works whose relation to the code is not recorded" for an entry that states none. Each row shows the
identifier, the reference in the fixed layout `docs/citation-section.md` states, the policy, the disposition
with the grounds of every equation that did not conform, the bound and conforming counts, and the producers
that recorded it.

The word "independently" appears only where it is earned: on a `converges-with` row whose
`first_implemented` precedes its `issued` date, beside that date and the artifact it names. A row whose first
implementation came after the work's publication does not carry it, because the two arrived at the method in
one order rather than the other and the page must not say otherwise.

The legend states the relation mapping once for the whole page, and the counts block states the tag count with
the three statements no run measures. Nothing on the page is a time, a host or a job name.

Not established: that a relation an entry states is true, that a reference's fields are correct, or that the
counts cover the works the run used rather than the works it recorded. The page renders the record; what the
record's values are worth is the resolution's and the register's question.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from html import escape

from multidriver_swg.method_attribution.citation_record import RELATION_MAPPING, UNMEASURED

TAKEN_FROM = "Methods taken from these works"
REACHED_INDEPENDENTLY = "Methods that match these works and were not taken from them"
UNRECORDED = "Works whose relation to the code is not recorded"

TITLE = "Methods used by this run"

# A year, month or day is a handful of digits; a longer run of them is not a date part, and converting it
# would raise once it passes the interpreter's own int-conversion limit, so this reader declines it instead.
MAXIMUM_DATE_DIGITS = 9


def render(record: Mapping[str, object]) -> str:
    """Render `record` as one HTML document: a legend, the counts, and the three tables."""
    entries = [entry for entry in record.get("entries", []) if isinstance(entry, Mapping)]
    tables = (
        (TAKEN_FROM, [entry for entry in entries if entry.get("relation") == "derived-from"]),
        (REACHED_INDEPENDENTLY, [entry for entry in entries if entry.get("relation") == "converges-with"]),
        (UNRECORDED, [entry for entry in entries if entry.get("relation") not in ("derived-from", "converges-with")]),
    )
    parts = [
        "<!DOCTYPE html>",
        '<html lang="en">',
        "<head>",
        '<meta charset="utf-8">',
        f"<title>{escape(TITLE)}</title>",
        "</head>",
        "<body>",
        f"<h1>{escape(TITLE)}</h1>",
        _legend(record),
        _counts(record),
    ]
    parts += [_table(heading, rows) for heading, rows in tables]
    parts += ["</body>", "</html>"]
    return "\n".join(parts) + "\n"


def reference(entry: Mapping[str, object]) -> str:
    """The fixed layout of one work's reference, from the entry's `bibliographic` object.

    `{authors} ({year}). {title}. {container} {volume}({issue}), {page}. {locator}`, each segment omitted when
    the work does not state it, and the trailing full stop dropped from a segment that already ends in one. An
    entry with no bibliographic field at all renders as its identifier alone, which is what a row can honestly
    say about a work the register states nothing about.
    """
    bibliographic = entry.get("bibliographic")
    if not isinstance(bibliographic, Mapping):
        return str(entry.get("id", ""))
    segments: list[str] = []
    authors = _authors(bibliographic.get("author"))
    year = _year(bibliographic.get("issued"))
    if authors or year:
        segments.append(f"{authors} ({year})".strip())
    title = _text(bibliographic.get("title"))
    if title:
        segments.append(title)
    container = _container(bibliographic)
    if container:
        segments.append(container)
    locator = _locator(bibliographic)
    if locator:
        segments.append(locator)
    text = ". ".join(_unfullstopped(segment) for segment in segments)
    return f"{text}." if text else str(entry.get("id", ""))


def _legend(record: Mapping[str, object]) -> str:
    """The page's legend: the relation mapping the record states, once for the whole page."""
    mapping = record.get("relation_mapping") or RELATION_MAPPING
    return f'<p class="legend">{escape(str(mapping))}</p>'


def _counts(record: Mapping[str, object]) -> str:
    """The page's counts: how many tags the scan read, and the three statements no run measures."""
    tag_count = record.get("tag_count", 0)
    modules = record.get("modules_scanned", 0)
    unmeasured = record.get("unmeasured") or list(UNMEASURED)
    items = "".join(f"<li>{escape(str(statement))}</li>" for statement in unmeasured)
    return (
        f'<p class="counts">method tags read {escape(str(tag_count))} over modules parsed {escape(str(modules))}</p>'
        f'<ul class="unmeasured">{items}</ul>'
    )


def _table(heading: str, entries: list[Mapping[str, object]]) -> str:
    """One table of works under `heading`, one row per entry, with a stated count of its rows."""
    rows = "".join(_row(entry) for entry in entries)
    return (
        f'<table class="citation">\n<caption>{escape(heading)} ({len(entries)})</caption>\n'
        "<thead><tr><th>Identifier</th><th>Reference</th><th>Policy</th><th>Disposition</th>"
        "<th>Bound</th><th>Conforming</th><th>Producers</th></tr></thead>\n"
        f"<tbody>{rows}</tbody>\n</table>"
    )


def _row(entry: Mapping[str, object]) -> str:
    """One row: the identifier, the reference, the policy, the disposition with its grounds, the counts and the producers."""
    grounds = entry.get("grounds") or []
    disposition = escape(str(entry.get("disposition", "")))
    if grounds:
        disposition = f"{disposition}: " + "; ".join(escape(str(ground)) for ground in grounds)
    return (
        "<tr>"
        f"<td>{escape(str(entry.get('id', '')))}</td>"
        f"<td>{escape(reference(entry))}{_independently(entry)}</td>"
        f"<td>{escape(str(entry.get('policy', '')))}</td>"
        f"<td>{disposition}</td>"
        f"<td>{escape(str(entry.get('bound', 0)))}</td>"
        f"<td>{escape(str(entry.get('conforming', 0)))}</td>"
        f"<td>{escape(', '.join(str(producer) for producer in entry.get('producers') or []))}</td>"
        "</tr>"
    )


def _independently(entry: Mapping[str, object]) -> str:
    """` independently, first implemented {date} in {artifact}` where the record earns the word, else nothing.

    Earned on a `converges-with` entry whose `first_implemented` date precedes its work's `issued` date: the
    code reached the method before the work stated it, which is what the word means. The two dates are
    compared part by part to the precision the `issued` date states, so a first implementation in January of
    a year the work was issued in June is ahead of it and earns the word, while one issued on the same day or
    later does not. A date the entry does not state, or one the work precedes, earns nothing.
    """
    if entry.get("relation") != "converges-with":
        return ""
    first = _text(entry.get("first_implemented"))
    bibliographic = entry.get("bibliographic")
    issued = _date_parts(bibliographic.get("issued")) if isinstance(bibliographic, Mapping) else ()
    if not _precedes(_iso_parts(first), issued):
        return ""
    artifact = _text(entry.get("first_implementation"))
    suffix = f" in {escape(artifact)}" if artifact else ""
    return f" independently, first implemented {escape(first)}{suffix}"


def _precedes(first: tuple[int, ...], issued: tuple[int, ...]) -> bool:
    """Whether `first` precedes `issued` at the precision `issued` states: the first differing part decides."""
    if not first or not issued:
        return False
    for mine, theirs in zip(first, issued, strict=False):
        if mine != theirs:
            return mine < theirs
    return False


def _authors(value: object) -> str:
    """`Family, Given; Family2, Given2` for the work's author list, each name omitted when the work states none."""
    if not isinstance(value, list):
        return ""
    names = []
    for author in value:
        if not isinstance(author, Mapping):
            continue
        family, given = _text(author.get("family")), _text(author.get("given"))
        names.append(f"{family}, {given}" if given else family)
    return "; ".join(name for name in names if name)


def _year(value: object) -> str:
    """The year of a CSL `{ date-parts = [[year, ...]] }` value, or empty text when it states none."""
    parts = _date_parts(value)
    return str(parts[0]) if parts else ""


def _date_parts(value: object) -> tuple[int, ...]:
    """The leading readable year, month and day a CSL `{ date-parts = [[...]] }` value states.

    The parts are read in order and reading stops at the first one that is not a whole number, so a date
    whose year is readable still states its year when its month or day holds a value nobody can read.
    """
    if not isinstance(value, Mapping):
        return ()
    parts = value.get("date-parts")
    if not isinstance(parts, list) or not parts:
        return ()
    first = parts[0]
    if not isinstance(first, list):
        return ()
    return _whole_numbers(first)


def _iso_parts(value: str) -> tuple[int, ...]:
    """The year, month and day an ISO `YYYY-MM-DD` date states, or nothing when `value` is not one.

    Every piece must be a whole number written in ASCII digits: a piece that merely looks numeric, as a
    superscript or a digit of another script does to `str.isdigit`, makes the whole text not a date.
    """
    pieces = value.split("-")
    if not 0 < len(pieces) <= 3:
        return ()
    numbers: list[int] = []
    for piece in pieces:
        number = _whole_number(piece)
        if number is None:
            return ()
        numbers.append(number)
    return tuple(numbers)


def _whole_numbers(values: Sequence[object]) -> tuple[int, ...]:
    """The leading whole numbers of `values`, stopping at the first one that is not a whole number."""
    numbers: list[int] = []
    for value in values:
        number = _whole_number(value)
        if number is None:
            break
        numbers.append(number)
    return tuple(numbers)


def _whole_number(value: object) -> int | None:
    """`value` as a whole number written in ASCII digits, or `None` when it is not one.

    A run of more than `MAXIMUM_DATE_DIGITS` digits is not a date part: it is treated as unreadable rather
    than converted, because a conversion of a very long text is refused by the interpreter and this reader
    must never raise on a value it can simply decline.
    """
    if isinstance(value, bool):
        return None
    if isinstance(value, int):
        return value
    if isinstance(value, str) and len(value) <= MAXIMUM_DATE_DIGITS and value.isascii() and value.isdigit():
        return int(value)
    return None


def _container(bibliographic: Mapping[str, object]) -> str:
    """The container-title with its volume, issue and page, each piece omitted when the work does not state it."""
    container, volume, issue = (
        _text(bibliographic.get("container-title")),
        _text(bibliographic.get("volume")),
        _text(bibliographic.get("issue")),
    )
    page = _text(bibliographic.get("page"))
    text = container
    if volume:
        text = f"{text} {volume}" if text else volume
        if issue:
            text = f"{text}({issue})"
    elif issue:
        text = f"{text} ({issue})" if text else f"({issue})"
    if page:
        text = f"{text}, {page}" if text else page
    return text


def _locator(bibliographic: Mapping[str, object]) -> str:
    """`DOI: {doi}` or `URL: {url}`, the DOI first when the work states both."""
    doi, url = _text(bibliographic.get("DOI")), _text(bibliographic.get("URL"))
    if doi:
        return f"DOI: {doi}"
    return f"URL: {url}" if url else ""


def _unfullstopped(segment: str) -> str:
    """`segment` without a trailing full stop, so joining segments does not double one."""
    return segment[:-1] if segment.endswith(".") else segment


def _text(value: object) -> str:
    """`value` as text with surrounding whitespace removed, or empty text when it is not a string."""
    return value.strip() if isinstance(value, str) else ""
