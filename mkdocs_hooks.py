"""The site's build hook: the method register's page and the working version's tokens.

Two page regions are rendered rather than typed, and this file renders both while the site builds.
The method register page carries a marker line, and the hook replaces it with the entries of the
register file the `method-attribution` package owns: one row per entry, named by its identifier, with
its title, its author, its issue date and the reference that resolves it. An absent register file and
a register holding no entry render the same sentence, because the register may legitimately hold no
entry and the file arrives with the package that owns it.

The working version is stated once, in `pyproject.toml`, so a page carries the token
`{toolkit_version}` and the hook substitutes it with that version; a page that carries
`{toolkit_version_notice}` receives a notice while the version is unreleased and nothing otherwise.

`substitute_version` is the one rendering of both tokens. The corpus harness loads this file by path
and calls that function on a page before running the page's commands, so what a reader sees and what
the corpus runs are one text.
"""

from __future__ import annotations

import re
import tomllib
from collections.abc import Mapping
from pathlib import Path
from typing import Any

REPOSITORY = Path(__file__).resolve().parent

REGISTER_PATH = REPOSITORY / "src" / "multidriver_swg" / "method_attribution" / "method_register.toml"
"""The register the page renders, at the path its owning package states it."""

REGISTER_PAGE = "method-register.md"
"""The page the hook renders, named as its path under the documentation directory."""

REGISTER_MARKER = "<!-- method-register -->"
"""The line the register page carries in place of the entries, which the hook replaces."""

EMPTY_REGISTER_SENTENCE = "No method is recorded in the register yet."

SCHEMA_MAJOR = "1"
"""The register schema's major the page can render; another major is refused by name."""

VERSION_PLACEHOLDER = "{toolkit_version}"
NOTICE_PLACEHOLDER = "{toolkit_version_notice}"

# A pre-release segment is followed by the end of the version in the common case and by a post-release
# segment in the normalized form of a fix made after a pre-release (`1.0rc1.post1`, which PEP 440 orders
# before `1.0`). The optional tail is what keeps that form from reading as a release and hiding the notice.
UNRELEASED_SUFFIX = re.compile(r"(?:^|[0-9])(?:\.dev[0-9]+|a[0-9]+|b[0-9]+|rc[0-9]+)(?:\.post[0-9]+)?$")

DOI_RESOLVER = "https://doi.org/"

# The prefixes a DOI is copied with: the two resolver hosts and the `doi:` scheme form. A value carrying
# one of them is stripped to its bare identifier, because concatenating it onto the resolver would build
# `https://doi.org/https://doi.org/...`, a dead link on a page whose purpose is to resolve.
DOI_PREFIXES = (DOI_RESOLVER, "http://doi.org/", "https://dx.doi.org/", "http://dx.doi.org/", "doi:")

NOTICE = """\
!!! warning "Unreleased version"

    This page was built from {version}, which is not in a release yet. The release commands on this
    page work once that version is published; until then, the route is a clone of the default branch.
"""


class RegisterError(RuntimeError):
    """The register file exists and is not a register this page can render."""


def is_unreleased(version: str) -> bool:
    """Whether `version` carries a development or pre-release suffix, so it names no release yet."""
    return UNRELEASED_SUFFIX.search(version) is not None


def substitute_version(text: str, version: str) -> str:
    """Replace both version tokens of `text`, the notice only while `version` is unreleased."""
    notice = NOTICE.format(version=version) if is_unreleased(version) else ""
    return text.replace(VERSION_PLACEHOLDER, version).replace(NOTICE_PLACEHOLDER, notice)


def project_version(path: Path = REPOSITORY / "pyproject.toml") -> str:
    """`[project] version` of `path`, the one statement of the version a build reads."""
    with path.open("rb") as handle:
        return str(tomllib.load(handle)["project"]["version"])


def read_register(path: Path = REGISTER_PATH) -> list[dict[str, Any]]:
    """Every `[[entry]]` table of the register at `path`, in file order.

    An absent file is no register rather than a defect: the file arrives with the package that owns
    it, and until then the page states that no method is recorded. A file that is present must carry
    the schema token this hook renders, so a register written in another major fails the build rather
    than being read as though it were this one.
    """
    if not path.is_file():
        return []
    with path.open("rb") as handle:
        document = tomllib.load(handle)
    schema = document.get("schema")
    if not isinstance(schema, str):
        raise RegisterError(f"the method register at {path} states no schema token")
    if schema.split(".")[0] != SCHEMA_MAJOR:
        raise RegisterError(
            f"the method register at {path} declares schema {schema} and this page renders schema major {SCHEMA_MAJOR}"
        )
    entries = document.get("entry", [])
    if not isinstance(entries, list):
        raise RegisterError(f"the method register at {path} does not hold entry tables")
    return [entry for entry in entries if isinstance(entry, dict)]


def render_register(entries: list[dict[str, Any]]) -> str:
    """The page body for `entries`: the empty-state sentence, or one table row per entry."""
    if not entries:
        return EMPTY_REGISTER_SENTENCE
    rows = ["| Identifier | Title | Author | Issued | Reference |", "| --- | --- | --- | --- | --- |"]
    rows.extend(
        "| {identifier} | {title} | {author} | {issued} | {reference} |".format(
            identifier=_cell(entry.get("id"), code=True),
            title=_cell(entry.get("title")),
            author=_cell(entry.get("author")),
            issued=_cell(entry.get("issued")),
            reference=_reference(entry),
        )
        for entry in entries
    )
    return "\n".join(rows)


def _cell(value: Any, *, code: bool = False) -> str:
    """One table cell's text: one line, with a pipe escaped so an identifier cannot split its row.

    A field is a TOML string and may be written as a multi-line one, whose line break would end the table
    row and drop the entry's remaining fields to the page as prose. Every run of whitespace is collapsed
    to one space rather than only the break replaced, so a field's indentation does not travel into the
    cell either; the pipe is escaped after that, because the escape itself carries no whitespace.
    """
    if value is None:
        return ""
    text = " ".join(str(value).split()).replace("|", "\\|")
    return f"`{text}`" if code and text else text


def _bare_doi(value: str) -> str:
    """`value` with a leading DOI resolver URL or `doi:` scheme prefix removed, whatever its case.

    A DOI is copied from a paper or a citation file as often as it is typed, and both carry a prefix; the
    comparison is case-insensitive because `DOI:` and `doi:` are the same scheme to a reader copying one.
    """
    identifier = value.strip()
    for prefix in DOI_PREFIXES:
        if identifier.lower().startswith(prefix):
            return identifier[len(prefix) :].strip()
    return identifier


def _reference(entry: Mapping[str, Any]) -> str:
    """The link that resolves an entry: its DOI where it states one, else its URL.

    The DOI is reduced to its bare identifier before the link is built, so a value already carrying a
    resolver or a scheme prefix resolves once instead of twice. An entry stating neither field renders an
    empty reference cell rather than a link to nothing.
    """
    doi = entry.get("DOI")
    if isinstance(doi, str) and doi.strip():
        identifier = _bare_doi(doi)
        if identifier:
            return f"[{identifier}]({DOI_RESOLVER}{identifier})"
    url = entry.get("URL")
    if isinstance(url, str) and url.strip():
        return f"<{url.strip()}>"
    return ""


def on_page_markdown(markdown: str, page: Any, config: Any, files: Any) -> str:
    """Render the register page's marker, then substitute the version tokens of any page."""
    rendered = markdown
    if page.file.src_uri == REGISTER_PAGE:
        rendered = rendered.replace(REGISTER_MARKER, render_register(read_register()))
    if VERSION_PLACEHOLDER in rendered or NOTICE_PLACEHOLDER in rendered:
        rendered = substitute_version(rendered, project_version())
    return rendered
