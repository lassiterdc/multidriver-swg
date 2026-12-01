"""Cross-boundary tests for the register hook and the version substitution: the rendering of an entry the author's own file can legitimately state, and the versions the notice must cover.

The site-build checks drive the build with a clean entry and the version function with three or four
well-formed versions, so each passes while the hook mis-renders an entry whose fields are not a single
plain line, or reads a pre-release version as a release. These checks load the hook by path, as the
corpus harness does, and call its two renderers directly, so they cost no site build.

They are deliberately not a second copy of the build checks: those own the five builds and the three
versions the page states, and a restatement would add runtime and no check.
"""

from __future__ import annotations

import importlib.util
from pathlib import Path
from types import ModuleType

import pytest

REPOSITORY = Path(__file__).resolve().parents[2]
HOOK_FILE = REPOSITORY / "mkdocs_hooks.py"

NOTICE_HEADING = "Unreleased version"
PAGE = "{toolkit_version_notice}\n"


def _hook() -> ModuleType:
    """The build hook, loaded from its file by path and registered under no module name."""
    spec = importlib.util.spec_from_file_location("register_hook_under_test", HOOK_FILE)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_an_entry_whose_field_spans_lines_still_renders_as_one_table_row() -> None:
    """Property: one `[[entry]]` renders as exactly one row of the table, whatever line breaks its fields carry.

    Source: the hook "renders one entry per `[[entry]]` table by its `id`, `title`, `author`,
    `issued` and `DOI` or `URL`".
    Class: an entry whose `title` is a TOML multi-line string, a form the register's author may write for
    a long title; two entries are rendered so a split row also shows as a changed row count.
    Why it is required: a table row ends at the line break, so a title carrying one cuts the row in two,
    the second half is read as prose or as a malformed row, and the entry's author, date and reference
    fall out of their columns on a page the strict build still accepts.
    Killed by: escaping the pipe in a cell and no line break.
    Second correct implementation: replacing each run of whitespace in a cell with one space, or
    rendering a break as `<br>`; the row count and the one-row-per-entry property hold.
    """
    hook = _hook()
    entries = [
        {"id": "first-entry", "title": "A long title\nthat spans two lines", "author": "Author One"},
        {"id": "second-entry", "title": "Another", "author": "Author Two"},
    ]

    rendered = hook.render_register(entries)

    rows = [line for line in rendered.splitlines() if line.startswith("|")]
    assert len(rows) == 2 + len(entries), rendered
    assert all(line.endswith("|") for line in rows), rendered
    first_row = next(line for line in rows if "first-entry" in line)
    assert "Author One" in first_row, rendered


@pytest.mark.parametrize(
    "doi",
    ["https://doi.org/10.5281/zenodo.1234567", "doi:10.5281/zenodo.1234567"],
)
def test_a_doi_written_with_its_resolver_or_scheme_prefix_links_to_the_resolver_once(doi: str) -> None:
    """Property: an entry's `DOI` link resolves to `https://doi.org/` followed by the bare DOI, never a prefix stacked on a prefix.

    Source: the entry's reference is its `DOI` or `URL`, "the reference that resolves it".
    Class: a `DOI` value written in the two forms a DOI is commonly copied in: the resolver URL and the
    `doi:` scheme form, beside the bare form.
    Why it is required: the register's author copies a DOI from a paper or from a citation file, and both
    of those carry a prefix; a link built by concatenating the resolver onto either is a dead link on a
    page whose whole purpose is to point at the reference.
    Killed by: formatting `https://doi.org/{value}` with the field as written.
    Second correct implementation: stripping a leading resolver URL or `doi:` before building the link, or
    linking the value unchanged when it already is a URL; the target holds one resolver and the bare DOI.
    """
    hook = _hook()

    rendered = hook.render_register([{"id": "a-entry", "title": "T", "author": "A", "issued": "2026", "DOI": doi}])

    assert "10.5281/zenodo.1234567" in rendered, rendered
    assert "doi.org/https" not in rendered, rendered
    assert "doi.org/doi:" not in rendered, rendered
    assert "doi.org/https://" not in rendered and "doi.org/doi.org" not in rendered, rendered


@pytest.mark.parametrize("version", ["0.2.0rc1.post1", "0.2.0b2.post1", "0.2.0a1.post3"])
def test_a_post_release_of_a_pre_release_still_carries_the_notice(version: str) -> None:
    """Property: a version that carries an `aN`, `bN` or `rcN` segment renders the notice even when a `.postN` segment follows it.

    Source: the notice renders "when that version carries a PEP 440 `.devN`, `aN`, `bN` or `rcN`
    suffix"; PEP 440 orders `1.0rc1.post1` after `1.0rc1` and before `1.0`, so it names no release.
    Class: the normalized versions that follow a pre-release with a post-release segment.
    Why it is required: the suffix test is anchored at the end of the string, so a segment followed by
    anything is not seen; the page then states the two release commands as working for a version no
    release holds, which is the false statement the notice exists to prevent.
    Killed by: an end-anchored suffix test with no allowance for the segments that may follow the
    pre-release segment.
    Second correct implementation: parsing the version with a PEP 440 parser and reading its pre and dev
    fields; every version here has a pre-release field and renders the notice.
    """
    hook = _hook()

    rendered = hook.substitute_version(PAGE, version)

    assert NOTICE_HEADING in rendered, rendered
