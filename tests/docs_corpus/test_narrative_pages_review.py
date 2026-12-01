"""Review of the narrative pages: each fact lives on the page that owns it and the others link to it.

The usage page used to walk through the `[version_stacking]` table by hand, a second statement of what
the configuration reference renders from the code. The index and the README used to list pages without
saying what each is for. These checks read the real files and hold the properties that make the pages
agree: no restated field on a narrative page, a link to the reference where the table was, the
reference still naming the toggle fields, every page the index and the README promise linked, and no
relative link pointing at a file that is not in the tree.

The tutorial page is written by a separate piece of work and may not be in the tree yet, so its path is
the one link target the resolution check lets stand unresolved.
"""

from __future__ import annotations

import re
from pathlib import Path

REPOSITORY = Path(__file__).resolve().parents[2]
DOCS = REPOSITORY / "docs"
USAGE = DOCS / "usage.md"
INDEX = DOCS / "index.md"
INSTALLATION = DOCS / "installation.md"
REFERENCE = DOCS / "main-configuration.md"
README = REPOSITORY / "README.md"
HISTORY = REPOSITORY / "HISTORY.md"
NARRATIVE = (USAGE, INDEX, INSTALLATION, README)
PAGES = ("docs/usage.md", "docs/index.md", "README.md")
NOT_YET_WRITTEN = frozenset({DOCS / "tutorial.md"})

LINK = re.compile(r"(?<!!)\[[^\]]*\]\((?P<target>[^)\s]+)\)")


def _text(path: Path) -> str:
    return path.read_text(encoding="utf-8")


def _targets(path: Path) -> list[str]:
    """Return the relative file target of each inline link in `path`, without any `#fragment`."""
    found: list[str] = []
    for matched in LINK.finditer(_text(path)):
        target = matched.group("target").split("#", 1)[0]
        if target and not re.match(r"^[a-z][a-z0-9+.-]*:", target):
            found.append(target)
    return found


def _unresolved(path: Path) -> list[str]:
    """Return the relative link targets of `path` that are neither a file in the tree nor allowed absent."""
    missing: list[str] = []
    for target in _targets(path):
        resolved = (path.parent / target).resolve()
        if not resolved.is_file() and resolved not in {item.resolve() for item in NOT_YET_WRITTEN}:
            missing.append(target)
    return missing


def _links(path: Path, page: str) -> bool:
    """Whether `path` carries a link whose target file is `page`."""
    return any((path.parent / target).resolve() == (DOCS / page).resolve() for target in _targets(path))


def test_the_usage_page_restates_no_version_stacking_field():
    """Property: the usage page names neither version-stacking field and carries no `[version_stacking]` table block.

    Class: REGRESSION — the pre-change page walks through both fields and shows the table in a fenced block.
    Why it is required: the configuration reference states each field once; a second statement on the
    usage page is the copy that drifts the first time a field changes.
    Killed by: leaving the walk-through, or keeping the fenced example under a new heading.
    Second correct implementation: a usage page that mentions the table only by its heading name.
    """
    text = _text(USAGE)

    assert "rerun_rules" not in text
    assert "allow_mixed_versions" not in text
    assert not re.search(r"^```toml\n(?:.*\n)*?\[version_stacking\]", text, flags=re.MULTILINE)


def test_the_usage_page_links_the_configuration_reference_where_the_walk_through_was():
    """Property: the usage page links the configuration reference, in the section that held the walk-through.

    Class: REGRESSION — the pre-change page has no link to the reference in that section.
    Why it is required: removing a fact without sending the reader to its owner leaves the table
    undocumented from the page a reader is on.
    Killed by: deleting the walk-through and adding no link, or linking from another section.
    Second correct implementation: any link text, with the same target file.
    """
    section = _text(USAGE).split("## Rebuilding chosen rules at a new toolkit commit", 1)[1].split("\n## ", 1)[0]
    targets = [
        (USAGE.parent / matched.group("target").split("#", 1)[0]).resolve() for matched in LINK.finditer(section)
    ]

    assert REFERENCE.resolve() in targets
    assert "version_stacking" in section


def test_no_narrative_page_carries_the_toggle_and_the_reference_still_names_both_fields():
    """Property: the usage, index, installation and README text never name the toggle; the reference names both fields.

    Class: REGRESSION — keeps the toggle's statement on the one page that owns it.
    Why it is required: the toggle is stated once, beside its fields; a narrative page naming it is a
    second statement, and the reference page dropping it would leave it stated nowhere.
    Killed by: copying the toggle's description onto a narrative page, or removing it from the reference.
    Second correct implementation: the reference page naming both fields in any prose or table form.
    """
    for page in NARRATIVE:
        assert "pre_refactor" not in _text(page), f"{page.name} names the toggle"
    reference = _text(REFERENCE)
    assert "pre_refactor_method" in reference
    assert "pre_refactor_pairs" in reference


def test_the_index_links_the_installation_tutorial_usage_configuration_and_api_pages():
    """Property: the index links each of those five pages.

    Class: REGRESSION — the pre-change index lists three pages and not the configuration reference.
    Why it is required: the reference is the one page that documents every field, so a reader starting
    at the index needs a way to it.
    Killed by: an index that drops a link while rewriting its prose.
    Second correct implementation: the same four links in a list or in prose.
    """
    for page in ("installation.md", "tutorial.md", "usage.md", "main-configuration.md", "api.md"):
        assert _links(INDEX, page), f"the index does not link {page}"


def test_the_readme_links_the_installation_tutorial_configuration_and_api_pages():
    """Property: the README links the installation page, the tutorial, the configuration reference and the API page.

    Class: REGRESSION — the pre-change README's documentation section carries one external link only.
    Why it is required: a reader on the repository's front page needs the pages in the order they are used.
    Killed by: a README that links the site root and none of its pages.
    Second correct implementation: the same four links in a list or in prose.
    """
    for page in ("installation.md", "tutorial.md", "main-configuration.md", "api.md"):
        assert _links(README, page), f"the README does not link {page}"


def test_the_readme_keeps_its_licence_section_and_its_site_link():
    """Property: the README still has its licence heading naming the carried licence, and its link to the hosted site.

    Class: REGRESSION — the rewrite edits the documentation section beside the licence section.
    Why it is required: the licence comparison reads that section, and the hosted site link is the
    README's pointer to the full documentation.
    Killed by: an edit that rewrites the section boundary or drops the closing link.
    Second correct implementation: any wording that keeps the heading, the identifier and the link.
    """
    text = _text(README)

    assert re.search(r"^## Licence\s*$", text, flags=re.MULTILINE)
    assert "AGPL-3.0-or-later" in text.split("## Licence", 1)[1]
    assert "https://multidriver-swg.readthedocs.io/" in text


def test_every_relative_link_on_a_narrative_page_resolves_to_a_file():
    """Property: each relative link in the narrative pages points at a file in the tree, the tutorial excepted.

    Class: NEW CAPABILITY — the rewrite adds links to the README and the index.
    Why it is required: the site build checks only the pages under `docs/`, so a README link to a page
    that is not there reads as correct on the repository front page and is dead.
    Killed by: a mistyped page name, or a link to a page that was renamed.
    Second correct implementation: any link whose target file exists.
    """
    broken = {page.name: _unresolved(page) for page in NARRATIVE if _unresolved(page)}

    assert broken == {}


def test_the_link_resolver_refuses_a_link_to_an_absent_file(tmp_path: Path):
    """Property: the resolver above reports a relative link whose file is absent and a fragment-only link as fine.

    Class: HARNESS CONTROL — the check above passes on a tree with no broken link, so it needs one
    that is shown to see a broken link.
    Why it is required: a resolver that never reports anything makes the check above vacuous.
    Killed by: a resolver that strips the whole target or skips relative paths.
    Second correct implementation: any resolver that reports the absent target.
    """
    page = tmp_path / "page.md"
    page.write_text(
        "[a](missing.md) [b](#anchor) [c](https://example.org/x.md) [d](present.md#part)\n", encoding="utf-8"
    )
    (tmp_path / "present.md").write_text("x\n", encoding="utf-8")

    assert _unresolved(page) == ["missing.md"]


def test_the_history_records_the_narrative_change_under_unreleased_added():
    """Property: the unreleased Added list carries a bullet naming the usage page, the index and the README.

    Class: REGRESSION — the change is a user-visible change to three pages and is recorded once.
    Why it is required: the file is the release's one account of what changed.
    Killed by: omitting the entry, or recording it under another heading.
    Second correct implementation: any wording that names the three pages in the one bullet.
    """
    unreleased = _text(HISTORY).split("## [Unreleased]", 1)[1].split("\n## ", 1)[0]
    added = unreleased.split("### Added", 1)[1].split("\n### ", 1)[0]
    named = [bullet for bullet in re.split(r"\n(?=- )", added) if all(page in bullet for page in PAGES)]

    assert len(named) == 1
