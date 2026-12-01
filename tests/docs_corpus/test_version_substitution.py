"""The working version is stated once, and both of a page's version tokens render from it.

The version lives in `pyproject.toml`, so a page carries `{toolkit_version}` and the site's build hook
substitutes it with that version; a page that also carries `{toolkit_version_notice}` receives the
unreleased-version notice while the version carries a development or pre-release suffix, and nothing
at all while the version names a release. The corpus harness loads the same function from the same
file, so the page a reader sees and the bytes the corpus runs are one text.
"""

from __future__ import annotations

from pathlib import Path

import pytest

from tests.docs_corpus import harness

REPOSITORY = Path(__file__).resolve().parents[2]
HOOK_FILE = REPOSITORY / harness.HOOK_FILE

VERSION_PLACEHOLDER = "{toolkit_version}"
NOTICE_PLACEHOLDER = "{toolkit_version_notice}"
PAGE = f"""# Install

The release is v{VERSION_PLACEHOLDER}.

{NOTICE_PLACEHOLDER}
"""
NOTICE_HEADING = "Unreleased version"
UNRELEASED_VERSIONS = ("0.2.0.dev0", "0.2.0rc1")
RELEASED_VERSIONS = ("0.2.0", "0.2.0.post1")


def _substitute(text: str, version: str) -> str:
    """Run the site's own substitution, loaded from its build hook by path."""
    return harness.load_substitute_version(HOOK_FILE)(text, version)


@pytest.mark.parametrize("version", UNRELEASED_VERSIONS)
def test_an_unreleased_version_renders_its_notice(version: str) -> None:
    """Property: a development or pre-release version renders into the page and carries the notice.

    Class: NEW CAPABILITY — the substitution and the notice are new code, so there is no pre-change
    red. The plausible wrong form renders a bare version with no notice, leaving a reader the two
    release commands on a version no release holds.
    Why: a page built from an unreleased version states a route a reader cannot complete yet, so the
    notice is what keeps the page true between a version bump and its publication.
    Kills: dropping the notice, or matching only the development suffix and not the pre-release one.
    Second implementation: any notice that names the version and the route; the version's occurrence
    and the heading are asserted, never the sentence around them.
    """
    rendered = _substitute(PAGE, version)

    assert VERSION_PLACEHOLDER not in rendered and NOTICE_PLACEHOLDER not in rendered, rendered
    assert f"v{version}" in rendered, rendered
    assert NOTICE_HEADING in rendered, rendered
    assert rendered.count(version) >= 2, f"the notice does not name the version it was built from:\n{rendered}"
    assert "clone of the default branch" in rendered, rendered


@pytest.mark.parametrize("version", RELEASED_VERSIONS)
def test_a_released_version_renders_no_notice(version: str) -> None:
    """Property: a version that names a release, including a post-release, renders with no notice at all.

    Class: NEW CAPABILITY — the plausible wrong form reads any suffix as unreleased, so a published
    post-release tells a reader its commands do not work yet.
    Why: the notice is a statement about the version, not about the page, so a page that carries it
    under a released version is false; a token replaced by text in the released case leaves the
    notice's own wording on a page that needs none.
    Kills: substituting a placeholder string for the token, or matching a suffix other than the four
    the notice is for.
    Second implementation: any substitution that leaves the page text alone beyond the version; the
    assertions read the two tokens and the notice's heading, not the page's remaining bytes.
    """
    rendered = _substitute(PAGE, version)

    assert VERSION_PLACEHOLDER not in rendered and NOTICE_PLACEHOLDER not in rendered, rendered
    assert f"v{version}" in rendered, rendered
    assert NOTICE_HEADING not in rendered, rendered


def test_a_page_carrying_both_tokens_leaves_neither_literal() -> None:
    """Property: one pass over a page that carries both tokens leaves no literal token behind.

    Class: NEW CAPABILITY — the plausible wrong form substitutes one token and passes the page on, so
    the other renders as text inside the site.
    Why: a literal token in a built page is a fact no reader can use, and the corpus would run the
    token as text while every other check passes.
    Kills: a substitution that returns after the first replacement.
    Second implementation: any order of the two replacements; both tokens are asserted absent.
    """
    rendered = _substitute(PAGE, "0.2.0.dev0")

    assert VERSION_PLACEHOLDER not in rendered, rendered
    assert NOTICE_PLACEHOLDER not in rendered, rendered
