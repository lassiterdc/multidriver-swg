"""The method register's page is rendered from the register file at build time, and a foreign schema fails the build.

The page a reader opens is written by the site's build hook, so the register's content is stated once,
in the file the owning package writes, and the page carries no hand-kept copy to drift. An absent file
and a file holding no entry render one sentence, because the register may legitimately hold no entry
and the file arrives with the package that owns it. A file at the hook's path names its entry on the
page, and the same file with the hook pointed elsewhere names none, which is what makes the page
evidence of the path the hook reads. A register written in another schema major fails the build rather
than rendering as though it were this one.

Every build here is a copy of the site carrying its own package copy, so the register can be placed at
the hook's path without writing into the checkout.
"""

from __future__ import annotations

import os
import re
import shutil
import subprocess
import sys
from pathlib import Path

REPOSITORY = Path(__file__).resolve().parents[2]

CONFIG_FILE = "mkdocs.yml"
DOCS_DIRECTORY = "docs"
SOURCE_DIRECTORY = "src"
PACKAGE_DIRECTORY = "multidriver_swg"
HOOK_FILE = "mkdocs_hooks.py"
VERSION_FILE = "pyproject.toml"
PAGE_HTML = Path("method-register") / "index.html"
REGISTER_RELATIVE_PATH = Path(SOURCE_DIRECTORY) / PACKAGE_DIRECTORY / "method_attribution" / "method_register.toml"
REGISTER_CONSTANT = re.compile(r"^REGISTER_PATH = .*$", re.MULTILINE)

EMPTY_STATE_SENTENCE = "No method is recorded in the register yet."
MARKER = "<!-- method-register -->"
ENTRY_ID = "author-year-words"
ENTRY_TITLE = "Storm surge selection by annual count"
ZERO_ENTRY_REGISTER = """rule = "method-register"
schema = "1.0"
content_revision = 1
"""
ONE_ENTRY_REGISTER = f"""rule = "method-register"
schema = "1.0"
content_revision = 1

[[entry]]
id = "{ENTRY_ID}"
title = "{ENTRY_TITLE}"
author = "A. Author"
issued = "2026-01-01"
DOI = "10.5555/example"
"""
FOREIGN_SCHEMA_REGISTER = ONE_ENTRY_REGISTER.replace('schema = "1.0"', 'schema = "2.0"')

# The theme prints a maintenance notice of its own on every build, which reaches the terminal and not
# mkdocs' warning channel; silencing it keeps a build's output to what these tests assert on.
BUILD_ENVIRONMENT = {**os.environ, "NO_MKDOCS_2_WARNING": "1"}
BUILD_TIMEOUT_SECONDS = 300


def _site_copy(destination: Path) -> Path:
    """Copy the site, its build hook and its package under `destination`, returning the copy's config.

    The package is copied rather than linked so each test can place a register at the hook's own path
    inside the copy; the version file is copied because the hook reads the working version from it.
    """
    ignore = shutil.ignore_patterns("__pycache__")
    shutil.copytree(REPOSITORY / DOCS_DIRECTORY, destination / DOCS_DIRECTORY)
    shutil.copytree(
        REPOSITORY / SOURCE_DIRECTORY / PACKAGE_DIRECTORY,
        destination / SOURCE_DIRECTORY / PACKAGE_DIRECTORY,
        ignore=ignore,
    )
    for name in (CONFIG_FILE, HOOK_FILE, VERSION_FILE):
        shutil.copy2(REPOSITORY / name, destination / name)
    return destination / CONFIG_FILE


def _place_register(root: Path, document: str) -> Path:
    """Write `document` at the hook's register path inside the copy at `root`."""
    path = root / REGISTER_RELATIVE_PATH
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(document, encoding="utf-8")
    return path


def _point_register_elsewhere(root: Path) -> None:
    """Rewrite the copy's hook so its register path constant names a file the copy does not hold."""
    hook = root / HOOK_FILE
    text = hook.read_text(encoding="utf-8")
    assert REGISTER_CONSTANT.search(text), f"the copy's hook carries no register path constant to rewrite:\n{text}"
    rewritten = REGISTER_CONSTANT.sub('REGISTER_PATH = REPOSITORY / "register-elsewhere.toml"', text, count=1)
    hook.write_text(rewritten, encoding="utf-8")


def _build(config: Path, root: Path, site_directory: Path) -> subprocess.CompletedProcess[str]:
    """Build the copy's site strictly, from the copy's own root, into `site_directory`."""
    return subprocess.run(
        [sys.executable, "-m", "mkdocs", "build", "--strict", "-f", str(config), "--site-dir", str(site_directory)],
        cwd=root,
        env=BUILD_ENVIRONMENT,
        capture_output=True,
        text=True,
        timeout=BUILD_TIMEOUT_SECONDS,
    )


def _report(completed: subprocess.CompletedProcess[str]) -> str:
    """A build's two streams as one text, which is where its warnings and any traceback are."""
    return f"exit {completed.returncode}\n--- stdout ---\n{completed.stdout}\n--- stderr ---\n{completed.stderr}"


def _page(site_directory: Path) -> str:
    """The built method register page's HTML."""
    return (site_directory / PAGE_HTML).read_text(encoding="utf-8")


def test_a_site_whose_register_is_absent_renders_the_empty_state_sentence(tmp_path: Path) -> None:
    """Property: a site with no register file builds, and its register page carries the empty-state sentence.

    Class: NEW CAPABILITY — the page and the hook are new code, so there is no pre-change red. The
    plausible wrong form fails the build on an absent file, or renders the marker line as an HTML
    comment no reader sees.
    Why: the register file arrives with the package that owns it, so a site built before that package
    lands must still build and must still tell a reader that no method is recorded.
    Kills: refusing an absent file, leaving the marker in the page, or rendering the sentence only for
    an empty file.
    Second implementation: any rendering that carries the sentence once and the marker not at all; the
    sentence is compared as text, never the page's markup around it.
    """
    root = tmp_path / "site"
    config = _site_copy(root)
    completed = _build(config, root, tmp_path / "site-built")

    assert completed.returncode == 0, f"a site with no register file does not build:\n{_report(completed)}"
    page = _page(tmp_path / "site-built")
    assert EMPTY_STATE_SENTENCE in page, page
    assert MARKER not in page, "the page still carries the marker line the hook replaces"


def test_a_register_holding_no_entry_renders_the_same_sentence(tmp_path: Path) -> None:
    """Property: a register with its header and no entry renders the same sentence as an absent file.

    Class: NEW CAPABILITY — the register's own file states the empty case, and the plausible wrong
    form distinguishes it from an absent file, which promises a reader two different empty states.
    Why: the register may legitimately hold no entry, so a page that renders a table header with no
    rows reads as a rendering defect rather than as an empty register.
    Kills: rendering an empty table, or any sentence other than the one an absent file renders.
    Second implementation: any rendering that carries the sentence and no table; the entry is absent,
    so both empty states agree on everything the test reads.
    """
    root = tmp_path / "site"
    config = _site_copy(root)
    _place_register(root, ZERO_ENTRY_REGISTER)
    completed = _build(config, root, tmp_path / "site-built")

    assert completed.returncode == 0, f"a register holding no entry does not build:\n{_report(completed)}"
    page = _page(tmp_path / "site-built")
    assert EMPTY_STATE_SENTENCE in page, page


def test_a_register_entry_at_the_hook_path_is_named_on_the_page(tmp_path: Path) -> None:
    """Property: a one-entry register at the hook's path builds, and the page names the entry.

    Class: NEW CAPABILITY — the plausible wrong form renders a page whose content never reaches the
    build, so the entry is in the file and nowhere a reader looks.
    Why: the page is the register's only reader-facing form, so an entry the page does not name is a
    method the toolkit implements that no reader can find.
    Kills: reading another path, or rendering the file's header and not its entries.
    Second implementation: any page rendering that names the identifier and the title once; the fields
    are compared as text, so another table or list form passes.
    """
    root = tmp_path / "site"
    config = _site_copy(root)
    _place_register(root, ONE_ENTRY_REGISTER)
    completed = _build(config, root, tmp_path / "site-built")

    assert completed.returncode == 0, f"a site with a register entry does not build:\n{_report(completed)}"
    page = _page(tmp_path / "site-built")
    assert ENTRY_ID in page, "the page does not name the register's entry"
    assert ENTRY_TITLE in page, "the page does not name the register's entry title"
    assert EMPTY_STATE_SENTENCE not in page, "the page renders the empty-state sentence beside an entry"


def test_a_hook_pointed_at_another_file_does_not_name_the_entry(tmp_path: Path) -> None:
    """Property: with the entry still in place and the hook's path constant pointed elsewhere, the page names no entry.

    Class: NEW CAPABILITY — this is the failing arm that makes the other arm evidence: a page that
    named the entry whatever the hook read would pass the naming test while proving nothing about the
    path. The plausible wrong form has the page hard-coded, or the hook reading a path of its own.
    Why: the register's path is stated in the hook and in the owning package's plan text, so the page
    must be rendered from the path the hook names and from no other file.
    Kills: reading a fixed content string, or a path the constant does not govern.
    Second implementation: any file elsewhere that holds no entry; the page then renders the same
    sentence as an absent file, and the entry's absence is what the test reads.
    """
    root = tmp_path / "site"
    config = _site_copy(root)
    _place_register(root, ONE_ENTRY_REGISTER)
    _point_register_elsewhere(root)
    completed = _build(config, root, tmp_path / "site-built")

    assert completed.returncode == 0, f"the copy with the hook pointed elsewhere does not build:\n{_report(completed)}"
    page = _page(tmp_path / "site-built")
    assert ENTRY_ID not in page, "the page names an entry the hook's path does not reach"


def test_a_register_in_another_schema_major_fails_the_build(tmp_path: Path) -> None:
    """Property: a register whose schema major is not the rendered one fails the strict build, naming both tokens.

    Class: NEW CAPABILITY — the plausible wrong form reads the entries of a document written to
    another schema, so a page renders fields the register no longer means.
    Why: the schema token is the only statement of what the entries mean, so a page that renders a
    foreign major states facts the file does not.
    Kills: dropping the major comparison, or comparing the whole token so a minor bump fails.
    Second implementation: any message naming the declared token and the rendered major; the exit
    status alone would be met by a build that failed for an unrelated reason, so both are read.
    """
    root = tmp_path / "site"
    config = _site_copy(root)
    _place_register(root, FOREIGN_SCHEMA_REGISTER)
    completed = _build(config, root, tmp_path / "site-built")
    report = _report(completed)

    assert completed.returncode != 0, f"a register in another schema major does not fail the build:\n{report}"
    assert "2.0" in report, f"the failure does not name the declared schema:\n{report}"
    assert "schema major 1" in report, f"the failure does not name the schema major the page renders:\n{report}"
