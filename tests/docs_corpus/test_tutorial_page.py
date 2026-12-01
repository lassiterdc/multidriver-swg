"""Tests of the tutorial page: its commands, its quoted numbers, and its blocks on the built page.

The tutorial is the route a reader follows from a clean clone to a finished run, so the properties held
here are the ones that decide whether the page is true: its two commands complete in a copy of the
toolkit at a known commit, every number it quotes is printed by the command the page states for that
number, and every block it marks is rendered as code on the built page rather than as prose.

The page's commands run in `committed_copy`'s copy, with the copy's `src` on `PYTHONPATH`, because the
run's gate compares the commit and the cleanliness of the checkout that holds the running package; a run
against this working tree would be gated by this tree's uncommitted files instead. The copy is built by
a fixture here rather than by the one beside the workflow tests, because a fixture is visible only to the
tests under the directory whose `conftest.py` declares it.

Every test here is NEW CAPABILITY: the page is new, so a regression bar has nothing to be red on. Each
docstring names the plausible wrong page it is red under, the consequence that makes the property
required, and the change to the page that makes the test fail.
"""

from __future__ import annotations

import os
import shutil
import subprocess
import sys
from pathlib import Path

import pytest

from tests.docs_corpus import harness
from tests.workflow.conftest import ToolkitCopy, committed_copy

REPOSITORY = Path(__file__).resolve().parents[2]
PAGE = REPOSITORY / "docs" / "tutorial.md"
CONFIG_FILE = "mkdocs.yml"
DOCS_DIRECTORY = "docs"
SOURCE_DIRECTORY = "src"
PAGE_HTML = Path("tutorial") / "index.html"
RECORD = Path("example") / "run" / "end_of_run" / "record" / "provenance.json"

# The theme prints a maintenance notice of its own on every build. It reaches the terminal and not
# mkdocs' warning channel, so `--strict` does not read it; silencing it keeps a build's output to the
# warnings these tests assert on.
BUILD_ENVIRONMENT = {**os.environ, "NO_MKDOCS_2_WARNING": "1"}
BUILD_TIMEOUT_SECONDS = 300


@pytest.fixture
def toolkit(tmp_path: Path) -> ToolkitCopy:
    """A committed copy of the working toolkit, holding the example, so the gate sees a clean checkout."""
    return committed_copy(tmp_path / "toolkit")


def _environment(toolkit: ToolkitCopy, tmp_path: Path) -> dict[str, str]:
    """The child environment a run of the copy needs: the copy's `src` first, and a cache under the test."""
    environment = dict(os.environ)
    environment["PYTHONPATH"] = str(toolkit.root / "src")
    environment["XDG_CACHE_HOME"] = str(tmp_path / "cache")
    return environment


def _build(config: Path, site_directory: Path) -> subprocess.CompletedProcess[str]:
    """Build the site `config` names into `site_directory`, strictly, from the repository's own root."""
    return subprocess.run(
        [sys.executable, "-m", "mkdocs", "build", "--strict", "-f", str(config), "--site-dir", str(site_directory)],
        cwd=REPOSITORY,
        env=BUILD_ENVIRONMENT,
        capture_output=True,
        text=True,
        timeout=BUILD_TIMEOUT_SECONDS,
    )


def _report(completed: subprocess.CompletedProcess[str]) -> str:
    """A build's two streams as one text, which is where its warnings and any traceback are."""
    return f"exit {completed.returncode}\n--- stdout ---\n{completed.stdout}\n--- stderr ---\n{completed.stderr}"


def _site_copy(destination: Path) -> Path:
    """Copy the site's configuration and pages under `destination`, returning the copy's config.

    The source tree the API page documents is linked beside the copied pages, so the copy builds from
    the code the checkout holds and a failure in it is the copy's content rather than a package the
    copied configuration cannot reach.
    """
    shutil.copytree(REPOSITORY / DOCS_DIRECTORY, destination / DOCS_DIRECTORY)
    shutil.copy2(REPOSITORY / CONFIG_FILE, destination / CONFIG_FILE)
    shutil.copy2(REPOSITORY / "mkdocs_hooks.py", destination / "mkdocs_hooks.py")
    shutil.copy2(REPOSITORY / "pyproject.toml", destination / "pyproject.toml")
    (destination / SOURCE_DIRECTORY).symlink_to(REPOSITORY / SOURCE_DIRECTORY, target_is_directory=True)
    return destination / CONFIG_FILE


def _tutorial_html(site_directory: Path) -> str:
    """The built tutorial page's HTML."""
    return (site_directory / PAGE_HTML).read_text(encoding="utf-8")


def _rendered(page_html: str) -> tuple[str, ...]:
    """Every `<pre>` element's text, stripped, so a block's own whitespace does not decide the comparison."""
    return tuple(text.strip() for text in harness.rendered_blocks(page_html))


def test_the_page_prepares_and_runs_the_example_in_the_copy(toolkit, tmp_path):
    """The page's two blocks complete in the committed copy and leave the record the page walks.

    Class: NEW CAPABILITY -- the tutorial's setup step and run command.
    Why: the page tells a reader that two commands take a clean clone to an end-of-run record; a command
    the copy refuses, or a run that stops before its closing rule, would leave the page describing a run
    nobody can reproduce.
    Reachability: the page's marked block text reaches both commands; the record path asserted here is
    the one the third section names.
    Both states: the assertion turns on the run's closing rule writing its record, a property of the
    toolkit the page describes rather than on any wording the page introduces.
    Invocation isolated: a run resolving from the copy's `src` on `PYTHONPATH` with the copy's commit,
    differing from a run of this tree by the tree the run resolves from.
    Second implementation: a page whose commands spell the installed console script and an absolute
    destination also reaches the record; the assertion reads the record, not the command text.
    What kills it: a command that names a path the setup step does not write, a destination left inside
    the copy, and a configuration the workflow command refuses.
    """
    result = harness.check_page(PAGE, cwd=toolkit.root, env=_environment(toolkit, tmp_path))

    assert (tmp_path / RECORD).is_file()
    assert len(result.blocks) == len(harness.marked_blocks(PAGE.read_text(encoding="utf-8")))


def test_a_copy_of_the_page_with_one_quoted_number_changed_fails(toolkit, tmp_path):
    """A copy of the page that quotes one number differently fails on that number and names it.

    Class: NEW CAPABILITY -- the page's marked numbers.
    Why: a page that quotes a count no command prints drifts silently behind the code it describes, and
    the only place the drift is visible is a command the page itself states.
    Reachability: the first marked number's quoted text is replaced in the page's own bytes, so the
    changed number reaches the comparison the harness makes against its value command.
    Both states: the assertion turns on the command's printed text against the quoted text, which both
    copies of the page carry; only the quoted side differs.
    Invocation isolated: the mutated page runs the same blocks in the same copy, so the tree the run
    resolves from is identical and only the quoted number differs.
    Second implementation: a mutation that changes any other marked number fails the same way; the
    assertion reads the failing number's name rather than the position of the mark.
    What kills it: a harness that returned the page's run without comparing the numbers, or a page
    whose value line prints a constant rather than reading what the run wrote.
    """
    text = PAGE.read_text(encoding="utf-8")
    name, quoted = harness.marked_numbers(text)[0]
    replaced = "0" if quoted != "0" else "1"
    marker = f"{quoted}<!-- corpus-number: {name} -->"
    assert marker in text, f"the page does not carry the first marked number in the expected form: {marker}"

    result = harness.run_page(
        text.replace(marker, f"{replaced}<!-- corpus-number: {name} -->", 1),
        cwd=toolkit.root,
        env=_environment(toolkit, tmp_path),
    )

    assert all(block.exit_code == 0 for block in result.blocks), result.failures()
    assert not result.ok
    assert any(name in failure for failure in result.failures()), result.failures()


def test_every_marked_block_of_the_page_renders_as_code(tmp_path):
    """Every block the page marks is a `<pre>` element of the built tutorial page.

    Class: NEW CAPABILITY -- the page's blocks on the site.
    Why: the corpus harness runs the marked blocks whatever the site does with them, so a block the
    renderer turns into prose would be executed by the tests while a reader saw a sentence.
    Reachability: each marked block's text is searched in the built page's `<pre>` texts, which is where
    a rendered fenced block's text appears.
    Both states: the comparison turns on the built HTML, which exists in both a page that renders its
    blocks and one that does not; only the rendered form differs.
    Invocation isolated: the build reads this checkout's pages and writes its site outside the tree, so
    the page under test is the repository's own bytes.
    Second implementation: a page whose blocks are fenced with `~~~` or carry a language the renderer
    treats as code still passes; the assertion reads the rendered text, not the fence spelling.
    What kills it: a marked block written as an indented paragraph or as inline text, and a marker whose
    block the renderer drops from the page.
    """
    completed = _build(REPOSITORY / CONFIG_FILE, tmp_path / "site")
    assert completed.returncode == 0, f"the checkout's site does not build strictly:\n{_report(completed)}"

    blocks = harness.marked_blocks(PAGE.read_text(encoding="utf-8"))
    assert blocks, "the page marks no block for the corpus to run"
    rendered = _rendered(_tutorial_html(tmp_path / "site"))
    for block in blocks:
        assert block.strip() in rendered, f"the built page does not render this block as code:\n{block}"


def test_a_copy_whose_marked_block_becomes_prose_fails_the_render_check(tmp_path):
    """A copy of the site whose page writes a marked block as prose fails the block-render check.

    Class: NEW CAPABILITY -- the negative half of the render check.
    Why: a render check that passed on any page would be a restatement of the build's exit status, and
    the reader harm the check exists for is a block the renderer leaves as text.
    Reachability: the first marked block's fence and marker are removed in the copy's page, so the same
    block text reaches the renderer as a paragraph.
    Both states: the copy builds strictly in either form, so the assertion turns on the block's absence
    from the built `<pre>` texts rather than on the build's status.
    Invocation isolated: the copy carries this checkout's configuration and pages and links its source
    tree, so the build differs from the checkout's by the mutated page alone.
    Second implementation: any mutation that moves a block out of a fenced form fails the same way; the
    assertion names the block text, not the marker's line.
    What kills it: a check that compares the source page to itself, and a check that accepts a block
    whose rendered text is a paragraph.
    """
    page_text = PAGE.read_text(encoding="utf-8")
    block = harness.marked_blocks(page_text)[0]
    fenced = f"<!-- corpus-run -->\n```bash\n{block}\n```"
    assert fenced in page_text, "the page does not carry its first marked block in the expected form"

    config = _site_copy(tmp_path / "site-copy")
    (config.parent / DOCS_DIRECTORY / PAGE.name).write_text(page_text.replace(fenced, block), encoding="utf-8")
    completed = _build(config, tmp_path / "site-of-the-copy")
    assert completed.returncode == 0, f"the copy of the site does not build strictly:\n{_report(completed)}"

    assert block.strip() not in _rendered(_tutorial_html(tmp_path / "site-of-the-copy"))
