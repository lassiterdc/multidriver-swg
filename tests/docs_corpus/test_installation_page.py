"""Tests of the installation page: its two routes under the release redirects, and its blocks on the built page.

The page teaches two routes, and each is a claim about commands a reader types: that the released library
installs into an environment of its own and leaves the package in it, and that cloning the released commit
and installing it editable leaves a checkout a run accepts. A page check that pasted either command would
not see the page drift away from it, so these tests read the page itself and run what it shows, under the
environment the release redirects build: the toolkit resolves from a dist directory built at the commit
under test, and the clone resolves to a mirror carrying the tag the page names.

The blocks run in the test's own directory, because the page's commands create a virtual environment and a
clone there, and a run against this checkout would be gated by this tree's uncommitted files instead.
`PYTHONPATH` and `PYTHONHOME` are removed from the child environment for the reason the redirects' own
probes remove them: an inherited `src` would let a resolver find the toolkit already importable and
install nothing.

Every test here is NEW CAPABILITY: the page is new in this form, so a regression bar has nothing to be red
on. Each docstring names the plausible wrong page it is red under, the consequence that makes the property
required, and the change to the page that makes the test fail.
"""

from __future__ import annotations

import os
import shutil
import subprocess
import sys
from pathlib import Path

import pytest

from tests.docs_corpus import harness, release_redirects
from tests.docs_corpus.release_redirects import Redirects

REPOSITORY = Path(__file__).resolve().parents[2]
PAGE = REPOSITORY / "docs" / "installation.md"
CONFIG_FILE = "mkdocs.yml"
VERSION_FILE = "pyproject.toml"
DOCS_DIRECTORY = "docs"
SOURCE_DIRECTORY = "src"
CLONE_DIRECTORY = "multidriver-swg"
PAGE_HTML = Path("installation") / "index.html"

# The two commands the page's routes rest on, in the spelling the page shows them: the install that names
# the release, and the clone that names the tag. A page that stopped showing either would still build and
# still pass a render check, and the corpus would run whatever replaced it.
LIBRARY_COMMAND = 'python -m pip install "multidriver-swg=={toolkit_version}"'
CLONE_COMMAND = f"git clone --branch v{{toolkit_version}} {release_redirects.UPSTREAM}"

# The one environment entry a virtual environment needs to hold still, and the two that put a caller's
# checkout on an import path. A resolver that inherited either would report the toolkit present and
# install nothing, which is the one thing the page's routes are here to prove was not the case.
NOT_FRESH = ("PYTHONPATH", "PYTHONHOME")

INSTALLED_VERSION = "import importlib.metadata as metadata; print(metadata.version('multidriver-swg'))"
PACKAGE_FILE = "import multidriver_swg, pathlib; print(pathlib.Path(multidriver_swg.__file__).resolve())"

# The theme prints a maintenance notice of its own on every build. It reaches the terminal and not
# mkdocs' warning channel, so `--strict` does not read it; silencing it keeps a build's output to the
# warnings these tests assert on.
BUILD_ENVIRONMENT = {**os.environ, "NO_MKDOCS_2_WARNING": "1"}
BUILD_TIMEOUT_SECONDS = 300

# A clone of this repository and two dependency resolutions against the index are slow against a cold
# cache, and neither has a bound worth tightening: this is a limit that fails loudly rather than a limit
# a slow machine crosses.
INSTALL_TIMEOUT_SECONDS = 1800


@pytest.fixture(scope="module")
def redirects(tmp_path_factory: pytest.TempPathFactory) -> Redirects:
    """The redirect the page's release commands are aimed at: the dist directory and the tagged mirror."""
    return release_redirects.build_redirects(directory=tmp_path_factory.mktemp("redirects"))


def _base() -> dict[str, str]:
    """The process environment without the entries that put this checkout's package on an import path."""
    return {key: value for key, value in os.environ.items() if key not in NOT_FRESH}


def _environment(redirects: Redirects, tmp_path: Path) -> dict[str, str]:
    """The child environment the page's commands run in: the redirect entries over the base environment."""
    environment = redirects.environment_beside(_base())
    environment["PIP_DISABLE_PIP_VERSION_CHECK"] = "1"
    environment["XDG_CACHE_HOME"] = str(tmp_path / "cache")
    return environment


def _run(arguments: list[str], *, environment: dict[str, str]) -> subprocess.CompletedProcess[str]:
    """Run one command and return it unfinished: every caller here decides what a status means."""
    return subprocess.run(
        arguments,
        env=environment,
        capture_output=True,
        text=True,
        stdin=subprocess.DEVNULL,
        timeout=INSTALL_TIMEOUT_SECONDS,
        check=False,
    )


def _prints(python: Path, statement: str) -> str:
    """What `python -c statement` prints, trimmed, with an assertion naming the interpreter that refused."""
    completed = _run([str(python), "-c", statement], environment=_base())
    assert completed.returncode == 0, f"{python} could not run: {completed.stderr.strip()}"
    return completed.stdout.strip()


def _build(config: Path, site_directory: Path) -> subprocess.CompletedProcess[str]:
    """Build the site `config` names into `site_directory`, strictly, from the repository's own root."""
    return subprocess.run(
        [sys.executable, "-m", "mkdocs", "build", "--strict", "-f", str(config), "--site-dir", str(site_directory)],
        cwd=REPOSITORY,
        env=BUILD_ENVIRONMENT,
        capture_output=True,
        text=True,
        timeout=BUILD_TIMEOUT_SECONDS,
        check=False,
    )


def _report(completed: subprocess.CompletedProcess[str]) -> str:
    """A build's two streams as one text, which is where its warnings and any traceback are."""
    return f"exit {completed.returncode}\n--- stdout ---\n{completed.stdout}\n--- stderr ---\n{completed.stderr}"


def _site_copy(destination: Path) -> Path:
    """Copy the site's configuration, its pages and the file its version substitution reads under `destination`.

    The hook renders a page's version tokens from `[project] version` of the configuration's directory, so
    the copy carries `pyproject.toml` beside the configuration; without it a copied page carrying a token
    would fail the build on a missing file rather than on the block this test renders as prose. The source
    tree the API page documents is linked beside the copied pages, so the copy builds from the code the
    checkout holds.
    """
    shutil.copytree(REPOSITORY / DOCS_DIRECTORY, destination / DOCS_DIRECTORY)
    shutil.copy2(REPOSITORY / CONFIG_FILE, destination / CONFIG_FILE)
    shutil.copy2(REPOSITORY / VERSION_FILE, destination / VERSION_FILE)
    shutil.copy2(REPOSITORY / harness.HOOK_FILE, destination / harness.HOOK_FILE)
    (destination / SOURCE_DIRECTORY).symlink_to(REPOSITORY / SOURCE_DIRECTORY, target_is_directory=True)
    return destination / CONFIG_FILE


def _installation_html(site_directory: Path) -> str:
    """The built installation page's HTML."""
    return (site_directory / PAGE_HTML).read_text(encoding="utf-8")


def _rendered(page_html: str) -> tuple[str, ...]:
    """Every `<pre>` element's text, stripped, so a block's own whitespace does not decide the comparison."""
    return tuple(text.strip() for text in harness.rendered_blocks(page_html))


def test_the_page_carries_the_two_routes_and_the_version_tokens() -> None:
    """The page marks one block per route, each naming the command its route rests on.

    Class: NEW CAPABILITY -- the page's two routes.
    Why: a page that taught one route twice, or a route whose command lost its version token, would hand a
    reader a command that installs no particular release, and the corpus would run whatever replaced it.
    Reachability: the assertions read the blocks the harness would run, so a route that stopped being a
    marked `bash` block fails here rather than being skipped silently.
    Both states: the page carries both routes in either state of the copy assertions; the test turns on the
    commands' own text.
    Invocation isolated: nothing is run and nothing is built, so this reads the page's bytes alone.
    Second implementation: any fence spelling and any `venv` path the page states still passes, because the
    assertions read the command lines rather than the block's shape.
    What kills it: a route written as prose, a clone command without `--branch`, and an install that names
    the package without the version.
    """
    text = PAGE.read_text(encoding="utf-8")
    blocks = harness.marked_blocks(text)

    assert len(blocks) == 2, f"the page marks {len(blocks)} block(s) where each route needs one"
    assert any(LIBRARY_COMMAND in block for block in blocks), (
        f"no marked block installs the release:\n{LIBRARY_COMMAND}"
    )
    assert any(CLONE_COMMAND in block for block in blocks), f"no marked block clones the release:\n{CLONE_COMMAND}"

    library = next(block for block in blocks if LIBRARY_COMMAND in block)
    clone = next(block for block in blocks if CLONE_COMMAND in block)
    assert "python -m venv" in library, "the library route installs into no environment of its own"
    assert "--editable" in clone, "the clone route installs a copy rather than the clone"
    assert "multidriver-swg==" not in clone, "the clone route installs a release rather than the clone"
    assert "{toolkit_version_notice}" in text, "the page carries no place for the unreleased-version notice"


def test_both_routes_install_under_the_redirects(redirects: Redirects, tmp_path: Path) -> None:
    """Both routes' blocks complete, and each leaves the version the page names in the environment it built.

    Class: NEW CAPABILITY -- the page's commands, run.
    Why: the page is the only statement of how the toolkit is installed, and a command that stopped
    resolving -- a tag the mirror does not carry, an install spelling pip refuses, an editable install of
    a directory pip will not build -- would leave the page describing an installation nobody can make.
    Reachability: the page's own marked blocks run under the redirect environment, which is where the tag
    and the dist directory exist, so the commands the reader types are the commands exercised here.
    Both states: the assertions read what each environment holds after the page ran, and the page's blocks
    are the same text either way; a copy whose command refuses is the other state, covered beside this.
    Invocation isolated: the blocks run in this test's directory with no inherited `src`, so the package
    each route reports is the one that route installed.
    Second implementation: a page that installs with `pip install --editable=multidriver-swg` or activates
    by `PATH` reaches the same two environments; the assertions read the distribution and its file, not
    the command text.
    What kills it: an install that resolves the checkout through `PYTHONPATH`, a clone whose tag is absent,
    and a library route that reuses the clone's environment.
    """
    environment = _environment(redirects, tmp_path)
    result = harness.check_page(PAGE, cwd=tmp_path, env=environment)

    assert len(result.blocks) == len(harness.marked_blocks(PAGE.read_text(encoding="utf-8"))) == 2

    library_python = tmp_path / ".venv" / "bin" / "python"
    assert _prints(library_python, INSTALLED_VERSION) == redirects.version
    library_package = Path(_prints(library_python, PACKAGE_FILE))
    assert library_python.parent.parent in library_package.parents, (
        f"the library route installed {library_package}, which is outside the environment it created"
    )

    clone = tmp_path / CLONE_DIRECTORY
    head = _run(["git", "-C", str(clone), "rev-parse", "HEAD"], environment=_base())
    assert head.returncode == 0, head.stderr
    assert head.stdout.strip() == redirects.commit, f"the clone stands on {head.stdout.strip()}, not the release"

    run_python = clone / ".venv" / "bin" / "python"
    assert _prints(run_python, INSTALLED_VERSION) == redirects.version
    run_package = Path(_prints(run_python, PACKAGE_FILE))
    assert clone.resolve() in run_package.parents, (
        f"the clone route installed {run_package}, which is outside the clone a run reads"
    )


def test_a_copy_of_the_page_with_one_command_changed_to_false_fails(redirects: Redirects, tmp_path: Path) -> None:
    """A copy of the page whose install command is `false` fails on that block and names it.

    Class: NEW CAPABILITY -- the negative half of the page's run.
    Why: a check that passed on any page would be a restatement of nothing, and the reader harm the check
    exists for is a command that exits non-zero while the page still claims the route works.
    Reachability: the first block's install line is replaced in the page's own bytes, so the changed command
    is the one the harness runs in the block it reports.
    Both states: the block's other commands are the page's own in both copies, so the assertion turns on the
    replaced command's exit status rather than on an environment this test changed.
    Invocation isolated: the copy runs the same blocks in this test's directory under the same redirect
    environment, so only the command differs.
    Second implementation: replacing any command of any block fails the same way; the assertion names the
    block the harness reports rather than the command's position in the page.
    What kills it: a harness that returned a page's blocks without reading their statuses, and a page whose
    block ran no command of its own.
    """
    text = PAGE.read_text(encoding="utf-8")
    block = harness.marked_blocks(text)[0]
    command = next(line for line in block.splitlines() if line.startswith("python -m pip install"))
    assert command in text, f"the page's first block states no install command: {block!r}"

    result = harness.run_page(
        text.replace(command, "false", 1),
        cwd=tmp_path,
        env=_environment(redirects, tmp_path),
    )

    assert not result.ok, f"a page whose install command is `false` passed:\n{result.failures()}"
    assert any("block 1 exited" in failure for failure in result.failures()), result.failures()


def test_every_marked_block_of_the_page_renders_as_code_with_the_version_substituted(tmp_path: Path) -> None:
    """Each marked block is a `<pre>` element of the built installation page, which carries the version.

    Class: NEW CAPABILITY -- the page's blocks and its tokens on the site.
    Why: the corpus harness runs the marked blocks whatever the site does with them, so a block the renderer
    turns into prose would be executed while a reader saw a sentence; and a page whose version token
    survived the build would send a reader to an install command spelled with a token.
    Reachability: each marked block's text is searched among the built page's `<pre>` texts, which is where a
    rendered fenced block's text appears, and the built page's bytes are searched for the version and for
    the tokens.
    Both states: the comparison turns on the built HTML, which exists whether or not a block rendered, and
    on the page's bytes, which carry a token whether or not the hook replaced it.
    Invocation isolated: the build reads this checkout's pages and writes its site outside the tree, so the
    page under test is the repository's own bytes.
    Second implementation: a page whose blocks are indented rather than fenced, or fenced with `~~~`, still
    passes when it renders as code, because the assertion reads the rendered text.
    What kills it: a marked block written as an indented paragraph, a marker whose block the renderer drops,
    and a hook that stopped substituting the version token.
    """
    completed = _build(REPOSITORY / CONFIG_FILE, tmp_path / "site")
    assert completed.returncode == 0, f"the checkout's site does not build strictly:\n{_report(completed)}"

    # The built page is the page's text with its version tokens substituted, which is also the text the
    # corpus runs, so the block searched for here is the substituted one and not the page's raw bytes.
    blocks = harness.marked_blocks(harness.substitute_version(PAGE.read_text(encoding="utf-8")))
    assert blocks, "the page marks no block for the corpus to run"
    page_html = _installation_html(tmp_path / "site")
    rendered = _rendered(page_html)
    for block in blocks:
        assert block.strip() in rendered, f"the built page does not render this block as code:\n{block}"

    version = harness.toolkit_version()
    assert version in page_html, f"the built page does not carry the version {version} it was built from"
    for token in harness.VERSION_TOKENS:
        assert token not in page_html, f"the built page carries the literal token {token}"


def test_a_copy_whose_marked_block_becomes_prose_fails_the_render_check(tmp_path: Path) -> None:
    """A copy of the site whose page writes a marked block as prose fails the block-render check.

    Class: NEW CAPABILITY -- the negative half of the render check.
    Why: a render check that passed on any page would be a restatement of the build's exit status, and the
    reader harm the check exists for is a block the renderer leaves as text.
    Reachability: the first marked block's marker and fence are removed in the copy's page, so the same block
    text reaches the renderer as a paragraph.
    Both states: the copy builds strictly in either form, so the assertion turns on the block's absence from
    the built `<pre>` texts rather than on the build's status.
    Invocation isolated: the copy carries this checkout's configuration, pages and version file and links its
    source tree, so the build differs from the checkout's by the mutated page alone.
    Second implementation: any mutation that moves a block out of a fenced form fails the same way; the
    assertion names the block text, not the marker's line.
    What kills it: a check that compares the source page to itself, and a check that accepts a block whose
    rendered text is a paragraph.
    """
    page_text = PAGE.read_text(encoding="utf-8")
    block = harness.marked_blocks(page_text)[0]
    fenced = f"<!-- corpus-run -->\n```bash\n{block}\n```"
    assert fenced in page_text, "the page does not carry its first marked block in the expected form"

    config = _site_copy(tmp_path / "site-copy")
    (config.parent / DOCS_DIRECTORY / PAGE.name).write_text(page_text.replace(fenced, block), encoding="utf-8")
    completed = _build(config, tmp_path / "site-of-the-copy")
    assert completed.returncode == 0, f"the copy of the site does not build strictly:\n{_report(completed)}"

    # The copy's build substitutes the page's version tokens, as the checkout's build does, so the block
    # whose absence is asserted is the substituted one.
    rendered_block = harness.marked_blocks(harness.substitute_version(page_text))[0]
    assert rendered_block.strip() not in _rendered(_installation_html(tmp_path / "site-of-the-copy"))
