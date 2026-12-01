"""Review tests of the installation page: the claims its prose makes about the two routes, held beyond the page's part.

The page's own part runs both routes and checks the environments they build. Each test here holds one
statement the page makes to a reader that the part does not read: the notice a pre-release build prints beside
the routes, the clone address and the dependency and Python floor the prose names, the checkout the clone route
leaves, the command and dependencies the library route installs, and the `HISTORY.md` entry the chunk owes.
"""

from __future__ import annotations

import os
import re
import shutil
import subprocess
import sys
import tomllib
from pathlib import Path

import pytest

from tests.docs_corpus import harness, release_redirects
from tests.docs_corpus.release_redirects import Redirects

REPOSITORY = Path(__file__).resolve().parents[2]
PAGE = REPOSITORY / "docs" / "installation.md"
MKDOCS = REPOSITORY / "mkdocs.yml"
PYPROJECT = REPOSITORY / "pyproject.toml"
HISTORY = REPOSITORY / "HISTORY.md"
PAGE_HTML = Path("installation") / "index.html"
CLONE_DIRECTORY = "multidriver-swg"
SCRIPT = "multidriver-swg"
NOT_FRESH = ("PYTHONPATH", "PYTHONHOME")
INSTALL_TIMEOUT_SECONDS = 1800
BUILD_TIMEOUT_SECONDS = 300

# A pre-release segment of a PEP 440 version, written here and not read from the hook: a notice rule that
# the hook and its own test both got wrong would otherwise be agreed on by both.
_PRE_RELEASE = re.compile(r"(\.dev|a|b|rc)\d+")
_PRE_ELEMENT = re.compile(r"<pre\b")
_DEPENDENCY_NAME = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]*")


def _pyproject() -> dict:
    with PYPROJECT.open("rb") as handle:
        return tomllib.load(handle)


def _built_page(tmp_path: Path) -> str:
    """The installation page's HTML from a strict build of the checkout's own site."""
    environment = {**os.environ, "NO_MKDOCS_2_WARNING": "1"}
    completed = subprocess.run(
        [sys.executable, "-m", "mkdocs", "build", "--strict", "--site-dir", str(tmp_path / "site")],
        cwd=REPOSITORY,
        env=environment,
        capture_output=True,
        text=True,
        stdin=subprocess.DEVNULL,
        timeout=BUILD_TIMEOUT_SECONDS,
        check=False,
    )
    assert completed.returncode == 0, f"the site does not build strictly:\n{completed.stdout}\n{completed.stderr}"
    return (tmp_path / "site" / PAGE_HTML).read_text(encoding="utf-8")


def test_the_built_page_prints_the_unreleased_notice_before_the_routes_while_the_version_is_unreleased(tmp_path):
    """A build from a pre-release version prints the unreleased-version admonition above the first route's block.

    Criterion: the page carries `{toolkit_version_notice}` "beside" the two routes, and the token renders as a
    notice while the version carries a `.devN`, `aN`, `bN` or `rcN` suffix and as nothing otherwise.
    Wrong page it is red under: a page whose token sits where the build never renders it as a block (inside a
    fence or a paragraph), or one that places the notice after the commands a reader has already copied.
    What makes it fail: moving the token below the last block, or into a fenced block, or deleting it.
    """
    version = _pyproject()["project"]["version"]
    page_html = _built_page(tmp_path)
    notice = 'class="admonition warning"' in page_html and "Unreleased version" in page_html

    assert notice == bool(_PRE_RELEASE.search(version)), (
        f"version {version} and the built page disagree about the notice (page carries it: {notice})"
    )
    if notice:
        first_block = _PRE_ELEMENT.search(page_html)
        assert first_block is not None, "the built page carries no code block"
        assert page_html.index("Unreleased version") < first_block.start(), (
            "the notice follows the first route's block instead of preceding the routes"
        )


def test_the_clone_address_is_the_one_the_site_names_as_its_repository():
    """The clone command names the repository the site's `repo_url` names, and the redirect rewrites.

    Criterion: the run route is `git clone --branch v{toolkit_version} https://github.com/lassiterdc/multidriver-swg`.
    Wrong page it is red under: a page whose clone address drifted from the repository the site links, which
    the redirect would then no longer rewrite, so the corpus would run a clone of a repository nobody checked.
    What makes it fail: changing the address in the page's clone block alone.
    """
    page = PAGE.read_text(encoding="utf-8")
    clones = re.findall(r"git clone --branch v\{toolkit_version\} (\S+)", page)
    repo_url = re.search(r'^repo_url:\s*"?([^"\s]+)"?\s*$', MKDOCS.read_text(encoding="utf-8"), re.MULTILINE)

    assert repo_url is not None, "mkdocs.yml states no repo_url"
    assert clones == [repo_url.group(1)] == [release_redirects.UPSTREAM], (clones, repo_url.group(1))


def test_the_page_names_the_python_floor_and_each_runtime_dependency_the_project_declares():
    """The prose's Python version and its list of runtime dependencies are the project's declarations.

    Criterion: the page states the requirements a reader meets before the routes, and the library route's
    prose says which packages install beside the toolkit.
    Wrong page it is red under: a page that still says Python 3.10 after the floor moved, or that omits a
    dependency the install pulls in, or names one the project no longer declares.
    What makes it fail: changing `requires-python` or `dependencies` without changing the page, or the reverse.
    """
    project = _pyproject()["project"]
    page = PAGE.read_text(encoding="utf-8")

    floor = re.fullmatch(r">=\s*(\d+\.\d+)", project["requires-python"])
    assert floor is not None, f"unexpected requires-python form: {project['requires-python']}"
    assert f"Python {floor.group(1)} or newer" in page, f"the page does not state the floor {floor.group(1)}"

    declared = {_DEPENDENCY_NAME.match(spec).group(0) for spec in project["dependencies"]}
    sentence = re.search(r"runtime dependencies\s+—(.*?)install beside", page, re.DOTALL)
    assert sentence is not None, "the page has no sentence naming the runtime dependencies"
    named = set(re.findall(r"`([A-Za-z0-9._-]+)`", sentence.group(1)))
    assert named == declared, f"the page names {sorted(named)}, the project declares {sorted(declared)}"


@pytest.fixture(scope="module")
def redirects(tmp_path_factory: pytest.TempPathFactory) -> Redirects:
    return release_redirects.build_redirects(directory=tmp_path_factory.mktemp("redirects"))


def _status_of_clone(clone: Path) -> str:
    """What `git status --porcelain --untracked-files=normal` prints in `clone`, the form the run gate reads."""
    completed = subprocess.run(
        ["git", "-C", str(clone), "status", "--porcelain", "--untracked-files=normal"],
        capture_output=True,
        text=True,
        check=False,
    )
    assert completed.returncode == 0, completed.stderr
    return completed.stdout


def test_the_routes_leave_a_clean_clone_and_a_library_environment_with_the_command_and_its_dependencies(
    redirects, tmp_path
):
    """After the page's two blocks the clone's status is empty and the library environment holds what it names.

    Criterion: the page says a run refuses a checkout whose status is not empty and a package installed from
    a wheel, and that the library route's environment holds the package, its runtime dependencies and the
    `multidriver-swg` command.
    Wrong page it is red under: a clone route whose own commands dirty the checkout (an environment created
    outside the ignored names, a build directory left untracked), which the page's reader would meet as the
    run's refusal; and a library route whose environment lacks the command or a dependency the page names.
    What makes it fail: an editable install that writes an untracked directory into the clone, a venv name the
    clone's ignore file does not hold, or a library install of a name that carries no console script.
    """
    environment = redirects.environment_beside({k: v for k, v in os.environ.items() if k not in NOT_FRESH})
    environment["PIP_DISABLE_PIP_VERSION_CHECK"] = "1"
    environment["XDG_CACHE_HOME"] = str(tmp_path / "cache")
    harness.check_page(PAGE, cwd=tmp_path, env=environment)

    clone = tmp_path / CLONE_DIRECTORY
    assert _status_of_clone(clone) == "", f"the clone route leaves a checkout a run refuses:\n{_status_of_clone(clone)}"

    library_bin = tmp_path / ".venv" / "bin"
    assert (library_bin / SCRIPT).is_file(), "the library route installs no `multidriver-swg` command"
    imported = subprocess.run(
        [str(library_bin / "python"), "-c", "import numpy, pandas, matplotlib, snakemake"],
        env=environment,
        capture_output=True,
        text=True,
        check=False,
        timeout=INSTALL_TIMEOUT_SECONDS,
    )
    assert imported.returncode == 0, f"the library environment lacks a named dependency:\n{imported.stderr}"
    assert shutil.which(SCRIPT, path=str(clone / ".venv" / "bin")) is not None, (
        "the clone route's environment holds no `multidriver-swg` command"
    )


def test_the_history_entry_is_one_bullet_under_unreleased_added():
    """The chunk's `HISTORY.md` entry is one bullet naming the page, in `### Added` under `## [Unreleased]`.

    Criterion: each toolkit chunk "adds one bullet under `## [Unreleased]`, in `### Added`".
    Wrong page it is red under: an entry placed under a released version, or one that names no file, or two
    bullets for the one page.
    What makes it fail: moving the bullet out of that section, or splitting it into two bullets.
    """
    lines = HISTORY.read_text(encoding="utf-8").splitlines()
    unreleased = lines.index("## [Unreleased]")
    end = next((i for i in range(unreleased + 1, len(lines)) if lines[i].startswith("## [")), len(lines))
    added = lines.index("### Added", unreleased)
    section_end = next((i for i in range(added + 1, end) if lines[i].startswith("### ")), end)
    bullets = [line for line in lines[added:section_end] if line.startswith("- ") and "docs/installation.md" in line]

    assert len(bullets) == 1, bullets
