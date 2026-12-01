"""The strict build: the site this checkout carries builds without a warning, and a broken link fails it.

`mkdocs build --strict` raises a documentation warning into a failure, and it is the one check that
reads a page's links, the nav and each directive's target together. A page linking to a file the site
does not carry, or a nav entry naming a page the tree lacks, is a dead end a reader meets that no other
check in this corpus reaches, so the site is built here as the checkout stands, and once more as a copy
carrying a link to an absent page, which must fail and name the page it could not find.

Every test here is NEW CAPABILITY: the check is new code, so a regression bar has nothing to be red on.
Its plausible wrong forms are a build without `--strict` (green on the copy and on the checkout), a
build of a copy alone (green when the checkout's own page, nav or configuration drifted), and an
assertion on the exit status alone (green on a build that failed because the tree could not be read,
which is every environment where the site's build packages are not installed). The consequence that
makes each property required is a reader following a link into a page the release does not ship; the
production change that reddens them is an edit to a page, to the nav or to the site configuration.
"""

from __future__ import annotations

import os
import shutil
import subprocess
import sys
from pathlib import Path

REPOSITORY = Path(__file__).resolve().parents[2]
CONFIG_FILE = "mkdocs.yml"
DOCS_DIRECTORY = "docs"
SOURCE_DIRECTORY = "src"

# The one page the copy adds, and the target its link names: a page the site does not carry, in the
# link spelling mkdocs resolves against the documentation directory.
ABSENT_TARGET = "absent-page.md"
BROKEN_LINK_PAGE = f"""# A page whose link names an absent page

The link below names a page the site does not carry.

[the absent page]({ABSENT_TARGET})
"""

# The theme prints a maintenance notice of its own on every build. It reaches the terminal and not
# mkdocs' warning channel, so `--strict` does not read it; silencing it keeps a build's output to the
# warnings these tests assert on.
BUILD_ENVIRONMENT = {**os.environ, "NO_MKDOCS_2_WARNING": "1"}
BUILD_TIMEOUT_SECONDS = 300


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
    """Copy the configuration and the pages the checkout carries under `destination`, returning the copy's config.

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


def test_the_site_the_checkout_carries_builds_without_a_warning(tmp_path: Path) -> None:
    """Property: the strict build of this checkout's site exits 0.

    The build runs from the checkout and writes its site outside it, so what is built is the pages the
    release ships rather than a copy this module made. A warning — a link to an absent page, a nav entry
    naming a page the tree lacks, a directive whose target does not import — is a failure here, which
    is the whole of what the strict flag is for.
    """
    completed = _build(REPOSITORY / CONFIG_FILE, tmp_path / "site")

    assert completed.returncode == 0, f"the site the checkout carries does not build strictly:\n{_report(completed)}"


def test_a_copy_of_the_site_builds_before_the_broken_page_is_added(tmp_path: Path) -> None:
    """Property: the copy the next test builds is itself a site that builds strictly.

    Without this, a copy that could never build — a documentation directory the copied configuration
    does not reach, or a source tree the API page cannot import — would leave the broken-link test
    green while the link proved nothing about the build under test.
    """
    config = _site_copy(tmp_path / "site-copy")
    completed = _build(config, tmp_path / "site-of-the-copy")

    assert completed.returncode == 0, f"the copy of the site does not build strictly:\n{_report(completed)}"


def test_a_page_linking_to_an_absent_page_fails_the_build(tmp_path: Path) -> None:
    """Property: a copy carrying a link to an absent page fails the strict build, and the failure names it.

    The exit status alone would be met by a build that failed for any reason at all, so the output is
    held to the page the link could not find: that is what makes the non-zero exit evidence of the link
    check rather than of an unreadable tree.
    """
    destination = tmp_path / "site-copy"
    config = _site_copy(destination)
    (destination / DOCS_DIRECTORY / "absent-link.md").write_text(BROKEN_LINK_PAGE, encoding="utf-8")

    completed = _build(config, tmp_path / "site-of-the-copy")
    report = _report(completed)

    assert completed.returncode != 0, f"a page linking to an absent page does not fail the strict build:\n{report}"
    assert ABSENT_TARGET in report, f"the failed build does not name the absent page it could not find:\n{report}"
