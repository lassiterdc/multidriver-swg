"""Reviewer tests of the strict build part: what the strict flag must catch beyond the one link the part's own test plants.

Each test grades a promise the part makes to a reader by running the real `mkdocs build --strict` over
a copy of the real site carrying one planted defect, so that a build that is not strict, a check that
reads only one kind of defect, or a violating input that fails for an unrelated reason is red here.

Every test is NEW CAPABILITY: the part is new code, so no earlier test is red on it. Each docstring names
the plausible wrong implementation it is red under, the consequence that makes the property required,
the change that reddens it, and a materially different correct implementation under which it still passes.
"""

from __future__ import annotations

import os
import re
import shutil
import subprocess
import sys
from pathlib import Path

REPOSITORY = Path(__file__).resolve().parents[2]
HISTORY = REPOSITORY / "HISTORY.md"
STRICT_TEST = REPOSITORY / "tests" / "docs_corpus" / "test_strict_build.py"

BUILD_ENVIRONMENT = {**os.environ, "NO_MKDOCS_2_WARNING": "1"}


def _copy_of_the_site(destination: Path) -> Path:
    """Copy the real configuration and pages under `destination` (the source tree linked beside them); return its config."""
    shutil.copytree(REPOSITORY / "docs", destination / "docs")
    shutil.copy2(REPOSITORY / "mkdocs.yml", destination / "mkdocs.yml")
    shutil.copy2(REPOSITORY / "mkdocs_hooks.py", destination / "mkdocs_hooks.py")
    shutil.copy2(REPOSITORY / "pyproject.toml", destination / "pyproject.toml")
    (destination / "src").symlink_to(REPOSITORY / "src", target_is_directory=True)
    return destination / "mkdocs.yml"


def _strict_build(config: Path, site: Path) -> tuple[int, str]:
    """Build `config`'s site strictly into `site`; return the exit status and both streams as one text."""
    completed = subprocess.run(
        [sys.executable, "-m", "mkdocs", "build", "--strict", "-f", str(config), "--site-dir", str(site)],
        cwd=REPOSITORY,
        env=BUILD_ENVIRONMENT,
        capture_output=True,
        text=True,
        timeout=300,
        check=False,
    )
    return completed.returncode, f"--- stdout ---\n{completed.stdout}\n--- stderr ---\n{completed.stderr}"


def test_a_nav_entry_naming_a_page_the_tree_lacks_fails_the_build(tmp_path: Path) -> None:
    """Property: a `nav:` entry whose page is absent fails the strict build, and the failure names the page.

    Class: NEW CAPABILITY.
    Why: the part's own module and its history entry both promise the nav is read; a nav entry naming
    a missing page is a tab a reader clicks into a 404.
    Wrong implementation: a build whose violating input is a link only, which stays green when the nav
    check is the part that regressed (a build that reads `docs/` and not `mkdocs.yml`'s nav).
    Killed by: dropping `--strict`, or building a configuration with no `nav:`.
    Still passes under: a different absent page name, or a nav entry placed anywhere in the list.
    """
    config = _copy_of_the_site(tmp_path / "copy")
    text = config.read_text(encoding="utf-8")
    assert "  - API Reference: api.md\n" in text
    config.write_text(
        text.replace("  - API Reference: api.md\n", "  - API Reference: api.md\n  - Gone: gone-page.md\n", 1),
        encoding="utf-8",
    )

    status, report = _strict_build(config, tmp_path / "built")

    assert status != 0, report
    assert "gone-page.md" in report, report


def test_a_directive_whose_target_does_not_import_fails_the_build(tmp_path: Path) -> None:
    """Property: an `:::` directive naming an object the source tree does not hold fails the strict build and names it.

    Class: NEW CAPABILITY.
    Why: the part's history entry promises a directive whose target will not import is a failure; the
    API page is the one page whose content is generated, and a rename in `src/` must redden it.
    Wrong implementation: a build whose directive warnings are logged by the plugin below the level
    `--strict` reads, so only link defects fail.
    Killed by: renaming a documented module, or weakening the plugin's logging.
    Still passes under: the directive placed on any page.
    """
    config = _copy_of_the_site(tmp_path / "copy")
    page = config.parent / "docs" / "api.md"
    page.write_text(
        page.read_text(encoding="utf-8") + "\n::: multidriver_swg.no_such_module_in_this_tree\n", encoding="utf-8"
    )

    status, report = _strict_build(config, tmp_path / "built")

    assert status != 0, report
    assert "no_such_module_in_this_tree" in report, report


def test_a_broken_link_added_to_a_page_the_site_already_carries_fails_the_build(tmp_path: Path) -> None:
    """Property: a link to an absent page in an EXISTING page fails the strict build, and the failure names the target.

    Class: NEW CAPABILITY.
    Why: the defect a release ships is a link edited into a page the site already has, not a new page
    the nav never reaches; a violating input that adds an unreferenced page could pass for the wrong reason.
    Wrong implementation: a violating input whose page is outside the nav, which the build reports as
    an informational line only.
    Killed by: building without `--strict`.
    Still passes under: any existing page carrying the link.
    """
    config = _copy_of_the_site(tmp_path / "copy")
    page = config.parent / "docs" / "usage.md"
    page.write_text(page.read_text(encoding="utf-8") + "\n[a missing page](missing-from-usage.md)\n", encoding="utf-8")

    status, report = _strict_build(config, tmp_path / "built")

    assert status != 0, report
    assert "missing-from-usage.md" in report, report


def test_a_page_whose_link_resolves_does_not_fail_the_build(tmp_path: Path) -> None:
    """Property: the same added page, linking to a page the site carries, builds strictly.

    Class: NEW CAPABILITY.
    Why: it is the control that makes the broken-link failure evidence of the link, not of adding a page
    at all.
    Wrong implementation: a violating input that fails because an unreferenced page was added.
    Killed by: a configuration that treats every page outside the nav as an error.
    Still passes under: the link written in any spelling mkdocs resolves.
    """
    config = _copy_of_the_site(tmp_path / "copy")
    (config.parent / "docs" / "resolving-link.md").write_text("# A page\n\n[home](index.md)\n", encoding="utf-8")

    status, report = _strict_build(config, tmp_path / "built")

    assert status == 0, report


def test_the_strict_build_module_is_collected_under_the_corpus_marker() -> None:
    """Property: `-m docs_corpus` collects the three strict-build tests, which is how the job and the whole suite reach them.

    Class: NEW CAPABILITY.
    Why: the corpus job selects by marker; a build test the directory hook does not mark never runs there.
    Wrong implementation: a module placed or named so the directory hook skips it.
    Killed by: moving the module out of `tests/docs_corpus/`.
    Still passes under: the tests renamed or split across more functions, not fewer than three.
    """
    env = {key: value for key, value in os.environ.items() if not key.startswith("PYTEST_")}
    completed = subprocess.run(
        [
            sys.executable,
            "-m",
            "pytest",
            "-p",
            "no:cacheprovider",
            "-q",
            "--collect-only",
            "-m",
            "docs_corpus",
            str(STRICT_TEST),
        ],
        cwd=REPOSITORY,
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )

    assert completed.returncode == 0, completed.stdout + completed.stderr
    collected = [line for line in completed.stdout.splitlines() if "::test_" in line]
    assert len(collected) >= 3, completed.stdout


def test_the_build_leaves_the_checkout_unwritten(tmp_path: Path) -> None:
    """Property: the part's checkout build writes its site outside the tree and leaves no `site/` directory in it.

    Class: NEW CAPABILITY.
    Why: a build run from the checkout without a site directory of its own writes `site/` beside the
    sources, which a later `git add -A` ships.
    Wrong implementation: a build that omits `--site-dir`.
    Killed by: removing the `--site-dir` argument from the build command.
    Still passes under: a different temporary location.
    """
    before = (REPOSITORY / "site").exists()
    completed = subprocess.run(
        [sys.executable, "-m", "pytest", "-p", "no:cacheprovider", "-q", str(STRICT_TEST), "-k", "checkout_carries"],
        cwd=REPOSITORY,
        env={key: value for key, value in os.environ.items() if not key.startswith("PYTEST_")},
        capture_output=True,
        text=True,
        check=False,
    )

    assert completed.returncode == 0, completed.stdout + completed.stderr
    assert (REPOSITORY / "site").exists() == before


def test_the_history_entry_sits_under_unreleased_added_and_names_the_strict_build() -> None:
    """Property: the chunk's one `HISTORY.md` bullet is under the first `## [Unreleased]`, in `### Added`, naming the module and the flag.

    Class: NEW CAPABILITY.
    Why: the release notes are read from that section, and a bullet elsewhere is a change the next release
    does not announce.
    Wrong implementation: an entry under a released version, or one that does not name `--strict`.
    Killed by: moving the bullet or dropping the module or flag from it.
    Still passes under: the bullet's wording changed.
    """
    lines = HISTORY.read_text(encoding="utf-8").splitlines()
    start = next(i for i, line in enumerate(lines) if line.startswith("## [Unreleased]"))
    end = next((i for i in range(start + 1, len(lines)) if lines[i].startswith("## ")), len(lines))
    added = next(i for i in range(start, end) if lines[i] == "### Added")
    stop = next((i for i in range(added + 1, end) if lines[i].startswith("### ")), end)
    bullets = [line for line in lines[added:stop] if line.startswith("- ") and "test_strict_build.py" in line]

    assert len(bullets) == 1, bullets
    assert "--strict" in bullets[0]
    assert re.search(r"absent page|link", bullets[0])


def test_a_marker_comment_before_a_bash_fence_renders_the_fence_as_code_under_the_site_extensions(
    tmp_path: Path,
) -> None:
    """Property: under the site's own `markdown_extensions`, a bash fence directly after the corpus marker comment renders inside a `<pre>`.

    Class: NEW CAPABILITY.
    Why: the page's rendering is decided by the site's own extension set; a marker form that
    swallowed the fence into a paragraph would put raw backticks on the page a reader sees.
    Wrong implementation: a configuration whose superfences drops or paragraph-wraps a fence that
    follows an HTML comment line directly.
    Killed by: removing `pymdownx.superfences` from the site's extensions.
    Still passes under: the page carrying more text around the fence.
    """
    site = tmp_path / "one"
    (site / "docs").mkdir(parents=True)
    config_text = (REPOSITORY / "mkdocs.yml").read_text(encoding="utf-8")
    config_text = re.sub(r"\nnav:\n(?:  - .*\n?)+", "\nnav:\n  - Page: page.md\n", config_text)
    (site / "mkdocs.yml").write_text(config_text, encoding="utf-8")
    shutil.copy2(REPOSITORY / "mkdocs_hooks.py", site / "mkdocs_hooks.py")
    shutil.copy2(REPOSITORY / "pyproject.toml", site / "pyproject.toml")
    (site / "docs" / "page.md").write_text(
        "# Page\n\n<!-- corpus-run -->\n```bash\necho hello\n```\n", encoding="utf-8"
    )

    status, report = _strict_build(site / "mkdocs.yml", tmp_path / "built")

    assert status == 0, report
    html = (tmp_path / "built" / "page" / "index.html").read_text(encoding="utf-8")
    assert html.count("<pre") == 1, html
    assert "```" not in html, html
