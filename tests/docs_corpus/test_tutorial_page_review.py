"""Review tests of the tutorial page: its place in the nav, the numbers it quotes, and the files it names.

Each test holds one property of the page that the page's own part does not
read: the page is APPENDED to `nav:`, it quotes ONLY numbers marked for the corpus, it never names the
toggle, and the files and bands it describes are the ones a run produces.
"""

from __future__ import annotations

import os
import re
import subprocess
import sys
import tomllib
from pathlib import Path

import pytest

from tests.docs_corpus import harness
from tests.workflow.conftest import ToolkitCopy, committed_copy

REPOSITORY = Path(__file__).resolve().parents[2]
PAGE = REPOSITORY / "docs" / "tutorial.md"
MKDOCS = REPOSITORY / "mkdocs.yml"
HISTORY = REPOSITORY / "HISTORY.md"
PYPROJECT = REPOSITORY / "pyproject.toml"
RUN_OUTPUT = Path("example") / "run"

_NAV_ENTRY = re.compile(r"^  - (?P<title>[^:]+): (?P<file>\S+)\s*$")
_NUMERAL = re.compile(r"(?<![\w./-])(?P<number>\d+(?:\.\d+)*)(?![\w/-])")
_MARKER = "<!-- corpus-number:"


@pytest.fixture
def toolkit(tmp_path: Path) -> ToolkitCopy:
    """A committed copy of the working toolkit, so a run of the page's commands meets a clean checkout."""
    return committed_copy(tmp_path / "toolkit")


def _environment(toolkit: ToolkitCopy, tmp_path: Path) -> dict[str, str]:
    environment = dict(os.environ)
    environment["PYTHONPATH"] = str(toolkit.root / "src")
    environment["XDG_CACHE_HOME"] = str(tmp_path / "cache")
    return environment


def _nav_files() -> list[str]:
    """The page files `nav:` lists, in order, read from the top-level entries of `mkdocs.yml`."""
    lines = MKDOCS.read_text(encoding="utf-8").splitlines()
    start = lines.index("nav:")
    files: list[str] = []
    for line in lines[start + 1 :]:
        if line and not line.startswith(" "):
            break
        match = _NAV_ENTRY.match(line)
        if match is not None:
            files.append(match.group("file"))
    return files


def test_the_tutorial_is_the_last_entry_of_nav():
    """The tutorial page is APPENDED to `nav:`: it is listed, once, after every page that was already there.

    Criterion: the tutorial is "appended to `nav:`", and the work item is "the tutorial page in nav".
    Wrong page it is red under: a tutorial inserted between two existing entries, which reorders the
    reader's route through a site whose other pages were placed by other chunks.
    What makes it fail: moving the `Tutorial: tutorial.md` line anywhere but the end of the list, or
    dropping it, which the strict build does not notice because mkdocs builds a page `nav:` omits.
    """
    files = _nav_files()

    assert files.count("tutorial.md") == 1, files
    assert files[-1] == "tutorial.md", f"the tutorial is not the last nav entry: {files}"


def test_the_page_names_no_toggle():
    """The page never names the toggle's values or its table.

    Criterion: the page carries no `pre_refactor` (`! grep -q -F 'pre_refactor' docs/tutorial.md`) and "never names the toggle".
    Wrong page it is red under: a tutorial that tells a reader to set `pre_refactor_method` or fill
    `[pre_refactor_pairs]`, a choice the worked example does not make.
    What makes it fail: any occurrence of `pre_refactor` in the page's bytes.
    """
    assert "pre_refactor" not in PAGE.read_text(encoding="utf-8")


def _prose_numerals(text: str) -> list[tuple[int, str, str]]:
    """Every `(line number, numeral, what follows it)` in the page's prose, outside fences and HTML comments."""
    in_fence = False
    found: list[tuple[int, str, str]] = []
    for number, line in enumerate(text.splitlines(), start=1):
        if re.match(r"^ {0,3}`{3,}", line):
            in_fence = not in_fence
            continue
        if in_fence or line.lstrip().startswith("<!--") or line.startswith("#"):
            continue
        without_code = re.sub(r"`[^`]*`", lambda match: " " * len(match.group(0)), line)
        without_links = re.sub(r"\]\([^)]*\)", lambda match: " " * len(match.group(0)), without_code)
        for match in _NUMERAL.finditer(without_links):
            found.append((number, match.group("number"), without_links[match.end() :]))
    return found


def test_every_numeral_the_prose_quotes_is_marked():
    """Every digit-written number in the page's prose carries a `corpus-number` marker.

    Criterion: the tutorial "quotes only numbers marked under" the page harness, so a number the page
    states and no command checks cannot exist.
    Wrong page it is red under: a page that marks the counts it measured and states the three exit
    codes, or any other figure, in bare prose that no value line holds to the toolkit.
    What makes it fail: a numeral outside code, a link target and a fence that is not followed
    directly by `<!-- corpus-number: name -->`; the fix is to mark it and state the command that prints it.
    """
    unmarked = [
        f"line {number}: {numeral!r}"
        for number, numeral, rest in _prose_numerals(PAGE.read_text(encoding="utf-8"))
        if not rest.startswith(_MARKER)
    ]

    assert not unmarked, "the page quotes numbers no value line holds:\n" + "\n".join(unmarked)


def test_the_command_refuses_with_the_band_the_page_names(tmp_path):
    """The command exits 2 when it refuses to start, which is the third band the page states.

    Criterion: the page tells a reader the command ends in one of three bands, and the refusing band
    is the only one a reader can reach with a mistyped path.
    Wrong page it is red under: a page whose refusing band is spelled with the number of the engine's
    failing band, or with a band the command never returns.
    What makes it fail: a change to `EXIT_REFUSED`, or to the number the page quotes for it.
    """
    environment = dict(os.environ)
    environment["PYTHONPATH"] = str(REPOSITORY / "src")
    completed = subprocess.run(
        [sys.executable, "-m", "multidriver_swg.workflow", str(tmp_path / "absent.toml")],
        cwd=tmp_path,
        env=environment,
        capture_output=True,
        text=True,
        stdin=subprocess.DEVNULL,
        timeout=120,
    )

    assert completed.returncode == 2, completed.stderr


def test_the_installed_command_the_page_names_is_a_console_script():
    """`multidriver-swg`, which the page names as the same command, is a console script of the project.

    Criterion: the page states the command is "installed as `multidriver-swg`".
    Wrong page it is red under: a page naming an installed command the package does not declare.
    What makes it fail: renaming or removing `[project.scripts] multidriver-swg`.
    """
    with PYPROJECT.open("rb") as handle:
        scripts = tomllib.load(handle)["project"]["scripts"]

    assert "multidriver-swg" in scripts
    assert "multidriver-swg ../example/config/run.toml" in PAGE.read_text(encoding="utf-8")


def test_the_files_the_page_says_a_run_writes_exist_after_it(toolkit, tmp_path):
    """After the page's two commands, `run_start.json`, `report.html` and the configuration the page points at exist.

    Criterion: the page's third section says the run output "also holds `run_start.json` ... and
    `report.html`", and its second section runs `../example/config/run.toml`.
    Wrong page it is red under: a page that names a file the run does not write, which no marked number
    reads except `run_start.json`.
    What makes it fail: a run output without `report.html`, or a setup step that writes the
    configuration under another name.
    """
    result = harness.check_page(PAGE, cwd=toolkit.root, env=_environment(toolkit, tmp_path))

    assert result.ok, result.failures()
    assert (tmp_path / "example" / "config" / "run.toml").is_file()
    assert (tmp_path / RUN_OUTPUT / "run_start.json").is_file()
    assert (tmp_path / RUN_OUTPUT / "report.html").is_file()


def test_the_history_entry_is_a_bullet_under_unreleased_added():
    """The chunk's `HISTORY.md` entry is one bullet naming the page, in `### Added` under `## [Unreleased]`.

    Criterion: each toolkit chunk "adds one bullet under `## [Unreleased]`, in `### Added`".
    Wrong page it is red under: an entry placed under a released version, or one that names no file.
    What makes it fail: moving the bullet out of that section, or splitting it into two bullets.
    """
    lines = HISTORY.read_text(encoding="utf-8").splitlines()
    unreleased = lines.index("## [Unreleased]")
    end = next((i for i in range(unreleased + 1, len(lines)) if lines[i].startswith("## [")), len(lines))
    added = lines.index("### Added", unreleased)
    section_end = next((i for i in range(added + 1, end) if lines[i].startswith("### ")), end)
    bullets = [line for line in lines[added:section_end] if line.startswith("- ") and "docs/tutorial.md" in line]

    assert len(bullets) == 1, bullets
