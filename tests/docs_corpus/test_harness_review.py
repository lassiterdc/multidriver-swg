"""Reviewer tests of the documentation corpus marker, harness and workflow pin.

Each test below grades a promise the corpus makes to its readers, by running the real thing rather
than a stand-in for it: a real pytest run for the marker, a real copy of the whole-suite test module
for the install line, and the harness on a page whose first block ends the shell early.

Every test here is NEW CAPABILITY: the corpus is new code, so no earlier test is red on it. Each
docstring names the plausible wrong implementation it is red under, the consequence that makes the
property required, the production change that makes it fail, and a materially different correct
implementation under which it still passes.
"""

from __future__ import annotations

import os
import shutil
import subprocess
import sys
from collections.abc import Callable
from pathlib import Path

import pytest

from tests import test_docs_corpus_workflow
from tests.docs_corpus import harness

REPOSITORY = Path(__file__).resolve().parents[2]
FENCE = "```"


def _pytest(args: list[str], cwd: Path) -> subprocess.CompletedProcess[str]:
    """Run pytest in `cwd` in a fresh interpreter whose import path and plugin list are its own, not this session's."""
    env = {key: value for key, value in os.environ.items() if key != "PYTHONPATH" and not key.startswith("PYTEST_")}
    return subprocess.run(
        [sys.executable, "-m", "pytest", "-p", "no:cacheprovider", "-q", *args],
        cwd=cwd,
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )


def _corpus_tree(root: Path, *, with_hook: bool) -> Path:
    """A throwaway test tree: the real directory hook (or none), a page check with no marker, and a test outside."""
    (root / "pytest.ini").write_text(
        "[pytest]\naddopts = --strict-markers\nmarkers =\n    docs_corpus: a page check\n", encoding="utf-8"
    )
    corpus = root / "tests" / "docs_corpus"
    corpus.mkdir(parents=True)
    if with_hook:
        shutil.copy(REPOSITORY / "tests" / "docs_corpus" / "conftest.py", corpus / "conftest.py")
    (corpus / "test_fixture_page.py").write_text("def test_a_page_check():\n    pass\n", encoding="utf-8")
    (root / "tests" / "test_outside.py").write_text("def test_a_test_outside():\n    pass\n", encoding="utf-8")
    return root


def test_a_real_run_selects_an_unmarked_test_under_the_directory_and_nothing_outside_it(tmp_path: Path) -> None:
    """Property: `-m docs_corpus` collects a test file under the directory that states no marker, and no file outside it.

    Class: NEW CAPABILITY — the plausible wrong hook is exercised only against a stand-in item, so a
    hook that never reaches a real collection (wrong hook name, wrong signature) passes its own tests.
    Why: a page check that joins the corpus job only when its author remembers a marker leaves the job
    green over less than the corpus, and a hook that marks tests outside the directory puts the whole
    suite in the job.
    Kills: renaming the hook function, so pytest never calls it.
    Second implementation: a `pytestmark` list written by a plugin hook at `pytest_collection_modifyitems`
    with a different path predicate selects the same two files.
    """
    root = _corpus_tree(tmp_path, with_hook=True)
    result = _pytest(["-m", "docs_corpus", "--collect-only", "tests"], root)
    assert result.returncode == 0, result.stdout + result.stderr
    assert "tests/docs_corpus/test_fixture_page.py::test_a_page_check" in result.stdout
    assert "test_outside" not in result.stdout


def test_with_the_directory_hook_removed_the_selection_is_empty_and_pytest_exits_five(tmp_path: Path) -> None:
    """Property: without the directory's hook nothing under it is selected, and the empty selection is the exit status 5.

    Class: NEW CAPABILITY — the plausible wrong arrangement carries the marker on each test instead,
    so removing the hook changes nothing and the derivation was never what selected the tests.
    Why: the job fails on an empty selection only when the marker comes from the hook; a marker that
    comes from elsewhere lets the job pass with the membership rule deleted.
    Kills: leaving the marker on the tests themselves or in a file the hook's removal does not touch.
    Second implementation: a root-level hook that marks by path prefix still passes this tree, which
    holds no root hook.
    """
    root = _corpus_tree(tmp_path, with_hook=False)
    result = _pytest(["-m", "docs_corpus", "tests"], root)
    assert result.returncode == 5, result.stdout + result.stderr


def test_the_marker_selects_every_test_the_directory_collects() -> None:
    """Property: in the repository, the marked selection under the directory equals the unmarked collection of it.

    Class: NEW CAPABILITY — the plausible wrong hook marks by file name pattern or by a first
    collected file, so a test in a later or differently named module is absent from the job while the
    whole-suite job still runs it.
    Why: a test placed under the directory and absent from the corpus job is a page check nobody
    requires.
    Kills: a path predicate narrower than "under the directory".
    Second implementation: a hook marking every item whose node id starts with the directory's
    relative path selects the same set.
    """
    everything = _pytest(["--collect-only", "tests/docs_corpus"], REPOSITORY)
    marked = _pytest(["-m", "docs_corpus", "--collect-only", "tests/docs_corpus"], REPOSITORY)
    assert everything.returncode == 0, everything.stdout + everything.stderr
    assert marked.returncode == 0, marked.stdout + marked.stderr
    collected = {line for line in everything.stdout.splitlines() if "::" in line}
    selected = {line for line in marked.stdout.splitlines() if "::" in line}
    assert collected
    assert selected == collected


def test_changing_the_install_line_in_a_copy_of_the_whole_suite_module_fails_the_pin(tmp_path: Path) -> None:
    """Property: the pin follows the whole-suite module's own install line, so changing that line in a copy fails it.

    Class: NEW CAPABILITY — the plausible wrong pin imports the constant at collection but compares
    the workflow with a second literal, or is exercised only through the `install_command` argument,
    so editing the one constant the shape names leaves it green.
    Why: the install line is declared once in the test tree, and a pin that does not read that
    declaration lets the two workflows install different environments while both stay green.
    Kills: stating the install line as a literal in the pin module.
    Second implementation: a pin that reads the whole-suite module's text for the line and compares it
    fails the same copy.
    """
    (tmp_path / "pytest.ini").write_text("[pytest]\n", encoding="utf-8")
    tests = tmp_path / "tests"
    workflows = tmp_path / ".github" / "workflows"
    tests.mkdir()
    workflows.mkdir(parents=True)
    shutil.copy(REPOSITORY / "tests" / "__init__.py", tests / "__init__.py")
    shutil.copy(REPOSITORY / "tests" / "test_docs_corpus_workflow.py", tests / "test_docs_corpus_workflow.py")
    shutil.copy(REPOSITORY / ".github" / "workflows" / "docs-corpus.yml", workflows / "docs-corpus.yml")
    shutil.copy(REPOSITORY / ".github" / "workflows" / "whole-suite.yml", workflows / "whole-suite.yml")
    original = (REPOSITORY / "tests" / "test_whole_suite_workflow.py").read_text(encoding="utf-8")
    needle = '"&& python -m pip install --disable-pip-version-check --group test"'
    assert original.count(needle) == 1
    (tests / "test_whole_suite_workflow.py").write_text(original, encoding="utf-8")

    control = _pytest(["tests/test_docs_corpus_workflow.py"], tmp_path)
    assert control.returncode == 0, control.stdout + control.stderr

    changed = original.replace(needle, needle[:-1] + ' --quiet"')
    (tests / "test_whole_suite_workflow.py").write_text(changed, encoding="utf-8")
    result = _pytest(["tests/test_docs_corpus_workflow.py"], tmp_path)
    assert result.returncode != 0, result.stdout + result.stderr


@pytest.mark.parametrize(
    "narrow",
    [
        pytest.param(
            lambda text: text.replace(
                "      - name: Run the documentation corpus\n",
                "      - name: Run the documentation corpus\n        env:\n          PYTEST_ADDOPTS: -k harness\n",
            ),
            id="step-env",
        ),
        pytest.param(
            lambda text: text.replace(
                "    runs-on: ubuntu-latest\n",
                "    env:\n      PYTEST_ADDOPTS: -k harness\n    runs-on: ubuntu-latest\n",
            ),
            id="job-env",
        ),
    ],
)
def test_the_pin_refuses_an_environment_entry_that_narrows_the_run(narrow: Callable[[str], str]) -> None:
    """Property: an `env:` entry that hands pytest a `-k` expression is refused, as the command's own `-k` is.

    Class: NEW CAPABILITY — the plausible wrong pin compares the run command by equality and stops,
    so `PYTEST_ADDOPTS` narrows the selection while the command line stays the pinned literal.
    Why: the run reports a pass over the harness tests alone, which reads exactly like a pass over the
    corpus; the whole-suite pin names an `env:` entry as one of the places a narrowing can enter.
    Kills: a pin that reads only each step's `run:` value.
    Second implementation: a pin refusing every `env:` key under the job, or only keys naming pytest,
    refuses both copies.
    """
    text = test_docs_corpus_workflow.WORKFLOW.read_text(encoding="utf-8")
    assert test_docs_corpus_workflow.problems(text) == []
    changed = narrow(text)
    assert changed != text
    assert test_docs_corpus_workflow.problems(changed) != []


def test_a_block_that_ends_the_shell_with_exit_zero_does_not_leave_a_later_block_reported_as_run(
    tmp_path: Path,
) -> None:
    """Property: a block after one that exits 0 early either runs, or is reported as not run; it is never a silent pass.

    Class: NEW CAPABILITY — the plausible wrong harness derives each block's status from the shell's
    final status alone, so a block that exits 0 ends the page and every block after it reads as
    passed with no output, although none of its commands ran.
    Why: a page whose second block holds the command that matters passes while that command never
    executes, which is the failure the corpus exists to catch.
    Kills: reporting exit status 0 for every block when the shell's own status is 0.
    Second implementation: a harness running each block in its own shell runs the second block and
    reports its output; a harness that reports the unreached block with no status also passes.
    """
    page = (
        f"<!-- corpus-run -->\n{FENCE}bash\nexit 0\n{FENCE}\n\n<!-- corpus-run -->\n{FENCE}bash\necho second\n{FENCE}\n"
    )
    result = harness.run_page(page, cwd=tmp_path, env=dict(os.environ))
    second = result.blocks[1]
    ran = second.exit_code == 0 and "second" in second.output
    reported_unreached = second.exit_code is None
    assert ran or reported_unreached, (second.exit_code, second.output)
