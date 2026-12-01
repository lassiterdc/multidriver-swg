"""Tests of the page harness: the marked blocks run, the marked numbers are held, and the reading is honest.

The first four pages below are the harness's own specification: one passes, one fails in its second
block, one quotes a number its command does not print, and one marks a number without stating a
command for it. A harness that reported only the first, or that ran each block in a shell of its own,
would leave the others green, so each page is asserted separately.

Every test here is NEW CAPABILITY: the harness is new code, so a regression bar has nothing to be red
on. Each docstring names the plausible wrong harness this test is red under, the consequence that
makes the property required, the production change that makes the test fail, and a materially
different correct harness under which the assertion still passes.
"""

from __future__ import annotations

from pathlib import Path
from typing import cast

import pytest

from tests.docs_corpus import conftest, harness

REPOSITORY = Path(__file__).resolve().parents[2]

PASSING_PAGE = """# A page that passes

The two blocks below share one shell: the first sets a variable, and the second reads it.

<!-- corpus-run -->
```bash
corpus_token=kept
printf 'first\\n'
```

The value a block sets is still set in the block after it.

<!-- corpus-run -->
```bash
test "$corpus_token" = kept
printf '%s\\n' "$corpus_token" > token.txt
cat token.txt
```

The answer is 42<!-- corpus-number: answer -->.
<!-- corpus-value: answer = expr 40 + 2 -->
"""

FAILING_BLOCK_PAGE = """# A page whose second block fails

<!-- corpus-run -->
```bash
printf 'first\\n'
```

<!-- corpus-run -->
```bash
printf 'second\\n'
false
```

The third block never runs, because the shell stops at the first command that fails.

<!-- corpus-run -->
```bash
printf 'third\\n'
```
"""

NUMBER_MISMATCH_PAGE = """# A page whose quoted number is not what its command prints

The answer is 41<!-- corpus-number: answer -->.
<!-- corpus-value: answer = expr 40 + 2 -->
"""

NO_VALUE_PAGE = """# A page that marks a number and states no command

The answer is 42<!-- corpus-number: answer -->.
"""

FAILING_COMMAND_PAGE = """# A page whose number command fails

The answer is 42<!-- corpus-number: answer -->.
<!-- corpus-value: answer = exit 3 -->
"""

UNMARKED_PAGE = """# A page whose unmarked blocks do not run

An unmarked block is shown to a reader and never executed:

```bash
printf 'shown only\\n'
exit 1
```

A marked block written in another language is not a command either:

<!-- corpus-run -->
```text
exit 1
```

<!-- corpus-run -->
```bash
printf 'ran\\n'
```
"""

SAMPLE_MARKER_PAGE = """# A page that shows a number marker as a sample

<!-- corpus-run -->
```bash
printf 'nothing is marked here\\n'
```

A reader sees the marker spelled like this:

```text
42<!-- corpus-number: answer -->
```
"""

VERSIONED_PAGE = """# A page that quotes the version

<!-- corpus-run -->
```bash
printf '{toolkit_version}\\n'
```

The version is 1.2.3<!-- corpus-number: version -->.
<!-- corpus-value: version = printf '1.2.3\\n' -->
"""

VALUE_FROM_BLOCK_PAGE = """# A page whose number reads what its block wrote

<!-- corpus-run -->
```bash
printf '7\\n' > answer.txt
```

The answer is 7<!-- corpus-number: answer -->.
<!-- corpus-value: answer = cat answer.txt -->
"""

UNCLOSED_PAGE = """# A page whose block is never closed

<!-- corpus-run -->
```bash
printf 'never closed\\n'
"""


def _page(tmp_path: Path, name: str, text: str) -> Path:
    """Write `text` to a page under `tmp_path` and return its path."""
    path = tmp_path / name
    path.write_text(text, encoding="utf-8")
    return path


def test_a_page_whose_blocks_and_number_pass_passes(tmp_path: Path) -> None:
    """Property: the passing page runs both blocks in one shell, and its quoted number matches.

    Class: NEW CAPABILITY — the plausible wrong harness runs each block in a shell of its own, so
    the second block reads an unset `corpus_token` and the page fails.
    Why: a page's later command depends on the directory or variable an earlier block set, so a
    per-block shell would run prose a reader could never run.
    Kills: running each block in a fresh shell, or comparing a number without stripping its newline.
    Second implementation: a harness that keeps one `bash -e` alive over stdin, rather than writing
    the blocks to a script file, asserts the same outputs.
    """
    result = harness.run_page(_page(tmp_path, "passing.md", PASSING_PAGE), cwd=tmp_path)
    assert result.ok, result.failures()
    assert [block.exit_code for block in result.blocks] == [0, 0]
    assert result.blocks[0].output == "first\n"
    assert result.blocks[1].output == "kept\n"
    assert result.numbers[0].passed


def test_the_failing_block_is_named_and_the_block_after_it_never_runs(tmp_path: Path) -> None:
    """Property: a block that exits 1 stops the page, and the block after it reports no status.

    Class: NEW CAPABILITY — the plausible wrong harness reads only the shell's final status and
    reports every block as 0, or keeps running after a failure.
    Why: a page that continues past a failed command shows a reader a pass that depended on it.
    Kills: ignoring the shell's exit status, or dropping `-e` from the shell's argument list.
    Second implementation: a harness that sets `set -e` inside the script and reads the failing
    block from a trap's status line reports the same `[0, 1, None]`.
    """
    result = harness.run_page(_page(tmp_path, "failing.md", FAILING_BLOCK_PAGE), cwd=tmp_path)
    assert not result.ok
    assert [block.exit_code for block in result.blocks] == [0, 1, None]
    assert result.blocks[1].output == "second\n"
    assert result.blocks[2].output == ""
    failures = result.failures()
    assert any("block 2" in failure and "1" in failure for failure in failures)
    assert any("block 3" in failure for failure in failures)


def test_a_quoted_number_that_disagrees_with_its_command_fails(tmp_path: Path) -> None:
    """Property: the page quotes 41 and its command prints 42, so the page fails naming both.

    Class: NEW CAPABILITY — the plausible wrong harness compares only the command's exit status,
    which `expr` gets right, or compares the un-stripped output.
    Why: a number a page quotes is what a reader trusts, and a command that succeeds while printing
    another number is exactly the drift this check exists to find.
    Kills: dropping the expected-versus-actual comparison.
    Second implementation: a harness comparing the command's output after `split()` reports the
    same disagreement.
    """
    result = harness.run_page(_page(tmp_path, "mismatch.md", NUMBER_MISMATCH_PAGE), cwd=tmp_path)
    assert not result.ok
    number = result.numbers[0]
    assert (number.expected, number.actual) == ("41", "42")
    assert any("41" in failure and "42" in failure for failure in result.failures())


def test_a_marked_number_with_no_value_line_fails(tmp_path: Path) -> None:
    """Property: a marked number the page never states a command for is a failure, not a skip.

    Class: NEW CAPABILITY — the plausible wrong harness treats a missing value line as nothing to
    check and passes the page.
    Why: a page that quotes a number nobody verifies is the drift the harness exists to catch, and a
    skip makes an unverified number indistinguishable from a verified one.
    Kills: making a missing command a pass, or dropping marked numbers with no command from the
    returned checks.
    Second implementation: a harness reporting the missing command under a differently worded
    failure still passes, because the assertion reads the check's missing command and the failure
    naming the number.
    """
    result = harness.run_page(_page(tmp_path, "no-value.md", NO_VALUE_PAGE), cwd=tmp_path)
    assert not result.ok
    assert result.numbers[0].command is None
    assert any("answer" in failure for failure in result.failures())


def test_a_number_command_that_exits_non_zero_fails(tmp_path: Path) -> None:
    """Property: a command that exits non-zero fails even when the text it printed is the quoted text.

    Class: NEW CAPABILITY — the plausible wrong harness compares output only and passes a command
    that printed the right number and then failed.
    Why: a command whose status is ignored can have printed its number before failing, and a reader
    would take the page as verified.
    Kills: dropping the command's exit status from the check.
    Second implementation: a harness that runs the command under `check=True` and reports the raised
    status asserts the same failure.
    """
    result = harness.run_page(_page(tmp_path, "command.md", FAILING_COMMAND_PAGE), cwd=tmp_path)
    assert not result.ok
    assert result.numbers[0].exit_code == 3
    assert any("answer" in failure for failure in result.failures())


def test_check_page_raises_the_failures_it_found(tmp_path: Path) -> None:
    """Property: the checking wrapper turns the second block's status into an assertion naming it.

    Class: NEW CAPABILITY — the plausible wrong wrapper returns the result to its caller and never
    raises, so a page part's test would pass on a failed page.
    Why: every page part asserts through this wrapper, so a wrapper that returns instead of raising
    removes the only thing standing between a broken page and a green corpus job.
    Kills: returning the result from `check_page` instead of raising when it is not ok.
    Second implementation: a wrapper raising `AssertionError` with the failures joined differently
    still names block 2.
    """
    page = _page(tmp_path, "failing.md", FAILING_BLOCK_PAGE)
    with pytest.raises(AssertionError, match="block 2"):
        harness.check_page(page, cwd=tmp_path)


def test_an_unmarked_block_and_a_marked_block_of_another_language_never_run(tmp_path: Path) -> None:
    """Property: only a marked `bash` block is a command; an unmarked one and a marked `text` one are shown.

    Class: NEW CAPABILITY — the plausible wrong harness runs every `bash` fence, so the unmarked
    block's `exit 1` fails the page.
    Why: a page shows sample commands a reader must not expect the corpus to run, and running one
    would fail a page whose prose is correct.
    Kills: dropping the marker requirement, or accepting any marked fence regardless of language.
    Second implementation: a harness that tracks fences with an explicit stack and tests the marker
    on the fence's predecessor returns the same one command.
    """
    result = harness.run_page(_page(tmp_path, "unmarked.md", UNMARKED_PAGE), cwd=tmp_path)
    assert result.ok, result.failures()
    assert [block.command for block in result.blocks] == ["printf 'ran\\n'"]


def test_a_marker_inside_a_code_sample_is_sample_text(tmp_path: Path) -> None:
    """Property: a page may show a reader a marker without carrying a marked number of its own.

    Class: NEW CAPABILITY — the plausible wrong harness scans the whole page text, so the sample's
    marker becomes a marked number with no command and fails the page.
    Why: a page that documents the marker syntax must not thereby acquire a number it never meant
    to verify.
    Kills: dropping the prose/fence split from marker extraction.
    Second implementation: a scanner that toggles a boolean at each fence and reads markers only
    while it is off returns the same empty marks.
    """
    assert harness.marked_numbers(SAMPLE_MARKER_PAGE) == ()
    assert harness.value_commands(SAMPLE_MARKER_PAGE) == {}
    assert harness.run_page(SAMPLE_MARKER_PAGE, cwd=tmp_path).ok


def test_a_block_that_ends_the_shell_without_failing_leaves_later_blocks_unrun(tmp_path: Path) -> None:
    """Property: a block whose last command is `exit 0` ends the shell successfully, and later blocks report no status.

    Class: NEW CAPABILITY — the plausible wrong harness derives each block's status from the shell's
    final status alone, so a block that exits 0 leaves every later block reported as passed although
    none of their commands ran.
    Why: a page whose later block holds the command that matters would pass while that command never
    executes, which is the failure the corpus exists to catch.
    Kills: reporting exit status 0 for a block whose separator was never printed.
    Second implementation: a harness running each block in its own shell runs the later block and
    reports its output; this test's `ran or reported_unreached` arm admits that form.
    """
    page = "<!-- corpus-run -->\n```bash\nexit 0\n```\n\n<!-- corpus-run -->\n```bash\necho second\n```\n"
    result = harness.run_page(page, cwd=tmp_path)
    second = result.blocks[1]
    ran = second.exit_code == 0 and "second" in second.output
    reported_unreached = second.exit_code is None
    assert ran or reported_unreached, (second.exit_code, second.output)
    assert not result.ok
    assert any(
        "block 2" in failure and "the shell ended before reaching it" in failure for failure in result.failures()
    )


def test_a_number_command_runs_after_the_blocks(tmp_path: Path) -> None:
    """Property: a marked number reads a file its page's own block wrote, so blocks run first.

    Class: NEW CAPABILITY — the plausible wrong harness runs the value commands before the blocks,
    so `cat answer.txt` finds no file and the number fails.
    Why: a page quotes a number its own commands produce, so the order is part of the contract.
    Kills: moving the number commands ahead of the block run.
    Second implementation: a harness that collects the commands first but executes them after the
    blocks reports the same `7`.
    """
    result = harness.run_page(_page(tmp_path, "after.md", VALUE_FROM_BLOCK_PAGE), cwd=tmp_path)
    assert result.ok, result.failures()
    assert result.numbers[0].actual == "7"


def test_a_page_that_carries_a_version_token_runs_the_site_hook(tmp_path: Path) -> None:
    """Property: a page carrying a token is substituted by the hook at the given root, before it runs.

    Class: NEW CAPABILITY — the plausible wrong harness runs the page unsubstituted, so the block
    prints the literal token and the number disagrees.
    Why: a page and the commands the corpus runs out of it must be one rendering, or the corpus
    verifies text no reader sees.
    Kills: skipping substitution, or substituting after the blocks are extracted.
    Second implementation: a harness loading the hook with `runpy` rather than `importlib` reports
    the same substituted command and output.
    """
    root = tmp_path / "site"
    root.mkdir()
    (root / "pyproject.toml").write_text('[project]\nname = "example"\nversion = "1.2.3"\n', encoding="utf-8")
    (root / harness.HOOK_FILE).write_text(
        'def substitute_version(text, version):\n    return text.replace("{toolkit_version}", version)\n',
        encoding="utf-8",
    )
    result = harness.run_page(_page(tmp_path, "versioned.md", VERSIONED_PAGE), cwd=tmp_path, repo_root=root)
    assert result.ok, result.failures()
    assert "{toolkit_version}" not in result.blocks[0].command
    assert result.blocks[0].output == "1.2.3\n"


def test_a_page_that_carries_a_version_token_without_the_hook_names_it(tmp_path: Path) -> None:
    """Property: a page that quotes the version without a hook present fails naming the hook.

    Class: NEW CAPABILITY — the plausible wrong harness returns the page unchanged when the hook is
    absent, running a literal token as if it were the version.
    Why: a silent no-op on a token is a page verified against text no reader will ever see.
    Kills: making an absent hook a pass.
    Second implementation: a harness that checks the hook's existence before reading the page's
    tokens raises the same error.
    """
    root = tmp_path / "no-hook"
    root.mkdir()
    (root / "pyproject.toml").write_text('[project]\nname = "example"\nversion = "1.2.3"\n', encoding="utf-8")
    with pytest.raises(harness.HarnessError, match="mkdocs_hooks.py"):
        harness.run_page(VERSIONED_PAGE, cwd=tmp_path, repo_root=root)


def test_an_unclosed_fence_is_refused(tmp_path: Path) -> None:
    """Property: a block that never closes is refused rather than swallowing the rest of the page.

    Class: NEW CAPABILITY — the plausible wrong harness treats every remaining line as the block's
    body, so the rest of the page silently becomes a command.
    Why: an unclosed fence is a page defect, and running prose as a command hides it.
    Kills: dropping the refusal at the end of the page.
    Second implementation: a harness that detects the missing close when the line index runs out,
    without a loop `else`, raises the same error.
    """
    with pytest.raises(harness.HarnessError, match="never closed"):
        harness.run_page(_page(tmp_path, "unclosed.md", UNCLOSED_PAGE), cwd=tmp_path)


def test_rendered_blocks_reads_every_pre_element_and_unescapes_it() -> None:
    """Property: a built page's blocks are its `<pre>` text, across highlighter tags and entities.

    Class: NEW CAPABILITY — the plausible wrong reader takes only the first `<pre>`, strips tags by
    regular expression, or leaves `&lt;` escaped.
    Why: every page part asserts its marked block occurs among these texts, so a reader that drops a
    block reports a rendered block missing when it is present, or vice versa.
    Kills: dropping the depth tracking, or dropping `convert_charrefs`.
    Second implementation: a reader over `<pre>...</pre>` spans plus `html.unescape` returns the
    same two texts on this page.
    """
    page_html = (
        "<p>prose</p>"
        '<pre><code>printf <span class="s">"a &lt; b"</span>\n</code></pre>'
        "<div><pre>second</pre></div>"
        "<p>after</p>"
    )
    assert harness.rendered_blocks(page_html) == ('printf "a < b"\n', "second")


class _Collected:
    """A stand-in for a collected item: the two attributes the directory hook reads."""

    def __init__(self, path: Path) -> None:
        self.path = path
        self.markers: list[pytest.MarkDecorator] = []

    def add_marker(self, marker: pytest.MarkDecorator) -> None:
        """Keep the marker a real item would carry."""
        self.markers.append(marker)

    def get_closest_marker(self, name: str) -> pytest.MarkDecorator | None:
        """The first marker of `name`, as a real item reports it."""
        return next((marker for marker in self.markers if marker.name == name), None)


def _collected(items: list[_Collected]) -> None:
    """Run the directory hook over `items`, which is all a real collection does for these two attributes."""
    conftest.pytest_collection_modifyitems(cast(pytest.Config, None), items)


def test_the_directory_hook_marks_an_item_under_it_and_not_one_outside_it() -> None:
    """Property: membership is the file's path; a test under the directory joins and one outside does not.

    Class: NEW CAPABILITY — the plausible wrong hook marks every collected item, so the whole suite
    joins the corpus job.
    Why: the marker is the corpus job's selection, and a test outside the directory joining it
    reports a corpus run that is not one.
    Kills: dropping the path check from the hook.
    Second implementation: a hook comparing with `Path.is_relative_to` marks the same one item.
    """
    inside = _Collected(conftest.DIRECTORY / "test_example.py")
    outside = _Collected(REPOSITORY / "tests" / "test_whole_suite_workflow.py")
    _collected([inside, outside])
    assert inside.get_closest_marker("docs_corpus") is not None
    assert outside.get_closest_marker("docs_corpus") is None


def test_the_directory_hook_does_not_mark_an_item_twice() -> None:
    """Property: a second collection pass leaves one marker, so selection counts one test and not two.

    Class: NEW CAPABILITY — the plausible wrong hook adds the marker unconditionally, so a second
    pass leaves two and an item reports a doubled marker.
    Why: a duplicated marker is invisible in a count but makes the item's own marker list a
    property of how often collection ran.
    Kills: dropping the already-marked guard.
    Second implementation: a hook consulting `item.iter_markers` instead of `get_closest_marker`
    leaves the same single marker.
    """
    item = _Collected(conftest.DIRECTORY / "test_example.py")
    _collected([item])
    _collected([item])
    assert len(item.markers) == 1


def test_a_test_in_this_directory_carries_the_marker_without_stating_it(
    request: pytest.FixtureRequest,
) -> None:
    """Property: this module states no marker and is selected by `-m docs_corpus`, which is the hook at work.

    Class: NEW CAPABILITY — the plausible wrong tree registers the marker in `pyproject.toml` and
    never adds it, so this test is not selected and the corpus job collects nothing.
    Why: a registered-but-unapplied marker makes an empty corpus selection read as a passing one.
    Kills: removing the directory's collection hook.
    Second implementation: any hook adding the marker at collection time passes, whatever predicate
    it uses for membership.
    """
    assert request.node.get_closest_marker("docs_corpus") is not None
