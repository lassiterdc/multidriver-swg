"""The precision check: the tags this checkout's `src/` carries, and the six ways a tree is refused.

The check reads the tags of a tree without importing it, looks each identifier up in the register, and
compares the number of modules it parsed with the number git lists under `src/`. It prints one line naming
its two counts and the three things it cannot measure, and that line names no file and no system: the line
states how much was read, and what it could not reach is the third part of it.

The validator is `precision_findings`, which takes the root of a checkout. The test over this checkout calls
it with the repository root; every other test writes a small tree under `tmp_path` and breaks one thing, so
each refusal is one arm. The module count is measured from
`git ls-files --cached --others --exclude-standard -- "src/*.py"`, an enumeration that is not the scan's own
walk: `--others` is what makes a module written and not yet staged count, and a module the ignore rules
exclude is what makes a walk that read it disagree with git.

The register is header-only at this chunk, so every tagged fixture names an identifier it does not hold; each
arm therefore asserts the finding it is about, and the arm over this checkout is the one that must be clean.
"""

from __future__ import annotations

import subprocess
from pathlib import Path

import multidriver_swg
from multidriver_swg.method_attribution import TagScan, entry_named, load, scan

REPO_ROOT = Path(multidriver_swg.__file__).resolve().parents[2]
UNMEASURED = (
    "UNMEASURED: whether every implemented published method has an entry, whether every implementing function "
    "is tagged, and whether each entry's relation kind is true"
)
IMPORT_LINE = "from multidriver_swg.method_attribution import implements_method\n"


def summary_line(result: TagScan) -> str:
    """The one line the check prints: its two counts, then the three statements it cannot measure."""
    return f"method tags read {len(result.tags)} over modules parsed {result.modules_parsed}; {UNMEASURED}"


def precision_findings(root: Path) -> list[str]:
    """Every disagreement between the tags under `root/src`, the shipped register, and git's list of modules.

    The register is the shipped one, so a tag naming an identifier it does not hold is refused here rather
    than at a run. The module count is compared only where `root` is a git work tree, because a tree that
    lists no files cannot disagree with the walk about them.
    """
    result = scan(Path(root) / "src")
    shipped = load()
    findings: list[str] = []
    for tag in result.tags:
        where = f"{tag.module}:{tag.line}: {tag.function}"
        if tag.argument is None:
            findings.append(f"{where}: the tag carries no single string literal to look up")
        elif entry_named(shipped, tag.argument) is None:
            findings.append(f"{where}: the identifier {tag.argument!r} names no register entry")
        if tag.above_pair_side:
            findings.append(f"{where}: the tag is written above pair_side")
        if tag.kind != "plain":
            findings.append(f"{where}: the tag is written on a {tag.kind} function")
    findings += [
        f"{entry.module}:{entry.line}: the tag is imported as {entry.alias!r}, so a decorator list cannot show it"
        for entry in result.renamed_imports
    ]
    listed = _git_module_count(root)
    if listed is not None and listed != result.modules_parsed:
        findings.append(f"{result.modules_parsed} module(s) parsed but git lists {listed} under src/")
    return findings


def _git_module_count(root: Path) -> int | None:
    """The modules git lists under `src/`, or None when `root` is not a git work tree."""
    listed = subprocess.run(
        ["git", "-C", str(root), "ls-files", "--cached", "--others", "--exclude-standard", "--", "src/*.py"],
        capture_output=True,
        text=True,
        check=False,
    )
    if listed.returncode != 0:
        return None
    return len([line for line in listed.stdout.splitlines() if line.strip()])


def _write(root: Path, modules: dict[str, str]) -> Path:
    """Write `modules` as `{path under src: source}` and return the root."""
    for relative, source in modules.items():
        path = root / "src" / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(source, encoding="utf-8")
    return root


def _repository(root: Path, staged: dict[str, str], extra: dict[str, str], ignored: tuple[str, ...] = ()) -> Path:
    """Write `staged` into a fresh repository, commit it with `ignored` in `.gitignore`, then write `extra`."""
    _write(root, staged)
    (root / ".gitignore").write_text("".join(f"{pattern}\n" for pattern in ignored), encoding="utf-8")
    for command in (
        ["init", "-q", "-b", "main"],
        ["add", *[f"src/{relative}" for relative in staged], ".gitignore"],
        ["-c", "user.name=check", "-c", "user.email=check@example.org", "commit", "-q", "-m", "base"],
    ):
        subprocess.run(["git", "-C", str(root), *command], check=True, capture_output=True)
    return _write(root, extra)


def _tagged(decorator: str, body: str = "def f(values):\n    return max(values)\n") -> str:
    """A module importing the tag, applying `decorator` to a function whose body is `body`."""
    return IMPORT_LINE + "\n\n" + decorator + "\n" + body


def test_this_checkout_reads_no_tag_over_every_module_a_run_would_see(capsys):
    """Property: `src/` holds no tag, its module count equals git's, and the printed line states both counts.

    Class: the shipped tree, where no function carries a tag yet, and the enumeration that is not the walk's.
    Why: the check's two counts are the only figures it states, and the count is what says the walk reached
    what the checkout holds; a walk that skipped a directory would report fewer modules and look cleaner for
    it. Killed by: counting the tags rather than the modules, or enumerating with a plain `git ls-files`,
    which omits a module written and not yet staged. Second correct implementation: walking the tree for the
    count and comparing it with the scan's own figure.
    """
    result = scan(REPO_ROOT / "src")
    line = summary_line(result)

    with capsys.disabled():
        print(line)

    counts = f"method tags read {len(result.tags)} over modules parsed {result.modules_parsed}; "
    assert line.startswith(counts)
    assert line.endswith(UNMEASURED)
    assert precision_findings(REPO_ROOT) == []
    assert len(result.tags) == 0
    assert result.modules_parsed == _git_module_count(REPO_ROOT)


def test_a_module_written_and_not_yet_staged_counts_on_both_sides(tmp_path: Path):
    """Property: an untracked module under `src/` is parsed by the walk and listed by git, so the check passes.

    Class: a checkout in the middle of a change, which is every chunk before its commit. Why: this chunk and
    the ones after it write modules under `src/` before they commit, and a comparison that missed such a
    module would refuse a correct tree. Killed by: a plain `git ls-files` on the git side. Second correct
    implementation: comparing with `git status`'s untracked list beside `ls-files`.
    """
    root = _repository(
        tmp_path / "repo",
        {"pkg/__init__.py": "", "pkg/held.py": "VALUE = 1\n"},
        {"pkg/written.py": "VALUE = 2\n"},
    )

    assert scan(root / "src").modules_parsed == 3
    assert _git_module_count(root) == 3
    assert precision_findings(root) == []


def test_a_tag_with_no_single_string_literal_is_refused(tmp_path: Path):
    """Property: a tag whose argument is a name, a keyword call or a second argument has nothing to look up.

    Class: the three ways a tag names no identifier. Why: the register lookup needs the string the tag names
    at the line that writes it, and a value bound elsewhere is not a statement the scan can read. Killed by: a
    scanner that reads the call's first argument whatever it is. Second correct implementation: a scanner
    that reads a constant of any type and refuses a non-string later.
    """
    for name, decorator in {
        "a-name": "@implements_method(IDENTIFIER)",
        "a-keyword": '@implements_method(identifier="gumbel-19-58")',
        "two-arguments": '@implements_method("a", "b")',
    }.items():
        root = _write(tmp_path / name, {"pkg/mod.py": _tagged(decorator)})

        findings = precision_findings(root)

        assert findings, name
        assert "no single string literal" in findings[0]


def test_a_tag_naming_no_register_entry_is_refused(tmp_path: Path):
    """Property: a tag whose identifier the register does not hold is one finding naming the identifier.

    Class: the register's lookup, while the shipped register is header-only. Why: a tag naming nothing is a
    claim a run cannot resolve, and the check is where it is caught before a run reaches it. Killed by: a
    check that compares the tag count with zero instead of looking each identifier up.
    """
    root = _write(tmp_path, {"pkg/mod.py": _tagged('@implements_method("gumbel-19-58")')})

    findings = precision_findings(root)

    assert len(findings) == 1
    assert "gumbel-19-58" in findings[0]
    assert "names no register entry" in findings[0]


def test_a_tag_written_above_pair_side_is_refused(tmp_path: Path):
    """Property: a tag above `pair_side` draws the order finding; the same tag below it does not.

    Class: both decorator orders. Why: the package writes the tag below the registration it belongs to, and a
    scan that could not tell the two orders apart could not refuse the one it does not write. Killed by: a
    scanner that reports `above_pair_side` as always false, or one that reports it as always true.
    """
    above = _write(
        tmp_path / "above",
        {
            "pkg/mod.py": IMPORT_LINE
            + "from multidriver_swg.pairs import pair_side\n"
            + "\n\n"
            + '@implements_method("gumbel-19-58")\n'
            + '@pair_side(pair="p", side="current")\n'
            + "def f(values):\n    return max(values)\n"
        },
    )
    below = _write(
        tmp_path / "below",
        {
            "pkg/mod.py": IMPORT_LINE
            + "from multidriver_swg.pairs import pair_side\n"
            + "\n\n"
            + '@pair_side(pair="p", side="current")\n'
            + '@implements_method("gumbel-19-58")\n'
            + "def f(values):\n    return max(values)\n"
        },
    )

    assert [finding for finding in precision_findings(above) if "above pair_side" in finding] == [
        "pkg/mod.py:5: f: the tag is written above pair_side"
    ]
    assert not [finding for finding in precision_findings(below) if "above pair_side" in finding]


def test_a_tag_on_a_generator_or_a_coroutine_function_is_refused(tmp_path: Path):
    """Property: a tag on a `def` holding `yield`, and one on an `async def`, are each refused as that kind.

    Class: the two kinds the decorator does not refuse and this check does. Why: the decorator records a call,
    and either function returns an object before its body runs, so the record would name a method the run may
    never use. Killed by: a check that reads the kind and never tests it.
    """
    for kind, body in {
        "generator": "def f(values):\n    for value in values:\n        yield value\n",
        "coroutine": "async def f(values):\n    return max(values)\n",
    }.items():
        root = _write(tmp_path / kind, {"pkg/mod.py": _tagged('@implements_method("gumbel-19-58")', body)})

        findings = precision_findings(root)

        assert any(f"on a {kind} function" in finding for finding in findings), kind


def test_a_renamed_import_of_the_tag_is_refused_at_its_line(tmp_path: Path):
    """Property: `from … import implements_method as im` is one finding with the file, line and bound name.

    Class: the alias a decorator list cannot show. Why: `@im(...)` still tags, so the import is the only place
    the alias is visible to a source reader; a check that read decorators alone would pass it. Killed by: a
    renamed-import list that is collected and never tested.
    """
    root = _write(
        tmp_path,
        {
            "pkg/mod.py": "from multidriver_swg.method_attribution import implements_method as im\n"
            + "\n\n"
            + '@im("gumbel-19-58")\n'
            + "def f(values):\n    return max(values)\n"
        },
    )

    findings = precision_findings(root)

    assert [finding for finding in findings if "imported as" in finding] == [
        "pkg/mod.py:1: the tag is imported as 'im', so a decorator list cannot show it"
    ]


def test_a_module_the_walk_read_that_git_does_not_list_is_refused(tmp_path: Path):
    """Property: a module under `src/` that git's enumeration omits is one finding naming both counts.

    Class: the count comparison, over a module the repository's ignore rules exclude. Why: the count exists to
    make a walk that disagrees with the checkout visible, and an ignored module is that disagreement held
    still while the test reads it. Killed by: a count taken from the walk alone, which always agrees with
    itself.
    """
    root = _repository(
        tmp_path / "repo",
        {"pkg/__init__.py": ""},
        {"pkg/hidden.py": "VALUE = 1\n"},
        ignored=("src/pkg/hidden.py",),
    )

    assert _git_module_count(root) == 1
    assert precision_findings(root) == ["2 module(s) parsed but git lists 1 under src/"]


def test_the_check_names_no_file_and_no_system_in_its_line():
    """Property: the summary line carries the two counts and the three unmeasured statements, and no path.

    Class: the line the check prints on every run. Why: the line is what a run's log states about attribution,
    so a file list in it would read as a finding and a system name would tie it to one row of the run. Killed
    by: printing the findings into the line. Second correct implementation: a line built from the two counts
    with the constant unmeasured sentence beside them, as here.
    """
    line = summary_line(TagScan())

    assert line == f"method tags read 0 over modules parsed 0; {UNMEASURED}"
    assert "/" not in line and "\\" not in line
    assert ".py" not in line
