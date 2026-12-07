"""Tests of the every-section readers: a cell marker is `#`, at most one space, `%%`; a second section's files partition, resolve and keep their stored copies; a file name in two sections is refused.

The fixtures are git repositories built inside `tmp_path` with a two-section corpus record whose
derived fields are computed from the files, staged and never committed, so no git identity is needed.
"""

import hashlib
import subprocess
from pathlib import Path

import pytest

from tests.correspondence import corpus_record, extent, generate_extractions, ledger, lift

pytestmark = pytest.mark.state_check

FIRST_FILE, FIRST_TEXT = "_a.py", "#%%\ndef a():\n    return 1\n"
SECOND_FILE, SECOND_TEXT = "_b.py", "# %%\ndef b():\n    return 2\n"


@pytest.mark.parametrize(
    ("line", "expected"),
    [
        ("#%%", True),
        ("# %%", True),
        ("#%% a title", True),
        ("# %% [markdown]", True),
        ("#  %%", False),
        ("#\t%%", False),
        (" # %%", False),
        ("# %", False),
        ("x = 1  # %%", False),
    ],
)
def test_a_cell_marker_has_at_most_one_space_between_the_hash_and_the_percents(line, expected):
    """Property: `is_marker` is true for `#` then at most one space then two `%`, and for nothing else.

    Class: lines at the edge of the rule: zero and one space, two spaces, a tab, an indent, one
    `%`, and a trailing comment. Why: both marker sites of `extent` share this predicate, so a
    looser or tighter reading moves unit keys. Killed by: `startswith("#%%")` (rejects `# %%`) and
    a pattern allowing any whitespace (accepts two spaces).
    """
    assert extent.is_marker(line) is expected


def _file_entry(text: str, name: str) -> str:
    data = text.encode("utf-8")
    return (
        f'[[section.file]]\npath = "{name}"\nrole = "candidate"\ngroup = "retained"\nupstream_sourced = true\n'
        f'sha256 = "{hashlib.sha256(data).hexdigest()}"\nlines = {len(text.splitlines())}\n'
        f'runs = "UNESTABLISHED"\nruns_ground = "synthetic"\n'
    )


def _section(name: str, directory: str, files: dict[str, str]) -> str:
    manifest = "".join(
        f"{hashlib.sha256(text.encode('utf-8')).hexdigest()}  {rel}\n" for rel, text in sorted(files.items())
    )
    set_digest = corpus_record.SET_DIGEST_PREFIX + hashlib.sha256(manifest.encode("utf-8")).hexdigest()
    fields = "\n".join(
        f'{field} = "{value}"'
        for field, value in [
            ("name", name),
            ("directory", directory),
            ("upstream", "https://example.invalid/synthetic"),
            ("upstream_branch", "main"),
            ("revision", "0" * 40),
            ("upstream_path", "synthetic"),
            ("candidate_rule", "top-level .py files"),
            ("extent_rule", "a synthetic six-part rule"),
            ("set_digest", set_digest),
            ("verification_date", "2026-10-12"),
            ("verification_command", "none"),
            ("verification_result", "synthetic"),
        ]
    )
    entries = "\n".join(_file_entry(text, rel) for rel, text in sorted(files.items()))
    return f"[[section]]\n{fields}\nunparseable_candidate_files = 0\n\n{entries}\n"


def _corpus(tmp_path: Path, sections: list[tuple[str, str, dict[str, str]]]) -> Path:
    """Write each section's files and one record naming every section; stage them in a fresh git repository."""
    parts = [f'rule = "{corpus_record.RECORD_RULE}"\n']
    for name, directory, files in sections:
        (tmp_path / directory).mkdir()
        for rel, text in files.items():
            (tmp_path / directory / rel).write_text(text, encoding="utf-8")
        parts.append(_section(name, directory, files))
    (tmp_path / corpus_record.RECORD_NAME).write_text("\n".join(parts), encoding="utf-8")
    subprocess.run(["git", "init", "-q"], cwd=tmp_path, check=True)
    subprocess.run(["git", "add", "-A"], cwd=tmp_path, check=True)
    return tmp_path


def _two_sections(tmp_path: Path) -> Path:
    return _corpus(
        tmp_path,
        [("first", "legacy_one", {FIRST_FILE: FIRST_TEXT}), ("late", "legacy_two", {SECOND_FILE: SECOND_TEXT})],
    )


def test_a_second_section_whose_file_uses_a_spaced_marker_partitions_with_no_unowned_line(tmp_path):
    """Property: a file of the second section whose cells open with `# %%` has every line in exactly one unit, and its key resolves.

    Class: any record with a section after the first. Why: `retained_files`, `_read` and
    `resolve` read the first section alone, so the late file was never partitioned, and a `# %%`
    marker line was read as an ordinary comment. Killed by: reading `section[0]` only (the late
    file is absent from the totals) and by `startswith("#%%")` (the marker line is then unowned).
    """
    root = _two_sections(tmp_path)
    assert corpus_record.record_findings(root) == []
    assert extent.retained_files(root) == [FIRST_FILE, SECOND_FILE]
    findings, totals = extent.check(root)
    assert findings == []
    assert totals["lines"] == len(FIRST_TEXT.splitlines()) + len(SECOND_TEXT.splitlines())
    assert totals["units"] == 2
    assert (totals["none"], totals["multi"]) == (0, 0)
    assert extent.resolve(f"{SECOND_FILE}:1-3", root) == [1, 2, 3]
    assert extent.section_of(root, SECOND_FILE)["name"] == "late"


def test_a_record_naming_one_candidate_file_in_two_sections_is_refused_naming_both(tmp_path):
    """Property: a candidate file name listed by two sections is a finding naming the file and both sections.

    Class: any record in which one candidate name occurs in two sections, whatever the directories.
    Why: a key is `{file}:{ranges}` and names no section, so the same name twice makes it ambiguous.
    Killed by: omitting the refusal (the record then passes).
    """
    root = _corpus(
        tmp_path,
        [("first", "legacy_one", {FIRST_FILE: FIRST_TEXT}), ("late", "legacy_two", {FIRST_FILE: SECOND_TEXT})],
    )
    findings = corpus_record.record_findings(root)
    assert f"candidate file {FIRST_FILE} occurs in sections first and late" in findings, findings


def test_two_sections_that_share_a_name_and_list_one_candidate_file_are_refused(tmp_path):
    """Property: a candidate file name listed by two sections is refused even when the two sections carry one name.

    Class: a record whose second `[[section]]` repeats the first's `name` (a copied header left
    unrenamed) with its own directory. Why: the criterion refuses one candidate name in two
    sections, and `section_of` then returns the first section for the late file, so its key is
    resolved and cut from the wrong directory. Killed by: keying the refusal on the section's
    name rather than on the section itself.
    """
    root = _corpus(
        tmp_path,
        [("first", "legacy_one", {FIRST_FILE: FIRST_TEXT}), ("first", "legacy_two", {FIRST_FILE: SECOND_TEXT})],
    )
    findings = corpus_record.record_findings(root)
    assert any(f.startswith(f"candidate file {FIRST_FILE} occurs in sections ") for f in findings), findings


def test_a_lift_whose_file_no_section_lists_is_refused_as_a_lift_error(tmp_path):
    """Property: running a lift whose unit names a file that no section lists raises `LiftError` naming the unit.

    Class: a declaration whose unit file is absent from every section of a record that lists files
    (a typo in the unit key). Why: `LiftError` is the lift runner's one refusal type, and `reach`
    catches it to print `refused:` and to treat a cache key as unusable; a bare `KeyError` from
    `extent.section_of` escapes both. Killed by: letting `lift._section` propagate `section_of`'s
    `KeyError`.
    """
    root = _two_sections(tmp_path)
    (root / lift.LIFTS).mkdir(parents=True)
    (root / lift.LIFTS / "sys_a.py").write_text(
        "from tests.correspondence.lift import declares_lift\n\n\n"
        '@declares_lift(unit="_missing.py:1-1")\n'
        "def declare(fixtures):\n"
        '    """Bind nothing; the unit names a file no section lists."""\n'
        "    return {}, lambda ns: None\n",
        encoding="utf-8",
    )
    (declaration,) = lift.discover(root)
    with pytest.raises(lift.LiftError, match="_missing.py"):
        lift.run_lift(declaration)


def test_the_stale_text_sweep_keeps_every_sections_cited_copies(tmp_path):
    """Property: `generate` writes each cited range under its own section's name and a second run deletes none of them.

    Class: a ledger citing one unit in each of two sections. Why: the cut read the first
    section's directory and the sweep deleted any stored text outside the first section's
    population. Killed by: cutting every range from section 0 (the late file is then not found in
    the first directory) and by a sweep that keeps only the first section's copies.
    """
    root = _two_sections(tmp_path)
    folder = root / ledger.LEDGER_DIR
    folder.mkdir(parents=True)
    for file in (FIRST_FILE, SECOND_FILE):
        (folder / f"{file[:-3]}.toml").write_text(
            f'legacy_file = "{file}"\n\n[[row]]\nkey = "{file}:1-3"\ndisposition = "scope-in"\n', encoding="utf-8"
        )
    first = generate_extractions.generate(root)
    stored_root = root / "tests/correspondence/extractions"
    stored = sorted(p.relative_to(stored_root).as_posix() for p in stored_root.rglob("*.txt"))
    assert stored == ["first/_a/1-3.txt", "late/_b/1-3.txt"]
    assert first["removed"] == 0
    assert (stored_root / "late/_b/1-3.txt").read_bytes() == SECOND_TEXT.encode("utf-8")
    assert generate_extractions.generate(root)["removed"] == 0
