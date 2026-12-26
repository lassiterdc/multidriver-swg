"""Tests of the corpus record check: it reports every disagreement between the record and the tracked legacy files by file and field, ignores files git does not track, and makes the checks below it report "not measured" when it fails.

The failing-case tests' fixtures are git repositories built inside `tmp_path` from a copy of the
real record and the real tracked corpus files; they are staged, never committed, so no
git identity is needed.
"""

import subprocess
from pathlib import Path

import pytest

from tests.correspondence import corpus_record

pytestmark = pytest.mark.state_check

CORPUS = "_old_code_to_refactor"


def _corpus_fixture(tmp_path: Path) -> Path:
    """Materialise the record and corpus into a fresh git repository and stage them."""
    corpus_record.materialise(corpus_record.REPO_ROOT, tmp_path)
    subprocess.run(["git", "init", "-q"], cwd=tmp_path, check=True)
    subprocess.run(["git", "add", "-A"], cwd=tmp_path, check=True)
    return tmp_path


def test_record_matches_the_tracked_files():
    """Property: the committed record equals its recomputation from this checkout's tracked files.

    Class: the whole record, every file and field. Why: every cited line range assumes these
    bytes. Killed by: any recomputation that disagrees with the record (a wrong digest rule,
    a wrong line count). Second correct implementation: one that hashes files in a different
    order but sorts before building the manifest still passes.
    """
    findings = corpus_record.record_findings()
    assert not findings, "\n".join(findings)


def test_record_matches_a_copied_corpus(tmp_path):
    """Property: the check passes on a correct corpus at a root other than the repository.

    Class: any root whose tracked corpus and record agree. Why: the failing-case tests below
    run at such roots, so this test shows that a correct corpus there yields no finding.
    Killed by: counting a file's lines by its newline characters instead of `str.splitlines()`,
    because 8 of the 18 tracked corpus files end without a final newline. Not killed by: a check
    that ignores `root` and reads the repository instead, since the copy equals the repository;
    the changed-byte and missing-field tests below kill that one. Second correct implementation:
    one reading files through `git show :path` instead of the working tree still passes, since
    the copy is staged unchanged.
    """
    root = _corpus_fixture(tmp_path)
    findings = corpus_record.record_findings(root)
    assert not findings, "\n".join(findings)


def _add_preserved_commit(root: Path, commit: str) -> None:
    """Write a top-level `preserved_commit` field into the record under `root`."""
    path = root / corpus_record.RECORD_NAME
    text = path.read_text(encoding="utf-8")
    rule = f'rule = "{corpus_record.RECORD_RULE}"\n'
    assert text.count(rule) == 1
    path.write_text(
        text.replace(rule, f'{rule}{corpus_record.PRESERVED_COMMIT_FIELD} = "{commit}"\n', 1), encoding="utf-8"
    )


def test_section_files_reads_a_preserved_commit_after_the_working_tree_moved(tmp_path):
    """Property: with `preserved_commit` set, `section_files` returns the committed bytes even when the working tree lacks them.

    Class: a record naming a committed corpus whose working-tree directory has moved away. Why: after the
    removal the files live only in the tagged commit, so every reader must get the committed bytes. Killed by:
    reading the working tree regardless of `preserved_commit`. Second correct implementation: `git show
    {commit}:{path}` per file returns the same bytes.
    """
    root = _corpus_fixture(tmp_path)
    subprocess.run(
        ["git", "-c", "user.name=t", "-c", "user.email=t@example.invalid", "commit", "-q", "-m", "corpus"],
        cwd=root,
        check=True,
    )
    commit = (
        subprocess.run(["git", "rev-parse", "HEAD"], cwd=root, capture_output=True, check=True)
        .stdout.decode("utf-8")
        .strip()
    )
    original = (root / CORPUS / "_inputs.py").read_bytes()
    (root / CORPUS).rename(root / "moved")
    _add_preserved_commit(root, commit)
    files = corpus_record.section_files(root, "stormy")
    assert files["_inputs.py"] == original
    assert corpus_record.record_findings(root) == []
    destination = root / "materialised"
    corpus_record.materialise(root, destination)
    assert "preserved_" not in (destination / corpus_record.RECORD_NAME).read_text(encoding="utf-8")
    assert (destination / CORPUS / "_inputs.py").read_bytes() == original


def test_commit_absent_from_a_clone_reports_not_measured(tmp_path):
    """Property: a record naming a commit this clone lacks is a corpus-record finding and makes dependents skip as not measured.

    Class: a record whose `preserved_commit` object is absent from the object store. Why: a fresh clone that did
    not fetch the tag cannot read the corpus, and must report not measured rather than read nothing as a pass.
    Killed by: treating a missing commit as an empty section. Second correct implementation: checking
    `git cat-file -e` before listing gives the same refusal.
    """
    root = _corpus_fixture(tmp_path)
    _add_preserved_commit(root, "f" * 40)
    with pytest.raises(corpus_record.PreservedCommitAbsentError):
        corpus_record.section_files(root, "stormy")
    findings = corpus_record.record_findings(root)
    assert findings and any("preserved_commit" in f for f in findings), "\n".join(findings)
    with pytest.raises(pytest.skip.Exception) as skipped:
        corpus_record.require_record(root)
    assert str(skipped.value).startswith(corpus_record.NOT_MEASURED)
    assert corpus_record.main(root) == 1


def test_a_changed_byte_is_named_by_file_and_field(tmp_path):
    """Property: a candidate file whose bytes differ from the record is named with the field `sha256`.

    Class: any tracked file whose content changed while its length in lines did not. Why: the
    stored extractions and ledger keys cite these bytes; a silent change moves what they cite.
    Killed by: skipping the per-file digest comparison (the set digest still fails, but it does
    not name the file). Second correct implementation: comparing a different strong digest of
    each file, named in the same field, still passes.
    """
    root = _corpus_fixture(tmp_path)
    target = root / CORPUS / "_inputs.py"
    data = bytearray(target.read_bytes())
    data[0:1] = b"X" if data[0:1] != b"X" else b"Y"
    target.write_bytes(bytes(data))
    findings = corpus_record.record_findings(root)
    assert any(f.startswith("_inputs.py:") and "sha256" in f for f in findings), "\n".join(findings)


def test_an_untracked_python_file_is_not_counted(tmp_path):
    """Property: a `.py` file in the corpus directory that git does not track changes no figure.

    Class: untracked or ignored files in the corpus directory, such as a stray script or a
    compiled module an import left behind. Why: the population must be the same on every
    clone. Killed by: listing the directory instead of calling `tracked_files(root)`. Second
    correct implementation: `git ls-tree -r HEAD`-style listing over a committed fixture would
    also ignore it.
    """
    root = _corpus_fixture(tmp_path)
    (root / CORPUS / "stray_untracked.py").write_text("x = 1\n", encoding="utf-8")
    findings = corpus_record.record_findings(root)
    assert not findings, "\n".join(findings)


def test_a_missing_hand_written_field_is_named(tmp_path):
    """Property: a section without its `revision` field is reported naming `revision`.

    Class: any hand-written section field deleted or emptied. Why: the pin is what the upstream
    verification and every citation rest on. Killed by: dropping the presence check. Second
    correct implementation: a schema validator that reports missing keys by name still passes.
    """
    root = _corpus_fixture(tmp_path)
    path = root / corpus_record.RECORD_NAME
    text = path.read_text(encoding="utf-8")
    original_lines = text.splitlines()
    lines = original_lines.copy()
    for index, line in enumerate(lines):
        if line.startswith("revision = "):
            del lines[index]
            break
    assert len(lines) == len(original_lines) - 1
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")
    findings = corpus_record.record_findings(root)
    assert any("revision" in f for f in findings), "\n".join(findings)


def test_a_dependent_check_reports_not_measured(tmp_path):
    """Property: a check below a failed record skips with the prefix `NOT MEASURED: corpus record check failed`.

    Class: any failing record seen by any dependent check. Why: one broken record must show as
    one failure with one cause, not as one failure per dependent check. Killed by: making
    `require_record` return without skipping. Second correct implementation: raising pytest's
    skip from a fixture instead of the function body still passes.
    """
    root = _corpus_fixture(tmp_path)
    corpus_record.require_record(root)  # intact copy: returns, does not skip
    target = root / CORPUS / "_inputs.py"
    target.write_bytes(target.read_bytes() + b"\n")
    with pytest.raises(pytest.skip.Exception) as raised:
        corpus_record.require_record(root)
    assert str(raised.value).startswith(corpus_record.NOT_MEASURED)


@pytest.mark.parametrize("ground", ["", "   "], ids=["empty", "whitespace"])
def test_a_blank_site_runs_ground_is_named_by_its_site(tmp_path, ground):
    """Property: a stop-marker site row whose `runs_ground` is empty or only whitespace is named by its file and line.

    Class: any site row whose `runs_ground` is blank — empty or only whitespace, so that
    `str.strip()` leaves nothing — the rule a file row's `runs_ground` already follows. A string of
    invisible characters that are not whitespace, such as a zero-width space, is not blank under
    that rule and is accepted. Why: the ground is the only statement of why the script does not run
    past that line, and a file row's ground is already refused when blank, so a blank site ground
    would pass where the same blank in a file row fails. Killed by: testing only that the site's
    `runs_ground` is a string, without checking that it holds text, which both items catch; and
    testing truthiness alone, which refuses the empty ground and accepts the whitespace one, so
    the whitespace item catches it and the empty item alone would not. Second correct
    implementation: `bool(re.search(r"\\S", ground))` in place of `ground.strip()`.
    """
    root = _corpus_fixture(tmp_path)
    path = root / corpus_record.RECORD_NAME
    text = path.read_text(encoding="utf-8")
    site = 'path = "_b4_selecting_marginals.py"\nline = 67\nruns = "DOES-NOT-RUN-PAST"\nruns_ground = "'
    start = text.index(site) + len(site)
    end = text.index('"\n', start)
    assert text.count(site) == 1
    path.write_text(text[:start] + ground + text[end:], encoding="utf-8")
    findings = corpus_record.record_findings(root)
    words = {word.strip(":") for finding in findings for word in finding.split()}
    assert len(findings) == 1 and "_b4_selecting_marginals.py:67" in words, "\n".join(findings)


def test_a_tracked_file_missing_from_the_tree_is_reported_not_raised(tmp_path):
    """A tracked corpus file that cannot be read from the working tree.

    Property: the record check REPORTS, rather than raises, when a path git tracks is missing
    from the working tree; a dependent check therefore skips as not measured instead of erroring.
    Class: every tracked corpus path whose working-tree read fails — deleted but not
    unstaged, replaced by a directory, or excluded by a sparse checkout (git ls-files lists the
    index, so all three stay in the population while their bytes are unreadable).
    Why: the record check is the head of the chain; if it raises, every dependent check
    that calls require_record() errors with the same traceback, which is the "one broken record
    reported as hundreds of failures" outcome the chain exists to prevent.
    Killed by: letting the working-tree read's OSError escape record_findings().
    Second correct implementation: reading each tracked file's bytes from the index
    (`git show :path`) reports no finding at all for this input and still passes, because the
    assertions require only "no exception escapes" and "any finding names the file".
    """
    root = _corpus_fixture(tmp_path)
    (root / CORPUS / "_inputs.py").unlink()  # still in the index, so still in git ls-files
    findings = corpus_record.record_findings(root)
    assert all(isinstance(f, str) for f in findings)
    if findings:
        assert any("_inputs.py" in f for f in findings), "\n".join(findings)
    try:
        corpus_record.require_record(root)
    except pytest.skip.Exception as skipped:
        assert str(skipped).startswith(corpus_record.NOT_MEASURED)
