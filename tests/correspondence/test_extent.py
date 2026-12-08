"""Tests of the extent rule: every retained legacy line lies in exactly one unit, and a key resolves only to a unit's exact ranges."""

import hashlib
import subprocess
from pathlib import Path

import pytest

from tests.correspondence import corpus_record, extent

pytestmark = pytest.mark.state_check

D_FILE = "_d_build_water_level_generator.py"


def test_every_retained_line_is_in_exactly_one_unit():
    """Property: the seven-part rule puts each of the 11,924 retained lines, over every section, in exactly one of the 265 units.

    Class: every line of every retained file of every section, on the real tree (the first section's
    8,020 lines and 190 units, the late section's 75 units and the rest). Why: a unit key is a citation
    only if lines and units partition each file. Killed by: removing part 3 (59 lines, among
    them the empty cell's marker, then fall in no unit). Second correct
    implementation: one assigning part 3's lines in a separate pass after building all keys
    still yields the same partition.
    """
    findings, totals = extent.check()
    assert not findings, "\n".join(findings)
    assert (totals["lines"], totals["units"], totals["none"], totals["multi"]) == (11924, 265, 0, 0)


def test_a_key_resolves_only_to_a_units_exact_ranges():
    """Property: a canonical key resolves to its unit's lines, and a key one line short resolves to nothing.

    This is the extent side of a key naming no unit; the ledger side is `test_ledger.py`'s
    `test_a_row_naming_no_unit_is_named`.

    Class: any key naming a retained file with ranges no unit has. Why: a ledger row or a test
    citing wrong ranges must not resolve. Killed by: resolving keys by file only. Second
    correct implementation: a dictionary from key to lines built once per file.
    """
    lines = extent.resolve(f"{D_FILE}:154-216")
    assert lines == list(range(154, 217))
    assert extent.resolve(f"{D_FILE}:154-215") is None


CORPUS = "_old_code_to_refactor"
FILE = "_z_synthetic.py"
TEXT = "# a comment above the first cell marker\n#%%\nx = 1\n"


def _synthetic_record(digest: str, lines: int, set_digest: str) -> str:
    section = "\n".join(
        f'{field} = "{value}"'
        for field, value in [
            ("name", "synthetic"),
            ("directory", CORPUS),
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
    return (
        f'rule = "{corpus_record.RECORD_RULE}"\n\n[[section]]\n{section}\nunparseable_candidate_files = 0\n\n'
        f'[[section.file]]\npath = "{FILE}"\nrole = "candidate"\ngroup = "retained"\nupstream_sourced = true\n'
        f'sha256 = "{digest}"\nlines = {lines}\nruns = "UNESTABLISHED"\nruns_ground = "synthetic"\n'
    )


def _synthetic_corpus(tmp_path: Path) -> Path:
    (tmp_path / CORPUS).mkdir()
    (tmp_path / CORPUS / FILE).write_text(TEXT, encoding="utf-8")
    digest = hashlib.sha256(TEXT.encode("utf-8")).hexdigest()
    manifest = f"{digest}  {FILE}\n"
    set_digest = corpus_record.SET_DIGEST_PREFIX + hashlib.sha256(manifest.encode("utf-8")).hexdigest()
    (tmp_path / corpus_record.RECORD_NAME).write_text(
        _synthetic_record(digest, len(TEXT.splitlines()), set_digest), encoding="utf-8"
    )
    subprocess.run(["git", "init", "-q"], cwd=tmp_path, check=True)
    subprocess.run(["git", "add", "-A"], cwd=tmp_path, check=True)
    return tmp_path


def test_a_failed_extent_check_skips_dependents_in_its_own_name(tmp_path):
    """The extent link of the check chain reports "not measured" in its own name.

    Property: when the corpus record passes and the extent check fails, `require_extent()` skips the
    calling test with the prefix `NOT MEASURED: extent check failed` rather than letting it run.
    Class: every corpus whose record matches its tracked files while some retained line lies in
    no unit or in two units. A comment line above a retained file's first cell marker is one such
    input, because none of the six parts of the extent rule assigns it.
    Why: a check below the extent check that ran on a broken partition would report hundreds of
    unit-level failures whose one cause is the partition, which is the condition under which a
    check gets switched off. The dependent this skip guards today is the known-defect register's
    key resolution, whose test in `test_known_defects.py` calls `require_extent()` first; the
    ledger's check 1 also resolves keys against the partition but does not call the skip.
    Killed by: `require_extent` returning without skipping when `check()` has findings, or
    skipping with the corpus record's prefix instead of its own.
    Second correct implementation: one that raises pytest's skip from a fixture wrapping the chain,
    or that caches `check()`'s result per root, still passes, because the assertions read only the
    skip and its message prefix.
    """
    root = _synthetic_corpus(tmp_path)
    assert corpus_record.record_findings(root) == []  # the record link passes: the skip below is the extent's
    findings, _totals = extent.check(root)
    assert any(FILE in f for f in findings), findings  # the extent link fails, naming the file
    with pytest.raises(pytest.skip.Exception) as skipped:
        extent.require_extent(root)
    assert str(skipped.value).startswith(extent.NOT_MEASURED)


M11_KEYS = {
    f"{D_FILE}:{ranges}"
    for ranges in (
        "1-18",
        "19-27",
        "28-79",
        "80-85",
        "86-100",
        "101-104",
        "105-116",
        "117-127,131-136",
        "128-130",
        "137-144",
        "145-153",
        "154-216",
        "217-241",
        "242-251",
        "252-265",
        "266-271",
        "272-292",
        "293-350",
        "351-363",
        "364-375",
        "376-377",
        "378-381",
        "382-385",
        "386-392",
        "393-396",
        "397-426",
        "427-443",
        "444-449",
        "450-457",
        "458-580",
        "581-601",
    )
}


def test_the_d_file_keys_equal_the_independently_computed_keys():
    """Property: the 31 unit keys the extent rule gives `_d_build_water_level_generator.py` equal the 31 keys of an independent oracle.

    The oracle is `M11_KEYS`, a literal set of keys produced outside this module by a separate
    construction and copied in, so no change to `extent.py` can change it. Not established here:
    how those keys were constructed, since that construction is not in this repository.
    Class: every unit key of that file, i.e. which line belongs to which unit, not only whether
    every line belongs to exactly one.
    Why: the partition's totals stay 8,020 lines, 190 units, 0 unowned and 0 doubly owned under
    a change to which unit a blank or comment line joins (part 1 of the rule), yet such a change
    moves 93 of the 190 keys. The ledger's rows and every later test cite these keys and are computed
    from this same module, so without an independent oracle the change agrees with itself everywhere.
    Killed by: removing part 1 of the rule (blank and comment lines above a unit joining that
    unit), which moves keys of this file while every total is unchanged.
    Second correct implementation: one that builds the partition in a single pass, assigning each
    line by scanning forward to the next unit in its own cell, still produces these keys and passes.
    """
    found, _counts = extent.extents(D_FILE, extent._read(extent.REPO_ROOT, D_FILE))
    keys = {f["key"] for f in found}
    assert keys == M11_KEYS, "\n".join(sorted(keys ^ M11_KEYS))


SPLIT_FILE = "_z_split.py"
SPLIT_TEXT = "#%%\na = 1\nb = 2\nc = 3\n\n#%%\ndef f():\n    return 1\n#%%\nd = 4\n"  # units 1-5, 6-8 (defines f), 9-10
PREAMBLE_TEXT = "p = 0\nq = 1\n#%%\na = 1\n"  # the preamble is lines 1-2, the one cell 3-4


def _split_corpus(tmp_path: Path, splits: str, text: str = SPLIT_TEXT) -> Path:
    """A synthetic corpus of one retained file holding `text`, whose `unit_splits.toml` is `splits`."""
    (tmp_path / CORPUS).mkdir(parents=True)
    (tmp_path / CORPUS / SPLIT_FILE).write_text(text, encoding="utf-8")
    digest = hashlib.sha256(text.encode("utf-8")).hexdigest()
    manifest = f"{digest}  {SPLIT_FILE}\n"
    set_digest = corpus_record.SET_DIGEST_PREFIX + hashlib.sha256(manifest.encode("utf-8")).hexdigest()
    record = _synthetic_record(digest, len(text.splitlines()), set_digest).replace(FILE, SPLIT_FILE)
    (tmp_path / corpus_record.RECORD_NAME).write_text(record, encoding="utf-8")
    (tmp_path / "tests/correspondence").mkdir(parents=True)
    (tmp_path / "tests/correspondence/unit_splits.toml").write_text(splits, encoding="utf-8")
    subprocess.run(["git", "init", "-q"], cwd=tmp_path, check=True)
    subprocess.run(["git", "add", "-A"], cwd=tmp_path, check=True)
    return tmp_path


def _split(unit: str, *parts: str) -> str:
    """One `[[split]]` table naming `unit` and the given parts, each prefixed with the synthetic file."""
    listed = ", ".join(f'"{SPLIT_FILE}:{p}"' if ":" not in p else f'"{p}"' for p in parts)
    return f'[[split]]\nunit = "{SPLIT_FILE}:{unit}"\nparts = [{listed}]\n'


def test_a_declared_split_cuts_a_cell_into_its_parts_in_listed_order(tmp_path):
    """Property: an admitted split replaces its cell by one unit per part, in listed order, and every reader resolves them.

    Class: a cell holding no definition, split into two parts that partition its lines, one of them two ranges.
    Why: the ledger and the extractions cite the parts as units, so `extents`, `resolve` and `check` must agree on them.
    Killed by: an `extents` that ignores the declaration (the cell stays one unit and the parts resolve to nothing), or
    one that reads the checkout's declaration instead of the root's.
    Second correct implementation: applying the split in `resolve` and `check` separately from `extents` gives the same keys.
    """
    root = _split_corpus(tmp_path, _split("1-5", "1-1,3-5", "2-2"))
    found, counts = extent.extents(SPLIT_FILE, extent._read(root, SPLIT_FILE), root=root)
    # the rule lists a cell's definitions before its code cells; a split cell's parts take its place in listed order
    assert [f["key"] for f in found] == [
        f"{SPLIT_FILE}:6-8",
        f"{SPLIT_FILE}:1-1,3-5",
        f"{SPLIT_FILE}:2-2",
        f"{SPLIT_FILE}:9-10",
    ]
    assert (counts["units"], counts["split"], counts["refused"]) == (4, 1, [])
    assert extent.resolve(f"{SPLIT_FILE}:1-1,3-5", root) == [1, 3, 4, 5]
    assert extent.resolve(f"{SPLIT_FILE}:1-5", root) is None
    findings, totals = extent.check(root)
    assert findings == [] and totals["units"] == 4
    unsplit = _split_corpus(tmp_path / "plain", "")
    assert extent.resolve(f"{SPLIT_FILE}:1-5", unsplit) == [1, 2, 3, 4, 5]


REFUSALS = {
    "its unit is no unit": (SPLIT_TEXT, _split("1-4", "1-2", "3-4")),
    "its unit carries a definition name": (SPLIT_TEXT, _split("6-8", "6-7", "8-8")),
    "its unit is the preamble": (PREAMBLE_TEXT, _split("1-2", "1-1", "2-2")),
    "a part is not a canonical key": (SPLIT_TEXT, _split("1-5", "1-3", "5-4")),
    "a part names another file": (SPLIT_TEXT, _split("1-5", "1-3", "_other.py:4-5")),
    "the parts are not in ascending order": (SPLIT_TEXT, _split("1-5", "4-5", "1-3")),
    "two parts share a line": (SPLIT_TEXT, _split("1-5", "1-3", "3-5")),
    "a line of the unit is in no part": (SPLIT_TEXT, _split("1-5", "1-3", "4-4")),
    "a part holds a line outside the unit": (SPLIT_TEXT, _split("1-5", "1-3", "4-6")),
    "a second split names the same unit": (SPLIT_TEXT, _split("1-5", "1-3", "4-5") + _split("1-5", "1-2", "3-5")),
}


@pytest.mark.parametrize("cause", list(REFUSALS))
def test_a_refused_split_leaves_its_unit_uncut_and_the_check_names_file_unit_and_cause(tmp_path, cause):
    """Property: each of the nine causes refuses a split, leaves the six-part unit uncut, and `check` names file, unit and cause.

    Class: one synthetic root per cause, each holding a split that violates that cause only (the unit named twice for
    the ninth). Why: a refused split that cut anyway would give a ledger a unit it was never asked to dispose of, and a
    refusal `check` did not name would leave a stale declaration silent. Killed by: dropping the cause's test (the split
    is admitted and the unit is cut), or reporting the refusal without the unit's key.
    Second correct implementation: raising on the first refusal instead of collecting would fail the uncut assertion.
    """
    text, splits = REFUSALS[cause]
    root = _split_corpus(tmp_path, splits, text)
    found, counts = extent.extents(SPLIT_FILE, extent._read(root, SPLIT_FILE), root=root)
    unit = next(line for line in splits.splitlines() if line.startswith("unit = ")).split('"')[1]
    keys = [f["key"] for f in found]
    assert unit in keys or "no unit" in cause  # a refused split leaves the six-part unit as the rule gave it
    assert not any(key for key in keys if "," in key)
    assert counts["refused"] and all(
        SPLIT_FILE in line and unit in line and cause in line for line in counts["refused"]
    )
    findings, _totals = extent.check(root)
    assert any(SPLIT_FILE in f and unit in f and cause in f for f in findings), findings


def test_a_declaration_of_a_file_no_retained_file_holds_fails_the_check(tmp_path):
    """Property: a declared split whose file is no retained file is a finding of `check`, naming the unit and the cause.

    Class: a split naming `_missing.py`. Why: the stale declaration of a deleted or renamed file must fail the
    partition check (cause 1) instead of passing silently, because no `extents` call sees the file.
    Killed by: a `check` that reads only the refusals `extents` reports. Second correct implementation: a `check`
    that compares every declared unit with the set of produced keys finds the same.
    """
    root = _split_corpus(
        tmp_path, '[[split]]\nunit = "_missing.py:1-5"\nparts = ["_missing.py:1-2", "_missing.py:3-5"]\n'
    )
    findings, _totals = extent.check(root)
    assert any("_missing.py:1-5" in f and "its unit is no unit" in f for f in findings), findings
