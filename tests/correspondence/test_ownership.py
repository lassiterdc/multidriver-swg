"""Tests of checks 4 to 7: one violating case per refusal, the guard helper's use of them, and the summary line.

Fixtures copy the record, the tracked corpus, the ledger, the system-scope file and the real tree's
family-test files into a git repository inside `tmp_path` (staged, never committed), so the copied
ledger's real scoped-in rows keep their tests, then make one discarded ledger row scope-in by
citing a real covers statement, and write synthetic family tests under that tree's `tests/`, which
the static inventory reads and no outer run collects. Each test asserts on its own check's
findings only, because one input can earn findings from two checks: a test owned by a system
outside the file is, for instance, also a test whose owner differs from its row's cited system.
"""

import re
import shutil
import subprocess
import tomllib
from pathlib import Path

import pytest

from tests.correspondence import corpus_record, extent, ledger, ownership, system_scope
from tests.correspondence import test_guard_cases as guard_cases

pytestmark = pytest.mark.state_check

D_TOML = "_d_build_water_level_generator.toml"
UNIT = "_d_build_water_level_generator.py:1-18"
DISCARDED = "_d_build_water_level_generator.py:19-27"
LANDING = "checks 4 to 7: scoped-in rows 0, family tests 0 — nothing to check; findings 0"
# A family decorator at the start of a line; a decorator quoted inside a string, as the synthetic test
# files below are written, does not begin its line and is not counted.
FAMILY_DECORATOR = re.compile(r"^\s*@pytest\.mark\.(equivalence|refactor_reminder)\(", re.MULTILINE)


def _listed_family_files(root: Path) -> list[str]:
    """The test files under `tests/` that carry a family decorator, from the git listing rather than the inventory.

    Deliberately NOT the plain `git ls-files`, which omits a file written and not yet staged, such as a
    reminder written before its ruling is committed.
    """
    listed = subprocess.run(
        ["git", "ls-files", "-z", "--cached", "--others", "--exclude-standard", "--", "tests"],
        cwd=root,
        capture_output=True,
        check=True,
    ).stdout.decode("utf-8")
    return [
        p
        for p in listed.split("\0")
        if re.search(r"(^|/)(test_[^/]*|[^/]*_test)\.py$", p)
        and (root / p).is_file()
        and FAMILY_DECORATOR.search((root / p).read_text(encoding="utf-8"))
    ]


def _fixture(tmp_path: Path, family_tests: bool = True) -> Path:
    """Copy every input the four checks read into a staged git repository at `tmp_path`; return it.

    The real tree's family-test files are copied too, unless `family_tests` is false, so that every
    real scoped-in row of the copied ledger keeps the tests that make checks 4 to 7 clean on it.
    """
    root = corpus_record.REPO_ROOT
    listed = subprocess.run(
        ["git", "ls-files", "-z", "--", "_old_code_to_refactor"], cwd=root, capture_output=True, check=True
    ).stdout.decode("utf-8")
    paths = [p for p in listed.split("\0") if p]
    paths += [corpus_record.RECORD_NAME, str(system_scope.SCOPE_PATH)]
    paths += [str(p.relative_to(root)) for p in (root / ledger.LEDGER_DIR).glob("*.toml")]
    if family_tests:
        paths += _listed_family_files(root)
    for rel in paths:
        (tmp_path / rel).parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(root / rel, tmp_path / rel)
    subprocess.run(["git", "init", "-q"], cwd=tmp_path, check=True)
    subprocess.run(["git", "add", "-A"], cwd=tmp_path, check=True)
    return tmp_path


def _covers(root: Path, slug: str) -> str:
    """The identifier of the first covers statement of system `slug` in the fixture's system-scope file."""
    return next(
        e["id"]
        for s in system_scope.load(root)[0]
        if s["slug"] == slug
        for e in s["statement"]
        if e["mark"] == "covers"
    )


def _scope_in(root: Path, slug: str) -> None:
    """Make the fixture's first row, `UNIT`, scope-in, citing a covers statement of system `slug`."""
    path = root / ledger.LEDGER_DIR / D_TOML
    text = path.read_text(encoding="utf-8")
    old = f'key = "{UNIT}"\ndisposition = "discard"'
    assert text.count(old) == 1
    path.write_text(
        text.replace(old, f'key = "{UNIT}"\ndisposition = "scope-in"\nscope = "{_covers(root, slug)}"'),
        encoding="utf-8",
    )


def _tests(root: Path, *decorated: tuple[str, str, str]) -> None:
    """Write one synthetic test file whose functions carry the given (family, unit, system) markers."""
    body = ["import pytest", ""]
    for n, (family, unit, system) in enumerate(decorated):
        body += [
            "",
            f'@pytest.mark.{family}(unit="{unit}", system="{system}", part="p{n}")',
            f"def test_{n}():",
            "    pass",
        ]
    path = root / "tests" / "synthetic" / "test_probe.py"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("\n".join(body) + "\n", encoding="utf-8")


def _names(finding: str, *tokens: str) -> bool:
    """Whether the finding names every token as a whole word, never as a substring.

    Unit keys and system slugs can contain one another (`:1-18` inside `:1-180`), so a substring
    test would pass on a finding that names a different unit or system.
    """
    words = {word.strip("'\":,;") for word in finding.split()}
    return set(tokens) <= words


def test_a_scoped_in_unit_with_no_test_is_named(tmp_path):
    """Property: check 4 names a scoped-in unit that no equivalence or refactor-reminder test carries.

    Class: any scope-in row whose unit key no family test bears. Why: a unit ruled in for porting
    with no test has nothing to show it was ported, and a reminder deleted with no replacing test
    leaves exactly this state behind. Killed by: skipping units with no test. Second correct
    implementation: a set difference of scoped-in keys minus the keys the tests bear.
    """
    root = _fixture(tmp_path)
    _scope_in(root, "dependence-modelling")
    findings = ownership.check_4(root)
    assert any(_names(f, UNIT) and "no" in f.split() for f in findings), findings


def test_a_unit_whose_tests_name_two_systems_is_named(tmp_path):
    """Property: check 4 names a scoped-in unit whose tests name two owning systems, and not one whose tests name one.

    Class: any scoped-in unit with two or more tests, by the number of DISTINCT systems they name,
    never by the number of tests. Why: a unit has one owner, and two tests owned by two systems mean
    nobody can say which system's change may break it. The satisfying arm, two tests of the same
    system, is what separates counting systems from counting tests, which agree on the violating
    input. Killed by: counting tests instead of distinct systems. Second correct implementation: a
    Counter of systems per unit, flagged when it has more than one key.
    """
    root = _fixture(tmp_path)
    _scope_in(root, "dependence-modelling")
    _tests(root, ("equivalence", UNIT, "dependence-modelling"), ("refactor_reminder", UNIT, "generator-validation"))
    findings = ownership.check_4(root)
    assert any(_names(f, UNIT, "dependence-modelling", "generator-validation") for f in findings), findings
    _tests(root, ("equivalence", UNIT, "dependence-modelling"), ("equivalence", UNIT, "dependence-modelling"))
    assert ownership.check_4(root) == []


def test_a_test_keyed_to_a_discarded_unit_is_named(tmp_path):
    """Property: check 5 names a test whose unit key is a discarded or a scoped-out unit's, naming the test and the unit.

    Class: any family test bearing the key of a row that is not scope-in — discard or scope-out,
    one input each. A scoped-out unit's new code is another system's to write, so a test of it here
    tests code this system will never hold. Why: a test of a unit ruled out of the port tests code
    nobody will write, and it would keep passing or failing for a reason no ruling owns. The two
    inputs share one function because accepting a row of any disposition necessarily lets both
    through. Killed by: accepting a row of any disposition; and refusing only a key whose row is a
    discard, which lets the scoped-out input through. Second correct implementation: a set of the
    keys of every row that is not scope-in, looked up once per test.
    """
    root = _fixture(tmp_path / "discard")
    _tests(root, ("equivalence", DISCARDED, "dependence-modelling"))
    findings = ownership.check_5(root)
    assert any(_names(f, "tests/synthetic/test_probe.py::test_0", DISCARDED) for f in findings), findings

    root = _fixture(tmp_path / "scope_out")
    path = root / ledger.LEDGER_DIR / D_TOML
    text = path.read_text(encoding="utf-8")
    old = f'key = "{DISCARDED}"\ndisposition = "discard"'
    assert text.count(old) == 1
    path.write_text(
        text.replace(old, f'key = "{DISCARDED}"\ndisposition = "scope-out"\ndestination = "elsewhere"'),
        encoding="utf-8",
    )
    _tests(root, ("equivalence", DISCARDED, "dependence-modelling"))
    findings = ownership.check_5(root)
    words = {w.strip("'\":,;") for f in findings for w in f.split()}
    assert {"tests/synthetic/test_probe.py::test_0", DISCARDED} <= words, findings


def test_a_test_keyed_to_a_unit_with_two_scoped_in_rows_is_named(tmp_path):
    """Property: check 5 names a test whose key resolves to two scoped-in rows, not only to none.

    Class: any family test whose unit key two or more scope-in rows carry. Why: the row the test
    answers to is then undecided, and each row may cite a different system's statement, so the
    owner check has two answers. Killed by: refusing only a key with no scoped-in row, so a key
    with two passes. Second correct implementation: grouping the scope-in rows by key and refusing
    a group whose length is not one.
    """
    root = _fixture(tmp_path)
    _scope_in(root, "dependence-modelling")
    path = root / ledger.LEDGER_DIR / D_TOML
    text = path.read_text(encoding="utf-8")
    start = text.index(f'[[row]]\nkey = "{UNIT}"')
    end = text.index("[[row]]", start + 1)
    path.write_text(text + "\n" + text[start:end], encoding="utf-8")
    assert sum(1 for r in ledger.load(root)[0] if r.get("key") == UNIT and r.get("disposition") == "scope-in") == 2
    _tests(root, ("equivalence", UNIT, "dependence-modelling"))
    findings = ownership.check_5(root)
    words = {w.strip("'\":,;") for f in findings for w in f.split()}
    assert {"tests/synthetic/test_probe.py::test_0", UNIT} <= words, findings


def test_a_test_keyed_to_a_unit_with_no_row_is_named(tmp_path):
    """Property: check 5 names a test whose unit key resolves to no ledger row at all.

    Class: any family test bearing a key that no ledger row carries, a misspelt or stale key
    among them. Why: such a test claims a unit the ledger never ruled on, so no scoped-in row
    answers for it and its owner is checked against nothing. Killed by: accepting a test whose key
    has no row. Second correct implementation: counting the scoped-in rows with the key and
    requiring exactly one.
    """
    root = _fixture(tmp_path)
    _tests(root, ("equivalence", "_d_build_water_level_generator.py:1-17", "dependence-modelling"))
    findings = ownership.check_5(root)
    assert any(
        _names(f, "tests/synthetic/test_probe.py::test_0", "_d_build_water_level_generator.py:1-17") for f in findings
    )


def test_an_owner_outside_the_system_scope_file_is_named(tmp_path):
    """Property: check 6 names a test whose owning system is not a system of the system-scope file.

    Class: any family test's `system=` value outside the file's slugs, as the static inventory reads
    it. Why: an owner that is not one of the project's systems is owned by nobody, and selecting
    tests by system would never select it. Killed by: dropping the slug test. Second correct
    implementation: a set difference of the tests' systems minus the file's slugs, reported per
    test.
    """
    root = _fixture(tmp_path)
    _scope_in(root, "dependence-modelling")
    _tests(root, ("equivalence", UNIT, "not-a-system"))
    findings = ownership.check_6(root)
    assert any(_names(f, "tests/synthetic/test_probe.py::test_0", "not-a-system") for f in findings), findings


def test_a_row_whose_cited_system_differs_from_its_tests_owner_is_named(tmp_path):
    """Property: check 7 names both systems when a row cites one system's statement and its tests name another.

    Class: any scoped-in unit whose tests name one owner that is not the system of the statement
    its row cites. Why: the row and the tests each say who owns the unit, and when they disagree
    neither is known to be the right one, so the message says that choosing is a human ruling
    rather than picking one. Killed by: dropping the comparison. Second correct implementation:
    resolving every cited statement once into a key-to-system map and comparing it with a
    key-to-owner map.
    """
    root = _fixture(tmp_path)
    _scope_in(root, "dependence-modelling")
    _tests(root, ("equivalence", UNIT, "generator-validation"))
    findings = ownership.check_7(root)
    assert any(
        _names(f, UNIT, "dependence-modelling", "generator-validation") and "human ruling" in f for f in findings
    ), findings


def test_a_consistent_scoped_in_unit_draws_no_finding_from_the_ownership_checks(tmp_path):
    """Property: a scoped-in unit whose one owner is the system of the statement its row cites draws no finding.

    Class: any scoped-in row citing a covers statement of system S, with a family test keyed to
    that row and naming S. Why: this is the state the first ported unit puts the real tree in; a
    check that over-fires there turns the State check red for a reason no row or test owns, and at
    zero no test can see it. Killed by: check 7 with its slug comparison dropped, so it names every
    one-owner unit; check 5 refusing a key that resolves to exactly one scoped-in row; check 6
    testing the unit key, not the owning system, against the file's slugs. Second correct
    implementation: checks that build a key-to-owner map and a key-to-cited-system map once and
    compare them, which also return nothing here.
    """
    root = _fixture(tmp_path)
    _scope_in(root, "dependence-modelling")
    # One test, not two: two tests of one system would also red under the two-systems test's
    # count-the-tests mutation, and that test must be the only one it reds.
    _tests(root, ("equivalence", UNIT, "dependence-modelling"))
    found = {c.__name__: c(root) for c in (ownership.check_4, ownership.check_5, ownership.check_6, ownership.check_7)}
    assert found == {"check_4": [], "check_5": [], "check_6": [], "check_7": []}, found


def test_the_guard_helper_runs_the_ownership_checks(tmp_path):
    """Property: the guard cases' helper runs checks 4 to 7, so a check-4 failure is named in its message.

    Class: any ledger and test tree failing one of checks 4 to 7. Why: the guard cases are how one
    system's work runs the whole correspondence check, so a check the helper does not run is a check
    no guard case can fail on. Killed by: iterating the ledger's own tuple, which stops at check 3.
    Second correct implementation: a helper that calls each of the seven checks by name and still
    names each failing one on its message's first line.
    """
    root = _fixture(tmp_path)
    _scope_in(root, "dependence-modelling")
    _tests(root, ("equivalence", UNIT, "dependence-modelling"), ("equivalence", UNIT, "generator-validation"))
    with pytest.raises(AssertionError) as caught:
        guard_cases.run_guard_case(root)
    first_line = str(caught.value).splitlines()[0]
    assert "check_4" in {word.strip(":;") for word in first_line.split()}, first_line


def test_at_zero_the_summary_line_states_its_denominators(tmp_path):
    """Property: on a tree with no scoped-in row and no family test, the four checks find nothing, and the line says how much they looked at.

    Class: a synthetic tree copied from the real one with every per-script ledger file emptied of rows
    and no family-test file, so its line does not move when the crawl rules units in. Why: a check over
    nothing passes, so a bare `findings 0` would read as a pass over the ledger; the line states both
    denominators and says there is nothing to check. Killed by: printing `findings 0` alone. Second
    correct implementation: a line built from the inventory's and the ledger's own summaries, with the
    same words.
    """
    root = _fixture(tmp_path, family_tests=False)
    for path in (root / ledger.LEDGER_DIR).glob("*.toml"):
        data = tomllib.loads(path.read_text(encoding="utf-8"))
        if "legacy_file" in data and "row" in data:
            path.write_text(f'legacy_file = "{data["legacy_file"]}"\n', encoding="utf-8")
    line, findings = ownership.summary(root)
    assert not findings, "\n".join(findings)
    assert line == LANDING


def test_on_the_real_tree_the_summary_line_states_denominators_counted_independently():
    """Property: on the real tree the four checks find nothing, and the line's denominators equal counts taken independently of it.

    Class: the real tree at any point of the crawl — any number of scoped-in rows and of family tests,
    tracked or written and not yet staged. Why: the State check job grades the real tree by these
    checks, so they must find nothing there, and the line's counts are what a reader uses to see how
    much was checked; an expectation recomputed through the inventory or the ledger reader would move
    with any defect in either. Killed by: a file walk that skips `tests/reminders/`, which drops every
    reminder from the family-test count on a tree that holds one. Second correct implementation:
    counting the scoped-in rows through the enumerated keys rather than straight from the ledger files,
    which agree while every row names an enumerated unit.
    """
    root = corpus_record.REPO_ROOT
    rows = sum(
        1
        for path in (root / ledger.LEDGER_DIR).glob("*.toml")
        for row in tomllib.loads(path.read_text(encoding="utf-8")).get("row", [])
        if row.get("disposition") == "scope-in"
    )
    tests = sum(
        len(FAMILY_DECORATOR.findall((root / p).read_text(encoding="utf-8"))) for p in _listed_family_files(root)
    )
    nothing = " — nothing to check" if rows == 0 and tests == 0 else ""
    line, findings = ownership.summary()
    assert not findings, "\n".join(findings)
    assert line == f"checks 4 to 7: scoped-in rows {rows}, family tests {tests}{nothing}; findings 0"


B6_FILE = "_b6_simulate_from_vincop.py"
# Rows 6 and 7 of the project architecture's section 5 name these ranges of `_b6`: row 6 gives dependence-modelling
# the draw and the inverse transform (522-548) and the cross-copula comparison cell (597-626), row 7 gives
# event-occurrence-modelling 489-521 and 556-596. DQ-3's option (2) keeps the threshold values and labels (490-492,
# 549-555) with combined-event-identification (DR-20, G34 Q2).
ROW_6_RANGES = ((522, 548), (597, 626))
SIMULATION_OWNERS = {
    "dependence-modelling": [*range(522, 549), *range(597, 627)],
    "combined-event-identification": [*range(490, 493), *range(549, 556)],
    "event-occurrence-modelling": [489, *range(493, 522), *range(556, 597)],
}


def test_each_line_of_the_simulation_cells_is_owned_by_the_system_row_6_names():
    """Property: every line of `_b6:489-626` lies in exactly one scope-in row, owned by the system DQ-3's option (2) gives it, and row 6's own ranges lie in dependence-modelling's rows.

    Class: each of the 138 lines, on the real tree, by the system whose scope statement the row owning the line cites.
    Why: the simulation cell is cut into three systems' keys and a line left in no row, or in two, or in the system
    row 6 does not name, would give two systems one statement or none. The statement-level reading, line by line,
    catches a key whose ranges are right and whose scope is not, which the unit-level checks 4 and 7 cannot see
    while the key's tests name the same wrong owner. Killed by: leaving the 597-626 row's scope at generator-validation
    (those lines then name the wrong system), or merging two of the three keys. Second correct implementation: resolving
    each line through the extent rule's units and the ledger's rows by key gives the same owners.
    """
    root = ownership.REPO_ROOT
    owner_of: dict[int, list[str]] = {}
    for row in ownership._scoped_in(root):
        key = row["key"]
        if key.split(":", 1)[0] != B6_FILE:
            continue
        slug = system_scope.statement(row["scope"], root)["slug"]
        for line in extent.resolve(key, root) or []:
            owner_of.setdefault(line, []).append(slug)
    expected = {line: [slug] for slug, lines in SIMULATION_OWNERS.items() for line in lines}
    held = {line: owner_of.get(line) for line in range(489, 627)}
    assert held == expected, {
        line: (held[line], expected.get(line)) for line in held if held[line] != expected.get(line)
    }
    for first, last in ROW_6_RANGES:
        assert all(owner_of[line] == ["dependence-modelling"] for line in range(first, last + 1)), (first, last)
