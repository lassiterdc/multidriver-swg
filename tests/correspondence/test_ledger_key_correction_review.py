"""Reviewer test of chunk L2 (DR-20, G33): the `_b6` simulation cell is keyed to rows 6 and 7 of the project architecture.

Written independently of the chunk's own tests: every expectation is a literal from DR-20 (dependence-modelling
`522-548`; event-occurrence-modelling `489-489,493-521,556-596`; combined-event-identification `490-492,549-555`
unchanged), and every consumer of the keys is read from its file.
"""

import subprocess
import tomllib

import pytest

from tests.correspondence import extent, ledger
from tests.equivalence import _support

pytestmark = pytest.mark.state_check

ROOT = extent.REPO_ROOT
FILE = "_b6_simulate_from_vincop.py"
DM = f"{FILE}:522-548"
EOM = f"{FILE}:489-489,493-521,556-596"
CEI = f"{FILE}:490-492,549-555"
CELL = f"{FILE}:489-596"
# built from pieces so that the chunk's acceptance grep for the old keys does not match this file
OLD_KEYS = (f"{FILE}:489-489,515-548," + "556-562", f"{FILE}:493-514," + "563-596")
OWNERS = {
    DM: (set(range(522, 549)), "dependence-modelling/6eb7a1d6"),
    EOM: ({489, *range(493, 522), *range(556, 597)}, "event-occurrence-modelling/0d0e65a8"),
    CEI: ({*range(490, 493), *range(549, 556)}, "combined-event-identification/f3c7fb9a"),
}
SITES = {564, 565, 567, 568, 571}


def _toml(rel: str) -> dict:
    return tomllib.loads((ROOT / rel).read_text(encoding="utf-8"))


def test_the_three_keys_partition_the_cell_and_resolve_to_the_rows_6_and_7_lines():
    """Property: the three keys are the declared split's parts, are disjoint, cover 489-596, and resolve to DR-20's lines.

    Class: the real tree. Why: a part that is right in its range but wrong in the declaration leaves the ledger citing a
    unit the extent rule never produces. Killed by: restoring either old key in `unit_splits.toml`, or moving line 489
    or 556-562 back to dependence-modelling. Second correct implementation: reading the lines through `extents`.
    """
    splits = [s for s in _toml("tests/correspondence/unit_splits.toml")["split"] if s["unit"].startswith(FILE)]
    assert [(s["unit"], sorted(s["parts"])) for s in splits] == [(CELL, sorted([DM, EOM, CEI]))]
    seen: set[int] = set()
    for key, (lines, _scope) in OWNERS.items():
        resolved = extent.resolve(key, ROOT)
        assert resolved is not None and set(resolved) == lines, key
        assert not seen & lines, key
        seen |= lines
    assert seen == set(range(489, 597))
    assert extent.check(ROOT)[0] == []
    for old in (*OLD_KEYS, CELL):
        assert extent.resolve(old, ROOT) is None, old


def test_each_new_key_has_one_scope_in_ledger_row_under_the_system_row_6_or_7_names():
    """Property: each of the three keys has exactly one scope-in row with its owner's scope; 597-626 stays dependence-modelling's.

    Why: the ownership check reads scope through the row, so a row with the right key and the neighbour's scope owns
    the lines for the wrong system. Killed by: a row whose scope was not changed with its key.
    """
    rows = _toml("tests/correspondence/ledger/_b6_simulate_from_vincop.toml")["row"]
    for key, (_lines, scope) in OWNERS.items():
        matching = [r for r in rows if r["key"] == key]
        assert len(matching) == 1, key
        assert (matching[0]["disposition"], matching[0]["scope"], matching[0]["commented_out_runs"]) == (
            "scope-in",
            scope,
            [],
        )
    tail = [r for r in rows if r["key"] == f"{FILE}:597-626"]
    assert [(r["disposition"], r["scope"]) for r in tail] == [("scope-in", "dependence-modelling/6eb7a1d6")]
    assert ledger.check_1(ROOT) == []


def test_the_five_licensed_departures_and_known_defects_sit_on_the_eom_key_at_their_sites():
    """Property: the register entries for sites 564-571 are under the eom key, inside its lines, and none stays under another key.

    Why: DR-15 moved them with the span; a re-key that missed one leaves a departure citing a unit with no such line.
    Killed by: one of the ten entries keeping an old key, or a departure's `grounds.register.key` differing from its unit.
    """
    departures = [
        d for d in _toml("src/multidriver_swg/divergence_ledger.toml")["departure"] if d["unit"].startswith(FILE)
    ]
    assert sorted(d["site"] for d in departures if d["unit"] == EOM) == sorted(SITES)
    for d in departures:
        assert d["unit"] == EOM or d["site"] not in SITES, d
        if d["unit"] == EOM:
            assert d["grounds"]["register"] == {"key": EOM, "line": d["site"]}
    entries = _toml("tests/correspondence/known_defects.toml")["entry"]
    assert sorted(e["line"] for e in entries if e["key"] == EOM) == sorted(SITES)
    assert all(e["ruling"] == "LICENSED" for e in entries if e["key"] == EOM)
    assert set(extent.resolve(EOM, ROOT) or []) >= SITES
    assert not [e for e in entries if e["key"] in (DM, CEI, CELL, *OLD_KEYS)]


def test_no_tracked_file_under_tests_or_src_names_an_old_key_or_the_old_reference_value_file():
    """Property: no tracked file under tests or src holds either old key or the old reference-value stem.

    Why: the chunk's text-grep clause, over tracked files, excluding this file's own literals. Killed by: a docstring or a
    comment that still names an old key.
    """
    found = []
    for needle in (*OLD_KEYS, "489-489_515-548_" + "556-562"):
        out = subprocess.run(
            ["git", "grep", "-lIF", "-e", needle, "--", "tests", "src"], cwd=ROOT, capture_output=True, text=True
        )
        found += [(needle, f) for f in out.stdout.splitlines()]
    assert found == []


def test_the_extraction_record_holds_a_stored_text_for_each_new_range_and_none_for_the_old_ones():
    """Property: ranges 489-489, 493-521, 522-548 and 556-596 are recorded and stored; 493-514, 515-548, 556-562, 563-596 are not.

    Why: the three-way fidelity check reads the record, so a stale row or a missing text is a finding only if the
    record is regenerated. Killed by: a record regenerated before the keys moved.
    """
    rows = [r for r in _toml("tests/correspondence/extraction_record.toml")["extraction"] if r["file"] == FILE]
    spans = {(r["first"], r["last"]) for r in rows}
    for span in ((489, 489), (493, 521), (522, 548), (556, 596), (490, 492), (549, 555)):
        assert span in spans, span
    for span in ((493, 514), (515, 548), (556, 562), (563, 596)):
        assert span not in spans, span
    for r in rows:
        assert (ROOT / r["path"]).is_file(), r["path"]


def test_the_reach_rows_of_the_two_moved_keys_are_inside_their_keys_lines():
    """Property: each re-keyed reach entry lists only lines its key owns, and no entry names an old key.

    Why: a reach line outside the unit would be checked against the wrong text. Killed by: re-keying an entry without
    narrowing its lines (the dependence-modelling entry once held lines of 556-562, which now belong to eom).
    """
    for system, key in (("dependence_modelling", DM), ("event_occurrence_modelling", EOM)):
        entries = _toml(f"tests/correspondence/reach/{system}.toml")["entry"]
        mine = [e for e in entries if e["unit"] == key]
        assert mine, key
        for entry in mine:
            assert set(entry["lines"]) <= set(extent.resolve(key, ROOT) or []), (key, entry.get("part"))
        assert not [e for e in entries if e["unit"] in OLD_KEYS]


def test_the_eom_draw_law_seed_is_the_derived_seed_of_the_new_key_and_the_dm_value_test_is_exact():
    """Property: the draw-law test's literal seed equals `derived_seed(EOM)`; the dm value test is licensed by `compare.Exact()`.

    Why: `_support.check` refuses any other seed, but only when the test runs; the literal is read from source here.
    Killed by: keeping 1405617890 (the previous key's) or 2839212386 (the cell's).
    """
    eom = (
        ROOT / "tests/equivalence/test_equivalence_event_occurrence_modelling__b6_simulate_from_vincop.py"
    ).read_text(encoding="utf-8")
    assert f"seed={_support.derived_seed(EOM)}" in eom
    assert _support.derived_seed(EOM) == 3653746351
    for stale in (1405617890, 2839212386):
        assert str(stale) not in eom
    dm = (ROOT / "tests/equivalence/test_equivalence_dependence_modelling__b6_simulate_from_vincop.py").read_text(
        encoding="utf-8"
    )
    assert "compare.Exact()" in dm


def test_the_dm_reference_value_pair_is_named_for_the_new_key_only():
    """Property: the reference-value directory holds the pair of `522-548` and none named for an old key."""
    names = sorted(
        p.name for p in (ROOT / "tests/correspondence/reference_values/dependence_modelling").glob(f"{FILE}*")
    )
    assert f"{FILE}_522-548.npz" in names and f"{FILE}_522-548.toml" in names
    assert not [n for n in names if "515-548" in n or "489-489" in n]
