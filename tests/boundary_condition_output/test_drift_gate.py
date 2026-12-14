"""The drift gate: the live clone against the pin, the gate's verdicts on a scratch repository and the ways a clone is absent.

Class: NEW CAPABILITY. Neither the gate nor the clone lookup exists on the pre-change tree, so each test names the wrong
implementation it is red under.

The live test needs the estate: `MULTIDRIVER_SWG_PATH_BINDINGS` and `MULTIDRIVER_SWG_HHEMT_CLONE_KEY` name a binding document
and the key of the hhemt clone. Without them it skips with its reason, and under `MULTIDRIVER_SWG_REQUIRE_ESTATE=1` the same
absence is a failure, so a run that must prove the live arm cannot pass by skipping it. The verdict tests build their own
repository in `tmp_path`, so they run everywhere.
"""

from __future__ import annotations

import os
import subprocess
from pathlib import Path

import pytest

from multidriver_swg.boundary_condition_output import drift_report as drift
from multidriver_swg.boundary_condition_output.drift_report import (
    CURRENT,
    STALE_BOTH,
    STALE_CENSUS,
    STALE_TIER_1,
    CloneAbsentError,
    Pin,
    census,
    census_digest,
    load_pin,
    resolve_clone,
    snapshot_status,
    tier1_digest,
    tier1_fields,
)

REQUIRE_ESTATE = drift.REQUIRE_ESTATE_VARIABLE
BINDINGS = drift.BINDINGS_VARIABLE
CLONE_KEY = drift.CLONE_KEY_VARIABLE
KEY = "tools.hhemt.clone"

ANALYSIS = "src/hhemt/config/analysis.py"
READER = "src/hhemt/scenario.py"
BASE_ANALYSIS = (
    "class analysis_config:\n"
    "    weather_timeseries: str = ''\n"
    "    rainfall_units: str = 'mm'\n"
    "    adapter_keys: list = []\n"
)
BASE_READER = "def write():\n    # FORCING-READ: choke-point\n    return 1\n"


def _git(path: Path, *args: str) -> str:
    completed = subprocess.run(
        [
            "git",
            "-c",
            "user.name=t",
            "-c",
            "user.email=t@example.com",
            "-c",
            "commit.gpgsign=false",
            "-C",
            str(path),
            *args,
        ],
        capture_output=True,
        text=True,
        check=True,
    )
    return completed.stdout.strip()


def _commit(repo: Path, files: dict[str, str], message: str) -> str:
    for name, text in files.items():
        target = repo / name
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(text, encoding="utf-8")
    _git(repo, "add", "-A")
    _git(repo, "commit", "-q", "-m", message)
    return _git(repo, "rev-parse", "HEAD")


def _pin_at(repo: Path, commit: str) -> Pin:
    return Pin(
        commit=commit,
        tier1_sha256=tier1_digest(tier1_fields(repo, commit)),
        census_sha256=census_digest(census(repo, commit)),
        reference_analysis="a.yaml",
        reference_system="s.yaml",
    )


@pytest.fixture
def scratch(tmp_path):
    """A repository with an analysis configuration and one marker line, and the pin taken at its first commit."""
    repo = tmp_path / "hhemt"
    repo.mkdir()
    _git(repo, "init", "-q", "-b", "main")
    first = _commit(repo, {ANALYSIS: BASE_ANALYSIS, READER: BASE_READER}, "first")
    return repo, _pin_at(repo, first)


def _fail_unless_current(status):
    """The gate test's own assertion: any stale verdict fails, and the failure shows the message that names the tier."""
    if not status.current:
        pytest.fail(status.message, pytrace=False)


# ---- the gate's verdicts ----------------------------------------------------------------------------------------------


def test_a_later_commit_that_changes_neither_tier_is_current(scratch):
    repo, pin = scratch
    _commit(repo, {ANALYSIS: BASE_ANALYSIS + "    other_field: int = 0\n", "README.md": "x\n"}, "no tier moves")
    status = snapshot_status(repo, pin)
    assert status.verdict == CURRENT and status.current
    assert status.head == _git(repo, "rev-parse", "HEAD")
    assert status.head != pin.commit


def test_a_marker_that_only_moves_to_another_line_leaves_the_census_current(scratch):
    repo, pin = scratch
    _commit(repo, {READER: "import os\n\n\n" + BASE_READER}, "shift the marker")
    assert census(repo, "HEAD")[0].line != census(repo, pin.commit)[0].line
    assert snapshot_status(repo, pin).verdict == CURRENT


def test_a_weather_field_added_gives_stale_tier_1_naming_the_tier_the_pin_and_head(scratch):
    repo, pin = scratch
    head = _commit(repo, {ANALYSIS: BASE_ANALYSIS + "    weather_new_field: str = ''\n"}, "new weather field")
    status = snapshot_status(repo, pin)
    assert status.verdict == STALE_TIER_1
    assert "tier 1" in status.message and pin.commit in status.message and head in status.message
    with pytest.raises(pytest.fail.Exception, match="tier 1"):
        _fail_unless_current(status)


@pytest.mark.parametrize(
    ("field", "moves"),
    [
        ("water_level_boundary_new: int = 0", True),
        ("rainfall_units_extra: int = 0", False),
        ("unrelated: int = 0", False),
    ],
)
def test_only_the_reflected_name_families_move_tier_1(scratch, field, moves):
    repo, pin = scratch
    _commit(repo, {ANALYSIS: BASE_ANALYSIS + f"    {field}\n"}, "added")
    assert (snapshot_status(repo, pin).verdict == STALE_TIER_1) is moves


def test_a_marker_line_added_gives_stale_census_naming_the_census(scratch):
    repo, pin = scratch
    _commit(repo, {"src/hhemt/other.py": "def read():\n    # FORCING-READ: preflight\n    return 2\n"}, "new marker")
    status = snapshot_status(repo, pin)
    assert status.verdict == STALE_CENSUS
    assert "census" in status.message and "tier 1" not in status.message
    with pytest.raises(pytest.fail.Exception, match="census"):
        _fail_unless_current(status)


def test_both_tiers_moved_gives_stale_both(scratch):
    repo, pin = scratch
    _commit(
        repo,
        {
            ANALYSIS: BASE_ANALYSIS + "    weather_new_field: str = ''\n",
            "src/hhemt/other.py": "# FORCING-READ: preflight\n",
        },
        "both",
    )
    assert snapshot_status(repo, pin).verdict == STALE_BOTH


def test_the_verdict_is_computed_at_head_and_not_at_the_pin(scratch):
    repo, pin = scratch
    _commit(repo, {ANALYSIS: BASE_ANALYSIS + "    weather_new_field: str = ''\n"}, "add")
    assert snapshot_status(repo, pin).verdict == STALE_TIER_1
    _commit(repo, {ANALYSIS: BASE_ANALYSIS}, "revert")
    assert snapshot_status(repo, pin).verdict == CURRENT


def test_an_uncommitted_working_tree_change_is_not_read(scratch):
    repo, pin = scratch
    (repo / ANALYSIS).write_text(BASE_ANALYSIS + "    weather_uncommitted: str = ''\n", encoding="utf-8")
    (repo / "src/hhemt/untracked.py").write_text("# FORCING-READ: preflight\n", encoding="utf-8")
    assert snapshot_status(repo, pin).verdict == CURRENT


# ---- the clone is found through the estate binding, or absent with a reason ------------------------------------------


def _document(tmp_path: Path, binding: str) -> Path:
    document = tmp_path / "bindings.toml"
    document.write_text(f'rule = "path-bindings:1"\n\n[paths]\n{binding}\n', encoding="utf-8")
    return document


def _environment(monkeypatch, document: Path | None, key: str | None) -> None:
    monkeypatch.delenv(REQUIRE_ESTATE, raising=False)
    for name, value in ((BINDINGS, document), (CLONE_KEY, key)):
        if value is None:
            monkeypatch.delenv(name, raising=False)
        else:
            monkeypatch.setenv(name, str(value))


def _clone_or_skip():
    """`resolve_clone`, with the estate tests' convention: a skip with the reason, or a failure when the estate is required."""
    try:
        return resolve_clone()
    except CloneAbsentError as error:
        if os.environ.get(REQUIRE_ESTATE) == "1":
            pytest.fail(f"{REQUIRE_ESTATE} is 1 and {error}", pytrace=False)
        pytest.skip(str(error))


def test_unset_variables_skip_naming_both_variables(monkeypatch):
    _environment(monkeypatch, None, None)
    with pytest.raises(pytest.skip.Exception, match=f"{BINDINGS}.*{CLONE_KEY}"):
        _clone_or_skip()


def test_an_unbound_key_skips_naming_the_document_and_the_key(monkeypatch, tmp_path):
    document = _document(tmp_path, f'"other.key" = "{tmp_path}"')
    _environment(monkeypatch, document, KEY)
    with pytest.raises(pytest.skip.Exception) as raised:
        _clone_or_skip()
    assert str(document) in str(raised.value) and KEY in str(raised.value)


def test_a_path_that_is_not_the_root_of_a_checkout_with_a_commit_skips_naming_it(monkeypatch, tmp_path, scratch):
    repo, _ = scratch
    empty_git = tmp_path / "empty_git_entry"
    (empty_git / ".git").mkdir(parents=True)
    nested = repo / "src" / "hhemt"
    no_commit = tmp_path / "no_commit"
    no_commit.mkdir()
    _git(no_commit, "init", "-q", "-b", "main")
    for path in (empty_git, nested, no_commit):
        document = _document(tmp_path, f'"{KEY}" = "{path}"')
        _environment(monkeypatch, document, KEY)
        with pytest.raises(pytest.skip.Exception) as raised:
            _clone_or_skip()
        assert str(document) in str(raised.value) and KEY in str(raised.value) and str(path) in str(raised.value)


def test_a_missing_clone_fails_instead_of_skipping_when_the_estate_is_required(monkeypatch):
    _environment(monkeypatch, None, None)
    monkeypatch.setenv(REQUIRE_ESTATE, "1")
    with pytest.raises(pytest.fail.Exception, match=REQUIRE_ESTATE):
        _clone_or_skip()


def test_the_root_of_a_checkout_with_a_commit_resolves(monkeypatch, tmp_path, scratch):
    repo, _ = scratch
    _environment(monkeypatch, _document(tmp_path, f'"{KEY}" = "{repo}"'), KEY)
    assert _clone_or_skip() == repo


# ---- the live arm -----------------------------------------------------------------------------------------------------


def test_the_pinned_digests_are_reproduced_by_the_estate_clone():
    """Red when either hhemt tier moved from the pin in the desktop clone's committed HEAD."""
    clone = _clone_or_skip()
    status = snapshot_status(clone, load_pin())
    _fail_unless_current(status)
    assert status.verdict == CURRENT
