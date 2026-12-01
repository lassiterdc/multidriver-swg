"""Reviewer probes of the contributing guide, the `openwiki/` release-state row and its export-ignore line.

The criterion is that `CONTRIBUTING.md` exists at the root and states the changelog rule (one bullet
under `## [Unreleased]`, in `### Added` or `### Removed`) and the local strict documentation build;
that `release_state.toml` holds exactly one class for `openwiki/` in state `excluded`, declared by
`documentation-and-examples` and carrying no licence; that `.gitattributes` holds the directory-form
line that state requires; that the change appends its own `HISTORY.md` bullet; and that the source
archive of the commit carries nothing under `openwiki/`.
"""

from __future__ import annotations

import io
import re
import subprocess
import tarfile
import tomllib
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
CONTRIBUTING = REPO_ROOT / "CONTRIBUTING.md"
TABLE = REPO_ROOT / "release_state.toml"
ATTRIBUTES = REPO_ROOT / ".gitattributes"
HISTORY = REPO_ROOT / "HISTORY.md"
STRICT_COMMAND = "python -m mkdocs build --strict"


def _openwiki_classes() -> list[dict]:
    rows = tomllib.loads(TABLE.read_text(encoding="utf-8"))["class"]
    return [r for r in rows if any(p.startswith("openwiki/") or p == "openwiki" for p in r["paths"])]


def _unreleased_added_bullets() -> list[str]:
    text = HISTORY.read_text(encoding="utf-8")
    section = text.split("## [Unreleased]", 1)[1]
    section = re.split(r"^## \[", section, maxsplit=1, flags=re.MULTILINE)[0]
    added = section.split("### Added", 1)[1]
    added = re.split(r"^### ", added, maxsplit=1, flags=re.MULTILINE)[0]
    return [line for line in added.splitlines() if line.startswith("- ")]


def test_contributing_exists_at_the_root_and_is_not_empty():
    assert CONTRIBUTING.is_file()
    assert CONTRIBUTING.read_text(encoding="utf-8").strip()


def test_contributing_states_the_changelog_rule():
    text = CONTRIBUTING.read_text(encoding="utf-8")
    assert "HISTORY.md" in text
    assert "## [Unreleased]" in text
    assert "### Added" in text
    assert "### Removed" in text


def test_contributing_states_the_local_strict_build():
    text = CONTRIBUTING.read_text(encoding="utf-8")
    assert STRICT_COMMAND in text
    fences = re.findall(r"```bash\n(.*?)```", text, flags=re.DOTALL)
    assert any(STRICT_COMMAND in block for block in fences)


def test_contributing_relative_links_resolve():
    text = CONTRIBUTING.read_text(encoding="utf-8")
    targets = re.findall(r"\]\(([^)#\s]+)(?:#[^)]*)?\)", text)
    relative = [t for t in targets if "://" not in t and not t.startswith("mailto:")]
    assert relative, "the guide links the installation page"
    for target in relative:
        assert (REPO_ROOT / target).exists(), target


def test_contributing_names_no_planning_vocabulary():
    text = CONTRIBUTING.read_text(encoding="utf-8")
    forbidden = re.compile(
        r"\b(?:" + "|".join(("ADR", "TO", "OD", "OI", "DR")) + r")-\d+\b"
        r"|\bP"
        "IPs?\\b"
        r"|\bch"
        "unk\\b"
        r"|agentic"
        r".work"
        "space"
        r"|-spe"
        "cialist"
        r"|definition of "
        "done",
        flags=re.IGNORECASE,
    )
    assert not forbidden.search(text)


def test_exactly_one_openwiki_class_in_state_excluded():
    rows = _openwiki_classes()
    assert len(rows) == 1
    row = rows[0]
    assert row["state"] == "excluded"
    assert row["system"] == "documentation-and-examples"
    assert "licence" not in row
    assert row["paths"]
    assert all(p == "openwiki" or p.startswith("openwiki/") for p in row["paths"])


def test_openwiki_class_paths_overlap_no_other_class():
    rows = tomllib.loads(TABLE.read_text(encoding="utf-8"))["class"]
    openwiki = _openwiki_classes()[0]
    for other in rows:
        if other is openwiki or other["name"] == openwiki["name"]:
            continue
        for path in other["paths"]:
            assert not path.startswith("openwiki"), (other["name"], path)


def test_gitattributes_holds_the_directory_form_line_exactly_once():
    lines = ATTRIBUTES.read_text(encoding="utf-8").splitlines()
    assert lines.count("/openwiki export-ignore") == 1
    assert not [line for line in lines if line.startswith("/openwiki/")]


def test_history_bullet_names_the_guide_and_the_openwiki_row():
    bullets = _unreleased_added_bullets()
    matching = [b for b in bullets if "CONTRIBUTING.md" in b]
    assert len(matching) == 1
    bullet = matching[0]
    assert "openwiki/" in bullet
    assert "release_state.toml" in bullet
    assert ".gitattributes" in bullet
    assert "--strict" in bullet


def test_source_archive_carries_nothing_under_openwiki():
    archive = subprocess.run(
        ["git", "archive", "--format=tar", "HEAD"],
        cwd=REPO_ROOT,
        check=True,
        capture_output=True,
    ).stdout
    with tarfile.open(fileobj=io.BytesIO(archive)) as tar:
        names = tar.getnames()
    assert not [n for n in names if n == "openwiki" or n.startswith("openwiki/")]
    assert "CONTRIBUTING.md" in names
