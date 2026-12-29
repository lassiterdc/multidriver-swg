"""Reviewer's tests of the reserved-word guard: its behaviour on small trees, and two gaps of the guard.

This file never spells the reserved word: it reads it from the guard.
"""

from __future__ import annotations

import ast
from pathlib import Path

import numpy as np
import pytest

from tests.test_reserved_word import RESERVED, file_digest, findings, line_digest

REPO_ROOT = Path(__file__).resolve().parents[1]
ALLOWED_LINE = f"a {RESERVED} column"


def _use(position: int = 2, ground: str = "legacy-name") -> str:
    return (
        f'[[use]]\npath = "old.py"\nline_sha256 = "{line_digest(ALLOWED_LINE)}"\n'
        f'position = {position}\nground = "{ground}"\n'
    )


def _tree(tmp_path: Path, lines: list[str], allowances: str) -> Path:
    """A tree with no git directory holding `old.py` and the allowance list."""
    (tmp_path / "tests").mkdir()
    (tmp_path / "old.py").write_text("\n".join(lines) + "\n", encoding="utf-8")
    (tmp_path / "tests" / "reserved_word_allowances.toml").write_text(allowances, encoding="utf-8")
    return tmp_path


def test_an_allowed_use_passes(tmp_path: Path):
    assert findings(_tree(tmp_path, [ALLOWED_LINE], _use())) == []


@pytest.mark.parametrize(
    "lines",
    [
        [ALLOWED_LINE, f"a new {RESERVED.upper()} use"],
        [f"{ALLOWED_LINE} and a second {RESERVED}"],
        [ALLOWED_LINE, ALLOWED_LINE],
    ],
    ids=["new-use", "second-use-on-allowed-line", "second-identical-line"],
)
def test_a_use_beyond_the_entry_fails(tmp_path: Path, lines: list[str]):
    assert findings(_tree(tmp_path, lines, _use()))


@pytest.mark.parametrize(
    "allowances",
    [_use() + _use(), _use(ground="habit")],
    ids=["entry-that-matches-nothing", "unknown-ground"],
)
def test_a_bad_entry_fails(tmp_path: Path, allowances: str):
    assert findings(_tree(tmp_path, [ALLOWED_LINE], allowances))


@pytest.mark.parametrize("name", [f"{RESERVED}.txt", f"{RESERVED.title()}/kept.txt"])
def test_a_use_in_a_path_fails(tmp_path: Path, name: str):
    root = _tree(tmp_path, [ALLOWED_LINE], _use())
    (root / name).parent.mkdir(exist_ok=True)
    (root / name).write_text("nothing\n", encoding="utf-8")
    assert findings(root)


def test_a_binary_file_needs_an_entry_of_its_digest(tmp_path: Path):
    root = _tree(tmp_path, [ALLOWED_LINE], _use())
    data = b"\x00" + RESERVED.encode() + b"\x00"
    (root / "blob.bin").write_bytes(data)
    assert findings(root)
    with (root / "tests" / "reserved_word_allowances.toml").open("a", encoding="utf-8") as handle:
        handle.write(f'[[binary]]\npath = "blob.bin"\nsha256 = "{file_digest(data)}"\nground = "raw-evidence"\n')
    assert findings(root) == []


def test_a_string_array_holding_the_word_needs_an_entry(tmp_path: Path):
    """numpy stores text as UTF-32, and the fixtures and reference values are numpy archives."""
    root = _tree(tmp_path, [ALLOWED_LINE], _use())
    np.savez(root / "fixture.npz", event_type=np.array([RESERVED]))
    assert findings(root), "an archive whose string array holds the word passes the guard with no entry"


@pytest.mark.parametrize(
    ("path", "name"),
    [
        ("src/multidriver_swg/timeseries_synthesis/rain.py", f"{RESERVED}_window_multiplier"),
        ("tests/registrations/timeseries_synthesis.py", f"CELL_{RESERVED.upper()}_MULTIPLIER"),
    ],
)
def test_a_name_the_new_code_coined_does_not_hold_the_word(path: str, name: str):
    """DQ-1 keeps an old name that must match old data or old code; the old code has neither of these names."""
    tree = ast.parse((REPO_ROOT / path).read_text(encoding="utf-8"))
    names = {node.arg for node in ast.walk(tree) if isinstance(node, ast.arg)}
    names |= {node.id for node in ast.walk(tree) if isinstance(node, ast.Name)}
    assert name not in names
