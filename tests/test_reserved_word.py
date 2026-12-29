"""A guard that no tracked text file, file name or binary file holds the reserved word without an allowance.

Decision DR-2. The reserved word is the word the flood-attribution glossary keeps for flooding in a combined-driver
simulation that exceeds the flooding of each single-driver simulation; the rulings DQ-1 to DQ-3 say where it may
stay. This module joins the word from two parts and the allowance list holds digests, so neither file holds it.

What the guard reads, over the files git tracks (or, under a tree with no git directory, every file of the tree):

- Every tracked path: a use of the word, in any case, in a file name is a finding. No allowance covers a file name.
- Every tracked text file: each case-insensitive use of the word on a line is one use, identified by the file path,
  the sha256 of the exact line (the line's text without its newline, encoded UTF-8) and the 0-based character
  position of the use on that line. A use needs one allowance entry of that identity; each entry allows one use once,
  so a line repeated in a file still needs a second entry.
- Every tracked binary file (a file holding a NUL byte in its first 8192 bytes, or not decodable as UTF-8): a file
  whose bytes hold the word, in any case, in UTF-8 (ASCII) or in the UTF-16 or UTF-32 byte orders (numpy stores text
  as UTF-32), needs one binary allowance entry with its path, the sha256 of its bytes and a ground.

`tests/reserved_word_allowances.toml` holds `[[use]]` entries (path, line_sha256, position, ground) and `[[binary]]`
entries (path, sha256, ground). A ground is one of the kinds the rulings allow:

- `legacy-name` — DQ-1: an old name of old data or old code (column, event-table key, event-type label, file name,
  identifier), or a test naming the refused old spelling of the event class;
- `quotation` — DQ-2: verbatim words quoted from another author, from the records, or from the old code's text;
- `raw-evidence` — DQ-2: the raw output of finished measurements;
- `manuscript-keyword` — DQ-3: the manuscript's search keyword.

The guard fails on a use with no entry, an entry that matches no use, a ground outside these kinds, a use in a file
name, and a binary file that holds the word with no entry.
"""

from __future__ import annotations

import hashlib
import re
import subprocess
import tomllib
from collections import Counter
from dataclasses import dataclass
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
ALLOWANCES = Path(__file__).resolve().parent / "reserved_word_allowances.toml"
RESERVED = "com" + "pound"
GROUNDS = ("legacy-name", "quotation", "raw-evidence", "manuscript-keyword")

_USE_FIELDS = ("path", "line_sha256", "position", "ground")
_BINARY_FIELDS = ("path", "sha256", "ground")
_PATTERN = re.compile(re.escape(RESERVED), re.IGNORECASE)
_BINARY_ENCODINGS = ("utf-8", "utf-16-le", "utf-16-be", "utf-32-le", "utf-32-be")
_PATTERNS_BYTES = tuple(
    re.compile(re.escape(RESERVED.encode(encoding)), re.IGNORECASE) for encoding in _BINARY_ENCODINGS
)
_SKIPPED_DIRECTORIES = frozenset({".git", ".pytest_cache", "__pycache__", ".mypy_cache", ".ruff_cache"})


@dataclass(frozen=True)
class Use:
    """One case-insensitive use of the reserved word on a line of a tracked text file."""

    path: str
    line: int
    position: int
    line_sha256: str


def line_digest(line: str) -> str:
    """The sha256 of a line's exact text, without its newline, encoded UTF-8."""
    return hashlib.sha256(line.encode("utf-8")).hexdigest()


def file_digest(data: bytes) -> str:
    """The sha256 of a file's bytes."""
    return hashlib.sha256(data).hexdigest()


def tracked_files(root: Path = REPO_ROOT) -> list[str]:
    """Every path git tracks under `root`, relative to it, sorted; under a tree with no `.git`, every file of the tree.

    The fallback walk skips VCS and tool-cache directories, so a copy of the tree with no repository metadata reads its
    own files and not a cache.
    """
    root = Path(root)
    if (root / ".git").exists():
        completed = subprocess.run(["git", "-C", str(root), "ls-files", "-z"], capture_output=True, check=False)
        if completed.returncode != 0:
            detail = completed.stderr.decode("utf-8", "replace").strip()
            raise RuntimeError(f"git ls-files under {root} failed: {detail}")
        return sorted(name for name in completed.stdout.decode("utf-8").split("\0") if name)
    paths = []
    for path in root.rglob("*"):
        if not path.is_file():
            continue
        relative = path.relative_to(root)
        if _SKIPPED_DIRECTORIES.intersection(relative.parts):
            continue
        paths.append(relative.as_posix())
    return sorted(paths)


def holds_reserved_bytes(data: bytes) -> bool:
    """Whether `data` holds the reserved word in any case, in UTF-8 or in a UTF-16 or UTF-32 byte order."""
    return any(pattern.search(data) for pattern in _PATTERNS_BYTES)


def is_text(data: bytes) -> bool:
    """Whether `data` reads as a text file: no NUL in its first 8192 bytes and valid UTF-8 throughout."""
    if b"\0" in data[:8192]:
        return False
    try:
        data.decode("utf-8")
    except UnicodeDecodeError:
        return False
    return True


def scan(root: Path = REPO_ROOT) -> tuple[list[str], list[Use], list[tuple[str, str]]]:
    """Return the file-name findings, the text uses and the (path, sha256) pairs of binary files holding the word."""
    root = Path(root)
    word = RESERVED.lower()
    name_findings: list[str] = []
    uses: list[Use] = []
    binaries: list[tuple[str, str]] = []
    for relative in tracked_files(root):
        if word in relative.lower():
            name_findings.append(f"{relative}: the reserved word stands in the file name")
        data = (root / relative).read_bytes()
        if not is_text(data):
            if holds_reserved_bytes(data):
                binaries.append((relative, file_digest(data)))
            continue
        for number, line in enumerate(data.decode("utf-8").splitlines(), start=1):
            for match in _PATTERN.finditer(line):
                uses.append(Use(relative, number, match.start(), line_digest(line)))
    return name_findings, uses, binaries


def read_allowances(path: Path = ALLOWANCES) -> tuple[list[dict], list[dict]]:
    """The `[[use]]` and `[[binary]]` entries of the allowance list at `path`."""
    document = tomllib.loads(Path(path).read_text(encoding="utf-8"))
    return list(document.get("use", [])), list(document.get("binary", []))


def _well_formed(entry: dict, fields: tuple[str, ...]) -> list[str]:
    """The required fields an allowance entry lacks, and the ones whose value has the wrong type."""
    problems = [field for field in fields if field not in entry]
    if problems:
        return [f"lacks {problems}"]
    for field in fields:
        if field == "position":
            continue
        if not isinstance(entry[field], str):
            problems.append(f"{field} is not a string")
    if "position" in fields:
        position = entry["position"]
        if not isinstance(position, int) or isinstance(position, bool) or position < 0:
            problems.append("position is not a non-negative integer")
    return problems


def findings(root: Path = REPO_ROOT, allowances_path: Path | None = None) -> list[str]:
    """Every violation of DR-2 in the tree under `root` against the allowance list, sorted; an empty list is the guard passing."""
    root = Path(root)
    if allowances_path is None:
        allowances_path = root / "tests" / "reserved_word_allowances.toml"
    name_findings, uses, binaries = scan(root)
    found: list[str] = list(name_findings)
    text_entries, binary_entries = read_allowances(allowances_path)

    wanted_uses = Counter((use.path, use.line_sha256, use.position) for use in uses)
    line_of_key = {(use.path, use.line_sha256, use.position): use.line for use in uses}
    for index, entry in enumerate(text_entries, start=1):
        label = f"use entry {index}"
        problems = _well_formed(entry, _USE_FIELDS)
        if problems:
            found.append(f"{label}: {', '.join(problems)}")
            continue
        if entry["ground"] not in GROUNDS:
            found.append(f"{label} for {entry['path']!r}: ground {entry['ground']!r} is outside the allowed kinds")
            continue
        key = (entry["path"], entry["line_sha256"], entry["position"])
        if wanted_uses[key] > 0:
            wanted_uses[key] -= 1
        else:
            found.append(
                f"{label} for {entry['path']!r} at position {entry['position']} on a line of digest "
                f"{entry['line_sha256']}: matches no use"
            )
    for key in sorted(wanted_uses):
        remaining = wanted_uses[key]
        if remaining > 0:
            path, digest, position = key
            line = line_of_key[key]
            found.append(
                f"{path}:{line}: use at position {position} on a line of digest {digest} has no allowance "
                f"({remaining} uncovered)"
            )

    remaining_binaries = Counter(binaries)
    for index, entry in enumerate(binary_entries, start=1):
        label = f"binary entry {index}"
        problems = _well_formed(entry, _BINARY_FIELDS)
        if problems:
            found.append(f"{label}: {', '.join(problems)}")
            continue
        if entry["ground"] not in GROUNDS:
            found.append(f"{label} for {entry['path']!r}: ground {entry['ground']!r} is outside the allowed kinds")
            continue
        key = (entry["path"], entry["sha256"])
        if remaining_binaries[key] > 0:
            remaining_binaries[key] -= 1
        else:
            found.append(
                f"{label} for {entry['path']!r} with digest {entry['sha256']}: matches no binary file holding the word"
            )
    for path, digest in sorted(remaining_binaries):
        if remaining_binaries[(path, digest)] > 0:
            found.append(f"{path}: binary file holding the reserved word (sha256 {digest}) has no allowance")
    return sorted(found)


def test_the_allowance_list_holds_known_grounds():
    """Every entry's ground is one of the kinds ruled at DQ-1 to DQ-3."""
    text_entries, binary_entries = read_allowances()
    grounds = {str(entry.get("ground")) for entry in [*text_entries, *binary_entries]}
    unknown = sorted(grounds - set(GROUNDS))
    assert unknown == []


def test_the_tree_holds_no_reserved_word_use_without_an_allowance():
    """DR-2: the guard passes on the tree, every use allowed and every entry matched."""
    assert findings() == []
