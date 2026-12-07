"""Assign every line of every retained legacy file to exactly one legacy unit, and check that it is so.

The disposition ledger under `tests/correspondence/ledger/` records one disposition for each
retained legacy unit and cites the unit by a key naming its file and line ranges (`_utils.py:1991-2075`).
A key means something only if every line of a retained file belongs to exactly one unit, so
this module cuts each retained file into four kinds of unit — each top-level definition, each
code cell without one, the column-0 code of a cell that has definitions, and each
comment-only cell — and then gives every remaining line an owner by a seven-part extent rule:

1. blank and comment lines above a unit, back to the previous unit or the cell marker, are its;
2. a cell marker line (`#`, then at most one space, then two `%`; see `is_marker`) is the first unit of its cell's;
3. lines below a cell's last unit, and the lines of a cell with no unit, are the previous unit's;
4. code above a file's first cell marker is a preamble unit;
5. a residual unit split by a definition keeps one key naming each of its ranges;
6. lines are counted by `str.splitlines()`, never by `wc -l`;
7. a cell holding no definition that `unit_splits.toml` declares split is cut into the units its parts name (DR-17),
   unless the split is refused for one of nine causes, which leaves the cell uncut and reports the cause.

Which files are retained is read from the `group` field of every section of the corpus record, and the files are
read through `tracked_files(root)`. A candidate file's name occurs in one section only (`corpus_record`
refuses a record in which it occurs in two), so `section_of` resolves a file to its section. Run as a script it
prints one summary line and exits 0 when the partition holds, 1 otherwise.
"""

from __future__ import annotations

import ast
import re
import sys
import tomllib
from pathlib import Path

from tests.correspondence import corpus_record

REPO_ROOT = corpus_record.REPO_ROOT
NOT_MEASURED = "NOT MEASURED: extent check failed"
DEFS = (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)
MARKER = "#" + "%" * 2
SPLITS_PATH = Path("tests/correspondence/unit_splits.toml")
_MARKER_RE = re.compile(r"#[ ]?%%")


def is_marker(line: str) -> bool:
    """Whether `line` is a cell marker: `#`, then at most one space, then two `%`."""
    return _MARKER_RE.match(line) is not None


def sections(root: Path) -> list[dict]:
    """Return every `[[section]]` of the corpus record under `root`, in record order."""
    record = tomllib.loads((root / corpus_record.RECORD_NAME).read_text(encoding="utf-8"))
    return record["section"]


def section_of(root: Path, file: str) -> dict:
    """Return the one section that lists the candidate file `file`; raise `KeyError` naming the file when none does.

    Only candidate names reach it, and `corpus_record` refuses a record in which one occurs in two sections.
    A record in which no section lists any file (the bare name-and-directory records the readers' tests
    write) names no candidate at all, so its first section is returned.
    """
    all_sections = sections(root)
    for section in all_sections:
        if any(e.get("path") == file for e in section.get("file", [])):
            return section
    if not any(section.get("file") for section in all_sections):
        return all_sections[0]
    raise KeyError(f"{file}: no section of the corpus record lists it")


def _section(root: Path) -> dict:
    """Return the first section; only the tests of the first section read it, every reader of the package uses `sections`."""
    return sections(root)[0]


def retained_files(root: Path = REPO_ROOT) -> list[str]:
    """Return the retained files' names, from the corpus record's `group` field, that git tracks, over every section."""
    tracked_all = corpus_record.tracked_files(root)
    found: list[str] = []
    for section in sections(root):
        prefix = section["directory"].rstrip("/") + "/"
        tracked = {p[len(prefix) :] for p in tracked_all if p.startswith(prefix)}
        found.extend(e["path"] for e in section["file"] if e.get("group") == "retained" and e["path"] in tracked)
    return sorted(found)


def _read(root: Path, name: str) -> str:
    return (root / section_of(root, name)["directory"] / name).read_text(encoding="utf-8")


def units(text: str) -> list[tuple[int, set[int], str | None]]:
    """Cut one file's text into units: (cell index, 0-based line set, definition name or None).

    The units are the four kinds the module docstring lists, plus a preamble unit (part 4)
    for column-0 code above the first cell marker, whose cell index is -1. The preamble is
    an owner for those lines and not one of the four kinds, so a count of the four kinds
    alone leaves it out; `unit_count_without_preamble` returns that count.
    """
    lines, tree = text.splitlines(), ast.parse(text)
    cuts = [i for i, line in enumerate(lines) if is_marker(line)]

    def cell(i: int) -> int:
        return max([j for j, m in enumerate(cuts) if m <= i], default=-1)

    found: list[tuple[int, set[int], str | None]] = []
    for d in (x for x in tree.body if isinstance(x, DEFS)):
        start = min([x.lineno for x in d.decorator_list] + [d.lineno]) - 1
        found.append((cell(start), set(range(start, d.end_lineno)), d.name))
    for j, m in enumerate(cuts):
        end = cuts[j + 1] if j + 1 < len(cuts) else len(lines)
        if not any(lines[i].strip() for i in range(m + 1, end)):
            continue
        if any(u[0] == j and u[2] is not None for u in found):
            residual: set[int] = set()
            for x in tree.body:
                if not isinstance(x, DEFS) and m < x.lineno - 1 < end:
                    residual |= set(range(x.lineno - 1, x.end_lineno))
            if residual:
                found.append((j, residual, None))
        else:
            found.append((j, set(range(m + 1, end)), None))
    preamble: set[int] = set()
    for x in tree.body:
        if cuts and x.end_lineno - 1 < cuts[0] and not isinstance(x, DEFS):
            preamble |= set(range(x.lineno - 1, x.end_lineno))
    if preamble:
        found.append((-1, preamble, None))
    return found


def unit_count_without_preamble(text: str) -> int:
    """Return a file's count of the four kinds of unit, without the preamble unit.

    Its reader is `ledger.main`, which sums it over the ceded files and prints the total as
    the units the ceded-file records cover. A ceded file is one whose corpus-record `group`
    is `ceded`, the other value of `corpus_record.GROUPS`; the ledger records it once, in
    `ceded_files.toml`, rather than unit by unit, so this count is how the ledger reports
    the units such a record stands for.

    Only the preamble is left out: the unit at cell index -1 that carries no definition name.
    A top-level definition above the first cell marker, or in a file with no cell marker at
    all, also sits at cell index -1, and it is counted, because it is a unit like any other.
    """
    return sum(1 for cell, _lines, name in units(text) if not (cell == -1 and name is None))


def _assign_leading_and_markers(lines: list[str], cuts: list[int], base: list[list[int]], cell) -> list[list[int]]:
    """Parts 1 and 2: blank and comment lines above a unit, and a cell marker line, take that unit."""
    own = [list(b) for b in base]
    n = len(lines)
    for i in range(n):
        if own[i]:
            continue
        if is_marker(lines[i]):
            end = next((m for m in cuts if m > i), n)
            nxt = next((base[k] for k in range(i + 1, end) if base[k]), None)
            if nxt:
                own[i] = [nxt[0]]
        elif not lines[i].strip() or lines[i].lstrip().startswith("#"):
            k = i + 1
            while k < n and not base[k] and not is_marker(lines[k]):
                k += 1
            if k < n and base[k] and cell(k) == cell(i):
                own[i] = [base[k][0]]
    return own


def _assign_trailing_lines(own: list[list[int]]) -> list[list[int]]:
    """Part 3: a line still unowned below a cell's last unit, or in a unit-less cell, takes the previous owned line's unit."""
    for i in range(len(own)):
        if not own[i]:
            k = i - 1
            while k >= 0 and not own[k]:
                k -= 1
            own[i] = [own[k][0]] if k >= 0 else []
    return own


def _ranges(lines0: list[int]) -> list[tuple[int, int]]:
    out: list[tuple[int, int]] = []
    for x in sorted(lines0):
        if out and x == out[-1][1] + 1:
            out[-1] = (out[-1][0], x)
        else:
            out.append((x, x))
    return out


def _declared_splits(root: Path) -> list[dict]:
    """The `[[split]]` tables of `{root}/tests/correspondence/unit_splits.toml`, in file order; an absent file declares none."""
    path = root / SPLITS_PATH
    if not path.is_file():
        return []
    return tomllib.loads(path.read_text(encoding="utf-8")).get("split", [])


def _part_lines(part: str) -> list[int]:
    """The 1-based lines a canonical key's ranges name."""
    lines: list[int] = []
    for span in part.split(":", 1)[1].split(","):
        a, b = (int(x) for x in span.split("-"))
        lines += range(a, b + 1)
    return lines


def _refusal(name: str, split: dict, found: list[dict], cut: list, duplicated: set) -> str | None:
    """The cause for which a declared split of file `name` is refused, or None when it is admitted.

    Nine causes: (9) a unit named by more than one split (every split naming it is refused), (1) a unit no unit of the file has, (2) a definition-named unit,
    (3) the preamble, (4) a part that is not canonical, (5) a part of another file, (6) parts not ascending by first
    line, (7) a line in two parts, (8) a line of the unit in no part (or a part line outside the unit, which would
    give a line two owners).
    """
    from tests.correspondence import ledger

    unit, parts = split.get("unit"), split.get("parts")
    if unit in duplicated:
        return "a second split names the same unit"
    index = next((k for k, f in enumerate(found) if f["key"] == unit), None)
    if index is None:
        return "its unit is no unit the six-part rule gives the file"
    if cut[index][2] is not None:
        return "its unit carries a definition name"
    if cut[index][0] == -1:
        return "its unit is the preamble"
    if not isinstance(parts, list) or not parts or not all(isinstance(p, str) and ledger._canonical(p) for p in parts):
        return "a part is not a canonical key"
    if any(p.split(":", 1)[0] != name for p in parts):
        return "a part names another file"
    firsts = [_part_lines(p)[0] for p in parts]
    if firsts != sorted(firsts):
        return "the parts are not in ascending order of first line"
    covered = [line for p in parts for line in _part_lines(p)]
    if len(covered) != len(set(covered)):
        return "two parts share a line"
    if set(covered) != set(found[index]["lines"]):
        return "a line of the unit is in no part (or a part holds a line outside the unit)"
    return None


def extents(name: str, text: str, *, root: Path = REPO_ROOT) -> tuple[list[dict], dict]:
    """Return each unit's key, name and 1-based lines under the seven-part rule, plus the file's counts.

    The seventh part replaces a unit a declared split names with one unit per part; a refused split leaves its unit
    uncut and appends one finding to `counts["refused"]`.
    """
    lines = text.splitlines()
    cut = units(text)
    cuts = [i for i, line in enumerate(lines) if is_marker(line)]

    def cell(i: int) -> int:
        return max([j for j, m in enumerate(cuts) if m <= i], default=-1)

    base = [[k for k, u in enumerate(cut) if i in u[1]] for i in range(len(lines))]
    own = _assign_trailing_lines(_assign_leading_and_markers(lines, cuts, base, cell))
    found = []
    for k, u in enumerate(cut):
        mine = [i for i in range(len(lines)) if own[i] == [k]]
        rr = _ranges(mine) if mine else []
        key = f"{name}:" + ",".join(f"{a + 1}-{b + 1}" for a, b in rr)
        found.append({"key": key, "name": u[2], "lines": [i + 1 for i in mine]})
    six_part = list(found)
    refused: list[str] = []
    declared = [
        s for s in _declared_splits(root) if isinstance(s.get("unit"), str) and s["unit"].split(":", 1)[0] == name
    ]
    duplicated = {s["unit"] for s in declared if sum(1 for t in declared if t["unit"] == s["unit"]) > 1}
    for split in declared:
        unit = split["unit"]
        cause = _refusal(name, split, six_part, cut, duplicated)
        if cause is not None:
            refused.append(f"{name}: the split of {unit} is refused: {cause}")
            continue
        at = next(k for k, f in enumerate(found) if f["key"] == unit)
        found[at : at + 1] = [{"key": p, "name": None, "lines": _part_lines(p)} for p in split["parts"]]
    counts = {
        "lines": len(lines),
        "units": len(found),
        "none": sum(1 for o in own if not o),
        "multi": sum(1 for o in own if len(o) > 1),
        "split": sum(1 for f in found if "," in f["key"]),
        "refused": refused,
    }
    return found, counts


def check(root: Path = REPO_ROOT) -> tuple[list[str], dict]:
    """Return the partition's findings (each naming a file) and its totals over every retained file."""
    findings: list[str] = []
    totals = {"lines": 0, "units": 0, "none": 0, "multi": 0, "split": 0}
    retained = retained_files(root)
    for name in retained:
        _found, counts = extents(name, _read(root, name), root=root)
        for field in totals:
            totals[field] += counts[field]
        if counts["none"]:
            findings.append(f"{name}: {counts['none']} line(s) in no unit")
        if counts["multi"]:
            findings.append(f"{name}: {counts['multi']} line(s) in two units")
        findings += counts["refused"]
    for split in _declared_splits(root):
        unit = split.get("unit")
        if not (isinstance(unit, str) and unit.split(":", 1)[0] in retained):
            findings.append(
                f"{unit}: the split is refused: its unit is no unit the six-part rule gives any retained file"
            )
    return findings, totals


def resolve(key: str, root: Path = REPO_ROOT) -> list[int] | None:
    """Return the 1-based lines of the unit whose canonical key is `key`, or None when no unit has it."""
    name = key.split(":", 1)[0]
    if name not in retained_files(root):
        return None
    found, _counts = extents(name, _read(root, name), root=root)
    return next((f["lines"] for f in found if f["key"] == key), None)


def require_extent(root: Path = REPO_ROOT) -> None:
    """Skip the calling test as not measured when the corpus record or the partition check fails."""
    corpus_record.require_record(root)
    findings, _totals = check(root)
    if findings:
        import pytest

        pytest.skip(f"{NOT_MEASURED} ({len(findings)} finding(s))")


def main(root: Path = REPO_ROOT) -> int:
    """Print one summary line; return 0 when every retained line is in exactly one unit, 1 otherwise."""
    findings, t = check(root)
    print(
        f"extent: lines {t['lines']}, units {t['units']}, lines in no unit {t['none']}, "
        f"lines in two units {t['multi']}, units split by a definition {t['split']}"
    )
    for finding in findings:
        print(f"  {finding}", file=sys.stderr)
    return 1 if findings else 0


if __name__ == "__main__":
    sys.exit(main())
