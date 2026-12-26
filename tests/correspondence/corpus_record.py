"""Check that the corpus record still describes the legacy files git tracks or its preserved commit.

The disposition ledger and the tests in this package cite line ranges of the legacy code in
`_old_code_to_refactor/` and `_old_code_to_refactor_flood_frequency/`.
Those citations mean something only while the cited files are exactly the files the
record `legacy_corpus_record.toml` describes, so this module recomputes every derived
field of that record from `section_files` — the tracked working-tree files, or the commit the
record's `preserved_commit` names — and reports each disagreement by file and field. It is the
head of the check chain: a check that reads the corpus can call `require_record()` first, and
then reports that it did not measure, rather than failing, when the record itself is wrong —
one broken record then shows as one failure with one cause instead of hundreds. Today the
extent check calls it, from `extent.require_extent`, and the known-defect register's test
reaches it through that call; `extraction_check.require_extractions` calls it, through
`extraction_check.require_chain`, before it compares any stored text, while
`extraction_findings` calls no record gate; the lift runner calls no record gate either, but it
reads this record file through `extent.sections` to find the sections, so a record file that
cannot be read stops it; the ledger's checks read the
corpus through `extent` and call neither.

Run as a script (`python -m tests.correspondence.corpus_record`) it prints one summary
line and exits 0 when the record matches, 1 when it does not.
"""

from __future__ import annotations

import ast
import functools
import hashlib
import os
import re
import subprocess
import sys
import tomllib
from collections.abc import Mapping
from pathlib import Path
from types import MappingProxyType

REPO_ROOT = Path(__file__).resolve().parents[2]
RECORD_NAME = "legacy_corpus_record.toml"
RECORD_RULE = "corpus-record:1"
SET_DIGEST_PREFIX = "sha256-manifest:1:"
NOT_MEASURED = "NOT MEASURED: corpus record check failed"

# Hand-written fields of a section; each must be present and non-empty.
SECTION_FIELDS = (
    "name",
    "directory",
    "upstream",
    "upstream_branch",
    "revision",
    "upstream_path",
    "candidate_rule",
    "extent_rule",
    "verification_date",
    "verification_command",
    "verification_result",
)
GROUPS = ("retained", "ceded")
RUNS = ("UNESTABLISHED", "DOES-NOT-RUN")
SITE_RUNS = "DOES-NOT-RUN-PAST"
PRESERVED_COMMIT_FIELD = "preserved_commit"
_PRESERVED_FIELD_RE = re.compile(r"^preserved_[A-Za-z0-9_]*\s*=")


class PreservedCommitAbsentError(LookupError):
    """Raised when the record names a preserved commit this clone's git object store does not hold."""


class CorpusReadError(OSError):
    """Raised when a tracked corpus file cannot be read from the working tree."""

    def __init__(self, rel: str, cause: OSError):
        super().__init__(f"{rel}: tracked and not readable from the working tree ({type(cause).__name__})")
        self.rel = rel


def tracked_files(root: Path) -> list[str]:
    """Return the repository-relative paths git tracks under `root`.

    Every check of this package obtains the tracked set here and nowhere else, so
    an untracked or ignored file in the corpus directory (a stray script, a
    `__pycache__/` that an import left behind) never enters a count or a digest.
    """
    out = subprocess.run(["git", "ls-files", "-z"], cwd=root, capture_output=True, check=True)
    return [p for p in out.stdout.decode("utf-8").split("\0") if p]


_RECORD_CACHE: dict[Path, tuple[tuple[int, int, int], dict]] = {}
_TRACKED_CACHE: dict[Path, tuple[tuple[int, int, int] | None, list[str]]] = {}
_SECTION_CACHE: dict[tuple[Path, str], tuple[tuple, Mapping[str, bytes]]] = {}


def _record(root: Path) -> dict:
    """Parse and cache the corpus record, refreshing when its stat changes."""
    path = root / RECORD_NAME
    stat = path.stat()
    key = (stat.st_mtime_ns, stat.st_size, stat.st_ctime_ns)
    cached = _RECORD_CACHE.get(root)
    if cached is not None and cached[0] == key:
        return cached[1]
    record = tomllib.loads(path.read_text(encoding="utf-8"))
    _RECORD_CACHE[root] = (key, record)
    return record


def _git_index_path(root: Path) -> Path | None:
    """Return the index file path for `root`'s git checkout, or None when it has no `.git` entry."""
    override = os.environ.get("GIT_INDEX_FILE")
    if override:
        path = Path(override)
        return path if path.is_absolute() else root / path
    dot = root / ".git"
    if dot.is_dir():
        return dot / "index"
    if dot.is_file():
        try:
            line = next(line for line in dot.read_text(encoding="utf-8").splitlines() if line.startswith("gitdir:"))
        except (OSError, StopIteration):
            return None
        gitdir = Path(line.split("gitdir:", 1)[1].strip())
        if not gitdir.is_absolute():
            gitdir = root / gitdir
        return gitdir / "index"
    return None


def _tracked_names(root: Path) -> list[str]:
    """Return `tracked_files(root)`, cached until the git index's stat changes."""
    index = _git_index_path(root)
    state: tuple[int, int, int] | None = None
    if index is not None:
        try:
            stat = index.stat()
        except OSError:
            state = None
        else:
            state = (stat.st_mtime_ns, stat.st_size, stat.st_ctime_ns)
    cached = _TRACKED_CACHE.get(root)
    if index is not None and cached is not None and cached[0] == state:
        return cached[1]
    names = tracked_files(root)
    if index is not None:
        _TRACKED_CACHE[root] = (state, names)
    return names


def _resolve_section(root: Path, record: dict, section: str | Mapping[str, object]) -> dict:
    """Return the section table named by `section`, or `section` itself when already a table."""
    if not isinstance(section, str):
        return dict(section)
    for entry in record.get("section", []):
        if entry.get("name") == section:
            return entry
    raise KeyError(f"{section!r}: not a section of {RECORD_NAME}")


def _working_tree_section(root: Path, directory: str) -> Mapping[str, bytes]:
    """Return the tracked files under `directory`, keyed by section-relative path, cached by file stats."""
    directory = directory.rstrip("/")
    base = root / directory
    prefix = directory + "/"
    names = sorted(path[len(prefix) :] for path in _tracked_names(root) if path.startswith(prefix))
    fingerprint = []
    for rel in names:
        try:
            stat = (base / rel).stat()
        except OSError:
            fingerprint.append((rel, None))
        else:
            fingerprint.append((rel, stat.st_mtime_ns, stat.st_size, stat.st_ctime_ns))
    key = (root, directory)
    cached = _SECTION_CACHE.get(key)
    if cached is not None and cached[0] == tuple(fingerprint):
        return cached[1]
    files = _WorkingTreeFiles(base, names)
    _SECTION_CACHE[key] = (tuple(fingerprint), files)
    return files


class _WorkingTreeFiles(Mapping[str, bytes]):
    """Mapping of a section's tracked working-tree files, reading each file once per stat-verified snapshot."""

    def __init__(self, base: Path, names: list[str]):
        self._base = base
        self._names = names
        self._present = frozenset(names)
        self._bytes: dict[str, bytes] = {}
        self._errors: dict[str, OSError] = {}

    def __iter__(self):
        return iter(self._names)

    def __len__(self) -> int:
        return len(self._names)

    def __contains__(self, rel: object) -> bool:
        return rel in self._present

    def __getitem__(self, rel: str) -> bytes:
        if rel not in self._present:
            raise KeyError(rel)
        if rel in self._bytes:
            return self._bytes[rel]
        if rel in self._errors:
            cause = self._errors[rel]
            raise CorpusReadError(rel, cause) from cause
        try:
            data = (self._base / rel).read_bytes()
        except OSError as exc:
            self._errors[rel] = exc
            raise CorpusReadError(rel, exc) from exc
        self._bytes[rel] = data
        return data


def _commit_oid(root: Path, commit: object) -> str:
    """Resolve `commit` to a commit id in `root`, refusing a missing or malformed name."""
    if not isinstance(commit, str) or not commit.strip():
        raise PreservedCommitAbsentError(f"{RECORD_NAME}: {PRESERVED_COMMIT_FIELD} {commit!r} is not a commit id")
    out = subprocess.run(
        ["git", "rev-parse", "--verify", "--quiet", f"{commit}^{{commit}}"],
        cwd=root,
        capture_output=True,
    )
    if out.returncode != 0:
        raise PreservedCommitAbsentError(
            f"{RECORD_NAME}: {PRESERVED_COMMIT_FIELD} {commit!r} is not present in this clone"
        )
    return out.stdout.decode("utf-8").strip()


@functools.cache
def _commit_section_files(root: Path, commit: str, directory: str) -> Mapping[str, bytes]:
    """Read every blob under `directory` in `commit` through `git ls-tree` and `git cat-file --batch`.

    The result is cached per process because a commit's tree and blobs are immutable; the working
    tree is not cached because tests edit it in place.
    """
    oid = _commit_oid(root, commit)
    listed = subprocess.run(
        ["git", "ls-tree", "-r", "-z", "--full-tree", oid, "--", directory],
        cwd=root,
        capture_output=True,
    )
    if listed.returncode != 0:
        detail = listed.stderr.decode("utf-8", "replace").strip()
        raise PreservedCommitAbsentError(
            f"{RECORD_NAME}: {PRESERVED_COMMIT_FIELD} {commit!r} cannot be listed ({detail})"
        )
    prefix = directory.rstrip("/") + "/"
    entries: list[tuple[str, str]] = []
    for chunk in listed.stdout.split(b"\0"):
        if not chunk:
            continue
        meta, separator, path_bytes = chunk.partition(b"\t")
        if not separator:
            continue
        _mode, kind, blob = meta.decode("ascii").split()
        path = path_bytes.decode("utf-8")
        if kind == "blob" and path.startswith(prefix):
            entries.append((path[len(prefix) :], blob))
    if not entries:
        return MappingProxyType({})
    batch = subprocess.run(
        ["git", "cat-file", "--batch"],
        cwd=root,
        input="".join(f"{blob}\n" for _, blob in entries).encode("ascii"),
        capture_output=True,
    )
    if batch.returncode != 0:
        detail = batch.stderr.decode("utf-8", "replace").strip()
        raise PreservedCommitAbsentError(
            f"{RECORD_NAME}: {PRESERVED_COMMIT_FIELD} {commit!r} blobs cannot be read ({detail})"
        )
    output, position, found = batch.stdout, 0, {}
    for rel, blob in entries:
        newline = output.index(b"\n", position)
        header = output[position:newline].decode("ascii").split()
        position = newline + 1
        if len(header) < 3 or header[0] != blob or header[1] != "blob":
            raise PreservedCommitAbsentError(
                f"{RECORD_NAME}: {PRESERVED_COMMIT_FIELD} {commit!r} blob {blob} is not readable"
            )
        size = int(header[2])
        found[rel] = output[position : position + size]
        position += size
        if output[position : position + 1] == b"\n":
            position += 1
    return MappingProxyType(found)


def section_files(root: Path, section: str | Mapping[str, object]) -> Mapping[str, bytes]:
    """Return the bytes of every tracked file of one corpus section, keyed by section-relative path.

    Without a top-level `preserved_commit` in the record, the files are the working-tree bytes of
    git's tracked paths under the section's directory, read lazily on key access. With one, every
    blob under that directory in the named commit is read through `git ls-tree` and
    `git cat-file --batch`, and the immutable result is cached per process. A commit this clone does
    not hold raises `PreservedCommitAbsentError`; a tracked file missing from the working tree raises
    `CorpusReadError` when its bytes are requested.
    """
    record = _record(root)
    entry = _resolve_section(root, record, section)
    directory = entry.get("directory")
    if not isinstance(directory, str) or not directory:
        raise ValueError(f"section {entry.get('name', '?')}: no directory in {RECORD_NAME}")
    preserved = record.get(PRESERVED_COMMIT_FIELD)
    if preserved is not None:
        return _commit_section_files(root, preserved, directory)
    return _working_tree_section(root, directory)


def _without_preserved_fields(text: str) -> str:
    """Return the record text with every top-level `preserved_*` field line removed."""
    kept = []
    top_level = True
    for line in text.splitlines(keepends=True):
        if line.lstrip().startswith("["):
            top_level = False
        if top_level and _PRESERVED_FIELD_RE.match(line):
            continue
        kept.append(line)
    return "".join(kept)


def materialise(root: Path, destination: Path) -> None:
    """Write the corpus and a record without its `preserved_*` fields under `destination`.

    Each section's files come from `section_files(root, section)`, so a record that names a
    preserved commit materialises the committed bytes rather than the working tree's.
    """
    record_text = (root / RECORD_NAME).read_text(encoding="utf-8")
    record = tomllib.loads(record_text)
    for section in record.get("section", []):
        directory = section.get("directory")
        if not isinstance(directory, str) or not directory:
            continue
        files = section_files(root, section)
        base = destination / directory.rstrip("/")
        for rel, data in files.items():
            target = base / rel
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_bytes(data)
    destination.mkdir(parents=True, exist_ok=True)
    (destination / RECORD_NAME).write_text(_without_preserved_fields(record_text), encoding="utf-8")


def _is_candidate(rel: str) -> bool:
    """A top-level `.py` file of the section directory is a candidate for unit extraction."""
    return "/" not in rel and rel.endswith(".py")


def _stop_marker_lines(tree: ast.AST) -> list[int]:
    """Lines of `sys.exit(...)` calls not lexically inside an `if`, a `try` or an `except`.

    The test is lexical only. A returned call at module level and outside any loop stops the
    script where it stands, so nothing after it at that level runs at the pinned revision. A
    returned call inside a function or loop body stops the script only if that body runs, and
    is returned all the same: a `def` whose body is a bare `sys.exit(1)` yields its line even if
    the function is never called. `_section_findings` still requires every returned site's
    record row to read `DOES-NOT-RUN-PAST`. Not established here: whether each in-body site is
    reached.
    """
    hits: list[int] = []

    def walk(node: ast.AST, guarded: bool) -> None:
        is_guard = isinstance(node, ast.If | ast.Try | ast.ExceptHandler) or (
            hasattr(ast, "TryStar") and isinstance(node, ast.TryStar)
        )
        if (
            not guarded
            and isinstance(node, ast.Call)
            and isinstance(node.func, ast.Attribute)
            and node.func.attr == "exit"
            and isinstance(node.func.value, ast.Name)
            and node.func.value.id == "sys"
        ):
            hits.append(node.lineno)
        for child in ast.iter_child_nodes(node):
            walk(child, guarded or is_guard)

    walk(tree, False)
    return sorted(hits)


def _digest_finding(rel: str, recorded: object, actual: str) -> str | None:
    """Name the file and the field when a file's recorded digest is not its digest."""
    if recorded != actual:
        return f"{rel}: sha256 recorded {recorded!r}, recomputed {actual!r}"
    return None


def _presence_findings(section: dict) -> list[str]:
    """Name each hand-written section field that is absent or empty."""
    name = section.get("name", "?")
    findings = []
    for field in SECTION_FIELDS:
        value = section.get(field)
        if not isinstance(value, str) or not value.strip():
            findings.append(f"section {name}: hand-written field {field} is absent or empty")
    date = section.get("verification_date")
    if isinstance(date, str) and date.strip() and not re.fullmatch(r"\d{4}-\d{2}-\d{2}", date):
        findings.append(f"section {name}: verification_date {date!r} is not YYYY-MM-DD")
    return findings


def _section_findings(root: Path, section: dict) -> tuple[list[str], dict]:
    """Recompute one section's derived fields and compare them with the record.

    Returns the findings and the recomputed figures the summary line reports.
    """
    findings = _presence_findings(section)
    directory = section.get("directory")
    if not isinstance(directory, str) or not directory:
        return findings, {"files": 0, "unparseable": 0, "sites": 0}
    files = section_files(root, section)
    rels = sorted(files)
    entries = {e.get("path"): e for e in section.get("file", [])}
    for missing in sorted(set(rels) - set(entries)):
        findings.append(f"{missing}: tracked in {directory} and absent from the record")
    for extra in sorted(set(entries) - set(rels)):
        findings.append(f"{extra}: in the record and not tracked in {directory}")

    manifest = []
    unparseable = 0
    sites: set[tuple[str, int]] = set()
    for rel in rels:
        try:
            data = files[rel]
        except CorpusReadError as exc:
            # Reported, never raised: the record is the chain head, and an exception here
            # would make every dependent check error instead of skipping as not measured.
            findings.append(str(exc))
            continue
        digest = hashlib.sha256(data).hexdigest()
        manifest.append(f"{digest}  {rel}\n")
        entry = entries.get(rel)
        candidate = _is_candidate(rel)
        if candidate:
            try:
                sites.update((rel, line) for line in _stop_marker_lines(ast.parse(data.decode("utf-8"))))
            except (SyntaxError, UnicodeDecodeError):
                unparseable += 1
        if entry is None:
            continue
        finding = _digest_finding(rel, entry.get("sha256"), digest)
        if finding:
            findings.append(finding)
        role = "candidate" if candidate else "NOT A UNIT SOURCE"
        if entry.get("role") != role:
            findings.append(f"{rel}: role recorded {entry.get('role')!r}, recomputed {role!r}")
        try:
            lines = len(data.decode("utf-8").splitlines())
        except UnicodeDecodeError:
            lines = None
        if entry.get("lines") != lines:
            findings.append(f"{rel}: lines recorded {entry.get('lines')!r}, recomputed {lines!r}")
        if not isinstance(entry.get("upstream_sourced"), bool):
            findings.append(f"{rel}: upstream_sourced is absent or not true/false")
        if candidate:
            if entry.get("group") not in GROUPS:
                findings.append(f"{rel}: group {entry.get('group')!r} is not one of {GROUPS}")
            if entry.get("runs") not in RUNS:
                findings.append(f"{rel}: runs {entry.get('runs')!r} is not one of {RUNS}")
            if not isinstance(entry.get("runs_ground"), str) or not entry["runs_ground"].strip():
                findings.append(f"{rel}: runs_ground is absent or empty")

    set_digest = SET_DIGEST_PREFIX + hashlib.sha256("".join(manifest).encode("utf-8")).hexdigest()
    if section.get("set_digest") != set_digest:
        findings.append(
            f"section {section.get('name', '?')}: set_digest recorded {section.get('set_digest')!r}, recomputed {set_digest!r}"
        )
    if section.get("unparseable_candidate_files") != unparseable:
        findings.append(
            f"section {section.get('name', '?')}: unparseable_candidate_files recorded "
            f"{section.get('unparseable_candidate_files')!r}, recomputed {unparseable}"
        )
    recorded_sites = set()
    for site in section.get("site", []):
        recorded_sites.add((site.get("path"), site.get("line")))
        if (
            site.get("runs") != SITE_RUNS
            or not isinstance(site.get("runs_ground"), str)
            or not site["runs_ground"].strip()
        ):
            findings.append(f"{site.get('path')}:{site.get('line')}: site runs must be {SITE_RUNS} with a runs_ground")
    for path, line in sorted(sites - recorded_sites):
        findings.append(f"{path}:{line}: stop-marker site not in the record")
    for path, line in sorted(recorded_sites - sites, key=str):
        findings.append(f"{path}:{line}: recorded stop-marker site not found")
    return findings, {"files": len(rels), "unparseable": unparseable, "sites": len(sites)}


def _duplicate_candidate_findings(sections: list[dict]) -> list[str]:
    """Name each candidate file name that occurs in two sections.

    A key is `{file}:{ranges}` and names no section, so a file name in two sections would make a
    key ambiguous; `extent.section_of` resolves a file to the one section that lists it.
    """
    first_seen: dict[str, int] = {}
    findings = []
    for index, section in enumerate(sections):
        for entry in section.get("file", []):
            path = entry.get("path")
            if not isinstance(path, str) or not _is_candidate(path):
                continue
            if path in first_seen and first_seen[path] != index:
                a, b = sections[first_seen[path]].get("name", "?"), section.get("name", "?")
                findings.append(f"candidate file {path} occurs in sections {a} and {b}")
            first_seen.setdefault(path, index)
    return findings


def _check(root: Path) -> tuple[list[str], list[dict]]:
    """Read the record under `root` and return every finding plus per-section figures."""
    path = root / RECORD_NAME
    if not path.is_file():
        return [f"{RECORD_NAME}: absent"], []
    try:
        record = tomllib.loads(path.read_text(encoding="utf-8"))
    except tomllib.TOMLDecodeError as exc:
        return [f"{RECORD_NAME}: not valid TOML ({exc})"], []
    findings = []
    if record.get("rule") != RECORD_RULE:
        findings.append(f"{RECORD_NAME}: rule {record.get('rule')!r} is not {RECORD_RULE!r}")
    sections = record.get("section", [])
    if not sections:
        findings.append(f"{RECORD_NAME}: no [[section]]")
    figures = []
    try:
        for section in sections:
            section_findings, section_figures = _section_findings(root, section)
            findings.extend(section_findings)
            figures.append(section_figures)
    except PreservedCommitAbsentError as exc:
        findings.append(str(exc))
        return findings, figures
    findings.extend(_duplicate_candidate_findings(sections))
    return findings, figures


def record_findings(root: Path = REPO_ROOT) -> list[str]:
    """Return every disagreement between the corpus record and the tracked files; empty on pass."""
    return _check(root)[0]


def require_record(root: Path = REPO_ROOT) -> None:
    """Skip the calling test as not measured when the corpus record check fails.

    A check below the record in the chain calls this first. It skips rather than
    fails, because the cause is the record and is already reported, by name, by the
    record's own test.
    """
    findings = record_findings(root)
    if findings:
        import pytest

        pytest.skip(f"{NOT_MEASURED} ({len(findings)} finding(s))")


def main(root: Path = REPO_ROOT) -> int:
    """Print one summary line; return 0 when the record matches, 1 otherwise."""
    findings, figures = _check(root)
    if findings:
        print(f"corpus record: {len(findings)} finding(s)")
        for finding in findings:
            print(f"  {finding}", file=sys.stderr)
        return 1
    print(
        f"corpus record: {len(figures)} section, {sum(f['files'] for f in figures)} files, "
        f"{sum(f['unparseable'] for f in figures)} unparseable candidate files, "
        f"{sum(f['sites'] for f in figures)} stop-marker sites; derived fields match"
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
