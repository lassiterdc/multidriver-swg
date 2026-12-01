#!/usr/bin/env python3
"""Fetch the worked example's deposit and run the example on it.

    python examples/worked_example/fetch_deposit.py {destination}

The example ships a synthetic fixture, which is enough to watch a run finish and not enough to study a
result. A deposit records a release of the inputs with a version DOI, a URL and a sha256 per file, and
this step turns that record into the inputs a run reads: it downloads each file into a cache keyed on the
digest, holds every download to that digest, places the verified bytes beneath the destination's project
directory, and then runs the example by the same two commands a reader types — the setup step, and the
command over the configuration it wrote.

Three outcomes are distinct and each names what it is:

    No deposit is recorded            the manifest holds no `[deposit]` table, and the step exits 0
    refused: {file} ...               a download that does not hash to the digest the manifest records
    deposit unreachable: {file} ...   a file the URL does not deliver at all

The cache is `{XDG_CACHE_HOME:-~/.cache}/multidriver-swg/worked-example-deposit/{sha256}/{name}`, so a
second fetch of the same release reads the verified bytes back instead of downloading them again, and a
digest is never the name of a directory holding bytes that do not hash to it.
"""

from __future__ import annotations

import argparse
import hashlib
import os
import re
import shutil
import subprocess
import sys
import tomllib
import urllib.error
import urllib.request
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Final

DEPOSIT_RULE: Final = "worked-example-deposit:1"

# The manifest beside this file. A reader edits this one; a test points the step at another, which is how
# a `file://` deposit is driven without a network.
MANIFEST: Final = Path(__file__).resolve().with_name("deposit.toml")

# The two commands that run the example, in the order a reader types them.
SETUP: Final = Path(__file__).resolve().with_name("setup.py")
CONFIGURATION: Final = Path("config") / "run.toml"
PROJECT_DIRECTORY: Final = Path("projects") / "example"
DEPOSIT_DIRECTORY: Final = PROJECT_DIRECTORY / "deposit"

CACHE_COMPONENTS: Final = ("multidriver-swg", "worked-example-deposit")

_DIGEST_PATTERN = re.compile(r"[0-9a-f]{64}")


class DepositError(Exception):
    """A manifest, a download or a run this step cannot carry out, with the sentence a reader needs."""


class DepositUnreachableError(DepositError):
    """A file whose URL did not deliver it, labelled as the manifest's unreachable deposit."""


class DepositDigestError(DepositError):
    """A download whose bytes do not hash to the digest the manifest records for it."""


@dataclass(frozen=True)
class DepositFile:
    """One file the deposit holds: its name, the URL it is served at, and the digest it must hash to."""

    name: str
    url: str
    sha256: str


@dataclass(frozen=True)
class Deposit:
    """One recorded deposit: the version DOI a reader cites, and the files it holds."""

    doi: str
    files: tuple[DepositFile, ...]


def digest_of(path: Path) -> str:
    """The sha256 of `path`'s bytes, in lower-case hexadecimal."""
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def _required_text(table: dict, key: str, what: str) -> str:
    """`table[key]` as non-empty text, refused naming `what` when it is absent or another kind."""
    value = table.get(key)
    if not isinstance(value, str) or not value.strip():
        raise DepositError(f"refused: {what} has no {key}: a deposit records one for every entry it holds")
    return value


def _deposit_file(entry: object) -> DepositFile:
    """One `[[deposit.file]]` entry, refused unless it carries a name, a URL and a sha256-shaped digest."""
    if not isinstance(entry, dict):
        raise DepositError("refused: a [[deposit.file]] entry is a table, not a bare value")
    name = _required_text(entry, "name", "a [[deposit.file]] entry")
    url = _required_text(entry, "url", f"the entry {name!r}")
    sha256 = _required_text(entry, "sha256", f"the entry {name!r}")
    if not _DIGEST_PATTERN.fullmatch(sha256):
        raise DepositError(
            f"refused: the entry {name!r} records sha256 {sha256!r}: a digest is exactly sixty-four "
            "lower-case hexadecimal characters, and a value of another shape names no bytes to verify"
        )
    return DepositFile(name=name, url=url, sha256=sha256)


def load_manifest(path: Path) -> Deposit | None:
    """The deposit `path` records, or `None` when it records none.

    A manifest with no `[deposit]` table is the shipped state and not a defect: the release does not exist
    yet, so the step has nothing to fetch. A `[deposit]` table that exists and is incomplete IS a defect,
    because a reader who edited the manifest meant to record a deposit and would otherwise get a silent
    "no deposit" over the edit they just made.
    """
    document_path = Path(path)
    try:
        document = tomllib.loads(document_path.read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError, tomllib.TOMLDecodeError) as error:
        raise DepositError(f"refused: the manifest {document_path} could not be read: {error}") from error
    rule = document.get("rule")
    if rule != DEPOSIT_RULE:
        raise DepositError(
            f"refused: the manifest {document_path} declares rule {rule!r}, and a deposit manifest must "
            f"declare rule = {DEPOSIT_RULE!r} so a later grammar change is loud rather than silent"
        )
    table = document.get("deposit")
    if table is None:
        return None
    if not isinstance(table, dict):
        raise DepositError("refused: [deposit] is a table")
    entries = table.get("file", [])
    if not isinstance(entries, list) or not entries:
        raise DepositError("refused: [deposit] records no file, so there is nothing for the example to run on")
    return Deposit(
        doi=_required_text(table, "doi", "the [deposit] table"),
        files=tuple(_deposit_file(entry) for entry in entries),
    )


def cache_root(argument: str | None) -> Path:
    """The cache directory: the argument when given, and the user's cache directory otherwise."""
    if argument is not None:
        return Path(argument).expanduser()
    base = Path(os.environ.get("XDG_CACHE_HOME") or Path.home() / ".cache")
    return base.joinpath(*CACHE_COMPONENTS)


def fetch(entry: DepositFile, cache: Path) -> Path:
    """The verified bytes of `entry`, downloaded into `cache` unless they are already there.

    The cache path carries the digest, so bytes that do not hash to it are never kept: a cached file whose
    digest disagrees is downloaded again, and a fresh download that disagrees is refused and removed.
    """
    cached = cache / entry.sha256 / entry.name
    if cached.is_file() and digest_of(cached) == entry.sha256:
        return cached
    cached.parent.mkdir(parents=True, exist_ok=True)
    try:
        with urllib.request.urlopen(entry.url) as response, cached.open("wb") as handle:
            shutil.copyfileobj(response, handle)
    except (urllib.error.URLError, OSError, ValueError) as error:
        cached.unlink(missing_ok=True)
        raise DepositUnreachableError(
            f"deposit unreachable: {entry.name} at {entry.url} ({error}): the URL delivered no bytes, so the "
            "example cannot run on this deposit"
        ) from error
    if digest_of(cached) != entry.sha256:
        actual = digest_of(cached)
        cached.unlink()
        raise DepositDigestError(
            f"refused: the download for {entry.name} hashes to {actual} and the manifest records "
            f"{entry.sha256}: the deposit's purpose is that a reader and a run use the same bytes"
        )
    return cached


def _run(command: Sequence[str]) -> None:
    """Run one of the example's commands, refusing with its own output when it does not exit 0."""
    completed = subprocess.run(list(command), capture_output=True, text=True, check=False)
    if completed.returncode != 0:
        raise DepositError(
            f"refused: the example did not run on the deposit: `{' '.join(command)}` exited "
            f"{completed.returncode}\n{completed.stdout}{completed.stderr}"
        )
    print(completed.stdout, end="")


def run_example(destination: Path, placed: Sequence[tuple[DepositFile, Path]]) -> None:
    """Set the example up, place the verified files beside its project, and run it."""
    _run([sys.executable, str(SETUP), str(destination)])
    deposit_directory = destination / DEPOSIT_DIRECTORY
    deposit_directory.mkdir(parents=True, exist_ok=True)
    for entry, source in placed:
        shutil.copyfile(source, deposit_directory / entry.name)
    _run([sys.executable, "-m", "multidriver_swg.workflow", str(destination / CONFIGURATION)])


def _parse_arguments(argv: list[str] | None) -> argparse.Namespace:
    """The destination to prepare, the manifest to read and the cache to fetch into."""
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("destination", help="the directory to prepare and run the example in")
    parser.add_argument("--manifest", default=str(MANIFEST), help="the deposit manifest to read")
    parser.add_argument("--cache", default=None, help="the cache directory to fetch into")
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    """Fetch the deposit and run the example on it, or print the one outcome the manifest decides."""
    arguments = _parse_arguments(argv)
    try:
        deposit = load_manifest(Path(arguments.manifest))
        if deposit is None:
            print("No deposit is recorded")
            return 0
        print(f"deposit: {deposit.doi}")
        cache = cache_root(arguments.cache)
        placed = [(entry, fetch(entry, cache)) for entry in deposit.files]
        destination = Path(arguments.destination).expanduser().resolve()
        for entry, path in placed:
            print(f"placed: {entry.name} -> {path}")
        run_example(destination, placed)
    except DepositError as error:
        print(str(error), file=sys.stderr)
        return 2
    return 0


if __name__ == "__main__":
    sys.exit(main())
