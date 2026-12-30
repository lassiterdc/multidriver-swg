"""Tests of the worked example's deposit step: the shipped manifest, and a deposit served from local files.

The step exists so a reader can run the example on real inputs instead of the synthetic fixture, and its
three outcomes are the whole of what it can say: the manifest records nothing, a file's bytes are not the
bytes the manifest names, or a URL delivers nothing. Each is driven here over `file://` URLs, which is the
deposit's own code with the network taken out rather than a stand-in for it: the same `urlopen`, the same
digest comparison, the same cache and the same two commands the step runs.

The deposit that matches runs the example in `committed_copy`'s copy, over the copy's own script, because
the run's gate compares the commit and the cleanliness of the checkout that holds the running package.

Every test here is NEW CAPABILITY: the step is new, so a regression bar has nothing to be red on. Each
docstring names the plausible wrong step this test is red under, the consequence that makes the property
required, and the production change that makes the test fail.
"""

from __future__ import annotations

import hashlib
import os
import subprocess
import sys
from pathlib import Path

import pytest

from tests.workflow.conftest import ToolkitCopy, committed_copy

REPO_ROOT = Path(__file__).resolve().parents[2]
EXAMPLE = Path("examples") / "worked_example"
FETCH = EXAMPLE / "fetch_deposit.py"
RECORD = Path("run") / "end_of_run" / "record"
DEPOSIT = Path("projects") / "example" / "deposit"


@pytest.fixture
def toolkit(tmp_path: Path) -> ToolkitCopy:
    """A committed copy of the working toolkit, holding the example and its deposit step."""
    return committed_copy(tmp_path / "toolkit")


def _environment(toolkit: ToolkitCopy, tmp_path: Path) -> dict[str, str]:
    """The child environment the copy's example needs: the copy's `src` first, and a cache under the test."""
    environment = dict(os.environ)
    environment["PYTHONPATH"] = str(toolkit.root / "src")
    environment["XDG_CACHE_HOME"] = str(tmp_path / "cache")
    return environment


def _fetch(
    toolkit: ToolkitCopy,
    destination: Path,
    tmp_path: Path,
    *,
    manifest: Path | None = None,
    cache: Path | None = None,
) -> subprocess.CompletedProcess[str]:
    """Run the copy's own deposit step, over `manifest` when one is given."""
    command = [sys.executable, str(FETCH), str(destination)]
    if manifest is not None:
        command += ["--manifest", str(manifest)]
    if cache is not None:
        command += ["--cache", str(cache)]
    return subprocess.run(
        command,
        cwd=toolkit.root,
        env=_environment(toolkit, tmp_path),
        capture_output=True,
        text=True,
        timeout=2400,
    )


def _digest(path: Path) -> str:
    """The sha256 of `path`'s bytes."""
    return hashlib.sha256(path.read_bytes()).hexdigest()


def _write_deposit(directory: Path, files: list[tuple[str, Path, str]]) -> Path:
    """Write a manifest over `files`, each a (name, source path, digest) triple served as a `file://` URL."""
    lines = ['rule = "worked-example-deposit:1"', "", "[deposit]", 'doi = "10.5281/zenodo.test"', ""]
    for name, source, digest in files:
        lines += [
            "[[deposit.file]]",
            f'name = "{name}"',
            f'url = "{source.as_uri()}"',
            f'sha256 = "{digest}"',
            "",
        ]
    path = directory / "deposit.toml"
    path.write_text("\n".join(lines), encoding="utf-8")
    return path


def test_the_shipped_manifest_records_no_deposit_and_the_step_says_so(toolkit, tmp_path):
    """The shipped manifest makes the step print `No deposit is recorded`, exit 0, and write nothing.

    Class: NEW CAPABILITY -- the manifest's empty state.
    Why: the job that runs this step is on every push to `main` and no release exists yet, so a step
    that failed on the shipped manifest would make that job red for a deposit nobody has published, and
    a step that prepared the destination anyway would do work its record does not describe.
    What kills it: a step that treats an absent `[deposit]` table as an error, and one that runs the
    example regardless of what the manifest records.
    """
    destination = tmp_path / "example"

    completed = _fetch(toolkit, destination, tmp_path)

    assert completed.returncode == 0, completed.stderr
    assert completed.stdout.strip() == "No deposit is recorded"
    assert not destination.exists()


def test_a_deposit_whose_digests_match_is_cached_placed_and_run(toolkit, tmp_path):
    """Matching digests are cached under their digest, placed beside the project, and the example runs.

    Class: NEW CAPABILITY -- the deposit that resolves.
    Why: the deposit's whole purpose is that a reader and a run use the same bytes, so the step has to
    keep the verified bytes where a second fetch finds them, put them where the run reads them, and then
    run the example rather than stopping at a download.
    What kills it: a cache keyed on a name rather than a digest, a placement outside the project
    directory, and a step that prints what it placed without running the example.
    """
    source = tmp_path / "source"
    source.mkdir()
    first = source / "observed_rainfall.csv"
    second = source / "observed_water_level.csv"
    first.write_text("time,rain_mean\n2015-06-01 00:00:00,1.0\n", encoding="utf-8")
    second.write_text("date_time,waterlevel_ft\n2015-06-01 00:00:00,2.0\n", encoding="utf-8")
    manifest = _write_deposit(
        tmp_path,
        [("observed_rainfall.csv", first, _digest(first)), ("observed_water_level.csv", second, _digest(second))],
    )
    cache = tmp_path / "deposit-cache"
    destination = tmp_path / "example"

    completed = _fetch(toolkit, destination, tmp_path, manifest=manifest, cache=cache)

    assert completed.returncode == 0, completed.stdout + completed.stderr
    assert "deposit: 10.5281/zenodo.test" in completed.stdout
    for name, file in (("observed_rainfall.csv", first), ("observed_water_level.csv", second)):
        cached = cache / _digest(file) / name
        assert cached.read_bytes() == file.read_bytes()
        assert (destination / DEPOSIT / name).read_bytes() == file.read_bytes()
        assert f"placed: {name}" in completed.stdout
    assert (destination / RECORD / "provenance.json").is_file()


def test_a_deposit_file_whose_digest_disagrees_is_refused(toolkit, tmp_path):
    """One file whose bytes do not hash to the recorded digest refuses the whole deposit, naming the file.

    Class: NEW CAPABILITY -- the digest refusal.
    Why: a file placed under a digest it does not hash to would make every later run of the example
    silently different from the release it cites, which is the one thing the deposit exists to prevent.
    What kills it: a comparison against a file's size or name, a refusal that places the other files
    first, and a message that does not name the file.
    """
    source = tmp_path / "source"
    source.mkdir()
    good = source / "observed_rainfall.csv"
    good.write_text("time,rain_mean\n2015-06-01 00:00:00,1.0\n", encoding="utf-8")
    manifest = _write_deposit(tmp_path, [("observed_rainfall.csv", good, "0" * 64)])
    cache = tmp_path / "deposit-cache"
    destination = tmp_path / "example"

    completed = _fetch(toolkit, destination, tmp_path, manifest=manifest, cache=cache)

    assert completed.returncode == 2
    assert "refused:" in completed.stderr
    assert "observed_rainfall.csv" in completed.stderr
    assert not any(cache.rglob("observed_rainfall.csv"))
    assert not (destination / DEPOSIT).exists()


def test_a_deposit_file_the_url_does_not_deliver_is_labelled_unreachable(toolkit, tmp_path):
    """A URL that delivers nothing is labelled `deposit unreachable`, naming the file, and nothing is placed.

    Class: NEW CAPABILITY -- the unreachable deposit.
    Why: a reader whose release has moved or whose network is closed needs the sentence that says so,
    because a refusal reading like a digest mismatch would send them to re-check bytes that never
    arrived.
    What kills it: a message that reports the missing file as a digest mismatch, a bare traceback, and a
    step that places the files it did fetch.
    """
    absent = tmp_path / "source" / "not-there.csv"
    manifest = _write_deposit(tmp_path, [("not-there.csv", absent, "0" * 64)])
    destination = tmp_path / "example"

    completed = _fetch(toolkit, destination, tmp_path, manifest=manifest, cache=tmp_path / "deposit-cache")

    assert completed.returncode == 2
    assert "deposit unreachable:" in completed.stderr
    assert "not-there.csv" in completed.stderr
    assert not (destination / DEPOSIT).exists()


def test_a_deposit_recorded_with_no_file_is_refused(toolkit, tmp_path):
    """A `[deposit]` table holding no file is refused, so an edit that records nothing is not read as empty.

    Class: NEW CAPABILITY -- the manifest's incomplete state.
    Why: the shipped manifest records no deposit at all, and a reader who adds the table and not yet a
    file would otherwise get `No deposit is recorded` over the edit they just made.
    What kills it: a loader that reads an empty file list as the absent table.
    """
    manifest = tmp_path / "deposit.toml"
    manifest.write_text('rule = "worked-example-deposit:1"\n\n[deposit]\ndoi = "10.5281/zenodo.test"\n', "utf-8")

    completed = _fetch(toolkit, tmp_path / "example", tmp_path, manifest=manifest)

    assert completed.returncode == 2
    assert "refused:" in completed.stderr
    assert "records no file" in completed.stderr
