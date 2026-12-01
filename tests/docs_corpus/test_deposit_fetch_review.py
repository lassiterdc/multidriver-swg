"""Tests of the worked example's deposit step, run in this process over `file://` URLs and a closed port.

The tests beside the step run it as a script inside a committed copy of the toolkit. These tests hold the
parts of its behaviour that need no copy and no run: what the shipped manifest says, which manifest edits
are refused, how the cache answers a second fetch and a damaged entry, which order the step fetches,
places and runs in, and what the job that runs the step is triggered by. The step's last stage, the run
of the example, is replaced by a recorder wherever a test only needs to know that it was reached.
"""

from __future__ import annotations

import hashlib
import importlib.util
import socket
import sys
import tomllib
from pathlib import Path

import pytest
import yaml

REPOSITORY = Path(__file__).resolve().parents[2]
FETCH_PATH = REPOSITORY / "examples" / "worked_example" / "fetch_deposit.py"
WORKFLOW = REPOSITORY / ".github" / "workflows" / "worked-example-deposit.yml"
CORPUS_WORKFLOW = REPOSITORY / ".github" / "workflows" / "docs-corpus.yml"


def _step():
    """The deposit step, loaded from its path because `examples/` is a tree no install provides."""
    spec = importlib.util.spec_from_file_location("review_worked_example_fetch", FETCH_PATH)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


STEP = _step()


def _digest(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _served(directory: Path, name: str, data: bytes) -> tuple[Path, str]:
    """A file `name` holding `data` under `directory`, and the digest it hashes to."""
    directory.mkdir(parents=True, exist_ok=True)
    path = directory / name
    path.write_bytes(data)
    return path, _digest(data)


def _manifest(directory: Path, entries: list[tuple[str, str, str]], *, doi: str = "10.5281/zenodo.test") -> Path:
    """A manifest recording `entries`, each a (name, url, digest) triple."""
    lines = ['rule = "worked-example-deposit:1"', "", "[deposit]", f'doi = "{doi}"', ""]
    for name, url, digest in entries:
        lines += ["[[deposit.file]]", f'name = "{name}"', f'url = "{url}"', f'sha256 = "{digest}"', ""]
    path = directory / "deposit.toml"
    path.write_text("\n".join(lines), encoding="utf-8")
    return path


@pytest.fixture
def no_run(monkeypatch):
    """Replace the step's run of the example with a recorder of the placements it was asked to run on."""
    reached = []
    monkeypatch.setattr(STEP, "run_example", lambda destination, placed: reached.append((destination, list(placed))))
    return reached


def test_the_shipped_manifest_records_nothing_and_the_step_says_so_without_touching_the_destination(
    tmp_path, capsys, monkeypatch
):
    """The committed manifest holds the rule and no deposit, and the step prints one sentence and exits 0.

    Why: the job that runs the step has nothing to fetch until a deposit is recorded, and it must say so
    and pass; a step that prepared the destination or reached for the network would fail that job.
    What kills it: a manifest that carries a `[deposit]` table, a step that runs the example on nothing,
    and one that creates the destination before it reads the manifest.
    """
    monkeypatch.setattr(STEP, "fetch", lambda *_: pytest.fail("the step fetched with no deposit recorded"))
    monkeypatch.setattr(STEP, "run_example", lambda *_: pytest.fail("the step ran with no deposit recorded"))
    destination = tmp_path / "example"

    code = STEP.main([str(destination)])

    assert tomllib.loads(STEP.MANIFEST.read_text(encoding="utf-8")) == {"rule": "worked-example-deposit:1"}
    assert STEP.load_manifest(STEP.MANIFEST) is None
    assert code == 0
    assert capsys.readouterr().out.strip() == "No deposit is recorded"
    assert not destination.exists()


@pytest.mark.parametrize(
    ("document", "named"),
    [
        ('rule = "worked-example-deposit:2"\n', "rule"),
        (
            'rule = "worked-example-deposit:1"\n[deposit]\n[[deposit.file]]\nname = "a.csv"\nurl = "file:///a"\n'
            f'sha256 = "{"0" * 64}"\n',
            "doi",
        ),
        (
            'rule = "worked-example-deposit:1"\n[deposit]\ndoi = "10.1/x"\n[[deposit.file]]\nname = "a.csv"\n'
            f'sha256 = "{"0" * 64}"\n',
            "url",
        ),
        (
            'rule = "worked-example-deposit:1"\n[deposit]\ndoi = "10.1/x"\n[[deposit.file]]\nurl = "file:///a"\n'
            f'sha256 = "{"0" * 64}"\n',
            "name",
        ),
        (
            'rule = "worked-example-deposit:1"\n[deposit]\ndoi = "10.1/x"\n[[deposit.file]]\nname = "a.csv"\n'
            f'url = "file:///a"\nsha256 = "{"A" * 64}"\n',
            "sha256",
        ),
        (
            'rule = "worked-example-deposit:1"\n[deposit]\ndoi = "10.1/x"\n[[deposit.file]]\nname = "a.csv"\n'
            'url = "file:///a"\nsha256 = "abc"\n',
            "sha256",
        ),
        ("not toml [", "could not be read"),
    ],
)
def test_an_edited_manifest_that_is_not_a_complete_deposit_is_refused_naming_what_is_wrong(tmp_path, document, named):
    """A manifest with the wrong rule, a missing field, a malformed digest or broken syntax is refused.

    Why: the manifest is the one file a reader edits to record a deposit, and an edit that reads as
    "nothing recorded" or as a deposit with a hole in it would fail later, far from the edit.
    What kills it: a loader that skips the rule, one that accepts an entry with no URL, a digest check
    that admits upper case or a short value, and a refusal that does not begin `refused:`.
    """
    manifest = tmp_path / "deposit.toml"
    manifest.write_text(document, encoding="utf-8")

    with pytest.raises(STEP.DepositError) as raised:
        STEP.load_manifest(manifest)

    assert str(raised.value).startswith("refused:")
    assert named in str(raised.value)


def test_a_second_fetch_of_the_same_digest_reads_the_cache_and_does_not_download_again(tmp_path):
    """Once a file is cached under its digest, a fetch succeeds with the source gone and returns the cached path.

    Why: the cache is what lets a reader repeat the step after a failed run without downloading the
    deposit again, and it is keyed on the digest so that two releases never share a directory.
    What kills it: a fetch that downloads on every call, and a cache path that does not carry the digest.
    """
    source, digest = _served(tmp_path / "source", "table.csv", b"time,value\n0,1\n")
    entry = STEP.DepositFile(name="table.csv", url=source.as_uri(), sha256=digest)
    cache = tmp_path / "cache"

    first = STEP.fetch(entry, cache)
    source.unlink()
    second = STEP.fetch(entry, cache)

    assert first == second == cache / digest / "table.csv"
    assert second.read_bytes() == b"time,value\n0,1\n"


def test_a_cached_file_whose_bytes_no_longer_match_its_digest_is_downloaded_again(tmp_path):
    """A damaged cache entry is replaced from the URL, and the bytes returned hash to the recorded digest.

    Why: the digest names the directory, so bytes that do not hash to it must never be returned as the
    deposit's, whatever damaged them.
    What kills it: a cache that trusts a file because its path exists.
    """
    source, digest = _served(tmp_path / "source", "table.csv", b"time,value\n0,1\n")
    entry = STEP.DepositFile(name="table.csv", url=source.as_uri(), sha256=digest)
    cache = tmp_path / "cache"
    (cache / digest).mkdir(parents=True)
    (cache / digest / "table.csv").write_bytes(b"damaged")

    result = STEP.fetch(entry, cache)

    assert result.read_bytes() == b"time,value\n0,1\n"
    assert _digest(result.read_bytes()) == digest


def test_a_download_that_hashes_elsewhere_is_refused_naming_the_file_and_both_digests_and_leaves_no_cache_entry(
    tmp_path,
):
    """A mismatch names the file, the digest it hashed to and the digest the manifest records, and keeps nothing.

    Why: the reader needs both values to tell a moved release from a wrong manifest, and a kept file
    under the recorded digest would be served by the next fetch as if it matched.
    What kills it: a refusal that names only the file, and a cache entry left behind.
    """
    source, actual = _served(tmp_path / "source", "table.csv", b"time,value\n0,1\n")
    recorded = "1" * 64
    entry = STEP.DepositFile(name="table.csv", url=source.as_uri(), sha256=recorded)
    cache = tmp_path / "cache"

    with pytest.raises(STEP.DepositDigestError) as raised:
        STEP.fetch(entry, cache)

    message = str(raised.value)
    assert message.startswith("refused:")
    assert "table.csv" in message and actual in message and recorded in message
    assert not any(path.is_file() for path in cache.rglob("*"))


def test_a_closed_port_is_labelled_unreachable_and_is_not_a_digest_refusal(tmp_path):
    """A URL no server answers is `deposit unreachable`, naming the file, and keeps no cache entry.

    Why: a network that is closed or a release that moved must not read as a digest mismatch, which
    would send the reader to check bytes that never arrived.
    What kills it: a handler that catches only the local-file error, and a refusal under the digest class.
    """
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        port = probe.getsockname()[1]
    entry = STEP.DepositFile(name="table.csv", url=f"http://127.0.0.1:{port}/table.csv", sha256="2" * 64)
    cache = tmp_path / "cache"

    with pytest.raises(STEP.DepositUnreachableError) as raised:
        STEP.fetch(entry, cache)

    assert str(raised.value).startswith("deposit unreachable:")
    assert "table.csv" in str(raised.value)
    assert not isinstance(raised.value, STEP.DepositDigestError)
    assert not any(path.is_file() for path in cache.rglob("*"))


def test_one_refused_file_stops_the_step_before_anything_is_placed_or_run(tmp_path, capsys, no_run):
    """With a matching file first and a mismatching file second, nothing is placed and the example is not run.

    Why: the deposit's purpose is that a reader and a run use the same bytes, so a half-verified deposit
    must not reach the run, and the first file's success must not be announced as placed.
    What kills it: a loop that places each file as it is verified.
    """
    good, good_digest = _served(tmp_path / "source", "good.csv", b"a,b\n1,2\n")
    bad, _ = _served(tmp_path / "source", "bad.csv", b"a,b\n3,4\n")
    manifest = _manifest(
        tmp_path,
        [("good.csv", good.as_uri(), good_digest), ("bad.csv", bad.as_uri(), "3" * 64)],
    )

    code = STEP.main([str(tmp_path / "example"), "--manifest", str(manifest), "--cache", str(tmp_path / "cache")])

    captured = capsys.readouterr()
    assert code == 2
    assert "bad.csv" in captured.err
    assert "placed:" not in captured.out
    assert no_run == []
    assert not (tmp_path / "example").exists()


def test_a_matching_deposit_reaches_the_run_with_its_verified_files_in_manifest_order(tmp_path, capsys, no_run):
    """Every file is fetched and verified, and the run is handed the cached files in the order the manifest lists them.

    Why: the run is the last stage of the step, and it must be handed the verified cache paths and
    never the URLs, so that what runs is what the digests name.
    What kills it: a run handed the sources, a reordering of the entries, and a destination left relative.
    """
    first, first_digest = _served(tmp_path / "source", "b.csv", b"x\n1\n")
    second, second_digest = _served(tmp_path / "source", "a.csv", b"x\n2\n")
    manifest = _manifest(
        tmp_path,
        [("b.csv", first.as_uri(), first_digest), ("a.csv", second.as_uri(), second_digest)],
    )
    cache = tmp_path / "cache"

    code = STEP.main(["relative-destination", "--manifest", str(manifest), "--cache", str(cache)])

    assert code == 0, capsys.readouterr().err
    ((destination, placed),) = no_run
    assert destination.is_absolute() and destination.name == "relative-destination"
    assert [(entry.name, path) for entry, path in placed] == [
        ("b.csv", cache / first_digest / "b.csv"),
        ("a.csv", cache / second_digest / "a.csv"),
    ]
    assert "deposit: 10.5281/zenodo.test" in capsys.readouterr().out


def test_the_example_is_run_by_the_two_commands_a_reader_types_with_the_deposit_already_placed(tmp_path, monkeypatch):
    """The setup step runs first, the verified files are in place when the workflow command starts, and nothing else runs.

    Why: the step promises to run the example by the same two commands a reader types, so a different
    command or a run that starts before the files are placed is not the run the reader can repeat.
    What kills it: a third command, a swapped order, and files copied after the run.
    """
    source, digest = _served(tmp_path / "source", "table.csv", b"x\n1\n")
    entry = STEP.DepositFile(name="table.csv", url=source.as_uri(), sha256=digest)
    cached = STEP.fetch(entry, tmp_path / "cache")
    destination = tmp_path / "example"
    commands = []
    seen_at_run = []

    def record(command):
        commands.append(list(command))
        placed = destination / STEP.DEPOSIT_DIRECTORY / "table.csv"
        seen_at_run.append(placed.read_bytes() if placed.exists() else None)

    monkeypatch.setattr(STEP, "_run", record)

    STEP.run_example(destination, [(entry, cached)])

    assert commands == [
        [sys.executable, str(STEP.SETUP), str(destination)],
        [sys.executable, "-m", "multidriver_swg.workflow", str(destination / "config" / "run.toml")],
    ]
    assert seen_at_run[1] == b"x\n1\n"


def test_the_job_runs_on_a_push_to_main_and_a_manual_dispatch_only_and_names_the_step():
    """The workflow is one job, triggered by a push to `main` and a dispatch and by nothing else, running the step outside the clone.

    Why: no repository rule requires the job, so it must not run on a branch push or a pull request
    where a failure would sit beside work it has nothing to do with, and it must hand the step a
    destination outside the checkout because the step refuses one inside it.
    What kills it: a branch glob, a pull-request or schedule trigger, a second job, and a destination
    beneath the workspace.
    """
    workflow = yaml.safe_load(WORKFLOW.read_text(encoding="utf-8"))

    triggers = workflow[True] if True in workflow else workflow["on"]
    assert set(triggers) == {"push", "workflow_dispatch"}
    assert triggers["push"] == {"branches": ["main"]}
    assert workflow["permissions"] == {"contents": "read"}
    assert list(workflow["jobs"]) == ["worked-example-deposit"]
    commands = [step["run"] for step in workflow["jobs"]["worked-example-deposit"]["steps"] if "run" in step]
    assert commands[-1].startswith("python examples/worked_example/fetch_deposit.py ")
    assert '"$RUNNER_TEMP/' in commands[-1]
    assert "continue-on-error" not in workflow["jobs"]["worked-example-deposit"]


def test_the_job_installs_the_toolkit_by_the_line_the_documentation_corpus_job_uses():
    """The install step is the corpus job's install step, so one lock and one test group serve both jobs.

    Why: a second install line is a second statement of the lock that the pin tests of the other jobs
    do not read, and it drifts from them unnoticed.
    What kills it: an install line that drops `--require-hashes`, the editable install or the test group.
    """
    deposit = yaml.safe_load(WORKFLOW.read_text(encoding="utf-8"))["jobs"]["worked-example-deposit"]["steps"]
    corpus = yaml.safe_load(CORPUS_WORKFLOW.read_text(encoding="utf-8"))["jobs"]["docs-corpus"]["steps"]

    install = "Install the toolkit and the test runner"
    assert [step["run"] for step in deposit if step.get("name") == install] == [
        step["run"] for step in corpus if step.get("name") == install
    ]
