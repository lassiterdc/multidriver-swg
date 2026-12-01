"""Reviewer checks on the release redirects: each pins a way the redirect could aim at the wrong bytes.

The tests in `test_release_redirects.py` run a page's two commands with their controls. These add what those leave open:
a control whose refusal could come from somewhere other than the mirror, a checkout whose commit
under test sits on no branch, an export that read the working directory, and an environment that
leaked into or out of the process it was laid over.
"""

from __future__ import annotations

import subprocess
from pathlib import Path

from tests.docs_corpus import release_redirects
from tests.docs_corpus.release_redirects import UPSTREAM, Redirects

REPOSITORY = Path(__file__).resolve().parents[2]

IDENTITY = ("-c", "user.name=reviewer", "-c", "user.email=reviewer@example.invalid")


def _git(*arguments: str, cwd: Path, environment: dict[str, str] | None = None) -> str:
    completed = subprocess.run(
        ["git", *arguments], cwd=cwd, capture_output=True, text=True, check=False, env=environment
    )
    assert completed.returncode == 0, completed.stderr
    return completed.stdout.strip()


def _small_repository(root: Path) -> tuple[Path, str]:
    """A repository with one commit holding `payload.txt`, returned with that commit."""
    root.mkdir()
    _git("init", "--quiet", "--initial-branch", "main", cwd=root)
    (root / "payload.txt").write_text("committed\n", encoding="utf-8")
    _git("add", "payload.txt", cwd=root)
    _git(*IDENTITY, "commit", "--quiet", "-m", "one", cwd=root)
    return root, _git("rev-parse", "HEAD", cwd=root)


def test_the_published_address_is_the_one_the_site_names() -> None:
    """The rewrite is written against the address a page quotes, which the site configuration states.

    Red when the two drift: a clone of the address a page names would then reach the network
    instead of the mirror, while the redirect's own tests still pass against the constant.
    """
    with (REPOSITORY / "mkdocs.yml").open(encoding="utf-8") as handle:
        text = handle.read()
    stated = [line.split(":", 1)[1].strip().strip("\"'") for line in text.splitlines() if line.startswith("repo_url:")]
    assert stated == [UPSTREAM]


def test_a_commit_on_no_branch_still_reaches_the_mirror(tmp_path: Path) -> None:
    """A checkout on a detached commit reachable from no branch is mirrored and tagged at that commit.

    A pull-request job checks out a merge commit with no branch of its own. Red under a mirror made
    by cloning branches alone, which would refuse to tag a commit its object store never received.
    """
    source, first = _small_repository(tmp_path / "source")
    (source / "payload.txt").write_text("second\n", encoding="utf-8")
    _git(*IDENTITY, "commit", "--quiet", "-am", "two", cwd=source)
    _git("checkout", "--quiet", "--detach", first, cwd=source)
    (source / "payload.txt").write_text("third\n", encoding="utf-8")
    _git(*IDENTITY, "commit", "--quiet", "-am", "three", cwd=source)
    detached = _git("rev-parse", "HEAD", cwd=source)
    _git("checkout", "--quiet", "main", cwd=source)
    _git("checkout", "--quiet", "--detach", detached, cwd=source)
    assert _git("for-each-ref", "--contains", detached, "refs/heads", cwd=source) == ""

    mirror = tmp_path / "mirror.git"
    commit = release_redirects.make_mirror(source, mirror=mirror, version="9.9.9", tagged=True)

    assert commit == detached
    assert _git("rev-parse", "refs/tags/v9.9.9", cwd=mirror) == detached


def test_the_export_holds_the_committed_bytes_and_not_the_working_directory(tmp_path: Path) -> None:
    """An uncommitted edit and an untracked file are absent from the tree a build reads.

    Red under an export that copied the working directory, which would ship an uncommitted edit
    under the version a page names.
    """
    source, commit = _small_repository(tmp_path / "source")
    (source / "payload.txt").write_text("edited and not committed\n", encoding="utf-8")
    (source / "untracked.txt").write_text("never added\n", encoding="utf-8")

    destination = tmp_path / "export"
    destination.mkdir()
    release_redirects._export(source, commit, destination)

    assert (destination / "payload.txt").read_text(encoding="utf-8") == "committed\n"
    assert not (destination / "untracked.txt").exists()


def test_a_mirror_without_the_tag_still_serves_the_commit_so_the_control_refuses_for_the_tag(tmp_path: Path) -> None:
    """The untagged mirror is reached through the redirect and holds the commit; only the tag is missing.

    The clone-by-tag control fails a clone by tag and checks that the tag is named. That refusal also
    comes from an address that is not the mirror, so it proves the mirror is missing the tag only
    if the same redirect clones the mirror's commit when no tag is asked for.
    Red when the untagged mirror is empty, unreachable, or the rewrite aims somewhere else.
    """
    mirror = tmp_path / "untagged.git"
    commit = release_redirects.make_mirror(mirror=mirror, version="9.9.9", tagged=False)
    redirect = Redirects(dist=tmp_path, mirror=mirror, version="9.9.9", commit=commit)
    clone = tmp_path / "clone"
    completed = subprocess.run(
        ["git", "clone", UPSTREAM, str(clone)],
        capture_output=True,
        text=True,
        check=False,
        env=redirect.environment_beside(),
        timeout=600,
    )
    assert completed.returncode == 0, completed.stderr
    assert _git("rev-parse", "HEAD", cwd=clone) == commit
    assert _git("tag", "--list", cwd=clone) == ""


def test_the_environment_is_laid_over_a_copy_and_replaces_a_caller_redirect() -> None:
    """The base mapping is not mutated, and a caller's own redirect entries do not survive beside ours.

    Red under an overlay written into the process environment (every later command would carry
    the redirect) and under one that kept a caller's `PIP_FIND_LINKS` or `GIT_CONFIG_COUNT`.
    """
    redirect = Redirects(dist=Path("/dist"), mirror=Path("/mirror.git"), version="9.9.9", commit="0" * 40)
    base = {"PATH": "/bin", "PIP_FIND_LINKS": "/elsewhere", "GIT_CONFIG_COUNT": "3"}
    snapshot = dict(base)

    laid = redirect.environment_beside(base)

    assert base == snapshot
    assert laid["PATH"] == "/bin"
    assert {key: laid[key] for key in redirect.environment} == redirect.environment
    assert laid["GIT_CONFIG_COUNT"] == "1"
