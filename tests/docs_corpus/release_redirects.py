"""The release redirects: a page's release commands, aimed at the commit under test.

A page tells a reader to clone the toolkit by its release tag and to install the release from the
package index. Neither command runs as written here: no release is published, so no tag carries the
working version and no index serves it. The commands' own bytes are still runnable, and this module
is what aims them at the tree a reader would get.

Three facts make the aim honest. `build_artifacts` exports the commit's tree and builds the wheel and
the sdist from that export, so an uncommitted edit cannot ship under the version the page names.
`make_mirror` makes a bare copy of the checkout, drops its remote so no push can leave it, and tags
that copy's commit under test, so the tag the page names exists and exists nowhere else.
`Redirects.environment` is the environment in which the page's own commands reach both: pip reads
the dist directory through `PIP_FIND_LINKS`, and one `insteadOf` rewrite, carried in the environment
rather than in any git config file, sends a clone of the upstream address to the mirror.

Nothing here writes outside the directory it is given, and nothing here reaches the network through
git: a clone made under the environment resolves to the mirror on disk.
"""

from __future__ import annotations

import io
import os
import subprocess
import sys
import tarfile
import tempfile
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path

from tests.docs_corpus.harness import toolkit_version

REPOSITORY = Path(__file__).resolve().parents[2]

# The address a page's clone command names, and the one the `insteadOf` rewrite is written against.
# It is the repository's published address, so a page quoting it and a redirect rewriting it agree.
UPSTREAM = "https://github.com/lassiterdc/multidriver-swg"

TAG_PREFIX = "v"

DIST_DIRECTORY = "dist"
MIRROR_DIRECTORY = "mirror.git"


class ReleaseRedirectError(RuntimeError):
    """A redirect that cannot be built: git refused, or the build produced an artifact it should not."""


@dataclass(frozen=True)
class Redirects:
    """A built redirect: where the artifacts and the mirror are, and the version and commit they answer for."""

    dist: Path
    mirror: Path
    version: str
    commit: str

    @property
    def tag(self) -> str:
        """The tag a page's clone command names, which the mirror carries at the commit under test."""
        return f"{TAG_PREFIX}{self.version}"

    @property
    def environment(self) -> dict[str, str]:
        """The redirect entries, and nothing else: what a page's command needs to reach this redirect.

        These four are the whole of the redirect. `PIP_FIND_LINKS` is the one statement of where the
        artifacts are, and the three `GIT_CONFIG_*` entries are one rewrite from the published address
        to the mirror, which git reads from the environment instead of from any file a machine keeps.
        """
        return {
            "PIP_FIND_LINKS": str(self.dist),
            "GIT_CONFIG_COUNT": "1",
            "GIT_CONFIG_KEY_0": f"url.{self.mirror}.insteadOf",
            "GIT_CONFIG_VALUE_0": UPSTREAM,
        }

    def environment_beside(self, base: Mapping[str, str] | None = None) -> dict[str, str]:
        """`base`, the process environment by default, with these redirect entries laid over it.

        A command needs `PATH` and a home directory as much as it needs the redirect, so the redirect
        entries alone are not an environment a caller can run anything in.
        """
        environment = dict(os.environ if base is None else base)
        environment.update(self.environment)
        return environment


def artifact(dist: Path, suffix: str) -> Path | None:
    """The one file in `dist` whose name ends with `suffix`, or `None` when there is not exactly one."""
    found = sorted(path for path in dist.iterdir() if path.is_file() and path.name.endswith(suffix))
    return found[0] if len(found) == 1 else None


def _describe(completed: subprocess.CompletedProcess[bytes]) -> str:
    """The first non-blank line of a command's standard error, for a message that names one cause."""
    for line in completed.stderr.decode("utf-8", "replace").splitlines():
        if line.strip():
            return line.strip()
    return "(no output)"


def _git(*arguments: str, cwd: Path) -> subprocess.CompletedProcess[bytes]:
    """Run one git command in `cwd` and return it unfinished: the caller decides what a refusal means."""
    try:
        return subprocess.run(["git", *arguments], cwd=cwd, capture_output=True, check=False)
    except OSError as failure:
        raise ReleaseRedirectError(f"git could not start: {failure}") from failure


def _git_text(*arguments: str, cwd: Path) -> str:
    """Run one git command in `cwd`, refusing when it fails, and return its trimmed standard output."""
    completed = _git(*arguments, cwd=cwd)
    if completed.returncode != 0:
        raise ReleaseRedirectError(f"`git {arguments[0]}` refused in {cwd}: {_describe(completed)}")
    return completed.stdout.decode("utf-8", "replace").strip()


def commit_under_test(repo_root: Path = REPOSITORY) -> str:
    """The commit the checkout stands on, which is the commit every redirect is aimed at."""
    return _git_text("rev-parse", "HEAD", cwd=repo_root)


def _export(repo_root: Path, commit: str, destination: Path) -> None:
    """Write `commit`'s tree beneath `destination`, read from the commit and never from the working directory."""
    completed = _git("archive", "--format=tar", commit, cwd=repo_root)
    if completed.returncode != 0:
        raise ReleaseRedirectError(f"`git archive` refused {commit}: {_describe(completed)}")
    with tarfile.open(fileobj=io.BytesIO(completed.stdout), mode="r:") as archive:
        archive.extractall(destination, filter="data")


def build_artifacts(repo_root: Path = REPOSITORY, *, dist: Path, commit: str | None = None) -> tuple[Path, Path]:
    """Build the toolkit's wheel and sdist from `commit`'s tree into `dist`, and return them as `(wheel, sdist)`.

    The build runs with `python -m build` against an export of the commit, so the artifacts are the
    commit's bytes: a wheel built from the working directory would ship an uncommitted edit under the
    version a page names, and the page would then be checked against bytes no reader can reach.
    """
    target = commit_under_test(repo_root) if commit is None else commit
    version = toolkit_version(repo_root)
    dist = dist.resolve()
    dist.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix="redirect-source-") as directory:
        source = Path(directory)
        _export(repo_root, target, source)
        try:
            completed = subprocess.run(
                [sys.executable, "-m", "build", "--outdir", str(dist)],
                cwd=source,
                capture_output=True,
                text=True,
                check=False,
            )
        except OSError as failure:
            raise ReleaseRedirectError(f"the build could not start: {failure}") from failure
    if completed.returncode != 0:
        detail = next((line for line in completed.stderr.splitlines() if line.strip()), "(no output)")
        raise ReleaseRedirectError(f"`python -m build` exited {completed.returncode}: {detail}")
    wheel = artifact(dist, ".whl")
    sdist = artifact(dist, ".tar.gz")
    if wheel is None or sdist is None:
        raise ReleaseRedirectError(
            f"the build into {dist} produced no single wheel and sdist for {version}: "
            + ", ".join(sorted(path.name for path in dist.iterdir()))
        )
    return wheel, sdist


def make_mirror(
    repo_root: Path = REPOSITORY,
    *,
    mirror: Path,
    version: str | None = None,
    commit: str | None = None,
    tagged: bool = True,
) -> str:
    """Copy the checkout into a bare `mirror`, tag its commit under test unless `tagged` is false, and return the commit.

    The copy carries no remote: a mirror with an origin is a repository from which a tag could be
    pushed to the published address, and the tag's whole point is that it exists only here. A copy
    made with `tagged=False` is the control a redirect is held to, because it is the state a reader
    of this repository is in today: the address resolves, the tag does not exist.
    """
    target = commit_under_test(repo_root) if commit is None else commit
    resolved = toolkit_version(repo_root) if version is None else version
    tag = f"{TAG_PREFIX}{resolved}"
    mirror = mirror.resolve()
    if mirror.exists():
        raise ReleaseRedirectError(f"the mirror's path is already taken: {mirror}")
    mirror.parent.mkdir(parents=True, exist_ok=True)
    _git_text("clone", "--bare", "--no-tags", str(repo_root), str(mirror), cwd=repo_root)
    _git_text("remote", "remove", "origin", cwd=mirror)
    if tagged:
        _git_text("tag", "--force", tag, target, cwd=mirror)
    elif _git_text("tag", "--list", tag, cwd=mirror):
        _git_text("tag", "--delete", tag, cwd=mirror)
    return target


def build_redirects(repo_root: Path = REPOSITORY, *, directory: Path, tagged: bool = True) -> Redirects:
    """Build the artifacts and the mirror beneath `directory`, and return the redirect both answer for."""
    directory = directory.resolve()
    version = toolkit_version(repo_root)
    commit = commit_under_test(repo_root)
    dist = directory / DIST_DIRECTORY
    mirror = directory / MIRROR_DIRECTORY
    build_artifacts(repo_root, dist=dist, commit=commit)
    make_mirror(repo_root, mirror=mirror, version=version, commit=commit, tagged=tagged)
    return Redirects(dist=dist, mirror=mirror, version=version, commit=commit)
