"""The release redirects: a page's release commands reach the commit under test, and refuse when they cannot.

Two probes decide whether the redirects stand, and each is run with its control, because a redirect
that made both commands succeed for the wrong reason would be worse than none. The clone probe
follows a page's `git clone --branch v{version}` under the redirect environment and reads the commit
that lands; its control removes the tag from the mirror and holds the same clone to a refusal. The
install probe follows a page's `pip install "multidriver-swg=={version}"` as a dry run in a fresh
environment, so the resolver runs and nothing is installed, and reads where the toolkit came from;
its control adds `PIP_NO_INDEX=1`, which leaves the toolkit reachable in the dist directory and takes
away the runtime dependencies, so a pass there would mean the satisfying run resolved nothing.

A failing install probe is an answer rather than a defect of this file: it says the page's library
route cannot resolve its runtime dependencies from the index, and the run that installs the page's
environment pre-installs those four from the committed lock instead. The docstring of each test
names the plausible wrong redirect it is red under.
"""

from __future__ import annotations

import os
import re
import subprocess
import sys
import tomllib
from pathlib import Path

import pytest

from tests.docs_corpus import release_redirects
from tests.docs_corpus.release_redirects import UPSTREAM, Redirects

REPOSITORY = Path(__file__).resolve().parents[2]

# A clone of a 46 MB repository and a resolver pass over the runtime dependency graph are both slow
# against a cold cache, and neither has a bound worth tightening: this is a limit that fails loudly
# rather than a limit a slow machine crosses.
TIMEOUT = 1800


def _run(
    arguments: list[str], *, environment: dict[str, str], cwd: Path | None = None
) -> subprocess.CompletedProcess[str]:
    """Run one command and return it unfinished: every caller here decides what a status means."""
    return subprocess.run(
        arguments,
        cwd=cwd,
        env=environment,
        capture_output=True,
        text=True,
        stdin=subprocess.DEVNULL,
        timeout=TIMEOUT,
        check=False,
    )


def _git(*arguments: str, repository: Path) -> str:
    """Run one git command in `repository` and return its trimmed standard output."""
    completed = _run(["git", *arguments], environment=dict(os.environ), cwd=repository)
    assert completed.returncode == 0, completed.stderr
    return completed.stdout.strip()


# The entries of the caller's environment that put the checkout's own package on a subprocess's
# import path. The suite is run with `PYTHONPATH` naming the checkout's `src`, and a probe that
# inherited it would find the toolkit already importable, report the requirement satisfied and
# resolve nothing, which is the one thing a fresh environment is here to prevent.
NOT_FRESH = ("PYTHONPATH", "PYTHONHOME")


def _fresh_base() -> dict[str, str]:
    """The process environment without the entries that would make a fresh environment find the toolkit."""
    return {key: value for key, value in os.environ.items() if key not in NOT_FRESH}


@pytest.fixture(scope="module")
def redirects(tmp_path_factory: pytest.TempPathFactory) -> Redirects:
    """The built redirect: the dist directory, the tagged mirror, the version and the commit under test."""
    return release_redirects.build_redirects(directory=tmp_path_factory.mktemp("redirects"))


@pytest.fixture(scope="module")
def fresh_environment(tmp_path_factory: pytest.TempPathFactory) -> Path:
    """The interpreter of an environment holding nothing the toolkit or its dependencies provide.

    A dry run installs nothing, so this environment is as empty for the second probe as for the
    first and one venv serves both: a second one would prove nothing the first has not.
    """
    venv = tmp_path_factory.mktemp("redirect-venv") / "venv"
    created = subprocess.run(
        [sys.executable, "-m", "venv", str(venv)],
        capture_output=True,
        text=True,
        timeout=TIMEOUT,
        check=False,
    )
    assert created.returncode == 0, created.stderr
    return venv / "bin" / "python"


def _dry_run(
    redirects: Redirects, python: Path, *, extra: dict[str, str] | None = None
) -> subprocess.CompletedProcess[str]:
    """Run the page's install command as a dry run under the redirect environment, plus `extra`."""
    environment = redirects.environment_beside(_fresh_base())
    environment.update(extra or {})
    return _run(
        [str(python), "-m", "pip", "install", "--dry-run", f"multidriver-swg=={redirects.version}"],
        environment=environment,
    )


def _runtime_requirement_names() -> tuple[str, ...]:
    """The distributions the wheel declares as its runtime requirements, by name."""
    with (REPOSITORY / "pyproject.toml").open("rb") as handle:
        declared = tomllib.load(handle)["project"]["dependencies"]
    return tuple(re.split(r"[\[<>=!~;,\s]", requirement)[0] for requirement in declared)


def test_the_redirect_environment_carries_the_four_entries_and_no_other(redirects: Redirects) -> None:
    """The environment is exactly the two places a page's command has to look, and nothing else.

    Red under a redirect that folded the process environment in, which would make a run depend on
    the machine it started on, and under one that aimed pip or git at a path the other does not share.
    """
    assert redirects.environment == {
        "PIP_FIND_LINKS": str(redirects.dist),
        "GIT_CONFIG_COUNT": "1",
        "GIT_CONFIG_KEY_0": f"url.{redirects.mirror}.insteadOf",
        "GIT_CONFIG_VALUE_0": UPSTREAM,
    }
    assert redirects.dist.is_dir()
    assert str(redirects.dist) not in dict(os.environ).get("PIP_FIND_LINKS", "")


def test_the_artifacts_are_named_for_the_version_the_page_states(redirects: Redirects) -> None:
    """A wheel and an sdist for the working version, both built from the commit under test's own tree.

    Red under a build that read the working directory (an uncommitted edit would ship under the
    version a page names), under one that produced a single artifact, and under one that built
    another version than the one `pyproject.toml` states.
    """
    wheel = release_redirects.artifact(redirects.dist, ".whl")
    sdist = release_redirects.artifact(redirects.dist, ".tar.gz")
    assert wheel is not None, sorted(path.name for path in redirects.dist.iterdir())
    assert sdist is not None, sorted(path.name for path in redirects.dist.iterdir())
    version = release_redirects.toolkit_version()
    assert version == redirects.version
    assert version in wheel.name
    assert version in sdist.name


def test_the_tag_exists_in_the_mirror_at_the_commit_under_test_and_nowhere_else(redirects: Redirects) -> None:
    """The mirror carries the tag a page names, the checkout does not, and the mirror has no remote.

    Red under a redirect that tagged the reader's checkout instead of a copy (the tag would then be
    one push away from publication), and under one that left the copy's origin configured, from
    which a tag can be pushed.
    """
    assert _git("rev-parse", f"refs/tags/{redirects.tag}", repository=redirects.mirror) == redirects.commit
    assert _git("tag", "--list", redirects.tag, repository=REPOSITORY) == ""
    assert _git("remote", repository=redirects.mirror) == ""


def test_the_clone_by_tag_checks_out_the_commit_under_test(redirects: Redirects, tmp_path: Path) -> None:
    """A page's clone command, run under the redirect environment, lands on the commit under test.

    Red under an `insteadOf` value that names another address, a key that rewrites nothing, and a
    tag created on a commit other than the one the checkout stands on.
    """
    clone = tmp_path / "clone"
    completed = _run(
        ["git", "clone", "--branch", redirects.tag, UPSTREAM, str(clone)],
        environment=redirects.environment_beside(),
    )
    assert completed.returncode == 0, completed.stderr
    assert _git("rev-parse", "HEAD", repository=clone) == redirects.commit


def test_the_clone_refuses_when_the_mirror_carries_no_tag(redirects: Redirects, tmp_path: Path) -> None:
    """The same clone against a mirror holding no tag fails, naming the tag it could not find.

    This is the control: a redirect whose clone succeeded here would be reaching the published
    address rather than the mirror, and the passing clone above would prove nothing.
    """
    mirror = tmp_path / "untagged.git"
    commit = release_redirects.make_mirror(mirror=mirror, version=redirects.version, tagged=False)
    assert commit == redirects.commit
    assert _git("tag", "--list", redirects.tag, repository=mirror) == ""
    untagged = Redirects(dist=redirects.dist, mirror=mirror, version=redirects.version, commit=commit)
    completed = _run(
        ["git", "clone", "--branch", redirects.tag, UPSTREAM, str(tmp_path / "clone")],
        environment=untagged.environment_beside(),
    )
    assert completed.returncode != 0
    assert redirects.tag in completed.stderr


def test_the_dry_run_install_resolves_the_toolkit_from_the_dist_directory(
    redirects: Redirects, fresh_environment: Path
) -> None:
    """A page's install command, run as a dry run, takes the toolkit from the dist directory and resolves.

    Red under a `PIP_FIND_LINKS` that points somewhere else, under an artifact whose metadata the
    resolver refuses, and under a wheel whose declaration a reader's install could not resolve.
    """
    wheel = release_redirects.artifact(redirects.dist, ".whl")
    assert wheel is not None
    completed = _dry_run(redirects, fresh_environment)
    assert completed.returncode == 0, completed.stderr
    assert str(wheel) in completed.stdout
    assert "Would install" in completed.stdout


def test_the_dry_run_install_refuses_without_an_index_naming_a_runtime_dependency(
    redirects: Redirects, fresh_environment: Path
) -> None:
    """With the index taken away the same dry run fails, and the requirement it names is a runtime one.

    This is the control: the toolkit stays reachable through the dist directory, so a pass here
    would mean the satisfying run above resolved nothing and proved nothing.
    """
    completed = _dry_run(redirects, fresh_environment, extra={"PIP_NO_INDEX": "1"})
    assert completed.returncode != 0
    named = [name for name in _runtime_requirement_names() if name in completed.stderr]
    assert named, completed.stderr
