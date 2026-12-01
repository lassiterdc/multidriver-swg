"""Reviewer tests of the documentation packages' two declarations and the check that holds them to one set of names.

Each test grades a promise the declarations make to the suite job and to a reader, by running the real
thing: the real `pyproject.toml` through the suite environment's own rules, and the real check module
copied beside a doctored `pyproject.toml` in a fresh pytest run, so that a check which reads only the
repository's file, or which never fails, is red here.

Every test is NEW CAPABILITY: the pins and the check are new, so no earlier test is red on them, except
the first, which grades the one earlier test the new pin can break. Each docstring names the plausible
wrong implementation it is red under, the consequence that makes the property required, the change that
reddens it, and a materially different correct implementation under which it still passes.
"""

from __future__ import annotations

import os
import re
import shutil
import subprocess
import sys
import tomllib
from pathlib import Path

import pytest

from tests import test_test_environment

REPOSITORY = Path(__file__).resolve().parents[2]
CHECK = REPOSITORY / "tests" / "docs_corpus" / "test_docs_dependencies.py"
PYPROJECT = REPOSITORY / "pyproject.toml"
HISTORY = REPOSITORY / "HISTORY.md"

# The versions the install-vetting record accepted for the three packages, by distribution name.
ACCEPTED = {"mkdocs": "1.6.1", "mkdocs-material": "9.8.2", "mkdocstrings": "1.0.8"}

GROUP_PINS = ('    "mkdocs==1.6.1",', '    "mkdocs-material==9.8.2",', '    "mkdocstrings[python]==1.0.8",')


def _run_check(pyproject_text: str, tmp_path: Path) -> subprocess.CompletedProcess[str]:
    """Run the real check module, in a fresh pytest, against a tree whose `pyproject.toml` is `pyproject_text`."""
    module = tmp_path / "tests" / "docs_corpus"
    module.mkdir(parents=True)
    shutil.copy(CHECK, module / CHECK.name)
    (tmp_path / "pyproject.toml").write_text(pyproject_text, encoding="utf-8")
    env = {key: value for key, value in os.environ.items() if key != "PYTHONPATH" and not key.startswith("PYTEST_")}
    return subprocess.run(
        [
            sys.executable,
            "-m",
            "pytest",
            "-p",
            "no:cacheprovider",
            "-q",
            "-k",
            "not reads_a_name",
            str(module / CHECK.name),
        ],
        cwd=tmp_path,
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )


def _pyproject() -> str:
    return PYPROJECT.read_text(encoding="utf-8")


def _without_group_pin(text: str, pin: str) -> str:
    assert pin in text, f"the group does not carry {pin.strip()}"
    return text.replace(pin + "\n", "", 1)


def test_the_suite_environment_rules_accept_the_group_with_the_three_documentation_pins() -> None:
    """Property: the suite environment's own rules read the real `test` group, with the three pins, as clean.

    Class: NEW CAPABILITY, with one regression bar: `tests/test_test_environment.py` rule 2 holds every
    group member to a `name==version` shape, and a pin that carries an extras bracket is a member that
    shape does not read.
    Why: the whole-suite job installs this group and runs that module, so a group member the module
    refuses turns the job red on the commit that adds the documentation packages, and the red reads as
    an environment failure and not as a documentation one. The criterion for the chunk names that module
    as one the change must leave passing.
    Wrong implementation: pinning `mkdocstrings[python]==1.0.8` in the group while the module's pin
    pattern is `name==version` alone (the state this test is red on).
    Killed by: any member of the group that the module's rules report; a group member spelled with an
    extras bracket is the one the three new pins add.
    Still passes under: the module's pin pattern admitting an extras bracket; or the group naming the
    extras' dependency (`mkdocstrings==1.0.8` and `mkdocstrings-python==...`) as plain pins.
    """
    problems = test_test_environment._environment_problems(
        _pyproject(),
        test_test_environment._recorded(),
        test_test_environment.WHOLE_SUITE.read_text(encoding="utf-8"),
    )

    assert problems == [], problems


def test_the_group_pins_the_three_packages_at_the_versions_the_vetting_record_accepted() -> None:
    """Property: the group's three documentation members are exactly the accepted versions.

    Class: NEW CAPABILITY.
    Why: a version the vetting gate holds no accepted record for is an install the gate refuses,
    so a pin at another version is a suite environment nobody can create.
    Wrong implementation: a pin at the latest release, or at a version picked without the record.
    Killed by: moving any of the three versions.
    Still passes under: the three pins reordered or moved elsewhere in the group.
    """
    groups = tomllib.loads(_pyproject())["dependency-groups"]["test"]
    found: dict[str, str] = {}
    for member in groups:
        matched = re.match(r"^(mkdocs|mkdocs-material|mkdocstrings)(?:\[[^\]]*\])?==(.+)$", member)
        if matched:
            found[matched.group(1)] = matched.group(2)

    assert found == ACCEPTED


def test_the_real_pyproject_passes_the_check_in_a_fresh_run(tmp_path: Path) -> None:
    """Property: the check, run as a module of its own over the repository's `pyproject.toml`, passes.

    Class: NEW CAPABILITY; the control for the failing runs below.
    Why: a failing run below proves the check can fail only if the same run on the real file passes.
    Wrong implementation: a check that fails on every input.
    Killed by: breaking the real extra or group.
    Still passes under: any check that takes the repository's file by another path.
    """
    result = _run_check(_pyproject(), tmp_path)

    assert result.returncode == 0, result.stdout + result.stderr


def test_an_extra_naming_a_package_the_group_lacks_fails_naming_it(tmp_path: Path) -> None:
    """Property: a copy of `pyproject.toml` whose extra lists `mkdocs-macros-plugin` and whose group does not fails, naming it.

    Class: NEW CAPABILITY.
    Why: the suite job installs the group alone, so a package only the extra names is a site the job
    cannot build; the failure has to name the package, or the reader of a red job has to diff two lists.
    Wrong implementation: a check that reads only the repository's own `pyproject.toml` and is never
    shown a bad one, or one that fails without naming the package.
    Killed by: removing the extra-against-group comparison.
    Still passes under: a comparison built on `packaging.requirements` instead of a regular expression.
    """
    text = _pyproject().replace(
        '    "mkdocstrings[python]",\n]', '    "mkdocstrings[python]",\n    "mkdocs-macros-plugin",\n]', 1
    )
    assert "mkdocs-macros-plugin" in text

    result = _run_check(text, tmp_path)

    assert result.returncode != 0, result.stdout
    assert "mkdocs-macros-plugin" in result.stdout


def test_the_two_spellings_of_one_name_are_one_package(tmp_path: Path) -> None:
    """Property: an extra spelling `mkdocs_material` and a group spelling `mkdocs-material` are one package.

    Class: NEW CAPABILITY.
    Why: PEP 503 makes the two spellings one distribution, so a comparison by spelling calls a correct
    declaration a failure and teaches the reader to ignore the red.
    Wrong implementation: comparing the names as written.
    Killed by: dropping the normalization.
    Still passes under: normalizing with `packaging.utils.canonicalize_name`.
    """
    text = _pyproject().replace(
        '    "mkdocs-material",\n    "mkdocstrings[python]",\n]',
        '    "MkDocs_Material",\n    "mkdocstrings[python]",\n]',
        1,
    )
    assert "MkDocs_Material" in text

    result = _run_check(text, tmp_path)

    assert result.returncode == 0, result.stdout + result.stderr


@pytest.mark.parametrize(
    ("pin", "replacement", "named"),
    [
        ('    "mkdocs==1.6.1",', '    "mkdocs>=1.6",', "mkdocs"),
        (
            '    "mkdocs-material==9.8.2",',
            '    "mkdocs-material==9.8.2",\n    "mkdocs-material==9.8.1",',
            "mkdocs-material",
        ),
        ('    "mkdocstrings[python]==1.0.8",', '    "mkdocstrings[python]",', "mkdocstrings"),
    ],
    ids=["loose pin", "declared twice", "unpinned"],
)
def test_a_group_member_that_is_not_one_exact_pin_fails_naming_the_package(
    pin: str, replacement: str, named: str, tmp_path: Path
) -> None:
    """Property: a documentation package loosely pinned, unpinned or pinned twice in the group fails, naming it.

    Class: NEW CAPABILITY.
    Why: a stored suite result is read against the versions the group fixes, so a range or two pins is
    an environment that resolves differently on two installs.
    Wrong implementation: a check that tests membership only, green on `mkdocs>=1.6`.
    Killed by: relaxing the exact-pin rule.
    Still passes under: a check that reads the group through a resolver and compares resolved versions.
    """
    text = _pyproject()
    assert pin in text
    text = text.replace(pin, replacement, 1)

    result = _run_check(text, tmp_path)

    assert result.returncode != 0, result.stdout
    assert named in result.stdout


def test_a_group_without_a_documentation_package_fails_naming_it(tmp_path: Path) -> None:
    """Property: a group that drops one pin fails, naming the package it dropped.

    Class: NEW CAPABILITY.
    Why: the group is what the suite runs, so a dropped pin is a documentation build the corpus cannot run.
    Wrong implementation: a check that reads only the extra.
    Killed by: removing any of the three pins from the group.
    Still passes under: the pin kept in another group the suite also installs.
    """
    text = _without_group_pin(_pyproject(), GROUP_PINS[0])

    result = _run_check(text, tmp_path)

    assert result.returncode != 0, result.stdout
    assert "mkdocs" in result.stdout


def test_a_version_in_the_extra_fails_naming_it(tmp_path: Path) -> None:
    """Property: the extra stays unpinned: a pin or a bound there fails the check, naming the package.

    Class: NEW CAPABILITY.
    Why: the extra is what a reader installs, and a version there is a second environment declaration.
    Wrong implementation: a check that compares names and never reads the extra's specifiers.
    Killed by: pinning any member of the extra.
    Still passes under: the extra carrying an environment marker and no version.
    """
    text = _pyproject().replace(
        '    "mkdocs",\n    "mkdocs-material",', '    "mkdocs>=1.6",\n    "mkdocs-material",', 1
    )
    assert "mkdocs>=1.6" in text

    result = _run_check(text, tmp_path)

    assert result.returncode != 0, result.stdout
    assert "mkdocs>=1.6" in result.stdout


def test_the_history_entry_sits_under_unreleased_added_and_names_the_three_packages() -> None:
    """Property: the chunk's `HISTORY.md` bullet is under the first `## [Unreleased]`, in `### Added`, and names all three packages.

    Class: NEW CAPABILITY.
    Why: the release notes are read from that section, and a bullet under another heading is a change
    the next release does not announce.
    Wrong implementation: an entry under a released version, or one that names the check and not the pins.
    Killed by: moving the bullet or dropping a package name from it.
    Still passes under: the bullet's wording changed.
    """
    lines = HISTORY.read_text(encoding="utf-8").splitlines()
    start = next(i for i, line in enumerate(lines) if line.startswith("## [Unreleased]"))
    end = next((i for i in range(start + 1, len(lines)) if lines[i].startswith("## ")), len(lines))
    added = next(i for i in range(start, end) if lines[i] == "### Added")
    stop = next((i for i in range(added + 1, end) if lines[i].startswith("### ")), end)
    section = "\n".join(lines[added:stop])

    bullets = [b for b in section.split("\n\n") if "mkdocstrings" in b]
    assert bullets, "no bullet under Unreleased / Added names mkdocstrings"
    assert all(name in bullets[0] for name in ("mkdocs", "mkdocs-material", "mkdocstrings")), bullets[0]


def test_the_group_pins_the_python_handler_at_the_recorded_version_the_environment_holds() -> None:
    """Property: the `test` group carries `mkdocstrings-python` as one exact `==` member, at the recorded version and the installed one.

    Class: NEW CAPABILITY.
    Why: `mkdocstrings[python]` installs the handler package, and the site build imports it, so a group
    that leaves it to resolution builds the site with whatever handler the install finds; the version the
    vetting record accepted for it is the only one the install gate admits, and the environment the suite
    runs in holds that version.
    Wrong implementation: the group naming only `mkdocstrings[python]`, which resolves the handler loosely.
    Killed by: removing the member, loosening it, pinning it twice, or moving it off the recorded version
    or off the version installed in the environment.
    Still passes under: the member written with an extras bracket or in another position in the group.
    """
    from importlib import metadata

    members = [
        member
        for member in tomllib.loads(_pyproject())["dependency-groups"]["test"]
        if re.match(r"^mkdocstrings[-_.]python(?![A-Za-z0-9])", member, re.IGNORECASE)
    ]

    assert len(members) == 1, f"the test group carries {len(members)} members for mkdocstrings-python: {members}"
    matched = re.match(
        r"^mkdocstrings[-_.]python(?:\[[^\]]*\])?==(?P<version>[A-Za-z0-9][A-Za-z0-9.+!-]*)$", members[0]
    )
    assert matched is not None, f"the member is not an exact pin: {members[0]!r}"
    assert matched.group("version") == "2.0.11"
    assert matched.group("version") == metadata.version("mkdocstrings-python")
