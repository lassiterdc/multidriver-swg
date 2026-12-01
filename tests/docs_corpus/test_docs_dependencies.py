"""The documentation build's packages are declared twice, and the two declarations name one set.

The `docs` extra is what a reader installs to build the site, and the `test` dependency group is what
the suite runs. The documentation corpus runs inside the whole-suite job, which installs the group and
nothing else, so a package the extra names and the group lacks is a site that job cannot build, and a
package the group pins loosely is an environment whose versions decide nothing.

The group's own environment is wider than the documentation build's, so the equality is held over the
extra's population: every name the extra declares is a member of the group, pinned exactly and once.
The extra stays unpinned, because it is a reader's install of a builder and takes that builder's
resolution, while the group is an environment a stored suite result is read against.

This module is NEW CAPABILITY: the check is new code, so a regression bar has nothing to be red on. Its
plausible wrong forms are a check that compares the two lists without normalizing the names (green on
`mkdocs_material` against `mkdocs-material`), one that reads only the extra (green when the group
dropped a pin), and one that accepts a loose specifier in the group (green on `mkdocs>=1.6`). The
consequence that makes each property required is the suite job installing an environment the site's
build does not hold, and the production change that reddens them is an edit to `pyproject.toml` in any
of those three ways.
"""

from __future__ import annotations

import re
import tomllib
from pathlib import Path

REPOSITORY = Path(__file__).resolve().parents[2]
PYPROJECT = REPOSITORY / "pyproject.toml"

EXTRA = "docs"
GROUP = "test"

# A requirement's distribution name: the leading name, before its extras bracket, its version
# specifier, its marker or its direct reference. PEP 503's normalization runs after this split, so
# `mkdocs_material`, `mkdocs-material` and `MkDocs.Material` are one name.
_NAME = re.compile(r"^\s*(?P<name>[A-Za-z0-9][A-Za-z0-9._-]*)")
# A requirement that pins a distribution exactly, with or without extras: `mkdocs==1.6.1` and
# `mkdocstrings[python]==1.0.8`. `version` admits the local and post-release spellings a pin carries.
_EXACT_PIN = re.compile(
    r"^(?P<name>[A-Za-z0-9][A-Za-z0-9._-]*)(?:\[(?P<extras>[^\]]*)\])?\s*==\s*(?P<version>[A-Za-z0-9][A-Za-z0-9.+!-]*)$"
)
# Any version specifier, in every spelling a requirement may carry, so that the unpinned-extra rule
# refuses a bound as well as a pin.
_SPECIFIER = re.compile(r"[=<>!~]")


def _normalised(name: str) -> str:
    """A distribution name in the form the two declarations compare under (PEP 503)."""
    return re.sub(r"[-_.]+", "-", name).lower()


def _extra_members(pyproject_text: str) -> list[object]:
    """The `docs` extra's members, as `pyproject.toml` declares them."""
    project = tomllib.loads(pyproject_text).get("project")
    assert isinstance(project, dict), "pyproject.toml declares no [project] table"
    extras = project.get("optional-dependencies")
    assert isinstance(extras, dict), "the [project.optional-dependencies] table is absent"
    members = extras.get(EXTRA)
    assert isinstance(members, list), f"the {EXTRA!r} extra is absent or is not a list of requirements"
    return members


def _group_members(pyproject_text: str) -> list[object]:
    """The `test` group's members, as `pyproject.toml` declares them."""
    groups = tomllib.loads(pyproject_text).get("dependency-groups")
    assert isinstance(groups, dict), "pyproject.toml declares no [dependency-groups] table"
    members = groups.get(GROUP)
    assert isinstance(members, list), f"the {GROUP!r} dependency group is absent or is not a list of requirements"
    return members


def _name(requirement: object) -> str:
    """The distribution a requirement names, normalized, without its extras or its version."""
    assert isinstance(requirement, str), f"a requirement is not a string: {requirement!r}"
    matched = _NAME.match(requirement)
    assert matched is not None, f"not a requirement: {requirement!r}"
    return _normalised(matched.group("name"))


def _extra_names() -> set[str]:
    """The names the `docs` extra declares, normalized."""
    return {_name(member) for member in _extra_members(PYPROJECT.read_text(encoding="utf-8"))}


def test_every_documentation_package_is_a_member_of_the_test_group():
    """Property: the extra declares no package the group lacks, whatever spelling each side uses.

    The suite job installs the group alone, so a package only the extra carries is a documentation
    build the corpus cannot run there. The names are compared normalized, because `mkdocs-material`
    and `mkdocs_material` are one distribution and a comparison by spelling would call them two.
    """
    pyproject_text = PYPROJECT.read_text(encoding="utf-8")
    extra = {_name(member) for member in _extra_members(pyproject_text)}
    group = {_name(member) for member in _group_members(pyproject_text)}

    extra_alone = sorted(extra - group)
    assert extra_alone == [], f"the docs extra names a package the test group lacks: {', '.join(extra_alone)}"


def test_the_test_group_pins_every_documentation_package_exactly_once():
    """Property: each package the extra names is an exact pin of the group, and the group pins it once.

    A loose specifier in the group is an environment that resolves differently on two installs, and the
    stored values the suite reads are versions, not ranges. Two pins of one name are two environments
    declared as one, so the second admits a resolution the first contradicts.
    """
    pyproject_text = PYPROJECT.read_text(encoding="utf-8")
    extra = {_name(member) for member in _extra_members(pyproject_text)}

    versions: dict[str, list[str]] = {}
    for member in _group_members(pyproject_text):
        name = _name(member)
        if name not in extra:
            continue
        matched = _EXACT_PIN.match(member) if isinstance(member, str) else None
        assert matched is not None, f"the test group carries {name} unpinned or loosely pinned: {member!r}"
        versions.setdefault(name, []).append(matched.group("version"))

    absent = sorted(extra - set(versions))
    assert absent == [], f"the test group pins no version of a package the docs extra names: {', '.join(absent)}"
    twice = sorted(name for name, pinned in versions.items() if len(pinned) > 1)
    assert twice == [], f"the test group pins one package at more than one version: {', '.join(twice)}"


def test_the_reader_facing_extra_names_its_packages_unpinned():
    """Property: the `docs` extra carries names and no version specifier.

    The extra is what a reader installs to build the site, so a version there is a second environment
    declaration beside the group that decides what the suite runs; a bound is the same drift as a pin.
    """
    members = _extra_members(PYPROJECT.read_text(encoding="utf-8"))
    pinned = [member for member in members if isinstance(member, str) and _SPECIFIER.search(member)]

    assert pinned == [], f"the docs extra carries a version specifier: {', '.join(pinned)}"


def test_the_reader_reads_a_name_through_its_extras_and_its_version():
    """Property: the readers take the distribution's name and its exact version, whatever the spelling.

    A reader that returned `mkdocstrings[python]` for a name would compare it with nothing, so the test
    pins the split as well as the two declarations it is applied to.
    """
    assert _name("mkdocstrings[python]==1.0.8") == "mkdocstrings"
    assert _name("MkDocs_Material") == "mkdocs-material"
    assert _name("  mkdocs-material >= 9 ") == "mkdocs-material"

    pinned = _EXACT_PIN.match("mkdocstrings[python]==1.0.8")
    assert pinned is not None, "an exact pin with extras is not read"
    assert pinned.group("name") == "mkdocstrings"
    assert pinned.group("extras") == "python"
    assert pinned.group("version") == "1.0.8"
    assert _EXACT_PIN.match("mkdocs>=1.6") is None, "a bound is read as an exact pin"

    assert _SPECIFIER.search("mkdocs") is None, "an unpinned name is read as carrying a specifier"
    assert _SPECIFIER.search("mkdocs>=1.6") is not None, "a bound is not read as a specifier"
    assert _SPECIFIER.search("mkdocstrings[python]") is None, "an extras bracket is read as a specifier"
