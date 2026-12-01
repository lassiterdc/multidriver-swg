"""Checks of the site's two configuration files and the one install list they replace.

The site builds strictly wherever it builds: `mkdocs.yml` turns a warning into a failure, and the
hosted build reads its packages from the toolkit's own `docs` extra with the same failure on a warning.
Each test reads the real files and holds one property of that wiring; none starts a build.
"""

from __future__ import annotations

import re
import tomllib
from pathlib import Path
from typing import Any

import yaml

REPOSITORY = Path(__file__).resolve().parents[2]
MKDOCS_CONFIG = REPOSITORY / "mkdocs.yml"
HOSTED_CONFIG = REPOSITORY / ".readthedocs.yaml"
PYPROJECT = REPOSITORY / "pyproject.toml"
HISTORY = REPOSITORY / "HISTORY.md"
RETIRED_LIST = "docs/requirements.txt"
DOCS_PACKAGES = {"mkdocs", "mkdocs-material", "mkdocstrings"}


class _TolerantLoader(yaml.SafeLoader):
    """A loader that reads `mkdocs.yml`'s python-tagged entries as plain strings instead of constructing them."""


_TolerantLoader.add_multi_constructor("tag:yaml.org,2002:python/", lambda loader, suffix, node: suffix)


def _mkdocs() -> dict[str, Any]:
    return yaml.load(MKDOCS_CONFIG.read_text(encoding="utf-8"), Loader=_TolerantLoader)


def _hosted() -> dict[str, Any]:
    return yaml.safe_load(HOSTED_CONFIG.read_text(encoding="utf-8"))


def test_the_site_configuration_sets_strict_at_its_top_level() -> None:
    """`strict` is the boolean true among the configuration's own top-level keys, written once."""
    assert _mkdocs().get("strict") is True
    assert len(re.findall(r"^strict:", MKDOCS_CONFIG.read_text(encoding="utf-8"), flags=re.MULTILINE)) == 1


def test_the_hosted_build_fails_on_a_warning_under_the_mkdocs_key() -> None:
    """`fail_on_warning` is the boolean true under `mkdocs:`, beside the configuration it applies to."""
    mkdocs = _hosted()["mkdocs"]

    assert mkdocs["fail_on_warning"] is True
    assert mkdocs["configuration"] == "mkdocs.yml"


def test_the_hosted_build_installs_the_toolkit_with_its_docs_extra_and_nothing_else() -> None:
    """One install entry on the repository root, with the extras list exactly `[docs]` and no requirements file."""
    install = _hosted()["python"]["install"]

    assert install == [{"method": "pip", "path": ".", "extra_requirements": ["docs"]}]


def test_the_extra_the_hosted_build_names_declares_the_three_documentation_packages() -> None:
    """The extra named in the hosted configuration exists in `pyproject.toml` and holds the three packages."""
    extras = tomllib.loads(PYPROJECT.read_text(encoding="utf-8"))["project"]["optional-dependencies"]
    (entry,) = _hosted()["python"]["install"]
    (name,) = entry["extra_requirements"]

    declared = {re.split(r"[\[<>=!~ ]", requirement, maxsplit=1)[0] for requirement in extras[name]}
    assert declared == DOCS_PACKAGES


def test_the_retired_requirements_list_is_gone_and_no_file_that_ships_or_builds_names_it() -> None:
    """`docs/requirements.txt` does not exist, and no configuration, manifest or workflow still refers to it."""
    assert not (REPOSITORY / RETIRED_LIST).exists()

    referrers = [
        path.relative_to(REPOSITORY).as_posix()
        for path in [
            HOSTED_CONFIG,
            MKDOCS_CONFIG,
            PYPROJECT,
            REPOSITORY / "MANIFEST.in",
            REPOSITORY / ".gitattributes",
            *(REPOSITORY / ".github" / "workflows").glob("*.yml"),
        ]
        if path.is_file() and RETIRED_LIST in path.read_text(encoding="utf-8")
    ]
    assert referrers == []


def test_the_history_entry_for_the_deleted_list_sits_under_unreleased_removed() -> None:
    """One bullet under the first `## [Unreleased]`, in `### Removed`, names the deleted file and `fail_on_warning`."""
    lines = HISTORY.read_text(encoding="utf-8").splitlines()
    start = next(i for i, line in enumerate(lines) if line.startswith("## [Unreleased]"))
    end = next((i for i in range(start + 1, len(lines)) if lines[i].startswith("## ")), len(lines))
    removed = next(i for i in range(start, end) if lines[i] == "### Removed")
    stop = next((i for i in range(removed + 1, end) if lines[i].startswith("### ")), end)

    bullets = [line for line in lines[removed:stop] if line.startswith("- ") and RETIRED_LIST in line]
    assert len(bullets) == 1, bullets
    assert "fail_on_warning" in bullets[0]
    assert "strict: true" in bullets[0]
    assert not any(RETIRED_LIST in line for line in lines[start:removed] if line.startswith("- "))
