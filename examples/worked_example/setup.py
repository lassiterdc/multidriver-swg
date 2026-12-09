#!/usr/bin/env python3
"""Prepare a directory OUTSIDE the clone to run the worked example.

    python examples/worked_example/setup.py {destination}

The example brings its own inputs, so this step writes everything a run reads from the destination it is
given: the binding document that resolves the run's three path keys, the main configuration, the fixture
copied beneath the project directory, and the revision declaration the run's gate compares with the
checkout that runs it. Nothing is written inside the clone.

Three inputs are refused rather than half-prepared, each naming what it refused: a destination inside the
clone (the run's gate reads the checkout's own commit and cleanliness, so a run output there would be a
checkout the gate sees as dirty), a destination whose absolute path carries `$` or `{` (a shell or a
template would rewrite it), and a fixture whose files no longer match `SHA256SUMS` (the digests are what
say a prepared copy is the copy the example shipped).
"""

from __future__ import annotations

import argparse
import importlib.util
import shutil
import sys
from collections.abc import Callable
from pathlib import Path
from typing import Final

from multidriver_swg.run_configuration.revision_gate import REVISION_RULE, running_package_directory, running_revision

PROJECT: Final = "example.tutorial"

# The layout beneath the destination. The project directory holds what the run reads of the project, the
# run output is the engine's working directory, and the selection the example does not ship is bound to a
# path inside the project directory so a reader who writes one has a place to put it.
PROJECT_DIRECTORY: Final = Path("projects") / "example"
RUN_OUTPUT: Final = Path("run")
SELECTION: Final = PROJECT_DIRECTORY / "selection.toml"
FIXTURE_DIRECTORY: Final = PROJECT_DIRECTORY / "fixture"
BINDINGS_DOCUMENT: Final = Path("config") / "paths.toml"
CONFIGURATION: Final = Path("config") / "run.toml"
REVISION_DECLARATION: Final = PROJECT_DIRECTORY / "toolkit_revision.toml"

# The one seed the example's configuration names. Every draw a run makes is derived from it, and the
# configuration has no default for it, so the example states one rather than leaving a run unpreparable.
SEED: Final = 1

# The characters a shell or a template would rewrite. A destination carrying one names a path no run
# could read back, so the step refuses it instead of writing a configuration that expands to nothing.
UNEXPANDABLE_CHARACTERS: Final = ("$", "{")

# The fixture beside this file, and the generator that writes it.
FIXTURE: Final = Path(__file__).resolve().with_name("fixture")
GENERATOR: Final = Path(__file__).resolve().with_name("generate_fixture.py")


class SetupRefusalError(Exception):
    """A destination or a fixture this step cannot prepare from, naming what it refused."""


def _generator() -> Callable[[Path], list[str]]:
    """The sibling generator's `check_digests`, loaded by path so this step runs from any directory."""
    spec = importlib.util.spec_from_file_location("worked_example_generate_fixture", GENERATOR)
    if spec is None or spec.loader is None:
        raise SetupRefusalError(f"the fixture generator {GENERATOR} is not a readable module file")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module.check_digests


def clone_root() -> Path:
    """The checkout holding the toolkit this step executes: the package directory's grandparent."""
    package = running_package_directory()
    return package.parent.parent


def destination_from(argument: str) -> Path:
    """The absolute destination `argument` names, refused when a shell or a template would rewrite it."""
    given = Path(argument).expanduser()
    absolute = given if given.is_absolute() else Path.cwd() / given
    for character in UNEXPANDABLE_CHARACTERS:
        if character in str(absolute):
            raise SetupRefusalError(
                f"the destination {str(absolute)!r} carries {character!r}, which a shell or a template would "
                "rewrite before the run read it; pass a directory whose path holds no such character"
            )
    return absolute


def require_outside_the_clone(destination: Path) -> None:
    """Refuse a destination inside the clone, naming the checkout and the destination."""
    clone = clone_root().resolve()
    resolved = destination.resolve()
    if resolved == clone or clone in resolved.parents:
        raise SetupRefusalError(
            f"the destination {resolved} resolves inside the clone {clone}: the run's gate reads the "
            "checkout's own commit and cleanliness, and a run output inside it would leave the checkout "
            "it executes gated as dirty; pass a directory outside the clone"
        )


def require_matching_fixture() -> None:
    """Refuse a fixture whose files no longer match `SHA256SUMS`, naming the first file that differs."""
    differing = _generator()(FIXTURE)
    if differing:
        raise SetupRefusalError(
            f"the fixture file {differing[0]!r} does not match the digest {FIXTURE / 'SHA256SUMS'} records for "
            "it: the example's inputs are the bytes its digests name, so a changed file is refused rather "
            "than run"
        )


def _write(path: Path, text: str) -> Path:
    """Write `text` to `path`, creating its directory, and return `path`."""
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding="utf-8")
    return path


def _bindings_text(destination: Path) -> str:
    """The binding document resolving the three keys a run of the example asks for."""
    return (
        'rule = "path-bindings:1"\n\n[paths]\n'
        f'"{PROJECT}.project_directory" = "{destination / PROJECT_DIRECTORY}"\n'
        f'"{PROJECT}.run_output" = "{destination / RUN_OUTPUT}"\n'
        f'"{PROJECT}.selection" = "{destination / SELECTION}"\n'
    )


def _configuration_text(destination: Path) -> str:
    """The main configuration the example's run reads."""
    return (
        'rule = "main-configuration:1"\n'
        f'estate_root = "{destination}"\n'
        f'bindings = "{BINDINGS_DOCUMENT}"\n'
        f'project = "{PROJECT}"\n'
        'mode = "local"\n'
        f"seed = {SEED}\n\n"
        '[event_occurrence_modelling]\nyear_start = "01-01"\nmissing_day_limit = 10\nsynthetic_years = 1000\nreserve = 0.5\ndraw_limit = 1000000\n\n[marginal_distribution_fitting]\n'
        'fit_metric_set = "real-space-likelihood"\n'
        'gof_pvalue_calibration = "parametric-bootstrap"\n'
        "pvalue_thresholds = [0.05, 0.1]\n\n"
        "[local]\n"
        "cores = 1\n"
    )


def _revision_text() -> str:
    """The declaration of the commit that runs the example, read from the running package."""
    return f'rule = "{REVISION_RULE}"\ncommit = "{running_revision()}"\n'


def prepare(destination: Path) -> list[Path]:
    """Write the bindings, the run output, the fixture copy, the revision and the configuration."""
    run_output = destination / RUN_OUTPUT
    written = [
        _write(destination / BINDINGS_DOCUMENT, _bindings_text(destination)),
        _write(destination / REVISION_DECLARATION, _revision_text()),
        _write(destination / CONFIGURATION, _configuration_text(destination)),
    ]
    run_output.mkdir(parents=True, exist_ok=True)
    written.append(run_output)
    fixture = destination / FIXTURE_DIRECTORY
    shutil.copytree(FIXTURE, fixture, dirs_exist_ok=True)
    written.append(fixture)
    return written


def _parse_arguments(argv: list[str] | None) -> argparse.Namespace:
    """The destination to prepare, which must be given."""
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("destination", help="the absolute or relative directory to prepare, outside the clone")
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    """Prepare the destination, printing every path written, or refuse and return the refusal band."""
    arguments = _parse_arguments(argv)
    try:
        destination = destination_from(arguments.destination)
        require_outside_the_clone(destination)
        require_matching_fixture()
        written = prepare(destination)
    except SetupRefusalError as refusal:
        print(f"refused: {refusal}", file=sys.stderr)
        return 2
    for path in written:
        print(path)
    return 0


if __name__ == "__main__":
    sys.exit(main())
