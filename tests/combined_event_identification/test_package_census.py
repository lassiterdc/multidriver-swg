"""The census of process exits: no module this package holds calls `sys.exit`, stated over the directory itself.

The census reads the package's own directory rather than a list of module names, so a module a later change adds is censused
without editing this test. A zero over an empty population would prove nothing, so the population is asserted to hold the
package's root module and its configuration module; and the matcher is exercised in both directions, against a copy of the
package holding a module that exits and against one calling a function merely named `exit`.
"""

from __future__ import annotations

import ast
import shutil
from pathlib import Path

import multidriver_swg.combined_event_identification as package

PACKAGE_DIRECTORY = Path(package.__file__).parent

EXITING_MODULE = '''"""A module of this copy that stops the process."""

import sys


def stop() -> None:
    """End the process with status one."""
    sys.exit(1)
'''

EXITING_LINE = 8

OTHER_EXIT_MODULE = '''"""A module of this copy that calls other functions named `exit` and stops nothing."""

import os


def exit() -> None:
    """A function of this module's own, which ends nothing."""


def call_the_others() -> None:
    """Call this module's `exit` and another module's attribute of that name."""
    exit()
    os.exit()
'''


def _findings(directory: Path) -> tuple[str, ...]:
    """One `{path}:{line}` finding per `sys.exit` call site in every module under `directory`."""
    return tuple(
        f"{module.relative_to(directory).as_posix()}:{line}"
        for module in sorted(directory.rglob("*.py"))
        for line in _exit_lines(module)
    )


def _exit_lines(module: Path) -> tuple[int, ...]:
    """The lines of `module` that call `sys.exit`, read from its syntax tree."""
    tree = ast.parse(module.read_text(encoding="utf-8"), filename=str(module))
    return tuple(node.lineno for node in ast.walk(tree) if isinstance(node, ast.Call) and _is_sys_exit(node.func))


def _is_sys_exit(called: ast.expr) -> bool:
    """Whether `called` is the attribute `sys.exit`, which is the spelling a process exit is written in."""
    if not isinstance(called, ast.Attribute) or called.attr != "exit":
        return False
    return isinstance(called.value, ast.Name) and called.value.id == "sys"


def _copy_of_the_package(directory: Path) -> Path:
    """A copy of this package under `directory`, without its byte cache, so a module can be added to the copy."""
    copy = directory / "combined_event_identification"
    shutil.copytree(PACKAGE_DIRECTORY, copy, ignore=shutil.ignore_patterns("__pycache__"))
    return copy


def test_no_module_of_the_package_exits_the_process():
    """The package this test runs against holds no `sys.exit` call, in any module."""
    assert _findings(PACKAGE_DIRECTORY) == ()


def test_the_census_reads_every_module_the_package_holds():
    """The zero above is a census over a real population: the modules read include the root and the configuration module."""
    modules = {module.relative_to(PACKAGE_DIRECTORY).as_posix() for module in PACKAGE_DIRECTORY.rglob("*.py")}

    assert {"__init__.py", "configuration.py"} <= modules


def test_the_census_names_the_module_that_exits(tmp_path):
    """A module added to a copy of the package that calls `sys.exit` is named, with the line it calls it on."""
    copy = _copy_of_the_package(tmp_path)
    (copy / "stops_the_run.py").write_text(EXITING_MODULE, encoding="utf-8")

    assert _findings(copy) == (f"stops_the_run.py:{EXITING_LINE}",)


def test_the_census_ignores_a_function_merely_named_exit(tmp_path):
    """A call of a local function named `exit`, or of another module's attribute of that name, is not a `sys.exit`."""
    copy = _copy_of_the_package(tmp_path)
    (copy / "other_exit.py").write_text(OTHER_EXIT_MODULE, encoding="utf-8")

    assert _findings(copy) == ()
