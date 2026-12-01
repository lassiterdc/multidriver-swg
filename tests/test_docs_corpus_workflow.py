"""Tests that the documentation corpus job keeps its promises: run on every push, run every page check, install the declared environment.

The job's deliverable is its text, so this file reads the workflow as text with the reader
`tests/test_whole_suite_workflow.py` carries -- not a second reader, which would answer the same
questions differently. Every command is compared by EQUALITY: a run step that gains `-k` or a path,
and an install step that installs another group, keep the line's shape while running something else.

The install command is read from the whole-suite job's test module at call time rather than copied
here, so the line is stated once in the test tree; a copy of that module carrying another command
fails this file's own test with nothing else edited.

Every test here is NEW CAPABILITY, because the workflow and its pin are new. Each docstring names
the plausible wrong file the test is red against, the consequence that makes the property required,
the production change that makes the test fail, and a materially different correct file under which
the assertion still passes.
"""

from __future__ import annotations

from collections.abc import Callable
from pathlib import Path

import pytest

from tests import test_whole_suite_workflow
from tests.test_whole_suite_workflow import _gating_entries, _parse

REPOSITORY = Path(__file__).resolve().parents[1]
WORKFLOW = REPOSITORY / ".github" / "workflows" / "docs-corpus.yml"

NAME = "Documentation corpus"
JOB = "docs-corpus"
PYTHON_STEP = "Set up Python"
INSTALL_STEP = "Install the toolkit and the test runner"
RUN_STEP = "Run the documentation corpus"
RUN_COMMAND = "python -m pytest -p no:cacheprovider -ra -m docs_corpus"
PYTHON_VERSION = "3.11"


def _trigger_problems(triggers: object) -> list[str]:
    """Every promise the `on:` block breaks, one sentence per promise."""
    if not isinstance(triggers, dict):
        return [f"the triggers are {triggers!r}"]
    issues: list[str] = []
    if sorted(triggers) != ["push"]:
        issues.append(f"the triggers are {sorted(triggers)}, not only push")
    push = triggers.get("push")
    if not isinstance(push, dict):
        return [*issues, f"the push trigger is {push!r}"]
    if push.get("branches") != ["**"]:
        issues.append(f"the branch trigger is {push.get('branches')!r}, not every branch")
    if push.get("tags") != ["**"]:
        issues.append(f"the tag trigger is {push.get('tags')!r}, not every tag")
    extra = sorted(set(push) - {"branches", "tags"})
    if extra:
        issues.append(f"the push trigger carries {extra}, so it filters the push")
    return issues


def _job_problems(jobs: object, install_command: str) -> list[str]:
    """Every promise the job breaks, one sentence per promise."""
    if not isinstance(jobs, dict) or sorted(jobs) != [JOB]:
        names = sorted(jobs) if isinstance(jobs, dict) else jobs
        return [f"the job ids are {names}, not only {JOB!r}"]
    job = jobs[JOB]
    if not isinstance(job, dict):
        return [f"the job {JOB!r} is {job!r}"]
    steps = job.get("steps")
    if not isinstance(steps, list) or not all(isinstance(step, dict) for step in steps):
        return [f"the job's steps are {steps!r}"]
    issues: list[str] = []
    # An `env:` entry can narrow the run while the command stays the pinned literal: `PYTEST_ADDOPTS:
    # -k harness` reaches pytest exactly as a `-k` on the command line does, and the job still reports
    # a pass. No step of this workflow declares an environment, so any `env:` under the job is refused.
    if "env" in job:
        issues.append("the job carries an `env:` entry, which can narrow the run")
    for step in steps:
        if "env" in step:
            issues.append(f"step {step.get('name')!r} carries an `env:` entry, which can narrow the run")
    by_name = {step.get("name"): step for step in steps}
    install = by_name.get(INSTALL_STEP)
    if install is None:
        issues.append(f"the job has no step named {INSTALL_STEP!r}")
    elif install.get("run") != install_command:
        issues.append(f"the install step runs {install.get('run')!r}, not the whole-suite install command")
    run = by_name.get(RUN_STEP)
    if run is None:
        issues.append(f"the job has no step named {RUN_STEP!r}")
    elif run.get("run") != RUN_COMMAND:
        issues.append(f"the run step's command is {run.get('run')!r}, not {RUN_COMMAND!r}")
    commands = [step.get("run") for step in steps if isinstance(step.get("run"), str)]
    if len(commands) != 2:
        issues.append(f"the job runs {len(commands)} commands, not the install and the corpus run")
    setup = by_name.get(PYTHON_STEP)
    if setup is None:
        issues.append(f"the job has no step named {PYTHON_STEP!r}")
    else:
        with_block = setup.get("with")
        version = with_block.get("python-version") if isinstance(with_block, dict) else None
        if version != PYTHON_VERSION:
            issues.append(f"the Python version is {version!r}, not {PYTHON_VERSION!r}")
    return issues


def problems(text: str, *, install_command: str | None = None) -> list[str]:
    """Every promise `text` breaks, one sentence per promise; an empty list is the file as it should be."""
    expected_install = test_whole_suite_workflow.INSTALL_COMMAND if install_command is None else install_command
    try:
        workflow = _parse(text)
    except AssertionError as failure:
        return [f"the file does not read as a workflow: {failure}"]
    issues: list[str] = []
    if sorted(workflow) != ["jobs", "name", "on", "permissions"]:
        issues.append(f"the file's top-level keys are {sorted(workflow)}")
    if workflow.get("name") != NAME:
        issues.append(f"the workflow's name is {workflow.get('name')!r}, not {NAME!r}")
    issues.extend(_trigger_problems(workflow.get("on")))
    if workflow.get("permissions") != {"contents": "read"}:
        issues.append(f"the permissions are {workflow.get('permissions')!r}, not contents: read")
    issues.extend(_job_problems(workflow.get("jobs"), expected_install))
    for location, value in _gating_entries(workflow):
        issues.append(f"`{location}` gates the job with {value!r}")
    return issues


def test_the_file_breaks_no_promise() -> None:
    """Property: the committed workflow is the one the job promises — every push, every page check, one install.

    Class: NEW CAPABILITY — the plausible wrong file adds a `paths:` filter, drops the tag trigger
    or adds `continue-on-error`, and each of those reads as a green job that skips work.
    Why: a job whose selection or install drifts reports a pass over less than the corpus, and the
    rule that would require it cannot tell the difference.
    Kills: any of the mutations the parametrised test below applies.
    Second implementation: a pin written as assertions directly, with no `problems` list, passes on
    this file and reds on the same mutations.
    """
    assert problems(WORKFLOW.read_text(encoding="utf-8")) == []


def test_the_python_step_installs_the_floor_the_install_check_tests() -> None:
    """Property: the job runs the Python version `requires-python` states.

    Class: NEW CAPABILITY — the plausible wrong file pins a version the install check never tests,
    so a floor regression passes both jobs.
    Why: the corpus runs the toolkit at the same floor the install check builds, and a version
    nobody tests is not a floor.
    Kills: changing the step's `python-version`.
    Second implementation: a pin reading the value out of `pyproject.toml` instead of a literal
    asserts the same version.
    """
    workflow = _parse(WORKFLOW.read_text(encoding="utf-8"))
    job = workflow["jobs"][JOB]
    steps = {step.get("name"): step for step in job["steps"]}
    assert steps[PYTHON_STEP]["with"]["python-version"] == PYTHON_VERSION


@pytest.mark.parametrize(
    ("expected", "broken"),
    [
        (
            "the push trigger carries ['paths']",
            lambda text: text.replace('    branches: [ "**" ]', '    branches: [ "**" ]\n    paths: [ "docs/**" ]'),
        ),
        ("the tag trigger is None", lambda text: text.replace('    tags: [ "**" ]\n', "")),
        (
            "the job ids are ['documentation-corpus']",
            lambda text: text.replace("  docs-corpus:", "  documentation-corpus:"),
        ),
        (
            "the run step's command is",
            lambda text: text.replace("-m docs_corpus", "-m docs_corpus -k harness"),
        ),
        (
            "gates the job with 'true'",
            lambda text: text.replace(
                "      - name: Run the documentation corpus",
                "      - name: Run the documentation corpus\n        continue-on-error: true",
            ),
        ),
        (
            "the install step runs",
            lambda text: text.replace("--group test", "--group test --no-build-isolation"),
        ),
        (
            "the workflow's name is 'Documentation corpus job'",
            lambda text: text.replace("name: Documentation corpus", "name: Documentation corpus job"),
        ),
        (
            "the job carries an `env:` entry",
            lambda text: text.replace(
                "    runs-on: ubuntu-latest\n",
                "    env:\n      PYTEST_ADDOPTS: -k harness\n    runs-on: ubuntu-latest\n",
            ),
        ),
    ],
)
def test_the_pin_refuses_a_file_that_breaks_one_promise(expected: str, broken: Callable[[str], str]) -> None:
    """Property: each copy below changes one thing, and the pin names that thing rather than passing it.

    Class: NEW CAPABILITY — the plausible wrong pin asserts only the names it expects to find, so a
    `paths:` filter or a `-k` narrows the run and the pin stays green.
    Why: the pin is what makes the workflow's promises checkable by a party that did not write it,
    and a pin that passes a narrowed copy certifies the narrowing.
    Kills: any one of the eight mutations failing to produce its named problem.
    Second implementation: a pin comparing parsed values with `assert` statements directly reports
    the same eight failures.
    """
    text = WORKFLOW.read_text(encoding="utf-8")
    assert problems(text) == []
    issues = problems(broken(text))
    assert any(expected in issue for issue in issues), issues


def test_the_install_command_is_the_whole_suite_module_s_own_line() -> None:
    """Property: a copy of the whole-suite test module carrying another command fails this pin unchanged.

    Class: NEW CAPABILITY — the plausible wrong pin carries its own copy of the install line, so the
    two lines drift apart while both pins stay green.
    Why: the install environment is declared once in the test tree, and a second copy is a second
    declaration.
    Kills: reading the command from a literal in this module instead of the whole-suite module.
    Second implementation: a pin importing the constant by name and comparing it at call time fails
    the same substituted command.
    """
    text = WORKFLOW.read_text(encoding="utf-8")
    assert problems(text) == []
    issues = problems(text, install_command=test_whole_suite_workflow.INSTALL_COMMAND + " --no-deps")
    assert any("the install step runs" in issue for issue in issues), issues
