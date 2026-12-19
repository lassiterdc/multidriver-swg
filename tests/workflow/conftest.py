"""Fixtures for the workflow tests: a committed copy of the toolkit, a temporary estate, and an engine runner.

The graph-start gate reads the checkout that HOLDS the running package, so a test that ran the engine from
this working tree would be gated by this tree's own commit and its uncommitted files. The `toolkit_copy`
fixture builds the tree the gate is given instead: the working `src/multidriver_swg` and `.gitignore`
copied into a fresh repository and committed, so the running package is a clean checkout at a commit the
test can declare. Each refusal is then reached by changing exactly one fact of that copy or of the estate.

`estate` builds the temporary estate the record's configuration resolves through: a binding document, the
project directory with its revision declaration, the main configuration, and the run output directory.

Every engine run sets `XDG_CACHE_HOME` to a directory under the test's own temporary tree, because a plain
run writes a source cache under the user's cache directory and no test may write a shared one.

The helpers below are imported by the tests as `tests.workflow.conftest`; they are not fixtures because a
record is a value a test varies per call rather than a resource with a lifetime.
"""

from __future__ import annotations

import datetime
import json
import os
import re
import shutil
import subprocess
import sys
import tomllib
from collections.abc import Mapping
from dataclasses import dataclass, replace
from pathlib import Path

import pytest

from multidriver_swg.run_configuration.main_configuration import ComputeSystemTables

REPO_ROOT = Path(__file__).resolve().parents[2]

SOURCE_TREE = REPO_ROOT / "src" / "multidriver_swg"

PROJECT = "smoke.run"

RUN_START_FILE = "run_start.json"

# The selection document the shared engine baseline carries: the frequency choice for both fitted statistics and
# nothing else, so the fit checkpoint passes while no marginal class is modelled.
BASELINE_SELECTION = """rule = "modelled-selection:4"

[frequency.trailing_mean.24h]
family = "genextreme"

[frequency.trailing_mean.12h]
family = "genextreme"

[stamp.inputs]
source = "test"

[stamp.seeds.swg]
run_seed = 1
spawn_key = [458101277, 1142124451]
wildcards = {}
bit_generator = "PCG64"
extensions = []

[stamp.identities.swg]
system = "swg"
implementation = "vine"
code_version = "0"
package_versions = { numpy = "2.4.6" }
"""

# The baseline tables, keyed by their top-level table name. A case overlay replaces one whole fragment rather than
# appending a second declaration of the same table.
BASELINE_TABLES: dict[str, str] = {
    "local": "[local]\ncores = 1\n",
    "event_occurrence_modelling": (
        "[event_occurrence_modelling]\n"
        'year_start = "01-01"\n'
        "missing_day_limit = 10\n"
        "synthetic_years = 1000\n"
        "reserve = 0.5\n"
        "draw_limit = 1000000\n"
    ),
    "marginal_distribution_fitting": (
        "[marginal_distribution_fitting]\n"
        'fit_metric_set = "legacy-scales"\n'
        'gof_pvalue_calibration = "legacy-screen"\n'
        "pvalue_thresholds = [0.05, 0.1]\n"
    ),
    "event_frequency_assessment": (
        "[event_frequency_assessment]\n"
        "plotting_convention = [0.44, 0.44]\n"
        "min_valid_replicate_share = 0.5\n"
        "bootstrap_replicates = 20\n"
        "\n[event_frequency_assessment.members]\n"
        "rain = true\n"
        "surge = true\n"
        "\n[event_frequency_assessment.methods.rain]\n"
        '24h = ["annual_maxima"]\n'
        "\n[event_frequency_assessment.methods.surge]\n"
        '12h = ["annual_maxima"]\n'
    ),
    "combined_event_identification": (
        "[combined_event_identification.rain]\n"
        'separation = "12h"\n'
        "inactive_level = 0.0\n"
        'missing_step = "inactive"\n'
        'long_event = { treatment = "none" }\n'
        'method = "multi_duration_return_period"\n'
        "\n[combined_event_identification.rain.methods.multi_duration_return_period]\n"
        'durations = ["24h"]\n'
        "return_period = 2.0\n"
        "candidate_floor = 12.7\n"
        "\n[combined_event_identification.rain.methods.multi_duration_return_period.threshold_sources]\n"
        '"trailing_mean@24h" = "fitted"\n'
        "\n[combined_event_identification.surge]\n"
        'separation = "12h"\n'
        "inactive_level = 0.0\n"
        'missing_step = "inactive"\n'
        'long_event = { treatment = "none" }\n'
        'method = "multi_duration_return_period"\n'
        "\n[combined_event_identification.surge.methods.multi_duration_return_period]\n"
        'durations = ["12h"]\n'
        "return_period = 2.0\n"
        "candidate_floor = 0.5\n"
        "\n[combined_event_identification.surge.methods.multi_duration_return_period.threshold_sources]\n"
        '"trailing_mean@12h" = "fitted"\n'
        "\n[combined_event_identification.combination]\n"
        'rule = "time_step_overlap"\n'
        "\n[combined_event_identification.commensurability]\n"
        'interval = "exact"\n'
        "confidence_level = 0.95\n"
        'unmodelled_count = "re_resolve"\n'
    ),
}

# The shared pre-selection series: five hourly days, with one overlapping burst pair.
_START = "2020-01-01T00:00:00"
_STEPS = 5 * 24


def _with_bursts(bursts: tuple[tuple[int, int, float], ...]) -> list[float]:
    """Return `_STEPS` hourly values holding one constant burst per `(first_hour, hours, value)`."""
    values = [0.0] * _STEPS
    for first_hour, hours, value in bursts:
        for index in range(first_hour, first_hour + hours):
            values[index] = value
    return values


_RAIN_SERIES = {
    "start": _START,
    "step": "1h",
    "unit": "mm/hr",
    "values": _with_bursts(((5, 24, 12.0),)),
}

_SURGE_SERIES = {
    "start": _START,
    "step": "1h",
    "unit": "ft",
    "values": _with_bursts(((10, 12, 5.0),)),
}

_BASELINE_PRE_SELECTION = {
    "schema": 1,
    "rain": {"gauge": _RAIN_SERIES},
    "surge": {"gauge": _SURGE_SERIES},
    "covered_day_calendar": [
        (datetime.date(2020, 1, 1) + datetime.timedelta(days=day)).isoformat() for day in range(5)
    ],
}

# The shared assembled record: the fit rows' candidate statistics over eight record years, the merged series the
# assembled composition selects from, and the empty selected_events and merged_events fields both variables'
# candidate-phase methods leave unused.
_BASELINE_RAIN_CANDIDATES = {
    "floor": 12.7,
    "events": [
        {
            "event": f"rain-{year}-01-15T00",
            "start": f"{year}-01-15T00:00:00",
            "end": f"{year}-01-15T12:00:00",
            "statistics": {"trailing_mean@24h": 0.8 + 0.1 * offset},
        }
        for offset, year in enumerate(range(1997, 2005))
    ],
}

_BASELINE_SURGE_CANDIDATES = {
    "floor": 0.5,
    "events": [
        {
            "event": f"surge-{year}-01-15T00",
            "start": f"{year}-01-15T00:00:00",
            "end": f"{year}-01-15T12:00:00",
            "statistics": {"trailing_mean@12h": 0.9 + 0.1 * offset},
        }
        for offset, year in enumerate(range(1997, 2005))
    ],
}

_BASELINE_OBSERVED_RECORD = {
    "schema": {"name": "observed-record", "version": 1},
    "assembled_candidates": {"rain": _BASELINE_RAIN_CANDIDATES, "surge": _BASELINE_SURGE_CANDIDATES},
    "covered_day_calendar": [
        (datetime.date(1997, 1, 1) + datetime.timedelta(days=day)).isoformat()
        for day in range((datetime.date(2005, 1, 1) - datetime.date(1997, 1, 1)).days)
    ],
    "rain_series": _RAIN_SERIES,
    "surge_series": _SURGE_SERIES,
    "selected_events": {},
    "merged_events": [],
}

# The baseline stub documents, keyed by the stub row that writes each into its first output.
BASELINE_STUB_DOCUMENTS: dict[str, str] = {
    "observed_record_pre_selection": json.dumps(_BASELINE_PRE_SELECTION, indent=2) + "\n",
    "observed_record_assembly": json.dumps(_BASELINE_OBSERVED_RECORD, indent=2) + "\n",
}

_STUB_REQUIRED_ENTRIES_LINE = re.compile(r"^STUB_REQUIRED_ENTRIES:.*$", re.MULTILINE)
_STUB_DOCUMENTS_LINE = re.compile(r"^STUB_DOCUMENTS:.*$", re.MULTILINE)

_COMPUTE_SYSTEM_TABLE_NAMES = (
    "marginal_distribution_fitting",
    "event_occurrence_modelling",
    "event_frequency_assessment",
    "combined_event_identification",
)


def baseline_compute_system_tables() -> dict[str, object]:
    """Return the baseline compute-system tables in their run-start document form."""
    parsed: dict[str, object] = {}
    for name in _COMPUTE_SYSTEM_TABLE_NAMES:
        parsed.update(tomllib.loads(BASELINE_TABLES[name]))
    return ComputeSystemTables.from_document(parsed, "workflow test baseline").to_document()


def configuration_text(
    *,
    estate_root: Path,
    bindings: str = "config/paths_test.toml",
    project: str = PROJECT,
    mode: str = "local",
    seed: int = 12345,
    overlay: Mapping[str, str | None] | None = None,
) -> str:
    """Return a main-configuration file over the baseline tables with `overlay` replacing whole tables.

    A value of `None` in `overlay` omits that table; no case appends a second declaration of a table.
    """
    tables = dict(BASELINE_TABLES)
    for name, fragment in (overlay or {}).items():
        if fragment is None:
            tables.pop(name, None)
        else:
            tables[name] = fragment
    header = (
        'rule = "main-configuration:1"\n'
        f'estate_root = "{estate_root}"\n'
        f'bindings = "{bindings}"\n'
        f'project = "{project}"\n'
        f'mode = "{mode}"\n'
        f"seed = {seed}\n\n"
    )
    return header + "\n".join(fragment.rstrip("\n") + "\n" for fragment in tables.values())


@dataclass
class ToolkitCopy:
    """A committed copy of the toolkit: its repository root, the package directory and the workflow file."""

    root: Path
    package: Path
    snakefile: Path
    commit: str


@dataclass(frozen=True)
class Estate:
    """A temporary estate: its root, the project directory, the configuration and the run output."""

    root: Path
    project_directory: Path
    configuration: Path
    bindings: Path
    run_output: Path


def _git(repository: Path, *arguments: str) -> str:
    """Run one git command in `repository` with a throwaway identity and return its trimmed standard output."""
    completed = subprocess.run(
        [
            "git",
            "-c",
            "user.name=workflow-test",
            "-c",
            "user.email=workflow-test@example.invalid",
            "-c",
            "commit.gpgsign=false",
            *arguments,
        ],
        cwd=repository,
        check=False,
        capture_output=True,
        text=True,
    )
    assert completed.returncode == 0, completed.stderr
    return completed.stdout.strip()


def committed_copy(destination: Path) -> ToolkitCopy:
    """Copy the working package, `.gitignore` and the worked example into `destination`, and commit them.

    The copy ignores `__pycache__` and `*.pyc`: they are compiled artifacts of the working tree, and a
    committed bytecode file would be an untracked-file refusal waiting to happen.

    `examples/worked_example/` rides in the copy because the example is a script a reader runs from a
    clone, so a test that runs it has to run the copy's own script over the copy's own fixture; adding it
    changes no existing caller, because it adds tracked files to a tree that was committed whole anyway.
    """
    package = destination / "src" / "multidriver_swg"
    package.parent.mkdir(parents=True)
    shutil.copytree(SOURCE_TREE, package, ignore=shutil.ignore_patterns("__pycache__", "*.pyc"))
    shutil.copytree(
        REPO_ROOT / "examples" / "worked_example",
        destination / "examples" / "worked_example",
        ignore=shutil.ignore_patterns("__pycache__", "*.pyc"),
    )
    shutil.copyfile(REPO_ROOT / ".gitignore", destination / ".gitignore")
    _git(destination, "init", "-q")
    _git(destination, "add", "-A")
    _git(destination, "commit", "-q", "-m", "toolkit copy")
    return ToolkitCopy(
        root=destination,
        package=package,
        snakefile=package / "workflow" / "Snakefile",
        commit=_git(destination, "rev-parse", "HEAD"),
    )


def write_record(
    estate: Estate,
    targets: list[str] | tuple[str, ...],
    *,
    judgement: str = "present",
    selection: str | None = BASELINE_SELECTION,
    configuration: Path | None = None,
    allow_mixed_versions: bool = False,
    seed: int = 12345,
    side_selection: dict[str, object] | None = None,
) -> Path:
    """Write a conforming run-start record into the estate's run output and return its path.

    `selection` is the selection document's text, written to the estate's project directory and recorded by
    absolute path; the default is `BASELINE_SELECTION`, and `None` records a run with no selection. The seed,
    the side selection and the compute-system tables default to the estate's own configuration values, with
    the tables taken from the shared keyed baseline map, so a caller that cares about none of them gets the
    record the preparing step would have written for that configuration.
    """
    selection_path = None
    if selection is not None:
        selection_path = estate.project_directory / "selection.toml"
        selection_path.write_text(selection, encoding="utf-8")
    document = {
        "format": "run-start:4",
        "main_configuration": str(configuration or estate.configuration),
        "targets": list(targets),
        "selection": None if selection_path is None else str(selection_path),
        "judgement": judgement,
        "compute_system_tables": baseline_compute_system_tables(),
        "seed": seed,
        "side_selection": side_selection or {"default_side": "current", "per_pair": {}},
        "allow_mixed_versions": allow_mixed_versions,
    }
    path = estate.run_output / RUN_START_FILE
    path.write_text(json.dumps(document, indent=2) + "\n", encoding="utf-8")
    return path


def install_stub_documents(
    toolkit: ToolkitCopy,
    estate: Estate,
    requirements: Mapping[str, tuple[str, ...]] | None = None,
    overlay: Mapping[str, str] | None = None,
) -> ToolkitCopy:
    """Write the shared stub documents and checkpoint requirements into `toolkit`'s copy, commit, and point `estate` at it.

    `requirements` sets `STUB_REQUIRED_ENTRIES`, and `overlay` replaces entries of the shared `STUB_DOCUMENTS`
    baseline key by key. The copy's `toolkit_revision.toml` is updated to the new commit, and the mutation is
    visible through the returned copy.
    """
    stubs_file = toolkit.package / "workflow" / "stubs.py"
    current = stubs_file.read_text(encoding="utf-8")
    required_document = dict(requirements or {})
    documents = {**BASELINE_STUB_DOCUMENTS, **(overlay or {})}
    text, required_count = _STUB_REQUIRED_ENTRIES_LINE.subn(
        lambda _: f"STUB_REQUIRED_ENTRIES: dict[str, tuple[str, ...]] = {required_document!r}", current, count=1
    )
    text, documents_count = _STUB_DOCUMENTS_LINE.subn(
        lambda _: f"STUB_DOCUMENTS: dict[str, str] = {documents!r}", text, count=1
    )
    assert required_count == 1, "the copy's stubs.py declares no STUB_REQUIRED_ENTRIES line"
    assert documents_count == 1, "the copy's stubs.py declares no STUB_DOCUMENTS line"
    if text != current:
        stubs_file.write_text(text, encoding="utf-8")
        toolkit.commit = commit_all(toolkit.root, "install stub documents")
    (estate.project_directory / "toolkit_revision.toml").write_text(
        f'rule = "toolkit-revision:1"\ncommit = "{toolkit.commit}"\n', encoding="utf-8"
    )
    return toolkit


def commit_all(repository: Path, message: str) -> str:
    """Commit every change in `repository` and return the new commit id."""
    _git(repository, "add", "-A")
    _git(repository, "commit", "-q", "-m", message)
    return _git(repository, "rev-parse", "HEAD")


def advance_commit(toolkit: ToolkitCopy, estate: Estate) -> ToolkitCopy:
    """Commit a change the engine does not see in any rule's text, and make the estate declare the new commit.

    The change is a comment line at the end of `stubs.py`, a callee of every rule body: the engine's code
    trigger reads the rendered `run:` text, so no rule is rebuilt by the new commit alone, while every
    identity a rule persists afterwards carries the new commit.
    """
    stubs_file = toolkit.package / "workflow" / "stubs.py"
    stubs_file.write_text(
        stubs_file.read_text(encoding="utf-8") + f"\n# a later commit, made after {toolkit.commit}\n",
        encoding="utf-8",
    )
    commit = commit_all(toolkit.root, "a later commit")
    (estate.project_directory / "toolkit_revision.toml").write_text(
        f'rule = "toolkit-revision:1"\ncommit = "{commit}"\n', encoding="utf-8"
    )
    return replace(toolkit, commit=commit)


def bind_three_keys(estate: Estate, selection: Path) -> None:
    """Rewrite the estate's binding document so it binds the three keys the pre-run step resolves."""
    estate.bindings.write_text(
        'rule = "path-bindings:1"\n\n[paths]\n'
        f'"{PROJECT}.project_directory" = "{estate.project_directory}"\n'
        f'"{PROJECT}.run_output" = "{estate.run_output}"\n'
        f'"{PROJECT}.selection" = "{selection}"\n',
        encoding="utf-8",
    )


def write_version_stacking(
    estate: Estate, *, rerun_rules: tuple[str, ...] = (), allow_mixed_versions: bool = False
) -> None:
    """Replace the configuration's `[version_stacking]` table with one holding the given values."""
    text = estate.configuration.read_text(encoding="utf-8")
    text = text.split("\n[version_stacking]", 1)[0].rstrip("\n") + "\n"
    text += (
        "\n[version_stacking]\n"
        f"rerun_rules = {json.dumps(list(rerun_rules))}\n"
        f"allow_mixed_versions = {'true' if allow_mixed_versions else 'false'}\n"
    )
    estate.configuration.write_text(text, encoding="utf-8")


def run_engine(
    toolkit: ToolkitCopy,
    estate: Estate,
    *,
    cache_root: Path,
    extra_arguments: tuple[str, ...] = (),
    extra_environment: dict[str, str] | None = None,
) -> subprocess.CompletedProcess[str]:
    """Run the engine over `toolkit`'s workflow file with the estate's output as its working directory.

    `extra_arguments` are appended after the fixed options, so a caller can ask for an engine behaviour the
    command never passes — the report flags a report test needs — while every test keeps one invocation and
    the engine's option order stays the engine's business rather than each test's.
    """
    environment = dict(os.environ)
    environment.pop("PYTHONPATH", None)
    environment["XDG_CACHE_HOME"] = str(cache_root)
    environment.update(extra_environment or {})
    return subprocess.run(
        [
            sys.executable,
            "-m",
            "snakemake",
            "--snakefile",
            str(toolkit.snakefile),
            "--directory",
            str(estate.run_output),
            "--cores",
            "1",
            "--profile",
            "none",
            "--workflow-profile",
            "none",
            *extra_arguments,
        ],
        cwd=estate.run_output,
        env=environment,
        capture_output=True,
        text=True,
    )


@pytest.fixture
def toolkit_copy(tmp_path: Path) -> ToolkitCopy:
    """A committed copy of the working toolkit, so the gate sees a clean checkout."""
    return committed_copy(tmp_path / "toolkit")


@pytest.fixture
def estate(tmp_path: Path, toolkit_copy: ToolkitCopy) -> Estate:
    """A temporary estate whose project directory declares `toolkit_copy`'s commit."""
    root = tmp_path / "estate"
    project_directory = root / "projects" / "smoke"
    project_directory.mkdir(parents=True)
    (root / "config").mkdir(parents=True)

    bindings = root / "config" / "paths_test.toml"
    bindings.write_text(
        f'rule = "path-bindings:1"\n\n[paths]\n"{PROJECT}.project_directory" = "{project_directory}"\n',
        encoding="utf-8",
    )

    (project_directory / "toolkit_revision.toml").write_text(
        f'rule = "toolkit-revision:1"\ncommit = "{toolkit_copy.commit}"\n', encoding="utf-8"
    )

    configuration = root / "config" / "run.toml"
    configuration.write_text(configuration_text(estate_root=root), encoding="utf-8")

    run_output = tmp_path / "run"
    run_output.mkdir()

    estate = Estate(
        root=root,
        project_directory=project_directory,
        configuration=configuration,
        bindings=bindings,
        run_output=run_output,
    )
    install_stub_documents(toolkit_copy, estate, {}, {})
    return estate


@pytest.fixture
def engine(tmp_path: Path):
    """Return the runner a test calls, with the engine's cache redirected under the test's tree."""

    def run(
        toolkit: ToolkitCopy,
        estate: Estate,
        *,
        extra_arguments: tuple[str, ...] = (),
        extra_environment: dict[str, str] | None = None,
    ) -> subprocess.CompletedProcess[str]:
        return run_engine(
            toolkit,
            estate,
            cache_root=tmp_path / "cache",
            extra_arguments=extra_arguments,
            extra_environment=extra_environment,
        )

    return run
