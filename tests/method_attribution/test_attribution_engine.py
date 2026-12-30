"""The engine proof: the shipped rules, one fixture body, and what a real run records.

The resolution and the record are each tested directly elsewhere, over values a test hands them. This file
runs neither: it builds a committed copy of the toolkit, writes into that copy a pair module, a register and
one body, and lets the engine run the shipped graph rows over the run-start record. What the run leaves
behind — the entry file a rule's job wrote and the citation record its attribution row rendered from it — is
the answer, so a body that is never called, a tag a caller records outside the recording scope, or a runner
that writes the files in another order is visible here and in no direct test.

The fixture is the smallest one that answers both questions. Two pairs hold four functions, each one side of
one pair and each carrying its own method tag, so a body that calls both pairs under one selection makes the
record name exactly the sides it called. The selection is the run-wide form the dispatch module states: the
first pair is switched to its legacy side and the second keeps the current one, which is the shape a run
measures one pair against the current code of the rest.

A second question is the engine's own: a rule whose outputs already exist reruns only when its caller says
so, and a body that fails leaves the records the previous run wrote in the rule's directory, because neither
record is a declared output the engine clears. The last arm drives exactly that state, so the section a
reader opens is shown to come from the run that succeeded rather than from the one that failed.

The mode arm covers all three bindings. `local` runs the engine on this host; `batch_job` runs it with the
SLURM executor, so every rule is a job the shim submits and whose state the shim reports; and
`1_job_many_srun_tasks` writes the mode table's allocation script and runs it through the shim's synchronous
`sbatch --wait`, so the whole graph runs inside one job.
"""

from __future__ import annotations

import json
import os
import subprocess
from pathlib import Path

import pytest

from multidriver_swg.run_configuration.main_configuration import MainConfiguration
from multidriver_swg.workflow import modes
from multidriver_swg.workflow.graph import GRAPH
from tests.workflow.conftest import (
    PROJECT,
    Estate,
    ToolkitCopy,
    commit_all,
    commit_stub_documents,
    committed_copy,
    run_engine,
    write_record,
)
from tests.workflow.test_ruling_stop import stubbed_bodies

# The rule the fixture body replaces. It is the first row after both checkpoints and one target of the full
# target list, so a forced rerun of it reaches the attribution row, which attributes its artifact.
FIXTURE_RULE = "combined_event_identification"

# The two pairs the fixture states, and the four identifiers their sides carry.
PAIR_A = "fixture-pair-a"
PAIR_B = "fixture-pair-b"
A_PRE = "fixture-a-pre"
A_CURRENT = "fixture-a-current"
B_PRE = "fixture-b-pre"
B_CURRENT = "fixture-b-current"

# The files a run leaves behind, by the names the graph's own constants hold.
ENTRY_FILE = "method_entries.json"
RECORD = "method_citations.json"
SECTION = "citation_section.html"
IDENTITY_FILE = "implementation_identity.json"

REGISTER_HEADER = 'rule = "method-register"\nschema = "1.0"\ncontent_revision = 4\n'

# The account the SLURM shim lists. The executor validates the configured account against `sacctmgr` before
# its first submission, and the shim answers with this one name, so a run over the shim must declare it.
SHIM_ACCOUNT = "shim"

SHIM_DIRECTORY = Path(__file__).resolve().parents[1] / "workflow" / "slurm_shim"

FIXTURE_PAIRS = f'''
"""The fixture's two pairs: four functions, each one side of one pair, each carrying its own method tag."""

from multidriver_swg.method_attribution import implements_method
from multidriver_swg.pairs import pair_side


@pair_side(pair="{PAIR_A}", side="pre_refactor")
@implements_method("{A_PRE}")
def first_pair_legacy(value: float) -> float:
    """The legacy side of the first pair."""
    return value + 1.0


@pair_side(pair="{PAIR_A}", side="current")
@implements_method("{A_CURRENT}")
def first_pair_current(value: float) -> float:
    """The current side of the first pair."""
    return value * 2.0


@pair_side(pair="{PAIR_B}", side="pre_refactor")
@implements_method("{B_PRE}")
def second_pair_legacy(value: float) -> float:
    """The legacy side of the second pair."""
    return value - 1.0


@pair_side(pair="{PAIR_B}", side="current")
@implements_method("{B_CURRENT}")
def second_pair_current(value: float) -> float:
    """The current side of the second pair."""
    return value / 2.0
'''

FIXTURE_BODY = f'''

def _fixture_body(context: RuleContext) -> None:
    """Call the side the fixture selection names for each pair, then write the rule's declared outputs.

    The selection switches the FIRST pair to its legacy side and leaves the second on the run's default, so
    the two tags the job records are one side of each pair. The markers in the working directory let an arm
    drive the same committed body through a failure and a second successful run without another commit: a
    marker file is not a declared output and no rule's text changes when it appears.
    """
    import multidriver_swg.fixture_pairs
    from multidriver_swg.dispatch import SideSelection, function_for

    if Path("fixture_body_fails").exists():
        raise RuntimeError("the fixture body was asked to fail")
    selection = SideSelection(per_pair={{{PAIR_A!r}: "pre_refactor"}})
    if not Path("fixture_second_variant").exists():
        function_for({PAIR_A!r}, selection)(1.0)
    function_for({PAIR_B!r}, selection)(1.0)
    for output in context.outputs:
        path = Path(output)
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(b"")


RULE_BODIES[{FIXTURE_RULE!r}] = RuleBody("fixture-proof", _fixture_body)
'''


def _entry(identifier: str) -> str:
    """One register entry for `identifier`, carrying the fields a named entry needs and no relation."""
    return (
        "\n[[entry]]\n"
        f'id = "{identifier}"\n'
        'type = "book"\n'
        f'title = "The fixture work {identifier}"\n'
        'author = [{ family = "Fixture", given = "A" }]\n'
        "issued = { date-parts = [[1958]] }\n"
        f'URL = "https://example.org/{identifier}"\n'
        'policy = "on-exercise"\n'
        "equations = []\n"
    )


def _targets() -> list[str]:
    """The full target list: the first declared output of every row of the shipped graph."""
    return [f"{spec.name}/{spec.outputs[0]}" for spec in GRAPH]


def _estate(tmp_path: Path, toolkit: ToolkitCopy) -> Estate:
    """A temporary estate whose project directory declares the copy's commit and whose bindings resolve."""
    root = tmp_path / "estate"
    project_directory = root / "projects" / "smoke"
    project_directory.mkdir(parents=True)
    (root / "config").mkdir(parents=True)
    run_output = tmp_path / "run"
    run_output.mkdir()

    bindings = root / "config" / "paths_test.toml"
    bindings.write_text(
        'rule = "path-bindings:1"\n\n[paths]\n'
        f'"{PROJECT}.project_directory" = "{project_directory}"\n'
        f'"{PROJECT}.run_output" = "{run_output}"\n',
        encoding="utf-8",
    )
    (project_directory / "toolkit_revision.toml").write_text(
        f'rule = "toolkit-revision:1"\ncommit = "{toolkit.commit}"\n', encoding="utf-8"
    )
    configuration = root / "config" / "run.toml"
    configuration.write_text(
        'rule = "main-configuration:1"\n'
        f'estate_root = "{root}"\n'
        'bindings = "config/paths_test.toml"\n'
        f'project = "{PROJECT}"\n'
        'mode = "local"\n'
        "seed = 12345\n\n"
        '[event_occurrence_modelling]\nyear_start = "01-01"\nmissing_day_limit = 10\nsynthetic_years = 1000\nreserve = 0.5\ndraw_limit = 1000000\n\n[marginal_distribution_fitting]\n'
        'fit_metric_set = "real-space-likelihood"\n'
        'gof_pvalue_calibration = "parametric-bootstrap"\n'
        "pvalue_thresholds = [0.05, 0.1]\n\n"
        "[local]\ncores = 1\n",
        encoding="utf-8",
    )
    return Estate(
        root=root,
        project_directory=project_directory,
        configuration=configuration,
        bindings=bindings,
        run_output=run_output,
    )


def _fixture_copy(destination: Path) -> ToolkitCopy:
    """A committed copy of the toolkit carrying the fixture's pairs, register and body.

    The rows other than the fixture rule and the attribution row run stubs over the shared eight-year
    record, so the graph runs to its end without a real body reading the fixture rule's empty outputs.
    """
    toolkit = commit_stub_documents(stubbed_bodies(committed_copy(destination)), {}, {})
    (toolkit.package / "fixture_pairs.py").write_text(FIXTURE_PAIRS, encoding="utf-8")

    register = toolkit.package / "method_attribution" / "method_register.toml"
    register.write_text(
        REGISTER_HEADER + "".join(_entry(name) for name in sorted((A_PRE, A_CURRENT, B_PRE, B_CURRENT))),
        encoding="utf-8",
    )

    bodies = toolkit.package / "workflow" / "rule_bodies.py"
    bodies.write_text(bodies.read_text(encoding="utf-8") + FIXTURE_BODY, encoding="utf-8")
    commit = commit_all(toolkit.root, "the engine proof's fixture")
    return ToolkitCopy(root=toolkit.root, package=toolkit.package, snakefile=toolkit.snakefile, commit=commit)


@pytest.fixture
def fixture_copy(tmp_path: Path) -> ToolkitCopy:
    """The committed copy the arms run the engine over, built once per arm."""
    return _fixture_copy(tmp_path / "toolkit")


@pytest.fixture
def fixture_estate(tmp_path: Path, fixture_copy: ToolkitCopy) -> Estate:
    """The estate the arms declare their target list through."""
    return _estate(tmp_path, fixture_copy)


def _recorded(estate: Estate) -> dict[str, object]:
    """The citation record the attribution row wrote, read as one JSON object."""
    return json.loads((estate.run_output / "method_attribution" / RECORD).read_text(encoding="utf-8"))


def _named(estate: Estate) -> list[str]:
    """The identifiers the citation record names, in the order the record states them."""
    entries = _recorded(estate)["entries"]
    assert isinstance(entries, list)
    return [str(entry["id"]) for entry in entries]


def _entries(estate: Estate) -> list[str]:
    """The identifiers the fixture rule's entry file holds, read as the document it is."""
    document = json.loads((estate.run_output / FIXTURE_RULE / ENTRY_FILE).read_text(encoding="utf-8"))
    return list(document["entries"])


def _run(toolkit: ToolkitCopy, estate: Estate) -> None:
    """Run the engine over the full target list, refusing a run that did not complete."""
    write_record(estate, _targets(), stub_graph=True)
    completed = run_engine(toolkit, estate, cache_root=estate.run_output.parent / "cache")
    assert completed.returncode == 0, completed.stderr


def test_the_run_names_the_legacy_side_of_one_pair_and_the_current_side_of_the_other(
    fixture_copy: ToolkitCopy, fixture_estate: Estate
):
    """Property: the citation record names the tagged function the body called for each pair, and neither function it did not call.

    Class: the shipped graph run with the full target list over a fixture body that calls both pairs under
    one selection — the first pair on its legacy side, the second on its current one. Why: the question is
    which published methods a run used, and the answer is decided by what the body CALLED, so a record built from
    the register, from the selection's sides, or from both sides of a pair would name a method the run never
    reached. Killed by: recording a tag at decoration rather than at call, resolving the side from the
    default rather than the override, or attributing every registered entry. Second correct implementation:
    reading the instrument's own section rather than the record; the same two identifiers result.
    """
    _run(fixture_copy, fixture_estate)

    assert _entries(fixture_estate) == sorted((A_PRE, B_CURRENT))
    assert _named(fixture_estate) == sorted((A_PRE, B_CURRENT))


def test_a_second_invocation_that_keeps_the_rule_s_outputs_names_the_same_entries(
    fixture_copy: ToolkitCopy, fixture_estate: Estate, tmp_path: Path
):
    """Property: rerunning the fixture rule with its outputs kept writes the same entry file, and the record names the same two identifiers.

    Class: the same copy and estate, run twice with the fixture rule forced on the second invocation. Why: a
    kept output must not change what a run attributes, so the record must be a function of what
    the body records and not of how many times the rule ran; a scope that accumulated across runs, or an
    entry file appended to rather than replaced, would name a method twice or a stale one. Killed by:
    opening the recording scope without clearing it, or writing the entry file before the body records.
    """
    _run(fixture_copy, fixture_estate)
    first = _entries(fixture_estate)

    write_record(fixture_estate, _targets(), stub_graph=True)
    completed = run_engine(
        fixture_copy,
        fixture_estate,
        cache_root=tmp_path / "cache-second",
        extra_arguments=("--forcerun", FIXTURE_RULE),
    )

    assert completed.returncode == 0, completed.stderr
    assert _entries(fixture_estate) == first
    assert _named(fixture_estate) == sorted((A_PRE, B_CURRENT))


def test_a_failed_body_then_a_successful_rerun_leaves_the_section_reading_the_rerun(
    fixture_copy: ToolkitCopy, fixture_estate: Estate, tmp_path: Path
):
    """Property: after a body that fails, a successful rerun's entry file is the one the section reads.

    Class: the state the engine leaves after a failed job. The records a rule writes are not declared
    outputs, so a failing body leaves the entry file and the identity the earlier run wrote, beside outputs
    the engine may itself have cleared. Why: the section is the run's statement of which methods it used, and
    a section rendered from the dead run's file would report a method this run never called. Killed by: an
    attribution body that reads the producer's file without the run that wrote it, an entry file opened for
    append, or a section rendered before the producer's job wrote its record. Second correct implementation:
    forcing the attribution row alone and reading the same page; the second run's identifier is the one that
    appears.
    """
    _run(fixture_copy, fixture_estate)
    assert _named(fixture_estate) == sorted((A_PRE, B_CURRENT))

    marker = fixture_estate.run_output / "fixture_body_fails"
    marker.write_text("", encoding="utf-8")
    write_record(fixture_estate, _targets(), stub_graph=True)
    failed = run_engine(
        fixture_copy,
        fixture_estate,
        cache_root=tmp_path / "cache-failed",
        extra_arguments=("--forcerun", FIXTURE_RULE),
    )

    assert failed.returncode != 0
    assert _entries(fixture_estate) == sorted((A_PRE, B_CURRENT))

    marker.unlink()
    (fixture_estate.run_output / "fixture_second_variant").write_text("", encoding="utf-8")
    write_record(fixture_estate, _targets(), stub_graph=True)
    rerun = run_engine(
        fixture_copy,
        fixture_estate,
        cache_root=tmp_path / "cache-rerun",
        extra_arguments=("--forcerun", FIXTURE_RULE),
    )

    assert rerun.returncode == 0, rerun.stderr
    assert _entries(fixture_estate) == [B_CURRENT]
    assert _named(fixture_estate) == [B_CURRENT]
    section = (fixture_estate.run_output / "method_attribution" / SECTION).read_text(encoding="utf-8")
    assert B_CURRENT in section
    assert A_PRE not in section


def _write_mode(estate: Estate, mode: str) -> MainConfiguration:
    """Rewrite the estate's configuration into `mode`, and return the configuration it states.

    The mode and its one mode table are the whole difference between the three runs; every other value the
    configuration states is the estate's. The account is the shim's, because the executor validates it
    against the account list before it submits anything.
    """
    head = estate.configuration.read_text(encoding="utf-8").split("\n[local]", 1)[0]
    head = head.replace('mode = "local"', f'mode = "{mode}"')
    if mode == "local":
        table = "\n[local]\ncores = 1\n"
    elif mode == "batch_job":
        table = (
            f'\n[slurm]\npartition = "compute"\naccount = "{SHIM_ACCOUNT}"\njobs = 2\n\n'
            "[slurm.default]\ncpus = 1\nmemory_mb = 1000\ntime_minutes = 60\n\n"
            "[slurm.engine]\ncpus = 1\nmemory_mb = 1000\ntime_minutes = 60\n"
        )
    else:
        table = (
            f'\n[slurm]\npartition = "compute"\naccount = "{SHIM_ACCOUNT}"\n\n'
            "[slurm.default]\ncpus = 1\nmemory_mb = 1000\ntime_minutes = 60\n\n"
            "[slurm.allocation]\ncpus = 2\nmemory_mb = 4000\ntime_minutes = 60\n"
            "engine_cpus = 1\nengine_memory_mb = 1000\n"
        )
    estate.configuration.write_text(head.rstrip("\n") + "\n" + table, encoding="utf-8")
    return MainConfiguration.load(estate.configuration)


def _start_in_mode(toolkit: ToolkitCopy, estate: Estate, mode: str, tmp_path: Path) -> subprocess.CompletedProcess[str]:
    """Start the run in `mode` the way the mode table says it starts, through the SLURM shim.

    `local` runs the engine here; `batch_job` runs it here with the SLURM executor, so every job is a
    submission the shim answers; and `1_job_many_srun_tasks` writes the allocation script the mode table
    composes and runs it through the shim's `sbatch --wait`, which is one job over the allocation's CPUs.
    """
    configuration = _write_mode(estate, mode)
    write_record(estate, _targets(), stub_graph=True)
    if mode == "local":
        return run_engine(toolkit, estate, cache_root=tmp_path / "cache")
    path = str(SHIM_DIRECTORY) + os.pathsep + os.environ.get("PATH", "")
    if mode == "batch_job":
        return run_engine(
            toolkit,
            estate,
            cache_root=tmp_path / "cache",
            extra_arguments=modes.engine_arguments(configuration),
            extra_environment={"PATH": path, "SHIM_STATE_DIR": str(tmp_path / "slurm_state")},
        )
    script = estate.run_output / modes.BATCH_SCRIPT_NAME
    script.write_text(
        modes.engine_batch_script(
            configuration,
            snakefile=toolkit.snakefile,
            run_output=estate.run_output,
            log_path=estate.run_output / "engine.log",
        ),
        encoding="utf-8",
    )
    return subprocess.run(
        ["sbatch", "--wait", str(script)],
        cwd=estate.run_output,
        env={**os.environ, "PATH": path, "SHIM_STATE_DIR": str(tmp_path / "slurm_state")},
        capture_output=True,
        text=True,
    )


@pytest.mark.parametrize("mode", ["local", "batch_job", "1_job_many_srun_tasks"])
def test_the_same_target_list_gives_the_same_entries_in_each_binding(
    mode: str, tmp_path: Path, fixture_copy: ToolkitCopy, fixture_estate: Estate
):
    """Property: all three launch bindings record the same two identifiers over the same target list.

    Class: each binding's own start path — the engine on this host, the SLURM executor over the shim's
    submissions and status queries, and the allocation's script run through the shim's synchronous
    submission — over one copy, one estate and one target list. Why: a mode must not change what a run
    attributes, and the launch binding is the only difference between them; a record that read the mode, a
    body that ran in another environment, or a binding that started another target list would differ here and
    nowhere else. Killed by: recording the mode in the record, or a binding that starts a different target
    list. Second correct implementation: reading the entry file alone; the same two identifiers result.
    """
    completed = _start_in_mode(fixture_copy, fixture_estate, mode, tmp_path)

    assert completed.returncode == 0, completed.stderr
    assert _named(fixture_estate) == sorted((A_PRE, B_CURRENT))
