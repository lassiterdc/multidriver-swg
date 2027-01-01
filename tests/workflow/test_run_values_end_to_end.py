"""Check the run's two job-time values end to end: the seed and the side selection the record carries.

The record is the only channel from the preparing step to an engine parse and to every job, so these checks
read it as a file and then run the real engine over it. Three defects are invisible to a check of either
step alone: a value the record's form loses, a value the preparing step forgets to copy, and a value the
end-of-run step builds from something other than the record. Each produces a record that states something
the run did not do — a side nobody chose, or a stream nobody can replay.

The two refusals are the ones the form and the pair registry own: a record of the previous form, and an
override naming a pair no module registers. Both must stop the run before a record is written or a job is
scheduled.
"""

from __future__ import annotations

import json
from pathlib import Path

import pytest

import multidriver_swg.workflow.pre_run as pre_run
from multidriver_swg import pairs
from multidriver_swg.dispatch import SideSelection
from multidriver_swg.run_configuration.main_configuration import (
    ROUTE_PAIRS,
    ROUTE_SIDES,
    ComputeSystemTables,
    EventOccurrenceModellingConfiguration,
    MainConfiguration,
    MainConfigurationError,
    MarginalDistributionFittingConfiguration,
)
from multidriver_swg.run_configuration.provenance import read_identity
from multidriver_swg.workflow.cli import EXIT_REFUSED, main
from multidriver_swg.workflow.end_of_run import DIVERGENCE_HTML, DIVERGENCE_TEXT, END_OF_RUN_RECORD
from multidriver_swg.workflow.exercised_set import PROVENANCE_FILE, read_provenance
from multidriver_swg.workflow.graph import IDENTITY_FILE
from multidriver_swg.workflow.pre_run import PreRunError, prepare_run
from multidriver_swg.workflow.run_start import (
    RUN_START_FILE,
    RUN_START_RULE,
    RunStart,
    RunStartError,
    read_run_start,
)
from tests.workflow.conftest import (
    Estate,
    ToolkitCopy,
    bind_three_keys,
    commit_all,
)
from tests.workflow.test_ruling_stop import stubbed_merge_row


@pytest.fixture
def toolkit_copy(toolkit_copy: ToolkitCopy) -> ToolkitCopy:
    """The committed copy with the merge row's registered body removed, so the fit samples the shared stub record's candidates."""
    return stubbed_merge_row(toolkit_copy)


# The pair a run is asked to switch, and the side it runs instead. The identifier is the one the ledger
# carries, so the divergence report the record holds describes a pair both sides know.
SWITCHED = "observed-record-assembly.joint-calendar"

# The rule the drawing check makes draw. It is one of the shortened target list's rows, so the run that
# builds the pre-choice branch produces it and its identity is one the provenance file reads.
DRAWING_RULE = "observed_record_assembly"

# The seed the estate's configuration carries: the value a drawing row's origin must name.
CONFIGURED_SEED = 12345

# The compute-system tables the in-memory record carries: this module measures the seed and the side
# selection, so the tables' values are irrelevant and the record cannot be constructed without them.
_COMPUTE_SYSTEM_TABLES = ComputeSystemTables(
    marginal_distribution_fitting=MarginalDistributionFittingConfiguration(
        fit_metric_set="legacy-scales",
        gof_pvalue_calibration="legacy-screen",
        pvalue_thresholds=(0.05, 0.1),
    ),
    event_occurrence_modelling=EventOccurrenceModellingConfiguration(
        year_start="01-01",
        missing_day_limit=10,
        synthetic_years=1000,
        reserve=0.5,
        draw_limit=1000000,
    ),
)

# The body the copy's table registers once one row is made to draw. Kept as one string because the patch is
# a text replacement of the module the copy runs, not of this checkout's.
DRAWING_BODY = f'''

def _drawing_body(context: RuleContext) -> SeedOrigin | None:
    """Write the stub's outputs, and for one row draw from the record's seed, returning the origin it drew from."""
    from multidriver_swg.run_configuration.seed_propagation import seeded_generator
    from multidriver_swg.workflow.run_start import RUN_START_FILE, read_run_start
    from multidriver_swg.workflow.stubs import write_stub_outputs

    write_stub_outputs(context)
    if context.rule_name != {DRAWING_RULE!r}:
        return None
    generator, origin = seeded_generator(read_run_start(Path(RUN_START_FILE)).seed, context.rule_name, {{}})
    generator.integers(0, 2**31)
    return origin


RULE_BODIES[{DRAWING_RULE!r}] = RuleBody("stub", _drawing_body)
'''


def _bind_estate(estate: Estate) -> Path:
    """Bind the three keys the preparing step resolves, with the selection path under the project."""
    selection = estate.project_directory / "selection.toml"
    bind_three_keys(estate, selection)
    return selection


def _append_configuration(estate: Estate, text: str) -> None:
    """Append `text` to the estate's configuration, which is where a table the fixture does not write goes."""
    estate.configuration.write_text(
        estate.configuration.read_text(encoding="utf-8").rstrip("\n") + "\n" + text, encoding="utf-8"
    )


# The sides the two route pairs take under the estate fixture's own route values, which name the legacy side of
# both, derived from the route maps so a run that adds no operator override still records them.
LEGACY_ROUTE_SIDES = {
    ROUTE_PAIRS["fit_metric_set"]: ROUTE_SIDES["legacy-scales"],
    ROUTE_PAIRS["gof_pvalue_calibration"]: ROUTE_SIDES["legacy-screen"],
}

# The route values that name the current side of each route pair, in place of the fixture's legacy ones, and the
# sides the two route pairs then take.
_CURRENT_ROUTES = {"legacy-scales": "real-space-likelihood", "legacy-screen": "parametric-bootstrap"}
CURRENT_ROUTE_SIDES = {
    ROUTE_PAIRS["fit_metric_set"]: ROUTE_SIDES["real-space-likelihood"],
    ROUTE_PAIRS["gof_pvalue_calibration"]: ROUTE_SIDES["parametric-bootstrap"],
}


def _use_current_routes(estate: Estate) -> None:
    """Rewrite the estate's configuration so both route pairs run their current side, as a run that asks for no legacy code does."""
    text = estate.configuration.read_text(encoding="utf-8")
    for legacy, current in _CURRENT_ROUTES.items():
        assert text.count(f'"{legacy}"') == 1, text
        assert ROUTE_SIDES[legacy] == pairs.PRE_REFACTOR and ROUTE_SIDES[current] == pairs.CURRENT
        text = text.replace(f'"{legacy}"', f'"{current}"')
    estate.configuration.write_text(text, encoding="utf-8")


def _prepare(monkeypatch: pytest.MonkeyPatch, toolkit: ToolkitCopy, estate: Estate) -> RunStart:
    """Run the preparing step as the command does, over the committed copy the estate declares."""
    monkeypatch.setattr(pre_run, "running_package_directory", lambda: toolkit.package)
    return prepare_run(MainConfiguration.load(estate.configuration), estate.configuration, stub_graph=True)


def _provenance(estate: Estate) -> dict[str, object]:
    """Read the run's provenance file out of its end-of-run record."""
    return read_provenance(estate.run_output / END_OF_RUN_RECORD / PROVENANCE_FILE)


def _drawing_copy(toolkit: ToolkitCopy, estate: Estate) -> ToolkitCopy:
    """Patch `toolkit` so one row draws, commit it, and point the estate at the new commit.

    A rendered rule's runner looks its body up by name (DR-10), so the patch registers one body in the copy's
    table for the row named above: that body writes the stub's outputs, draws from the seed the run's own
    start record holds at the moment the job runs, and RETURNS the `SeedOrigin` to the runner, which writes
    it beside the identity. Every other row keeps the stub, so a run of the copy records an origin for
    exactly that row.
    """
    bodies = toolkit.package / "workflow" / "rule_bodies.py"
    bodies.write_text(bodies.read_text(encoding="utf-8") + DRAWING_BODY, encoding="utf-8")

    commit = commit_all(toolkit.root, "a copy whose one row draws")
    (estate.project_directory / "toolkit_revision.toml").write_text(
        f'rule = "toolkit-revision:1"\ncommit = "{commit}"\n', encoding="utf-8"
    )
    return ToolkitCopy(root=toolkit.root, package=toolkit.package, snakefile=toolkit.snakefile, commit=commit)


def test_the_record_round_trips_the_two_values_and_refuses_the_older_form(tmp_path: Path) -> None:
    """Property: a record carrying a seed and a per-pair override reads both back through its file, and the previous form and a missing seed are each refused naming the field.

    Class: one conforming record, then the same file with its version literal set to the previous form, then
    the same file with the seed key removed.
    Why it is required: a rule body reads both values at job time, after the preparing step has exited, so
    the file is the whole of what a job knows; and a record written by an older writer must be refused
    rather than read with a default that names a stream nobody chose.
    What kills it: writing either value under another key, reading it through a default, or accepting the
    previous version literal.
    Second correct implementation: any serializer for the same object, with the reader's closed key set
    doing the refusal; the same three outcomes result.
    """
    path = tmp_path / RUN_START_FILE
    record = RunStart(
        main_configuration="/estate/config/run.toml",
        targets=("observed_record_assembly/observed_record.json",),
        selection=None,
        judgement="kept-absent",
        compute_system_tables=_COMPUTE_SYSTEM_TABLES,
        seed=7,
        side_selection=SideSelection(per_pair={SWITCHED: pairs.PRE_REFACTOR}),
    )

    record.write(path)
    read = read_run_start(path)

    assert read == record
    assert read.seed == 7
    assert read.side_selection.default_side == pairs.CURRENT
    assert dict(read.side_selection.per_pair) == {SWITCHED: pairs.PRE_REFACTOR}

    document = json.loads(path.read_text(encoding="utf-8"))
    document["format"] = "run-start:3"
    path.write_text(json.dumps(document), encoding="utf-8")
    with pytest.raises(RunStartError) as older:
        read_run_start(path)
    assert "'format'" in str(older.value)

    document["format"] = RUN_START_RULE
    document.pop("seed")
    path.write_text(json.dumps(document), encoding="utf-8")
    with pytest.raises(RunStartError) as unseeded:
        read_run_start(path)
    assert "'seed'" in str(unseeded.value)


def test_an_override_naming_no_registered_pair_is_refused_in_the_refusal_band_and_leaves_no_record(
    tmp_path: Path,
    toolkit_copy: ToolkitCopy,
    estate: Estate,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """Property: a configuration selecting a side of a pair no module registers makes the step raise its own refusal naming the field, and the command exit 2 having written no record.

    Class: a configuration whose only defect is `pre_refactor_pairs."nope.pair" = "pre_refactor"`, with
    every other key valid.
    Why it is required: the pair registry fills as modules are imported, so the configuration cannot refuse
    an unregistered pair where it is loaded; and a command that reported the configuration's own class
    would print a traceback for a refusal it maps to the band that means "the run did not start".
    What kills it: checking registration at load time (which cannot answer), letting the configuration's
    class escape the step, or writing the record before the check.
    Second correct implementation: any position before the record write; the band and the absent record both
    decide.
    """
    _bind_estate(estate)
    _append_configuration(estate, '\n[pre_refactor_pairs]\n"nope.pair" = "pre_refactor"\n')

    with pytest.raises(PreRunError) as refused:
        _prepare(monkeypatch, toolkit_copy, estate)

    message = str(refused.value)
    assert "pre_refactor_pairs.nope.pair" in message
    assert not isinstance(refused.value, MainConfigurationError)
    assert not (estate.run_output / RUN_START_FILE).exists()

    assert main([str(estate.configuration)]) == EXIT_REFUSED
    assert "pre_refactor_pairs.nope.pair" in capsys.readouterr().err
    assert not (estate.run_output / RUN_START_FILE).exists()


def test_a_pre_refactor_selection_reaches_the_side_record_and_the_divergence_report(
    tmp_path: Path, toolkit_copy: ToolkitCopy, estate: Estate, monkeypatch: pytest.MonkeyPatch, engine
) -> None:
    """Property: a run whose configuration switches one pair writes a provenance file whose side record lists every registered pair with that one switched, and writes the divergence report.

    Class: the shortened target list over a clean committed copy, with the configuration naming the legacy
    side of one registered pair.
    Why it is required: the side record is how a reader of the run learns which function a pair would call,
    and the report is how the run states where it departs from the legacy code. The end-of-run rule runs in
    a job whose own imports do not reach every pair-carrying module, so the record lists no pair at all
    unless the step fills the registry — a record of no pairs is indistinguishable from a run with no pairs.
    What kills it: building the record from a fresh default selector, skipping the registry walk, or
    recording the configuration's text as it stands rather than the values the run started with.
    Second correct implementation: the same walk and the same selector built from the record's own table;
    the same six entries and the same two files result.
    """
    _bind_estate(estate)
    _use_current_routes(estate)
    _append_configuration(estate, f'\n[pre_refactor_pairs]\n"{SWITCHED}" = "pre_refactor"\n')
    record = _prepare(monkeypatch, toolkit_copy, estate)
    assert record.side_selection.default_side == pairs.CURRENT
    assert dict(record.side_selection.per_pair) == {**CURRENT_ROUTE_SIDES, SWITCHED: pairs.PRE_REFACTOR}

    completed = engine(toolkit_copy, estate)

    assert completed.returncode == 0, completed.stderr
    side = _provenance(estate)["side_record"]
    assert isinstance(side, dict)
    assert len(side) == pairs.EXPECTED_PAIR_COUNT
    assert side[SWITCHED] == pairs.PRE_REFACTOR
    assert list(side.values()).count(pairs.PRE_REFACTOR) == 1
    record_directory = estate.run_output / END_OF_RUN_RECORD
    assert (record_directory / DIVERGENCE_TEXT).is_file()
    assert (record_directory / DIVERGENCE_HTML).is_file()


def test_a_run_with_no_toggle_records_every_pair_on_its_current_side_and_writes_no_report(
    tmp_path: Path, toolkit_copy: ToolkitCopy, estate: Estate, monkeypatch: pytest.MonkeyPatch, engine
) -> None:
    """Property: the same run with no pre-refactor setting writes a side record listing every registered pair on its current side and writes neither report file.

    Class: the same estate and copy as the switched run, with the configuration carrying no toggle.
    Why it is required: the record's absent state has to be the full set of pairs on their current side,
    not an empty record: a reader that saw no entry could not tell "registered and current" from "not
    registered", and the report must stay absent because a run of the current side diverged from nothing.
    What kills it: recording no pair, recording only the overridden pairs, or writing the report whenever
    the run has pairs.
    Second correct implementation: the selector's default side with no overrides, read the same way; the
    same six entries, all current, and the same absent files result.
    """
    _bind_estate(estate)
    _use_current_routes(estate)
    record = _prepare(monkeypatch, toolkit_copy, estate)
    assert dict(record.side_selection.per_pair) == CURRENT_ROUTE_SIDES

    completed = engine(toolkit_copy, estate)

    assert completed.returncode == 0, completed.stderr
    side = _provenance(estate)["side_record"]
    assert isinstance(side, dict)
    assert len(side) == pairs.EXPECTED_PAIR_COUNT
    assert set(side.values()) == {pairs.CURRENT}
    record_directory = estate.run_output / END_OF_RUN_RECORD
    assert not (record_directory / DIVERGENCE_TEXT).exists()
    assert not (record_directory / DIVERGENCE_HTML).exists()


def test_a_drawing_row_records_the_runs_seed_and_its_own_origin_only(
    tmp_path: Path, toolkit_copy: ToolkitCopy, estate: Estate, monkeypatch: pytest.MonkeyPatch, engine
) -> None:
    """Property: a run whose drawing row draws through the record's seed writes a provenance file whose seeds hold that row and the fitted row, with the run seed the configuration carries.

    Class: a copy whose table registers a body that draws for one row only, from the seed the run's record
    holds, over the shortened target list.
    Why it is required: this is the whole route the seed travels — configuration, preparing step, record,
    parse, job, persisted identity, provenance file — and a run states its randomness once. A row that read
    the configuration itself would draw from whatever that file held at the moment its job started, and the
    provenance file would name a stream the run never used.
    What kills it: a body that reads the configuration, a record that drops the seed, or a provenance file
    that lists an origin for a row that drew nothing.
    Second correct implementation: the same seed handed down any other way, so long as it comes from the
    record; the same one entry results.
    """
    _bind_estate(estate)
    drawing = _drawing_copy(toolkit_copy, estate)
    _prepare(monkeypatch, drawing, estate)

    completed = engine(drawing, estate)

    assert completed.returncode == 0, completed.stderr
    seeds = _provenance(estate)["seeds"]
    assert isinstance(seeds, dict)
    assert set(seeds) == {DRAWING_RULE, "event_frequency_fit"}
    assert seeds[DRAWING_RULE]["run_seed"] == CONFIGURED_SEED
    persisted = read_identity(estate.run_output / DRAWING_RULE / IDENTITY_FILE)
    assert persisted.seed_origin is not None
    assert persisted.seed_origin.run_seed == CONFIGURED_SEED
    # The stub's own row is the control: a row that drew nothing records no origin at all.
    quiet = read_identity(estate.run_output / "observed_record_pre_selection" / IDENTITY_FILE)
    assert quiet.seed_origin is None
