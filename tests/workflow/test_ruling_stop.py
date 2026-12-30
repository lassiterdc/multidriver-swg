"""Check the ruling stop: the licence's predicates, the table's checkpoints, the stub mapping, and engine stop-and-resume runs at the licence and fit.

The pure functions are checked over hand-written values, because they read nothing but the arguments they
are handed: a licence document, a selection and a target list are all they take. The table's checkpoint
invariants are properties of the constant table rather than runtime code, so they are stated here and
nowhere else.

The engine checks run the real engine over a committed copy of the toolkit whose stub mapping requires
entries at the licence and fit. The mapping lives in `stubs.py`, so the copy is edited and re-committed BEFORE
the estate declares its commit: the gate compares the declaration with the copy's commit, and a copy
edited after the declaration would be refused at parse. Production code reads no environment variable or
file to change the requirement, so a copy edit is the only way a test reaches the stopped branch.
"""

from __future__ import annotations

import hashlib
import json
import os
import subprocess
import sys
import time
from collections.abc import Callable
from dataclasses import replace
from pathlib import Path

import pytest

import multidriver_swg.workflow.pre_run as pre_run
from multidriver_swg.event_frequency_assessment import artifact
from multidriver_swg.event_frequency_assessment.artifact import assembled_candidates
from multidriver_swg.observed_record_assembly.pooling_licence import read_licence
from multidriver_swg.run_configuration.main_configuration import MainConfiguration
from multidriver_swg.run_configuration.selection_artifact import SelectionArtifact
from multidriver_swg.workflow.design_graph import DESIGN_ROWS
from multidriver_swg.workflow.end_of_run import END_OF_RUN_RECORD
from multidriver_swg.workflow.exercised_set import PROVENANCE_FILE, read_provenance
from multidriver_swg.workflow.graph import GRAPH, IDENTITY_FILE, RuleSpec, downstream_of
from multidriver_swg.workflow.pre_run import prepare_run
from multidriver_swg.workflow.report_items import ReportItem
from multidriver_swg.workflow.rule_bodies import RULE_BODIES
from multidriver_swg.workflow.ruling_stop import (
    LICENCE_FILE,
    REQUIRED_ENTRIES_KEY,
    RulingStopError,
    missing_entries,
    required_entries,
    stop_targets,
)
from tests.workflow.conftest import (
    BASELINE_STUB_DOCUMENTS,
    PRODUCTION_YEARS,
    Estate,
    ToolkitCopy,
    assembly_binding_lines,
    install_stub_documents,
    run_engine,
)

CHECKPOINT = next(rule for rule in GRAPH if rule.checkpoint)

# The registered bodies these checks replace with the stub: the marginal-distribution-fitting rows, whose bodies fit
# and accept the marginals of a real event set and refuse with none; the event_frequency_labelling row, whose body
# is the event-frequency-assessment system's second real implementation and would sit beside the fit row's at a
# differing identity in a graph these checks run entirely over stubs; the interactive-decision-support rows that
# hold a body (the statistic evidence and the statistics view), which would sit beside the stubbed view rows of the
# same system at a differing identity and fail the exercised-set check as mixed versions; and the licence and merge
# rows, whose bodies read the legacy product files of the run and whose documents here are the shared stub documents
# (the merge row's carrying the assembled candidates a fit samples, the licence row's the requirement the checks
# set); and the event-occurrence rows, whose bodies read the calendars a real observed record states. The rows are
# read from the registry, so a row that gains a body is covered without an edit here.
LICENCE_ROW = "observed_record_licence"
MERGE_ROW = "observed_record_assembly"
BODY_ROWS = tuple(
    rule.name
    for rule in GRAPH
    if rule.name in RULE_BODIES
    and (
        rule.system in ("marginal-distribution-fitting", "interactive-decision-support")
        or rule.name in ("event_frequency_labelling", "timeseries_synthesis", LICENCE_ROW, MERGE_ROW)
        or rule.name.startswith("event_occurrence_")
    )
)

# The reader a stubbed licence row names in the copy: the stub licence document holds only `required_entries`, which
# the licence's own reader refuses as outside its four-key form, so the copy's table names the stub reader for the row.
_STUB_READER = "multidriver_swg.workflow.ruling_stop:stub_checkpoint_reader"


def _drop_bodies(package: Path, rows: tuple[str, ...], *, stub_licence_reader: bool = False) -> None:
    """Append to the copy's `rule_bodies.py` the lines that remove the registered bodies of `rows`, so those rows run the stub.

    The copy's own text is extended instead of matched against, so a change to how the table is written cannot leave
    the removal silently unapplied: a row the registry does not hold raises `KeyError` when the copy's engine imports it.
    With `stub_licence_reader` the copy's `graph.py` is extended to name the stub reader on the licence row.
    """
    assert rows
    bodies = package / "workflow" / "rule_bodies.py"
    bodies.write_text(
        bodies.read_text(encoding="utf-8") + f"\n\nfor _row in {rows!r}:\n    del RULE_BODIES[_row]\n",
        encoding="utf-8",
    )
    if stub_licence_reader:
        graph_file = package / "workflow" / "graph.py"
        graph_file.write_text(
            graph_file.read_text(encoding="utf-8") + "\n\nimport dataclasses as _dataclasses\n\nGRAPH = tuple(\n"
            f"    _dataclasses.replace(_row, checkpoint_reader={_STUB_READER!r}) if _row.name == {LICENCE_ROW!r} else _row\n"
            "    for _row in GRAPH\n)\n",
            encoding="utf-8",
        )


# The rows a real-route copy drops: the same set without the licence and merge rows, so those two run their
# registered bodies over the estate's product files, and without the event-occurrence rows, whose calendars the real
# merge row supplies.
REAL_ASSEMBLY_BODY_ROWS = tuple(
    name for name in BODY_ROWS if name not in (LICENCE_ROW, MERGE_ROW) and not name.startswith("event_occurrence_")
)


def drop_registered_bodies(package: Path, *, real_assembly: bool = False) -> None:
    """Remove the registered bodies of `BODY_ROWS` from the copy, and name the stub reader on the licence row.

    With `real_assembly` only the marginal and labelling rows' bodies are removed and the licence row keeps its own reader.
    """
    if real_assembly:
        _drop_bodies(package, REAL_ASSEMBLY_BODY_ROWS)
    else:
        _drop_bodies(package, BODY_ROWS, stub_licence_reader=True)


def stubbed_bodies(toolkit: ToolkitCopy, *, real_assembly: bool = False) -> ToolkitCopy:
    """Return `toolkit` after a commit that makes the rows of `BODY_ROWS` run the stub, for an estate built from it.

    STUB HELPER. It replaces the licence and merge bodies with the stub documents, which is right for a check of
    workflow wiring (targets, stops, resumes, identities, reports), where the licence's requirement is set by the
    check and a fit samples the shared stub record's candidates. A check that claims to run the production route
    takes `real_assembly=True` (through the `real_route` fixture), which keeps the licence and merge rows real and
    drops only the marginal and labelling rows; its product files are then the production series.
    """
    if real_assembly:
        _drop_bodies(toolkit.package, REAL_ASSEMBLY_BODY_ROWS)
        return replace(toolkit, commit=_commit(toolkit.root, "run the stub for the marginal and labelling rows"))
    drop_registered_bodies(toolkit.package)
    return replace(toolkit, commit=_commit(toolkit.root, "run the stub for the registered rows these checks stub"))


def stubbed_merge_row(toolkit: ToolkitCopy, *also: str) -> ToolkitCopy:
    """Return `toolkit` after a commit that makes the merge row, and each row named in `also`, run the stub, so a fit samples the shared stub record.

    STUB HELPER, for checks of workflow wiring that need a fit to run and nothing of the merge's own output: it removes
    the merge body so the shared stub record (eight years of candidates) stands in for it. The pre-selection, per-source
    and licence rows keep their registered bodies and run over the estate's product files. A check of the production
    route does not use it; see `stubbed_bodies(real_assembly=True)`.
    """
    _drop_bodies(toolkit.package, (MERGE_ROW, *also))
    return replace(toolkit, commit=_commit(toolkit.root, "run the stub for the merge row"))


@pytest.fixture
def toolkit_copy(toolkit_copy: ToolkitCopy, request: pytest.FixtureRequest) -> ToolkitCopy:
    """The committed copy with the registered bodies of `BODY_ROWS` removed, so the whole graph runs over stubs.

    A check that requests the `real_route` fixture keeps the real licence and merge rows instead.
    """
    return stubbed_bodies(toolkit_copy, real_assembly="real_route" in request.fixturenames)


def _lacking(*names: str) -> Callable[[RuleSpec], tuple[str, ...]]:
    """Return a `lacks` for `stop_targets` that reports one entry at each checkpoint row named, and nothing elsewhere."""

    def lacks(rule: RuleSpec) -> tuple[str, ...]:
        return ("combined.rainfall_depth",) if rule.name in names else ()

    return lacks


# The rows before the merge, the pooling page (it reads the licence's own evidence, so the licence stop keeps it), the
# thresholds page the licence stop leaves in the kept-absent target list, and the attribution row: the directories a
# stopped run builds.
# The design branch reads nothing a checkpoint writes in the design-less graph, so a stopped run still builds it.
STOPPED_DIRECTORIES = {
    "observed_record_pre_selection",
    "per_source_event_selection",
    "threshold_sweep",
    "observed_record_licence",
    "ids_thresholds",
    "ids_pooling",
    "selection_summary",
    "method_attribution",
}

# The assembled record the merge row's stub stands in for: the fit row's fixture, which carries rain candidates for eight
# complete record years and the calendar of the days it covers.
RECORD_FIXTURE = (
    Path(__file__).resolve().parents[1] / "event_frequency_assessment" / "fixtures" / "observed_record_candidates.json"
)

# The two tables a run needs to fit one rain statistic: the assessment table naming it and the duration it is fitted at,
# and the event definitions the fit thins and censors that statistic's sample under.
FIT_TABLES = """
[event_frequency_assessment]
plotting_convention = [0.44, 0.44]
min_valid_replicate_share = 0.5
bootstrap_replicates = 20

[event_frequency_assessment.members]
rain = true

[event_frequency_assessment.methods.rain]
24h = ["annual_maxima"]

[combined_event_identification.rain]
separation = "12h"
inactive_level = 0.0
missing_step = "inactive"
long_event = { treatment = "none" }
method = "multi_duration_return_period"

[combined_event_identification.rain.methods.multi_duration_return_period]
durations = ["24h"]
return_period = 2.0
candidate_floor = 12.7

[combined_event_identification.rain.methods.multi_duration_return_period.threshold_sources]
"trailing_mean@24h" = "fitted"

[combined_event_identification.surge]
separation = "12h"
inactive_level = 0.0
missing_step = "inactive"
long_event = { treatment = "none" }

[combined_event_identification.combination]
rule = "time_step_overlap"

[combined_event_identification.commensurability]
interval = "exact"
confidence_level = 0.95
unmodelled_count = "re_resolve"
"""

# A selection document the artifact's own reader admits, holding the fit `combined.rainfall_depth`.
_SELECTION_BODY = """rule = "modelled-selection:4"
selection = ["combined.rainfall_depth.gamma.identity", "combined.surge_height.lognormal.identity"]

[copula_input]
copula_input_values = "rank"

[[dependence]]
event_class = "combined"
marginals = ["combined.rainfall_depth.gamma.identity", "combined.surge_height.lognormal.identity"]

[dependence.fit_setting]
selection_criterion = "aic"
parametric_method = "mle"
tree_criterion = "tau"
select_trunc_lvl = true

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

# The pooling decision the licence's requirement waits on. It is a separate block because the test below
# needs both states of the same document: the selection written by the modelling step, which rules
# nothing, and the same document once a person has answered the pooling question.
POOLING_RULING = """
[pooling.rainfall_depth]
decision = "pooled over the events of one instrument record"
writer = "user"
justification = "one population, one gauge"
"""

SURGE_POOLING_RULING = """
[pooling.surge_height]
decision = "pooled over the events of one instrument record"
writer = "user"
justification = "one population, one gauge"
"""

# The families the fit row's two fitted statistics are chosen under, which are the choices the fit checkpoint waits on.
FREQUENCY_CHOICE = """
[frequency.trailing_mean.24h]
family = "genextreme"
"""

SURGE_FREQUENCY_CHOICE = """
[frequency.trailing_mean.12h]
family = "genextreme"
"""

BOTH_FREQUENCY_CHOICES = FREQUENCY_CHOICE + SURGE_FREQUENCY_CHOICE

# The document as the modelling step leaves it: fits and no answer to the pooling question.
UNRULED_SELECTION = _SELECTION_BODY

# The same document once the person has answered.
SELECTION = _SELECTION_BODY + POOLING_RULING


class _Rulings:
    """The one member `missing_entries` reads from a selection: the ruling a statistic's samples were pooled under."""

    def __init__(self, *ruled: str) -> None:
        self._ruled = frozenset(ruled)

    def pooling_ruling(self, statistic: str) -> str | None:
        """Return the ruling's decision for `statistic`, or `None` when the document rules nothing there."""
        return "pooled" if statistic in self._ruled else None


def _selection(*ruled: str) -> SelectionArtifact:
    """Return an object carrying `ruled` where `missing_entries` looks its rulings up."""
    return _Rulings(*ruled)  # type: ignore[return-value]


def test_required_entries_reads_the_one_key_in_the_order_it_lists_them() -> None:
    """Property: a document whose only key is `required_entries` returns its entries as a tuple in the listed order.

    Class: an empty list, one entry, and two entries in a non-sorted order.
    Why it is required: the stop's predicate is this list, and an order or a membership the reader changed
    would change which entry the stop reports first.
    What kills it: sorting the entries, deduplicating them, or returning a list.
    Second correct implementation: any reader returning the same tuple.
    """
    assert required_entries({REQUIRED_ENTRIES_KEY: []}) == ()
    assert required_entries({REQUIRED_ENTRIES_KEY: ["combined.rainfall_depth"]}) == ("combined.rainfall_depth",)
    assert required_entries({REQUIRED_ENTRIES_KEY: ["b.x", "a.y"]}) == ("b.x", "a.y")


@pytest.mark.parametrize(
    ("document", "named"),
    [
        pytest.param({}, "required_entries", id="no-key"),
        pytest.param({"required_entries": [], "other": 1}, "other", id="extra-key"),
        pytest.param({"entries": []}, "entries", id="other-key"),
        pytest.param({"required_entries": "combined.rainfall_depth"}, "required_entries", id="not-a-list"),
        pytest.param({"required_entries": [1]}, "1", id="entry-not-text"),
        pytest.param({"required_entries": ["combined"]}, "combined", id="one-part"),
        pytest.param({"required_entries": ["a.b.c"]}, "a.b.c", id="three-parts"),
        pytest.param({"required_entries": [".statistic"]}, ".statistic", id="empty-class"),
        pytest.param({"required_entries": ["class."]}, "class.", id="empty-statistic"),
        pytest.param({"required_entries": ["fine.entry", " .x"]}, " .x", id="blank-class"),
    ],
)
def test_required_entries_refuses_a_document_outside_the_form_naming_the_key_or_entry(
    document: dict[str, object], named: str
) -> None:
    """Property: any other key set, a non-list, or an entry that is not two non-empty dot-separated parts raises `RulingStopError` naming the key or entry.

    Class: ten malformed documents — the key set, the value kind and the entry form each refused.
    Why it is required: a requirement the reader cannot parse would otherwise read as "nothing is required"
    or as an entry no selection can satisfy, and the stop would decide about the wrong thing; the message
    names the part so the licence's body can be repaired.
    What kills it: `.get` with a default, splitting an entry at the first dot only, or truncating the check.
    Second correct implementation: a validator run over the whole document first; the same ten refused.
    """
    with pytest.raises(RulingStopError) as caught:
        required_entries(document)

    assert named in str(caught.value)


def test_required_entries_refuses_a_document_that_is_not_a_mapping() -> None:
    """Property: a JSON list in place of the document raises `RulingStopError`, not an interpreter error.

    Class: the one non-mapping a licence file can hold that still parses as JSON.
    Why it is required: the workflow file reads the document with `json.loads`, which returns whatever
    the file holds, so the form's refusal must cover the kind of the whole value.
    What kills it: calling `set(document)` before the kind check.
    Second correct implementation: an isinstance check before any key read; the same refusal.
    """
    with pytest.raises(RulingStopError):
        required_entries([])  # type: ignore[arg-type]


def test_missing_entries_reports_the_required_entries_no_ruling_covers() -> None:
    """Property: an entry is missing when the document holds no pooling ruling under the entry's statistic, whatever the document's fits are, and the reported entries keep the required order.

    Class: a ruling for the statistic, a ruling for another statistic, both ruled, and nothing required.
    Why it is required: the entry is what a later stage needs, and the ruling is the decision that its
    samples may be pooled at all; matching on the fit, or on the event class, would call an entry met that
    no one had decided anything about.
    What kills it: matching the statistic against the document's fits; reading the event class as part of
    the key; or returning the met entries instead of the missing ones.
    Second correct implementation: a set difference over the statistics the document rules; the same
    entries in the same order.
    """
    required = ("combined.rainfall_depth", "combined.surge_height")

    assert missing_entries(required, _selection("rainfall_depth")) == ("combined.surge_height",)
    assert missing_entries(required, _selection("surge_height")) == ("combined.rainfall_depth",)
    assert missing_entries(required, _selection("rainfall_intensity")) == required
    assert missing_entries(required, _selection("surge_height", "rainfall_depth")) == ()
    assert missing_entries((), _selection("rainfall_depth")) == ()


def test_missing_entries_reads_the_statistic_out_of_the_entry_and_not_the_event_class() -> None:
    """Property: a ruling under `rainfall_depth` meets an entry whose event class is `rain_only`, because the entry's statistic is what is looked up.

    Class: one ruling, and the same statistic under an event class the document never mentions.
    Why it is required: the ruling is keyed by the statistic alone, so a document that rules the pooling
    of a statistic before any fit exists has to answer for every entry naming it; reading the whole
    `event_class.statistic` text as a key would match nothing, and the run would stop forever.
    What kills it: looking the entry up by its whole spelling; or keying the ruling table by the pair.
    Second correct implementation: the text after the entry's first dot; the same answer for both entries.
    """
    assert missing_entries(("combined.rainfall_depth", "rain_only.rainfall_depth"), _selection("rainfall_depth")) == ()


def test_missing_entries_without_a_selection_reports_every_entry() -> None:
    """Property: with no selection every required entry is missing, and with nothing required nothing is.

    Class: `None` against two entries and against none.
    Why it is required: a run with no recorded selection has met no requirement, and one that read `None`
    as "nothing to check" would let a stage that needs an entry run without it.
    What kills it: returning an empty tuple for `None`.
    Second correct implementation: treating `None` as an empty selection; the same answers.
    """
    assert missing_entries(("a.b", "c.d"), None) == ("a.b", "c.d")
    assert missing_entries((), None) == ()


def test_stop_targets_on_the_full_list_drops_every_row_downstream_of_the_licence_and_keeps_the_attribution_and_record() -> (
    None
):
    """Property: over the full list, the stopped run keeps the rows not downstream of the checkpoint, the retained pooling page, the attribution row's output and the end-of-run record.

    Class: the full target list the pre-run step writes for a present selection.
    Why it is required: the stopped run's report must still carry the citation section and the run its
    closing record, the pooling page its evidence, and the merge row's output and every later stage's must be gone.
    What kills it: cutting at "the checkpoint's position in table order", which drops the last row; or
    keeping the merge row's output.
    Second correct implementation: filtering by the set from `downstream_of`, less the retained rows; the same list.
    """
    full = [f"{rule.name}/{output}" for rule in GRAPH for output in rule.outputs] + [END_OF_RUN_RECORD]
    retained = {"ids_pooling"}
    cut = {rule.name for rule in downstream_of(CHECKPOINT.name)} - retained

    stopped = stop_targets(full, _lacking(CHECKPOINT.name))

    assert "method_attribution/citation_section.html" in stopped
    assert stopped[-1] == END_OF_RUN_RECORD
    assert "observed_record_assembly/observed_record.json" not in stopped
    assert {target.split("/", 1)[0] for target in stopped} == ({rule.name for rule in GRAPH} - cut | {"end_of_run"})
    assert list(stopped) == [target for target in full if target.split("/", 1)[0] not in cut]


def test_stop_targets_on_the_kept_absent_list_drops_the_merge_row_and_keeps_the_attribution_and_record() -> None:
    """Property: over the kept-absent list the cut leaves the three rows before the merge, the no-read view rows, the attribution row and the record.

    Class: the list the pre-run step writes when the selection is absent.
    Why it is required: both stopping branches must compute their list one way, and the kept-absent list
    is the one a first run with no selection starts from.
    What kills it: a cut that reads the list's own order rather than the table's edges.
    Second correct implementation: the same set difference; the same seven rows and the record.
    """
    kept_absent = pre_run.compute_targets("none", False)

    stopped = stop_targets(kept_absent, _lacking(CHECKPOINT.name))

    assert {target.split("/", 1)[0] for target in stopped} == STOPPED_DIRECTORIES | set(DESIGN_ROWS) | {"end_of_run"}
    assert "method_attribution/citation_section.html" in stopped
    assert END_OF_RUN_RECORD in stopped
    assert "observed_record_assembly/observed_record.json" not in stopped


FIT_CHECKPOINT = "event_frequency_fit"


def _full_list() -> list[str]:
    return [f"{rule.name}/{output}" for rule in GRAPH for output in rule.outputs] + [END_OF_RUN_RECORD]


def _kept_directories(*lacking: str) -> set[str]:
    return {target.split("/", 1)[0] for target in stop_targets(_full_list(), _lacking(*lacking))}


def test_a_stop_at_the_licence_keeps_the_pooling_page_and_cuts_the_pages_that_read_what_the_stop_withholds() -> None:
    """Property: with the licence lacking a ruling the kept targets include ids_pooling and exclude ids_exclusion, ids_marginals and observed_record_assembly.

    Class: the shipped graph's full target list stopped at the licence.
    Why it is required: the pooling page decides the very ruling the run stopped for, so it must be built from the
    licence's evidence; the exclusion page reads the event set the stop withholds, and the merge reads the ruling.
    What kills it: the plain downstream cut, which drops ids_pooling with every row after the licence; a retained
    rule that also keeps a row reading the event set or the merge's output.
    Second correct implementation: the cut minus the rows with a report item, no selection stage and no producer in the cut.
    """
    assert "ids_pooling" in {rule.name for rule in downstream_of(CHECKPOINT.name)}, "the plain cut drops it"
    kept = _kept_directories(CHECKPOINT.name)

    assert "ids_pooling" in kept
    assert not {"ids_exclusion", "ids_marginals", "observed_record_assembly"} & kept
    assert "ids_thresholds" in kept


def test_a_stop_at_the_fit_keeps_the_frequency_page_and_cuts_the_event_set() -> None:
    """Property: with only the fit lacking a ruling the kept targets include ids_frequency and exclude combined_event_identification.

    Class: the shipped graph's full target list stopped at the fit, the licence supplying its ruling.
    Why it is required: the frequency page decides the choice the run stopped for, from the fits that were built.
    What kills it: cutting the page with every row after the fit, or retaining the event identification the fit's
    ruling gates.
    Second correct implementation: the same retained-row rule over the shipped graph.
    """
    kept = _kept_directories(FIT_CHECKPOINT)

    assert {"ids_frequency", "ids_pooling", "observed_record_assembly"} <= kept
    assert not {"combined_event_identification", "ids_exclusion", "ids_marginals"} & kept


def test_a_retained_row_needs_a_report_item_no_selection_stage_and_every_input_built_before_the_stop() -> None:
    """Property: of the rows after a stop, only the one with a report item, selection stage none and no producer of a read in the cut is kept.

    Class: a hand-built table with a stop, a row of each kind the rule separates, and one row independent of the stop.
    Why it is required: each of the three conditions keeps out a different row: a row that builds no page, a row
    that reads the selection the stop waits on, and a row that reads (directly or through another row) what the stop withholds.
    What kills it: dropping any one condition, or reading only the declared reads and not the transitive ones.
    Second correct implementation: any computation of the cut's complement by these three conditions.
    """
    heading = "Decision views"

    def row(name: str, reads: tuple[str, ...] = (), *, page: bool = True, stage: str = "none") -> RuleSpec:
        return RuleSpec(
            name=name,
            system="s",
            reads=reads,
            outputs=(f"{name}.html",),
            report_items=(ReportItem(f"{name}.html", heading),) if page else (),
            selection_stage=stage,
        )

    table = (
        row("early", page=False),
        replace(row("gate", ("early.html",), page=False), checkpoint_reader="m:f"),
        row("complete_page", ("gate.html",)),
        row("middle", ("gate.html",), page=False),
        row("indirect_page", ("middle.html",)),
        row("selection_page", ("gate.html",), stage="marginals"),
        row("no_page", ("gate.html",), page=False),
        row("independent_page", ("early.html",)),
    )
    targets = [f"{rule.name}/{rule.name}.html" for rule in table]

    stopped = stop_targets(targets, lambda rule: ("x",), table=table)

    assert [target.split("/", 1)[0] for target in stopped] == ["early", "gate", "complete_page", "independent_page"]


def test_the_table_holds_two_checkpoints_the_licence_and_the_fit_in_that_order() -> None:
    """Property: exactly two rows of the table are checkpoints, in table order, and they are the licence row and the fit row.

    Class: the whole constant table.
    Why it is required: the stop is defined against the checkpoint rows in execution order, so the licence
    is the stop before the event set exists and the fit is the stop before the fits are judged; a third
    checkpoint, a missing one, or an order that put the fit first would stop the run at the wrong place.
    The table is a module constant fixed at authoring time, so a test over it is total.
    What kills it: setting a reader on a third row, removing one, or moving the fit above the licence.
    Second correct implementation: counting with a comprehension; the same two rows and order.
    """
    checkpoints = [rule for rule in GRAPH if rule.checkpoint]

    assert [rule.name for rule in checkpoints] == ["observed_record_licence", "event_frequency_fit"]
    assert checkpoints[0].outputs == (LICENCE_FILE, "licence_pairs.json")
    assert checkpoints[1].outputs == ("exceedance_fits.json",)


def test_every_row_that_reads_the_selection_is_downstream_of_the_checkpoint() -> None:
    """Property: each row whose `selection_stage` is not `none` is in `downstream_of(<the checkpoint row>)`, so the stop always precedes a stage that needs an entry.

    Class: the rows that read the selection, evaluated over the constant table.
    Why it is required: a stage that needs a selection entry but does not follow the licence could run
    before the stop decides, using an entry the stop was meant to withhold.
    What kills it: moving the checkpoint after a selection reader, or giving a new reader no edge to it.
    Second correct implementation: computing the readers' ancestors instead; the same containment.
    """
    downstream = {rule.name for rule in downstream_of(CHECKPOINT.name)}

    for rule in GRAPH:
        if rule.selection_stage != "none":
            assert rule.name in downstream, f"{rule.name} needs the selection but is not downstream of the licence"


def _commit(repository: Path, message: str) -> str:
    """Commit every change in `repository` under a throwaway identity and return the new commit id."""
    arguments = ["git", "-c", "user.name=workflow-test", "-c", "user.email=workflow-test@example.invalid"]
    subprocess.run([*arguments, "add", "-A"], cwd=repository, check=True, capture_output=True, text=True)
    subprocess.run(
        [*arguments, "-c", "commit.gpgsign=false", "commit", "-q", "-m", message],
        cwd=repository,
        check=True,
        capture_output=True,
        text=True,
    )
    completed = subprocess.run(["git", "rev-parse", "HEAD"], cwd=repository, check=True, capture_output=True, text=True)
    return completed.stdout.strip()


def _requiring(
    toolkit: ToolkitCopy,
    estate: Estate,
    requirements: dict[str, tuple[str, ...]],
    documents: dict[str, str] | None = None,
) -> ToolkitCopy:
    """Set the copy's checkpoint requirements and stub-document overlay through `install_stub_documents`."""
    return install_stub_documents(toolkit, estate, requirements, documents or {})


def _fit_arm_record() -> str:
    """The fit arm's assembled-record overlay: the rain fixture with the baseline's surge candidates and merged fields."""
    baseline = json.loads(BASELINE_STUB_DOCUMENTS["observed_record_assembly"])
    document = json.loads(RECORD_FIXTURE.read_text(encoding="utf-8"))
    document["assembled_candidates"]["surge"] = baseline["assembled_candidates"]["surge"]
    for field in ("rain_series", "surge_series", "selected_events", "merged_events"):
        document[field] = baseline[field]
    return json.dumps(document, indent=2) + "\n"


def _bind_three_keys(estate: Estate, selection: Path) -> None:
    """Rewrite the estate's binding document so it binds the three keys the pre-run step resolves."""
    estate.bindings.write_text(
        'rule = "path-bindings:1"\n\n[paths]\n'
        f'"smoke.run.project_directory" = "{estate.project_directory}"\n'
        f'"smoke.run.run_output" = "{estate.run_output}"\n'
        f'"smoke.run.selection" = "{selection}"\n' + assembly_binding_lines(estate.project_directory),
        encoding="utf-8",
    )


def _prepare(estate: Estate, toolkit: ToolkitCopy, monkeypatch: pytest.MonkeyPatch) -> None:
    """Run the pre-run step against `toolkit` as the command would, writing the run-start record."""
    monkeypatch.setattr(pre_run, "running_package_directory", lambda: toolkit.package)
    prepare_run(MainConfiguration.load(estate.configuration), estate.configuration)


def _built(estate: Estate) -> set[str]:
    """The rule directories holding an identity file: the rules whose job ran."""
    return {
        path.name
        for path in estate.run_output.iterdir()
        if path.is_dir() and not path.name.startswith(".") and (path / IDENTITY_FILE).is_file()
    }


@pytest.mark.parametrize(
    ("checkpoint", "preserved_rows", "next_row"),
    [
        pytest.param(
            "observed_record_licence",
            (
                "observed_record_pre_selection",
                "per_source_event_selection",
                "threshold_sweep",
                "observed_record_licence",
                "ids_thresholds",
                "ids_pooling",
            ),
            "observed_record_assembly",
            id="licence",
        ),
        pytest.param(
            "event_frequency_fit",
            (
                "observed_record_pre_selection",
                "per_source_event_selection",
                "threshold_sweep",
                "observed_record_licence",
                "ids_thresholds",
                "observed_record_assembly",
                "event_frequency_fit",
                "ids_pooling",
                "ids_frequency",
            ),
            "combined_event_identification",
            id="fit",
        ),
    ],
)
def test_a_licence_requirement_no_ruling_covers_ends_the_run_after_the_licence_and_a_second_run_continues_from_the_merge(
    tmp_path: Path,
    toolkit_copy: ToolkitCopy,
    estate: Estate,
    monkeypatch: pytest.MonkeyPatch,
    checkpoint: str,
    preserved_rows: tuple[str, ...],
    next_row: str,
) -> None:
    """Property: an unmet ruling stops at the selected checkpoint with exit 0, report and record; adding that ruling resumes every later row without rewriting any file up to the checkpoint.

    Class: the licence requires a pooling ruling for rainfall_depth. The fit checkpoint's requirement is a frequency choice
    for each statistic the row really fits, from a record the merge row's stub stands in for: the first run holds the
    pooling ruling and no frequency choice, and the resumed run holds both choices, so the fit reader is read from the
    artifact the fit row wrote and not from a stub mapping.
    Why it is required: the real engine must plan the tail only after reading each checkpoint.
    What kills it: stopping at the first checkpoint unconditionally, reading fits instead of rulings,
    dropping attribution or the record, building beyond the stop, or rewriting an earlier row on resume.
    Second correct implementation: any checkpoint reader and dynamic target list with these same built
    directories, invocation rules and unchanged earlier-file mtimes.
    """
    requirements = {"observed_record_licence": ("combined.rainfall_depth",)}
    first_selection = UNRULED_SELECTION
    resumed_selection = SELECTION + BOTH_FREQUENCY_CHOICES
    documents: dict[str, str] | None = None
    if checkpoint == "event_frequency_fit":
        first_selection = SELECTION
        documents = {"observed_record_assembly": _fit_arm_record()}
    toolkit = _requiring(toolkit_copy, estate, requirements, documents)
    selection_path = estate.project_directory / "selection.toml"
    selection_path.write_text(first_selection, encoding="utf-8")
    _bind_three_keys(estate, selection_path)
    _prepare(estate, toolkit, monkeypatch)
    report = estate.run_output / "report.html"

    first = run_engine(
        toolkit,
        estate,
        cache_root=tmp_path / "cache",
        extra_arguments=("--report", str(report), "--report-after-run"),
    )

    assert first.returncode == 0, first.stderr
    # The summary row has no input but the selection document, so the resumed run rebuilds it and it is not a preserved row.
    assert _built(estate) == set(preserved_rows) | {"selection_summary", "method_attribution", *DESIGN_ROWS}
    assert not (estate.run_output / next_row).exists()
    preserved_mtimes = {
        path: path.stat().st_mtime_ns
        for row in preserved_rows
        for path in (estate.run_output / row).rglob("*")
        if path.is_file()
    }
    assert all(any(path.is_relative_to(estate.run_output / row) for path in preserved_mtimes) for row in preserved_rows)
    assert (estate.run_output / END_OF_RUN_RECORD).is_dir()
    stopped_document = read_provenance(estate.run_output / END_OF_RUN_RECORD / PROVENANCE_FILE)
    expected_systems = [
        "combined-event-identification",
        "interactive-decision-support",
        "method-attribution",
        "monte-carlo-design-storms",
        "observed-record-assembly",
        "workflow-orchestration",
    ]
    if checkpoint == "event_frequency_fit":
        expected_systems.insert(1, "event-frequency-assessment")
    assert stopped_document["exercised_systems"] == expected_systems
    assert "citation_section.html" in report.read_text(encoding="utf-8")

    selection_path.write_text(resumed_selection, encoding="utf-8")
    time.sleep(1.1)
    _prepare(estate, toolkit, monkeypatch)
    second = run_engine(toolkit, estate, cache_root=tmp_path / "cache")

    assert second.returncode == 0, second.stderr
    assert _built(estate) == {rule.name for rule in GRAPH}
    document = read_provenance(estate.run_output / END_OF_RUN_RECORD / PROVENANCE_FILE)
    invoked = document["invocation_rules"]
    assert isinstance(invoked, list)
    kept = {*preserved_rows, *DESIGN_ROWS}
    assert kept.isdisjoint(invoked)
    assert {rule.name for rule in GRAPH} - kept <= set(invoked)
    assert {path: path.stat().st_mtime_ns for path in preserved_mtimes} == preserved_mtimes


def test_the_shipped_empty_requirement_runs_the_full_graph(
    tmp_path: Path, toolkit_copy: ToolkitCopy, estate: Estate, monkeypatch: pytest.MonkeyPatch, real_route: None
) -> None:
    """Property: over the production route, with a selection present, the run builds every row, the licence and merge among them, and exits 0; the genuine merge supplies the candidates the real fit read.

    Class: the copy with the real pre-selection, per-source, licence and merge rows, the production product files
    (one product per variable), a present selection, the full target list.
    Why it is required: the shipped graph never stops without a lack, so adding the checkpoint must leave today's full
    run intact; a post-checkpoint function that stopped on an empty requirement would shorten every run, and a
    stubbed merge would let a merge that produced no candidate pass.
    What kills it: treating an empty required list as a missing entry, a licence that requires a ruling for a
    single product, or a merge whose candidate groups the fit cannot read.
    Second correct implementation: a copy whose licence never carries the key; this check would then change.
    """
    selection_path = estate.project_directory / "selection.toml"
    selection_path.write_text(SELECTION + BOTH_FREQUENCY_CHOICES, encoding="utf-8")
    _bind_three_keys(estate, selection_path)
    _prepare(estate, toolkit_copy, monkeypatch)

    completed = run_engine(toolkit_copy, estate, cache_root=tmp_path / "cache")

    assert completed.returncode == 0, completed.stderr
    assert _built(estate) == {rule.name for rule in GRAPH}
    licence = read_licence(estate.run_output / "observed_record_licence" / LICENCE_FILE)
    assert licence["required_entries"] == []
    record = estate.run_output / "observed_record_assembly" / "observed_record.json"
    candidates = assembled_candidates(record)
    for variable in ("rain", "surge"):
        assert len(candidates[variable].events) == PRODUCTION_YEARS, variable
    fits = artifact.read(estate.run_output / "event_frequency_fit" / "exceedance_fits.json")
    assert fits.fits
    assert fits.record == hashlib.sha256(record.read_bytes()).hexdigest()


def test_the_stubbed_copy_drops_only_the_marginal_rows_and_the_labelling_row_and_keeps_every_graph_row(
    toolkit_copy: ToolkitCopy,
) -> None:
    """Property: the copy these checks run holds every graph row, and its body table lacks exactly the rows of `BODY_ROWS`.

    Class: the stubbed copy read in its own interpreter, against the working tree's table.
    Why it is required: the fixture must replace the bodies that cannot run over stub inputs with the stub and
    nothing else; a table emptied wholesale, or a graph row removed, would leave these checks green while they
    stopped exercising the real rows (the pre-selection, per-source, attribution and fit rows keep their bodies here).
    What kills it: a `BODY_ROWS` that grew to every registered row, a removal that deleted a graph row instead of
    its body, or a removal left unapplied.
    Second correct implementation: a copy whose table is rebuilt from a list of kept rows; the key sets would still agree.
    """
    probe = (
        "import json\n"
        "from multidriver_swg.workflow.graph import GRAPH\n"
        "from multidriver_swg.workflow.rule_bodies import RULE_BODIES\n"
        "print(json.dumps({'graph': [r.name for r in GRAPH], 'bodies': sorted(RULE_BODIES)}))\n"
    )
    completed = subprocess.run(
        [sys.executable, "-c", probe],
        cwd=toolkit_copy.root,
        env={**os.environ, "PYTHONPATH": str(toolkit_copy.package.parent)},
        check=True,
        capture_output=True,
        text=True,
    )
    seen = json.loads(completed.stdout.strip().splitlines()[-1])
    assert seen["graph"] == [rule.name for rule in GRAPH]
    assert set(BODY_ROWS) <= set(seen["graph"])
    assert set(seen["bodies"]) == set(RULE_BODIES) - set(BODY_ROWS)
    assert set(seen["bodies"]), "the copy kept no registered body, so the stub-only graph exercises nothing real"
    assert "event_frequency_labelling" in BODY_ROWS
    marginal = {
        rule.name for rule in GRAPH if rule.system == "marginal-distribution-fitting" and rule.name in RULE_BODIES
    }
    assert marginal <= set(BODY_ROWS)
