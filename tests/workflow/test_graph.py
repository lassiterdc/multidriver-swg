"""Check the run's rule table: its rows, their order, their edges and the functions over them.

Each check here is written against a form the defect takes when the table stops being the single
statement of the graph: a row whose system is derived from its name instead of carried as a field, an
edge that names an output no earlier row declares, a downstream query that answers one hop rather than
all of them, and a class listing that forgets the identity file a run writes beside every output. A
check that cannot fail for the reason it claims constrains nothing, so each names the wrong table it is
red under.

The edge checks are stated as PROPERTIES over the table rather than as a second copy where the property
can see the rows — every read resolving to an earlier row's output, every output unique, the downstream
answers hand-computed from the rows. One test does compare the whole table against the approved rows,
because a table whose values drifted is exactly the defect a property check can miss while every
property holds.
"""

from __future__ import annotations

import dataclasses

import pytest

import multidriver_swg.workflow as workflow
import multidriver_swg.workflow.design_graph as design_graph
import multidriver_swg.workflow.graph as graph
from multidriver_swg.combined_event_identification import event_set
from multidriver_swg.monte_carlo_design_storms import ledger, routes
from multidriver_swg.monte_carlo_design_storms import row as row_module
from multidriver_swg.workflow.graph import (
    ENTRY_FILE,
    GRAPH,
    IDENTITY_FILE,
    GraphLookupError,
    RuleSpec,
    downstream_of,
    judgement_rules,
    output_classes,
    rule_named,
)
from multidriver_swg.workflow.report_items import OCCURRENCE, ReportItem
from multidriver_swg.workflow.rule_bodies import RULE_BODIES
from tests.monte_carlo_design_storms import DESIGN_COPULA, DONOR_INDEX, NTR, PAIR_COPULA, RAIN, VOLUME, config, target

# The owning system of each row, in execution order, as the approved rows state them. Kept as a tuple so the
# order is asserted too: a table reordered without its edges moving would invert an edge and still hold
# every name.
EXPECTED_SYSTEMS = (
    "observed-record-assembly",
    "combined-event-identification",
    "combined-event-identification",
    "observed-record-assembly",
    "observed-record-assembly",
    "event-frequency-assessment",
    "combined-event-identification",
    "marginal-distribution-fitting",
    "event-occurrence-modelling",
    "marginal-distribution-fitting",
    "dependence-modelling",
    "interactive-decision-support",
    "interactive-decision-support",
    "interactive-decision-support",
    "interactive-decision-support",
    "interactive-decision-support",
    "interactive-decision-support",
    "interactive-decision-support",
    "interactive-decision-support",
    "interactive-decision-support",
    "workflow-orchestration",
    "dependence-modelling",
    "event-occurrence-modelling",
    "timeseries-synthesis",
    "combined-event-identification",
    "event-frequency-assessment",
    "boundary-condition-output",
    "generator-validation",
    "monte-carlo-design-storms",
    "monte-carlo-design-storms",
    "monte-carlo-design-storms",
    "method-attribution",
)

# The whole table as the approved rows state it: name, system, reads, selection stage and declared
# outputs, per row. The comparison below is deliberately a second copy of those values: a property over
# the table cannot see a value that changed while every property still holds, and this test can.
EXPECTED_ROWS = (
    (
        "observed_record_pre_selection",
        "observed-record-assembly",
        (),
        "none",
        ("pre_selection.json", "pre_selection_status.json", "observed_tide.json"),
    ),
    (
        "per_source_event_selection",
        "combined-event-identification",
        ("pre_selection.json",),
        "none",
        ("per_source_event_sets.json",),
    ),
    (
        "threshold_sweep",
        "combined-event-identification",
        ("pre_selection.json",),
        "none",
        ("threshold_sweep.json",),
    ),
    (
        "observed_record_licence",
        "observed-record-assembly",
        ("pre_selection.json", "pre_selection_status.json", "per_source_event_sets.json"),
        "none",
        ("licence.json", "licence_pairs.json"),
    ),
    (
        "observed_record_assembly",
        "observed-record-assembly",
        ("licence.json", "pre_selection.json", "per_source_event_sets.json"),
        "none",
        ("observed_record.json", "assembly_manifest.json"),
    ),
    (
        "event_frequency_fit",
        "event-frequency-assessment",
        ("observed_record.json",),
        "none",
        ("exceedance_fits.json",),
    ),
    (
        "combined_event_identification",
        "combined-event-identification",
        ("observed_record.json", "exceedance_fits.json", "per_source_event_sets.json"),
        "marginals",
        ("event_set.json", "observed_donor_index.json"),
    ),
    (
        "marginal_distribution_fitting",
        "marginal-distribution-fitting",
        ("event_set.json",),
        "none",
        ("candidate_marginals.json",),
    ),
    (
        "event_occurrence_counts",
        "event-occurrence-modelling",
        ("observed_record.json", "event_set.json"),
        "none",
        (
            "observed_occurrence.json",
            "simulated_occurrence.json",
            "event_slots.json",
            "occurrence_figures.html",
        ),
    ),
    (
        "marginal_acceptance",
        "marginal-distribution-fitting",
        ("candidate_marginals.json", "event_set.json"),
        "marginals",
        ("accepted_marginals.json", "copula_input.json", "lag_supports.json", "modelled_statistics.json"),
    ),
    (
        "dependence_diagnostics",
        "dependence-modelling",
        ("accepted_marginals.json", "copula_input.json"),
        "none",
        ("dependence_diagnostics.json",),
    ),
    (
        "ids_thresholds",
        "interactive-decision-support",
        ("threshold_sweep.json",),
        "none",
        ("ids_thresholds_view",),
    ),
    (
        "ids_pooling",
        "interactive-decision-support",
        ("licence.json", "licence_pairs.json"),
        "none",
        ("ids_pooling_view",),
    ),
    (
        "ids_exclusion",
        "interactive-decision-support",
        ("event_set.json",),
        "none",
        ("ids_exclusion_view",),
    ),
    (
        "ids_statistic_evidence",
        "interactive-decision-support",
        ("event_set.json",),
        "none",
        ("statistic_evidence.json",),
    ),
    (
        "ids_statistics",
        "interactive-decision-support",
        ("statistic_evidence.json", "event_set.json"),
        "none",
        ("ids_statistics_view",),
    ),
    (
        "ids_marginals",
        "interactive-decision-support",
        ("event_set.json", "candidate_marginals.json"),
        "none",
        ("ids_marginals_view",),
    ),
    (
        "ids_lag_supports",
        "interactive-decision-support",
        ("event_set.json", "candidate_marginals.json"),
        "none",
        ("ids_lag_supports_view",),
    ),
    (
        "ids_dependence",
        "interactive-decision-support",
        ("dependence_diagnostics.json",),
        "none",
        ("ids_dependence_view",),
    ),
    (
        "ids_frequency",
        "interactive-decision-support",
        ("exceedance_fits.json",),
        "none",
        ("ids_frequency_view",),
    ),
    (
        "selection_summary",
        "workflow-orchestration",
        (),
        "none",
        ("selection_summary.html",),
    ),
    (
        "dependence_modelling",
        "dependence-modelling",
        ("accepted_marginals.json", "copula_input.json", "event_set.json"),
        "complete",
        ("joint_model.json", "fit_input_census.json"),
    ),
    (
        "event_occurrence_candidates",
        "event-occurrence-modelling",
        ("event_slots.json", "joint_model.json", "accepted_marginals.json", "event_set.json"),
        "complete",
        ("candidate_pools.json", "rejected_draws.json", "candidate_figures.html"),
    ),
    (
        "timeseries_synthesis",
        "timeseries-synthesis",
        (
            "joint_model.json",
            "event_slots.json",
            "candidate_pools.json",
            "observed_record.json",
            "observed_tide.json",
            "observed_donor_index.json",
            "event_set.json",
        ),
        "complete",
        ("synthetic_forcing.nc", "synthesis_statistics.nc"),
    ),
    (
        "simulated_event_typing",
        "combined-event-identification",
        (
            "event_set.json",
            "per_source_event_sets.json",
            "event_slots.json",
            "synthesis_statistics.nc",
            "accepted_marginals.json",
        ),
        "none",
        ("simulated_labels.json", "commensurability.json"),
    ),
    (
        "event_frequency_labelling",
        "event-frequency-assessment",
        (
            "exceedance_fits.json",
            "event_set.json",
            "synthetic_forcing.nc",
            "synthesis_statistics.nc",
            "joint_model.json",
            "accepted_marginals.json",
            "observed_occurrence.json",
            "simulated_occurrence.json",
        ),
        "complete",
        ("univariate_labels.nc", "multivariate_labels.nc", "univariate_target_intervals.json"),
    ),
    (
        "boundary_condition_output",
        "boundary-condition-output",
        (
            "synthetic_forcing.nc",
            "synthesis_statistics.nc",
            "observed_occurrence.json",
            "simulated_occurrence.json",
            "event_slots.json",
        ),
        "none",
        ("boundary_conditions.nc",),
    ),
    (
        "generator_validation",
        "generator-validation",
        (
            "observed_record.json",
            "event_set.json",
            "observed_occurrence.json",
            "simulated_occurrence.json",
            "event_slots.json",
            "candidate_pools.json",
            "rejected_draws.json",
            "synthesis_statistics.nc",
            "synthetic_forcing.nc",
            "simulated_labels.json",
            "commensurability.json",
            "modelled_statistics.json",
        ),
        "complete",
        ("validation_results.json",),
    ),
    (
        "monte_carlo_design_storms",
        "monte-carlo-design-storms",
        (),
        "none",
        ("design_storm_targets.json", "design_storm_attempts.json", "design_storm_modal_vectors.json"),
    ),
    (
        "timeseries_synthesis_design",
        "monte-carlo-design-storms",
        ("design_storm_attempts.json", "design_storm_modal_vectors.json"),
        "none",
        ("design_storm_forcing.nc", "design_storm_synthesis_statistics.nc"),
    ),
    (
        "boundary_condition_output_design",
        "monte-carlo-design-storms",
        (
            "design_storm_targets.json",
            "design_storm_attempts.json",
            "design_storm_modal_vectors.json",
            "design_storm_forcing.nc",
            "design_storm_synthesis_statistics.nc",
        ),
        "none",
        ("design_storm_catalog.nc",),
    ),
    (
        "method_attribution",
        "method-attribution",
        (),
        "none",
        ("method_citations.json", "citation_section.html"),
    ),
)

# The downstream answers used below, computed by hand from the rows: the rule that produces the named
# artifact, then every rule whose reads reach it. Stated per case so a wrong traversal cannot satisfy the
# test by agreeing with itself.
EXPECTED_DOWNSTREAM = {
    "observed_record_assembly": (
        "event_frequency_fit",
        "combined_event_identification",
        "marginal_distribution_fitting",
        "event_occurrence_counts",
        "marginal_acceptance",
        "dependence_diagnostics",
        "ids_exclusion",
        "ids_statistic_evidence",
        "ids_statistics",
        "ids_marginals",
        "ids_lag_supports",
        "ids_dependence",
        "ids_frequency",
        "dependence_modelling",
        "event_occurrence_candidates",
        "timeseries_synthesis",
        "simulated_event_typing",
        "event_frequency_labelling",
        "boundary_condition_output",
        "generator_validation",
    ),
    "marginal_distribution_fitting": (
        "marginal_acceptance",
        "dependence_diagnostics",
        "ids_marginals",
        "ids_lag_supports",
        "ids_dependence",
        "dependence_modelling",
        "event_occurrence_candidates",
        "timeseries_synthesis",
        "simulated_event_typing",
        "event_frequency_labelling",
        "boundary_condition_output",
        "generator_validation",
    ),
    "dependence_modelling": (
        "event_occurrence_candidates",
        "timeseries_synthesis",
        "simulated_event_typing",
        "event_frequency_labelling",
        "boundary_condition_output",
        "generator_validation",
    ),
    "dependence_diagnostics": ("ids_dependence",),
    "boundary_condition_output": (),
    "monte_carlo_design_storms": ("timeseries_synthesis_design", "boundary_condition_output_design"),
    "method_attribution": (),
}

# The three class strings the estate register's owner matches, copied here so a class listing that renamed
# one reds this module rather than passing a shape-only check.
OUTPUT_CLASS = "Run reports, figures and outputs small enough to track"
LARGE_OUTPUT_CLASS = "Run outputs too large to track"
IDENTITY_CLASS = "Run provenance records"


def test_the_table_carries_its_rows_over_the_twelve_systems() -> None:
    """Property: the graph's rows are the approved rows' systems in execution order, and they cover exactly the twelve systems.

    Class: the row population the approved table closes over, with the eight stub view rows in place of the one retired decision-support row.
    Why it is required: the rule-to-system mapping is a field, so the systems are the graph's coverage
    of the run's compute systems; several systems own several rows, and a missing system would be one the
    run never builds.
    What kills it: dropping a row, adding an extra one, or reordering the tuple — all three change the
    sequence this test compares.
    Second correct implementation: a set comparison plus a length check per system; the same three
    defects are refused.
    """
    assert tuple(rule.system for rule in GRAPH) == EXPECTED_SYSTEMS
    assert len(GRAPH) == len(EXPECTED_ROWS)
    assert len(set(EXPECTED_SYSTEMS)) == 13


def test_the_stub_view_rows_replace_the_retired_decision_support_row() -> None:
    """Property: no row or output carries the retired decision-support names, and each `ids_` row reads only its stub reads, sits after every producer of them, and declares one `{rule}_view` directory output reported under `Decision views` with `index.html`.

    Class: the eight view rows over the closed stub-reads table, and the whole graph for the retired names.
    Why it is required: the engine renders each row's outputs as a directory the report opens at its index, so a
    row whose output is a bare file, whose item lacks the index, or whose read has no earlier producer would
    produce a report with no page or a rule that waits on a file nothing writes.
    What kills it: keeping the retired row or its `decision_views.html` output, a view output named other than
    `{rule}_view`, an item with no `htmlindex`, a read copied from another row, or an `ids_` row placed before
    the producer of one of its reads.
    Second correct implementation: deriving each expectation from the stub-reads table per row; the same
    assertions hold.
    """
    expected_reads = {
        "ids_thresholds": ("threshold_sweep.json",),
        "ids_pooling": ("licence.json", "licence_pairs.json"),
        "ids_exclusion": ("event_set.json",),
        "ids_statistic_evidence": ("event_set.json",),
        "ids_statistics": ("statistic_evidence.json", "event_set.json"),
        "ids_marginals": ("event_set.json", "candidate_marginals.json"),
        "ids_lag_supports": ("event_set.json", "candidate_marginals.json"),
        "ids_dependence": ("dependence_diagnostics.json",),
        "ids_frequency": ("exceedance_fits.json",),
    }
    names = [rule.name for rule in GRAPH]
    assert "interactive_decision_support" not in names
    assert all("decision_views.html" not in rule.outputs for rule in GRAPH)

    ids_rows = [rule for rule in GRAPH if rule.system == "interactive-decision-support"]
    assert [rule.name for rule in ids_rows] == list(expected_reads)
    position = {rule.name: index for index, rule in enumerate(GRAPH)}
    producer = {output: rule.name for rule in GRAPH for output in rule.outputs}
    for rule in ids_rows:
        assert rule.reads == expected_reads[rule.name], rule.name
        if rule.name == "ids_statistic_evidence":
            # the one view-less row: it writes the record the statistics view is decided on and reports nothing
            assert rule.outputs == ("statistic_evidence.json",), rule.name
            assert rule.report_items == (), rule.name
        else:
            assert rule.outputs == (f"{rule.name}_view",), rule.name
            assert rule.report_items == (ReportItem(f"{rule.name}_view", "Decision views", htmlindex="index.html"),)
        assert all(position[producer[read]] < position[rule.name] for read in rule.reads), rule.name


def test_the_table_matches_the_approved_rows_value_for_value() -> None:
    """Property: every row's name, system, reads, selection stage and declared outputs are the approved values.

    Class: the twelve rows as the approved table states them.
    Why it is required: this is the comparison the table exists for — the graph is a transcription of
    an approved set of rows, and a property over the table cannot notice a value that changed while
    every property still holds.
    What kills it: any edit to a row's name, system, edge list, selection stage or outputs.
    Second correct implementation: comparing the rows one at a time in a loop; the same twelve values
    are compared.
    """
    actual = tuple((rule.name, rule.system, rule.reads, rule.selection_stage, rule.outputs) for rule in GRAPH)

    assert actual == EXPECTED_ROWS


def test_every_read_is_a_declared_output_of_an_earlier_row() -> None:
    """Property: each `reads` entry is an output some earlier row declares, and no row reads itself.

    Class: every edge in the table.
    Why it is required: the table is the single statement of order and dependency, so an edge to a later
    row would mean a step waiting for an artifact nothing has produced yet, while every name still looked
    plausible.
    What kills it: moving a row after one of its readers, or spelling an output one character differently
    in the reader's list.
    Second correct implementation: resolving the whole graph and asserting the produced set grows as the
    rows are walked; the same edges are checked.
    """
    produced: set[str] = set()
    for rule in GRAPH:
        for read in (*rule.reads, *(reached.artifact for reached in rule.reached_reads)):
            assert read in produced, f"{rule.name} reads {read}, which no earlier row declares"
        produced.update(rule.outputs)


def test_the_occurrence_rows_declare_their_figures_under_the_occurrence_heading_and_register_their_bodies() -> None:
    """Property: the two occurrence rows each mark their one HTML figure under `Event occurrence`, nothing reads or writes the retired single occurrence artifact, and each row is backed by its registered body.

    Class: the two rows of the event-occurrence-modelling system, and every row's reads and outputs.
    Why it is required: a figure a row declares but does not mark never reaches the report, a surviving
    reader of the old artifact would wait on a file no row writes, and a row with no body runs the stub
    instead of the specified occurrence computation.
    What kills it: marking the figure under another heading, leaving the old output in a reader's list, or
    dropping a body from the table.
    Second correct implementation: scanning the rows once for every item and artifact name; the same
    items and the same registrations result.
    """
    counts = rule_named("event_occurrence_counts")
    candidates = rule_named("event_occurrence_candidates")

    assert counts.report_items == (ReportItem("occurrence_figures.html", "Event occurrence"),)
    assert candidates.report_items == (ReportItem("candidate_figures.html", "Event occurrence"),)
    assert OCCURRENCE == "Event occurrence"
    retired = "occurrence_model" + ".json"
    assert all(retired not in (*rule.reads, *rule.outputs) for rule in GRAPH)
    for rule in (counts, candidates):
        assert RULE_BODIES[rule.name].implementation == "event-occurrence-modelling"


def test_every_declared_output_is_unique_across_the_graph() -> None:
    """Property: no two rows declare the same output file name.

    Class: every declared output of every row.
    Why it is required: an edge is stated by NAME, so a repeated output would make one name denote two
    artifacts and a reader would resolve to whichever row the traversal met first.
    What kills it: copying a row and forgetting to rename its artifact.
    Second correct implementation: comparing lengths of the concatenation and of its set; the same
    collision is refused.
    """
    outputs = [output for rule in GRAPH for output in rule.outputs]

    assert len(outputs) == len(set(outputs))


def test_the_target_rule_is_not_a_row() -> None:
    """Property: no row is named `all`.

    Class: the whole table.
    Why it is required: the workflow file's target rule is the graph's one local rule, and it is
    rendered by the file rather than carried here; a row named `all` would be a second statement of
    that decision inside the table.
    What kills it: adding the target rule to `GRAPH`.
    Second correct implementation: any traversal asserting the fact; it is order-blind.
    """
    assert "all" not in {rule.name for rule in GRAPH}


def test_a_row_with_no_output_a_repeated_name_or_a_self_read_is_refused() -> None:
    """Property: constructing a row with no declared output, a repeated read or output, or a read of its own output raises `GraphLookupError`.

    Class: four malformed rows — no output, a repeated output, a repeated read, and a read equal to an
    output — plus the conforming row as the admitted control.
    Why it is required: the row is public, so a caller can build one without the table; a name that is
    empty or repeated is an edge the graph's by-name traversal cannot resolve.
    What kills it: dropping a check from `__post_init__`, or making the dataclass non-frozen.
    Second correct implementation: the same four checks in a classmethod constructor used by both the
    table and callers; the same four rows are refused.
    """
    with pytest.raises(GraphLookupError):
        RuleSpec(name="no_output", system="no-output")

    with pytest.raises(GraphLookupError):
        RuleSpec(name="repeated_output", system="repeated", outputs=("a.json", "a.json"))

    with pytest.raises(GraphLookupError):
        RuleSpec(name="repeated_read", system="repeated", reads=("a.json", "a.json"), outputs=("b.json",))

    with pytest.raises(GraphLookupError):
        RuleSpec(name="self_read", system="self", reads=("a.json",), outputs=("a.json",))

    admitted = RuleSpec(name="conforming", system="conforming", reads=("upstream.json",), outputs=("downstream.json",))
    assert admitted.reads == ("upstream.json",)


def test_a_row_is_a_checkpoint_exactly_when_it_names_its_reader() -> None:
    """Property: a row with no `checkpoint_reader` has `checkpoint` False, and a row naming `"{module}:{function}"` has it True, with the path stored unchanged.

    Class: the field's two states over one conforming row.
    Why it is required: the flag and the reader are one fact, and a second boolean field could disagree
    with the path it is meant to describe; the property is what the workflow file's rendering loop reads
    to decide which rows the engine renders as checkpoints.
    What kills it: a row that stores the reader and reports False, or a `checkpoint` field settable apart
    from the reader.
    Second correct implementation: a field holding the reader and every caller testing it for `None`; the
    same two answers.
    """
    without_reader = RuleSpec(name="plain", system="s", outputs=("x.json",))
    with_reader = RuleSpec(name="stopping", system="s", outputs=("x.json",), checkpoint_reader="a.b:c")

    assert without_reader.checkpoint is False
    assert without_reader.checkpoint_reader is None
    assert with_reader.checkpoint is True
    assert with_reader.checkpoint_reader == "a.b:c"


@pytest.mark.parametrize(
    "value",
    [
        pytest.param("a.b", id="no-colon"),
        pytest.param("a:b:c", id="two-colons"),
        pytest.param(":c", id="empty-module"),
        pytest.param("a.b:", id="empty-function"),
        pytest.param("1a:c", id="module-not-an-identifier"),
        pytest.param(3, id="not-text"),
    ],
)
def test_a_checkpoint_reader_outside_the_reader_path_form_is_refused_naming_the_row_and_the_field(
    value: object,
) -> None:
    """Property: each path outside the form raises `GraphLookupError` whose message names the row and `checkpoint_reader`.

    Class: six refused values — no colon, two colons, an empty module, an empty function, a module that is
    not an identifier, and a value that is not text.
    Why it is required: the path is resolved only when the stop runs, so a path outside the form would
    otherwise be a row whose checkpoint never reports; this refusal is the only point at which the row's
    author learns the path is unusable.
    What kills it: a count of colons alone, which admits an empty module or function, or a check that
    returns instead of raising.
    Second correct implementation: a compiled pattern over the whole path; the same six are refused.
    """
    with pytest.raises(GraphLookupError) as caught:
        RuleSpec(name="stopping", system="s", outputs=("x.json",), checkpoint_reader=value)  # type: ignore[arg-type]

    assert "stopping" in str(caught.value)
    assert "checkpoint_reader" in str(caught.value)


def test_the_checkpoint_flag_is_no_longer_a_constructor_argument() -> None:
    """Property: `RuleSpec(..., checkpoint=True)` raises `TypeError`, because the flag is a read-only property derived from the reader.

    Class: the field's previous name passed as a keyword.
    Why it is required: a row that set the flag without a reader would be a checkpoint no reader answers
    for, which is exactly the state the property exists to make unrepresentable.
    What kills it: leaving a `checkpoint` field beside the reader, or accepting and ignoring the keyword.
    Second correct implementation: any constructor that refuses the keyword; the same exception results.
    """
    with pytest.raises(TypeError):
        RuleSpec(name="stopping", system="s", outputs=("x.json",), checkpoint=True)  # type: ignore[call-arg]


def test_a_string_or_a_list_for_a_name_collection_is_stored_as_a_tuple() -> None:
    """Property: a bare string becomes a one-name tuple, a list becomes a tuple, and a set, a mapping or a scalar is refused.

    Class: the two name-collection fields crossed with the four forms an edit produces — a
    parenthesised string without its trailing comma, a list, a set, and a non-collection.
    Why it is required: the string case is the one a compute system's plan reaches when it edits a row
    and drops a comma; if it were stored as text, the duplicate check would compare characters and
    `output_classes` would list one artifact per character, and a string `reads` would yield no edge so
    a consuming rule would look like a leaf. A set has no order the writer intended, and a scalar is not
    a name collection at all.
    What kills it: leaving the fields as given, which stores the string and the set unchanged.
    Second correct implementation: refusing every non-tuple instead of normalising, which the reviewer's
    test accepts; this test pins the normalising branch because that is the branch the table relies on.
    """
    from_text = RuleSpec(name="r", system="s", outputs="x.json", reads="y.json")
    assert from_text.outputs == ("x.json",)
    assert from_text.reads == ("y.json",)

    from_list = RuleSpec(name="r", system="s", outputs=["x.json"], reads=["y.json"])
    assert from_list.outputs == ("x.json",)
    assert from_list.reads == ("y.json",)
    assert isinstance(from_list.outputs, tuple) and isinstance(from_list.reads, tuple)

    with pytest.raises(GraphLookupError):
        RuleSpec(name="r", system="s", outputs={"x.json"})
    with pytest.raises(GraphLookupError):
        RuleSpec(name="r", system="s", outputs=7)


def test_a_rule_and_the_table_are_frozen() -> None:
    """Property: `GRAPH` is a tuple, each row is a `RuleSpec`, and assigning to a row's field raises `FrozenInstanceError`.

    Class: the table object and each row.
    Why it is required: a consumer holds the table across a run's render; a mutable row would let one
    consumer edit what another renders, and the order guarantee would hold only until the first edit.
    What kills it: a list in place of the tuple, or a non-frozen dataclass.
    Second correct implementation: a named tuple of plain tuples; the same assignments are refused.
    """
    assert isinstance(GRAPH, tuple)
    assert all(isinstance(rule, RuleSpec) for rule in GRAPH)
    with pytest.raises(dataclasses.FrozenInstanceError):
        GRAPH[0].name = "renamed"  # type: ignore[misc]


def test_rule_named_returns_the_named_row_for_every_row() -> None:
    """Property: `rule_named` returns the row whose name equals the argument, for every row of the table.

    Class: every row the table holds, several systems owning more than one row each.
    Why it is required: a system may own several rows, so the lookup must read the NAME; a lookup by
    system would return the first row of a multi-row system for every one of its rows.
    What kills it: looking up `rule.system` instead of `rule.name`, or returning the first row.
    Second correct implementation: a dictionary built once from the table; the same rows are returned.
    """
    for rule in GRAPH:
        assert rule_named(rule.name) is rule


def test_rule_named_refuses_a_name_the_table_does_not_hold() -> None:
    """Property: a name outside the table raises `GraphLookupError` whose message names the rules the table holds.

    Class: a misspelling of a held name, and a name no rule resembles.
    Why it is required: the caller is usually holding the misspelling, so a message repeating it back
    withholds the one fact that recovers the call.
    What kills it: returning `None`, or raising `KeyError` with only the argument in the message.
    Second correct implementation: an explicit membership check before a dictionary lookup; the same
    refusal carries the held names.
    """
    with pytest.raises(GraphLookupError) as caught:
        rule_named("observed_record_licensee")

    message = str(caught.value)
    assert "observed_record_licensee" in message
    assert "'observed_record_licence'" in message


@pytest.mark.parametrize(("name", "expected"), sorted(EXPECTED_DOWNSTREAM.items()))
def test_downstream_of_returns_every_transitive_consumer_in_table_order(name: str, expected: tuple[str, ...]) -> None:
    """Property: `downstream_of` returns the hand-computed transitive consumers of a row, in table order, and never the row itself.

    Class: six rows — the first, a rule whose consumers span three hops, a two-hop rule, a leaf, a rule
    nothing reads, and `method_attribution`, whose reads are computed at render time.
    Why it is required: the caller asks which rules a missing artifact strands, so a one-hop answer
    would leave the rules behind the immediate readers, and an answer including the row itself would
    make a rule its own dependency.
    What kills it: a one-hop traversal, a walk that includes the starting row, or an answer returned in
    set order rather than table order.
    Second correct implementation: a depth-first walk with a visited set, then filtering the table by
    membership; the same tuples are returned.
    """
    answer = downstream_of(name)

    assert tuple(rule.name for rule in answer) == expected
    assert name not in {rule.name for rule in answer}


def test_downstream_of_refuses_a_name_the_table_does_not_hold() -> None:
    """Property: `downstream_of` of an unknown rule raises `GraphLookupError` naming the rules the table holds.

    Class: a misspelled rule name.
    Why it is required: an empty tuple means "nothing reads it", so a misspelling answered with one
    would be indistinguishable from a real leaf, and the caller would keep an artifact it meant to cut.
    What kills it: returning `()` for an unknown name.
    Second correct implementation: a membership check before the traversal; the same refusal is raised.
    """
    with pytest.raises(GraphLookupError) as caught:
        downstream_of("observed_records_assembly")

    assert "observed_record_assembly" in str(caught.value)


def test_judgement_rules_are_the_seven_rows_that_read_the_selection() -> None:
    """Property: `judgement_rules` returns exactly the seven rows whose `selection_stage` is not `none`, in table order.

    Class: the selection-consuming rows the approved table marks.
    Why it is required: the set is computed from the field so a later row that gains the property joins
    it without a second list; a listed set here would drift from the rows, and a run would build a
    judgement-stage rule with no selection to read.
    What kills it: returning every row, returning none, or reading a name convention instead of the
    field.
    Second correct implementation: a comprehension over the field, as here; the same seven rows result.
    """
    assert tuple(rule.name for rule in judgement_rules()) == (
        "combined_event_identification",
        "marginal_acceptance",
        "dependence_modelling",
        "event_occurrence_candidates",
        "timeseries_synthesis",
        "event_frequency_labelling",
        "generator_validation",
    )


def test_output_classes_lists_every_declared_output_and_every_identity_file() -> None:
    """Property: `output_classes` lists one triple per declared output, one per row's identity file and one per row's entry file, with the register's three class names verbatim and a `.nc` output under the large-output class.

    Class: every artifact the graph declares — every declared output, every identity file and every entry
    file, without a numeral for the count, which moves whenever a row declares another output.
    Why it is required: the listing is what the estate register's owner matches against, so a missing
    provenance file or a class string reworded here would publish an artifact no register row classifies.
    What kills it: omitting either provenance file, listing it under another name, classing a NetCDF-4
    output as trackable in git, or changing any class string.
    Second correct implementation: building the listing per row in the same order; the same length,
    membership and class strings result.
    """
    listing = output_classes()

    def output_class(name: str) -> str:
        return LARGE_OUTPUT_CLASS if name.endswith(".nc") else OUTPUT_CLASS

    assert len(listing) == sum(len(rule.outputs) + 2 for rule in GRAPH)
    assert set(listing) == {(rule.name, output, output_class(output)) for rule in GRAPH for output in rule.outputs} | {
        (rule.name, IDENTITY_FILE, IDENTITY_CLASS) for rule in GRAPH
    } | {(rule.name, ENTRY_FILE, IDENTITY_CLASS) for rule in GRAPH}
    assert [entry[2] for entry in listing].count(IDENTITY_CLASS) == 2 * len(GRAPH)
    assert any(entry[2] == LARGE_OUTPUT_CLASS for entry in listing)


def test_the_module_docstring_states_the_three_commitments() -> None:
    """Property: the module docstring contains the three statements the table implements, and names the four functions and the identity file.

    Class: any version of the docstring, searched whole.
    Why it is required: the statements are the deliverable text; a docstring reduced to a list of names
    would leave the reason the table is one place unstated for the next editor.
    What kills it: deleting or rephrasing a statement, or ceasing to name a function.
    Second correct implementation: the sentences in any surrounding prose; the check asserts containment
    only.
    """
    docstring = graph.__doc__ or ""

    assert "The table is the single statement of step order and of data dependency" in docstring
    assert "The rule-to-system mapping is a FIELD of the row, never a naming convention" in docstring
    assert "A rule that needs part of the run's selection artifact says how much with its own field" in docstring
    for name in ("rule_named", "output_classes", "downstream_of", "judgement_rules"):
        assert name in docstring
    assert "implementation_identity.json" in docstring


def test_the_workflow_package_reexports_the_graph_surface() -> None:
    """Property: the package exposes the graph's public names, each identical to the module's object, and lists them in `__all__`.

    Class: the seven re-exported names.
    Why it is required: a sibling imports from the package, so a name missing there is a second import
    route a reader has to discover; and an `__all__` entry with no attribute is an import failure at the
    first star import.
    What kills it: dropping an import, or listing a name that does not exist.
    Second correct implementation: any import order; the checks are identity and membership assertions.
    """
    for name in (
        "GRAPH",
        "GraphLookupError",
        "RuleSpec",
        "downstream_of",
        "judgement_rules",
        "output_classes",
        "rule_named",
    ):
        assert name in workflow.__all__
        assert getattr(workflow, name) is getattr(graph, name)

    assert "IDENTITY_FILE" not in workflow.__all__
    assert "ENTRY_FILE" not in workflow.__all__
    assert workflow.__all__ == sorted(workflow.__all__)


def _ancestors(rows: tuple[RuleSpec, ...], name: str) -> set[str]:
    """The rows `name` reads from, directly or through another row."""
    producers = {output: rule.name for rule in rows for output in rule.outputs}
    found: set[str] = set()
    pending = [name]
    while pending:
        current = pending.pop()
        for read in next(rule for rule in rows if rule.name == current).reads:
            producer = producers[read]
            if producer not in found:
                found.add(producer)
                pending.append(producer)
    return found


def _design_graph(*targets: dict) -> tuple[RuleSpec, ...]:
    return design_graph.build_graph(config(list(targets)))


def rule_in(rows: tuple[RuleSpec, ...], name: str) -> RuleSpec:
    return next(rule for rule in rows if rule.name == name)


def test_the_sampler_and_publisher_edges_equal_the_resolved_union_and_the_branch_outputs() -> None:
    """Property: the sampler reads exactly the union of the targets' resolved read sets as graph artifacts, and the publisher reads the five outputs of the branch plus that union.

    Class: a joint target and a second target of another formulation naming a second copula, so the union holds two copulas.
    Why it is required: DR-11 builds the edges from `resolve_target_reads`; a hand-listed edge set would drift from the registries.
    What kills it: reading `joint_model.json`, reading one target's set only, or a publisher that omits the sampler's inputs.
    Second correct implementation: expanding each read of each target by hand, as this test does.
    """
    rows = _design_graph(
        target(routes.MCDS_OR),
        target(routes.MCDS_AND, copula=DESIGN_COPULA, statistics=[RAIN, NTR], companions=[VOLUME]),
    )
    union = {"exceedance_fits.json", "observed_occurrence.json", f"{PAIR_COPULA}.json", f"{DESIGN_COPULA}.json"}

    assert set(rule_in(rows, "monte_carlo_design_storms").reads) == union
    assert rule_in(rows, "monte_carlo_design_storms").outputs == (
        "design_storm_targets.json",
        "design_storm_attempts.json",
        "design_storm_modal_vectors.json",
    )
    five = {
        "design_storm_targets.json",
        "design_storm_attempts.json",
        "design_storm_modal_vectors.json",
        "design_storm_forcing.nc",
        "design_storm_synthesis_statistics.nc",
    }
    assert set(rule_in(rows, "boundary_condition_output_design").reads) == five | union
    assert {f"{PAIR_COPULA}.json", f"{DESIGN_COPULA}.json"} <= set(rule_in(rows, "dependence_modelling").outputs)
    assert "observed_donor_index.json" not in rule_in(rows, "timeseries_synthesis_design").reads


def test_the_donor_index_is_on_the_sampler_synthesis_and_publisher_rows_under_observed_event_rescaling() -> None:
    """Property: a target selecting observed_event_rescaling puts the donor index on the sampler, the synthesis row and the publisher, and the event-identification row declares it.

    Class: one rescaling target against one target of the default structure.
    Why it is required: the index reaches three rows by three routes (DR-8), and a row without it cannot check donor provenance.
    What kills it: leaving the index off the synthesis row, or reading it under the default structure.
    Second correct implementation: reading the index name from the registry's temporal inputs.
    """
    rescaled = _design_graph(
        target(routes.MCDS_OR, temporal_structure=routes.OBSERVED_EVENT_RESCALING, donor_index=DONOR_INDEX)
    )
    plain = _design_graph(target(routes.MCDS_OR))

    for name in ("monte_carlo_design_storms", "timeseries_synthesis_design", "boundary_condition_output_design"):
        assert "observed_donor_index.json" in rule_in(rescaled, name).reads, name
        assert "observed_donor_index.json" not in rule_in(plain, name).reads, name
    assert "observed_donor_index.json" in rule_in(rescaled, "combined_event_identification").outputs


def test_no_generator_row_is_an_ancestor_of_any_row_of_the_design_branch() -> None:
    """Property: the sampler, the synthesis row and the publisher have none of the generator's rows among their ancestors.

    Class: the branch of a graph built from a rescaling target, whose donor index and copulas come from the fitting side only.
    Why it is required: the catalog is built from fitted levels, so a read of a generator product would tie it to a sample.
    What kills it: the old stub's read of `joint_model.json`, or a read of `synthetic_forcing.nc`.
    Second correct implementation: forward reachability from each generator row.
    """
    rows = _design_graph(
        target(routes.MCDS_OR, temporal_structure=routes.OBSERVED_EVENT_RESCALING, donor_index=DONOR_INDEX)
    )

    for name in ("monte_carlo_design_storms", "timeseries_synthesis_design", "boundary_condition_output_design"):
        assert not _ancestors(rows, name) & set(design_graph.GENERATOR_ROWS), name
        assert "joint_model.json" not in rule_in(rows, name).reads


def test_a_built_graph_orders_every_read_after_its_producer_and_keeps_output_names_unique() -> None:
    """Property: in a graph built from a design, every read resolves to an earlier row's output and no output name repeats.

    Class: the built graph with copula files added to `dependence_modelling`.
    Why it is required: the engine renders each name as one edge; a copula file declared after its reader would wait on nothing.
    What kills it: appending the copula outputs to a later row, or a copula named like another output.
    Second correct implementation: running the engine over the graph.
    """
    rows = _design_graph(target(routes.MCDS_OR))
    seen: set[str] = set()
    for rule in rows:
        assert set(rule.reads) <= seen, rule.name
        assert not set(rule.outputs) & seen, rule.name
        seen |= set(rule.outputs)


def test_a_copula_identifier_that_is_not_a_plain_file_name_or_names_another_output_is_refused() -> None:
    """Property: a copula identifier naming a path or a branch output is refused at graph build.

    Class: one path-like identifier and one identifier equal to a branch output's stem.
    Why it is required: `publish_copulas` writes `{identifier}.json` in one folder, and a name with a separator escapes it.
    What kills it: declaring any identifier as an output.
    Second correct implementation: validating in the sampling design.
    """
    with pytest.raises(GraphLookupError, match="plain file"):
        design_graph.build_graph(config([target(routes.MCDS_OR, copula="../escape")]))
    with pytest.raises(GraphLookupError, match="plain file"):
        design_graph.build_graph(config([target(routes.MCDS_OR, copula="design_storm_attempts")]))


def test_the_branch_file_names_are_the_ones_the_owning_modules_write() -> None:
    """Property: the graph's sampler output names equal the sampler row's own and the ledger's constants, and the old output is gone.

    Class: the three names against the constants.
    Why it is required: the graph stays data-only, so its literals are checked against the modules that write the files.
    What kills it: renaming a file in one place.
    Second correct implementation: importing the constants into the graph.
    """
    sampler = rule_named("monte_carlo_design_storms")
    assert sampler.outputs == row_module.OUTPUTS
    assert sampler.outputs[1:] == (ledger.ATTEMPTS_FILE, ledger.MODAL_FILE)
    assert event_set.DONOR_INDEX_FILE in rule_named("combined_event_identification").outputs
    assert design_graph.DONOR_INDEX == event_set.DONOR_INDEX_FILE
