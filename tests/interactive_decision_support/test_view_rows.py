"""Check the run graph's `ids_` rows against the closed judgement table.

The judgement table and the graph are two statements of the same rows: the table names each judgement's rule
and its evidence records, and the graph's `ids_` rows declare those rules and their reads. These checks hold
the two together so a renamed rule or a read outside a row's own evidence records fails here rather than in a
view body that never starts.
"""

from __future__ import annotations

from multidriver_swg.interactive_decision_support.judgements import JUDGEMENTS
from multidriver_swg.workflow.graph import GRAPH, DisplayInput


def _ids_rows():
    """Return the graph rows whose names carry the judgement-rule prefix."""
    return tuple(rule for rule in GRAPH if rule.name.startswith("ids_"))


def test_the_ids_rows_are_exactly_the_judgement_table_rules() -> None:
    """Property: the graph's `ids_` row names equal the set of rules the judgement table names.

    Class: the closed judgement table and the shipped run graph.
    Why it is required: the table's rule column is the one statement of which judgement views exist, so a row
    added, missing or renamed on either side is a view the run never builds or a rule with no judgement.
    What kills it: dropping a view row, inventing an `ids_` row the table does not name, or keying rows on the
    hyphenated judgement key instead of the table's rule.
    Second correct implementation: any comparison of the two rule-name sets; the same equality holds.
    """
    assert {rule.name for rule in _ids_rows()} == {judgement.rule for judgement in JUDGEMENTS}


def test_each_ids_row_reads_only_a_subset_of_its_judgements_evidence_records() -> None:
    """Property: every `ids_` row's declared reads are a subset of its judgement's evidence records.

    Class: every judgement row and its declared reads.
    Why it is required: a view row reads only its own judgement's evidence records, so a read naming another
    judgement's record or an artifact the table does not name is an edge the row does not own.
    What kills it: a read copied from a different judgement, an extra artifact name, or a rule whose reads are
    not checked against the table.
    Second correct implementation: comparing each row's reads with the set the table gives for its rule; the
    same subset check holds for every row.
    """
    by_rule = {judgement.rule: judgement for judgement in JUDGEMENTS}
    for rule in _ids_rows():
        judgement = by_rule[rule.name]
        assert set(rule.reads) <= set(judgement.evidence_records), rule.name


def test_only_ids_dependence_declares_a_display_input() -> None:
    """Property: the only row carrying a display input is `ids_dependence`, declaring `prepared_selection` for the `dependence` decision.

    Class: every row of the shipped table and its display inputs.
    Why it is required: a named procedure chooses the joint fit setting alone, so only the dependence row reads
    a procedure's prepared selection as a display-only input; any other row declaring one would read a result
    for a decision no procedure makes.
    What kills it: moving the display input to another row, renaming its source or decision, or adding a second
    display input.
    Second correct implementation: a listing computed per row; the same single entry results.
    """
    assert {rule.name: rule.display_inputs for rule in GRAPH if rule.display_inputs} == {
        "ids_dependence": (DisplayInput("prepared_selection", "dependence"),)
    }
