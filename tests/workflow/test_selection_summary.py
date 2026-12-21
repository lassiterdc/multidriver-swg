"""The run report's selection summary: each choice in force, with the note written for that very value.

The documents are written by the apply command itself (the threshold and exclusion rows) or by the selection writer (the
selection document's own rows), so each case shows the page against the form the writers record, not against a form this
file restates. A note is shown only when its recorded `choice` is the value in force, which is the state a failed
configuration commit, a hand edit of the configuration or a later apply leaves behind.
"""

from __future__ import annotations

from pathlib import Path

import pytest

from multidriver_swg.interactive_decision_support.apply import apply_fragment
from multidriver_swg.run_configuration.selection_update import canonical_choice, update_selection
from multidriver_swg.workflow.cli import EXIT_COMPLETED
from multidriver_swg.workflow.graph import GRAPH, GraphLookupError, RuleSpec, rule_named
from multidriver_swg.workflow.report_items import SELECTIONS
from multidriver_swg.workflow.rule_bodies import RuleContext, body_for
from multidriver_swg.workflow.run_start import RUN_START_FILE, read_run_start
from multidriver_swg.workflow.selection_summary import NO_SELECTION_DOCUMENT, render_selection_summary
from tests.interactive_decision_support.test_apply import (
    EXCLUSION_CHOICE,
    EXCLUSION_DEFINITIONS,
    EXCLUSION_RECORDS,
    Run,
    event_set,
    make_run,
    sweep,
    threshold,
)
from tests.interactive_decision_support.test_apply import (
    event_definitions_read as _event_definitions_read,  # noqa: F401 - the fixture, named by `usefixtures`
)


def page(run: Run) -> str:
    return render_selection_summary(read_run_start(run.directory / RUN_START_FILE))


def line(text: str, address: str) -> str:
    """The table row of `address`, so an assertion about one choice cannot be satisfied by another's note."""
    rows = [row for row in text.splitlines() if f"<td>{address}</td>" in row]
    assert len(rows) == 1, f"{address!r} is listed {len(rows)} times in the page"
    return rows[0]


@pytest.mark.usefixtures("_event_definitions_read")
def test_a_threshold_is_shown_with_the_note_written_for_it(tmp_path: Path) -> None:
    """After 10 with note A the page shows 10 and note A, and after 20 with no note it shows 20 and no note."""
    run = make_run(tmp_path)
    sweep(run, 10.0, 20.0)

    assert threshold(run, "10", "note A") == EXIT_COMPLETED
    shown = line(page(run), "thresholds.rain")
    assert "<td>10.0</td>" in shown
    assert "note A" in shown

    assert threshold(run, "20") == EXIT_COMPLETED
    shown = line(page(run), "thresholds.rain")
    assert "<td>20.0</td>" in shown
    assert "note A" not in shown
    assert shown.endswith("<td></td></tr>")


@pytest.mark.usefixtures("_event_definitions_read")
def test_a_note_written_for_another_value_is_not_shown(tmp_path: Path) -> None:
    """Property: with 10 in force and a justification whose choice is 20, the page shows 10 and no note.

    The state is one a failed configuration commit leaves: the note is written for the value the commit would have put in
    force, and the configuration still holds the old one.
    """
    run = make_run(tmp_path)
    sweep(run, 10.0, 20.0)
    assert threshold(run, "20", "a note for twenty") == EXIT_COMPLETED
    text = run.configuration.read_text(encoding="utf-8")
    assert "threshold = 20.0" in text
    run.configuration.write_text(text.replace("threshold = 20.0", "threshold = 10.0"), encoding="utf-8")

    shown = line(page(run), "thresholds.rain")

    assert "<td>10.0</td>" in shown
    assert "a note for twenty" not in shown


@pytest.mark.usefixtures("_event_definitions_read")
def test_a_note_only_update_changes_the_page_and_nothing_else(tmp_path: Path) -> None:
    """Applying the value in force with a new note leaves the configuration alone, and the page shows the new note."""
    run = make_run(tmp_path)
    sweep(run, 10.0)
    assert threshold(run, "10", "first note") == EXIT_COMPLETED
    configuration = run.configuration.read_bytes()

    assert threshold(run, "10", "second note") == EXIT_COMPLETED

    assert run.configuration.read_bytes() == configuration
    shown = line(page(run), "thresholds.rain")
    assert "second note" in shown
    assert "first note" not in shown


@pytest.mark.usefixtures("_event_definitions_read")
def test_the_note_is_escaped_in_the_page(tmp_path: Path) -> None:
    run = make_run(tmp_path)
    sweep(run, 10.0)
    assert threshold(run, "10", "<script>x</script> & more") == EXIT_COMPLETED

    text = page(run)

    assert "<script>" not in text
    assert "&lt;script&gt;x&lt;/script&gt; &amp; more" in text


def test_an_exclusion_note_is_shown_only_while_the_table_in_force_is_the_one_it_was_written_for(tmp_path: Path) -> None:
    run = make_run(tmp_path, event_definitions=EXCLUSION_DEFINITIONS)
    run.evidence("event_set.json", event_set())
    fragment = run.fragment("exclusion", EXCLUSION_RECORDS, EXCLUSION_CHOICE, ["17.125"], "radar gaps")
    assert apply_fragment(fragment, run.directory) == EXIT_COMPLETED

    shown = line(page(run), "exclusion.run")
    assert "17.125" in shown
    assert "radar gaps" in shown

    text = run.configuration.read_text(encoding="utf-8")
    assert "percent_missing = 17.125" in text
    run.configuration.write_text(text.replace("percent_missing = 17.125", "percent_missing = 20"), encoding="utf-8")
    shown = line(page(run), "exclusion.run")
    assert "20" in shown
    assert "radar gaps" not in shown


def test_the_selection_documents_own_rows_show_their_notes_when_the_recorded_choice_is_in_force(tmp_path: Path) -> None:
    run = make_run(tmp_path)
    in_force = "compound.rainfall_depth.gamma.identity"
    statistics = ["rainfall_depth", "surge_height", "wind"]
    update_selection(
        run.selection,
        {
            ("justifications", "statistics.compound"): {
                "writer": "interactive",
                "text": "keep wind",
                "choice": canonical_choice(statistics),
            },
            ("justifications", "selection.compound.rainfall_depth"): {
                "writer": "interactive",
                "text": "gamma was stale",
                "choice": canonical_choice("compound.rainfall_depth.lognormal.identity"),
            },
        },
    )

    text = page(run)

    assert "keep wind" in line(text, "statistics.compound")
    shown = line(text, "selection.compound.rainfall_depth")
    assert in_force in shown
    assert "gamma was stale" not in shown


def test_a_run_whose_record_names_no_selection_document_says_so_and_lists_the_configuration(tmp_path: Path) -> None:
    run = make_run(tmp_path, selection=False)

    text = page(run)

    assert NO_SELECTION_DOCUMENT in text
    assert "<td>thresholds.rain</td>" in text


def test_the_row_is_a_report_item_under_selections_and_takes_the_selection_document() -> None:
    row = rule_named("selection_summary")

    assert [(item.output, item.category) for item in row.report_items] == [("selection_summary.html", SELECTIONS)]
    assert SELECTIONS == "Selections"
    assert row.system == "workflow-orchestration"
    assert row.reads == ()
    assert [spec.name for spec in GRAPH if spec.selection_document_input] == ["selection_summary"]


def test_the_row_body_writes_the_page_from_the_run_start_record(tmp_path: Path) -> None:
    run = make_run(tmp_path)
    (run.directory / "selection_summary").mkdir()
    output = run.directory / "selection_summary" / "selection_summary.html"
    body = body_for("selection_summary")

    body.run(
        RuleContext(
            rule_name="selection_summary",
            system="workflow-orchestration",
            inputs=(run.selection,),
            outputs=(output,),
            identity=None,  # type: ignore[arg-type]
        )
    )

    assert output.read_text(encoding="utf-8") == page(run)


def test_a_row_that_declares_the_selection_input_with_a_non_boolean_is_refused() -> None:
    with pytest.raises(GraphLookupError, match="selection_document_input"):
        RuleSpec(name="x", system="y", outputs=("z.json",), selection_document_input="yes")  # type: ignore[arg-type]


def test_the_exclusion_row_is_listed_at_one_address_with_and_without_a_note(tmp_path: Path) -> None:
    run = make_run(tmp_path, event_definitions=EXCLUSION_DEFINITIONS)
    run.evidence("event_set.json", event_set())

    assert line(page(run), "exclusion.run")

    fragment = run.fragment("exclusion", EXCLUSION_RECORDS, EXCLUSION_CHOICE, ["17.125"], "radar gaps")
    assert apply_fragment(fragment, run.directory) == EXIT_COMPLETED

    assert "radar gaps" in line(page(run), "exclusion.run")
