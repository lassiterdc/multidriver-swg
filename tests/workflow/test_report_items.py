"""Check the report-item conventions: what an item may name, what the graph declares, and what the report shows.

Each check here is written against a form the defect takes when the conventions stop being one statement:
a heading that renders as a blank group, an output the page can only offer as a download, an item naming a
file its rule never declares, two items claiming one artifact, and a report whose one computed section is
absent because the workflow file never flagged it. The last check runs the real engine with its report
option, because the flag travels from the row through the rendered output directive into the engine's own
report, and only a run shows all three agree.

The stub body writes empty artifacts, so the report's content is empty as well; what is asserted is where
the citation section APPEARS, which is the convention this module exists to hold.
"""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from multidriver_swg.workflow.graph import GRAPH, GraphLookupError, RuleSpec
from multidriver_swg.workflow.report_items import (
    CITATION,
    DECISION_VIEWS,
    DIVERGENCE,
    IN_PAGE_SUFFIXES,
    OCCURRENCE,
    SELECTIONS,
    ReportItem,
    ReportItemError,
)
from tests.workflow.conftest import Estate, ToolkitCopy, write_record
from tests.workflow.test_ruling_stop import stubbed_bodies


@pytest.fixture
def toolkit_copy(toolkit_copy: ToolkitCopy) -> ToolkitCopy:
    """The committed copy with the rows these checks stub removed, so the graph runs over stubs."""
    return stubbed_bodies(toolkit_copy)


# Every artifact the graph declares, in table order: the full target list a conforming run builds.
ALL_TARGETS = tuple(f"{rule.name}/{output}" for rule in GRAPH for output in rule.outputs)

# The items the graph declares, as the table states them, in table order: the rule, the declared output and
# the heading. The two occurrence figures sit under their own heading, the eight judgement view directories
# under the decision-views heading, and the citation section under the citation heading.
EXPECTED_ITEMS = (
    ("event_occurrence_counts", "occurrence_figures.html", "Event occurrence"),
    ("ids_thresholds", "ids_thresholds_view", "Decision views"),
    ("ids_pooling", "ids_pooling_view", "Decision views"),
    ("ids_exclusion", "ids_exclusion_view", "Decision views"),
    ("ids_statistics", "ids_statistics_view", "Decision views"),
    ("ids_marginals", "ids_marginals_view", "Decision views"),
    ("ids_lag_supports", "ids_lag_supports_view", "Decision views"),
    ("ids_dependence", "ids_dependence_view", "Decision views"),
    ("ids_frequency", "ids_frequency_view", "Decision views"),
    ("selection_summary", "selection_summary.html", "Selections"),
    ("event_occurrence_candidates", "candidate_figures.html", "Event occurrence"),
    ("method_attribution", "citation_section.html", "Citation"),
)


def _report_categories(report: Path) -> dict[str, dict[str, list[str]]]:
    """Return the category table the report page carries, read from the page's own data."""
    text = report.read_text(encoding="utf-8")
    prefix = "var categories = "
    line = next(candidate for candidate in text.splitlines() if candidate.strip().startswith(prefix))
    return json.loads(line.strip().removeprefix(prefix).removesuffix(";"))


@pytest.mark.parametrize("category", ["", "   ", "\n\t"], ids=["empty", "spaces", "whitespace"])
def test_an_item_with_no_heading_is_refused(category: str) -> None:
    """Property: a report item whose category is empty or blank raises `ReportItemError` naming the item's output.

    Class: an empty heading, spaces and a tab: the three ways a heading is written and read as absent.
    Why it is required: the category is the heading the page groups an item under, so an empty one is an
    item shown under no name — present in the report and unfindable in it.
    What kills it: accepting an empty heading, or checking truth instead of non-whitespace text.
    Second correct implementation: a validator that normalises the heading first and refuses the empty
    result; the same three values are refused.
    """
    with pytest.raises(ReportItemError) as caught:
        ReportItem("citation_section.html", category)

    assert "citation_section.html" in str(caught.value)


@pytest.mark.parametrize(
    ("output", "suffix"),
    [
        ("citation_section.txt", ".txt"),
        ("table.csv", ".csv"),
        ("observed_record.json", ".json"),
        ("notes", ""),
        ("archive.tar.gz", ".gz"),
        (".hidden", ""),
    ],
)
def test_an_item_whose_output_the_page_cannot_show_is_refused(output: str, suffix: str) -> None:
    """Property: an output whose suffix is outside the admitted set raises `ReportItemError` naming the output, its suffix and every admitted suffix.

    Class: a text file, a table, a JSON record, an extensionless name, a double extension and a name whose
    only dot is its first character.
    Why it is required: a file the page cannot display appears as a download button, which is the second
    surface the convention exists to refuse; and the message is the repair, so it must name what it read
    and what it accepts.
    What kills it: admitting every suffix, reading the FIRST dot instead of the last, or a message that
    withholds the admitted set.
    Second correct implementation: a table of extensions read from the name's tail; the same six names are
    refused with the same facts in the message.
    """
    with pytest.raises(ReportItemError) as caught:
        ReportItem(output, CITATION)

    message = str(caught.value)
    assert repr(suffix) in message
    assert output in message
    for admitted in IN_PAGE_SUFFIXES:
        assert admitted in message


def test_every_admitted_suffix_is_accepted() -> None:
    """Property: one item per admitted suffix is built and keeps its output and heading unchanged.

    Class: the admitted set, one name per member.
    Why it is required: the set is what a figure or an HTML page is written as; a refusal that also
    rejected an admitted form would leave no way to publish the items the convention is FOR.
    What kills it: a suffix list that disagrees with the check, or a check that compares the wrong slice.
    Second correct implementation: any membership test over the same tuple; the same items are admitted.
    """
    for suffix in IN_PAGE_SUFFIXES:
        item = ReportItem(f"figure{suffix}", CITATION)
        assert item.output == f"figure{suffix}"
        assert item.category == CITATION


def test_a_report_item_is_frozen() -> None:
    """Property: assigning to an item's field raises `FrozenInstanceError`.

    Class: the item record.
    Why it is required: the item is held in a frozen row of the table and read when the workflow file is
    rendered, so a mutable item would let one reader change the heading another renders.
    What kills it: dropping `frozen=True` from the dataclass.
    Second correct implementation: a named tuple; the same assignment is refused.
    """
    item = ReportItem("citation_section.html", CITATION)

    with pytest.raises(AttributeError):
        item.category = DIVERGENCE  # type: ignore[misc]


def test_a_report_item_with_htmlindex_names_a_directory_and_an_entry_page() -> None:
    """Property: an item carrying `htmlindex` accepts a directory output name with no suffix and keeps the index page.

    Class: the directory output an interactive decision view declares, with `index.html` as its entry page.
    Why it is required: the engine opens a directory report item through its htmlindex, so the conventions must
    apply the suffix rule to the index page and not to the directory name.
    What kills it: suffix-checking the directory name, dropping the htmlindex field, or refusing every name
    without an extension.
    Second correct implementation: any branch that validates the htmlindex instead of the output name; the same
    item is built.
    """
    item = ReportItem("ids_thresholds_view", DECISION_VIEWS, htmlindex="index.html")

    assert item.output == "ids_thresholds_view"
    assert item.category == DECISION_VIEWS
    assert item.htmlindex == "index.html"
    assert ReportItem("statement.html", CITATION).htmlindex is None


@pytest.mark.parametrize(
    "htmlindex", ["index", "index.txt", ".hidden", ""], ids=["no-suffix", "text", "hidden", "blank"]
)
def test_a_report_item_whose_htmlindex_is_not_an_in_page_page_is_refused(htmlindex: str) -> None:
    """Property: an htmlindex outside the admitted suffixes or blank raises `ReportItemError` naming the item and the index.

    Class: an extensionless index, a text index, a dot-name with no suffix, and an empty name.
    Why it is required: the engine opens the directory through that file, so an index the page cannot show is a
    directory report item whose link has no entry page.
    What kills it: accepting any non-empty index, or checking the directory name instead.
    Second correct implementation: the same membership check over the index's last-dot suffix; the same four values
    are refused with the admitted suffixes named.
    """
    with pytest.raises(ReportItemError) as caught:
        ReportItem("ids_thresholds_view", DECISION_VIEWS, htmlindex=htmlindex)

    message = str(caught.value)
    assert "ids_thresholds_view" in message
    assert "htmlindex" in message
    if htmlindex:
        assert repr(htmlindex) in message
    for admitted in IN_PAGE_SUFFIXES:
        assert admitted in message


def test_a_row_refuses_an_item_for_an_output_it_does_not_declare() -> None:
    """Property: a row carrying an item for a file outside its `outputs` raises `GraphLookupError` naming both.

    Class: a row whose one reported file it does not declare.
    Why it is required: the engine flags one of a rule's outputs; an item naming anything else is a report
    entry the engine can only fail on, and it would be discovered when the report is built rather than
    where the row was written.
    What kills it: dropping the membership check, or checking the item's own output against nothing.
    Second correct implementation: an explicit resolution of every item to the row's output tuple; the same
    row is refused.
    """
    with pytest.raises(GraphLookupError) as caught:
        RuleSpec(
            name="reports_a_file_it_lacks",
            system="reporting",
            outputs=("declared.html",),
            report_items=(ReportItem("undeclared.html", CITATION),),
        )

    message = str(caught.value)
    assert "undeclared.html" in message
    assert "reports_a_file_it_lacks" in message


def test_a_row_refuses_two_items_for_one_output() -> None:
    """Property: a row carrying two items that name one output raises `GraphLookupError`.

    Class: a row with two headings claimed for the same declared output.
    Why it is required: an artifact appears in the report once, so a second item is a second statement of
    where it appears and the page would show it twice under two groups.
    What kills it: dropping the duplicate check, or comparing item objects rather than their outputs.
    Second correct implementation: building the listing and comparing its length with a set's; the same row
    is refused.
    """
    with pytest.raises(GraphLookupError):
        RuleSpec(
            name="reports_one_output_twice",
            system="reporting",
            outputs=("declared.html",),
            report_items=(
                ReportItem("declared.html", CITATION),
                ReportItem("declared.html", DIVERGENCE),
            ),
        )


@pytest.mark.parametrize("value", [{"item": "declared.html"}, "declared.html", 7], ids=["mapping", "text", "number"])
def test_a_row_refuses_a_report_item_collection_of_another_kind(value: object) -> None:
    """Property: a `report_items` value that is a mapping, a bare non-item or a number raises `GraphLookupError`.

    Class: the three kinds a hand edit produces that are not a collection of items.
    Why it is required: a mapping's values are not items and a number iterates over nothing, so a row built
    from either would silently publish nothing while its writer believed it published something.
    What kills it: storing the value as given, or iterating it without a kind check.
    Second correct implementation: a kind check before normalisation, with any accepted kind handed to the
    same per-item check; the same three values are refused.
    """
    with pytest.raises(GraphLookupError):
        RuleSpec(name="reports", system="reporting", outputs=("declared.html",), report_items=value)


def test_a_row_stores_a_bare_item_and_a_list_as_tuples() -> None:
    """Property: one item written without its trailing comma, and a list of items, both become tuples of the same items.

    Class: the two forms a one-item or hand-written collection takes.
    Why it is required: the row is frozen and rendered later, so a list stored as given would be mutable
    inside a record this module calls immutable, and a bare item would be a value no reader could iterate.
    What kills it: storing either value unchanged.
    Second correct implementation: refusing both instead of normalising; this test pins the normalising
    branch because that is the one a compute system's later edit reaches.
    """
    bare = RuleSpec(
        name="bare", system="reporting", outputs=("declared.html",), report_items=ReportItem("declared.html", CITATION)
    )
    listed = RuleSpec(
        name="listed",
        system="reporting",
        outputs=("declared.html",),
        report_items=[ReportItem("declared.html", CITATION)],
    )

    assert bare.report_items == (ReportItem("declared.html", CITATION),)
    assert listed.report_items == bare.report_items
    assert isinstance(bare.report_items, tuple) and isinstance(listed.report_items, tuple)


def test_the_graphs_report_items_are_the_occurrence_figures_the_views_and_the_citation_section() -> None:
    """Property: the table declares exactly eleven report items — the two occurrence figures, the eight view directories under their heading, and the attribution row's citation section.

    Class: every row of the table and every item it declares.
    Why it is required: the citation section is what the attribution row publishes, the occurrence figures are
    what the occurrence rows publish, and the eight decision views are what the judgement rows publish; an item
    beyond these would be a claim that some system publishes a figure it does not write. The headings are
    constants because a caller groups items by them.
    What kills it: an item added to another row, the citation or a view item removed, or any heading reworded.
    Second correct implementation: a listing computed per row, as here; the same eleven values result.
    """
    items = tuple((rule.name, item.output, item.category) for rule in GRAPH for item in rule.report_items)

    assert items == EXPECTED_ITEMS
    assert CITATION == "Citation"
    assert DECISION_VIEWS == "Decision views"
    assert DIVERGENCE == "Divergence report"
    assert IN_PAGE_SUFFIXES == (".html", ".svg", ".png", ".jpg", ".jpeg", ".gif")
    for rule in GRAPH:
        for item in rule.report_items:
            if rule.name.startswith("ids_"):
                assert item.htmlindex == "index.html"


def test_the_engine_report_shows_the_citation_section_under_its_category(
    toolkit_copy: ToolkitCopy, estate: Estate, engine
) -> None:
    """Property: a full run whose engine is asked for its report produces one whose category table holds the citation section under `Citation`, the two occurrence figures under `Event occurrence`, the eight view directories under `Decision views`, the selection summary under `Selections`, and nothing else.

    Class: one committed toolkit copy, its full target list, and the report the engine builds after the run.
    Why it is required: the flag travels from the row through the rendered output directive into the
    engine's report, so this is the only check that the three agree — a row declaring an item the file
    never flags, or a file flagging something no row declares, leaves the page without the section the run
    is supposed to publish. The directory items are checked through the same table: the engine shows each
    view directory, and the directory holds the entry page the item names.
    What kills it: rendering the outputs as bare paths, flagging every output, or naming the heading from
    the file rather than the row.
    Second correct implementation: any rendering that reads the row's items; the same categories and paths
    result. The engine's report build is what reads them, so the check is on its output.
    """
    write_record(estate, ALL_TARGETS, stub_graph=True)
    report = estate.run_output / "report.html"

    completed = engine(
        toolkit_copy,
        estate,
        extra_arguments=("--report", str(report), "--report-after-run"),
    )

    assert completed.returncode == 0, completed.stderr
    assert report.is_file(), completed.stdout
    categories = _report_categories(report)

    assert set(categories) == {CITATION, DECISION_VIEWS, OCCURRENCE, SELECTIONS}
    assert OCCURRENCE == "Event occurrence"
    shown_by_category = {
        category: [path for paths in subcategories.values() for path in paths]
        for category, subcategories in categories.items()
    }
    assert shown_by_category[CITATION] == ["method_attribution/citation_section.html"]
    assert shown_by_category[SELECTIONS] == ["selection_summary/selection_summary.html"]
    assert sorted(shown_by_category[OCCURRENCE]) == [
        "event_occurrence_candidates/candidate_figures.html",
        "event_occurrence_counts/occurrence_figures.html",
    ]
    view_rows = [rule for rule in GRAPH if rule.name.startswith("ids_") and rule.report_items]
    assert sorted(shown_by_category[DECISION_VIEWS]) == sorted(
        f"{rule.name}/{rule.outputs[0]}/index.html" for rule in view_rows
    )
    assert (estate.run_output / "method_attribution" / "citation_section.html").is_file()
    for rule in view_rows:
        assert (estate.run_output / rule.name / rule.outputs[0] / "index.html").is_file()
