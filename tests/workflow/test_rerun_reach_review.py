"""Independent checks of the pre-run refusal of a rerun list whose rebuild would stop at a checkpoint.

The oracle here is a second computation of the rule, written from the design's statement of it and sharing no
code with `pre_run`: sets and explicit loops over the rows' own reads and outputs, with no call to
`downstream_of`. It is compared with `_rerun_additions` over the shipped table, over every pair of rows, over
seeded random tables, and against the account of the shipped table that the design states cell by cell.
"""

from __future__ import annotations

import itertools
import random
from pathlib import Path

import pytest

import multidriver_swg.workflow.pre_run as pre_run
from multidriver_swg.workflow.graph import GRAPH, GraphLookupError, RuleSpec
from multidriver_swg.workflow.pre_run import PreRunError, compute_targets
from multidriver_swg.workflow.run_start import RUN_START_FILE
from tests.workflow.conftest import ToolkitCopy
from tests.workflow.test_pre_run import VALID_SELECTION, _estate, _prepare, _write_rerun_list

ATTRIBUTION = "method_attribution"
MERGE = "observed_record_assembly"
IDENTIFICATION = "combined_event_identification"

# The design's account of the shipped table, one entry per row that is refused: the rows the message tells a
# user to add. Every row absent from a mapping is admitted, either because it lies below the last checkpoint or
# because the kept-absent run does not build it.
HELD_REFUSED = {
    "observed_record_pre_selection": (
        "threshold_sweep",
        MERGE,
        IDENTIFICATION,
        "ids_thresholds",
        "ids_pooling",
        "ids_frequency",
    ),
    "per_source_event_selection": (MERGE, IDENTIFICATION, "ids_pooling", "ids_frequency"),
    "observed_record_licence": (MERGE, IDENTIFICATION, "ids_pooling", "ids_frequency"),
    MERGE: (IDENTIFICATION, "ids_frequency"),
    "event_frequency_fit": (IDENTIFICATION, "ids_frequency"),
}
KEPT_REFUSED = {
    "observed_record_pre_selection": ("threshold_sweep", MERGE, "ids_thresholds", "ids_pooling", "ids_frequency"),
    "per_source_event_selection": (MERGE, "ids_pooling", "ids_frequency"),
    "observed_record_licence": (MERGE, "ids_pooling", "ids_frequency"),
    MERGE: ("ids_frequency",),
    "event_frequency_fit": ("ids_frequency",),
}


def _rows(table: tuple[RuleSpec, ...]) -> list[tuple[str, tuple[str, ...], tuple[str, ...], bool]]:
    return [(rule.name, tuple(rule.reads), tuple(rule.outputs), rule.checkpoint) for rule in table]


def prototype(listed: tuple[str, ...], targets: tuple[str, ...], table: tuple[RuleSpec, ...]) -> tuple[str, ...]:
    """The rows to add to `listed`, computed from the design's five steps with nothing shared with `pre_run`."""
    rows = _rows(table)
    names = [name for name, _, _, _ in rows]
    is_checkpoint = {name: flag for name, _, _, flag in rows}
    owner = {output: name for name, _, outputs, _ in rows for output in outputs}
    producers = {name: {owner[read] for read in reads if read in owner} for name, reads, _, _ in rows}
    targeted = {target.split("/")[0] for target in targets} & set(names)

    descendants: dict[str, set[str]] = {}
    for name in names:
        seen: set[str] = set()
        frontier = {name}
        while frontier:
            frontier = {row for row in names if producers[row] & frontier and row not in seen and row != name}
            seen |= frontier
        descendants[name] = seen

    # step 1 and 2
    closure = set(listed)
    for name in listed:
        closure |= descendants[name]
    checkpoints = [name for name in names if is_checkpoint[name] and name in closure]

    # step 3
    attribution = ATTRIBUTION if ATTRIBUTION in names else None

    def below(name: str) -> frozenset[str]:
        if name == attribution:
            return frozenset(checkpoints)
        return frozenset(c for c in checkpoints if name in descendants[c])

    def parents(name: str) -> set[str]:
        if name == attribution:
            return targeted - {attribution}
        return producers[name]

    # step 4
    must = {name for name in names if name in closure and name in targeted}
    if attribution is not None and attribution in targeted and (targeted - {attribution}) & closure:
        must.add(attribution)

    # step 5
    def comparable(name: str) -> bool:
        if name == attribution:
            return True
        return all(name == c or name in descendants[c] or c in descendants[name] for c in checkpoints)

    def rebuilt(added: list[str]) -> set[str]:
        rebuilt_rows = set(listed) | set(added)
        while True:
            fresh = {
                name
                for name in names
                if name not in rebuilt_rows
                and comparable(name)
                and any(parent in rebuilt_rows and below(parent) == below(name) for parent in parents(name))
            }
            if not fresh:
                return rebuilt_rows
            rebuilt_rows |= fresh

    added: list[str] = []
    while True:
        missing = [name for name in names if name in must and name not in rebuilt(added)]
        if not missing:
            return tuple(added)
        added.append(missing[0])


HELD = compute_targets("complete", False)
KEPT = compute_targets("none", False)
GRAPH_NAMES = [rule.name for rule in GRAPH]


@pytest.mark.parametrize("held", [True, False], ids=["held", "kept-absent"])
@pytest.mark.parametrize("row", GRAPH_NAMES)
def test_every_cell_of_the_design_account_agrees_with_the_function_and_with_the_second_computation(
    row: str, held: bool
) -> None:
    """Property: for each of the 52 cells, the rows `_rerun_additions` returns, the rows the second computation returns and the design's account are the same tuple.

    Class: each row of the shipped table as a one-name list, under both target lists.
    Why it is required: the function is compared with a computation that shares none of its code, so a
    reading of a step that both the function and its own tests share would show here as a difference.
    What kills it: a different reading of step 3 (the attribution row's place), step 4 (the run's targets) or
    step 5 (which rows count as rebuilt through a listed row).
    """
    targets = HELD if held else KEPT
    expected = (HELD_REFUSED if held else KEPT_REFUSED).get(row, ())

    assert prototype((row,), targets, GRAPH) == expected
    assert pre_run._rerun_additions((row,), targets) == expected


def test_the_function_and_the_second_computation_agree_over_every_pair_and_a_fixed_sample_of_larger_lists() -> None:
    """Property: over the shipped table, `_rerun_additions` equals the second computation for every pair of rows and for 300 seeded lists of three to seven rows, under both target lists.

    Class: all 136 pairs of distinct rows plus the empty list and 300 larger lists drawn with a fixed seed.
    Why it is required: the design's table states only one-name lists, and the refusal applies to any list.
    What kills it: a step that is right for one listed row and wrong when two listed rows share a checkpoint.
    """
    generator = random.Random(20260801)
    lists: list[tuple[str, ...]] = [()]
    lists += list(itertools.combinations(GRAPH_NAMES, 2))
    for _ in range(300):
        size = generator.randint(3, 7)
        lists.append(tuple(sorted(generator.sample(GRAPH_NAMES, size), key=GRAPH_NAMES.index)))

    for targets in (HELD, KEPT):
        for listed in lists:
            assert pre_run._rerun_additions(listed, targets) == prototype(listed, targets, GRAPH), (
                listed,
                len(targets),
            )


def test_adding_the_returned_rows_to_the_list_admits_it_and_the_rows_are_in_table_order() -> None:
    """Property: for every pair and one-name list, the list extended by the returned rows returns nothing, and the returned rows are targeted, unlisted and in table order.

    Class: the whole shipped table under both lists, extended by the function's own answer.
    Why it is required: the refusal tells a user to ADD rows, so adding them must be accepted; and the rows
    must be ones the run builds, in an order a reader can copy.
    What kills it: advice that is itself refused, advice naming a row the run does not build, or advice that
    replaces a listed row instead of adding to the list.
    """
    lists = [(row,) for row in GRAPH_NAMES] + list(itertools.combinations(GRAPH_NAMES, 2))
    for targets in (HELD, KEPT):
        targeted = {target.split("/")[0] for target in targets}
        for listed in lists:
            added = pre_run._rerun_additions(listed, targets)
            assert set(added) <= targeted, (listed, added)
            assert not set(added) & set(listed), (listed, added)
            assert list(added) == sorted(added, key=GRAPH_NAMES.index), (listed, added)
            assert pre_run._rerun_additions((*listed, *added), targets) == (), (listed, added)


def test_a_kept_absent_run_is_never_told_to_add_a_row_it_does_not_build() -> None:
    """Property: under the kept-absent list, no returned row is a row the list does not target.

    Class: every one-name list over the shipped table, kept-absent.
    Why it is required: the boundary is the run's targets, and advice naming an unbuilt row cannot be followed.
    What kills it: computing over the whole table and naming the identification row to a run that has none.
    """
    for row in GRAPH_NAMES:
        assert IDENTIFICATION not in pre_run._rerun_additions((row,), KEPT)


def test_a_name_the_table_does_not_hold_is_refused_and_an_empty_list_is_admitted() -> None:
    """Property: `_rerun_additions` raises `GraphLookupError` for a name outside the table, and returns nothing for an empty list under both target lists.

    Class: one unknown name, one unknown name beside a real one, and the empty list.
    Why it is required: the function walks the table by name, and a silent empty answer for a misspelling
    would admit a list that forces nothing.
    What kills it: dropping a name the table lacks, or refusing the default configuration, which lists nothing.
    """
    for targets in (HELD, KEPT):
        assert pre_run._rerun_additions((), targets) == ()
        with pytest.raises(GraphLookupError):
            pre_run._rerun_additions(("no_such_row",), targets)
        with pytest.raises(GraphLookupError):
            pre_run._rerun_additions((MERGE, "no_such_row"), targets)


def _random_table(generator: random.Random) -> tuple[tuple[RuleSpec, ...], tuple[str, ...]]:
    """A random table of three to seven rows with random reads of earlier rows and random checkpoints, optionally ending in an attribution row, and a random non-empty target list."""
    size = generator.randint(3, 7)
    names = [f"r{index}" for index in range(size)]
    rows = []
    for index, name in enumerate(names):
        reads = tuple(f"{earlier}.json" for earlier in names[:index] if generator.random() < 0.45)
        reader = "module:function" if generator.random() < 0.35 else None
        rows.append(RuleSpec(name=name, system="s", reads=reads, outputs=(f"{name}.json",), checkpoint_reader=reader))
    if generator.random() < 0.6:
        rows.append(RuleSpec(name=ATTRIBUTION, system="s", reads=(), outputs=(f"{ATTRIBUTION}.json",)))
    table = tuple(rows)
    chosen = [rule.name for rule in table if generator.random() < 0.75] or [table[0].name]
    return table, tuple(f"{name}/{name}.json" for name in chosen)


def test_the_function_and_the_second_computation_agree_over_seeded_random_tables() -> None:
    """Property: over 1500 seeded random tables, target lists and rerun lists, `_rerun_additions` equals the second computation.

    Class: small tables with several checkpoints, rows beside checkpoints, and an attribution row or none.
    Why it is required: the shipped table has two checkpoints on one chain, so the clauses that matter for
    other shapes (comparability, a checkpoint nobody targets, a listed checkpoint) are exercised only here.
    What kills it: any clause of the five steps that the function reads differently from the design.
    """
    generator = random.Random(31)
    for case in range(1500):
        table, targets = _random_table(generator)
        names = [rule.name for rule in table]
        listed = tuple(name for name in names if generator.random() < 0.4) or (names[0],)
        assert pre_run._rerun_additions(listed, targets, table=table) == prototype(listed, targets, table), (
            case,
            listed,
            targets,
            [(rule.name, rule.reads, rule.checkpoint) for rule in table],
        )


def _refresh_list(estate, rules: tuple[str, ...], *, allow_mixed_versions: bool = False) -> None:
    """Replace the estate's `[version_stacking]` table with the given list."""
    text = estate.configuration.read_text(encoding="utf-8").split("\n[version_stacking]", 1)[0]
    estate.configuration.write_text(text, encoding="utf-8")
    _write_rerun_list(estate, rules, allow_mixed_versions=allow_mixed_versions)


def test_the_message_names_the_checkpoints_in_table_order_and_every_row_the_run_would_leave_stale(
    tmp_path: Path, toolkit_copy: ToolkitCopy, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Property: under a held selection a list naming only the first row is refused with a message that names the listed row, both checkpoints with the licence before the fit, the later rows left stale, and the rows to add.

    Class: a held selection and a one-row list above both checkpoints.
    Why it is required: the message is the one place a user learns which rows would keep the previous run's
    outputs; naming only the first row after the checkpoint would hide the rest.
    What kills it: a message naming one checkpoint, naming them out of table order, or omitting the rows left stale.
    """
    estate = _estate(tmp_path, toolkit_copy)
    estate.selection.write_text(VALID_SELECTION, encoding="utf-8")
    _write_rerun_list(estate, ("observed_record_pre_selection",))

    with pytest.raises(PreRunError) as caught:
        _prepare(monkeypatch, toolkit_copy, estate)

    message = str(caught.value)
    assert "version_stacking.rerun_rules" in message
    assert message.index("observed_record_licence") < message.index("event_frequency_fit")
    for stale in ("generator_validation", "marginal_distribution_fitting", ATTRIBUTION):
        assert stale in message, stale
    for added in HELD_REFUSED["observed_record_pre_selection"]:
        assert added in message, added
    assert not (estate.run_output / RUN_START_FILE).exists()


@pytest.mark.parametrize("allow_mixed_versions", [False, True], ids=["default", "override"])
def test_a_kept_absent_refusal_names_only_rows_the_run_builds_and_the_override_does_not_lift_it(
    tmp_path: Path, toolkit_copy: ToolkitCopy, monkeypatch: pytest.MonkeyPatch, allow_mixed_versions: bool
) -> None:
    """Property: with no selection, a list naming only the merge row is refused whether or not mixed versions are allowed, naming the attribution row and none of the rows the shortened run does not build.

    Class: a kept-absent run, the override off and on.
    Why it is required: the refusal reads no identity, so the override cannot lift it, and the shortened
    run's advice must stay inside the rows it builds.
    What kills it: an override that lifts the refusal, or a stale-row list computed over the whole table.
    """
    estate = _estate(tmp_path, toolkit_copy)
    _write_rerun_list(estate, (MERGE,), allow_mixed_versions=allow_mixed_versions)

    with pytest.raises(PreRunError) as caught:
        _prepare(monkeypatch, toolkit_copy, estate)

    message = str(caught.value)
    assert ATTRIBUTION in message
    for unbuilt in (IDENTIFICATION, "marginal_distribution_fitting", "generator_validation", "dependence_modelling"):
        assert unbuilt not in message, unbuilt
    assert not (estate.run_output / RUN_START_FILE).exists()


def test_a_refusal_leaves_the_record_an_earlier_run_wrote_unchanged(
    tmp_path: Path, toolkit_copy: ToolkitCopy, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Property: when an admitted list wrote a record and a later refused list is prepared on the same output, the earlier record's bytes are unchanged.

    Class: one output, an admitted list, then the one-row list the refusal turns away.
    Why it is required: the absence of a record after a first refusal does not show that the refusal writes
    nothing; a record already there must survive it.
    What kills it: a refusal raised after the record is written, or one that truncates it first.
    """
    estate = _estate(tmp_path, toolkit_copy)
    estate.selection.write_text(VALID_SELECTION, encoding="utf-8")
    _write_rerun_list(estate, (MERGE, IDENTIFICATION, "ids_frequency"))
    _prepare(monkeypatch, toolkit_copy, estate)
    record = estate.run_output / RUN_START_FILE
    before = record.read_bytes()

    _refresh_list(estate, (MERGE,), allow_mixed_versions=True)
    with pytest.raises(PreRunError):
        _prepare(monkeypatch, toolkit_copy, estate)

    assert record.read_bytes() == before


def test_an_unknown_name_beside_a_refused_row_is_refused_by_the_name_check_first(
    tmp_path: Path, toolkit_copy: ToolkitCopy, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Property: a list holding a name the table lacks and the merge row is refused naming the unknown name, and writes no record.

    Class: a held selection and a list of the unknown name and the merge row.
    Why it is required: `downstream_of` refuses an unknown name, so the name check has to come before the
    reach check; the user must be told the misspelling, not a reach question about a list that has no meaning.
    What kills it: the reach check running first and raising the table's lookup error unwrapped.
    """
    estate = _estate(tmp_path, toolkit_copy)
    estate.selection.write_text(VALID_SELECTION, encoding="utf-8")
    _write_rerun_list(estate, ("no_such_row", MERGE))

    with pytest.raises(PreRunError) as caught:
        _prepare(monkeypatch, toolkit_copy, estate)

    assert "no_such_row" in str(caught.value)
    assert not (estate.run_output / RUN_START_FILE).exists()
