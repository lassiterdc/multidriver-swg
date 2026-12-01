"""Tests of the resolution: the producers a run's inputs name, the union of their entry files, and the dispositions.

Every arm builds its inputs under `tmp_path` — one directory per producing rule, holding the entry file its
job would have written — so the paths the resolution reads are the test's own and the producer names are
visible in the fixtures. The register and the status table are constructed directly: both are records another
component produces, and each arm states the one fact it is about.
"""

from __future__ import annotations

from pathlib import Path

import pytest

from multidriver_swg.conformance.status import Status
from multidriver_swg.conformance.taxonomy import Binding, DivergenceClass, Verdict
from multidriver_swg.method_attribution import (
    AttributionError,
    Author,
    Disposition,
    Entry,
    Register,
    dispositions,
    exercised_entries,
    named_entries,
    producers_of,
    read_entries,
    tally,
    validated_register,
    write_entries,
)
from multidriver_swg.method_attribution import resolution as resolution_module

ENTRY_FILE = "method_entries.json"


def _entry(identifier: str, *, policy: str = "unconditional", equations: tuple[str, ...] = ()) -> Entry:
    """One register entry with the fields a disposition reads, and a well-formed entry's other fields."""
    return Entry(
        id=identifier,
        type="book",
        title="A work",
        author=(Author("Gumbel"),),
        issued=(1958,),
        policy=policy,
        equations=equations,
        DOI="10.1214/aoms/1177705677",
    )


def _register(*entries: Entry) -> Register:
    """A register holding `entries` in the order given, its header well-formed."""
    return Register(rule="method-register", schema="1.0", content_revision=1, entries=tuple(entries))


def _producer(tmp_path: Path, producer: str, identifiers: tuple[str, ...]) -> tuple[str, ...]:
    """Write `producer`'s entry file under `tmp_path` and return the paths a run would read as its inputs."""
    directory = tmp_path / producer
    directory.mkdir(parents=True, exist_ok=True)
    write_entries(directory / ENTRY_FILE, identifiers)
    return (f"{producer}/artifact.txt",)


def test_producers_are_the_distinct_first_path_components_sorted(tmp_path: Path):
    """Property: the producers of a run's inputs are each input's first component, once, in order.

    Class: several inputs from two rules, one rule named twice. Why: the rule directory is what identifies the
    job that wrote the entry file, so a second list of producers would have to be kept in step with the target
    list. Killed by: reading the whole path, or the file's stem, as the producer.
    """
    assert producers_of(["b_rule/x.json", "a_rule/y.json", "b_rule/z.json"]) == ("a_rule", "b_rule")


def test_an_exercised_entry_names_the_producers_that_recorded_it(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    """Property: two producers' files union into one mapping whose identifiers are sorted and whose producers are sorted tuples.

    Class: a run in which one method was used by two rules and another by one. Why: the section names a method
    once with every producer that used it, so the union has to be per identifier rather than per file. Killed
    by: the last file's mapping winning, or producers left in the order the files were read.
    """
    monkeypatch.chdir(tmp_path)
    inputs = [
        *_producer(tmp_path, "z_rule", ("shared-work", "z-only")),
        *_producer(tmp_path, "a_rule", ("shared-work",)),
    ]

    exercised = exercised_entries(inputs, ENTRY_FILE, _register(_entry("shared-work"), _entry("z-only")))

    assert exercised == {"shared-work": ("a_rule", "z_rule"), "z-only": ("z_rule",)}


def test_a_producer_with_no_entry_file_is_refused_naming_the_producer(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    """Property: an input naming a rule whose entry file is absent raises `AttributionError` naming that rule.

    Class: a run whose target list names a rule whose job wrote no record. Why: a run that cannot say which
    methods one of its rules used cannot publish a section claiming to name them all, and the message has to
    name the rule because the file's path alone does not say which job failed. Killed by: treating an absent
    file as an empty record.
    """
    monkeypatch.chdir(tmp_path)
    (tmp_path / "silent_rule").mkdir()
    (tmp_path / "quiet_rule").mkdir()
    _producer(tmp_path, "quiet_rule", ("a-work",))

    with pytest.raises(AttributionError) as raised:
        exercised_entries(["silent_rule/x.json", "quiet_rule/y.json"], ENTRY_FILE)

    assert "silent_rule" in str(raised.value)


def test_an_identifier_the_register_lacks_is_refused_naming_it_and_its_producers(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    """Property: with a register, an identifier it does not hold raises naming the identifier and every producer that recorded it.

    Class: a tag whose identifier the register never gained. Why: no entry states what that method is, so the
    section could only render a row that cites nothing; naming the producers says which rule's body carries the
    tag. Killed by: returning the mapping and leaving the lookup to the renderer.
    """
    monkeypatch.chdir(tmp_path)
    inputs = [
        *_producer(tmp_path, "a_rule", ("known-work", "unknown-work")),
        *_producer(tmp_path, "b_rule", ("unknown-work",)),
    ]
    register = _register(_entry("known-work"))

    with pytest.raises(AttributionError) as raised:
        exercised_entries(inputs, ENTRY_FILE, register)

    message = str(raised.value)
    assert "unknown-work" in message
    assert "a_rule" in message and "b_rule" in message
    assert "'known-work'" not in message


def test_a_register_with_one_finding_is_refused_carrying_the_finding(tmp_path: Path):
    """Property: a register whose entries are out of identifier order refuses the run with the finding's own words.

    Class: a hand edit that leaves the register's form broken. Why: the revision gate admits only a clean
    checkout, so a finding at run time means the suite was not green at that commit, and the message has to
    carry the finding for the repair to be one edit. Killed by: returning the register and letting the renderer
    meet the defect as a row it cannot explain.
    """
    register = _register(_entry("b-work"), _entry("a-work"))

    with pytest.raises(AttributionError) as raised:
        validated_register(register)

    assert "sorted" in str(raised.value)


def test_a_well_formed_register_is_returned_unchanged():
    """Property: `validated_register` returns the very register it was given when it has no finding."""
    register = _register(_entry("a-work"))

    assert validated_register(register) is register


def test_with_no_table_every_bound_equation_is_not_readable_and_an_unbound_entry_is_cited():
    """Property: with no table a bound entry is EXERCISED-BUT-BLOCKED with one `status not readable` ground per equation, and an entry with no equation is CITED with 0 bound.

    Class: a checkout where the conformance check has not run. Why: an unreadable status cannot conform, and an
    entry that declares no equation has nothing that could fail, so the two must not receive the same
    disposition. Killed by: treating a missing table as an empty one, which would make every entry CITED.
    """
    register = _register(_entry("a-work", equations=("E-01", "E-02")), _entry("b-work"))

    resolved = dispositions(register, {}, None)

    assert [item.disposition for item in resolved] == ["EXERCISED-BUT-BLOCKED", "CITED"]
    assert resolved[0].grounds == ("status not readable", "status not readable")
    assert (resolved[0].bound, resolved[0].conforming) == (2, 0)
    assert (resolved[1].bound, resolved[1].conforming) == (0, 0)


def test_an_equation_absent_from_a_present_table_is_not_readable():
    """Property: a table that does not hold a bound equation grounds it `status not readable`, and the entry stays bound.

    Class: a table produced before the equation was added. Why: the equation is still bound, and a reader that
    dropped it would report a count lower than the entry's own equation list. Killed by: skipping an absent
    equation instead of grounding it.
    """
    register = _register(_entry("a-work", equations=("E-01", "E-09")))

    (resolved,) = dispositions(register, {}, {"E-01": Status("E-01", Verdict.CONFORMING, Binding.BOUND)})

    assert resolved.grounds == ("status not readable",)
    assert (resolved.bound, resolved.conforming) == (2, 1)


def test_a_conforming_cross_repo_equation_is_bound_and_not_conforming():
    """Property: a CONFORMING CROSS-REPO status grounds its equation, so the entry is EXERCISED-BUT-BLOCKED.

    Class: the one verdict whose blocking comes from its binding. Why: a cross-repository equation cannot be
    checked here, so a conforming verdict about one is not a conformance this run can claim. Killed by: a
    decision made from the verdict alone.
    """
    register = _register(_entry("a-work", equations=("E-01",)))

    (resolved,) = dispositions(register, {}, {"E-01": Status("E-01", Verdict.CONFORMING, Binding.CROSS_REPO)})

    assert resolved.disposition == "EXERCISED-BUT-BLOCKED"
    assert resolved.grounds == ("blocking set: E-01 CONFORMING CROSS-REPO",)
    assert (resolved.bound, resolved.conforming) == (1, 0)


def test_a_conforming_bound_equation_is_admitted_and_the_entry_is_cited():
    """Property: a CONFORMING BOUND status conforms, so an entry whose equations all conform is CITED with equal counts.

    Class: the row that must answer not-blocking, which an always-blocking decision would flatter. Why: the
    section's positive claim is that a run's methods conform, and that claim has to be reachable. Killed by:
    grounding every equation.
    """
    register = _register(_entry("a-work", equations=("E-01", "E-02")))
    table = {
        "E-01": Status("E-01", Verdict.CONFORMING, Binding.BOUND),
        "E-02": Status("E-02", Verdict.UNREACHABLE, Binding.BOUND),
    }

    (resolved,) = dispositions(register, {}, table)

    assert resolved.disposition == "EXERCISED-BUT-BLOCKED"
    assert resolved.grounds == ("blocking set: E-02 UNREACHABLE BOUND",)
    assert (resolved.bound, resolved.conforming) == (2, 1)

    (only_conforming,) = dispositions(
        register,
        {},
        {
            "E-01": Status("E-01", Verdict.CONFORMING, Binding.BOUND),
            "E-02": Status("E-02", Verdict.CONFORMING, Binding.BOUND),
        },
    )
    assert only_conforming.disposition == "CITED"
    assert (only_conforming.bound, only_conforming.conforming) == (2, 2)


def test_a_divergent_equation_grounds_its_defect_beside_the_equation():
    """Property: a DIVERGENT status grounds its equation as `blocking set: {equation} DIVERGENT BOUND`.

    Class: the verdict the blocking set exists for. Why: the ground names the equation and both vocabulary
    values, so a reader can find the conformance test behind it without a second lookup. Killed by: a ground
    that names only the verdict.
    """
    register = _register(_entry("a-work", equations=("E-04",)))
    table = {"E-04": Status("E-04", Verdict.DIVERGENT, Binding.BOUND, (DivergenceClass.D3,))}

    (resolved,) = dispositions(register, {}, table)

    assert resolved.grounds == ("blocking set: E-04 DIVERGENT BOUND",)


def test_an_on_exercise_entry_is_named_only_when_the_run_exercised_it_and_an_unconditional_one_always():
    """Property: `named_entries` holds an exercised `on-exercise` entry, an unexercised `unconditional` entry, and not an unexercised `on-exercise` one.

    Class: the three combinations of policy and exercise. Why: the policy is the register's statement about when
    a work is cited, so the run must not cite an `on-exercise` work it did not use, while an `unconditional`
    work is cited by every run that implements its method. Killed by: naming every exercised entry, or every
    register entry.
    """
    register = _register(
        _entry("exercised-on-exercise", policy="on-exercise"),
        _entry("idle-on-exercise", policy="on-exercise"),
        _entry("idle-unconditional", policy="unconditional"),
    )
    exercised = {"exercised-on-exercise": ("a_rule",)}

    named = named_entries(register, exercised)

    assert [entry.id for entry, _ in named] == ["exercised-on-exercise", "idle-unconditional"]
    assert [producers for _, producers in named] == [("a_rule",), ()]


def test_grounds_follow_the_entrys_own_equation_order():
    """Property: an entry's grounds are one per blocking equation, in the order the entry declares its equations.

    Class: an entry whose equations are declared out of the table's key order. Why: a reader lines a ground up
    with the equation it names, and an order taken from the table's keys would put them in another sequence
    from the entry's own. Killed by: iterating the table rather than the entry.
    """
    register = _register(_entry("a-work", equations=("E-09", "E-02")))
    table = {
        "E-02": Status("E-02", Verdict.CONFORMING, Binding.CROSS_REPO),
        "E-09": Status("E-09", Verdict.DIVERGENT, Binding.BOUND, (DivergenceClass.D5,)),
    }

    (resolved,) = dispositions(register, {}, table)

    assert resolved.grounds == (
        "blocking set: E-09 DIVERGENT BOUND",
        "blocking set: E-02 CONFORMING CROSS-REPO",
    )


def test_the_dispositions_are_ordered_by_identifier():
    """Property: `dispositions` returns the named entries in identifier order whatever order the register stores them in.

    Class: a register whose entries are ordered differently from their identifiers. Why the register's own form
    requires identifier order, so this arm's value is what a caller sees if a later reader builds a table from
    another source; the section's rows are read in one order on every run. Killed by: returning the register's
    order.
    """
    register = _register(_entry("m-work"), _entry("a-work"), _entry("z-work"))

    assert [item.entry.id for item in dispositions(register, {}, None)] == ["a-work", "m-work", "z-work"]


def test_the_tally_counts_entries_and_their_bound_equations():
    """Property: the tally counts named, cited, blocked and the entries' bound and conforming equations.

    Class: two entries, one cited with two conforming equations and one blocked with one. Why: the section's
    counts are read from one figure, and a figure derived twice could disagree with the rows beside it.
    Killed by: counting distinct equations rather than per-entry counts.
    """
    register = _register(_entry("a-work", equations=("E-01", "E-02")), _entry("b-work", equations=("E-03",)))
    table = {
        "E-01": Status("E-01", Verdict.CONFORMING, Binding.BOUND),
        "E-02": Status("E-02", Verdict.CONFORMING, Binding.BOUND),
        "E-03": Status("E-03", Verdict.DIVERGENT, Binding.BOUND, (DivergenceClass.D4,)),
    }

    counted = tally(dispositions(register, {}, table))

    assert counted == resolution_module.Tally(named=2, cited=1, blocked=1, bound=3, conforming=2)


def test_the_conforming_count_equals_the_bound_count_exactly_when_the_entry_is_cited():
    """Property: over a mixed set, `conforming == bound` holds for CITED entries and fails for every blocked one.

    Class: entries with no equation, one blocking equation, one unreadable equation and all-conforming
    equations, over both a present and an absent table. Why: the counts and the disposition are two statements
    of one fact, and this is the relation that keeps them from drifting. Killed by: a disposition derived from
    a second pass over the table rather than from the grounds.
    """
    register = _register(
        _entry("empty-work"),
        _entry("blocked-work", equations=("E-01",)),
        _entry("unreadable-work", equations=("E-08",)),
        _entry("clean-work", equations=("E-02",)),
    )
    table = {
        "E-01": Status("E-01", Verdict.UNREACHABLE, Binding.BOUND),
        "E-02": Status("E-02", Verdict.CONFORMING, Binding.BOUND),
    }

    for candidate in (None, table):
        for resolved in dispositions(register, {}, candidate):
            cited = resolved.disposition == resolution_module.CITED
            assert (resolved.conforming == resolved.bound) is cited, (resolved.entry.id, candidate is None)
            if cited:
                assert not resolved.grounds


def test_the_refusal_is_one_class_the_package_exports():
    """Property: `AttributionError` is the package's own name for the class both modules raise.

    Class: the two modules that refuse during this step. Why: a caller catches the run's refusal once; two
    classes would let one caller catch the producer refusal and miss the status refusal. Killed by: a second
    class declared in either module.
    """
    import multidriver_swg.method_attribution as package
    from multidriver_swg.method_attribution import entries
    from multidriver_swg.method_attribution import register as register_module

    assert package.AttributionError is resolution_module.AttributionError
    assert not hasattr(entries, "AttributionError")
    assert not hasattr(register_module, "AttributionError")
    assert isinstance(package.AttributionError("x"), Exception)


def test_a_disposition_states_its_own_name_from_its_grounds():
    """Property: `Disposition.disposition` is derived from the grounds, so no caller can set one against the other."""
    blocked = Disposition(entry=_entry("a-work"), producers=(), grounds=("status not readable",), bound=1, conforming=0)
    cited = Disposition(entry=_entry("b-work"), producers=("a_rule",), grounds=(), bound=0, conforming=0)

    assert (blocked.disposition, cited.disposition) == ("EXERCISED-BUT-BLOCKED", "CITED")


def test_the_entry_file_constant_is_the_one_the_runner_writes(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    """Property: the file name this module is asked for is the name the entry writer produces.

    Class: the constant the workflow package passes in. Why: the resolution reads `{producer}/{entry_file}`, and
    a name that disagreed with the runner's would make every producer look silent. Killed by: hard-coding
    another name here.
    """
    monkeypatch.chdir(tmp_path)
    inputs = _producer(tmp_path, "a_rule", ("a-work",))

    assert exercised_entries(inputs, ENTRY_FILE, _register(_entry("a-work"))) == {"a-work": ("a_rule",)}
    assert read_entries(tmp_path / "a_rule" / ENTRY_FILE) == ("a-work",)
