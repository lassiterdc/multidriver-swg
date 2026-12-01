"""Resolve which published methods a run exercised, and what the conformance table says about each of them.

The citation section names the methods a run USED, so three questions have to be answered from records rather
than from the code's own claims: which producers took part in the run, which register identifiers their jobs
recorded, and whether the equations each named entry concerns are in the BLOCKING SET. This module answers all
three over the files those records leave behind, and states each answer as one value a later renderer reads
without re-deciding anything.

PRODUCERS come from the paths: an input's first component is the rule directory its producing job wrote, so a
run's inputs name its producers without a second list. Each producer's entry file is read through
`entries.read_entries`, and the identifiers are unioned with the sorted producers that recorded each one: a
method two producers used is one row naming both.

NAMED ENTRIES are the entries the section is about, and the rule is the register's policy rather than the
run's: an `on-exercise` entry is named when the run exercised it, and an `unconditional` entry is named
whether the run exercised it or not, because its method is cited by every run that implements it. An entry
the run did not exercise and whose policy is `on-exercise` is not named at all.

DISPOSITIONS follow from the bound equations alone. Every equation a named entry declares is a bound
equation; with no table, or with an equation the table does not hold, the equation is bound and not
conforming with the ground `status not readable`; a bound equation whose status is in the BLOCKING SET is
bound and not conforming with the ground naming the equation, its verdict and its binding; every other
bound equation conforms. An entry with any ground is EXERCISED-BUT-BLOCKED and lists its grounds in the
entry's own equation order; an entry with none is CITED, including one bound to no equation at all. The
counts are per entry: conforming equals bound exactly when the entry is CITED.

This module imports the conformance vocabulary and the subpackage's own readers, and nothing from
`multidriver_swg.workflow`: the workflow package passes paths in, and the dependency runs from it to here.

Not established: that an identifier a producer recorded names a method that producer's code implements (the
source scan's work), that a bound equation is the whole of what an entry concerns, or that an entry's
`on-exercise` policy is right for the run that did not use it.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Protocol

from multidriver_swg.conformance.status import Status, is_blocking
from multidriver_swg.method_attribution.citation_record import (
    STATUS_ABSENT,
    STATUS_READ,
    build_record,
    write_record,
)
from multidriver_swg.method_attribution.citation_section import render
from multidriver_swg.method_attribution.entries import EntryFileError, read_entries
from multidriver_swg.method_attribution.register import Author, Entry, Register, entry_named, load, validate
from multidriver_swg.method_attribution.scanner import scan
from multidriver_swg.method_attribution.status_table import AttributionError, read_status_table

CITED = "CITED"
EXERCISED_BUT_BLOCKED = "EXERCISED-BUT-BLOCKED"
ON_EXERCISE = "on-exercise"
UNCONDITIONAL = "unconditional"
NOT_READABLE = "status not readable"
BLOCKING_SET = "blocking set"


@dataclass(frozen=True)
class Disposition:
    """What the run says about one named entry: its producers, its grounds, and the two counts.

    `grounds` holds one entry per bound equation that did not conform, in the entry's own equation order, so
    a reader can line a ground up with the equation it names. `bound` is the number of equations the entry
    declares — an equation the table refuses is still bound — and `conforming` is the number of those that
    conform, which equals `bound` exactly when `grounds` is empty.
    """

    entry: Entry
    producers: tuple[str, ...]
    grounds: tuple[str, ...]
    bound: int
    conforming: int

    @property
    def disposition(self) -> str:
        """`EXERCISED-BUT-BLOCKED` when any equation did not conform, `CITED` when every one did."""
        return EXERCISED_BUT_BLOCKED if self.grounds else CITED


@dataclass(frozen=True)
class Tally:
    """How many named entries the run has, and how they and their equations came out.

    Counted over entries, never over distinct equations: one equation bound to two named entries is bound
    twice here, because each of the two rows reports its own count and a reader adding the rows must get this
    figure.
    """

    named: int
    cited: int
    blocked: int
    bound: int
    conforming: int


def producers_of(inputs: Iterable[str | Path]) -> tuple[str, ...]:
    """The distinct rule directories `inputs` name, sorted: an input's first path component is its producer."""
    producers = set()
    for item in inputs:
        parts = Path(item).parts
        if not parts:
            raise AttributionError("an input path is empty, so the run cannot name the rule that produced it")
        producers.add(parts[0])
    return tuple(sorted(producers))


def exercised_entries(
    inputs: Iterable[str | Path],
    entry_file: str,
    register: Register | None = None,
) -> dict[str, tuple[str, ...]]:
    """The identifiers the run's producers recorded, each with the sorted producers that recorded it.

    A producer whose entry file cannot be read refuses the run naming that producer: a run that cannot say
    which methods one of its rules used cannot publish a section that claims to name them all. An identifier
    the register does not hold is refused too, naming the identifier and every producer that recorded it —
    the one lookup whose absence a reader would otherwise meet as a row that cites nothing. `register` is the
    SHIPPED register unless a caller passes its own, so the two-argument form performs the lookup rather than
    skipping it, and a caller holding a register it built performs it against that one.
    """
    recorded: dict[str, set[str]] = {}
    for producer in producers_of(inputs):
        path = Path(producer) / entry_file
        try:
            identifiers = read_entries(path)
        except EntryFileError as error:
            raise AttributionError(f"{producer}: the entry file cannot be read ({error})") from None
        for identifier in identifiers:
            recorded.setdefault(identifier, set()).add(producer)
    exercised = {identifier: tuple(sorted(producers)) for identifier, producers in sorted(recorded.items())}
    held = load() if register is None else register
    unknown = [
        f"{identifier!r} (recorded by {', '.join(producers)})"
        for identifier, producers in exercised.items()
        if entry_named(held, identifier) is None
    ]
    if unknown:
        raise AttributionError(
            "the run recorded identifiers the register does not hold: "
            + "; ".join(unknown)
            + ", so no entry states the method they name"
        )
    return exercised


def validated_register(register: Register) -> Register:
    """Return `register` unchanged, refusing the run with every finding when it does not have the form.

    The revision gate admits only a clean checkout of the declared commit, so a finding here means the suite
    was not green at that commit; the whole finding list travels in one message so the repair is one edit.
    """
    findings = validate(register)
    if findings:
        raise AttributionError(
            f"the method register has {len(findings)} finding(s), and a run cannot cite from a register that "
            "does not have the form: " + "; ".join(findings)
        )
    return register


def named_entries(
    register: Register, exercised: Mapping[str, tuple[str, ...]]
) -> tuple[tuple[Entry, tuple[str, ...]], ...]:
    """The entries the section is about, ordered by identifier, each with the producers that exercised it.

    An `on-exercise` entry is named when the run exercised it; an `unconditional` entry is named always. The
    producers of an unconditional entry the run did not exercise are empty, which is a fact the row states
    rather than one it hides.
    """
    named: list[tuple[Entry, tuple[str, ...]]] = []
    for entry in register.entries:
        producers = exercised.get(entry.id, ())
        if entry.policy == UNCONDITIONAL or (entry.policy == ON_EXERCISE and producers):
            named.append((entry, producers))
    return tuple(sorted(named, key=lambda pair: pair[0].id))


def dispositions(
    register: Register,
    exercised: Mapping[str, tuple[str, ...]],
    table: Mapping[str, Status] | None,
) -> tuple[Disposition, ...]:
    """Every named entry's disposition, ordered by identifier, from its bound equations and the table.

    A named entry's equations are its bound equations. With no table, every one of them is bound and not
    conforming with the ground `status not readable`; with a table, an equation it does not hold takes that
    same ground, one whose status is in the BLOCKING SET takes the ground naming the equation and its values,
    and one that is not in the blocking set conforms.
    """
    return tuple(_disposition(entry, producers, table) for entry, producers in named_entries(register, exercised))


def tally(dispositions: Iterable[Disposition]) -> Tally:
    """Count the dispositions: named, cited, blocked, and the entries' bound and conforming equations."""
    counted = list(dispositions)
    return Tally(
        named=len(counted),
        cited=sum(1 for item in counted if item.disposition == CITED),
        blocked=sum(1 for item in counted if item.disposition == EXERCISED_BUT_BLOCKED),
        bound=sum(item.bound for item in counted),
        conforming=sum(item.conforming for item in counted),
    )


def _disposition(entry: Entry, producers: tuple[str, ...], table: Mapping[str, Status] | None) -> Disposition:
    """One entry's disposition: its grounds in equation order, and the counts its grounds determine."""
    grounds: list[str] = []
    conforming = 0
    for equation in entry.equations:
        status = None if table is None else table.get(equation)
        if status is None:
            grounds.append(NOT_READABLE)
            continue
        if is_blocking(status):
            grounds.append(f"{BLOCKING_SET}: {equation} {status.verdict.value} {status.binding.value}")
            continue
        conforming += 1
    return Disposition(
        entry=entry,
        producers=producers,
        grounds=tuple(grounds),
        bound=len(entry.equations),
        conforming=conforming,
    )


class _Identity(Protocol):
    """The identity a rule's job carries, as this module reads it: the commit of the code that ran."""

    code_version: str


class _RunContext(Protocol):
    """The context a rule's body is given, as this module reads it: its input paths, its outputs, its identity.

    A protocol rather than the workflow package's `RuleContext`, because a module of this subpackage may not
    import the workflow package: the dependency runs the other way, and the fields read here are the whole of
    what a body is given that this body uses.
    """

    inputs: tuple[Path, ...]
    outputs: tuple[Path, ...]
    identity: _Identity


def bibliographic(entry: Entry) -> dict[str, object]:
    """One register entry's bibliographic fields as the record carries them, absent fields omitted.

    The keys are the register's own, so a reader comparing the record with the register reads one vocabulary;
    `issued` keeps the CSL `{ date-parts = [[year, ...]] }` shape for the same reason.
    """
    fields: dict[str, object] = {
        "type": entry.type,
        "title": entry.title,
        "author": [
            {"family": name.family, "given": name.given}
            for name in entry.author
            if isinstance(name, Author) and isinstance(name.family, str)
        ],
        "issued": {"date-parts": [list(entry.issued)]} if entry.issued else {},
        "DOI": entry.DOI,
        "URL": entry.URL,
        "container-title": entry.container_title,
        "volume": entry.volume,
        "issue": entry.issue,
        "page": entry.page,
        "publisher": entry.publisher,
        "edition": entry.edition,
    }
    return {key: value for key, value in fields.items() if value not in (None, [], {})}


def attribute_run(context: _RunContext, *, entry_file: str, toolkit_version: str) -> None:
    """The attribution body: resolve the run's named entries, then write its record and its section.

    In this order: load and validate the register, resolve the exercised identifiers from the run's input paths
    and `entry_file`, read the status table, dispose of every named entry, scan the package directory for its
    counts, and write the record to the first output and the section to the second. `toolkit_version` is passed
    in because a module of this subpackage may not import the package root; the workflow package, which
    registers this body, reads it.

    Nothing written carries a time, a host or a job name: every value is a fact of the register, the records the
    run's rules wrote, or the identity the runner built, which is what makes two runs of one copy write the same
    bytes.
    """
    register = validated_register(load())
    exercised = exercised_entries(context.inputs, entry_file, register)
    table = read_status_table()
    resolved = dispositions(register, exercised, table)
    scanned = scan(Path(__file__).resolve().parent.parent)
    record = build_record(
        register_schema=register.schema,
        register_content_revision=register.content_revision,
        toolkit_version=toolkit_version,
        code_version=context.identity.code_version,
        tag_count=len(scanned.tags),
        modules_scanned=scanned.modules_parsed,
        status_table=STATUS_READ if table is not None else STATUS_ABSENT,
        dispositions=resolved,
        bibliographic={entry.id: bibliographic(entry) for entry, _ in named_entries(register, exercised)},
    )
    write_record(context.outputs[0], record)
    Path(context.outputs[1]).write_text(render(record), encoding="utf-8")
