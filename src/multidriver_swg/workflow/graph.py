"""The run's rule table: the run's stub rules, each naming its owning system and the artifacts it reads and writes.

A workflow's step order and its data dependencies are one fact stated twice whenever the order lives in
the file and the edges live in each rule's body. This module states both once: `GRAPH` is a tuple of
frozen records in the order the run executes them, and every dependency is a declared output named in
another row's `reads`. A rule rendered from the table therefore cannot disagree with the table, and a
compute system's own plan replaces a stub by editing its row and its body rather than by editing the
loop that renders it.

The three commitments this module implements, in its own words, so a later reader can check the code
against them rather than against a paraphrase:

    The table is the single statement of step order and of data dependency: a rule's position is its order, and a name in its `reads` is an output another row declares.

    The rule-to-system mapping is a FIELD of the row, never a naming convention, so a row renamed for clarity keeps its owner.

    A rule that needs part of the run's selection artifact says how much with its own field, `selection_stage`, so the set of such rules is computed from the table and never listed anywhere.

The functions over the table are `rule_named`, which answers by the row's name; `downstream_of`, which
answers a row's transitive consumers; `judgement_rules`, which answers which rows need a selection
stage above `none`; and `output_classes`, which lists every artifact with the register's class. A system's rules
are read by filtering `GRAPH` on the `system` field: a system may own several rows, so no lookup by
system exists.

A row is the run's CHECKPOINT exactly when it names a reader: `RuleSpec.checkpoint_reader` is the import
path of the function its owning system publishes, and the read-only `checkpoint` property says whether the
row names one. The table MAY hold several checkpoints, and every row that reads the selection is downstream
of the first, so the stop always precedes a stage that needs an entry. Both facts are properties of the
constant table, checked by tests rather than by code that re-checks a constant at every import.

What the run's report shows is a field of the row too: `RuleSpec.report_items` names the declared outputs
the report presents and the heading each appears under, so the workflow file flags an artifact by reading
the row and no second list of what a run publishes exists. The conventions an item must satisfy — a
non-empty heading and a page-native file — live in `report_items`, which this module imports and which
imports nothing back, so the row carries its items and the conventions stay one statement.

The table holds the run's fixed graph, and it deliberately does NOT hold the workflow
file's target rule: `all` is the file's first rule and its input is the run's own target list, so its
dependencies are the run's rather than the table's. Nor does the table hold the run-start record, the
engine options or any body: those are the workflow file's and the command's, and a body that reads this
table is what makes the split safe.

`GRAPH` is `build_graph(None)`: the fixed rows, then the three-row design branch (`monte_carlo_design_storms`, `timeseries_synthesis_design`, `boundary_condition_output_design`) built for a run that configures no design-storm target. `build_graph(sampling)` takes a `SamplingConfig` and computes the sampler's and publisher's edges from `resolve_target_reads`: each target's reads map to the artifacts that hold them, and a copula identifier adds one `{identifier}.json` output to `dependence_modelling`. The workflow file renders `GRAPH`; no run-level configuration table carries a sampling design yet, so a run's graph is the design-less one.

`method_attribution` is the row whose `reads` is EMPTY because its inputs are computed, and that emptiness
is a statement rather than an omission: DR-2 gives it every declared output of every rule in the run's
target list, so its inputs are computed from the run-start record at render time and a shortened run still
attributes exactly what ran. The first row, `observed_record_pre_selection`, also has no reads, because
precedes it. Every other row's reads are fixed and precede it in the tuple, which is why a target list
computed from this table is buildable in order.

Artifact classes belong to the outputs, and `output_classes` states them from the two literals below
rather than from any row, because the class is a property of the artifact's KIND: a declared output is
"Run reports, figures and outputs small enough to track", and each rule's `implementation_identity.json` and
`method_entries.json` are "Run provenance records". Those two strings are copied verbatim from the estate
register's own names, so the register's owner matches what a run publishes; no row identifier of the
register is written here, because such an identifier belongs to the planning record and not to this
repository.

Not established: that a rule's body does what the row's name says, that an artifact's content matches its
declared class, or that a compute system's own plan will keep the row's reads and outputs when it replaces
the stub. The table states the graph's shape and nothing about what runs behind it.
"""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass, replace
from typing import Any

from multidriver_swg.workflow.report_items import CITATION, DECISION_VIEWS, OCCURRENCE, SELECTIONS, ReportItem

# The two artifact classes, copied verbatim from the estate register's `Name` column. A declared output
# and an identity file are different KINDS of artifact, so the class is a property of the kind and is
# stated once here rather than per row: a row repeating one string would be another chance to mistype it,
# and the listing is what the register's owner matches.
_OUTPUT_CLASS = "Run reports, figures and outputs small enough to track"

_IDENTITY_CLASS = "Run provenance records"

# The two files every rule writes beside its outputs, as `{rule}/{file}` in the engine's working directory:
# the implementation identity of the body that ran, and the register identifiers that body recorded. Both
# are module constants rather than row fields because each is one form for every row, and a rule whose file
# were spelled differently would be a rule no reader could collect.
IDENTITY_FILE = "implementation_identity.json"
ENTRY_FILE = "method_entries.json"


class GraphLookupError(Exception):
    """A lookup by a name the table does not hold: a missing rule name, or a name no row carries.

    Deliberately NOT `KeyError`: a `KeyError` renders its message inside repr quotes, and the message
    here is the reader's recovery path — the names the table does hold.
    """


# How much of the selection document a row needs, in the order a document grows: nothing, the marginal fits
# without a joint fit setting, or both. The order is the meaning, so a comparison reads a stage's position.
SELECTION_STAGES = ("none", "marginals", "complete")


@dataclass(frozen=True)
class ReachedRead:
    """One conditional read of a row: an artifact it reads only when the predicate holds for the run's configuration.

    `predicate` is the import path `"{module}:{function}"` of a function from the run's compute-system tables to
    a bool, resolved when the workflow file is rendered and not when the table is read, so this module stays
    data-only. The path's form is refused here for the reason a checkpoint reader's is.
    """

    artifact: str
    predicate: str

    def __post_init__(self) -> None:
        """Refuse an artifact name that is not non-empty text and a predicate that is not an import path."""
        if not isinstance(self.artifact, str) or not self.artifact.strip():
            raise GraphLookupError(f"a reached read names its artifact as non-empty text, not {self.artifact!r}")
        if not isinstance(self.predicate, str):
            raise GraphLookupError(
                f"reached read {self.artifact!r} carries predicate {self.predicate!r}: a predicate is an import path "
                "'{module}:{function}'"
            )
        _reader_path(self.predicate, self.artifact)


@dataclass(frozen=True)
class DisplayInput:
    """One display-only input a row takes from a named procedure's outcome.

    - `source` — the input's producer-owned name, e.g. the prepared selection document.
    - `decision` — the decision key whose procedure outcome decides whether the input is an engine input.

    A display input is kept out of `reads`, `downstream_of`, the row's evidence set and the fragment header:
    it exists so a view body can show a procedure's choice beside the candidates, never so the engine orders a
    row on what a person wrote.
    """

    source: str
    decision: str

    def __post_init__(self) -> None:
        """Refuse a display input whose source or decision is not non-empty text."""
        for role, value in (("source", self.source), ("decision", self.decision)):
            if not isinstance(value, str) or not value.strip():
                raise GraphLookupError(
                    f"display input {role} is {value!r}: a display input names its source and decision as non-empty text"
                )


@dataclass(frozen=True)
class RuleSpec:
    """One validated row of the graph: the rule, its owning system, its edges and its declared outputs.

    - `name` — the rule's name, which is also the directory its outputs live under.
    - `system` — the compute system that owns the rule. A FIELD, never a convention derived from the
      name, so a rename cannot silently move ownership; a system may own several rows, so the field is
      read off a row and never resolves to one.
    - `reads` — the declared outputs of OTHER rows this rule reads, by file name. Empty means no fixed
      input: either the rule is first (nothing precedes it) or its inputs are computed at render time,
      which is `method_attribution`'s one case.
    - `outputs` — the files this rule declares besides its identity file, relative to the rule's own
      directory. Every one is also the name another row would use to read it.
    - `report_items` — the declared outputs the run's report shows, by file name, each with the heading it
      appears under. Empty means the rule publishes nothing in the page. A field for the same reason
      `reads` is one: what a run publishes is a fact about its rules, and a list elsewhere would have to
      be edited with them.
    - `selection_stage` — how much of the run's recorded model selection the rule needs: one of
      `SELECTION_STAGES`, ordered `none`, `marginals`, `complete`. A row is built only when the selection
      document holds at least this much and every row that writes a file it reads is built too. A property of
      the row rather than a list elsewhere, because the set of consumers moves whenever a compute
      system's plan gives it a reason to read the selection.
    - `checkpoint_reader` — the import path of the function that decides whether the run stops after this
      row, written `"{module}:{function}"`, or `None` when the row is not a checkpoint. A row is a
      checkpoint EXACTLY when it names a reader, which the read-only `checkpoint` property states; the
      table may hold several, and the workflow file renders each one as an engine checkpoint. The path is
      text, so this module stays data-only: it is resolved when the stop runs, not when the table is read.
    - `configuration_table` — the compute-system table of the run's main configuration whose values this
      row's body reads, by the table's own key, or `None` when the row reads no table of its own. A FIELD
      rather than the system's name respelled with underscores, so a system that renames its table states
      the rename on its row.
    - `configuration_reads` — the foreign keys of the configuration this row reads, each written
      `"{table}.{key}"`, in the order the row states them. A read names a field of a table the row does
      not own — another system's table, whose value this row's output depends on — so the field is here
      rather than in the row's own table for the reason ownership is a field: a system that moves its
      value moves it here too. The row's fingerprint digests every name in it (see `row_fingerprint`).
    - `optional_configuration_tables` — the keys of OTHER systems' tables this row reads as a whole, each one
      non-empty segment, whose absence is itself a value: a run prepared without the table digests it as
      `None` instead of being refused, because the table is optional in the configuration form and a row
      that reads it still has to build in a run that omits it. The fingerprint digests each named table's
      full mapping, so a change to any field of it rebuilds the row (see `row_fingerprint`).
    - `reached_reads` — the declared outputs of OTHER rows this rule reads only when the run's configuration
      reaches them, each a `ReachedRead` pairing the artifact's file name with the import path of a predicate over
      the run's compute-system tables. A reached read is NOT a member of `reads`, because the workflow file
      renders every `reads` element as a fixed input and a read the configuration does not reach must be no input at
      all; the workflow file appends the producer's path of a reached read only when `reached_artifacts` says the
      predicate holds. Like a read, it names an output of an EARLIER row.
    - `display_inputs` — the display-only inputs the row takes from a named automatic-selection procedure's
      outcome, each a `DisplayInput` pairing its source with the decision whose outcome unlocks it. The field is
      kept out of `reads`, `downstream_of`, the evidence set and the fragment header: it declares what a view body
      shows beside the candidates, not an artifact the graph orders on.
    - `selection_document_input` — whether the row reads the run's selection document as an engine input whenever the
      run-start record names one. The document is written by people and by the apply command, and no other row digests
      it, so a row that shows what it holds names it here and the engine reruns the row after any rewrite of the
      document. Kept out of `reads`, `downstream_of` and the evidence set for the reason `display_inputs` is: it
      declares what a body shows, not an artifact the graph orders on.

    Frozen, so a table a consumer holds cannot be edited into a graph no reader checked. A row with no
    declared output is refused, because a rule that writes nothing cannot be a step another rule reads;
    a duplicate output or read is refused, because the graph's edges are stated by name and a repeated
    name would make one name mean two edges; and a report item is refused unless it names one of the row's
    own declared outputs exactly once, because an item for a file the rule never declares is an entry the
    engine could only fail on when it builds the report.

    THE TWO NAME COLLECTIONS ARE STORED AS TUPLES WHATEVER THEY ARRIVED AS, and that is a repair rather
    than tidiness. A one-name edit by a compute system's plan is the input this exists for: `outputs =
    ("x.json")` without its trailing comma is the TEXT `x.json`, whose duplicate check compares characters
    and passes, so `output_classes` would list one artifact per character; and `reads = "y.json"` is
    iterable, so `downstream_of` would find no edge and a rule that consumes another's output would look
    like a leaf. A list is ordered, so it is normalised to a tuple and cannot be mutated inside a record
    this module calls frozen; a bare string becomes a ONE-NAME tuple. Any other kind — a set, a mapping, a
    generator, a number — is refused, because its order is either absent or not the writer's intent. The
    report items are normalised the same way and for the same reason: one item written without its trailing
    comma is a bare item, which becomes a one-item tuple rather than a value nothing can iterate.
    """

    name: str
    system: str
    reads: tuple[str, ...] = ()
    outputs: tuple[str, ...] = ()
    report_items: tuple[ReportItem, ...] = ()
    selection_stage: str = "none"
    checkpoint_reader: str | None = None
    configuration_table: str | None = None
    configuration_reads: tuple[str, ...] = ()
    optional_configuration_tables: tuple[str, ...] = ()
    reached_reads: tuple[ReachedRead, ...] = ()
    display_inputs: tuple[DisplayInput, ...] = ()
    selection_document_input: bool = False

    @property
    def checkpoint(self) -> bool:
        """Return whether this row is a checkpoint: true exactly when the row names a reader.

        A property rather than a second field, so the flag and the reader cannot disagree: a row that
        names a reader is a checkpoint, and a row that names none is not, whatever another field said.
        Every reader of the old boolean keeps its spelling.
        """
        return self.checkpoint_reader is not None

    def __post_init__(self) -> None:
        """Store the name and item collections as tuples, then refuse a row whose names are empty, repeated, or whose inputs include its own output, or whose checkpoint reader is not a reader path."""
        object.__setattr__(self, "reads", _name_tuple(self.reads, self.name, "read"))
        object.__setattr__(self, "outputs", _name_tuple(self.outputs, self.name, "output"))
        object.__setattr__(self, "report_items", _report_item_tuple(self.report_items, self.name))

        for role, value in (("name", self.name), ("system", self.system)):
            if not isinstance(value, str) or not value.strip():
                raise GraphLookupError(f"rule row {role} is {value!r}: a row is named by non-empty text")
        _reader_path(self.checkpoint_reader, self.name)
        object.__setattr__(
            self,
            "configuration_reads",
            _name_tuple(self.configuration_reads, self.name, "configuration read"),
        )
        object.__setattr__(
            self,
            "optional_configuration_tables",
            _name_tuple(self.optional_configuration_tables, self.name, "optional configuration table"),
        )
        object.__setattr__(self, "reached_reads", _reached_read_tuple(self.reached_reads, self.name))
        object.__setattr__(self, "display_inputs", _display_input_tuple(self.display_inputs, self.name))
        _configuration_table(self.configuration_table, self.name)
        if not isinstance(self.selection_document_input, bool):
            raise GraphLookupError(
                f"rule {self.name!r} carries selection_document_input {self.selection_document_input!r}: it is true or false"
            )
        _configuration_reads(self.configuration_reads, self.name)
        for table in self.optional_configuration_tables:
            _configuration_table(table, self.name)
        if self.selection_stage not in SELECTION_STAGES:
            raise GraphLookupError(
                f"rule {self.name!r} carries selection_stage {self.selection_stage!r}: the stages are "
                f"{', '.join(repr(stage) for stage in SELECTION_STAGES)}, ordered by how much of the selection "
                "the row needs"
            )
        if not self.outputs:
            raise GraphLookupError(
                f"rule {self.name!r} declares no output: a step that writes nothing is not a rule another "
                "step can read, and the identity file is added by the graph rather than declared here"
            )
        for role, values in (("output", self.outputs), ("read", self.reads)):
            if len(set(values)) != len(values):
                raise GraphLookupError(f"rule {self.name!r} repeats a {role} name: a name is one edge")
        if set(self.reads) & set(self.outputs):
            raise GraphLookupError(
                f"rule {self.name!r} reads its own output: a row's `reads` names OTHER rows' outputs, so a "
                "name in both lists is a cycle no execution order can satisfy"
            )
        reached = [read.artifact for read in self.reached_reads]
        if len(set(reached)) != len(reached) or set(reached) & set(self.reads):
            raise GraphLookupError(
                f"rule {self.name!r} repeats a reached read: a name is one edge, fixed in `reads` or reached in "
                "`reached_reads`, never both and never twice"
            )
        if set(reached) & set(self.outputs):
            raise GraphLookupError(
                f"rule {self.name!r} reaches its own output: a reached read names another row's output"
            )
        for item in self.report_items:
            if item.output not in self.outputs:
                raise GraphLookupError(
                    f"rule {self.name!r} reports {item.output!r}, which is not an output it declares: an item "
                    "names a declared output, because the engine flags one of the rule's outputs and a file the "
                    "rule never declares cannot be flagged"
                )
        reported = [item.output for item in self.report_items]
        if len(set(reported)) != len(reported):
            raise GraphLookupError(
                f"rule {self.name!r} reports one output under two headings: an artifact appears in the report "
                "once, so a second item for it is a second statement of where it appears"
            )


def _reached_read_tuple(value: object, rule: str) -> tuple[ReachedRead, ...]:
    """Return `value` as the tuple of reached reads a row stores, refusing a kind or an entry that is not one."""
    if isinstance(value, ReachedRead):
        entries: tuple[object, ...] = (value,)
    elif isinstance(value, list | tuple):
        entries = tuple(value)
    else:
        raise GraphLookupError(
            f"rule {rule!r} carries reached reads of type {type(value).__name__}: a collection is a tuple, a list or "
            "a bare `ReachedRead`"
        )
    for entry in entries:
        if not isinstance(entry, ReachedRead):
            raise GraphLookupError(f"rule {rule!r} carries the reached read {entry!r}, which is not a `ReachedRead`")
    return tuple(entries)


def _display_input_tuple(value: object, rule: str) -> tuple[DisplayInput, ...]:
    """Return `value` as the tuple of display inputs a row stores, refusing a kind or an entry that is not one."""
    if isinstance(value, DisplayInput):
        entries: tuple[object, ...] = (value,)
    elif isinstance(value, list | tuple):
        entries = tuple(value)
    else:
        raise GraphLookupError(
            f"rule {rule!r} carries display inputs of type {type(value).__name__}: a collection is a tuple, a list "
            "or a bare `DisplayInput`"
        )
    for entry in entries:
        if not isinstance(entry, DisplayInput):
            raise GraphLookupError(f"rule {rule!r} carries the display input {entry!r}, which is not a `DisplayInput`")
    return tuple(entries)


def _report_item_tuple(value: object, rule: str) -> tuple[ReportItem, ...]:
    """Return `value` as the tuple of report items a row stores, refusing a kind or a value it cannot mean.

    A bare item is the one-item collection a missing trailing comma produces, so it becomes a one-item
    tuple rather than a value no reader could iterate. A list is ordered and becomes a tuple, which is what
    keeps a frozen record's field from being mutated after the table was checked. Any other kind is refused:
    a set has no order the writer intended, a mapping's values are not items, and a generator would be
    consumed here so a second reader would see a row that publishes nothing.
    """
    if isinstance(value, ReportItem):
        items: tuple[object, ...] = (value,)
    elif isinstance(value, list | tuple):
        items = tuple(value)
    else:
        raise GraphLookupError(
            f"rule {rule!r} carries report items of type {type(value).__name__}: a report-item collection is a "
            "tuple, a list or a bare item, so a value of another kind is not a collection this row can read"
        )
    collected: list[ReportItem] = []
    for item in items:
        if not isinstance(item, ReportItem):
            raise GraphLookupError(
                f"rule {rule!r} carries the report item {item!r}, which is not one: every entry names a declared "
                "output and the heading the report shows it under"
            )
        collected.append(item)
    return tuple(collected)


def _name_tuple(value: object, rule: str, role: str) -> tuple[str, ...]:
    """Return `value` as the tuple of names a row stores, refusing a kind whose order it cannot read.

    A bare string is the one-name collection a missing trailing comma produces, so it becomes a one-name
    tuple rather than a tuple of characters. A list is ordered and becomes a tuple, which is what keeps a
    frozen record's field from being mutated after the table was checked. A set, a mapping, a generator and
    every scalar are refused: a set's order is not the writer's, a mapping's keys are not a name list, and
    a generator would be consumed here so a second reader would see an empty row.
    """
    if isinstance(value, str):
        names: tuple[object, ...] = (value,)
    elif isinstance(value, list | tuple):
        names = tuple(value)
    else:
        raise GraphLookupError(
            f"rule {rule!r} carries {role}s of type {type(value).__name__}: a name collection is a tuple, a "
            "list or a bare string (one name), so a value of another kind has an order this row cannot read"
        )
    for name in names:
        if not isinstance(name, str) or not name.strip():
            raise GraphLookupError(f"rule {rule!r} carries the non-text {role} {name!r}: every name is text")
    return names


def _reader_path(value: object, rule: str) -> None:
    """Refuse a checkpoint reader that is neither `None` nor an import path of the form `"{module}:{function}"`.

    The form is text holding exactly one colon: a module of dot-separated Python identifiers before it and
    one identifier after it. It is refused here rather than at the stop because a path the stop cannot
    resolve is a row that silently never checks its checkpoint, and the refusal names the row and the field
    so the repair is the row's own. `str.isidentifier` is the whole of the identifier test, so this module
    keeps importing nothing beyond its report-item conventions.
    """
    if value is None:
        return
    if not isinstance(value, str):
        raise GraphLookupError(
            f"rule {rule!r} carries checkpoint_reader {value!r}: a checkpoint names its reader as text, "
            "'{module}:{function}', and None when the row is not a checkpoint"
        )
    module, colon, function = value.partition(":")
    module_parts = module.split(".")
    if (
        not colon
        or ":" in function
        or not all(part.isidentifier() for part in module_parts)
        or not function.isidentifier()
    ):
        raise GraphLookupError(
            f"rule {rule!r} carries checkpoint_reader {value!r}, which is not a reader path: the form is "
            "'{module}:{function}', a module of dot-separated identifiers, ONE colon and one identifier"
        )


def _configuration_table(value: object, rule: str) -> None:
    """Refuse a row's own configuration table that is neither `None` nor the non-empty key of a table.

    The key is the name the configuration's document files the table under, which is the same text a
    foreign read's first segment names, so the two fields are read by one grammar. It is refused here
    rather than at the fingerprint, because a row that names no table would otherwise digest `None` and
    silently rerun on nothing but the seed.
    """
    if value is None:
        return
    if not isinstance(value, str) or not value.strip() or "." in value:
        raise GraphLookupError(
            f"rule {rule!r} carries configuration_table {value!r}: a row names the configuration table it reads "
            "as that table's own key, one non-empty segment, and None when it reads no table of its own"
        )


def _configuration_reads(values: tuple[str, ...], rule: str) -> None:
    """Refuse a foreign configuration read that is not exactly `"{table}.{key}"` over one dot.

    Two parts means exactly one dot: a name with three would be read as a field of a field, which no table
    of the configuration holds, and a name with none names no table. The refusal lists the key the row
    states, because the repair is that row's field.
    """
    for value in values:
        table, separator, key = value.partition(".")
        if not separator or not table.strip() or not key.strip() or "." in key:
            raise GraphLookupError(
                f"rule {rule!r} carries configuration read {value!r}: a foreign read names one table and one key "
                "of it, written '{table}.{key}' over exactly one dot"
            )


# The reader the licence checkpoint names: the observed-record-assembly system's own, which reads the licence the row
# wrote and answers the rejected statistics the run's selection holds no `pool` ruling for.
_LICENCE_CHECKPOINT_READER = "multidriver_swg.observed_record_assembly.pooling_licence:licence_checkpoint_reader"

# The reader the fit checkpoint names: the event-frequency-assessment system's own, which reads the fits artifact
# the row wrote and answers the fitted statistics the run's selection holds no frequency choice for.
_FIT_CHECKPOINT_READER = "multidriver_swg.event_frequency_assessment.checkpoint:fit_checkpoint_reader"


DONOR_INDEX = "observed_donor_index.json"

# The rules, in execution order. Every `reads` entry names a declared output of an EARLIER row,
# which is the whole of the ordering guarantee: a consumer can build the tuple's rows in order and never
# wait for an artifact a later row produces.
_FIXED_ROWS: tuple[RuleSpec, ...] = (
    RuleSpec(
        name="observed_record_pre_selection",
        system="observed-record-assembly",
        outputs=("pre_selection.json", "pre_selection_status.json"),
        configuration_table="observed_record_assembly",
    ),
    RuleSpec(
        name="per_source_event_selection",
        system="combined-event-identification",
        reads=("pre_selection.json",),
        outputs=("per_source_event_sets.json",),
        configuration_table="combined_event_identification",
    ),
    # The run's first checkpoint: the engine evaluates the rows after it only once this row has run, and the
    # workflow file's target function asks this row's reader whether the run stops here. The reader is the
    # licence's own, which stops the run on every statistic the licence rejects and the selection does not
    # release with a `pool` ruling.
    RuleSpec(
        name="observed_record_licence",
        system="observed-record-assembly",
        reads=("pre_selection.json", "pre_selection_status.json", "per_source_event_sets.json"),
        outputs=("licence.json", "licence_pairs.json"),
        configuration_table="observed_record_assembly",
        checkpoint_reader=_LICENCE_CHECKPOINT_READER,
    ),
    RuleSpec(
        name="observed_record_assembly",
        system="observed-record-assembly",
        reads=("licence.json", "pre_selection.json", "per_source_event_sets.json"),
        outputs=("observed_record.json", "assembly_manifest.json"),
        configuration_table="observed_record_assembly",
    ),
    # The run's SECOND checkpoint: the merge row has written the record a fit is judged on, and the reader
    # this row names decides whether the run stops before the event set exists. The settings a fit reads are
    # declared here — the return-period table that schedules it, and the two year settings a record year is
    # read under — so a change to any of them rebuilds the row even though none of them is a file.
    # The candidate floors DR-10 also names among this row's digest inputs are NOT a read declared here: each
    # variable's floor travels in the candidate group of `observed_record.json`, this row's own file input, so
    # the engine already reruns the row when one moves, and the configuration carries no floor key to read.
    RuleSpec(
        name="event_frequency_fit",
        system="event-frequency-assessment",
        reads=("observed_record.json",),
        outputs=("exceedance_fits.json",),
        checkpoint_reader=_FIT_CHECKPOINT_READER,
        configuration_table="event_frequency_assessment",
        configuration_reads=(
            "event_occurrence_modelling.year_start",
            "event_occurrence_modelling.missing_day_limit",
        ),
        optional_configuration_tables=("combined_event_identification",),
    ),
    RuleSpec(
        name="combined_event_identification",
        system="combined-event-identification",
        reads=("observed_record.json", "exceedance_fits.json", "per_source_event_sets.json"),
        outputs=("event_set.json", DONOR_INDEX),
        selection_stage="marginals",
        configuration_table="combined_event_identification",
    ),
    RuleSpec(
        name="marginal_distribution_fitting",
        system="marginal-distribution-fitting",
        reads=("event_set.json",),
        outputs=("candidate_marginals.json",),
    ),
    # The two placeholder rows of the event-occurrence-modelling system: declared so the graph names the
    # artifacts the system publishes, with no rule body registered for either.
    RuleSpec(
        name="event_occurrence_counts",
        system="event-occurrence-modelling",
        reads=("observed_record.json", "event_set.json"),
        outputs=(
            "observed_occurrence.json",
            "simulated_occurrence.json",
            "event_slots.json",
            "occurrence_figures.html",
        ),
        report_items=(ReportItem("occurrence_figures.html", OCCURRENCE),),
    ),
    RuleSpec(
        name="marginal_acceptance",
        system="marginal-distribution-fitting",
        reads=("candidate_marginals.json", "event_set.json"),
        outputs=("accepted_marginals.json", "copula_input.json", "lag_supports.json"),
        selection_stage="marginals",
    ),
    # The pre-selection diagnostics: they read the accepted input and need no chosen fit setting, so a
    # document holding no selection at all still schedules them once the row that writes their input is built.
    RuleSpec(
        name="dependence_diagnostics",
        system="dependence-modelling",
        reads=("accepted_marginals.json", "copula_input.json"),
        outputs=("dependence_diagnostics.json",),
    ),
    # One stub view directory per § 8 judgement row (DR-9): each row reads only the evidence records its
    # producer already writes and carries one directory report item with index.html. Only the dependence row
    # declares a display input, because a named procedure chooses the joint fit setting alone.
    RuleSpec(
        name="ids_thresholds",
        system="interactive-decision-support",
        outputs=("ids_thresholds_view",),
        report_items=(ReportItem("ids_thresholds_view", DECISION_VIEWS, htmlindex="index.html"),),
    ),
    RuleSpec(
        name="ids_pooling",
        system="interactive-decision-support",
        reads=("licence.json",),
        outputs=("ids_pooling_view",),
        report_items=(ReportItem("ids_pooling_view", DECISION_VIEWS, htmlindex="index.html"),),
    ),
    RuleSpec(
        name="ids_exclusion",
        system="interactive-decision-support",
        outputs=("ids_exclusion_view",),
        report_items=(ReportItem("ids_exclusion_view", DECISION_VIEWS, htmlindex="index.html"),),
    ),
    # The statistic evidence: the event set's statistics ranked and correlated under every registry row, the record the
    # statistics view is decided on. The view also reads `event_set.json`, for the values its figures plot beside the positions;
    # that record is not evidence of the decision and the page does not list it.
    RuleSpec(
        name="ids_statistic_evidence",
        system="interactive-decision-support",
        reads=("event_set.json",),
        outputs=("statistic_evidence.json",),
    ),
    RuleSpec(
        name="ids_statistics",
        system="interactive-decision-support",
        reads=("statistic_evidence.json", "event_set.json"),
        outputs=("ids_statistics_view",),
        report_items=(ReportItem("ids_statistics_view", DECISION_VIEWS, htmlindex="index.html"),),
    ),
    RuleSpec(
        name="ids_marginals",
        system="interactive-decision-support",
        reads=("event_set.json", "candidate_marginals.json"),
        outputs=("ids_marginals_view",),
        report_items=(ReportItem("ids_marginals_view", DECISION_VIEWS, htmlindex="index.html"),),
    ),
    RuleSpec(
        name="ids_lag_supports",
        system="interactive-decision-support",
        reads=("event_set.json", "candidate_marginals.json"),
        outputs=("ids_lag_supports_view",),
        report_items=(ReportItem("ids_lag_supports_view", DECISION_VIEWS, htmlindex="index.html"),),
    ),
    RuleSpec(
        name="ids_dependence",
        system="interactive-decision-support",
        reads=("dependence_diagnostics.json",),
        outputs=("ids_dependence_view",),
        report_items=(ReportItem("ids_dependence_view", DECISION_VIEWS, htmlindex="index.html"),),
        display_inputs=(DisplayInput("prepared_selection", "dependence"),),
    ),
    RuleSpec(
        name="ids_frequency",
        system="interactive-decision-support",
        reads=("exceedance_fits.json",),
        outputs=("ids_frequency_view",),
        report_items=(ReportItem("ids_frequency_view", DECISION_VIEWS, htmlindex="index.html"),),
    ),
    # The run report's account of each choice in force with its matching note (DR-16). The row reads no artifact: its
    # inputs are the main configuration's event-definition table, which the row's fingerprint digests, and the selection
    # document, which the workflow file appends when the run-start record names one.
    RuleSpec(
        name="selection_summary",
        system="workflow-orchestration",
        outputs=("selection_summary.html",),
        report_items=(ReportItem("selection_summary.html", SELECTIONS),),
        configuration_table="combined_event_identification",
        selection_document_input=True,
    ),
    RuleSpec(
        name="dependence_modelling",
        system="dependence-modelling",
        reads=("accepted_marginals.json", "copula_input.json", "event_set.json"),
        outputs=("joint_model.json", "fit_input_census.json"),
        selection_stage="complete",
    ),
    RuleSpec(
        name="event_occurrence_candidates",
        system="event-occurrence-modelling",
        reads=("event_slots.json", "joint_model.json", "accepted_marginals.json", "event_set.json"),
        outputs=("candidate_pools.json", "rejected_draws.json", "candidate_figures.html"),
        report_items=(ReportItem("candidate_figures.html", OCCURRENCE),),
        selection_stage="complete",
    ),
    RuleSpec(
        name="timeseries_synthesis",
        system="timeseries-synthesis",
        reads=("joint_model.json", "event_slots.json", "candidate_pools.json", "observed_record.json"),
        outputs=("synthetic_forcing.json", "synthesis_statistics.json"),
        selection_stage="complete",
        reached_reads=(
            ReachedRead("lag_supports.json", "multidriver_swg.timeseries_synthesis.timing:lag_supports_reached"),
        ),
    ),
    RuleSpec(
        name="event_frequency_labelling",
        system="event-frequency-assessment",
        reads=(
            "exceedance_fits.json",
            "event_set.json",
            "synthetic_forcing.json",
            "synthesis_statistics.json",
            "joint_model.json",
            "accepted_marginals.json",
            "observed_occurrence.json",
            "simulated_occurrence.json",
        ),
        outputs=("univariate_labels.nc", "multivariate_labels.nc", "univariate_target_intervals.json"),
        selection_stage="complete",
    ),
    RuleSpec(
        name="boundary_condition_output",
        system="boundary-condition-output",
        reads=("synthetic_forcing.json",),
        outputs=("boundary_conditions.json",),
    ),
    RuleSpec(
        name="generator_validation",
        system="generator-validation",
        reads=("observed_record.json", "event_set.json", "boundary_conditions.json"),
        outputs=("validation_results.json",),
        selection_stage="complete",
    ),
)

# The method-attribution row closes every graph. Empty `reads` by design: its inputs are every declared output of every
# rule in the run's target list, so the workflow file renders them at render time and a shortened run attributes
# exactly what it built. Its citation section is the graph's one report item: the run's account of the methods it used
# is the artifact a reader opens first, and it is an HTML file so the page shows it rather than offering it as a
# download.
_ATTRIBUTION_ROW = RuleSpec(
    name="method_attribution",
    system="method-attribution",
    outputs=("method_citations.json", "citation_section.html"),
    report_items=(ReportItem("citation_section.html", CITATION),),
)

# The three-row design branch (DR-11): the sampler, the synthesis of its vectors and the publisher of the catalog. The
# file names are the ones the owning modules write (`row.OUTPUTS`, `ledger.ATTEMPTS_FILE`, `ledger.MODAL_FILE`); this
# module stays data-only, and a test holds each name against its module's constant.
# The three rows are the design-storm catalog workflow of the Monte Carlo design-storm system, so one system owns the branch
# and a rerun that rebuilds its rows through their edges rebuilds the system at one version; a row of the synthesis or
# publishing systems would be left at an older version by a rerun that reaches those systems' generator rows only.
DESIGN_SYSTEM = "monte-carlo-design-storms"
DESIGN_SAMPLER_ROW = "monte_carlo_design_storms"
DESIGN_SYNTHESIS_ROW = "timeseries_synthesis_design"
DESIGN_PUBLISHER_ROW = "boundary_condition_output_design"
SAMPLER_OUTPUTS = ("design_storm_targets.json", "design_storm_attempts.json", "design_storm_modal_vectors.json")
SYNTHESIS_OUTPUTS = ("design_storm_forcing.json", "design_storm_outcomes.json")
PUBLISHER_OUTPUTS = ("design_storm_catalog.json",)

# The rows whose products are the generator's: they draw synthetic event sets from the joint model. No row of the design
# branch has any of them as an ancestor, because the design catalog is built from the fitted levels and not from a
# generated sample.
GENERATOR_ROWS = (
    "event_occurrence_candidates",
    "timeseries_synthesis",
    "event_frequency_labelling",
    "boundary_condition_output",
    "generator_validation",
)


def _copula_files(artifacts: tuple[str, ...], rows: tuple[RuleSpec, ...]) -> tuple[str, ...]:
    """The names among `artifacts` that no fixed row declares: the per-identifier copula files `dependence_modelling` publishes."""
    declared = {output for rule in rows for output in rule.outputs}
    return tuple(name for name in artifacts if name not in declared)


def _plain_file_name(name: str) -> bool:
    return bool(name) and name not in (".", "..") and "/" not in name and "\\" not in name


def build_graph(sampling: Any | None = None) -> tuple[RuleSpec, ...]:
    """Return the run's rule table: the fixed rows, the design branch whose edges `sampling` resolves, then the attribution row.

    `sampling` is a `SamplingConfig` of the Monte Carlo design-storm sampler, or `None` for a run that configures no
    design-storm target. The sampler row reads the UNION of the targets' resolved read sets, mapped to the artifacts
    that hold them (`row.read_artifacts`): the marginal fits, the occurrence record, the donor index under
    `observed_event_rescaling`, and one copula file per copula identifier. A copula file is an output of
    `dependence_modelling`, which publishes each identifier to a file of its own, so that row declares one output per
    identifier beside its fixed two. The synthesis row reads the sampler's vector files, and the observed record and
    donor index under `observed_event_rescaling`; the publisher reads the five outputs of the branch's other rows and
    the same union. A copula identifier that is not a plain file name, or that names an artifact another row declares,
    is refused.
    """
    fixed = _FIXED_ROWS
    union: tuple[str, ...] = ()
    if sampling is not None:
        from multidriver_swg.monte_carlo_design_storms import row

        union = row.read_artifacts(sampling)
    copulas = _copula_files(union, fixed)
    branch_outputs = {*SAMPLER_OUTPUTS, *SYNTHESIS_OUTPUTS, *PUBLISHER_OUTPUTS}
    for name in copulas:
        if not _plain_file_name(name) or name in branch_outputs:
            raise GraphLookupError(
                f"the read {name!r} is not a copula file the graph can declare: a copula identifier is a plain file "
                "name that no row's output carries"
            )
    rows = (
        tuple(
            replace(rule, outputs=(*rule.outputs, *copulas)) if rule.name == "dependence_modelling" else rule
            for rule in fixed
        )
        if copulas
        else fixed
    )
    donor = DONOR_INDEX in union
    sampler = RuleSpec(
        name=DESIGN_SAMPLER_ROW,
        system=DESIGN_SYSTEM,
        reads=union,
        outputs=SAMPLER_OUTPUTS,
    )
    synthesis = RuleSpec(
        name=DESIGN_SYNTHESIS_ROW,
        system=DESIGN_SYSTEM,
        reads=(*SAMPLER_OUTPUTS[1:], *(("observed_record.json", DONOR_INDEX) if donor else ())),
        outputs=SYNTHESIS_OUTPUTS,
    )
    publisher = RuleSpec(
        name=DESIGN_PUBLISHER_ROW,
        system=DESIGN_SYSTEM,
        reads=(*SAMPLER_OUTPUTS, *SYNTHESIS_OUTPUTS, *union),
        outputs=PUBLISHER_OUTPUTS,
    )
    return (*rows, sampler, synthesis, publisher, _ATTRIBUTION_ROW)


# The shipped table: the graph of a run that configures no design-storm target, so the sampler's union is empty.
GRAPH: tuple[RuleSpec, ...] = build_graph(None)


def rule_named(name: str) -> RuleSpec:
    """Return the row named `name`, refusing a name the table does not hold.

    The lookup is over the rule's NAME, which is how every consumer addresses a rule: a system may own
    several rows, so the owning system does not identify one. The row's `system` stays a field a reader
    of the row asks for, never a key a lookup resolves.

    The refusal lists the names the table holds, because a caller has usually misspelled one of them and
    a message carrying only the misspelling is the fact the caller already had.
    """
    for rule in GRAPH:
        if rule.name == name:
            return rule
    raise GraphLookupError(
        f"no rule is named {name!r}: the rules the table holds are " + ", ".join(repr(rule.name) for rule in GRAPH)
    )


def downstream_of(name: str, *, table: tuple[RuleSpec, ...] | None = None) -> tuple[RuleSpec, ...]:
    """Return every row that reads `name`'s output, directly or through another row, in table order.

    Transitive rather than one hop, because the caller this exists for asks which rules a missing
    artifact would strand: one hop would name the immediate readers and leave the rules behind THEM,
    which are stranded just as surely. A row is never included as its own downstream, so the answer is
    the rules that consume it rather than a set that trivially contains it.

    A name the table does not hold is refused rather than answered with an empty tuple: an empty answer
    means "nothing reads it", and a misspelled name would receive that answer while the rule it meant
    has readers.

    `table` is the tuple of rows to walk, `GRAPH` when it is `None`, so the stop and the pre-run step
    share this one ancestry walk and a test can pass a hand-built table.

    `method_attribution` is downstream of nothing under this function, because its reads are computed
    from the run's target list rather than from the table; a caller computing a target list adds its
    output explicitly, which is what the target-list cut does.
    """
    rows = GRAPH if table is None else table
    producers: dict[str, str] = {}
    for rule in rows:
        for output in rule.outputs:
            producers[output] = rule.name

    if name not in {rule.name for rule in rows}:
        raise GraphLookupError(
            f"no rule is named {name!r}: the rules the table holds are " + ", ".join(repr(rule.name) for rule in rows)
        )

    reached: set[str] = {name}
    consumers: set[str] = set()
    changed = True
    while changed:
        changed = False
        for rule in rows:
            if rule.name in reached or rule.name in consumers:
                continue
            if any(read in producers and producers[read] in reached for read in rule.reads):
                consumers.add(rule.name)
                reached.add(rule.name)
                changed = True

    return tuple(rule for rule in rows if rule.name in consumers)


def reached_artifacts(
    spec: RuleSpec, configuration: object, resolve: Callable[[str], Callable[[Any], bool]]
) -> tuple[str, ...]:
    """Return the names of `spec`'s reached reads whose predicate holds for `configuration`, in the row's order.

    `resolve` turns a predicate's import path into the function it names (the workflow file passes
    `ruling_stop.resolve_reader`), injected so this module stays data-only. The workflow file appends the producer's
    path of each returned name to the row's fixed inputs, so a read the configuration does not reach is no input of
    the run.
    """
    return tuple(read.artifact for read in spec.reached_reads if resolve(read.predicate)(configuration))


def judgement_rules() -> tuple[RuleSpec, ...]:
    """Return the rows that need part of the run's recorded model selection, in table order.

    Computed from `selection_stage` rather than listed, because how much of the selection a row needs is
    the row's own property: a compute system's plan that gives its rule a reason to read the selection
    changes one field, and a second list here would have to be remembered in the same edit. A row at stage
    `none` is not returned, even when it is built only after a row that needs a selection.
    """
    return tuple(rule for rule in GRAPH if rule.selection_stage != "none")


def output_classes() -> tuple[tuple[str, str, str], ...]:
    """Return `(rule, output, class)` for every artifact the graph declares, in table order.

    Each row contributes its declared outputs in their declared order, then its identity file, then its
    entry file, so the listing is deterministic and one reader can diff two runs' listings line by line.
    The two provenance files are listed beside the outputs rather than omitted because they are artifacts
    the run writes and the register classifies; neither is a row FIELD because every row's is the same
    file name, and a copy of one constant per row would be a chance per row to spell it differently.
    """
    listing: list[tuple[str, str, str]] = []
    for rule in GRAPH:
        for output in rule.outputs:
            listing.append((rule.name, output, _OUTPUT_CLASS))
        listing.append((rule.name, IDENTITY_FILE, _IDENTITY_CLASS))
        listing.append((rule.name, ENTRY_FILE, _IDENTITY_CLASS))
    return tuple(listing)
