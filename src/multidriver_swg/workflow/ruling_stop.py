"""The run's stop: what each checkpoint's reader reports missing, and what a stopped run still builds.

A row is the run's checkpoint exactly when it names a reader, and the table may hold several. After a
checkpoint has run, the workflow file hands that row's reader the artifact the checkpoint wrote and the
run's selection, and this module answers, as pure functions:

- `resolve_reader` imports the module a row's `checkpoint_reader` names and returns the function there,
  refusing a module that does not import, an attribute the module does not hold and an attribute that is
  not callable.
- `stub_checkpoint_reader` is the reader both stub checkpoint rows name until their owning plans publish
  their own. It reads the one file a reader is handed — the checkpoint's declared output — and answers
  the entries the selection lacks.
- `required_entries` reads a checkpoint's document and returns the entries a later stage needs. An entry
  is a fit's event class and statistic, `"{event_class}.{statistic}"`, because that pair is the unit the
  selection artifact names a fit by; the document's output form beyond that list is the owning system's
  to decide when its bodies are written, and only the stub's form is fixed here.
- `missing_entries` returns the required entries for which the selection holds no pooling RULING. The
  ruling is keyed by the statistic alone, so the statistic is what the entry's lookup reads: a fit says
  which model was chosen and nothing about whether the samples the later stage needs may be pooled at
  all, and that pooling decision is what a person records in the document's `pooling` table. A run whose
  document carries no ruling for a required statistic ends after the checkpoint, and a resumed run whose
  document gained it continues, which is the whole purpose of holding the decision in the document.
- `stop_targets` returns the run's target list with the outputs of every row downstream of a checkpoint
  whose reader reports a lack removed, except the retained rows (a report row at selection stage `none` whose
  every input was built before the stop), which is what a stopped run builds.

`CheckpointReader` is the signature every reader keeps: it takes the path of its row's first declared
output and the run's selection, or `None` when the run has none, and returns the entries the selection
lacks, in order. An empty result means the run continues past that checkpoint. That signature is the one
interface the run publishes to another plan.

The cut uses `downstream_of`, the same ancestry the pre-run step uses for a run with no selection, rather
than "every row at or before the checkpoint in table order". Table order is a proxy for ancestry that
breaks the first time a row independent of the checkpoint is placed early, and it would drop
`method_attribution`, the last row, so a stopped run's report would lack the citation section. That row's
reads are computed from the target list, so `downstream_of` does not reach it and the cut leaves it in.

The module imports the graph, the selection artifact and the standard library. It writes no file: a reader
reads the one artifact its row declares, and the workflow file resolves the selection and passes it in, so
every function here can be driven without an estate.
"""

from __future__ import annotations

import importlib
import json
from collections.abc import Callable, Iterable, Mapping, Sequence
from pathlib import Path

from multidriver_swg.run_configuration.selection_artifact import SelectionArtifact
from multidriver_swg.workflow.graph import GRAPH, RuleSpec, downstream_of

# The signature every checkpoint reader keeps: its row's first declared output path, the run's selection
# (or None when the run has none), and the entries the selection lacks.
CheckpointReader = Callable[[Path, SelectionArtifact | None], Sequence[str]]

# The licence artifact's file name inside its rule's directory. The graph row declares the same name as
# its output; the constant is the file's name for the readers of the document, and a test states that
# the two agree.
LICENCE_FILE = "licence.json"

# The one key a licence document carries.
REQUIRED_ENTRIES_KEY = "required_entries"


class RulingStopError(Exception):
    """The licence document is not the form this toolkit reads: a key set, a value kind or an entry that cannot mean a requirement.

    The message names the key or the entry, because the repair is the licence's body and a message that
    only says the form is wrong sends the reader to search the document.
    """


def required_entries(document: Mapping[str, object]) -> tuple[str, ...]:
    """Return the entries the licence document requires, in the order it lists them.

    The document carries exactly one key, `required_entries`, a list of `"{event_class}.{statistic}"`
    strings. Any other key set, a value that is not a list, or an entry that is not two non-empty
    dot-separated parts is refused with `RulingStopError` naming the key or the entry: a requirement the
    reader cannot parse would otherwise read as "nothing is required" or as an entry no selection can
    satisfy, and either would make the stop's decision about the wrong thing.

    Two parts means exactly one dot. An event class or statistic that itself contains a dot would be read
    as three parts and refused, rather than split at a guessed position.
    """
    if not isinstance(document, Mapping):
        raise RulingStopError(
            f"the licence document is {type(document).__name__}, not a mapping with one key {REQUIRED_ENTRIES_KEY!r}"
        )
    if set(document) != {REQUIRED_ENTRIES_KEY}:
        raise RulingStopError(
            f"the licence document's keys are {sorted(map(str, document))!r}: the form carries exactly one key, {REQUIRED_ENTRIES_KEY!r}"
        )
    entries = document[REQUIRED_ENTRIES_KEY]
    if not isinstance(entries, list):
        raise RulingStopError(
            f"the licence key {REQUIRED_ENTRIES_KEY!r} is {type(entries).__name__}: it is a list of "
            "'{event_class}.{statistic}' strings"
        )
    for entry in entries:
        _require_entry(entry)
    return tuple(entries)


def _require_entry(entry: object) -> None:
    """Refuse an entry that is not two non-empty dot-separated parts of text."""
    if not isinstance(entry, str):
        raise RulingStopError(f"the licence entry {entry!r} is not text: an entry is '{{event_class}}.{{statistic}}'")
    parts = entry.split(".")
    if len(parts) != 2 or not all(part.strip() for part in parts):
        raise RulingStopError(
            f"the licence entry {entry!r} is not two non-empty dot-separated parts: an entry is "
            "'{event_class}.{statistic}'"
        )


def missing_entries(required: Iterable[str], selection: SelectionArtifact | None) -> tuple[str, ...]:
    """Return the required entries for which the selection holds no pooling ruling, in the order given.

    An entry is `"{event_class}.{statistic}"` and the ruling is keyed by the STATISTIC alone, so the entry
    is met when the document's `pooling` table names a ruling under that statistic. Deliberately not a fit
    with that event class and statistic: a selection holding the fit says which model was chosen, and the
    licence gates whether the samples may be pooled at all, so reading the fit would let the merge proceed
    on a decision nobody recorded. With no selection every entry is missing, which is what a run that has
    no recorded selection must report.
    """
    if selection is None:
        return tuple(required)
    return tuple(entry for entry in required if selection.pooling_ruling(_statistic(entry)) is None)


def _statistic(entry: str) -> str:
    """Return the statistic an entry names: the text after the entry's first dot.

    `partition` answers the empty text for an entry carrying no dot, which no ruling can be keyed by, so
    such an entry is reported missing rather than read as a statistic of its own. That is not a silent
    guess: the entry's form is the licence reader's, and `required_entries` refuses an entry that is not
    two non-empty dot-separated parts before this function sees the list, so a spelling reaching here
    without a dot came from a caller that skipped the reader.
    """
    return entry.partition(".")[2]


def resolve_reader(import_path: str) -> CheckpointReader:
    """Return the reader the import path `"{module}:{function}"` names, refusing a path that does not resolve.

    The path is a row's `checkpoint_reader`, resolved when the stop runs rather than when the table is read,
    which is what keeps the graph a data-only module. Three cases are refused, each naming the path: a
    module that does not import, an attribute the module does not hold, and an attribute that is not
    callable. The last is the one a constant would otherwise reach: a path pointing at a module constant
    would be called and fail at the call site with a message naming nothing the reader could repair.
    """
    module_name, _, attribute = import_path.partition(":")
    try:
        module = importlib.import_module(module_name)
    except Exception as error:  # any import failure is the same refusal: the module the row names does not load
        raise RulingStopError(
            f"the checkpoint reader {import_path!r} does not import: module {module_name!r} raised {error!r}"
        ) from error
    if not hasattr(module, attribute):
        raise RulingStopError(
            f"the checkpoint reader {import_path!r} names {attribute!r}, which module {module_name!r} does not hold"
        )
    reader = getattr(module, attribute)
    if not callable(reader):
        raise RulingStopError(
            f"the checkpoint reader {import_path!r} is {type(reader).__name__}, not callable: a reader takes "
            "its row's first declared output path and the run's selection, and returns the entries it lacks"
        )
    return reader


def stub_checkpoint_reader(path: Path, selection: SelectionArtifact | None) -> tuple[str, ...]:
    """Return the entries the stub checkpoint's document at `path` requires that `selection` holds no ruling for.

    This is the reader both stub checkpoint rows name until their owning plans publish their own: it reads
    the one file a reader is handed, so the run's production code reads no mapping and no constant to decide
    what a checkpoint requires. A document outside the form is refused by `required_entries` naming the key
    or the entry, and the mapping that writes the stub document is `stubs.STUB_REQUIRED_ENTRIES`.
    """
    document = json.loads(Path(path).read_text(encoding="utf-8"))
    return missing_entries(required_entries(document), selection)


def _transitive_producers(rule: RuleSpec, rows: Sequence[RuleSpec]) -> set[str]:
    """Return the names of every row that produces a file `rule` reads, directly or through another row's reads.

    A read is a declared read or a reached read, the artifact a row reads only when the run's configuration reaches it.
    """
    producers = {output: row for row in rows for output in row.outputs}
    found: set[str] = set()
    pending = [rule]
    while pending:
        current = pending.pop()
        reads = [*current.reads, *(read.artifact for read in current.reached_reads)]
        for read in reads:
            producer = producers.get(read)
            if producer is not None and producer.name not in found:
                found.add(producer.name)
                pending.append(producer)
    return found


def _retained(cut: set[str], rows: Sequence[RuleSpec]) -> set[str]:
    """Return the rows of `cut` the stop still builds: report-item rows at selection stage `none` with no producer in `cut`."""
    return {
        row.name
        for row in rows
        if row.name in cut
        and row.report_items
        and row.selection_stage == "none"
        and not _transitive_producers(row, rows) & cut
    }


def stop_targets(
    targets: Iterable[str],
    lacks: Callable[[RuleSpec], Sequence[str]],
    *,
    table: tuple[RuleSpec, ...] | None = None,
) -> tuple[str, ...]:
    """Return `targets` minus every target downstream of a checkpoint whose reader reports a lack.

    `table` is the tuple of rows to walk, `GRAPH` when it is `None`, so a test can pass a hand-built table
    and the same function serves the shipped graph. `lacks` answers, for one checkpoint row, the entries its
    reader returned.

    The checkpoints are walked in table order with a cut set that starts empty. A checkpoint already in the
    cut set is skipped, because a row downstream of an earlier stop never runs. A checkpoint with no target
    outside the cut set among its downstream rows is skipped WITHOUT calling `lacks`: the engine runs a
    checkpoint whose output a kept target needs, and one no kept target lies below cannot strand anything, so
    asking its reader would only add a file read that cannot change the answer. For every other checkpoint
    `lacks` is called, and a non-empty answer adds every row downstream of it to the cut set. The given
    targets whose rule directory is not in the cut set are returned in the order given, so the end-of-run
    record stays last and `method_attribution` is kept: its reads are computed, so no row reaches it as a
    downstream row. A table with no checkpoint row returns the targets unchanged.

    A row of the cut that the stop leaves its page is RETAINED and built: it declares at least one report item, its
    `selection_stage` is `none`, and no producer of any of its declared or transitive reads is in the cut, so every
    input it reads was built before the stop and it reads no ruling the stop is waiting for. This is the retained-row
    contract: a decision view whose evidence is complete at the stop still shows it, while a row that reads the
    ruling the run stopped for, or builds nothing a report shows, stays cut.
    """
    rows = GRAPH if table is None else table
    given = tuple(targets)
    cut: set[str] = set()
    for rule in rows:
        if not rule.checkpoint or rule.name in cut:
            continue
        downstream = {row.name for row in downstream_of(rule.name, table=rows)}
        kept = {target.split("/", 1)[0] for target in given if target.split("/", 1)[0] not in cut}
        if not downstream & kept:
            continue
        if lacks(rule):
            cut |= downstream
    cut -= _retained(cut, rows)
    return tuple(target for target in given if target.split("/", 1)[0] not in cut)
