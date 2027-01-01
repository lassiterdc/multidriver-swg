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
  every input was built before the stop), which is what a stopped run builds. When a review is on, the
  evidence rows of `JUDGEMENTS` are checkpoints too, and an unconfirmed judgement cuts the rows its choice
  is used by and everything made from them.
- `judgement_evidence_row` answers the row that writes a judgement's evidence, and `review_cut` answers the
  rows an unconfirmed judgement cuts after that evidence row has run.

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

import hashlib
import importlib
import json
from collections.abc import Callable, Iterable, Mapping, Sequence
from pathlib import Path, PurePosixPath
from typing import TYPE_CHECKING

from multidriver_swg.interactive_decision_support.judgements import JUDGEMENTS, Judgement
from multidriver_swg.run_configuration.selection_artifact import SelectionArtifact
from multidriver_swg.workflow.graph import GRAPH, RuleSpec, downstream_of

if TYPE_CHECKING:
    from multidriver_swg.workflow.run_start import RunStart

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


def judgement_evidence_row(judgement: Judgement, table: tuple[RuleSpec, ...] | None = None) -> str | None:
    """Return the row that writes `judgement`'s evidence, or `None` when the table holds no producer for it.

    The evidence row is the LATEST producer among the judgement's evidence records in table order, so every
    record of the judgement is ready when that row has run. Two judgements sharing an evidence row — the
    marginal fits and the lag supports — therefore stop together, as their evidence becomes ready together.
    """
    rows = GRAPH if table is None else table
    producers: dict[str, str] = {}
    position: dict[str, int] = {}
    for index, rule in enumerate(rows):
        position[rule.name] = index
        for output in rule.outputs:
            producers[output] = rule.name
    found = [producers[record] for record in judgement.evidence_records if record in producers]
    if not found:
        return None
    return max(found, key=position.__getitem__)


def evidence_rows(table: tuple[RuleSpec, ...] | None = None) -> dict[str, str]:
    """Return each judgement key mapped to the row that writes its evidence, in the judgement table's order."""
    rows = GRAPH if table is None else table
    found: dict[str, str] = {}
    for judgement in JUDGEMENTS:
        row = judgement_evidence_row(judgement, rows)
        if row is not None:
            found[judgement.key] = row
    return found


def review_evidence_rows(table: tuple[RuleSpec, ...] | None = None) -> frozenset[str]:
    """Return the rows the workflow file renders as checkpoints while the review is on."""
    return frozenset(evidence_rows(table).values())


def _event_definitions(run_start: RunStart) -> Mapping[str, object]:
    """Return the event-definition table the run-start record carries, or the empty table when it carries none."""
    tables = run_start.compute_system_tables
    document = tables.to_document() if hasattr(tables, "to_document") else {}
    table = document.get("combined_event_identification") if isinstance(document, Mapping) else None
    return table if isinstance(table, Mapping) else {}


def _threshold_in_force(table: Mapping[str, object], variable: str) -> bool:
    """Whether `variable`'s selected method states a numeric threshold in the event-definition table."""
    variable_table = table.get(variable)
    if not isinstance(variable_table, Mapping):
        return False
    method = variable_table.get("method")
    methods = variable_table.get("methods")
    if not isinstance(method, str) or not isinstance(methods, Mapping):
        return False
    method_table = methods.get(method)
    if not isinstance(method_table, Mapping):
        return False
    value = method_table.get("threshold")
    return isinstance(value, int | float) and not isinstance(value, bool)


def _judgement_addresses(
    judgement: Judgement,
    configuration: Mapping[str, object],
    selection: Mapping[str, object] | None,
) -> tuple[str, ...]:
    """Return the choice addresses the run holds for `judgement`, in the documents' own order.

    An address exists only for a choice in force: a threshold or exclusion the configuration states, or a
    ruling, statistic set, fit, lag support, dependence setting or frequency choice the selection document
    holds. A document with no such choice asks for no confirmation at that address.
    """
    if judgement.key == "thresholds":
        found = [
            f"thresholds.{variable}" for variable in ("rain", "surge") if _threshold_in_force(configuration, variable)
        ]
        return tuple(dict.fromkeys(found))
    if judgement.key == "exclusion":
        return ("exclusion.run",) if isinstance(configuration.get("exclusions"), Mapping) else ()
    if not isinstance(selection, Mapping):
        return ()
    found: list[str] = []
    if judgement.key == "pooling":
        pooling = selection.get("pooling")
        if isinstance(pooling, Mapping):
            for statistic, ruling in pooling.items():
                decision = ruling.get("decision") if isinstance(ruling, Mapping) else None
                if isinstance(statistic, str) and isinstance(decision, str) and decision:
                    found.append(f"pooling.{statistic}")
    elif judgement.key == "statistics":
        statistics = selection.get("statistics")
        if isinstance(statistics, Mapping):
            for event_class, values in statistics.items():
                if isinstance(event_class, str) and isinstance(values, list):
                    found.append(f"statistics.{event_class}")
    elif judgement.key == "marginals":
        chosen = selection.get("selection")
        if isinstance(chosen, list):
            for spelling in chosen:
                if not isinstance(spelling, str):
                    continue
                segments = spelling.split(".")
                if len(segments) >= 2 and segments[0] and segments[1]:
                    found.append(f"selection.{segments[0]}.{segments[1]}")
    elif judgement.key == "lag-supports":
        lags = selection.get("lag_supports")
        if isinstance(lags, list):
            for item in lags:
                if not isinstance(item, Mapping):
                    continue
                event_class = item.get("class")
                statistic = item.get("statistic")
                if (
                    isinstance(event_class, str)
                    and isinstance(statistic, str)
                    and event_class
                    and statistic
                    and ("fit_identifier" in item or "key" in item)
                ):
                    found.append(f"lag_supports.{event_class}.{statistic}")
    elif judgement.key == "dependence":
        dependence = selection.get("dependence")
        if isinstance(dependence, list):
            for item in dependence:
                if not isinstance(item, Mapping):
                    continue
                event_class = item.get("event_class")
                if (
                    isinstance(event_class, str)
                    and event_class
                    and (item.get("fit_setting") is not None or item.get("setting") is not None)
                ):
                    found.append(f"dependence.{event_class}")
    elif judgement.key == "frequency":
        frequency = selection.get("frequency")
        if isinstance(frequency, Mapping):
            for statistic, durations in frequency.items():
                if not isinstance(statistic, str) or not isinstance(durations, Mapping):
                    continue
                for duration, entry in durations.items():
                    if not isinstance(duration, str) or not isinstance(entry, Mapping):
                        continue
                    family = entry.get("family")
                    if isinstance(family, str) and family:
                        found.append(f"frequency.{statistic}.{duration}")
    return tuple(dict.fromkeys(found))


def _evidence_digests(judgement: Judgement, run_output: Path, table: Sequence[RuleSpec]) -> dict[str, str] | None:
    """Return each evidence record's current sha256 by record name, or `None` when a producer or file is absent."""
    producers = {output: rule.name for rule in table for output in rule.outputs}
    digests: dict[str, str] = {}
    for record in judgement.evidence_records:
        producer = producers.get(record)
        if producer is None:
            return None
        try:
            raw = (run_output / producer / record).read_bytes()
        except OSError:
            return None
        digests[record] = hashlib.sha256(raw).hexdigest()
    return digests


def _record_confirms(record: object, digests: Mapping[str, str]) -> bool:
    """Whether `record` is the apply command's evidence record for exactly `digests`, path basename and sha256."""
    if not isinstance(record, Sequence) or isinstance(record, str | bytes):
        return False
    if len(record) != len(digests):
        return False
    seen: dict[str, str] = {}
    for item in record:
        if not isinstance(item, Mapping) or set(item) != {"path", "sha256"}:
            return False
        path, digest = item.get("path"), item.get("sha256")
        if not isinstance(path, str) or not isinstance(digest, str) or not path or not digest:
            return False
        relative = PurePosixPath(path)
        if relative.is_absolute() or ".." in relative.parts:
            return False
        name = relative.name
        if name not in digests or name in seen or digests[name] != digest:
            return False
        seen[name] = digest
    return set(seen) == set(digests)


def _address_confirms(selection: Mapping[str, object] | None, address: str, digests: Mapping[str, str]) -> bool:
    """Whether the selection's stamp holds a matching evidence record under `address`."""
    if not isinstance(selection, Mapping):
        return False
    stamp = selection.get("stamp")
    inputs = stamp.get("inputs") if isinstance(stamp, Mapping) else None
    if not isinstance(inputs, Mapping):
        return False
    return _record_confirms(inputs.get(address), digests)


def _judgement_cut(judgement: Judgement, table: tuple[RuleSpec, ...]) -> set[str]:
    """Return the rows of `judgement.used_by` and everything made from them, without the rows that make its evidence."""
    names = {rule.name for rule in table}
    producers = {output: rule.name for rule in table for output in rule.outputs}
    cut: set[str] = set()
    for used in judgement.used_by:
        if used not in names:
            continue
        cut.add(used)
        cut |= {row.name for row in downstream_of(used, table=table)}
    cut -= {producers[record] for record in judgement.evidence_records if record in producers}
    return cut


def _review_potential_cuts(table: tuple[RuleSpec, ...]) -> dict[str, set[str]]:
    """Return each evidence row's static review cut, the rows its judgements would cut if unconfirmed."""
    names = {rule.name for rule in table}
    potential: dict[str, set[str]] = {}
    for judgement in JUDGEMENTS:
        row = judgement_evidence_row(judgement, table)
        if row is None or row not in names:
            continue
        potential.setdefault(row, set()).update(_judgement_cut(judgement, table))
    return potential


def _evidence_json(run_output: Path, producers: Mapping[str, str], record: str) -> object | None:
    """Return the parsed JSON evidence `record`, or `None` when its producer, file or JSON is absent."""
    producer = producers.get(record)
    if producer is None:
        return None
    try:
        return json.loads((run_output / producer / record).read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None


def _needed_addresses(
    judgement: Judgement,
    addresses: tuple[str, ...],
    run_output: Path,
    producers: Mapping[str, str],
) -> tuple[str, ...]:
    """Return the addresses whose choice the run's own evidence says it needs.

    Each selection choice is filtered against the evidence that consumes it: a pooling ruling only for a
    statistic the licence requires, a statistics set only for a class the statistic evidence holds, a
    fit only for a class and statistic the candidate marginals hold, a lag support only for a declared lag,
    a dependence setting only for a class the diagnostics hold, and a frequency choice only for a fitted
    statistic. Evidence absent or unreadable leaves the address in force, because the run's need cannot be
    narrowed from a record it does not hold.
    """
    if judgement.key == "pooling":
        document = _evidence_json(run_output, producers, "licence.json")
        if isinstance(document, Mapping) and isinstance(document.get("required_entries"), list):
            needed = {
                entry.partition(".")[2] for entry in document["required_entries"] if isinstance(entry, str) and entry
            }
            return tuple(address for address in addresses if address.removeprefix("pooling.") in needed)
    elif judgement.key == "statistics":
        document = _evidence_json(run_output, producers, "statistic_evidence.json")
        if isinstance(document, Mapping) and isinstance(document.get("classes"), Mapping):
            classes = set(document["classes"])
            return tuple(address for address in addresses if address.removeprefix("statistics.") in classes)
    elif judgement.key == "marginals":
        document = _evidence_json(run_output, producers, "candidate_marginals.json")
        if isinstance(document, Mapping) and isinstance(document.get("classes"), Mapping):
            needed: set[tuple[str, str]] = set()
            for event_class, body in document["classes"].items():
                statistics = body.get("statistics") if isinstance(body, Mapping) else None
                if isinstance(statistics, Mapping):
                    needed.update((str(event_class), str(statistic)) for statistic in statistics)
            if needed:
                return tuple(
                    address
                    for address in addresses
                    if len(address.split(".")) >= 3 and (address.split(".")[1], address.split(".")[2]) in needed
                )
    elif judgement.key == "lag-supports":
        document = _evidence_json(run_output, producers, "event_set.json")
        if isinstance(document, Mapping) and isinstance(document.get("lag_declarations"), Mapping):
            declared = document["lag_declarations"]
            needed = {
                (str(event_class), str(statistic))
                for event_class, statistics in declared.items()
                if isinstance(statistics, Mapping)
                for statistic in statistics
            }
            return tuple(
                address
                for address in addresses
                if len(address.split(".")) >= 3 and (address.split(".")[1], address.split(".")[2]) in needed
            )
    elif judgement.key == "dependence":
        document = _evidence_json(run_output, producers, "dependence_diagnostics.json")
        if isinstance(document, Mapping):
            return tuple(address for address in addresses if address.removeprefix("dependence.") in document)
    elif judgement.key == "frequency":
        document = _evidence_json(run_output, producers, "exceedance_fits.json")
        if isinstance(document, Mapping) and isinstance(document.get("fits"), list):
            needed_frequency: set[tuple[str, str]] = set()
            for fit in document["fits"]:
                statistic = fit.get("statistic") if isinstance(fit, Mapping) else None
                if isinstance(statistic, str) and "@" in statistic:
                    name, duration = statistic.split("@", 1)
                    needed_frequency.add((name, duration))
            return tuple(
                address
                for address in addresses
                if len(address.split(".")) >= 3 and (address.split(".")[1], address.split(".")[2]) in needed_frequency
            )
    return addresses


def review_cut(
    rule: RuleSpec,
    *,
    run_output: Path,
    run_start: RunStart,
    selection_document: Mapping[str, object] | None,
    table: tuple[RuleSpec, ...] | None = None,
) -> set[str]:
    """Return the rows the review cuts after `rule` has run, empty when every judgement at it is confirmed.

    Each judgement whose evidence row is `rule` is skipped when an automatic procedure chose it (`called`
    or `elected-not-called`), when none of its `used_by` rows is in the run's target list, or when the run
    holds no needed address for it. Otherwise every needed address of a choice in force must carry a stamp
    record whose sha256 matches the evidence the run has just built; a missing or different record for any
    address cuts that judgement's `used_by` rows and everything made from them. The evidence-making rows are
    exempt from their own judgement's cut.
    """
    rows = GRAPH if table is None else table
    judgements = [judgement for judgement in JUDGEMENTS if judgement_evidence_row(judgement, rows) == rule.name]
    if not judgements:
        return set()
    configuration = _event_definitions(run_start)
    targets = {target.split("/", 1)[0] for target in run_start.targets}
    names = {row.name for row in rows}
    producers = {output: row.name for row in rows for output in row.outputs}
    cut: set[str] = set()
    for judgement in judgements:
        if run_start.procedure_outcome.get(judgement.key, "interactive") in ("called", "elected-not-called"):
            continue
        if not (set(judgement.used_by) & targets & names):
            continue
        addresses = _judgement_addresses(judgement, configuration, selection_document)
        addresses = _needed_addresses(judgement, addresses, run_output, producers)
        if not addresses:
            continue
        digests = _evidence_digests(judgement, run_output, rows)
        confirmed = digests is not None and all(
            _address_confirms(selection_document, address, digests) for address in addresses
        )
        if not confirmed:
            cut |= _judgement_cut(judgement, rows)
    return cut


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
    review: Callable[[RuleSpec], set[str]] | None = None,
) -> tuple[str, ...]:
    """Return `targets` minus every target downstream of a checkpoint whose reader reports a lack.

    `table` is the tuple of rows to walk, `GRAPH` when it is `None`, so a test can pass a hand-built table
    and the same function serves the shipped graph. `lacks` answers, for one checkpoint row, the entries its
    reader returned. When `review` is given, the evidence rows of `JUDGEMENTS` are checkpoints as well, and
    `review(rule)` answers the rows an unconfirmed judgement at that evidence row cuts.

    The checkpoints are walked in table order with a cut set that starts empty. A checkpoint already in the
    cut set is skipped, because a row downstream of an earlier stop never runs. A checkpoint with no target
    outside the cut set among its potential cuts is skipped WITHOUT calling `lacks` or `review`: the engine
    runs a checkpoint whose output a kept target needs, and one no kept target lies below cannot strand
    anything, so asking its reader would only add a file read that cannot change the answer. For every other
    checkpoint `lacks` is called when a downstream row is kept, and a non-empty answer adds every row
    downstream of it to the cut set; `review` is called when its own potential cut holds a kept row and adds
    the rows it returns. The given targets whose rule directory is not in the cut set are returned in the
    order given, so the end-of-run record stays last and `method_attribution` is kept: its reads are computed,
    so no row reaches it as a downstream row. A table with no checkpoint row returns the targets unchanged.

    A row of the cut that the stop leaves its page is RETAINED and built: it declares at least one report item, its
    `selection_stage` is `none`, and no producer of any of its declared or transitive reads is in the cut, so every
    input it reads was built before the stop and it reads no ruling the stop is waiting for. This is the retained-row
    contract: a decision view whose evidence is complete at the stop still shows it, while a row that reads the
    ruling the run stopped for, or builds nothing a report shows, stays cut.
    """
    rows = GRAPH if table is None else table
    given = tuple(targets)
    cut: set[str] = set()
    reviewed: set[str] = set()
    review_potential = {} if review is None else _review_potential_cuts(rows)
    for rule in rows:
        if (not rule.checkpoint and rule.name not in review_potential) or rule.name in cut:
            continue
        downstream = {row.name for row in downstream_of(rule.name, table=rows)} if rule.checkpoint else set()
        review_rows = review_potential.get(rule.name, set())
        kept = {target.split("/", 1)[0] for target in given if target.split("/", 1)[0] not in cut}
        if not (downstream | review_rows) & kept:
            continue
        if downstream & kept and lacks(rule):
            cut |= downstream
        if review is not None and review_rows & kept:
            newer = review(rule)
            reviewed |= newer
            cut |= newer
    cut -= _retained(cut, rows) - reviewed
    return tuple(target for target in given if target.split("/", 1)[0] not in cut)
