"""The run-start record: the one file an engine invocation declares what it is building and why.

An engine start is a fresh parse with no memory of the command that launched it, so the facts a parse
needs — which configuration this run belongs to, what it should build, whether a selection artifact
exists, and whether the judgement stage is present — are written once, by the step that prepares the run,
and read at every parse. This module owns that file's form and nothing else: it writes one JSON object,
reads it back validated, and refuses anything that is not the form, naming the field and the file.

The three commitments this module implements, in its own words:

    One file, one versioned object, eleven required fields: the version literal, the configuration path, the target list, the selection path or null, the judgement state, the compute-system tables the run was prepared with, the run's seed, the side selected for each pair, whether a system built at mixed toolkit commits is admitted, each decision's procedure outcome, and the known-issue report of the routes the run selected.

    The record is written by the run's preparation and READ by every engine parse, so a field the record omits is a fact the parse cannot recover.

    A record that does not parse as the form is refused naming the field, because the reader is a parse-time gate with no other channel to report what is wrong.

The surface is two functions and their record: `RunStart.write` writes the object, `read_run_start`
reads it back validated, and `RunStart` is the value both sides carry.

The refusal is `RunStartError` for every defect in the file, because every repair is one act by the same
person on one file: rewrite the flagged field. The graph-start gate catches it and re-raises the engine's
own error, so an engine started without a valid record exits non-zero before a job is scheduled.

The judgement state is one of four strings rather than a boolean, because the four states ask for
different work: `present` means the run has a complete recorded selection to consume, `marginals-selected`
means its document holds the marginal fits and no joint fit setting yet, so the run builds the rows that need
only the marginals and the judgement stage is kept for the joint fit, `kept-absent` means the run
holds no marginal selection — its document is absent, or present without marginal fits, even if it
holds frequency choices or pooling rulings, in which case its path is still recorded for a resumed run —
and the judgement stage is kept (so the run builds the smaller graph), and `delegated` means the configuration names a
procedure that would choose the models without a human. A boolean would collapse the last three, and the
step that computes the target list branches on the readiness the document holds.

The seed, the side selection and the compute-system tables are the run's three values that a rule body
reads at job time. They are copied from the configuration by the preparing step, so the values a run's jobs
see are the ones the run started with rather than whatever the configuration holds when a later parse reads
it. The compute-system tables are copied whole, as the one value the configuration itself returns, so a rule
that reads a run-level value for its system reads the value the run was prepared with rather than one
re-parsed from a file the operator may have edited since. The side selection is written as its two parts —
the run-wide side and the per-pair overrides — because that is the whole of what the selection is, and a
reader rebuilds the same selector from them.

Not established: that the paths the record holds exist, that the targets are the outputs of rules in the
table, or that the configuration it names is the one this machine is configured with. The record is a
statement by the preparer; the gate and the rules that read it check what they can, and the resolver
checks the estate.
"""

from __future__ import annotations

import json
from collections.abc import Mapping
from dataclasses import dataclass, field
from pathlib import Path, PurePath

from multidriver_swg.dispatch import SideSelection
from multidriver_swg.run_configuration.main_configuration import (
    ComputeSystemTables,
    MainConfigurationError,
    run_values_file,
)
from multidriver_swg.run_configuration.routes import KnownIssueReport

RUN_START_RULE = "run-start:4"

# The file name the engine's working directory holds. It is a constant because TWO parties state it: the
# step that prepares the run writes it, and every parse reads it, and a spelling that drifted between the
# two would make the gate refuse every run.
RUN_START_FILE = "run_start.json"

# The four judgement states, as strings. Ordered as the run's lifecycle meets them: a complete recorded
# selection is present, or only the marginal fits are selected, or it is absent and the judgement stage is
# kept, or the run delegates the choice.
JUDGEMENT_STATES = ("present", "marginals-selected", "kept-absent", "delegated")

# The three per-decision outcomes of a named automatic-selection procedure: no procedure was elected, a procedure
# was elected but not called, or the procedure was called and wrote its result.
PROCEDURE_OUTCOMES = ("interactive", "elected-not-called", "called")

# The side selection's own two parts, in the order its document states them. The tuple is that document's
# CLOSED key set: a key it does not name is refused, because a setting its writer believes is live while
# nothing reads it is the defect the closed set exists to make loud.
SIDE_SELECTION_FIELDS = ("default_side", "per_pair")

_FIELDS = (
    "format",
    "main_configuration",
    "targets",
    "selection",
    "judgement",
    "compute_system_tables",
    "seed",
    "side_selection",
    "allow_mixed_versions",
    "procedure_outcome",
    "known_issues",
    "stub_graph",
    "review",
)

# The fields a record may omit. A record written before `known_issues` existed was prepared when no route carried a
# known issue, so its absence states the empty report; a record written before `procedure_outcome` existed was
# prepared by a run with no procedure, so its absence states the interactive outcome; `stub_graph` and `review` are
# written only when true, and their absence states false. Every other absent field is refused.
_OPTIONAL_FIELDS = ("known_issues", "procedure_outcome", "stub_graph", "review")


class RunStartError(Exception):
    """A run-start record this module refuses: absent, unreadable, or outside the form.

    Deliberately NOT derived from `KeyError` or a parse error whose `__str__` quotes: the message is a
    parse-time gate's whole report, and it names the field and the file.
    """


@dataclass(frozen=True)
class RunStart:
    """One validated run-start record: what the run is, what it builds, and how it judges.

    - `main_configuration` — the ABSOLUTE path of the configuration this run reads. Absolute because the
      engine's working directory is the run output, so a relative path would resolve inside it and name a
      file the preparer never meant.
    - `targets` — the paths the run builds, relative to the engine's working directory. Non-empty: a run
      with no target builds nothing, and the target rule's input would be empty.
    - `selection` — the ABSOLUTE path of the run's recorded model selection, or `None` when the run has
      none. The absence is a state the target list branches on, so it is `None` rather than an empty string.
    - `judgement` — one of `JUDGEMENT_STATES`.
    - `compute_system_tables` — every compute-system table the run was prepared with, as the one
      `ComputeSystemTables` value the configuration returned. Required, and placed here rather than
      beside the seed, because the judgement state and the tables are the two facts that decide what the
      run builds; copied whole by the preparing step, so a job reads the run-level values of its system
      from the record rather than parsing the configuration file a second time, which is a read of a file
      the operator may have edited since preparation. The previous form, `run-start:3`, carries no such
      field, so the reader refuses that literal and a record missing the field alike.
    - `seed` — the run's one seed, the non-negative integer every drawing rule derives its generator
      from. Defaulted to zero because a record built in memory by a check that reads no draw names no
      seed, and zero is a seed in its own right rather than a hole; every record the preparing step
      WRITES carries the configuration's `seed`, whose own form has no default, and the reader refuses a
      file that omits the field, so no persisted record can arrive without one.
    - `side_selection` — the side selected for each pair, as the selector the end-of-run step builds the
      run's side record from. Defaulted to the selector that runs every pair's current side, which is
      what a configuration naming no toggle means, and rebuilt from that document's two parts by the
      reader.
    - `allow_mixed_versions` — whether the end-of-run step admits a system whose rules persisted unequal
      implementation identities, copied from the main configuration's `[version_stacking]` table by the
      pre-run step. Defaulted, so a record built without it is one that refuses mixed versions.
      The table's `rerun_rules` is deliberately not recorded: its one reader is the command, which reads
      the configuration at every invocation, so a copy here would be a second statement of one fact.
    - `procedure_outcome` — each decision a named automatic-selection procedure could choose, mapped to its
      outcome: `interactive` when no procedure was elected, `elected-not-called` when one was elected but not
      called, and `called` when the preparation called it and wrote its result. Written by the preparing step
      where its delegation decision is made; absent in an older record reads as empty, which every consumer
      treats as the interactive outcome.
    - `known_issues` — the consolidated `KnownIssueReport` of the routes the run selected, each named with its
      decision and known issues, built by the preparing step from the same entries it warned on. Last and
      defaulted to the empty report, which is what a record written before the field existed states, because no
      route then carried a known issue; the reader accepts the field's absence for that reason and for no other.
    - `review` — whether the run checks each judgement's evidence against the choice the apply command confirmed
      it on. Defaulted to false and written only when true, so a record for a run without review is unchanged;
      the workflow file reads it to render the evidence rows as checkpoints.

    Frozen, so a record a parse holds cannot be edited into one the preparer never wrote. The record is
    written WHOLE and never appended to, so a repeated write replaces the answer rather than accumulating
    two.

    Not established: that the named files exist, or that the targets belong to the graph. The record is
    the preparer's statement; the gate checks the checkout, and the engine checks the targets.
    """

    main_configuration: str
    targets: tuple[str, ...]
    selection: str | None
    judgement: str
    compute_system_tables: ComputeSystemTables
    seed: int = 0
    side_selection: SideSelection = field(default_factory=SideSelection)
    allow_mixed_versions: bool = False
    procedure_outcome: Mapping[str, str] = field(default_factory=dict)
    known_issues: KnownIssueReport = field(default_factory=lambda: KnownIssueReport(routes=()))
    stub_graph: bool = False
    review: bool = False

    def __post_init__(self) -> None:
        """Refuse a path that is not absolute as the field requires, a target that is not relative, a judgement state outside the four, a compute-system tables value that is not the tables type, a seed that is not a non-negative integer, a side selection that is not the selector type, and a non-boolean stub-graph or review flag."""
        _require_absolute_text("main_configuration", self.main_configuration)

        if not isinstance(self.targets, tuple) or not self.targets:
            raise RunStartError(
                f"field 'targets' is {self.targets!r}: it is a NON-EMPTY tuple of paths the run builds, "
                "because a run with no target has nothing for the engine's default target to depend on"
            )
        for index, target in enumerate(self.targets):
            if not isinstance(target, str) or not target.strip():
                raise RunStartError(
                    f"field 'targets' entry {index} is {target!r}: a target is the non-empty path of one "
                    "artifact, relative to the engine's working directory"
                )
            if PurePath(target).is_absolute():
                raise RunStartError(
                    f"field 'targets' entry {index} is {target!r}, which is absolute: a target is relative "
                    "to the engine's working directory, so an absolute path would name a location outside "
                    "the run it belongs to"
                )

        if self.selection is not None:
            _require_absolute_text("selection", self.selection)

        if self.judgement not in JUDGEMENT_STATES:
            raise RunStartError(
                f"field 'judgement' is {self.judgement!r}: the form names exactly "
                f"{', '.join(repr(state) for state in JUDGEMENT_STATES)}, because the target list branches "
                "on which of the three the run is in"
            )

        if not isinstance(self.compute_system_tables, ComputeSystemTables):
            raise RunStartError(
                f"field 'compute_system_tables' is {self.compute_system_tables!r}: it is the "
                "ComputeSystemTables value the configuration returned, because a job reads the run-level "
                "values of its system from the record and a record of another shape carries none"
            )

        if isinstance(self.seed, bool) or not isinstance(self.seed, int) or self.seed < 0:
            raise RunStartError(
                f"field 'seed' is {self.seed!r}: it is the run's one seed, a non-negative integer, because "
                "every drawing rule derives its generator from it and a stream built from anything else "
                "cannot be replayed"
            )

        if not isinstance(self.side_selection, SideSelection):
            raise RunStartError(
                f"field 'side_selection' is {self.side_selection!r}: it is the selector naming the side each "
                "pair runs, built from the run's run-wide side and its per-pair overrides"
            )

        if not isinstance(self.allow_mixed_versions, bool):
            raise RunStartError(
                f"field 'allow_mixed_versions' is {self.allow_mixed_versions!r}: it is true or false, because "
                "the end-of-run step either admits a system built at mixed toolkit commits or refuses it"
            )

        if not isinstance(self.procedure_outcome, Mapping):
            raise RunStartError(
                f"field 'procedure_outcome' is {self.procedure_outcome!r}: it maps each decision to one of "
                f"{', '.join(repr(outcome) for outcome in PROCEDURE_OUTCOMES)}"
            )
        for decision, outcome in self.procedure_outcome.items():
            if not isinstance(decision, str) or not decision.strip():
                raise RunStartError(
                    f"field 'procedure_outcome' carries the decision {decision!r}: a decision is named by non-empty text"
                )
            if outcome not in PROCEDURE_OUTCOMES:
                raise RunStartError(
                    f"field 'procedure_outcome' entry {decision!r} is {outcome!r}: a procedure outcome is one of "
                    f"{', '.join(repr(value) for value in PROCEDURE_OUTCOMES)}"
                )
        object.__setattr__(self, "procedure_outcome", dict(self.procedure_outcome))

        if not isinstance(self.known_issues, KnownIssueReport):
            raise RunStartError(
                f"field 'known_issues' is {self.known_issues!r}: it is the KnownIssueReport of the routes the run "
                "selected, because the record states which routes the run used and which of them were flawed"
            )

        if not isinstance(self.stub_graph, bool):
            raise RunStartError(
                f"field 'stub_graph' is {self.stub_graph!r}: it is true only for a stub-graph run, and false or "
                "absent for every other run"
            )

        if not isinstance(self.review, bool):
            raise RunStartError(
                f"field 'review' is {self.review!r}: it turns the review stop on or off, and is true or false "
                "or absent for false"
            )

    def to_document(self) -> dict[str, object]:
        """Return the record as the one JSON object the file carries, the version literal first."""
        document: dict[str, object] = {
            "format": RUN_START_RULE,
            "main_configuration": self.main_configuration,
            "targets": list(self.targets),
            "selection": self.selection,
            "judgement": self.judgement,
            "compute_system_tables": self.compute_system_tables.to_document(),
            "seed": self.seed,
            "side_selection": {
                "default_side": self.side_selection.default_side,
                "per_pair": dict(self.side_selection.per_pair),
            },
            "allow_mixed_versions": self.allow_mixed_versions,
            "procedure_outcome": dict(self.procedure_outcome),
            "known_issues": self.known_issues.to_document(),
        }
        if self.stub_graph:
            document["stub_graph"] = True
        if self.review:
            document["review"] = True
        return document

    def write(self, path: str | Path) -> None:
        """Write the record to `path` as the form's one JSON object, replacing whatever that file held.

        The parent directory is not created: the preparer writes this file into the run's output
        directory, which the same step resolves from the configuration, so a mistyped path must fail here
        rather than silently acquiring a directory tree.

        Deliberately NOT wrapped: an unwritable path. `Path.write_text` raises the operating system's
        error, which names the file, and there is no second fact a wrapper could add.
        """
        target = Path(path)
        target.write_text(json.dumps(self.to_document(), indent=2) + "\n", encoding="utf-8")


def read_run_start(path: str | Path) -> RunStart:
    """Read the record at `path` and return it validated, refusing every defect with the field and the file named.

    Every refusal below names the FILE, because the reader runs inside an engine parse where the only
    channel to the operator is an exception's text:

    - the file cannot be decoded as UTF-8, or is not valid JSON, or is not one JSON object;
    - a key the form does not name is present, or one of the nine required fields is absent — the closed key set is
      what makes a misspelled field loud instead of silently absent;
    - `format` is not the literal `RUN_START_RULE`;
    - `main_configuration` or `selection` is present but not absolute text, `targets` is not a non-empty
      array of relative paths, `judgement` is outside its four states, `compute_system_tables` is not a
      table of the compute-system tables the configuration returned, `seed` is not a non-negative integer,
      `side_selection` is not a table of its two parts or names a side the toolkit does not hold,
      `allow_mixed_versions` is not a boolean, `procedure_outcome` is not a table of decision outcomes,
      `known_issues` is not a known-issue report table, or `review` is not a boolean.

    A file that does not exist raises the operating system's error rather than this refusal, so a gate can
    distinguish "the preparer never wrote one" from "it wrote one this form refuses" without parsing a
    message.

    Deliberately NOT a `load` that defaults a missing field: every required field is a fact the parse needs, and a
    default would be a second, silent statement of the preparer's intent. The fields that may be absent —
    `known_issues`, `procedure_outcome`, `stub_graph` and `review` — read as the empty report, the interactive
    outcome and false, which is what a record written before each field existed states.
    """
    target = Path(path)

    try:
        text = target.read_text(encoding="utf-8")
    except UnicodeDecodeError as error:
        raise RunStartError(
            f"run-start record {target} is not UTF-8 text, so there is nothing to read: {error}"
        ) from error

    try:
        document = json.loads(text)
    except json.JSONDecodeError as error:
        raise RunStartError(
            f"run-start record {target} is not valid JSON, so there is nothing to read: {error}"
        ) from error

    if not isinstance(document, dict):
        raise RunStartError(
            f"run-start record {target} is {document!r}: the record is ONE JSON object carrying "
            f"{', '.join(repr(name) for name in _FIELDS)}, and a value of another shape names no run"
        )

    for key in document:
        if key not in _FIELDS:
            raise RunStartError(
                f"run-start record {target} carries the key {key!r}: the form is exactly "
                f"{', '.join(repr(name) for name in _FIELDS)}, so a key it does not name is a fact its writer "
                "believes the parse reads while nothing does"
            )
    for key in _FIELDS:
        if key not in document and key not in _OPTIONAL_FIELDS:
            raise RunStartError(
                f"run-start record {target} omits the field {key!r}: the form names exactly "
                f"{', '.join(repr(name) for name in _FIELDS)}, and a parse cannot recover a fact the "
                "preparer never stated"
            )

    if document["format"] != RUN_START_RULE:
        raise RunStartError(
            f"run-start record {target} field 'format' is {document['format']!r}: the file must declare "
            f"format = {RUN_START_RULE!r}, the version header that makes a later change to the record's "
            "fields loud rather than silently misread by an older parse"
        )

    raw_targets = document["targets"]
    if not isinstance(raw_targets, list):
        raise RunStartError(
            f"run-start record {target} field 'targets' is {raw_targets!r}: targets is an ARRAY of relative "
            "paths, one per artifact the run builds"
        )

    try:
        record = RunStart(
            main_configuration=document["main_configuration"],
            targets=tuple(raw_targets),
            selection=document["selection"],
            judgement=document["judgement"],
            compute_system_tables=_read_compute_system_tables(document["compute_system_tables"], target),
            seed=document["seed"],
            side_selection=_read_side_selection(document["side_selection"], target),
            allow_mixed_versions=document["allow_mixed_versions"],
            procedure_outcome=_read_procedure_outcome(document, target),
            known_issues=_read_known_issues(document, target),
            stub_graph=document.get("stub_graph", False),
            review=document.get("review", False),
        )
    except RunStartError as error:
        raise RunStartError(f"run-start record {target}: {error}") from error

    return record


def _read_procedure_outcome(document: Mapping[str, object], target: Path) -> Mapping[str, str]:
    """Return the procedure outcome table `document` names, the empty table when the record omits the field.

    A field present as something other than a table is refused naming the file and field; the table's entries
    are validated by `RunStart`, whose refusal the caller wraps with the same file and field.
    """
    if "procedure_outcome" not in document:
        return {}
    value = document["procedure_outcome"]
    if not isinstance(value, Mapping):
        raise RunStartError(
            f"run-start record {target} field 'procedure_outcome' is {value!r}: it is a table mapping each "
            "decision to one of "
            f"{', '.join(repr(outcome) for outcome in PROCEDURE_OUTCOMES)}"
        )
    return dict(value)  # type: ignore[return-value]


def _read_known_issues(document: Mapping[str, object], target: Path) -> KnownIssueReport:
    """Return the known-issue report `document` names, the empty report when the record omits the field.

    `KnownIssueReport.from_document` is the one reader of the report's shape; it receives the record's own
    `where` text, so a refusal names the record file and the field inside it. A field present as null is not an
    omission and is refused with the other values that are not a table.
    """
    if "known_issues" not in document:
        return KnownIssueReport(routes=())
    value = document["known_issues"]
    if not isinstance(value, Mapping):
        raise RunStartError(
            f"run-start record {target} field 'known_issues' is {value!r}: it is a table holding the routes the "
            "run selected, and a value of another kind carries none of them"
        )
    try:
        return KnownIssueReport.from_document(value, f"run-start record {target} field 'known_issues'")
    except ValueError as error:
        raise RunStartError(str(error)) from error


def _read_compute_system_tables(value: object, target: Path) -> ComputeSystemTables:
    """Return `value` as the compute-system tables it names, refusing a document outside their form.

    `ComputeSystemTables.from_document` is the one reader of the tables' shape, so the record does not
    restate the table names or their fields; it passes the record's own `where` text, so a refusal names
    the record file and the field inside it rather than the field alone. The kind check comes first
    because `from_document` walks the document's keys and an integer or a string has none to walk.
    """
    if not isinstance(value, Mapping):
        raise RunStartError(
            f"run-start record {target} field 'compute_system_tables' is {value!r}: it is a table holding the "
            "compute-system tables the run was prepared with, one entry per system, and a value of another "
            "kind carries none of them"
        )
    try:
        return ComputeSystemTables.from_document(value, f"run-start record {target}")
    except MainConfigurationError as error:
        raise RunStartError(str(error)) from error


def _read_side_selection(value: object, target: Path) -> SideSelection:
    """Return `value` as the selector it names, refusing anything outside that document's form.

    The document is the selector's two parts and nothing else: the run-wide side and the per-pair
    overrides. Both keys are required and no other key is named, because the selector's absent state is
    the pair `(current, {})` and a partially written table would leave a reader guessing which half the
    writer meant.
    """
    if not isinstance(value, Mapping):
        raise RunStartError(
            f"run-start record {target} field 'side_selection' is {value!r}: it is a table carrying "
            f"{', '.join(repr(name) for name in SIDE_SELECTION_FIELDS)}, one entry per part of the selector"
        )
    for key in value:
        if key not in SIDE_SELECTION_FIELDS:
            raise RunStartError(
                f"run-start record {target} field 'side_selection' carries the key {key!r}: the table is "
                f"exactly {', '.join(repr(name) for name in SIDE_SELECTION_FIELDS)}"
            )
    for key in SIDE_SELECTION_FIELDS:
        if key not in value:
            raise RunStartError(
                f"run-start record {target} field 'side_selection' omits {key!r}: the table is exactly "
                f"{', '.join(repr(name) for name in SIDE_SELECTION_FIELDS)}, and a reader cannot recover "
                "the half the preparer never stated"
            )

    overrides = value["per_pair"]
    if not isinstance(overrides, Mapping):
        raise RunStartError(
            f"run-start record {target} field 'side_selection.per_pair' is {overrides!r}: it is a table "
            "mapping a pair's identifier to the side this run calls for it"
        )
    try:
        return SideSelection(default_side=value["default_side"], per_pair=dict(overrides))
    except (TypeError, ValueError) as error:
        raise RunStartError(
            f"run-start record {target} field 'side_selection' is not a selection this toolkit reads: {error}"
        ) from error


def _require_absolute_text(field_name: str, value: object) -> None:
    """Refuse a value that is not non-empty absolute text, naming the field."""
    if not isinstance(value, str) or not value.strip():
        raise RunStartError(
            f"field {field_name!r} is {value!r}: it is the non-empty absolute path of a file this run reads"
        )
    if not PurePath(value).is_absolute():
        raise RunStartError(
            f"field {field_name!r} is {value!r}, which is not absolute: the engine's working directory is "
            "the run output, so a relative path would resolve inside it rather than naming the file the "
            "preparer meant"
        )


def run_values_path(record: RunStart) -> Path:
    """The file that states the tables of the run's configuration as written: a run entry's run definition."""
    return run_values_file(record.main_configuration)
