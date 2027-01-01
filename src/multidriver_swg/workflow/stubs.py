"""The stub body: a rule that computes nothing, writes its declared outputs, and leaves its record to the runner.

The graph's rules exist so the run's shape is real before any system computes: the engine orders
them by their declared edges, each job produces its declared artifacts, and every job records which system
produced them. A stub is therefore not an empty body — it is the body that makes those facts true without
computing anything.

The RECORD is no longer this module's work. A rule's entry file and its implementation identity are written
by the runner after the body returns, for every body alike, so a compute system's plan inherits exactly what
a stub records and this module never learns which system owns the rule it is running for.

The identity the runner writes for a stub body is the one a rule that computes nothing declares. `system`
comes from the rule's `params`, never from the loop variable the workflow file is rendering with: a rendered
body runs when its job runs, which is after the rendering loop has finished, so a body that read the loop's
row would read the LAST row every time and every rule would claim the last system's identity. The
`implementation` is the literal `stub`, so a run of the graph says of every artifact that no compute system
produced it. `package_versions` is the EMPTY tuple: no third-party package produced the zero bytes a stub
writes, and the field's first populated value is written by the first compute system whose rule body replaces
the stub. An empty tuple is not a missing value — it is the record saying which packages the producer did
not use. The file's `seed_origin` is `None` for the same reason: a stub constructs no generator, so it
records that it drew nothing.

The declared output's CONTENT is deliberately empty: the stub computes nothing, and the artifact's
existence is what the graph orders on and what a later system's plan replaces. Writing a plausible payload
here would be an invented result that a reader could mistake for one.

The one exception is a checkpoint row: its body (`rule_bodies.licence_body`) writes the document the stop
reads, a `required_entries` list taken from `STUB_REQUIRED_ENTRIES` for that row, a mapping that is empty in
the shipped graph. A second, equally empty mapping, `STUB_DOCUMENTS`, lets a test stand a document in a stub
row's first output, for a later row that reads what the stub's producing system will one day write.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import TYPE_CHECKING

from multidriver_swg.workflow.graph import GraphLookupError, rule_named
from multidriver_swg.workflow.ruling_stop import REQUIRED_ENTRIES_KEY
from multidriver_swg.workflow.run_start import RUN_START_FILE, RunStartError, read_run_start

if TYPE_CHECKING:
    from multidriver_swg.workflow.rule_bodies import RuleContext


class StubBodyError(Exception):
    """The stub body was asked to run in a run whose start record does not admit the stub graph."""


def _require_stub_graph(rule_name: str, context: RuleContext | None = None) -> None:
    """Refuse to run the stub body unless a run-start record says `stub_graph = true`."""
    path = Path(RUN_START_FILE)
    if not path.is_file() and context is not None:
        for output in context.outputs:
            for parent in Path(output).resolve().parents:
                candidate = parent / RUN_START_FILE
                if candidate.is_file():
                    path = candidate
                    break
            if path.is_file():
                break
    try:
        record = read_run_start(path)
    except (OSError, RunStartError) as error:
        raise StubBodyError(
            f"row {rule_name!r}: the stub body refuses to run because the run-start record {path} cannot be read "
            f"or does not say stub_graph = true: {error}"
        ) from error
    if not record.stub_graph:
        raise StubBodyError(
            f"row {rule_name!r}: the stub body refuses to run because the run-start record {path} does not say "
            "stub_graph = true; only prepare_run(..., stub_graph=True) writes that"
        )


# The entries each stub checkpoint's document requires, keyed by the checkpoint row's name, as
# `"{event_class}.{statistic}"` strings. Only the licence row's checkpoint is a stub now: the fit row's body writes
# its own artifact and its reader reads that. Empty in the shipped graph, so the shipped graph never stops. A test
# or the cluster probe sets it in its own copy or process; no environment variable, configuration key or
# file is read by production code to change it.
STUB_REQUIRED_ENTRIES: dict[str, tuple[str, ...]] = {}

# The text a stub row leaves in its first declared output instead of nothing, keyed by the row's name. A row whose
# producer is still a stub writes no document, so a later row that reads a document of it — the fit row reads the
# assembled record the merge row will write — has nothing to read; a test sets this in its own copy to stand a
# record in for the producer. Empty in the shipped graph, so a shipped stub writes only empty files, and no
# environment variable, configuration key or file is read by production code to change it.
STUB_DOCUMENTS: dict[str, str] = {}


def _directory_indices(rule_name: str) -> dict[str, str]:
    """Return the directory outputs of `rule_name` and the entry page each report item names, or none outside the graph."""
    try:
        row = rule_named(rule_name)
    except GraphLookupError:
        return {}
    return {item.output: item.htmlindex for item in row.report_items if item.htmlindex is not None}


def write_stub_outputs(context: RuleContext) -> None:
    """Create each of the context's declared outputs empty, as the engine handed them.

    The paths are written exactly as given, because the engine already decided where they live. Their
    parent directory is created here so a body that writes an output needs no directory step of its own.
    A declared output its row reports as a directory item with an `htmlindex` is created as a directory
    holding an empty file of that name, because the engine's report opens the directory through that page.

    The identity the runner writes beside them records what a stub declares: the literal `stub` as its
    implementation, the EMPTY `package_versions` tuple, and a `seed_origin` of `None`, stated explicitly
    rather than left out, because the stub makes no draw and there is no stream a later run could replay.

    Not established: that the outputs belong to the row the context names, or that the row is in the graph.
    The renderer binds them from the row, and a hand-called stub is the caller's to get right.
    """
    indices = _directory_indices(context.rule_name)
    for output in context.outputs:
        path = Path(output)
        path.parent.mkdir(parents=True, exist_ok=True)
        htmlindex = indices.get(path.name)
        if htmlindex is not None:
            path.mkdir(parents=True, exist_ok=True)
            (path / htmlindex).write_bytes(b"")
        else:
            path.write_bytes(b"")
    stated = STUB_DOCUMENTS.get(context.rule_name)
    if stated is not None:
        Path(context.outputs[0]).write_text(stated, encoding="utf-8")


def run_stub_body(context: RuleContext) -> None:
    """Run the stub body: refuse unless the run-start record admits the stub graph, then write the empty outputs."""
    _require_stub_graph(context.rule_name, context)
    write_stub_outputs(context)


def write_checkpoint_stub(rule_name: str, path: str | Path) -> None:
    """Write the stub checkpoint's document at `path`: the entries `STUB_REQUIRED_ENTRIES` names for `rule_name`.

    The mapping is read when this function runs, so a test or a probe that sets it before the engine parses
    and runs the workflow file changes what the checkpoint writes, and the shipped mapping is empty. A row
    the mapping does not name requires nothing, which is written as an empty list rather than left out: the
    document's one key is always present, so its reader never has to decide what an absent list means. The
    write replaces the empty file the stub body created for the checkpoint's declared output.
    """
    document = {REQUIRED_ENTRIES_KEY: list(STUB_REQUIRED_ENTRIES.get(rule_name, ()))}
    Path(path).write_text(json.dumps(document), encoding="utf-8")
