"""One name-to-body table for the run's rules, and the context a body is handed.

A rule's body is the part a compute system plans; everything around it — the identity the artifact
records, the recording scope, the entry file, the identity file — is the same for every rule and belongs to
the runner (DR-10). This module is the seam: `RULE_BODIES` is the one place a rule name resolves to the body
that implements it, `body_for` answers a name or the stub, and `RuleContext` is the value a body receives.

The table holds the licence row, whose body writes the stub outputs and then the licence document the run's
stop reads, and the attribution row. Every other row falls back to `STUB_BODY` — except a row the GRAPH
marks as a checkpoint, whose body writes its stub document too, because the reader it names is handed the
file that body leaves. That rule is derived from the row rather than listed here, so a second checkpoint
needs no second entry. A compute system's later plan replaces a stub by adding one entry here, and no other
module changes. `RuleBody.implementation` is the name the rule's identity records, which is why the stub's is
the literal `stub` and the licence's is too: a run of the graph says of every artifact that no compute system
produced it.

A body receives PATHS, not the engine's objects: `inputs` and `outputs` are the paths the engine handed the
rule, in the order it declared them, and `identity` is what the runner will persist beside those outputs.
A body writes its outputs and no record of its own; the runner writes the entry file and the identity after
the body returns, so a body that raises leaves neither.

A body that DRAWS returns the `SeedOrigin` `seeded_generator` handed it, and the runner persists it beside
the identity it also writes; every other body returns `None`, which is the record saying it drew nothing.
The return value is the one channel a body has for the origin, because the runner owns the write: a body
never calls `persist_identity` itself.

Not established: that a row's body does what the row's name says, or that a table entry's
`implementation` is a name any reader recognises. The table states which code runs for a name; what that
code computes is the owning system's plan.
"""

from __future__ import annotations

import functools
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path

import multidriver_swg
from multidriver_swg.method_attribution.resolution import attribute_run
from multidriver_swg.run_configuration.provenance import ImplementationIdentity
from multidriver_swg.run_configuration.seed_propagation import SeedOrigin
from multidriver_swg.workflow.graph import ENTRY_FILE, GraphLookupError, rule_named
from multidriver_swg.workflow.stubs import write_checkpoint_stub, write_stub_outputs

LICENCE_RULE = "observed_record_licence"
ATTRIBUTION_RULE = "method_attribution"


@dataclass(frozen=True)
class RuleContext:
    """What a rule's body is given: the rule, its owner, the paths it reads and writes, and the identity it will record.

    `rule_name` is also the directory the row's artifacts live under; `system` is the owning system the
    row states; `inputs` and `outputs` are the paths the engine handed the rule; `identity` is the
    implementation the runner built for it, so a body that needs to name its own producer does not derive
    one a second way.
    """

    rule_name: str
    system: str
    inputs: tuple[Path, ...]
    outputs: tuple[Path, ...]
    identity: ImplementationIdentity


@dataclass(frozen=True)
class RuleBody:
    """One rule's implementation: the name its identity records, and the callable that runs it.

    `run` returns the `SeedOrigin` the body drew from, or `None` for a body that draws nothing. The value
    travels back to the runner rather than to `persist_identity`, because the runner owns the identity file
    (DR-10): a body states what it drew, and the one writer records it.
    """

    implementation: str
    run: Callable[[RuleContext], SeedOrigin | None]


def checkpoint_body(context: RuleContext) -> None:
    """Write a checkpoint row's outputs empty and then its stub document over the first of them.

    The document is what the run's stop reads, so this body is the one exception to "a stub writes nothing
    but its declared outputs": it writes a real document, and the mapping it reads is `STUB_REQUIRED_ENTRIES`,
    keyed by this row's own name. Every checkpoint row gets it, because a row is a checkpoint exactly when it
    names a reader (the graph's own field), and a reader handed an empty file could not decide anything.
    """
    write_stub_outputs(context)
    write_checkpoint_stub(context.rule_name, context.outputs[0])


STUB_BODY = RuleBody("stub", write_stub_outputs)

#: The body a row runs when its own field says it is a checkpoint, whatever the table below holds for it.
CHECKPOINT_BODY = RuleBody("stub", checkpoint_body)

#: The rules whose body is not the stub. The licence row writes its document, and the attribution row renders
#: the run's citation record and section; a compute system's plan adds its own when it replaces its stub, and
#: `body_for` needs no edit for that. The attribution body is given the toolkit's own version here because the
#: subpackage it lives in may not import the package root, and this file may.
RULE_BODIES: dict[str, RuleBody] = {
    LICENCE_RULE: CHECKPOINT_BODY,
    ATTRIBUTION_RULE: RuleBody(
        "use-resolution",
        functools.partial(attribute_run, entry_file=ENTRY_FILE, toolkit_version=multidriver_swg.__version__),
    ),
}


def body_for(rule_name: str) -> RuleBody:
    """Return the body `rule_name` runs: the table's entry, the checkpoint body, or the stub.

    The table answers first, so a compute system that registers a body keeps it. A name the table does not
    hold is then asked of the graph, because whether a row writes a checkpoint document is the ROW's own
    fact — a row is a checkpoint exactly when it names a reader — and a second list of checkpoint names here
    would be a restatement that could disagree with the table.

    A miss is not a refusal: a name no row carries runs the stub, which is the one behaviour that keeps the
    graph whole — and `rule_named` in the graph module is what refuses a name no row carries.
    """
    body = RULE_BODIES.get(rule_name)
    if body is not None:
        return body
    try:
        row = rule_named(rule_name)
    except GraphLookupError:
        return STUB_BODY
    return CHECKPOINT_BODY if row.checkpoint else STUB_BODY
