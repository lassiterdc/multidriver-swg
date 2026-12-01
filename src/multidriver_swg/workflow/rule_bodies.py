"""One name-to-body table for the run's rules, and the context a body is handed.

A rule's body is the part a compute system plans; everything around it — the identity the artifact
records, the recording scope, the entry file, the identity file — is the same for every rule and belongs to
the runner (DR-10). This module is the seam: `RULE_BODIES` is the one place a rule name resolves to the body
that implements it, `body_for` answers a name or the stub, and `RuleContext` is the value a body receives.

The table holds ONE entry today, the licence row, whose body writes the stub outputs and then the licence
document the run's stop reads. Every other row falls back to `STUB_BODY`, so the graph runs end to end
before any system computes: a compute system's later plan replaces a stub by adding one entry here, and no
other module changes. `RuleBody.implementation` is the name the rule's identity records, which is why the
stub's is the literal `stub` and the licence's is too: a run of the graph says of every artifact that no
compute system produced it.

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
from multidriver_swg.workflow.graph import ENTRY_FILE
from multidriver_swg.workflow.stubs import write_licence_stub, write_stub_outputs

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


def licence_body(context: RuleContext) -> None:
    """Write the licence row's outputs empty and then the licence document over the first of them.

    The document is what the run's stop reads, so this body is the one exception to "a stub writes nothing
    but its declared outputs": it writes a real document, and the constant it reads is the stub's own.
    """
    write_stub_outputs(context)
    write_licence_stub(context.outputs[0])


STUB_BODY = RuleBody("stub", write_stub_outputs)

#: The rules whose body is not the stub. The licence row writes its document, and the attribution row renders
#: the run's citation record and section; a compute system's plan adds its own when it replaces its stub, and
#: `body_for` needs no edit for that. The attribution body is given the toolkit's own version here because the
#: subpackage it lives in may not import the package root, and this file may.
RULE_BODIES: dict[str, RuleBody] = {
    LICENCE_RULE: RuleBody("stub", licence_body),
    ATTRIBUTION_RULE: RuleBody(
        "use-resolution",
        functools.partial(attribute_run, entry_file=ENTRY_FILE, toolkit_version=multidriver_swg.__version__),
    ),
}


def body_for(rule_name: str) -> RuleBody:
    """Return the body named `rule_name`, or `STUB_BODY` when the table holds no entry for it.

    A miss is not a refusal: every row of the shipped graph is a stub, and a table that refused an
    unlisted name would refuse the run before any system had a body to add. A misspelled name therefore
    runs the stub, which is the one behaviour that keeps the graph whole — and `rule_named` in the graph
    module is what refuses a name no row carries.
    """
    return RULE_BODIES.get(rule_name, STUB_BODY)
