"""Run one rule's body, then write the two files every rule's job leaves behind.

Both rendering branches of the workflow file call `run_rule`, so what surrounds a body is stated once and a
compute system's plan supplies only its computation. The order is fixed and it is the whole of the module:
look the body up by the rule's name, build the identity it will record, create the rule's directory, run the
body inside the recording scope, and — only once the body has returned — write the entry file and then the
identity.

The order carries two commitments. A body that raises writes NEITHER file, because a job that did not finish
produced no artifact a later rule may read, and a half-written record would let one be attributed to a body
that failed. And the entry file is written from the scope's SNAPSHOT, taken when the scope closed, so the
identifiers are the ones the body recorded while it ran and a tagged call outside the block is not among
them.

The identity's `code_version` is the running package's own commit, read once here rather than by each body,
so every artifact of a run names the same checkout and a body that never touches provenance still records
who produced it. `system` comes from the row the renderer bound into `params`, never from the loop variable
the workflow file is rendering with: a body runs when its job runs, which is after the rendering loop has
ended, so a body that read the loop's row would read the last row every time.

`package_versions` is the EMPTY tuple, which is the value a rule that declares no third-party distribution
records: no body this table registers imports a library outside the toolkit and the standard library, so the
empty set is a fact the record states rather than a value left out.

`seed_origin` is the `SeedOrigin` the body RETURNED, and `None` when it returned none. The return value is
how a drawing body reaches the writer at all: the runner owns the identity file (DR-10), so a body that drew
cannot call `persist_identity` itself and states its origin on the way out instead. A body that returns
anything other than a `SeedOrigin` or `None` is refused here, naming the rule, before either file is written:
a value no identity file can carry must not reach the writer. `seed_origin` is passed explicitly because the
persisted form takes it as a required keyword with no default, so a body that stopped drawing cannot go on
recording the stream it used to draw.

Beside the two records every job writes `{rule}/granted.json`: the CPU, memory and time the engine granted
the row, from the grant its job scope carries (and one CPU with no memory or time when a caller invokes the
runner outside a job). In the one-allocation mode the runner also starts the watcher that ends the row and
its workers when the row's time passes, and stops it once the body returns or raises.

Not established: that `rule_name` is a row of the graph, that `outputs` are that row's declared outputs, or
that `inputs` are files another row produced. The renderer binds all three from the row it renders, and a
hand-called runner is the caller's to get right.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from pathlib import Path

from multidriver_swg.method_attribution.entries import write_entries
from multidriver_swg.method_attribution.tag import recording_scope
from multidriver_swg.run_configuration.provenance import ImplementationIdentity, persist_identity
from multidriver_swg.run_configuration.revision_gate import running_revision
from multidriver_swg.run_configuration.seed_propagation import SeedOrigin
from multidriver_swg.workflow.graph import ENTRY_FILE, IDENTITY_FILE
from multidriver_swg.workflow.missing_computation import mark_rebuilt
from multidriver_swg.workflow.requests import (
    ALLOCATION_MODE,
    GrantedResources,
    current_grant,
    start_time_watch,
    stop_time_watch,
    write_granted,
)
from multidriver_swg.workflow.rule_bodies import RuleContext, body_for


def run_rule(
    rule_name: str,
    system: str,
    inputs: Iterable[str],
    outputs: Iterable[str],
    display: Mapping[str, str] | None = None,
) -> None:
    """Run `rule_name`'s body over `inputs` and `outputs`, then write its entry file and its identity.

    The body is looked up by name, so the table is the only place a rule's implementation is decided. The
    rule's directory is created before the body runs, because the entry file and the identity are not
    declared outputs and no engine step guarantees their directory. `display` is the mapping of the row's
    display decisions to their procedure outcomes, handed to the body as the context's `display` field.

    The body's return value is the `SeedOrigin` it drew from, or `None`; it is persisted as the identity
    file's `seed_origin`, and any other value is refused naming the rule before either file is written.
    """
    body = body_for(rule_name)
    identity = ImplementationIdentity(
        system=system,
        implementation=body.implementation,
        code_version=running_revision(),
        package_versions=(),
    )
    directory = Path(rule_name)
    directory.mkdir(parents=True, exist_ok=True)
    grant = current_grant()
    granted = GrantedResources(cpus=1) if grant is None else grant.resources
    write_granted(directory, granted)
    watcher = (
        start_time_watch(granted.time_minutes)
        if grant is not None and grant.mode == ALLOCATION_MODE and granted.time_minutes is not None
        else None
    )
    context = RuleContext(
        rule_name=rule_name,
        system=system,
        inputs=tuple(Path(item) for item in inputs),
        outputs=tuple(Path(item) for item in outputs),
        identity=identity,
        display={} if display is None else dict(display),
        cpus=granted.cpus,
    )
    try:
        with recording_scope() as scope:
            origin = body.run(context)
    finally:
        if watcher is not None:
            stop_time_watch(watcher)
    if origin is not None and not isinstance(origin, SeedOrigin):
        raise TypeError(
            f"{rule_name}: its body returned {origin!r}, and a body returns the SeedOrigin its stream was "
            "built from or None when it draws nothing; any other value is one no identity file can carry"
        )
    write_entries(directory / ENTRY_FILE, scope.identifiers())
    persist_identity(directory / IDENTITY_FILE, identity, seed_origin=origin)
    mark_rebuilt(rule_name, body.implementation)
