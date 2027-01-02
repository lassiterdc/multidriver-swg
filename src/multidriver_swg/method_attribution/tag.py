"""Record which published methods a run's code implemented, at the calls that implemented them.

A run's citation section has to name the published methods the code it ran drew on. Nothing about a
function's name or its module says which method that is, and a reader of the code cannot be relied on to
find every call site, so the statement is made once beside the function: `@implements_method("{entry}")`
tags a function as implementing the register entry whose identifier it carries. The tag changes nothing
the function computes. It wraps the function, calls it, and then records the identifier in the open
recording scope, so a tagged call is the evidence that the method was used by the run that made it.

The scope is ONE process-wide set, opened by whatever runs a rule's body and closed when the body
returns. A set rather than a context variable or a thread-local, because a job's engine starts threads of
its own and a tagged function that runs on one of them did implement the method: a context variable
would not travel to a thread the job started, and a thread-local would file the record where the scope's
reader never looks. One scope is open at a time, and opening a second inside the first is refused rather
than nested, because a nested scope would either hide the outer scope's records or write them into a set
the caller did not ask for.

When the scope closes, the handle it yielded takes a snapshot of the set and the set is emptied, so the
handle reports what the block held after the block has ended, and a scope opened afterwards starts empty.
That snapshot is what a rule runner writes as the rule's entry file: the body runs inside the block, and
the write happens after it.

The identifier is attached to the function as the tuple attribute `__method_entries__`, so a function
carrying two tags holds both and a reader can enumerate a module's tags without running anything. The
decorator refuses an argument that is not a string when it is applied, because a tag whose identifier is
not a name the register can hold is a defect at the line that writes it.

Not established here: that the identifier names a register entry, and that the tagged function is the one
that implements the method. Both are the precision check's work, which reads the tags from the source
without importing it. A tag on a generator or a coroutine function is not refused here either: a call of
such a function returns an object before its body runs, so this module would record it on construction,
which is why the check refuses a tag on either. Neither is a tag written through an alias, a
`functools.partial` or a `getattr` seen here at all: this module records calls, and the check reads source.
"""

from __future__ import annotations

import contextlib
import functools
import threading
from collections.abc import Callable, Iterable, Iterator
from typing import TypeVar, cast

TAG_NAME = "implements_method"
METHOD_ENTRIES = "__method_entries__"

_F = TypeVar("_F", bound=Callable[..., object])

# The identifiers the open scope holds, and whether one is open. Both are guarded by `_LOCK`, and both are
# module-level rather than contextual on purpose: a thread the job starts records into the open scope.
_RECORDED: set[str] = set()
_OPEN = False
_LOCK = threading.Lock()


class RecordingScopeError(RuntimeError):
    """A recording scope was opened while another one was already open.

    A `RuntimeError` rather than a `ValueError`, because nothing about the argument is wrong: the call is
    refused for the state the process is in, and the same call succeeds once the open block has ended.
    """


class RecordingScope:
    """The handle a `with recording_scope()` block yields: the identifiers recorded inside the block.

    `identifiers()` reads the live set for as long as the block is open, and the snapshot the block held
    when it closed afterwards, so a caller that keeps the handle can write the scope's record after the
    `with` statement has ended.
    """

    _at_exit: tuple[str, ...] | None = None

    def identifiers(self) -> tuple[str, ...]:
        """The identifiers recorded so far, sorted; after the block, the ones it held when it closed."""
        if self._at_exit is not None:
            return self._at_exit
        with _LOCK:
            return tuple(sorted(_RECORDED))


def implements_method(identifier: str) -> Callable[[_F], _F]:
    """Tag the decorated function as implementing the register's `identifier`; return a wrapper that records its calls.

    The identifier may be any string here. Whether the register holds it, and whether the identifier of an
    entry is the method the function implements, are the precision check's reading of the source and the
    resolution's reading of the run's records; neither is this decorator's question.
    """
    if not isinstance(identifier, str):
        raise TypeError(
            f"implements_method takes an identifier string, not {type(identifier).__name__}: "
            "a tag carrying anything else names no register entry"
        )

    def decorate(function: _F) -> _F:
        """Wrap `function` so that a call which returns records `identifier` in the open scope."""
        entries = (*getattr(function, METHOD_ENTRIES, ()), identifier)

        @functools.wraps(function)
        def recorded(*args: object, **kwargs: object) -> object:
            """Call the tagged function, record the identifier once it returns, and return what it returned."""
            result = function(*args, **kwargs)
            _record(identifier)
            return result

        setattr(recorded, METHOD_ENTRIES, entries)
        return cast(_F, recorded)

    return decorate


@contextlib.contextmanager
def recording_scope() -> Iterator[RecordingScope]:
    """Open the process-wide recording scope for the block, closing it to a snapshot when the block ends.

    A scope opened while one is open raises `RecordingScopeError` before anything is recorded. The block's
    snapshot is taken and the set emptied on the way out, whether the block returned or raised, so a caller
    that catches an exception from the block still reads the identifiers the block recorded.
    """
    global _OPEN
    with _LOCK:
        if _OPEN:
            raise RecordingScopeError(
                "a recording scope is already open: one scope at a time, and the open block owns the records"
            )
        _OPEN = True
    scope = RecordingScope()
    try:
        yield scope
    finally:
        scope._at_exit = _close()


def record_identifiers(identifiers: Iterable[str]) -> None:
    """Add each identifier to the open recording scope, as a tagged call records its own.

    A worker process cannot see the scope its parent holds, so a split row runs each unit in its own
    `recording_scope()` and hands the identifiers back; the parent records them here so the rule's
    entry file names the same methods whatever CPU count ran the units. Outside an open scope this
    records nothing, exactly as a tagged call made with no scope open does.
    """
    for identifier in identifiers:
        _record(identifier)


def forget_inherited_scope() -> None:
    """In a forked worker, drop the open scope and records copied from the parent, so the worker can open its own."""
    global _OPEN
    _RECORDED.clear()
    _OPEN = False


def _record(identifier: str) -> None:
    """Add `identifier` to the open scope; a call made with no scope open records nothing."""
    with _LOCK:
        if _OPEN:
            _RECORDED.add(identifier)


def _close() -> tuple[str, ...]:
    """Snapshot the set as the scope's identifiers, empty it, and mark the scope closed."""
    global _OPEN
    with _LOCK:
        recorded = tuple(sorted(_RECORDED))
        _RECORDED.clear()
        _OPEN = False
    return recorded
