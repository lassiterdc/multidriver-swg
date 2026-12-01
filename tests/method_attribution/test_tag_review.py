"""Independent tests of the method tag and its recording scope, written against the design's criteria for the tag.

The arms ask what the tag's own tests leave open: a refused second scope leaving the first intact, a scope
that raised not staying open, two tags on one function and their order, a call under contention from many
threads, a late call after the scope closed, the tag's other spellings in the fingerprint, and the rule
that no function in `src` carries the tag at this chunk.
"""

from __future__ import annotations

import ast
import inspect
import sys
import textwrap
import threading
from pathlib import Path

import pytest

import multidriver_swg
import multidriver_swg.method_attribution as package
from multidriver_swg.method_attribution import (
    RecordingScopeError,
    implements_method,
    recording_scope,
)
from multidriver_swg.method_attribution import tag as tag_module
from tests.correspondence import fingerprint

SRC = Path(multidriver_swg.__file__).parent


def _label(source: str) -> str:
    """The fingerprint label of the first function of `source`, parsed and never imported."""
    function = ast.parse(textwrap.dedent(source)).body[0]
    return fingerprint.label(fingerprint.canonical(fingerprint.for_fingerprint(function)))


def test_the_constants_are_the_designs_literals():
    """Property: `TAG_NAME` is `implements_method` and the attribute is `__method_entries__` (DR-5)."""
    assert tag_module.TAG_NAME == "implements_method"
    assert tag_module.METHOD_ENTRIES == "__method_entries__"
    assert implements_method.__name__ == tag_module.TAG_NAME


def test_a_refused_second_scope_leaves_the_first_open_and_its_records_intact():
    """Property: the refusal of a nested scope changes nothing about the open one.

    Class: the refusal's side effects. Why: a refusal that closed the open scope, or emptied its set,
    would lose the records of the rule body that is still running. Killed by: a second scope whose
    exit path runs the first one's close.
    """

    @implements_method("a-work")
    def first() -> int:
        return 1

    @implements_method("b-work")
    def second() -> int:
        return 2

    with recording_scope() as outer:
        first()
        with pytest.raises(RecordingScopeError), recording_scope():
            pass
        second()
        assert outer.identifiers() == ("a-work", "b-work")
        with pytest.raises(RecordingScopeError), recording_scope():
            pass
    assert outer.identifiers() == ("a-work", "b-work")
    with recording_scope() as later:
        pass
    assert later.identifiers() == ()


def test_the_refusal_is_a_runtime_error_and_names_the_state():
    """Property: `RecordingScopeError` is a `RuntimeError`, and the message says a scope is already open."""
    assert issubclass(RecordingScopeError, RuntimeError)
    with recording_scope(), pytest.raises(RecordingScopeError, match="already open"), recording_scope():
        pass


def test_a_block_that_raises_closes_the_scope_and_keeps_its_snapshot():
    """Property: an exception out of the block propagates, the scope closes, and the handle keeps what it held."""

    @implements_method("a-work")
    def tagged() -> None:
        return None

    with pytest.raises(ZeroDivisionError), recording_scope() as handle:
        tagged()
        1 / 0  # noqa: B018
    assert handle.identifiers() == ("a-work",)
    with recording_scope() as again:
        assert again.identifiers() == ()


def test_a_call_after_the_scope_closed_records_nothing_and_does_not_reach_the_next_scope():
    """Property: a tagged call between two scopes is dropped, so a later scope starts empty and stays so."""

    @implements_method("a-work")
    def tagged() -> None:
        return None

    with recording_scope() as first:
        pass
    tagged()
    with recording_scope() as second:
        assert second.identifiers() == ()
    assert first.identifiers() == ()
    assert second.identifiers() == ()


def test_an_old_handle_keeps_its_snapshot_when_a_later_scope_records_something_else():
    """Property: a closed handle reads its own snapshot, not the live set of a later scope."""

    @implements_method("a-work")
    def one() -> None:
        return None

    @implements_method("b-work")
    def two() -> None:
        return None

    with recording_scope() as first:
        one()
    with recording_scope() as second:
        two()
        assert first.identifiers() == ("a-work",)
        assert second.identifiers() == ("b-work",)
    assert first.identifiers() == ("a-work",)
    assert second.identifiers() == ("b-work",)


def test_identifiers_are_sorted_unique_and_live_while_the_block_is_open():
    """Property: repeated and unordered calls give a sorted tuple with each identifier once, readable mid-block."""

    @implements_method("c-work")
    def c() -> None:
        return None

    @implements_method("a-work")
    def a() -> None:
        return None

    with recording_scope() as scope:
        assert scope.identifiers() == ()
        c()
        assert scope.identifiers() == ("c-work",)
        a()
        c()
        a()
        assert scope.identifiers() == ("a-work", "c-work")
        assert isinstance(scope.identifiers(), tuple)


def test_two_tags_hold_both_in_application_order_and_a_call_records_both():
    """Property: stacked tags give a tuple of both identifiers, and one call records each in an open scope."""

    @implements_method("b-work")
    @implements_method("a-work")
    def twice() -> str:
        return "ok"

    assert tag_module.METHOD_ENTRIES in vars(twice)
    assert twice.__method_entries__ == ("a-work", "b-work")  # type: ignore[attr-defined]
    with recording_scope() as scope:
        assert twice() == "ok"
    assert scope.identifiers() == ("a-work", "b-work")


def test_the_same_tag_twice_is_recorded_once_and_listed_twice():
    """Property: a function tagged twice with one identifier holds it twice and records it once."""

    @implements_method("a-work")
    @implements_method("a-work")
    def twice() -> None:
        return None

    assert twice.__method_entries__ == ("a-work", "a-work")  # type: ignore[attr-defined]
    with recording_scope() as scope:
        twice()
    assert scope.identifiers() == ("a-work",)


def test_the_wrapper_keeps_the_signature_and_the_wrapped_function():
    """Property: signature, defaults, name, module and `__wrapped__` of a tagged function are its original's."""

    def original(values, start=0, *, scale=1.0):
        """Docstring."""
        return start

    tagged = implements_method("a-work")(original)

    assert inspect.signature(tagged) == inspect.signature(original)
    assert tagged.__name__ == "original"
    assert tagged.__doc__ == "Docstring."
    assert tagged.__wrapped__ is original  # type: ignore[attr-defined]
    assert tagged([1], 2, scale=3.0) == 2


def test_a_tagged_method_binds_and_records():
    """Property: a tag on a method of a class works through the descriptor protocol and records on each call."""

    class Estimator:
        @implements_method("a-work")
        def fit(self, values):
            return sum(values) + self.offset

        offset = 10

    with recording_scope() as scope:
        assert Estimator().fit([1, 2]) == 13
    assert scope.identifiers() == ("a-work",)


def test_an_exception_reaches_the_caller_unchanged_and_records_nothing():
    """Property: the very exception object a tagged function raises reaches the caller, and nothing is recorded."""
    marker = ValueError("boom")

    @implements_method("a-work")
    def raises() -> None:
        raise marker

    with recording_scope() as scope, pytest.raises(ValueError) as caught:
        raises()
    assert caught.value is marker
    assert scope.identifiers() == ()


def test_a_function_that_calls_a_tagged_function_that_raises_and_catches_it_records_nothing():
    """Property: a caught failure records nothing, while a later success of the same function records it."""
    state = {"fail": True}

    @implements_method("a-work")
    def flaky() -> int:
        if state["fail"]:
            raise RuntimeError("no")
        return 1

    with recording_scope() as scope:
        with pytest.raises(RuntimeError):
            flaky()
        assert scope.identifiers() == ()
        state["fail"] = False
        flaky()
    assert scope.identifiers() == ("a-work",)


def test_many_threads_recording_at_once_lose_nothing():
    """Property: tagged calls from many started threads are all recorded, under contention.

    Class: the lock guarding the one set. Killed by: an unguarded set, or a scope that snapshots while a
    thread is still inside `add`.
    """
    names = [f"w-{index:02d}" for index in range(40)]
    functions = []
    for name in names:
        functions.append(implements_method(name)(lambda: None))
    barrier = threading.Barrier(len(functions))

    def run(function):
        barrier.wait()
        for _ in range(200):
            function()

    with recording_scope() as scope:
        threads = [threading.Thread(target=run, args=(function,)) for function in functions]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()
    assert scope.identifiers() == tuple(sorted(names))


def test_a_thread_started_before_the_scope_and_calling_inside_it_is_recorded():
    """Property: the scope is process-wide, so a thread started before it opened records into it."""
    tagged = implements_method("a-work")(lambda: None)
    go, done = threading.Event(), threading.Event()

    def run():
        go.wait()
        tagged()
        done.set()

    thread = threading.Thread(target=run)
    thread.start()
    with recording_scope() as scope:
        go.set()
        assert done.wait(5)
    thread.join()
    assert scope.identifiers() == ("a-work",)


def test_a_scope_opened_on_another_thread_while_one_is_open_is_refused():
    """Property: the one-open rule holds across threads, because the flag is process-wide."""
    outcome: list[object] = []

    def run():
        try:
            with recording_scope():
                outcome.append("opened")
        except RecordingScopeError as error:
            outcome.append(error)

    with recording_scope():
        thread = threading.Thread(target=run)
        thread.start()
        thread.join()
    assert len(outcome) == 1 and isinstance(outcome[0], RecordingScopeError)


@pytest.mark.parametrize("identifier", [None, 3, b"a-work", ("a-work",), ["a-work"], 1.5, object()])
def test_a_non_string_argument_is_a_type_error_at_application(identifier: object):
    """Property: any non-`str` argument raises `TypeError` when the decorator is called, before any function."""
    with pytest.raises(TypeError):
        implements_method(identifier)  # type: ignore[arg-type]


def test_a_bare_application_without_a_call_is_not_silently_accepted():
    """Property: `@implements_method` with no parentheses applies a function as the identifier and is refused."""

    def function() -> None:
        return None

    with pytest.raises(TypeError):
        implements_method(function)  # type: ignore[arg-type]


def test_a_generator_and_a_coroutine_function_are_not_refused_by_the_decorator():
    """Property: the refusal of these belongs to the precision check, so the decorator admits both."""

    @implements_method("a-work")
    def generator():
        yield 1

    @implements_method("b-work")
    async def coroutine():
        return 1

    assert list(generator()) == [1]
    assert inspect.iscoroutine(coroutine := coroutine()) and coroutine.close() is None


def test_the_recording_decorators_are_the_designs_literal_and_the_tag_is_in_them():
    """Property: `RECORDING_DECORATORS` equals the tuple DR-6 states."""
    assert fingerprint.RECORDING_DECORATORS == ("pair_side", "registers", "implements_method")


@pytest.mark.parametrize(
    "decorator",
    [
        '@implements_method("a-work")',
        '@implements_method("another-work")',
        '@tag.implements_method("a-work")',
        '@multidriver_swg.method_attribution.tag.implements_method("a-work")',
    ],
)
def test_every_spelling_and_argument_of_the_tag_leaves_the_fingerprint_unchanged(decorator: str):
    """Property: the strip list matches the tag by its final name, in any position among the recording decorators."""
    bare = "def f(x):\n    return x + 1\n"
    paired = '@pair_side(pair="p", side="current")\n' + bare
    assert _label(decorator + "\n" + bare) == _label(bare)
    assert _label('@pair_side(pair="p", side="current")\n' + decorator + "\n" + bare) == _label(paired)
    assert _label(decorator + '\n@pair_side(pair="p", side="current")\n' + bare) == _label(paired)


def test_an_async_function_fingerprint_is_unchanged_by_the_tag():
    """Property: the strip list applies to an `async def` as it does to a `def`."""
    bare = "async def f(x):\n    return x\n"

    assert _label('@implements_method("a-work")\n' + bare) == _label(bare)


def test_another_decorator_still_moves_the_fingerprint_beside_the_tag():
    """Property: only the recording decorators are stripped; a decorator that changes the call still shows."""
    bare = "def f(x):\n    return x\n"

    assert _label('@implements_method("a-work")\n@cache\n' + bare) != _label(bare)
    assert _label('@implements_method("a-work")\n@cache\n' + bare) == _label("@cache\n" + bare)


def test_no_function_in_src_carries_the_tag_at_this_chunk():
    """Property: nothing under `src` outside `tag.py` applies `implements_method`, so no stored digest moves."""
    carriers = []
    for path in SRC.rglob("*.py"):
        if path.name == "tag.py" and path.parent.name == "method_attribution":
            continue
        for node in ast.walk(ast.parse(path.read_text(encoding="utf-8"))):
            if isinstance(node, ast.FunctionDef | ast.AsyncFunctionDef):
                for decorator in node.decorator_list:
                    if fingerprint._decorator_name(decorator) == "implements_method":
                        carriers.append((path.name, node.name))
    assert carriers == []


def test_the_tag_module_imports_only_the_standard_library():
    """Property: `tag.py` imports nothing outside the standard library and imports no workflow package (DR-1)."""
    stdlib = set(sys.stdlib_module_names)
    tree = ast.parse(Path(tag_module.__file__).read_text(encoding="utf-8"))
    for node in ast.walk(tree):
        modules = (
            [alias.name for alias in node.names]
            if isinstance(node, ast.Import)
            else [node.module or ""]
            if isinstance(node, ast.ImportFrom) and node.level == 0
            else []
        )
        for module in modules:
            assert module.split(".")[0] in stdlib, module


def test_the_package_exports_the_tag_names_in_a_sorted_literal_all():
    """Property: `__all__` lists the decorator, the scope and its error, every name exists, and the list is sorted."""
    assert {"implements_method", "recording_scope", "RecordingScope", "RecordingScopeError"} <= set(package.__all__)
    assert all(hasattr(package, name) for name in package.__all__)
    assert package.__all__ == sorted(package.__all__)
    assert package.implements_method is tag_module.implements_method
    assert package.recording_scope is tag_module.recording_scope
