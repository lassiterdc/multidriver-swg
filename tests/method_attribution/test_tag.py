"""Tests of the method tag and of the recording scope: what a tagged call records, where it records it, and what a tag costs.

The tag has to be free to use: a tagged function returns what its untagged twin returns, raises what it
raises, and leaves the generator it drew from in the same state, or an author weighing a tag against the
evidence it buys would be choosing between the citation section and the numbers. So the first arms compare
a tagged function with its twin. The rest are about the scope: nothing is recorded with no scope open, a
successful call is recorded and a failing one is not, a call on a thread the job started is recorded,
one scope is open at a time, and the handle keeps the identifiers the block held after the block ends.

The last two arms are the fingerprint's: a tag is a recording decorator, so it must not move a paired
function's fingerprint, and the divergence ledger's stored digests must be the same with the tag's name in
the strip list as without it.
"""

from __future__ import annotations

import ast
import textwrap
import threading

import numpy
import pytest

import multidriver_swg.method_attribution as package
from multidriver_swg.method_attribution import (
    RecordingScopeError,
    implements_method,
    recording_scope,
)
from multidriver_swg.method_attribution import tag as tag_module
from tests.correspondence import divergence, fingerprint

PAIRED = '''
@pair_side(pair="p", side="current")
def estimate(values, start=0):
    """Add the values to start."""
    result = start
    for value in values:
        result += value
    return result
'''
PAIRED_AND_TAGGED = PAIRED.replace(
    '@pair_side(pair="p", side="current")',
    '@pair_side(pair="p", side="current")\n@implements_method("gumbel-19-58")',
)


def _label(source: str) -> str:
    """The fingerprint label of the first function in `source`, parsed and never imported."""
    function = ast.parse(textwrap.dedent(source)).body[0]
    return fingerprint.label(fingerprint.canonical(fingerprint.for_fingerprint(function)))


def _twice(value: int) -> int:
    """An untagged function whose tagged twin is compared with it."""
    return value * 2


def _draw(rng: numpy.random.Generator) -> float:
    """An untagged draw whose tagged twin is compared with it."""
    return float(rng.normal())


def test_a_tagged_function_returns_and_raises_what_its_untagged_twin_does():
    """Property: a tagged function returns the same value, and raises the same exception, as its untagged twin.

    Class: every tagged call. Why: the tag exists to record a call and must not alter one, because a tag
    that changed a result would make the numbers depend on whether a method was cited. Killed by: a
    wrapper that returns a record of the call, or that swallows an exception. Second correct
    implementation: a `functools.wraps` wrapper built by hand rather than by `functools.wraps`.
    """
    tagged = implements_method("doubling")(_twice)

    assert tagged(21) == _twice(21) == 42

    def failing(divisor: int) -> float:
        """Divide by the divisor, so a zero divisor raises."""
        return 1 / divisor

    tagged_failing = implements_method("dividing")(failing)

    with pytest.raises(ZeroDivisionError) as tagged_raised:
        tagged_failing(0)
    with pytest.raises(ZeroDivisionError) as plain_raised:
        failing(0)
    assert str(tagged_raised.value) == str(plain_raised.value)


def test_a_tagged_draw_leaves_the_generator_in_the_same_state_as_its_twin():
    """Property: a tagged draw and an untagged draw from equally seeded generators leave equal state.

    Class: a stochastic tagged function. Why: the generator is the run's reproducibility, so a tag that
    consumed one extra draw, or reset the state, would make a tagged run's numbers differ from an
    untagged run's on the same seed. Killed by: a wrapper that calls the function twice, or that
    inspects the arguments. Second correct implementation: comparing the full bit-generator state rather
    than the drawn values alone.
    """
    tagged = implements_method("normal-draw")(_draw)
    tagged_rng = numpy.random.default_rng(20261129)
    plain_rng = numpy.random.default_rng(20261129)

    assert tagged(tagged_rng) == _draw(plain_rng)
    assert tagged_rng.bit_generator.state == plain_rng.bit_generator.state
    assert tagged(tagged_rng) == _draw(plain_rng)
    assert tagged_rng.bit_generator.state == plain_rng.bit_generator.state


def test_a_tagged_call_with_no_scope_open_records_nothing():
    """Property: a tagged call outside any scope records nothing, so the next scope opens empty.

    Class: every call a run makes outside a rule's body, and the first scope of a run. Why: a record that
    survived outside its scope would put a call in a later rule's entry file. Killed by: a module-level
    set appended to unconditionally.
    """
    tagged = implements_method("doubling")(_twice)
    tagged(2)

    with recording_scope() as scope:
        assert scope.identifiers() == ()


def test_a_successful_call_is_recorded_once_it_returns_and_a_failing_one_is_not():
    """Property: inside a scope the identifier appears when the call returns, and a call that raises records nothing.

    Class: the recording point. Why: a record written before the call would claim a method a run did not
    use when the call failed, and one written on entry would claim it for a body that never finished.
    Killed by: recording in the wrapper's entry, or in a `finally`. Second correct implementation:
    recording after a `try` whose `else` holds the record.
    """
    tagged = implements_method("doubling")(_twice)
    seen: list[tuple[str, ...]] = []

    def failing() -> None:
        """Raise before returning, so the scope must not record it."""
        raise ValueError("no")

    tagged_failing = implements_method("failing")(failing)

    with recording_scope() as scope:
        assert scope.identifiers() == ()
        tagged(3)
        seen.append(scope.identifiers())
        with pytest.raises(ValueError):
            tagged_failing()
        seen.append(scope.identifiers())

    assert seen == [("doubling",), ("doubling",)]


def test_a_tagged_call_on_a_started_thread_is_recorded_beside_the_same_thread_control():
    """Property: a tagged call on a thread started inside the scope is recorded, and so is one on this thread.

    Class: a job's worker thread, which an engine starts for its own work. Why: the scope has to reach a
    tagged call the job makes on a thread it started, or a run that overlaps work across threads would
    report fewer methods than it used. A context variable does not cross a thread, and a thread-local
    files the record where the reader does not look. Killed by: either of those two implementations.
    """
    tagged = implements_method("doubling")(_twice)
    with recording_scope() as scope:
        worker = threading.Thread(target=tagged, args=(4,))
        worker.start()
        worker.join()
        tagged(5)
        assert scope.identifiers() == ("doubling",)


def test_one_scope_at_a_time_is_opened_and_a_second_is_refused():
    """Property: opening a scope inside an open one raises `RecordingScopeError`, leaving the first open.

    Class: a nested open. Why: a nested scope would either hide the outer one's records or write them into
    a set the caller did not ask for, and a rule runner that opened two would file one body's evidence
    under another rule. Killed by: a counter of open scopes, which would admit the nesting.
    """
    with recording_scope() as outer:
        with pytest.raises(RecordingScopeError), recording_scope():
            pass
        implements_method("doubling")(_twice)(6)
        assert outer.identifiers() == ("doubling",)


@pytest.mark.parametrize("identifier", [3, None, ("a",), 2.5])
def test_an_identifier_that_is_not_a_string_is_refused_when_the_tag_is_applied(identifier: object):
    """Property: `implements_method` raises `TypeError` for an identifier that is not a string.

    Class: every value a hand-written tag could carry besides a string, refused at the line that wrote it
    rather than at the call. Killed by: a decorator that accepts the value and records it, or that raises
    a `ValueError`.
    """
    with pytest.raises(TypeError):
        implements_method(identifier)  # type: ignore[arg-type]


def test_the_identifiers_are_read_after_the_block_and_a_second_scope_starts_empty():
    """Property: `identifiers()` after the `with` block returns the block's identifiers, and the next scope starts empty.

    Class: the reader a rule body's caller is, which has the handle only after the block ends. Why: the
    rule runner writes the entry file after the body returns, so the handle must still answer then, and
    the set must not carry those identifiers into the next rule. Killed by: a handle that reads the
    cleared set, or a set that is not emptied at exit.
    """
    first = implements_method("first")(_twice)
    second = implements_method("second")(_twice)

    with recording_scope() as scope:
        second(1)
        first(2)

    assert scope.identifiers() == ("first", "second")
    with recording_scope() as later:
        assert later.identifiers() == ()


def test_a_function_carrying_two_tags_holds_both_and_keeps_its_name_and_docstring():
    """Property: `__method_entries__` holds every tag applied, and the wrapper keeps the function's name and docstring.

    Class: a function that implements more than one published method, and the reader that enumerates a
    module's tags without running it. Why: the attribute is the one statement of a function's tags, so
    the second tag must not replace the first. Killed by: assigning the attribute instead of appending.
    """
    tagged = implements_method("outer")(implements_method("inner")(_draw))

    assert tagged.__method_entries__ == ("inner", "outer")
    assert tagged.__name__ == _draw.__name__
    assert tagged.__doc__ == _draw.__doc__
    assert tag_module.METHOD_ENTRIES == "__method_entries__"


def test_the_tag_name_stays_in_its_module_and_is_not_re_exported():
    """Property: `TAG_NAME` names the exported decorator, and the constant itself is not re-exported.

    Class: the constant the source scan looks for, and the package surface. Why: the scan reads a decorator
    by its final name, so a constant that disagreed with the function name would make every tag invisible
    to it; and a package-level alias of the constant would invite a comparison against a name the package
    could change, which is why the register's constants stay in their module too. Killed by: a constant
    spelled differently from the decorator, or `TAG_NAME` listed in the package's `__all__`.
    """
    assert tag_module.TAG_NAME == "implements_method"
    assert implements_method.__name__ == tag_module.TAG_NAME
    assert package.implements_method is implements_method
    assert not hasattr(package, "TAG_NAME")


def test_a_tag_beneath_pair_side_leaves_the_fingerprint_unchanged_and_the_old_strip_list_moves_it(monkeypatch):
    """Property: a paired function fingerprints the same with and without `@implements_method`, and differently under the old strip list.

    Class: the fingerprint's strip list. Why: tagging a function as an implementation of a published
    method records a call and changes nothing the function computes, so a tag that moved the fingerprint
    would report every tagged paired function as changed when its code had not. The second arm is what
    proves the first is not passing because the decorator is not read at all. Killed by: a strip list
    without the tag's name, or a reader that drops every decorator.
    """
    assert _label(PAIRED_AND_TAGGED) == _label(PAIRED)

    monkeypatch.setattr(fingerprint, "RECORDING_DECORATORS", ("pair_side", "registers"))

    assert _label(PAIRED_AND_TAGGED) != _label(PAIRED)


def test_the_divergence_ledger_stored_digests_are_unchanged_by_the_tag():
    """Property: the divergence detector finds nothing, so no stored digest moved when the tag's name joined the strip list.

    Class: the ledger's pair and departure entries, which store fingerprints computed under the old strip
    list. Why: no function under `src` carries the tag yet, so recomputing every fingerprint with the new
    list must give the same labels the ledger stores; a difference would mean the list moved digests it
    had no business moving. Killed by: a strip list that also strips a decorator some function carries.
    """
    assert divergence.detect().findings == []
