"""Review checks of seed propagation, written against the seed decision's text and not the implementation's own tests.

Each check states one property of the approved criterion that the implementation's own test file reaches only through
the same derivation it asserts, and each is built so a different correct implementation passes it.
"""

from __future__ import annotations

import hashlib
import json
import os
import subprocess
import sys
from pathlib import Path

import numpy
import pytest

from multidriver_swg.run_configuration import SeedOrigin, SeedOriginError, seeded_generator


def _be4(text: str) -> int:
    """Four big-endian bytes of the SHA-256 of `text`, read through the hex digest rather than the bytes."""
    return int(hashlib.sha256(text.encode("utf-8")).hexdigest()[:8], 16)


def test_the_criterion_figures_hold_through_the_package_exports():
    """The criterion's pinned key, bit generator, run seed and first draw, read through the package export."""
    generator, origin = seeded_generator(12345, "fit_marginals", {})
    assert origin.spawn_key == (458101277, 1142124451)
    assert origin.bit_generator == "PCG64"
    assert origin.run_seed == 12345
    assert origin.wildcards == ()
    assert int(generator.integers(0, 2**31)) == 577876170


def test_the_generator_is_the_one_the_decision_constructs():
    """The returned generator draws what `default_rng(SeedSequence(seed, spawn_key=(k, i)))` draws, byte for byte."""
    generator, origin = seeded_generator(7, "rule_a", {"event": "3", "site": "x"})
    expected = numpy.random.default_rng(
        numpy.random.SeedSequence(7, spawn_key=(_be4("rule_a"), _be4('{"event":"3","site":"x"}')))
    )
    assert origin.spawn_key == (_be4("rule_a"), _be4('{"event":"3","site":"x"}'))
    assert generator.integers(0, 2**62, size=8).tolist() == expected.integers(0, 2**62, size=8).tolist()


def test_non_ascii_wildcards_are_serialized_by_the_decisions_literal_json_call():
    """The decision names `json.dumps(..., sort_keys=True, separators=(",", ":"))`, whose ASCII escaping is part of it."""
    _, origin = seeded_generator(1, "r", {"site": "caf\u00e9"})
    literal = json.dumps({"site": "caf\u00e9"}, sort_keys=True, separators=(",", ":"))
    assert origin.spawn_key[1] == _be4(literal)


def test_a_sequence_of_pairs_gives_the_same_stream_as_the_mapping():
    """`dict(wildcards)` admits a sequence of pairs, and the stream must not depend on which form carried them."""
    by_mapping, mapped = seeded_generator(5, "r", {"b": "2", "a": "1"})
    by_pairs, paired = seeded_generator(5, "r", [("a", "1"), ("b", "2")])
    assert mapped == paired
    assert by_mapping.integers(0, 2**31) == by_pairs.integers(0, 2**31)


def test_the_stream_replays_in_a_process_with_another_hash_salt():
    """Python's `hash()` is never used: two processes with different `PYTHONHASHSEED` derive one key."""
    source_root = str(Path(sys.modules["multidriver_swg"].__file__).resolve().parents[1])
    code = (
        "from multidriver_swg.run_configuration import seeded_generator\n"
        "g, o = seeded_generator(12345, 'fit_marginals', {'a': '1'})\n"
        "print(o.spawn_key, int(g.integers(0, 2**31)))\n"
    )
    outputs = set()
    for salt in ("1", "2", "random"):
        environment = {**os.environ, "PYTHONHASHSEED": salt, "PYTHONPATH": source_root}
        done = subprocess.run([sys.executable, "-c", code], env=environment, capture_output=True, text=True, check=True)
        outputs.add(done.stdout)
    assert len(outputs) == 1


def test_distinct_rules_with_equal_wildcards_draw_distinct_streams():
    """The rule key separates rules: the same seed and the same job values under two names give two streams."""
    first, first_origin = seeded_generator(9, "rule_one", {"a": "1"})
    second, second_origin = seeded_generator(9, "rule_two", {"a": "1"})
    assert first_origin.spawn_key[0] != second_origin.spawn_key[0]
    assert first_origin.spawn_key[1] == second_origin.spawn_key[1]
    assert first.integers(0, 2**62, size=4).tolist() != second.integers(0, 2**62, size=4).tolist()


def test_the_seed_changes_the_stream_and_leaves_the_key():
    """The run seed is the entropy and the key is the spawn key: another seed keeps the key and moves the draw."""
    first, first_origin = seeded_generator(1, "r", {})
    second, second_origin = seeded_generator(2, "r", {})
    assert first_origin.spawn_key == second_origin.spawn_key
    assert first.integers(0, 2**62, size=4).tolist() != second.integers(0, 2**62, size=4).tolist()


def test_a_seed_wider_than_sixty_four_bits_is_admitted():
    """`SeedSequence` takes any non-negative integer, and the criterion refuses only a negative or non-integer seed."""
    generator, origin = seeded_generator(2**100, "r", {})
    assert origin.run_seed == 2**100
    assert isinstance(generator, numpy.random.Generator)


@pytest.mark.parametrize("seed", [-1, True, False, 1.0, "1", None, numpy.int64(3)])
def test_a_seed_that_is_not_a_non_negative_python_integer_is_refused(seed):
    """The criterion refuses a negative, a boolean and a non-integer seed, each as the module's own error."""
    with pytest.raises(SeedOriginError):
        seeded_generator(seed, "r", {})


def test_zero_is_a_valid_seed():
    """The boundary of the refusal: zero is non-negative and is admitted."""
    _, origin = seeded_generator(0, "r", {})
    assert origin.run_seed == 0


def test_the_document_has_exactly_the_five_keys_with_json_native_values():
    """New origins write five keys and survive a JSON round trip unchanged."""
    _, origin = seeded_generator(12345, "fit_marginals", {"b": "2", "a": "1"})
    document = origin.to_document()
    assert sorted(document) == ["bit_generator", "extensions", "run_seed", "spawn_key", "wildcards"]
    assert json.loads(json.dumps(document)) == document
    assert (
        SeedOrigin.from_document(json.loads(json.dumps(document)), "stamp seeds.fit_marginals", four_key_form=False)
        == origin
    )


def test_the_parser_reads_a_spawn_key_given_as_an_array_or_a_tuple():
    """A JSON array and an in-memory tuple both name the key, and both read to the same origin."""
    base = {"run_seed": 1, "wildcards": {}, "bit_generator": "PCG64", "extensions": []}
    from_list = SeedOrigin.from_document({**base, "spawn_key": [3, 4]}, "w", four_key_form=False)
    from_tuple = SeedOrigin.from_document({**base, "spawn_key": (3, 4)}, "w", four_key_form=False)
    assert from_list == from_tuple
    assert from_list.spawn_key == (3, 4)


@pytest.mark.parametrize("spawn_key", [[1], [1, 2, 3], [], [1, True], [1, -1], [1, 2.0], "ab", None, {"0": 1, "1": 2}])
def test_a_spawn_key_that_is_not_two_non_negative_integers_is_refused(spawn_key):
    """`spawn_key` is a pair of non-negative integers; any other arity or kind is refused naming the key."""
    document = {"run_seed": 1, "spawn_key": spawn_key, "wildcards": {}, "bit_generator": "PCG64"}
    with pytest.raises(SeedOriginError) as raised:
        SeedOrigin.from_document(document, "WHERE-TEXT", four_key_form=True)
    assert "spawn_key" in str(raised.value)
    assert "WHERE-TEXT" in str(raised.value)


@pytest.mark.parametrize("wildcards", [{"a": 1}, {"a": None}, [["a", "1"]], "a=1", None])
def test_wildcards_that_are_not_an_object_of_text_are_refused(wildcards):
    """`wildcards` is an object of text to text; a pair list, a scalar or a non-text value is refused."""
    document = {"run_seed": 1, "spawn_key": [1, 2], "wildcards": wildcards, "bit_generator": "PCG64"}
    with pytest.raises(SeedOriginError) as raised:
        SeedOrigin.from_document(document, "WHERE-TEXT", four_key_form=True)
    assert "wildcards" in str(raised.value)
    assert "WHERE-TEXT" in str(raised.value)


@pytest.mark.parametrize("document", [[], [1], 3, "text", None, True])
def test_a_document_that_is_not_one_object_is_refused_with_its_where(document):
    """An array, a scalar and null each name no origin, and the refusal carries the caller's `where`."""
    with pytest.raises(SeedOriginError) as raised:
        SeedOrigin.from_document(document, "WHERE-TEXT", four_key_form=False)
    assert "WHERE-TEXT" in str(raised.value)


def test_an_extra_key_is_refused_even_when_every_required_key_is_valid():
    """An extra key is refused naming it, so a writer cannot add a field silently."""
    _, origin = seeded_generator(1, "r", {})
    document = {**origin.to_document(), "numpy_version": "2.4.6"}
    with pytest.raises(SeedOriginError) as raised:
        SeedOrigin.from_document(document, "WHERE-TEXT", four_key_form=False)
    assert "numpy_version" in str(raised.value)
    assert "WHERE-TEXT" in str(raised.value)


def test_the_parser_does_not_mutate_the_document_it_reads():
    """Reading is pure: the caller's document is the same object with the same content afterwards."""
    _, origin = seeded_generator(1, "r", {"b": "2", "a": "1"})
    document = origin.to_document()
    snapshot = json.loads(json.dumps(document))
    SeedOrigin.from_document(document, "w", four_key_form=False)
    assert document == snapshot


def test_wildcards_read_from_a_document_come_back_sorted():
    """The origin holds the wildcard values as sorted text pairs whatever order the object was written in."""
    document = {"run_seed": 1, "spawn_key": [1, 2], "wildcards": {"z": "1", "a": "2"}, "bit_generator": "PCG64"}
    assert SeedOrigin.from_document(document, "w", four_key_form=True).wildcards == (("a", "2"), ("z", "1"))


def test_an_origin_is_frozen():
    """An origin handed to a writer cannot be altered after the draw it describes."""
    _, origin = seeded_generator(1, "r", {})
    with pytest.raises(AttributeError):
        origin.run_seed = 2  # type: ignore[misc]
