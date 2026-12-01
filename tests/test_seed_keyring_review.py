"""Independent probes of the seed keyring, the five-key origin and the containing-form decoder choice.

NEW CAPABILITY: each test drives the public API from the specification's own values, not from
the implementation's helpers. Killed by a keyring that shares state between instances, records an
identifier before it is validated, lets an origin snapshot move after it is taken, gives the
decoder switch a default, or admits a malformed extensions entry.
"""

from __future__ import annotations

import hashlib
import inspect
import json
from pathlib import Path

import numpy
import pytest

import multidriver_swg.run_configuration as run_configuration
from multidriver_swg.run_configuration import (
    ImplementationIdentity,
    ProvenanceError,
    SeedOrigin,
    SeedOriginError,
    persist_identity,
    read_identity,
    seed_keyring,
    seeded_generator,
)

IDENTIFIER = "compound.rainfall_depth.genextreme.none"


def _digest(text: str) -> int:
    """The specified digest: the first four bytes of the SHA-256 of the text, read big-endian."""
    return int.from_bytes(hashlib.sha256(text.encode("utf-8")).digest()[:4], "big")


def _colliding_pair() -> tuple[str, str]:
    """Find two distinct texts whose digests are equal, by the birthday method."""
    seen: dict[int, str] = {}
    index = 0
    while True:
        text = f"id{index}"
        digest = _digest(text)
        if digest in seen:
            return seen[digest], text
        seen[digest] = text
        index += 1


def test_specified_values_hold_for_both_generators() -> None:
    """The pinned spawn key and draws of the specification hold for the object and the job generator."""
    keyring = seed_keyring(12345, "marginal_distribution_fitting", {})
    stream = keyring.object_generator(IDENTIFIER)
    assert tuple(stream.bit_generator.seed_seq.spawn_key) == (232121397, 1142124451, 3241842443)
    assert int(stream.integers(0, 2**31)) == 1813860960
    assert int(keyring.generator.integers(0, 2**31)) == 20723048
    assert int(seeded_generator(12345, "marginal_distribution_fitting", {})[0].integers(0, 2**31)) == 20723048


def test_keyrings_do_not_share_identifier_state() -> None:
    """The same identifier is admitted once per keyring, so a second job is not refused for the first's streams."""
    first = seed_keyring(1, "r", {})
    second = seed_keyring(1, "r", {})
    first.object_generator("a")
    second.object_generator("a")
    assert first.origin() == second.origin()


def test_object_stream_equals_the_stream_a_fresh_keyring_builds() -> None:
    """The object stream depends on seed, job key and identifier alone, not on construction order."""
    one = seed_keyring(9, "r", {"w": "1"})
    one.object_generator("x")
    late = one.object_generator("y")
    alone = seed_keyring(9, "r", {"w": "1"}).object_generator("y")
    assert list(late.integers(0, 1000, 5)) == list(alone.integers(0, 1000, 5))


def test_a_refused_identifier_leaves_no_trace_in_the_origin() -> None:
    """Invalid and repeated identifiers change neither the origin nor the ability to build later streams."""
    keyring = seed_keyring(1, "r", {})
    keyring.object_generator("a")
    before = keyring.origin()
    for bad in ("", None, 5, b"a", ["a"]):
        with pytest.raises(SeedOriginError):
            keyring.object_generator(bad)  # type: ignore[arg-type]
    with pytest.raises(SeedOriginError, match="'a'"):
        keyring.object_generator("a")
    assert keyring.origin() == before
    keyring.object_generator("b")
    assert [name for name, _ in keyring.origin().extensions] == ["a", "b"]


def test_an_origin_taken_earlier_does_not_move() -> None:
    """A snapshot keeps the extensions it was taken with after later object streams are built."""
    keyring = seed_keyring(1, "r", {})
    keyring.object_generator("a")
    early = keyring.origin()
    keyring.object_generator("b")
    assert early.extensions == (("a", _digest("a")),)
    assert isinstance(early.extensions, tuple)
    assert keyring.origin().extensions == (("a", _digest("a")), ("b", _digest("b")))


def test_colliding_digests_of_distinct_identifiers_are_admitted_and_read_back() -> None:
    """Two distinct identifiers with one digest are both built, both recorded, and both read back."""
    left, right = _colliding_pair()
    assert left != right
    assert _digest(left) == _digest(right)
    keyring = seed_keyring(4, "r", {})
    a = keyring.object_generator(left)
    b = keyring.object_generator(right)
    assert list(a.integers(0, 10**6, 3)) == list(b.integers(0, 10**6, 3))
    origin = keyring.origin()
    assert len(origin.extensions) == 2
    assert SeedOrigin.from_document(json.loads(json.dumps(origin.to_document())), "w", four_key_form=False) == origin


def test_the_job_inputs_are_validated_as_the_single_call_does() -> None:
    """The keyring refuses what `seeded_generator` refuses, with the same exception type."""
    cases = [
        (True, "r", {}),
        (-1, "r", {}),
        (1.5, "r", {}),
        (1, "", {}),
        (1, "r", {"a": 1}),
        (1, "r", {1: "a"}),
    ]
    for seed, rule, wildcards in cases:
        with pytest.raises(SeedOriginError):
            seeded_generator(seed, rule, wildcards)  # type: ignore[arg-type]
        with pytest.raises(SeedOriginError):
            seed_keyring(seed, rule, wildcards)  # type: ignore[arg-type]


def test_the_decoder_switch_is_a_required_keyword() -> None:
    """Omitting the containing form's choice is a call error, not a default decoder."""
    parameter = inspect.signature(SeedOrigin.from_document).parameters["four_key_form"]
    assert parameter.kind is inspect.Parameter.KEYWORD_ONLY
    assert parameter.default is inspect.Parameter.empty
    origin = seed_keyring(1, "r", {}).origin()
    with pytest.raises(TypeError):
        SeedOrigin.from_document(origin.to_document(), "w")  # type: ignore[call-arg]


def test_the_keyring_is_exported_from_the_package() -> None:
    """The keyring type and its constructor are importable from the package root and listed in `__all__`."""
    for name in ("SeedKeyring", "seed_keyring"):
        assert name in run_configuration.__all__
        assert hasattr(run_configuration, name)


@pytest.mark.parametrize(
    "entry",
    [
        {"identifier": "a"},
        {"digest": _digest("a")},
        {"identifier": "a", "digest": _digest("a"), "extra": 1},
        {"identifier": "", "digest": _digest("")},
        {"identifier": 7, "digest": 7},
        {"identifier": "a", "digest": True},
        {"identifier": "a", "digest": float(_digest("a"))},
        {"identifier": "a", "digest": str(_digest("a"))},
        {"identifier": "a", "digest": _digest("a") + 1},
        ["a", _digest("a")],
        "a",
        None,
    ],
)
def test_a_malformed_extensions_entry_is_refused_with_the_where_text(entry: object) -> None:
    """Each defective entry is refused under `SeedOriginError` carrying the caller's location text."""
    document = seed_keyring(1, "r", {}).origin().to_document()
    document["extensions"] = [entry]
    with pytest.raises(SeedOriginError) as raised:
        SeedOrigin.from_document(document, "WHERE-TEXT", four_key_form=False)
    assert "WHERE-TEXT" in str(raised.value)


@pytest.mark.parametrize("extensions", [None, {}, "ab", 3, ({"identifier": "a", "digest": _digest("a")},)])
def test_an_extensions_value_that_is_not_a_list_is_refused(extensions: object) -> None:
    """The fifth key is a list of entries; every other container or scalar is refused naming the key."""
    document = {**seed_keyring(1, "r", {}).origin().to_document(), "extensions": extensions}
    with pytest.raises(SeedOriginError, match="extensions"):
        SeedOrigin.from_document(document, "WHERE-TEXT", four_key_form=False)


def test_the_four_key_form_refuses_the_fifth_key_and_the_five_key_form_refuses_its_absence() -> None:
    """Each form refuses the other's document, naming the key, and the four-key form carries no extensions."""
    keyring = seed_keyring(1, "r", {})
    keyring.object_generator("a")
    five = keyring.origin().to_document()
    four = {key: value for key, value in five.items() if key != "extensions"}
    with pytest.raises(SeedOriginError, match="extensions"):
        SeedOrigin.from_document(five, "WHERE-TEXT", four_key_form=True)
    with pytest.raises(SeedOriginError, match="extensions"):
        SeedOrigin.from_document(four, "WHERE-TEXT", four_key_form=False)
    assert SeedOrigin.from_document(four, "w", four_key_form=True).extensions == ()


def test_an_identity_file_with_a_four_key_origin_or_a_repeated_identifier_is_refused(tmp_path: Path) -> None:
    """A current identity file is read through the five-key decoder, so a short or repeating origin is refused."""
    keyring = seed_keyring(2, "r", {})
    keyring.object_generator("a")
    path = tmp_path / "identity.json"
    persist_identity(path, ImplementationIdentity("s", "stub", "abc", ()), seed_origin=keyring.origin())
    document = json.loads(path.read_text())

    short = json.loads(json.dumps(document))
    del short["seed_origin"]["extensions"]
    path.write_text(json.dumps(short))
    with pytest.raises(ProvenanceError, match="extensions"):
        read_identity(path)

    repeated = json.loads(json.dumps(document))
    repeated["seed_origin"]["extensions"] = repeated["seed_origin"]["extensions"] * 2
    path.write_text(json.dumps(repeated))
    with pytest.raises(ProvenanceError, match="'a'"):
        read_identity(path)


def test_a_drawing_free_rule_still_persists_and_reads_a_null_origin(tmp_path: Path) -> None:
    """The new identity form still records `null` for a rule that draws nothing."""
    path = tmp_path / "identity.json"
    persist_identity(path, ImplementationIdentity("s", "stub", "abc", ()), seed_origin=None)
    assert read_identity(path).seed_origin is None


def test_extensions_do_not_change_the_job_stream() -> None:
    """Building object streams leaves the job generator's own draws as the single-call function gives them."""
    keyring = seed_keyring(77, "r", {"w": "1"})
    keyring.object_generator("a")
    keyring.object_generator("b")
    expected = seeded_generator(77, "r", {"w": "1"})[0]
    assert list(keyring.generator.integers(0, 10**6, 4)) == list(expected.integers(0, 10**6, 4))
    assert isinstance(keyring.generator, numpy.random.Generator)
