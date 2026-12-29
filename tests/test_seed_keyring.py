"""Guard job/object streams and the origin forms that preserve their replay information.

NEW CAPABILITY: these public inputs exercise stream derivation, identifier reuse and containing-form
selection. Killed by dropping the third key, defaulting extensions, accepting repeated identifiers,
or reading five-key origins inside an older stamp. A second correct implementation using a separate
identifier set and ordered extension list passes the same assertions. The AST fitness function reads
calls rather than spelling, so whitespace and strings cannot reverse its verdict.

These tests guard seed_propagation, provenance and exercised_set beyond this build's lifetime.
"""

from __future__ import annotations

import ast
import hashlib
import json
from pathlib import Path

import numpy
import pytest

from multidriver_swg.run_configuration import (
    ImplementationIdentity,
    ProvenanceError,
    SeedOrigin,
    SeedOriginError,
    SelectionArtifact,
    SelectionArtifactError,
    capture,
    persist_identity,
    read_identity,
    seed_keyring,
    seeded_generator,
)
from multidriver_swg.side_record import SideRecord
from multidriver_swg.workflow.exercised_set import ExercisedSetError, read_provenance, write_provenance


def _digest(text: str) -> int:
    """Derive the public digest definition independently through hexadecimal text."""
    return int(hashlib.sha256(text.encode()).hexdigest()[:8], 16)


def test_pinned_job_and_object_streams() -> None:
    """Object streams add their identifier key without advancing the job stream.

    Killed by omitting the object key or drawing from the job generator; another implementation
    constructing the sequence lazily still passes because only stream values are observed.
    """
    keyring = seed_keyring(12345, "marginal_distribution_fitting", {})
    generator = keyring.object_generator("compound.rainfall_depth.genextreme.none")
    assert generator.bit_generator.seed_seq.spawn_key == (232121397, 1142124451, 3241842443)
    assert int(generator.integers(0, 2**31)) == 1813860960
    assert int(keyring.generator.integers(0, 2**31)) == 20723048
    job, origin = seeded_generator(12345, "marginal_distribution_fitting", {})
    assert int(job.integers(0, 2**31)) == 20723048
    assert origin.extensions == ()


@pytest.mark.parametrize("seed,rule,wildcards", [(0, "r", {}), (91, "other", {"z": "2", "a": "1"})])
def test_object_streams_replay_the_three_key_derivation(seed: int, rule: str, wildcards: dict[str, str]) -> None:
    """Different jobs replay independent object streams, not a special case of the pinned fixture.

    Killed by hard-coded keys or using identifier insertion position as the third key. A correct
    implementation caching the immutable job origin instead of its fields also passes.
    """
    keyring = seed_keyring(seed, rule, wildcards)
    for identifier in ("a", "b"):
        expected = numpy.random.default_rng(
            numpy.random.SeedSequence(seed, spawn_key=(*keyring.origin().spawn_key, _digest(identifier)))
        )
        actual = keyring.object_generator(identifier)
        assert actual.integers(0, 2**31, size=8).tolist() == expected.integers(0, 2**31, size=8).tolist()
    assert keyring.origin().extensions == (("a", _digest("a")), ("b", _digest("b")))


def test_object_seed_is_the_first_uint32_of_the_object_sequence_and_recorded_as_an_extension() -> None:
    """`object_seed` returns the first uint32 of the object's seed sequence and records its extension.

    Killed by deriving the seed from a global stream, returning the identifier digest itself, or
    omitting the identifier from `origin().extensions`.
    """
    seed, rule, wildcards, identifier = 12345, "marginal_distribution_fitting", {}, "pair:17"
    keyring = seed_keyring(seed, rule, wildcards)
    job_key = keyring.origin().spawn_key
    expected = int(numpy.random.SeedSequence(seed, spawn_key=(*job_key, _digest(identifier))).generate_state(1)[0])

    actual = keyring.object_seed(identifier)

    assert type(actual) is int
    assert actual == expected
    assert keyring.origin().extensions == ((identifier, _digest(identifier)),)


def test_object_seed_depends_only_on_the_job_and_identifier() -> None:
    """The seed is fixed by the seed, rule, wildcards and identifier, not by keyring history or order.

    Killed by drawing from the job generator, using identifier insertion order, or sharing state
    between keyrings.
    """
    first = seed_keyring(9, "r", {"w": "1"})
    first.object_seed("earlier")
    same_job = seed_keyring(9, "r", {"w": "1"})
    other_seed = seed_keyring(10, "r", {"w": "1"})
    other_wildcards = seed_keyring(9, "r", {"w": "2"})
    other_rule = seed_keyring(9, "other", {"w": "1"})

    wanted = first.object_seed("wanted")
    assert wanted == same_job.object_seed("wanted")
    assert wanted != other_seed.object_seed("wanted")
    assert wanted != other_wildcards.object_seed("wanted")
    assert wanted != other_rule.object_seed("wanted")
    assert wanted != seed_keyring(9, "r", {"w": "1"}).object_seed("different")


def test_object_seed_refuses_repeated_and_invalid_identifiers_without_a_trace() -> None:
    """A repeated or invalid identifier is refused and leaves the origin and later identifiers unchanged.

    Killed by recording the identifier before validating it, admitting a repeat, or accepting
    non-text identifiers.
    """
    keyring = seed_keyring(7, "r", {})
    before = keyring.origin()
    for bad in ("", None, 3, False):
        with pytest.raises(SeedOriginError, match="identifier"):
            keyring.object_seed(bad)  # type: ignore[arg-type]
    assert keyring.origin() == before

    keyring.object_seed("a")
    recorded = keyring.origin()
    with pytest.raises(SeedOriginError, match="'a'"):
        keyring.object_seed("a")
    assert keyring.origin() == recorded
    keyring.object_seed("b")
    assert keyring.origin().extensions == (("a", _digest("a")), ("b", _digest("b")))


def test_repeat_refusal_and_origin_snapshot() -> None:
    """An origin snapshot stays frozen as later identifiers are recorded; repeats name their text.

    Killed by a mutable extension list or silent reuse. A separate seen-set implementation passes.
    """
    keyring = seed_keyring(7, "r", {})
    before = keyring.origin()
    keyring.object_generator("a")
    keyring.object_generator("b")
    assert before.extensions == ()
    assert keyring.origin().extensions == (("a", _digest("a")), ("b", _digest("b")))
    with pytest.raises(SeedOriginError, match="a"):
        keyring.object_generator("a")
    assert seed_keyring(7, "r", {}).object_generator("a") is not None


@pytest.mark.parametrize("identifier", ["", None, 3, False])
def test_invalid_identifiers_are_refused(identifier) -> None:
    """Non-empty text is required; whitespace text is still text, not silently normalized.

    Killed by accepting empty/non-text identifiers or trimming text. Any equivalent validation passes.
    """
    keyring = seed_keyring(1, "r", {})
    with pytest.raises(SeedOriginError, match="identifier"):
        keyring.object_generator(identifier)
    keyring.object_generator(" ")
    assert keyring.origin().extensions == ((" ", _digest(" ")),)


def test_distinct_identifiers_with_colliding_digests_are_admitted() -> None:
    """Real digest collisions must not be mistaken for repeat identifier text.

    Killed by indexing the seen collection by digest. A list checked by identifier still passes.
    """
    # These identifiers have the same first four SHA-256 bytes; no implementation helper is patched.
    identifiers = ("collision-55045", "collision-70885")
    assert identifiers[0] != identifiers[1]
    assert _digest(identifiers[0]) == _digest(identifiers[1])
    keyring = seed_keyring(2, "r", {})
    streams = [keyring.object_generator(identifier) for identifier in identifiers]
    assert keyring.origin().extensions == tuple((identifier, _digest(identifier)) for identifier in identifiers)
    assert streams[0].integers(0, 2**31, size=4).tolist() == streams[1].integers(0, 2**31, size=4).tolist()
    assert (
        SeedOrigin.from_document(keyring.origin().to_document(), "collision", four_key_form=False) == keyring.origin()
    )


def test_origin_decoder_is_selected_by_the_containing_form() -> None:
    """Five-key documents round-trip only with the new decoder, and four-key ones only with the old.

    Killed by inferring the form from the key count or defaulting the required keyword. A schema-driven
    implementation with two closed key sets passes the same assertions.
    """
    keyring = seed_keyring(9, "r", {})
    keyring.object_generator("a")
    origin = keyring.origin()
    document = origin.to_document()
    assert SeedOrigin.from_document(document, "LOCATION", four_key_form=False) == origin
    old = {key: value for key, value in document.items() if key != "extensions"}
    assert SeedOrigin.from_document(old, "LOCATION", four_key_form=True).extensions == ()
    for value, old_form in ((document, True), (old, False)):
        with pytest.raises(SeedOriginError, match="LOCATION.*extensions"):
            SeedOrigin.from_document(value, "LOCATION", four_key_form=old_form)
    with pytest.raises(TypeError):
        SeedOrigin.from_document(document, "LOCATION")


@pytest.mark.parametrize(
    "extensions",
    [
        None,
        {},
        [1],
        [{}],
        [{"identifier": "", "digest": 0}],
        [{"identifier": "a", "digest": True}],
        [{"identifier": "a", "digest": _digest("a") + 1}],
        [{"identifier": "a", "digest": _digest("a"), "extra": 1}],
        [{"identifier": "a", "digest": _digest("a")}] * 2,
    ],
)
def test_malformed_extensions_name_the_key_and_location(extensions) -> None:
    """Malformed or repeated entries are refused without weakening the valid empty/populated cases.

    Killed by type-only checks, digest coercion or duplicate acceptance. Independent schema validation
    passes because the assertions inspect the public refusal and round-trip, not internal calls.
    """
    document = seeded_generator(1, "r", {})[1].to_document()
    with pytest.raises(SeedOriginError, match="LOCATION.*extensions"):
        SeedOrigin.from_document({**document, "extensions": extensions}, "LOCATION", four_key_form=False)
    assert SeedOrigin.from_document(document, "LOCATION", four_key_form=False).extensions == ()


def test_identity_and_provenance_require_new_origins_and_name_old_form_repairs(tmp_path: Path) -> None:
    """Containing-form versions prevent old files losing object-stream information silently.

    Killed by accepting old versions or selecting the four-key decoder for a current file. A reader
    checking versions before keys rather than after keys still passes on these complete documents.
    """
    keyring = seed_keyring(3, "r", {})
    keyring.object_generator("a")
    origin = keyring.origin()
    identity = ImplementationIdentity("s", "current", "abc", ())
    path = tmp_path / "identity.json"
    persist_identity(path, identity, seed_origin=origin)
    assert read_identity(path).seed_origin == origin
    current = json.loads(path.read_text())
    assert current["format"] == "implementation-identity:3"
    for version in ("implementation-identity:1", "implementation-identity:2"):
        path.write_text(json.dumps({**current, "format": version}))
        with pytest.raises(ProvenanceError, match="version_stacking.rerun_rules") as refused:
            read_identity(path)
        assert version in str(refused.value)
    del current["seed_origin"]["extensions"]
    path.write_text(json.dumps(current))
    with pytest.raises(ProvenanceError, match="extensions"):
        read_identity(path)

    record = capture({}, {"r": origin}, {"s": identity})
    write_provenance(path, record, exercised=["s"], invocations=["r"], side_record=SideRecord({}))
    document = read_provenance(path)
    assert document["format"] == "end-of-run-provenance:4"
    assert document["seeds"] == {"r": origin.to_document()}
    path.write_text(json.dumps({**document, "format": "end-of-run-provenance:3"}))
    with pytest.raises(ExercisedSetError, match="end-of-run step") as refused:
        read_provenance(path)
    assert "end-of-run-provenance:3" in str(refused.value)
    del document["seeds"]["r"]["extensions"]
    path.write_text(json.dumps(document))
    with pytest.raises(ExercisedSetError, match="extensions"):
        read_provenance(path)


def test_selection_two_keeps_its_four_key_stamp() -> None:
    """An older selection stamp reads its own four-key origin, not the new writer's form.

    Killed by choosing the new decoder for every containing form. Either explicit dispatch or a
    form-specific stamp parser passes, without admitting a five-key stamp into the older form.
    """
    origin = seeded_generator(1, "r", {})[1]
    old = {key: value for key, value in origin.to_document().items() if key != "extensions"}
    document = {"rule": "modelled-selection:2", "stamp": {"inputs": {}, "seeds": {"r": old}, "identities": {}}}
    assert SelectionArtifact(document).stamp.seeds["r"] == origin
    document["stamp"]["seeds"]["r"] = origin.to_document()
    with pytest.raises(SelectionArtifactError, match="extensions"):
        SelectionArtifact(document)


def _spawn_calls(root: Path) -> list[str]:
    """Locate direct attribute calls to spawn in every Python module, refusing an empty population."""
    modules = sorted(root.rglob("*.py"))
    assert modules, "spawn guard requires source modules"
    return [
        str(path)
        for path in modules
        if any(
            isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute) and node.func.attr == "spawn"
            for node in ast.walk(ast.parse(path.read_text(), filename=str(path)))
        )
    ]


def test_source_modules_never_call_spawn_and_the_guard_rejects_a_copy(tmp_path: Path) -> None:
    """FITNESS FUNCTION: direct spawned children overlap object keys, so none may be called in src.

    Killed by scanning literal '.spawn(' only; a token-based parser also passes these controls.
    The copy differs in its syntax rather than monkeypatching the guard's implementation.
    """
    assert not _spawn_calls(Path(__file__).resolve().parents[1] / "src")
    copy = tmp_path / "src"
    copy.mkdir()
    module = copy / "drawing.py"
    for text in ("g.random()\n", 'text = ".spawn("\n'):
        module.write_text(text)
        assert _spawn_calls(copy) == []
    for text in ("g.spawn(1)\n", "g.spawn (1)\n"):
        module.write_text(text)
        assert _spawn_calls(copy) == [str(module)]
