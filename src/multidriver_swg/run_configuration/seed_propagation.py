"""Propagate one run seed to every drawing rule, and record the origin each draw came from.

A run states its randomness once, as `seed` in its main configuration, and every rule that draws
derives its own stream from that one value rather than sharing a process-global generator. This
module is that derivation: `seeded_generator` takes the run seed, the rule's name and the job's
wildcard values, returns a `numpy.random.Generator` together with the `SeedOrigin` that reproduces
it, and computes the two key integers exactly as the seed decision on this system's design master
states them.

WHY A DIGEST AND NOT AN ATTRIBUTE. `k` is the integer formed by the first four bytes, big-endian, of
the SHA-256 of the rule's name, and `i` the same four bytes of the SHA-256 of the job's wildcard
values written as `json.dumps(dict(wildcards), sort_keys=True, separators=(",", ":"))`. Python's
`hash()` is never used: it is salted per process unless `PYTHONHASHSEED` is fixed, so a key built
from it would draw a different stream on every run and a recorded origin would replay nothing.
Sorting the keys and writing the separators explicitly makes the serialization canonical, so two
jobs whose wildcard values are equal draw the same stream however their mappings were built.

WHY `i` EXISTS AT ALL. A key built from the rule's name alone gives every job of a wildcarded rule
the same stream, so the instance digest is what makes two jobs of one rule differ. A job of a rule
with no wildcard carries the digest of `{}`.

ONE ORIGIN TYPE, ONE PARSER. Newly written origins carry five keys, including the
object-stream extensions in construction order. Only a modelled-selection:2 stamp reads the older
four-key form. Each containing form chooses explicitly through `SeedOrigin.from_document`, which is
the only place the form is checked. Its `where` argument is the caller's own name for the location
the object was read from — a path and a key, as the caller spells them — so a refusal names a place
a reader can open while this module stays ignorant of which form the object came out of.

WHAT THIS MODULE DOES NOT DO. It makes no draw: constructing a generator moves no stream, so a rule
that calls `seeded_generator` and draws nothing still records an origin that replays its stream. It
holds no registry of origins either; a drawing rule body keeps the origin it was handed and passes it
to `persist_identity`, and a rule that never calls `seeded_generator` records no origin at all.

Not established: that a key constructed here draws the same stream under `numpy==2.0.0`, the
declared floor. The first-draw figure the tests pin was measured under 2.4.6, and the floor is
exercised at run close rather than here.
"""

from __future__ import annotations

import hashlib
import json
from collections.abc import Mapping
from dataclasses import dataclass

import numpy

# The closed key set of newly written origins; older containing forms select the four-key decoder.
SEED_ORIGIN_FIELDS = ("run_seed", "spawn_key", "wildcards", "bit_generator", "extensions")

# How many bytes of a digest form one key integer. The seed decision fixes it at four, big-endian, and both the
# rule key and the instance key read that one width.
KEY_WIDTH = 4


class SeedOriginError(ValueError):
    """A seed or a seed-origin document this module cannot form.

    A `ValueError` rather than a form-specific class, because the parser is shared by three forms
    while each form already owns an error class of its own. A seed origin read out of a provenance
    file and one read out of a selection stamp are the same defect, and a caller that wants to catch
    "the seed origin is malformed" must be able to do so without also catching every other refusal
    its form can raise. A seed that is not a non-negative integer is the same kind of fact — a value
    the contract states and this one does not satisfy — so it is refused under this class too.
    """


@dataclass(frozen=True)
class SeedOrigin:
    """What a drawing rule's stream was built from: the run seed, the key, and the generator's class.

    Frozen, so an origin handed to a persisting writer cannot be mutated after the draw it
    describes, and two origins compare equal exactly when every part of the derivation is equal.

    - `run_seed` — the run's one seed, the non-negative integer the main configuration carries.
    - `spawn_key` — the `(k, i)` pair: the rule's key and the job's instance key, each a 32-bit
      integer read big-endian out of a SHA-256 digest.
    - `wildcards` — the job's wildcard values as sorted `(name, value)` pairs, because a mapping
      sorts two ways and only one of them is this form. The pairs are text to text, which is what
      the canonical serialization reads.
    - `bit_generator` — the class name of the constructed generator's bit generator, so a reader
      learns which stream family the key was drawn in rather than having to assume one.
    - `extensions` — each object identifier and its digest, in construction order.

    Not established: that the field values are of the declared kinds. A frozen dataclass checks no
    field at construction, and the check lives at `from_document`, which is the reader every persisted
    form goes through; a value built in memory and a value read from a file answer to the same rule
    only where the in-memory one came from `seeded_generator`.
    """

    run_seed: int
    spawn_key: tuple[int, int]
    wildcards: tuple[tuple[str, str], ...]
    bit_generator: str
    extensions: tuple[tuple[str, int], ...] = ()

    def to_document(self) -> dict[str, object]:
        """Return the five-key origin object.

        The spawn key is written as a two-element ARRAY and the wildcard pairs as one OBJECT, because
        a JSON document has no tuple: `from_document` reads both back, and the round trip is what the
        form's tests assert.
        """
        return {
            "run_seed": self.run_seed,
            "spawn_key": list(self.spawn_key),
            "wildcards": dict(self.wildcards),
            "bit_generator": self.bit_generator,
            "extensions": [{"identifier": identifier, "digest": digest} for identifier, digest in self.extensions],
        }

    @classmethod
    def from_document(cls, document: object, where: str, *, four_key_form: bool) -> SeedOrigin:
        """Read one seed-origin object and return it, refusing every defect with `where` and the key named.

        `where` is the caller's own name for the location it read — a file path plus the table entry's
        key, in the caller's words — and it appears in every refusal, because the reader of a refusal
        must be able to open the file it came from without this module knowing which of the three
        forms carried the object.

        The containing form chooses the decoder, never the object's key count.
        `four_key_form=True` reads only the old four keys; False requires `extensions` too.
        Extensions are objects with exactly an identifier and its integer digest, with no repeated
        identifier. Distinct identifiers with colliding digests remain valid.

        A boolean is refused wherever an integer is required, because Python's `True` is an `int` and
        a seed of `True` would otherwise be read as the seed 1. A wildcard value of whitespace-only
        text is ADMITTED, because this form's rule is the value's type and inventing a trimming rule
        here would refuse a value the canonical serialization legitimately holds.
        """
        fields = SEED_ORIGIN_FIELDS[:-1] if four_key_form else SEED_ORIGIN_FIELDS
        if not isinstance(document, Mapping):
            raise SeedOriginError(
                f"{where} is {document!r}: a seed origin is ONE object carrying "
                f"{', '.join(repr(name) for name in fields)}, and an array or a scalar "
                "names no origin"
            )

        for key in document:
            if key not in fields:
                raise SeedOriginError(
                    f"{where} carries the key {key!r}: a seed origin is exactly "
                    f"{', '.join(repr(name) for name in fields)}, so a key the form does "
                    "not name is a field its writer believed was live while nothing reads it"
                )

        missing = [name for name in fields if name not in document]
        if missing:
            raise SeedOriginError(
                f"{where} is missing the key {', '.join(repr(name) for name in missing)}: a seed "
                f"origin carries all of {', '.join(repr(name) for name in fields)}, "
                "and a partial origin replays no stream"
            )

        run_seed = document["run_seed"]
        if isinstance(run_seed, bool) or not isinstance(run_seed, int) or run_seed < 0:
            raise SeedOriginError(
                f"{where} key 'run_seed' is {run_seed!r}: the run seed is the NON-NEGATIVE INTEGER the "
                "main configuration carries, and a boolean, a float or a text names no entropy a later "
                "run could replay"
            )

        spawn_key = document["spawn_key"]
        if (
            not isinstance(spawn_key, list | tuple)
            or len(spawn_key) != 2
            or any(isinstance(part, bool) or not isinstance(part, int) or part < 0 for part in spawn_key)
        ):
            raise SeedOriginError(
                f"{where} key 'spawn_key' is {spawn_key!r}: the spawn key is the two NON-NEGATIVE "
                "INTEGERS derived from the rule's name and the job's wildcard values, and a key of "
                "another arity or kind replays another rule's stream or none"
            )

        wildcards = document["wildcards"]
        if not isinstance(wildcards, Mapping) or any(
            not isinstance(part, str) for pair in wildcards.items() for part in pair
        ):
            raise SeedOriginError(
                f"{where} key 'wildcards' is {wildcards!r}: the wildcard values are an OBJECT of text "
                "to text, which is the shape the canonical serialization reads"
            )

        bit_generator = document["bit_generator"]
        if not isinstance(bit_generator, str) or not bit_generator:
            raise SeedOriginError(
                f"{where} key 'bit_generator' is {bit_generator!r}: the field is the NON-EMPTY name of "
                "the generator's bit-generator class, and an empty one leaves the origin unable to say "
                "which stream family it replays"
            )

        extensions: list[tuple[str, int]] = []
        if not four_key_form:
            raw_extensions = document["extensions"]
            if not isinstance(raw_extensions, list):
                raise SeedOriginError(f"{where} key 'extensions' must be a list of identifier/digest objects")
            seen: set[str] = set()
            for index, entry in enumerate(raw_extensions):
                location = f"{where} key 'extensions' entry {index}"
                if not isinstance(entry, Mapping) or set(entry) != {"identifier", "digest"}:
                    raise SeedOriginError(f"{location} must carry exactly 'identifier' and 'digest'")
                identifier = entry["identifier"]
                if not isinstance(identifier, str) or not identifier:
                    raise SeedOriginError(f"{location} key 'identifier' must be non-empty text")
                digest = entry["digest"]
                if isinstance(digest, bool) or not isinstance(digest, int) or digest != _key(identifier):
                    raise SeedOriginError(f"{location} key 'digest' is not the digest of {identifier!r}")
                if identifier in seen:
                    raise SeedOriginError(f"{location} repeats identifier {identifier!r}")
                seen.add(identifier)
                extensions.append((identifier, digest))

        return cls(
            run_seed=run_seed,
            spawn_key=(spawn_key[0], spawn_key[1]),
            wildcards=tuple(sorted((name, value) for name, value in wildcards.items())),
            bit_generator=bit_generator,
            extensions=tuple(extensions),
        )


class SeedKeyring:
    """One job's streams and immutable origin snapshots.

    Construct through `seed_keyring`, which validates the job's inputs once. Object streams append
    the identifier digest to the job key; repeated identifier text is refused, not digest collisions.
    An object stream is either a `Generator` or the first uint32 of its seed sequence, and both are
    recorded as one extension so `origin()` reproduces whichever stream a later run asks for.
    """

    def __init__(self, seed: int, spawn_key: tuple[int, int], wildcards: tuple[tuple[str, str], ...]) -> None:
        """Initialize the validated job inputs supplied by `seed_keyring`."""
        self._seed = seed
        self._spawn_key = spawn_key
        self._wildcards = wildcards
        self._extensions: dict[str, int] = {}
        self.generator = numpy.random.default_rng(numpy.random.SeedSequence(seed, spawn_key=spawn_key))

    def object_generator(self, identifier: str) -> numpy.random.Generator:
        """Build one stream per non-empty identifier, refusing repeats."""
        if not isinstance(identifier, str) or not identifier:
            raise SeedOriginError(f"identifier is {identifier!r}: an object identifier must be non-empty text")
        if identifier in self._extensions:
            raise SeedOriginError(f"identifier {identifier!r} already has an object generator in this job")
        digest = _key(identifier)
        generator = numpy.random.default_rng(
            numpy.random.SeedSequence(self._seed, spawn_key=(*self._spawn_key, digest))
        )
        self._extensions[identifier] = digest
        return generator

    def object_seed(self, identifier: str) -> int:
        """Return one object's first uint32 seed integer, refusing repeats, and record its extension.

        The key is the same object key `object_generator` builds: a `SeedSequence` over the run seed,
        the job's `(k, i)` spawn key and the identifier digest, whose first generated uint32 is the
        integer seed. A caller constructing a legacy stream from it draws the stream the recorded
        extension names, with no read or write of numpy's global state.
        """
        if not isinstance(identifier, str) or not identifier:
            raise SeedOriginError(f"identifier is {identifier!r}: an object identifier must be non-empty text")
        if identifier in self._extensions:
            raise SeedOriginError(f"identifier {identifier!r} already has an object generator in this job")
        digest = _key(identifier)
        seed_state = numpy.random.SeedSequence(self._seed, spawn_key=(*self._spawn_key, digest)).generate_state(1)
        self._extensions[identifier] = digest
        return int(seed_state[0])

    def origin(self) -> SeedOrigin:
        """Snapshot the origin and extensions in construction order."""
        return SeedOrigin(
            run_seed=self._seed,
            spawn_key=self._spawn_key,
            wildcards=self._wildcards,
            bit_generator=type(self.generator.bit_generator).__name__,
            extensions=tuple(self._extensions.items()),
        )


def seeded_generator(
    seed: int,
    rule_name: str,
    wildcards: Mapping[str, str],
) -> tuple[numpy.random.Generator, SeedOrigin]:
    """Build one drawing rule's generator and the origin that reproduces its stream.

    A drawing rule body calls this at its start, draws through the generator it returns, and passes
    the origin to the step that persists the rule's identity, so "this rule drew" is derived from the
    act of constructing a generator rather than stated a second time in the rule table.

    The refused inputs, each named:

    - `seed` is not an integer, or is a boolean — a boolean is an integer in Python, and `True` read
      as the seed 1 is the silent substitution this refusal exists for;
    - `seed` is negative — `numpy.random.SeedSequence` rejects it, and this module refuses it with
      the argument's name rather than passing numpy's own message through;
    - `rule_name` is not non-empty text — the key is the digest of the name, so a name of another
      kind has nothing to digest and an empty one is a stream nothing names;
    - `wildcards` cannot be read as a mapping of text to text — `dict(wildcards)` admits a mapping or
      a sequence of pairs, and every resulting name and value must be text because the canonical
      serialization writes them as object keys and values.

    Deliberately NOT a `seed` default, and deliberately not a process-global seeding: the seed
    contract forbids a generator constructed elsewhere and forbids a caller that omits one.
    """
    keyring = seed_keyring(seed, rule_name, wildcards)
    return keyring.generator, keyring.origin()


def seed_keyring(seed: int, rule_name: str, wildcards: Mapping[str, str]) -> SeedKeyring:
    """Validate a job's seed inputs once and build its keyring."""
    if isinstance(seed, bool) or not isinstance(seed, int):
        raise SeedOriginError(
            f"seed is {seed!r}: the run seed is an INTEGER, and a boolean is an integer in Python "
            "whose True would be read as the seed 1"
        )
    if seed < 0:
        raise SeedOriginError(
            f"seed is {seed!r}: the run seed is NON-NEGATIVE, because numpy.random.SeedSequence "
            "refuses a negative entropy value and a negative seed names no stream a run could replay"
        )
    if not isinstance(rule_name, str) or not rule_name:
        raise SeedOriginError(
            f"rule_name is {rule_name!r}: the rule's key is the digest of its NON-EMPTY name, so a "
            "name of another kind has nothing to digest and an empty one names no rule"
        )

    try:
        values = dict(wildcards)
    except (TypeError, ValueError):
        raise SeedOriginError(
            f"wildcards is {wildcards!r}: it is read as a mapping of wildcard name to value, so a "
            "mapping or a sequence of pairs is required"
        ) from None
    for name, value in values.items():
        if not isinstance(name, str) or not isinstance(value, str):
            raise SeedOriginError(
                f"wildcards entry {name!r} is {value!r}: a wildcard NAME and its VALUE are both text, "
                "because the canonical serialization writes them as a JSON object's keys and values"
            )

    rule_key = _key(rule_name)
    instance_key = _key(json.dumps(values, sort_keys=True, separators=(",", ":")))
    return SeedKeyring(seed, (rule_key, instance_key), tuple(sorted(values.items())))


def _key(payload: str) -> int:
    """The key integer the seed decision derives from one text: the first four bytes of its SHA-256, big-endian."""
    return int.from_bytes(hashlib.sha256(payload.encode("utf-8")).digest()[:KEY_WIDTH], "big")
