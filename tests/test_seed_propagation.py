"""Check seed propagation: one run seed derives each drawing rule's stream, and the origin replays it.

A run seed that reaches a rule's draw through anything but the derivation the seed decision states is
not a reproducible seed, so each check here is written against a form that defect takes: a key built
from `hash()` rather than a digest (salted per process, so the recorded origin replays nothing), a key
built from the rule's name alone (every job of a wildcarded rule draws the same stream), a
wildcarded job whose key depends on the mapping's insertion order, a boolean seed silently read as
1, and a parser that accepts a partial or mislabelled origin. Every check names the wrong
implementation it is red under, because a check that cannot fail for the reason it claims constrains
nothing.

The pinned figures — spawn key `(458101277, 1142124451)`, bit generator `PCG64`, first draw
`577876170` — are the ones the approved criterion pins, measured under `numpy==2.4.6`. The names are
imported from `multidriver_swg.run_configuration` rather than from `seed_propagation` directly, so
collection itself exercises the package's re-export.

THE STANDARD EVERY CHECK HERE CARRIES, stated once because the statements are the same for all of
them and a per-test repetition would be the restating comment the commenting standard refuses:

- **Class — NEW CAPABILITY, for every check.** The module this turn creates does not exist on the
  pre-change tree, so a pre-fix run is a construction error rather than a regression, and each check
  instead names the plausible wrong implementation it is red under.
- **Reachability.** Each check's input reaches the behaviour it asserts: a call this module answers,
  or a document this parser reads. No check asserts on a branch no input can enter.
- **Both-states anchor.** Every assertion turns on a value the contract fixes — a spawn key, a draw,
  an admitted origin, a named key — never on wording this change introduces, so the same assertion
  would hold for a second implementation that keeps the contract.
- **Invocation isolation.** A red here cannot be reproduced under a second tree, so the
  discrimination arm applies: each check's `Killed by:` names a change to what the code DOES on that
  check's own input.
- **A second correct implementation** — one that sorts wildcards after serializing rather than
  before, or that validates with a schema table instead of sequential checks — passes every check
  here, because no check reads an internal call, a private helper or a message format beyond the key
  name and the `where` text the contract requires.
"""

from __future__ import annotations

import hashlib
import json

import numpy
import pytest

from multidriver_swg.run_configuration import (
    SeedOrigin,
    SeedOriginError,
    seeded_generator,
)
from multidriver_swg.run_configuration.seed_propagation import SEED_ORIGIN_FIELDS

# The figures the approved criterion pins, named once so the checks below read as the criterion does.
RUN_SEED = 12345
RULE_NAME = "fit_marginals"
RULE_KEY = 458101277
INSTANCE_KEY = 1142124451
BIT_GENERATOR = "PCG64"
FIRST_DRAW = 577876170


def _origin(seed: int = RUN_SEED, rule_name: str = RULE_NAME, wildcards: dict[str, str] | None = None) -> SeedOrigin:
    """The origin one call produces, so a check states only the part of the derivation it is about."""
    _, origin = seeded_generator(seed, rule_name, {} if wildcards is None else wildcards)
    return origin


def _refusal(call) -> str:
    """The text of the refusal `call` raises, asserting that it is this module's own class."""
    with pytest.raises(SeedOriginError) as raised:
        call()
    return str(raised.value)


def test_the_run_seed_derives_the_pinned_key_and_first_draw():
    """The derivation's positive arm: `seeded_generator(12345, 'fit_marginals', {})` draws the pinned stream.

    Killed by: a key built from `hash()` (a different key, and so a different first draw, in another
    process), a key built with the digest's four bytes read little-endian, and a generator seeded with
    the run seed alone rather than with the spawn key — each moves the first draw off `577876170`.
    """
    generator, origin = seeded_generator(RUN_SEED, RULE_NAME, {})

    assert isinstance(generator, numpy.random.Generator)
    assert origin.run_seed == RUN_SEED
    assert origin.spawn_key == (RULE_KEY, INSTANCE_KEY)
    assert origin.bit_generator == BIT_GENERATOR
    assert origin.wildcards == ()
    assert int(generator.integers(0, 2**31)) == FIRST_DRAW


def test_the_key_is_the_first_four_bytes_of_each_payloads_digest():
    """The derivation: the key is a SHA-256 digest's first four bytes, big-endian, for every rule.

    Positioned differently from the pinned-figure test — it varies the rule name and the wildcard
    values rather than reading one fixed tuple — so a key that happens to fall out of one hard-coded
    case cannot satisfy both.

    Killed by: `_key` computing `hash(payload)`, or reading the digest little-endian, or taking a
    four-byte WINDOW other than the first — each moves the key off the expression below in every
    process whose string-hash salt is not a coincidence. `hash()` is refused as the implementation
    because CPython salts a `str` hash per process, so the recorded origin would replay no stream on
    another machine.
    """
    cases = (
        (RULE_NAME, {}),
        ("joint_model", {}),
        (RULE_NAME, {"event_class": "compound", "statistic": "rainfall_depth"}),
    )
    for rule_name, wildcards in cases:
        _, origin = seeded_generator(RUN_SEED, rule_name, wildcards)
        payload = json.dumps(dict(wildcards), sort_keys=True, separators=(",", ":"))
        assert origin.spawn_key == (
            int.from_bytes(hashlib.sha256(rule_name.encode("utf-8")).digest()[:4], "big"),
            int.from_bytes(hashlib.sha256(payload.encode("utf-8")).digest()[:4], "big"),
        ), (rule_name, wildcards)


def test_two_wildcard_sets_of_one_rule_draw_different_streams():
    """The instance key's negative arm: two jobs of one wildcarded rule must not share a stream.

    Killed by: a key built from the rule's name alone — both jobs then hold the same `i`, draw the
    same first value, and a wildcarded rule's two outputs are one draw reported twice.
    """
    first, first_origin = seeded_generator(RUN_SEED, RULE_NAME, {"event_class": "compound"})
    second, second_origin = seeded_generator(RUN_SEED, RULE_NAME, {"event_class": "rainfall"})

    assert first_origin.spawn_key[0] == second_origin.spawn_key[0] == RULE_KEY
    assert first_origin.spawn_key[1] != second_origin.spawn_key[1]
    assert int(first.integers(0, 2**31)) != int(second.integers(0, 2**31))


def test_the_instance_key_ignores_the_mappings_insertion_order():
    """The derivation: the wildcard serialization is canonical, so equal values give equal streams.

    Killed by: `json.dumps(dict(wildcards))` without `sort_keys` — two jobs whose wildcard values are
    equal but whose mappings were built in another order then hold two keys, and two runs that agree
    on every input draw different streams.
    """
    one = _origin(wildcards={"b": "2", "a": "1"})
    other = _origin(wildcards={"a": "1", "b": "2"})

    assert one.spawn_key == other.spawn_key
    assert one.wildcards == (("a", "1"), ("b", "2"))
    assert other.wildcards == (("a", "1"), ("b", "2"))


def test_a_negative_seed_is_refused():
    """The derivation, negative arm: a seed below zero names no entropy, and is refused naming `seed`.

    Killed by: passing the seed straight to `SeedSequence`, whose own `ValueError` names neither
    `seed` nor this module's class, and by admitting it, which defers a run's halt into numpy.
    """
    message = _refusal(lambda: seeded_generator(-1, RULE_NAME, {}))

    assert "seed" in message
    assert "-1" in message


def test_a_boolean_seed_is_refused():
    """The derivation, negative arm: `True` is an `int` in Python, and a seed of it is the seed 1.

    Killed by: `isinstance(seed, int)` alone — it admits both booleans, so a YAML `seed: true` draws
    the stream a reader of the file would call seed 1 while the file never says 1.
    """
    message = _refusal(lambda: seeded_generator(True, RULE_NAME, {}))

    assert "seed" in message
    assert "True" in message


def test_a_non_integer_seed_is_refused():
    """The derivation, negative arm: a text seed is refused here, not by `SeedSequence`.

    Killed by: admitting `"12345"` — `SeedSequence` would refuse the string with its own message,
    which names no argument of this function.
    """
    message = _refusal(lambda: seeded_generator("12345", RULE_NAME, {}))  # type: ignore[arg-type]

    assert "seed" in message
    assert "12345" in message


def test_a_rule_name_that_is_not_non_empty_text_is_refused():
    """The seed decision: the rule key is the digest of the rule's name, so a nameless rule has nothing to digest.

    Killed by: encoding whatever was passed — a non-text name raises `AttributeError` from
    `payload.encode` and an empty one silently derives a key no rule name contains.
    """
    for name in ("", None, 7):
        message = _refusal(lambda name=name: seeded_generator(RUN_SEED, name, {}))  # type: ignore[arg-type]
        assert "rule_name" in message


def test_wildcard_values_that_are_not_text_are_refused():
    """The seed decision: the canonical serialization writes wildcard names and values as JSON object entries.

    Killed by: `json.dumps` alone — it writes a non-text value without complaint, so the origin would
    record a pair the persisted form's own reader refuses, and the round trip would break at the
    boundary rather than at the call that made it.
    """
    message = _refusal(lambda: seeded_generator(RUN_SEED, RULE_NAME, {"n": 3}))  # type: ignore[dict-item]

    assert "wildcards" in message
    assert "3" in message


def test_the_origin_round_trips_through_its_document():
    """The parser's positive arm: `from_document(origin.to_document(), where)` equals the origin.

    Killed by: `to_document` writing the spawn key as a tuple-shaped string, or `from_document`
    leaving `wildcards` as a mapping — both break the frozen dataclass's equality, which compares the
    field values it was given.
    """
    _, origin = seeded_generator(RUN_SEED, RULE_NAME, {"b": "2", "a": "1"})

    document = origin.to_document()
    assert list(document) == list(SEED_ORIGIN_FIELDS)
    assert isinstance(document["spawn_key"], list)
    assert isinstance(document["wildcards"], dict)
    assert (
        SeedOrigin.from_document(
            document, "provenance file run/provenance.json seeds.fit_marginals", four_key_form=False
        )
        == origin
    )


def test_a_document_with_an_extra_key_is_refused_naming_the_key_and_where():
    """The parser's negative arm: an unread key is a field its writer believed was live.

    Killed by: `from_document` reading only the keys it wants and ignoring the rest, which is how a
    misspelled field silently stops being read.
    """
    where = "identity file outputs/run/identity.json seed_origin"
    document = _origin().to_document() | {"generator": "PCG64"}

    message = _refusal(lambda: SeedOrigin.from_document(document, where, four_key_form=False))

    assert "generator" in message
    assert where in message


def test_a_document_missing_a_key_is_refused_naming_the_key_and_where():
    """The parser's negative arm: a partial origin replays no stream.

    Killed by: a reader that defaults an absent key — a defaulted `bit_generator` names a stream
    family the writer never stated, and a defaulted `spawn_key` silently replays another job's.
    """
    where = "selection stamp run/selection.json stamp.seeds.fit_marginals"
    for absent in SEED_ORIGIN_FIELDS:
        document = {name: value for name, value in _origin().to_document().items() if name != absent}
        message = _refusal(lambda document=document: SeedOrigin.from_document(document, where, four_key_form=False))
        assert absent in message
        assert where in message


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("run_seed", "12345"),
        ("run_seed", True),
        ("run_seed", -1),
        ("spawn_key", [RULE_KEY]),
        ("spawn_key", [RULE_KEY, INSTANCE_KEY, 0]),
        ("spawn_key", [RULE_KEY, "1142124451"]),
        ("wildcards", [["event_class", "compound"]]),
        ("wildcards", {"event_class": 3}),
        ("bit_generator", ""),
        ("bit_generator", None),
    ],
)
def test_a_mistyped_key_is_refused_naming_the_key_and_where(field: str, value: object):
    """The parser's negative arm: every key's value is checked, and the refusal names the key and the where.

    Killed by: a reader that checks the key set and not the values — the document would be admitted
    with a spawn key of one element, a `run_seed` of `True` read as 1, or a `wildcards` array whose
    `sorted` still succeeds, and the persisted form would hold an origin no run can replay.
    """
    where = "provenance file run/provenance.json seeds.fit_marginals"
    document = _origin().to_document() | {field: value}

    message = _refusal(lambda: SeedOrigin.from_document(document, where, four_key_form=False))

    assert field in message
    assert where in message


def test_a_document_that_is_not_an_object_is_refused_naming_the_where():
    """The parser: an array or a scalar is not an origin, and the refusal names where it was read.

    Killed by: indexing the document unconditionally — a list raises `TypeError` from `document[...]`
    with an index in the message and no `where` text.
    """
    where = "provenance file run/provenance.json seeds.fit_marginals"

    message = _refusal(lambda: SeedOrigin.from_document([RUN_SEED, RULE_KEY], where, four_key_form=False))

    assert where in message


def test_constructing_a_generator_leaves_the_process_global_state_alone():
    """The seed contract: the propagation never routes through process-global state.

    Killed by: seeding `numpy.random.seed(...)` or another module-level generator before building
    this one — the global legacy state would then move on a call that is meant to be a pure
    derivation, and a draw elsewhere in the process would replay from a value no caller stated.
    """
    before = numpy.random.get_state()
    seeded_generator(RUN_SEED, RULE_NAME, {"event_class": "compound"})
    after = numpy.random.get_state()

    assert before[0] == after[0]
    assert numpy.array_equal(before[1], after[1])
    assert before[2:] == after[2:]
