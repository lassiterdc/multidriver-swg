"""Declare each compute system's implementation identity, and capture the record of one run.

A run's output is only reproducible if the record of that run says which implementation produced
each part of it. Nothing in the package can reconstruct that afterwards: the inputs a run was given
do not determine which code consumed them, so a record rebuilt from inputs answers a different
question from the one a reader asks — which implementation ran. This module states the declaration
once, so the compute systems of this package implement one interface rather than each inventing its
own, and it captures the record at run time in one place.

The self-declaration ruling:
Each compute system states its own implementation identity in the run's record, through a small interface that the system itself implements; the record is made while the run is happening, and nothing like a central registry is built.

The capture-not-reconstruct convention:
The record is captured while the run happens and is never rebuilt from the inputs afterwards.

Two instruments enforce the interface's two halves, and neither covers the other, so a reader should
not read one as covering both. The SHAPE half — a declaration returns an `ImplementationIdentity`
with the three fields — is enforced statically by `IdentityDeclaration`, so a declaration that
returns the wrong type fails its type checker. The PRESENCE half — that a system declared at all —
is not reachable by typing a declaration that does not exist, so it is enforced at consumption by
`require_complete`, which refuses a record missing an exercised system's identity. That refusal is
the point of the module: a silent non-declaration otherwise passes every check the package has,
because a missing identity looks exactly like a system that produced no output.

No central registry: this module holds no mapping of systems to identities, and the only way an
identity enters a record is a caller passing what a system's own declaration returned. A registry
would make this module the place every system must be edited into, which is the coupling the
self-declaration interface exists to avoid.

Deliberately NOT a plain `dict`-shaped record: a `dict` enforces nothing at construction, so a
record missing its identities would build silently and `require_complete` would be the only thing
between a run and an unnamed producer — with nothing saying the record was meant to carry them.

The PERSISTED FORM. A record held in memory dies with the process, so a producer also writes its own
identity beside the outputs it produced: one file per producer, holding one JSON object and nothing
else, keyed by the literal `implementation-identity:2` and carrying `system`, `implementation`,
`code_version`, `package_versions` and `seed_origin`. `persist_identity` writes that file and
`read_identity` is its only reader, so a consumer never parses the file itself and the form is enforced
in one place.
`persist_identity` refuses an identity that names one distribution twice, because the field is one JSON
object keyed by distribution: two entries for one name cannot both be written, and a writer that kept
the last would return an identity unequal to the declared one with no refusal saying so.

THE SEED ORIGIN BESIDE THE IDENTITY. A drawing rule's identity file also carries the origin its stream
was built from, and that origin is NOT one of the fields the identity is compared on: the spawn keys of
two drawing rules differ by construction, so a system whose two rules drew would be refused as mixed the
moment its origins joined its identities. `persist_identity` therefore takes `seed_origin` as its own
required keyword — a `SeedOrigin` for a rule that drew, an EXPLICIT `None` for one that did not, with no
default, so a body that changed from drawing to not drawing has to say so — and writes it under the
file's own `seed_origin` key. `read_identity` returns the identity and the origin together as a
`PersistedIdentity`, so its reader cannot take the identity alone and silently drop what the run recorded
beside it, and the origin is parsed by `SeedOrigin.from_document`, the one parser all three forms that
carry an origin read through.

THE THIRD-PARTY PACKAGE VERSIONS. An implementation is not named by its own code alone: the same code
drawing through another numpy's generator produces other numbers, so the identity that decides whether
two rules of one system agree also carries the installed version of every third-party distribution the
system declares. The field is a tuple of `(distribution, version)` pairs sorted by distribution rather
than a mapping, because the mixed-version check groups identities in a `set` and a mapping is
unhashable. `resolve_package_versions` is the one resolution of that tuple: it reads each version from
the environment the run executes, so a version recorded here is the one that produced the output rather
than the one a declaration asked for. The persisted form writes the tuple as one JSON object; the reader
returns it sorted, so two files that name the same versions agree whatever order their objects hold.

An identity file of the PREVIOUS form, `implementation-identity:1`, is refused by `read_identity` with
the repair named, rather than read optimistically: the earlier form cannot say which third-party
versions produced its output, and every rule at the base commit persists `implementation = "stub"`, so
a rebuild through the `[version_stacking]` table's `rerun_rules` loses no computed result.

Emptiness is refused at READ rather than in `ImplementationIdentity`: the dataclass deliberately checks
no field value, so a record missing a producer's name would otherwise be written by a producer and read
by everyone. The refusal names the file, the field and the repair, because the reader is looking at a
generated file it did not write.

Not established: that every sibling has adopted this interface. `require_complete` refuses an
incomplete record against the exercised set it is GIVEN; deriving that set is the workflow graph's
work and is not here, so a record is enforceably complete only where the caller supplies the set.
"""

from __future__ import annotations

import importlib.metadata
import json
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Protocol

from multidriver_swg.run_configuration.seed_propagation import SeedOrigin, SeedOriginError

# The persisted form's version literal and its closed key set. The literal is compared as an exact
# string rather than parsed, so a later change to the file's fields is loud instead of silently
# misread by an older reader — the same rule the selection artifact's header follows. The previous
# literal is named here beside it because the reader refuses it BY NAME, with the repair in the
# message: a version this module can describe is not the same thing as a version it cannot read.
IDENTITY_RULE = "implementation-identity:2"

_PREVIOUS_IDENTITY_RULE = "implementation-identity:1"

_IDENTITY_FIELDS = ("format", "system", "implementation", "code_version", "package_versions", "seed_origin")


class ProvenanceError(Exception):
    """A captured record that does not name every system the run exercised."""


@dataclass(frozen=True)
class ImplementationIdentity:
    """Which implementation produced an output: the system, the implementation, its code version and its packages.

    Frozen, so an identity that has been declared into a record cannot be mutated afterwards and a
    reader comparing two records compares what was actually declared.

    - `system` — the compute system's name.
    - `implementation` — which implementation within that system produced the output.
    - `code_version` — the version of the code that produced it.
    - `package_versions` — the installed version of each third-party distribution the system declares,
      as `(distribution, version)` pairs sorted by distribution. A tuple rather than a mapping because
      the mixed-version check groups identities in a `set`, and a frozen dataclass holding a mapping is
      unhashable there. `resolve_package_versions` is the one resolution of this value.

    Not established: that the values are non-empty. A frozen dataclass does not check its field values,
    so an identity with an empty `implementation` constructs here; the emptiness rule is stated at the
    persisted form's read, in `read_identity`, rather than at construction, so a value held in memory
    and a value read from a file answer to different rules. `package_versions` is the one field whose
    emptiness is MEANT: a stub records `()`, because no third-party package produced the bytes it wrote.
    """

    system: str
    implementation: str
    code_version: str
    package_versions: tuple[tuple[str, str], ...]


@dataclass(frozen=True)
class PersistedIdentity:
    """One identity file's content: the compared identity, and the seed origin a drawing rule wrote beside it.

    Frozen and returned whole by `read_identity`, because the two parts are one file's answer to two
    questions and a reader that took the identity alone would drop the origin with nothing saying so:
    the identity says what produced the output and whether two of a system's rules agree, and the
    origin says what a later run replays to draw that rule's stream again.

    - `identity` — the fields the mixed-version check compares.
    - `seed_origin` — the origin `SeedOrigin` for a rule that constructed a generator, and `None` for a
      rule that drew nothing. `None` is a statement rather than an absence: a stub, or any rule whose
      body never calls `seeded_generator`, records it explicitly.

    Deliberately NOT a field of `ImplementationIdentity`: frozen-dataclass equality would then read the
    origin, and two drawing rules of one system differ in their spawn keys by construction, so the
    system would be refused as mixed for drawing rather than for running under two builds.

    Not established: that a non-`None` origin belongs to the rule that wrote the file. This type pairs
    what one file declares and cannot compare either part with the workflow graph.
    """

    identity: ImplementationIdentity
    seed_origin: SeedOrigin | None


def resolve_package_versions(distributions: str | Iterable[str]) -> tuple[tuple[str, str], ...]:
    """Resolve each distribution in `distributions` to its installed version, sorted by distribution.

    This is how a system's declaration becomes the identity's `package_versions` field: the caller names
    the distributions its package imports (a module constant the system declares), and this function
    reads each version from the environment the run executes, so the recorded version is the one that
    produced the output rather than the one a declaration or a lock file asked for.

    A `ProvenanceError` for a name that is not installed, because a version that cannot be read would
    otherwise be a field silently stamped with the environment's absence; and for a bare string, because
    a string is iterable and would be read as one distribution per character. A `TypeError` for an
    argument that is not a collection at all — that is a caller's mistake rather than a fact about the
    environment, the split `require_complete` draws.

    Deliberately NOT accepting the name of a distribution the environment has but the system does not
    import: this function resolves what it is given and cannot scan an import statement, so holding a
    system's declaration true is a test's work and not this function's.

    Not established: that two entries naming the same distribution are one fact. A duplicate name
    resolves twice and appears twice, because the tuple reports the declaration it was given and
    deduplicating here would hide a declaration that states a distribution two ways.
    """
    if isinstance(distributions, str):
        raise ProvenanceError(
            f"resolve_package_versions was given the single string {distributions!r}: a collection of "
            "distribution names is required, and a bare string iterates its characters, so the version "
            "lookup would be made for one distribution per letter"
        )
    if not isinstance(distributions, Iterable):
        raise TypeError(
            f"resolve_package_versions was given {type(distributions).__name__} rather than a collection of "
            "distribution names: the environment's versions are resolved for the names a system declares"
        )

    resolved: list[tuple[str, str]] = []
    for distribution in distributions:
        if not isinstance(distribution, str):
            raise ProvenanceError(
                f"resolve_package_versions was given the distribution name {distribution!r}: a distribution "
                "is named by text, and a name of another kind is a declaration no lookup can answer"
            )
        try:
            version = importlib.metadata.version(distribution)
        except importlib.metadata.PackageNotFoundError as error:
            raise ProvenanceError(
                f"distribution {distribution!r} is not installed in the environment this run executes, so its "
                "version cannot be part of the identity: the field would name no producing package; install "
                "it, or remove it from the system's THIRD_PARTY_PACKAGES declaration"
            ) from error
        resolved.append((distribution, version))
    return tuple(sorted(resolved))


class IdentityDeclaration(Protocol):
    """The shape of a module-level callable a compute system implements to declare its identity.

    A Protocol rather than a base class, because a compute system is a module and not an instance:
    what it implements is a callable, and a Protocol types that callable without requiring the
    system to inherit from anything.

    Deliberately NOT the enforcement of "declared at all": a Protocol types a declaration that
    exists and says nothing about a system that never wrote one, which is why `require_complete`
    carries the presence half of the contract.
    """

    def __call__(self) -> ImplementationIdentity:
        """Return this system's identity; the record is captured with what this returns."""
        ...


@dataclass(frozen=True)
class ProvenanceRecord:
    """The record of one run: what it was given, the seeds it drew from, and who produced what.

    Frozen, so a captured record cannot be mutated after the run that produced it, and assembled
    only by `capture`, so no function rebuilds one from inputs afterwards.

    - `inputs` — the run's inputs, supplied by the caller at capture time and opaque to this module.
    - `seeds` — each drawing rule's origin, keyed by the producing rule's name. The value is a
      `SeedOrigin` rather than the integer a stream was built from, because an integer does not say
      which stream: the same seed under another rule's name or another job's wildcard values is another
      stream, and a record that named the integer alone would replay nothing. Deliberately NOT the
      generator object — a `Generator` is stateful and advances on every draw, so a record holding one
      would name a stream already moved.
    - `identities` — each declared identity, keyed by the system name it belongs to. An identity
      carries its own `code_version`, so the record answers "the code version each identity was
      produced by" without a parallel field.

    A `seeds` table may be EMPTY: only a drawing rule records an origin, so a run of the stubs draws
    nothing and is honest about it by carrying no entry, rather than by carrying an integer that names
    no stream.

    Not established: that the record is immutable all the way down. Freezing it stops a field being
    rebound, and the mappings a caller passed stay the caller's own mutable objects, so a caller
    that keeps mutating one after capture changes what a reader of the record sees. Copying them on
    the way in would close that, and would also make `capture` return record that is not the one the
    caller passed, which is a decision this module does not make.
    """

    inputs: Mapping[str, object]
    seeds: Mapping[str, SeedOrigin]
    identities: Mapping[str, ImplementationIdentity]


def capture(
    inputs: Mapping[str, object],
    seeds: Mapping[str, SeedOrigin],
    identities: Mapping[str, ImplementationIdentity],
) -> ProvenanceRecord:
    """Assemble the run's record from what the caller supplies while the run is happening.

    This is the record's only constructor. Capturing rather than reconstructing is the whole point:
    the record is written at run time and held, so a later reader learns which implementation ran
    rather than which implementation's inputs would have produced the same numbers.

    Deliberately NOT a function taking `inputs` alone: a record built from inputs is the
    reconstruction this module exists to prevent, and a second constructor would make that reachable
    from any caller who found it convenient.

    Not established: that the mappings are of the declared value kinds. A frozen dataclass does not
    check its field types at run time, so `seeds` holding an `int`, the bare value a generator was built
    from rather than the origin that says which stream, constructs here and is caught only by a type
    checker or by the consumer that reads the value.
    """
    return ProvenanceRecord(inputs=inputs, seeds=seeds, identities=identities)


def require_complete(record: ProvenanceRecord, exercised_systems: Iterable[str]) -> None:
    """Refuse a record that leaves an exercised system's identity undeclared; admit a complete one.

    Call this where a run hands off the output it produced, so a record missing a producer is
    refused at that moment rather than read later by someone who cannot tell a system that produced
    nothing from one that never declared. It TAKES the exercised set as an argument and does not
    derive it: a check that derived its own set could pass by defining the set to match the record,
    which is the vacuous pass this refusal exists to rule out.

    `TypeError` for an argument of the wrong shape — something that is not a record, or an exercised
    set that is not an iterable of system names — and `ProvenanceError` for an incomplete record. The
    split is what lets a caller tell "you called it wrong" from "the run is incomplete", and the
    second is the halt a run must stop on.

    A bare string is refused rather than accepted: it is iterable, so it would be read as one system
    per character and every character would be reported missing, which reads as a record full of
    gaps rather than as a caller who passed a name instead of a set.

    Not established: that the exercised set is the set the run actually exercised. This function
    reads the set it is given and cannot compare it with the workflow graph that produced it.
    """
    if not isinstance(record, ProvenanceRecord):
        raise TypeError(
            f"require_complete was given {type(record).__name__} rather than a ProvenanceRecord: the "
            "completeness check reads a captured record's identities"
        )
    if isinstance(exercised_systems, str | bytes):
        raise TypeError(
            f"require_complete was given the single string {exercised_systems!r} as its exercised set: an "
            "iterable of system names is required, and a bare string iterates its characters"
        )
    try:
        systems = list(exercised_systems)
    except TypeError:
        raise TypeError(
            f"require_complete was given {type(exercised_systems).__name__} as its exercised set: an "
            "iterable of system names is required"
        ) from None

    missing = list(dict.fromkeys(system for system in systems if system not in record.identities))
    if missing:
        raise ProvenanceError(
            "the record names no implementation identity for "
            + ", ".join(repr(system) for system in missing)
            + ": every system the run exercised must declare the implementation that produced its output"
        )


def persist_identity(
    path: str | Path,
    identity: ImplementationIdentity,
    *,
    seed_origin: SeedOrigin | None,
) -> None:
    """Write `identity` and `seed_origin` to `path` as the persisted form: one JSON object, the form's six fields, nothing else.

    The file is written WHOLE and is never appended to, so a repeated write replaces the answer rather
    than accumulating answers to one question. The JSON is indented so a reader of the generated file
    can diff two runs' identities line by line, and a trailing newline is written so the file is a
    well-formed text file on every tool that reads one.

    `package_versions` is written as one JSON object of distribution to version, sorted by distribution:
    the field is a tuple of pairs because the mixed-version check needs a hashable value, and an object
    is the form every JSON reader of a generated file already knows how to diff and to read.

    `seed_origin` is the rule's own keyword rather than a field of the identity, and it is REQUIRED with
    no default: a drawing rule passes the `SeedOrigin` its generator was constructed beside, and a rule
    that draws nothing passes `None` explicitly. A default would let a rule body that stopped drawing
    keep writing the origin it used to have, which is a record of a stream that no longer runs. It is
    written as the four-key object `SeedOrigin.to_document` returns, or as JSON `null` for `None`.

    A `TypeError` for an identity that is not one or an origin that is neither a `SeedOrigin` nor `None`,
    because that is a caller's mistake rather than a defect of the code that produced it; the split is
    the one `require_complete` draws.

    A `ProvenanceError` for an identity naming ONE DISTRIBUTION TWICE, and this is the writer's only
    value check. It is not a field-value rule like the emptiness `read_identity` refuses: it is the one
    value the FORM cannot represent. The field is a JSON object keyed by distribution, so two entries for
    one name cannot both be written, and a writer that let `dict` keep the last would return an identity
    unequal to the declared one with no refusal saying so — the silent difference DR-1's comparison must
    never be made on. `resolve_package_versions` deliberately reports a duplicated declaration twice
    rather than deduplicating it, because that is the declaration it was given, so the refusal belongs
    here, where the value becomes the file.

    The parent directory is not created. A producer writes this file beside outputs it has already
    written, so the directory exists; creating one here would let a mistyped path silently acquire a
    directory tree that nothing else knows about.

    Deliberately NOT wrapped: an unwritable path. `Path.write_text` raises the operating system's error,
    which names the file, and there is no second fact a wrapper could add.
    """
    if not isinstance(identity, ImplementationIdentity):
        raise TypeError(
            f"persist_identity was given {type(identity).__name__} rather than an ImplementationIdentity: "
            "the persisted form carries the four fields a declaration returns, so an object of another "
            "kind has none of them to write"
        )
    if seed_origin is not None and not isinstance(seed_origin, SeedOrigin):
        raise TypeError(
            f"persist_identity was given {type(seed_origin).__name__} as seed_origin rather than a SeedOrigin "
            "or None: the origin is the value seeded_generator returns beside its generator, and a rule that "
            "draws nothing states None rather than leaving the origin to a default"
        )

    declared = [distribution for distribution, _ in identity.package_versions]
    repeated = sorted({distribution for distribution in declared if declared.count(distribution) > 1})
    if repeated:
        raise ProvenanceError(
            "persist_identity was given an identity whose package versions name "
            + ", ".join(repr(distribution) for distribution in repeated)
            + " more than once: the persisted form is ONE JSON OBJECT keyed by distribution, so two entries "
            "for one name cannot both be written, and the identity read back would differ from the one "
            "declared without saying so; declare each distribution once, which is what resolving a "
            "declaration through resolve_package_versions gives you"
        )

    document = {
        "format": IDENTITY_RULE,
        "system": identity.system,
        "implementation": identity.implementation,
        "code_version": identity.code_version,
        "package_versions": dict(sorted(identity.package_versions)),
        "seed_origin": None if seed_origin is None else seed_origin.to_document(),
    }
    Path(path).write_text(json.dumps(document, indent=2) + "\n", encoding="utf-8")


def read_identity(path: str | Path) -> PersistedIdentity:
    """Read the persisted form at `path` and return the identity and the seed origin it carries, refusing one that is not it.

    Every refusal below names the file, because the reader is looking at a GENERATED file and its
    recovery is to find the producer that wrote it:

    - the file is not valid JSON, or its document is not one JSON object — there is no object to read;
    - the document carries a key the form does not name — the writer believed that field was read while
      nothing reads it, and the record's own form is six fields;
    - `format` is the PREVIOUS literal, `implementation-identity:1` — that form cannot say which
      third-party versions produced its output, and it is refused with its repair named: a rebuild
      through the `[version_stacking]` table's `rerun_rules` list, which loses no computed result because
      every rule at that commit persists `implementation = "stub"`;
    - `format` is absent or is any other literal — the file was written against a form this code does not
      read, and reading it optimistically is the silent misread the header exists to prevent;
    - `system`, `implementation` or `code_version` is absent, is not text, or is EMPTY — the whole reason
      the persisted form exists is that a run can name its producer later, and an empty field names
      nothing while still looking like a record;
    - `package_versions` is absent, is not one object, or holds a version that is not non-empty text —
      the field is the versions that produced the output, and an identity that omits it would compare
      equal to one whose packages differ;
    - `seed_origin` is ABSENT, or is neither `null` nor an object `SeedOrigin.from_document` reads — the
      key is present in every file this form writes, so an absent one was written by a writer that
      predates the field, and admitting it would make "no origin" and "an origin nothing wrote"
      indistinguishable. The object's own defects are `from_document`'s refusals, re-raised here under
      this module's class with the file named.

    The pairs are returned SORTED by distribution whatever order the file's object holds, because a JSON
    object's key order is not part of its meaning and two identities that name the same versions must
    compare equal.

    A field of whitespace-only text is ADMITTED, because the form's rule is emptiness and inventing a
    trimming rule here would refuse a value the writer never agreed was invalid. That is a stated bound
    rather than an oversight.

    Deliberately NOT wrapped: an unreadable path. `Path.read_text` raises the operating system's error,
    which already names the file, and a missing identity file is a missing file at a path the caller
    chose. A file that is not UTF-8 text IS refused here, under this module's class and with the path,
    because the interpreter's `UnicodeDecodeError` names a byte offset and a codec and no file.
    """
    target = Path(path)

    try:
        text = target.read_text(encoding="utf-8")
    except UnicodeDecodeError as error:
        raise ProvenanceError(
            f"identity record {target} is not UTF-8 text, so there is nothing to read: {error}"
        ) from error

    try:
        document = json.loads(text)
    except json.JSONDecodeError as error:
        raise ProvenanceError(
            f"identity record {target} is not valid JSON, so there is nothing to read: {error}"
        ) from error

    if not isinstance(document, dict):
        raise ProvenanceError(
            f"identity record {target} is {document!r}: the persisted form is ONE JSON object carrying "
            f"{', '.join(repr(name) for name in _IDENTITY_FIELDS)}, and an array or a scalar names no "
            "producer"
        )

    for key in document:
        if key not in _IDENTITY_FIELDS:
            raise ProvenanceError(
                f"identity record {target} carries the key {key!r}: the form is exactly "
                f"{', '.join(repr(name) for name in _IDENTITY_FIELDS)}, so a key it does not name is a "
                "field the producer believed was read while nothing reads it"
            )

    declared = document.get("format")
    if declared == _PREVIOUS_IDENTITY_RULE:
        raise ProvenanceError(
            f"identity record {target} declares format = {_PREVIOUS_IDENTITY_RULE!r}, the form that could not "
            "say which third-party package versions produced its output: rebuild the rule through the "
            "`rerun_rules` list of the main configuration's [version_stacking] table "
            "(version_stacking.rerun_rules), which records a current identity beside new outputs and loses no "
            "computed result, because every rule persists implementation = 'stub' at the commit that wrote "
            "this file"
        )
    if declared != IDENTITY_RULE:
        raise ProvenanceError(
            f"identity record {target} declares format = {declared!r}: the persisted form "
            f"must declare format = {IDENTITY_RULE!r}, the version header that makes a later change to the "
            "record's fields loud rather than silently misread"
        )

    values: dict[str, str] = {}
    for name in ("system", "implementation", "code_version"):
        value = document.get(name)
        if not isinstance(value, str) or not value:
            raise ProvenanceError(
                f"identity record {target} field {name!r} is {value!r}: the field is the non-empty text its "
                "producer declared, and an absent or empty one names no producer, which is the one fact "
                "the record exists to carry; write the record with persist_identity"
            )
        values[name] = value

    raw_packages = document.get("package_versions")
    if not isinstance(raw_packages, dict):
        raise ProvenanceError(
            f"identity record {target} field 'package_versions' is {raw_packages!r}: the field is ONE JSON "
            "object of distribution name to installed version, empty for a producer that imports no "
            "third-party package, and an absent or non-object one cannot be compared with another identity"
        )
    package_versions: list[tuple[str, str]] = []
    for distribution, version in raw_packages.items():
        if not isinstance(version, str) or not version:
            raise ProvenanceError(
                f"identity record {target} field 'package_versions' gives {distribution!r} the version "
                f"{version!r}: a version is the non-empty text the environment reports, and a value of "
                "another kind names no installed package"
            )
        package_versions.append((distribution, version))

    if "seed_origin" not in document:
        raise ProvenanceError(
            f"identity record {target} omits the key 'seed_origin': every file this form writes carries it, "
            "as the drawing rule's origin object or as null for a rule that drew nothing, and an absent key "
            "was written by a writer that predates the field; write the record with persist_identity"
        )
    raw_origin = document["seed_origin"]
    seed_origin: SeedOrigin | None = None
    if raw_origin is not None:
        try:
            seed_origin = SeedOrigin.from_document(raw_origin, f"identity record {target} field 'seed_origin'")
        except SeedOriginError as error:
            raise ProvenanceError(str(error)) from error

    return PersistedIdentity(
        identity=ImplementationIdentity(
            system=values["system"],
            implementation=values["implementation"],
            code_version=values["code_version"],
            package_versions=tuple(sorted(package_versions)),
        ),
        seed_origin=seed_origin,
    )
