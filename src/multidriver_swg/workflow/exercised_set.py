"""The exercised set: which systems a run's outputs came from, read from the engine's own records.

A run's provenance record is only as true as the set of systems it is checked against. A set derived from
the graph's table says which systems COULD have run; a set derived from the run's target list says which
systems the run asked for; neither says which systems produced the files that are on disk now. The engine
already knows that last fact: it writes one metadata record per output file, naming the rule that wrote it.
This module reads those records, so the exercised set is the set of producers of the files the run's
final rule depends on, and a producer is named because a record says it produced something rather than
because a list says it was meant to.

The set is CUMULATIVE by construction. The metadata store outlives an invocation, so an output kept from an
earlier invocation still names its producer, and that producer is exercised by the run the output belongs
to. The rules that ran in THIS invocation are a different, smaller fact; `invocation_rules` states it and
the record carries it as an informational field that no check reads.

The target list is the end-of-run rule's OWN input list, passed in by the caller and never recomputed
here. Whatever the rule waits on is what the set is read over, so a run that ends with fewer targets names
exactly the producers of those targets, and a later change to how that input list is computed changes no
line of this module. The end-of-run record's own output is never among the targets: its metadata record
does not exist while its rule runs.

The record is read from the engine's store layout, which the engine owns and may change. That is why the
reader refuses a record whose format version is not the one this module was written against: a changed
layout is then a refusal naming the file and the version, and never a record misread as another one.

The provenance file written into the end-of-run record is one JSON object with a closed key set, and this
module holds its writer and its only reader, so the form is enforced in one place.

The seed table of the provenance file holds an origin per DRAWING rule, read from the same identity
files: a rule that constructed a generator beside its identity wrote the origin there, and a rule that drew
nothing wrote none, so the table names exactly the rules that drew and carries no entry for the rest. The
origin object is the seed-origin form `SeedOrigin.from_document` reads, and that parser is the one this
module's reader and writer both go through.

Not established: that the metadata store reads the same way inside a scheduler job as on the driver. The
tests read it on the driver, and what a job sees is a cluster measurement.
"""

from __future__ import annotations

import json
import os
from base64 import urlsafe_b64encode
from collections.abc import Iterable, Mapping
from dataclasses import replace
from pathlib import Path

from multidriver_swg.run_configuration.provenance import (
    ImplementationIdentity,
    PersistedIdentity,
    ProvenanceRecord,
    capture,
    read_identity,
    require_complete,
)
from multidriver_swg.run_configuration.seed_propagation import SeedOrigin, SeedOriginError
from multidriver_swg.side_record import SideRecord
from multidriver_swg.workflow.graph import GRAPH, IDENTITY_FILE
from multidriver_swg.workflow.run_start import RUN_START_FILE, RunStart

STUB_IMPLEMENTATION = "stub"

# The record format the engine writes at the version this module was written against. A record carrying
# another number was written by an engine whose layout this reader has not been checked against.
METADATA_FORMAT_VERSION = 6

# The provenance file's name inside the end-of-run record, and the literal its `format` key carries. The
# literal is compared as an exact string, so a later change to the file's keys is loud rather than
# silently misread by an older reader.
PROVENANCE_FILE = "provenance.json"

# Seed origins now include object-stream extensions.
PROVENANCE_RULE = "end-of-run-provenance:4"

_PROVENANCE_KEYS = (
    "format",
    "inputs",
    "seeds",
    "identities",
    "exercised_systems",
    "invocation_rules",
    "side_record",
    "rule_identities",
    "mixed_systems",
)

_IDENTITY_KEYS = ("implementation", "code_version", "package_versions")

# The engine's metadata directory, relative to its working directory.
_METADATA_DIRECTORY = Path(".snakemake") / "metadata"

# The engine's limit when the filesystem reports none.
_DEFAULT_NAME_MAX = 255


class ExercisedSetError(Exception):
    """A metadata record, identity or provenance file this module refuses, with the file named.

    Deliberately NOT derived from `KeyError`: the message is the reader's recovery path, and a `KeyError`
    renders it inside repr quotes.
    """


def _record_path(working_directory: Path, target: str) -> Path:
    """Return the file the engine keeps `target`'s metadata record in, built the way the engine builds it.

    The identifier is the URL-safe base64 of the target's text. An identifier longer than a file name may be
    is split into segments one character shorter than the longest name the filesystem allows; every segment
    but the last is prefixed with `@` and used as a directory, and the last is the file. The `@` cannot
    occur in base64 text, which is what keeps a directory and a file of one parent from sharing a name.
    """
    metadata_directory = working_directory / _METADATA_DIRECTORY
    name_max = _DEFAULT_NAME_MAX
    if os.name == "posix":
        name_max = os.pathconf(metadata_directory, "PC_NAME_MAX") or _DEFAULT_NAME_MAX
    identifier = urlsafe_b64encode(target.encode()).decode()
    segment = name_max - 1
    parts = [identifier[start : start + segment] for start in range(0, len(identifier), segment)]
    return metadata_directory.joinpath(*(["@" + part for part in parts[:-1]] + [parts[-1]]))


def _read_record(working_directory: Path, target: str) -> tuple[Path, dict[str, object]]:
    """Return the record file for `target` and its parsed content, refusing every record the engine did not complete.

    Each refusal names the target and the file, because the reader is looking at an engine-written file it
    cannot repair and the recovery is to find the run that should have written it.
    """
    metadata_directory = working_directory / _METADATA_DIRECTORY
    if not metadata_directory.is_dir():
        raise ExercisedSetError(
            f"target {target!r}: the engine wrote no metadata record for this output, and its metadata "
            f"directory {metadata_directory} does not exist"
        )
    path = _record_path(working_directory, target)
    if not path.is_file():
        raise ExercisedSetError(
            f"target {target!r}: the engine wrote no metadata record for this output; the record would be {path}"
        )
    try:
        text = path.read_text(encoding="utf-8")
        document = json.loads(text)
    except (UnicodeDecodeError, json.JSONDecodeError) as error:
        raise ExercisedSetError(
            f"target {target!r}: the metadata record {path} does not parse, so no producer can be read: {error}"
        ) from error
    if not isinstance(document, dict):
        raise ExercisedSetError(
            f"target {target!r}: the metadata record {path} is {document!r}, not one JSON object, so it names no producer"
        )
    version = document.get("record_format_version")
    if version != METADATA_FORMAT_VERSION:
        raise ExercisedSetError(
            f"target {target!r}: the metadata record {path} has record_format_version {version!r}; this reader "
            f"was written against version {METADATA_FORMAT_VERSION}, and an engine that changed the layout can "
            "change what a field means"
        )
    if document.get("incomplete") is not False:
        raise ExercisedSetError(
            f"target {target!r}: the metadata record {path} is marked incomplete ({document.get('incomplete')!r}), "
            "so the job that wrote the output did not finish"
        )
    return path, document


def producing_rules(working_directory: Path, targets: Iterable[str]) -> dict[str, str]:
    """Return, for each target, the name of the rule its metadata record says wrote it.

    The records are the engine's own, read at `{working_directory}/.snakemake/metadata`. A target whose
    record is missing, does not parse, carries another format version, is marked incomplete, or names a rule
    the graph does not hold is refused with `ExercisedSetError` naming the target and the file: a producer
    that cannot be named is a gap in the record, and a record with a silent gap would pass for a complete one.

    A rule the graph does not hold is refused because every identity read next is found under the rule's
    directory and every system is found through its row; a name outside the table has neither.
    """
    known = {rule.name for rule in GRAPH}
    producers: dict[str, str] = {}
    for target in targets:
        path, document = _read_record(working_directory, target)
        rule = document.get("rule")
        if not isinstance(rule, str) or rule not in known:
            raise ExercisedSetError(
                f"target {target!r}: the metadata record {path} names the rule {rule!r}, which is not a row of the "
                "graph: the rules the graph holds are " + ", ".join(repr(name) for name in sorted(known))
            )
        producers[target] = rule
    return producers


def exercised_systems(producers: Mapping[str, str]) -> frozenset[str]:
    """Return the owning system of each producing rule: the exercised set.

    `producers` is what `producing_rules` returns. A rule name the graph does not hold is refused, though
    `producing_rules` already refuses one, because this function is public and a caller may pass any mapping.
    """
    systems = {rule.name: rule.system for rule in GRAPH}
    exercised: set[str] = set()
    for target, rule in producers.items():
        if rule not in systems:
            raise ExercisedSetError(f"target {target!r}: {rule!r} is not a row of the graph, so it names no system")
        exercised.add(systems[rule])
    return frozenset(exercised)


def invocation_rules(working_directory: Path, producers: Mapping[str, str]) -> tuple[str, ...]:
    """Return the producing rules whose record's end time is at or after the run-start record's modification, in table order.

    The result is informational: the record carries it so a reader can tell what this invocation built from
    what it found already built, and no check reads it.

    The end time is read and the start time is not, because the engine's `starttime` field is null in every
    record a local run writes at the engine version this module was written against (measured: all thirteen
    records of one run held null), so it cannot say when a rule began. The `endtime` field is the
    modification time of the output the engine found when the job finished, and an output kept from an
    earlier invocation keeps its earlier modification time, so an end time at or after the run-start record
    means the rule wrote that output in this invocation.

    Its residual: under the command the pre-run step rewrites the run-start record immediately before the
    engine starts, so the comparison is exact; a direct engine invocation that reuses an earlier run-start
    record counts every rule run since that record was written, because nothing marks where an invocation
    began other than that file.

    A record with no numeric end time is refused, because a rule whose output time cannot be read is neither
    in nor out of this invocation, and a guess would be a silent claim.
    """
    boundary = (working_directory / RUN_START_FILE).stat().st_mtime
    started: set[str] = set()
    for target, rule in producers.items():
        path, document = _read_record(working_directory, target)
        endtime = document.get("endtime")
        if isinstance(endtime, bool) or not isinstance(endtime, int | float):
            raise ExercisedSetError(
                f"target {target!r}: the metadata record {path} has endtime {endtime!r}, not a number, so "
                f"whether rule {rule!r} ran in this invocation cannot be read"
            )
        if endtime >= boundary:
            started.add(rule)
    return tuple(rule.name for rule in GRAPH if rule.name in started)


def rule_identities(working_directory: Path, producers: Mapping[str, str]) -> dict[str, PersistedIdentity]:
    """Return what each producing rule persisted, in table order: the one reader of the persisted identities.

    `producers` is what `producing_rules` returns. For each distinct producing rule the persisted form is
    read from `{working_directory}/{rule}/implementation_identity.json`, the file the rule wrote beside its
    outputs. An unreadable file is refused with `ExercisedSetError` naming the rule and the file, because
    the system that produced the rule's outputs is then unnamed; and an identity whose `system` is not the
    row's owning system is refused, because the file says which system produced the rule's output, and a
    rule row and an identity that disagree describe two different runs.

    Each value is the whole `PersistedIdentity` — the compared identity and the seed origin beside it —
    rather than the identity alone, because the origin is what the record's `seeds` table is built from and
    a reader that returned only the identity would drop every origin in the run with nothing saying so.

    The result is keyed by RULE, not by system: a system may own several rules, and two of them may have
    been built at different commits, so a mapping keyed by system would silently keep one of them.
    """
    systems = {rule.name: rule.system for rule in GRAPH}
    producing = set(producers.values())
    identities: dict[str, PersistedIdentity] = {}
    for rule_name in (rule.name for rule in GRAPH if rule.name in producing):
        identity_path = working_directory / rule_name / IDENTITY_FILE
        try:
            persisted = read_identity(identity_path)
        except OSError as error:
            raise ExercisedSetError(
                f"rule {rule_name!r}: its identity file {identity_path} cannot be read, so the system that "
                f"produced its outputs is unnamed: {error}"
            ) from error
        if persisted.identity.system != systems[rule_name]:
            raise ExercisedSetError(
                f"rule {rule_name!r}: its identity file {identity_path} names the system "
                f"{persisted.identity.system!r}, but the graph's row for the rule gives {systems[rule_name]!r}"
            )
        identities[rule_name] = persisted
    return identities


def mixed_systems(rule_identities: Mapping[str, PersistedIdentity]) -> tuple[str, ...]:
    """Return, sorted, every system whose rules' identities are not all equal: the one derivation of the mixed set.

    The identities are grouped by the owning system of each rule's graph row, and only the compared
    identity is grouped: the seed origin a drawing rule persists beside it is deliberately outside the
    comparison, because two drawing rules of one system differ in their spawn keys by construction and a
    system that drew would otherwise be refused as mixed for drawing. A system with one rule, or whose
    rules persisted equal identities, is not mixed. A rule name the graph does not hold is refused,
    because it names no system to group under.
    """
    systems = {rule.name: rule.system for rule in GRAPH}
    grouped: dict[str, dict[str, ImplementationIdentity]] = {}
    for rule_name, persisted in rule_identities.items():
        if rule_name not in systems:
            raise ExercisedSetError(f"{rule_name!r} is not a row of the graph, so its identity names no system")
        grouped.setdefault(systems[rule_name], {})[rule_name] = persisted.identity
    return tuple(
        sorted(system for system, identities in grouped.items() if len(set(_beside_real_body(identities).values())) > 1)
    )


def _beside_real_body(identities: Mapping[str, ImplementationIdentity]) -> dict[str, ImplementationIdentity]:
    """Return `identities` with each stub's implementation and packages read as the system's real body's.

    A stub names no implementation and no package, so beside a row with a real body it is the same build whenever its
    code version is the same: the system is part real and part stub while its plan is built row by row, and that is
    not a mix of versions. A stub at another code version still differs, so the refusal keeps its meaning. A system
    with no real body is compared as it stands.
    """
    real = next((entry for entry in identities.values() if entry.implementation != STUB_IMPLEMENTATION), None)
    if real is None:
        return dict(identities)
    return {
        rule: entry
        if entry.implementation != STUB_IMPLEMENTATION
        else replace(entry, implementation=real.implementation, package_versions=real.package_versions)
        for rule, entry in identities.items()
    }


def _identities_by_system(persisted: Mapping[str, PersistedIdentity]) -> dict[str, dict[str, ImplementationIdentity]]:
    """Group each producing rule's persisted identity under the system its graph row names."""
    systems = {rule.name: rule.system for rule in GRAPH}
    grouped: dict[str, dict[str, ImplementationIdentity]] = {}
    for rule_name, entry in persisted.items():
        grouped.setdefault(systems[rule_name], {})[rule_name] = entry.identity
    return grouped


def _mixed_refusal(
    working_directory: Path, system: str, rule_identities: Mapping[str, PersistedIdentity]
) -> ExercisedSetError:
    """Return the refusal naming two rules of `system` with unequal identities, both identity files and the override."""
    rules = [rule.name for rule in GRAPH if rule.system == system and rule.name in rule_identities]
    first = rules[0]
    second = next(rule for rule in rules if rule_identities[rule].identity != rule_identities[first].identity)

    def describe(rule: str) -> str:
        identity = rule_identities[rule].identity
        packages = (
            ", ".join(f"{distribution} {version}" for distribution, version in identity.package_versions) or "none"
        )
        return (
            f"rule {rule!r} ({working_directory / rule / IDENTITY_FILE}: implementation {identity.implementation!r}, "
            f"code version {identity.code_version!r}, package versions {packages})"
        )

    return ExercisedSetError(
        f"system {system!r} was built at mixed versions: {describe(first)} and {describe(second)} persisted "
        "unequal identities, so the run's record would name one identity for outputs two builds produced; "
        "the comparison reads implementation, code version and package versions, so a system whose rules "
        "differ in package versions ALONE is refused on the same ground as one whose code versions differ; "
        "set allow_mixed_versions = true in the [version_stacking] table of the main configuration to record "
        "every rule's identity and name the mixed systems instead, or rebuild every rule of the system at one "
        "version"
    )


def build_provenance(
    working_directory: Path,
    targets: Iterable[str],
    run_start: RunStart,
    side_record: SideRecord,
) -> ProvenanceRecord:
    """Return the run's provenance record, built from the identities its producers persisted.

    `targets` is the end-of-run rule's own input list. Each target's producing rule is read from the
    engine's metadata, each producing rule's identity from the file it persisted beside its outputs
    (`rule_identities`), and the record is captured from those identities and then checked complete
    against the exercised set read from the same records.

    When one system's rules persisted unequal identities (`mixed_systems`), the run is refused with
    `ExercisedSetError` naming two of that system's rules with unequal identities, both identity files and
    `allow_mixed_versions`, unless `run_start.allow_mixed_versions` is true. Under the override the record's
    entry for each system is the identity of its rule latest in the graph's table order, and the workflow's
    provenance file carries every rule's identity beside it (`write_provenance`).

    `side_record` is checked to be a `SideRecord` and is not captured here. The provenance file carries it
    under its own key, written unaltered by `write_provenance`, so capturing it also as an input would state
    it twice; checking it here refuses a wrong value before any file is written.

    The record's `inputs` carry the record's own `compute_system_tables` document, read from the record
    rather than from the configuration file it names: the configuration may have been edited since the step
    that prepared the run, and the file must name the run-level values the run was actually prepared with.

    The seeds are the origins the producers' own identity files carry, keyed by the producing rule: a rule
    that constructed a generator wrote its origin beside its identity, and a rule that drew nothing wrote
    `null`, so the mapping names exactly the rules that drew and carries no entry for the others. That is
    why an empty table is a fact rather than an omission — a run of the stubs draws nothing, and every
    identity file it writes says so.
    """
    if not isinstance(side_record, SideRecord):
        raise TypeError(
            f"build_provenance was given {type(side_record).__name__} rather than a SideRecord: the side "
            "record is the statement of which side each pair ran"
        )
    target_list = list(targets)
    producers = producing_rules(working_directory, target_list)
    persisted = rule_identities(working_directory, producers)
    mixed = mixed_systems(persisted)
    if mixed and not run_start.allow_mixed_versions:
        raise _mixed_refusal(working_directory, mixed[0], persisted)

    identities = {
        system: list(_beside_real_body(rules).values())[-1]
        for system, rules in _identities_by_system(persisted).items()
    }
    seeds = {rule_name: entry.seed_origin for rule_name, entry in persisted.items() if entry.seed_origin is not None}

    record = capture(
        inputs={
            "main_configuration": run_start.main_configuration,
            "targets": target_list,
            "selection": run_start.selection,
            "judgement": run_start.judgement,
            "compute_system_tables": run_start.compute_system_tables.to_document(),
        },
        seeds=seeds,
        identities=identities,
    )
    require_complete(record, exercised_systems(producers))
    return record


def write_provenance(
    path: Path,
    record: ProvenanceRecord,
    *,
    exercised: Iterable[str],
    invocations: Iterable[str],
    side_record: SideRecord,
    rule_identities: Mapping[str, PersistedIdentity] | None = None,
    mixed_systems: Iterable[str] = (),
) -> None:
    """Write the provenance file at `path`: the record, the exercised systems, this invocation's rules, the side record and every rule's identity.

    One JSON object whose keys are `format`, `inputs`, `seeds`, `identities` (each system's
    implementation, code version and package versions), `exercised_systems` (sorted), `invocation_rules`,
    `side_record`, `rule_identities` and `mixed_systems` (sorted). The side record is
    `side_record.as_mapping()`, unaltered, because the side-record contract requires a provenance record
    that carries its content to carry exactly that mapping. `rule_identities` is each producing rule's
    identity in the same three fields, keyed by rule, or `null` when the caller passed none, which means
    "not recorded by this caller"; `mixed_systems` lists the systems whose rules' identities differ. The
    file is written whole and replaces whatever held the path.

    `seeds` is each drawing rule's origin written as the five-key object `SeedOrigin.to_document` returns,
    keyed by the producing rule, so a reader of the file replays a rule's stream through the same object
    the identity file beside the output carries. A rule that drew nothing has no entry, which is why the
    table may be empty.

    Each identity's `package_versions` is written as one JSON object of distribution to version, the form
    the persisted identity beside the outputs carries, so a reader of either file reads the same field the
    same way. A stub's empty tuple is written as `{}`: the producer used no third-party package, which is a
    fact and not an omission.
    """
    document = {
        "format": PROVENANCE_RULE,
        "inputs": dict(record.inputs),
        "seeds": {rule: origin.to_document() for rule, origin in record.seeds.items()},
        "identities": {
            system: {
                "implementation": identity.implementation,
                "code_version": identity.code_version,
                "package_versions": dict(sorted(identity.package_versions)),
            }
            for system, identity in sorted(record.identities.items())
        },
        "exercised_systems": sorted(exercised),
        "invocation_rules": list(invocations),
        "side_record": side_record.as_mapping(),
        "rule_identities": None
        if rule_identities is None
        else {
            rule: {
                "implementation": persisted.identity.implementation,
                "code_version": persisted.identity.code_version,
                "package_versions": dict(sorted(persisted.identity.package_versions)),
            }
            for rule, persisted in rule_identities.items()
        },
        "mixed_systems": sorted(mixed_systems),
    }
    path.write_text(json.dumps(document, indent=2) + "\n", encoding="utf-8")


def read_provenance(path: Path) -> dict[str, object]:
    """Return the provenance file's one JSON object, refusing a document outside the form with the key and the file named.

    The refusals: a file that is not UTF-8 JSON or not one object; a key the form does not name, or one of
    the nine it does name that is absent; a `format` other than `PROVENANCE_RULE`; and a key whose value is
    not the kind the form gives it (a mapping for `inputs`, `seeds`, `identities` and `side_record` — each
    `seeds` entry a seed-origin object `SeedOrigin.from_document` reads and each identity a mapping of
    exactly an implementation, a code version and an object of non-empty text versions — a mapping of such
    identities or `null` for `rule_identities`, and a list of text for `exercised_systems`,
    `invocation_rules` and `mixed_systems`). This is the form's only reader, so a consumer never parses the
    file itself. The previous `end-of-run-provenance:3` is refused with the end-of-run step named
    as the repair: that step writes the current five-key origins.

    Each `seeds` entry is parsed rather than type-tested here, so the file cannot be read as carrying an
    origin the one parser would refuse — an integer where an object belongs is the defect that reads as a
    seed and replays nothing. The parsed origins are DISCARDED: this function returns the document as the
    file holds it, and a caller that wants an origin reads it through `SeedOrigin.from_document` itself.
    """
    try:
        document = json.loads(path.read_text(encoding="utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as error:
        raise ExercisedSetError(f"provenance file {path} is not valid UTF-8 JSON: {error}") from error
    if not isinstance(document, dict):
        raise ExercisedSetError(f"provenance file {path} is {document!r}, not one JSON object")
    for key in document:
        if key not in _PROVENANCE_KEYS:
            raise ExercisedSetError(
                f"provenance file {path} carries the key {key!r}: the form is exactly "
                + ", ".join(repr(name) for name in _PROVENANCE_KEYS)
            )
    for key in _PROVENANCE_KEYS:
        if key not in document:
            raise ExercisedSetError(f"provenance file {path} omits the key {key!r}")
    if document["format"] == "end-of-run-provenance:3":
        raise ExercisedSetError(
            f"provenance file {path} declares 'end-of-run-provenance:3': rerun the end-of-run step "
            "to write a new provenance file carrying five-key seed origins"
        )
    if document["format"] != PROVENANCE_RULE:
        raise ExercisedSetError(
            f"provenance file {path} key 'format' is {document['format']!r}: the form declares {PROVENANCE_RULE!r}"
        )
    for key in ("inputs", "seeds", "identities", "side_record"):
        if not isinstance(document[key], dict):
            raise ExercisedSetError(f"provenance file {path} key {key!r} is {document[key]!r}, not a mapping")
    for rule, origin in document["seeds"].items():
        try:
            SeedOrigin.from_document(origin, f"provenance file {path} key 'seeds' entry {rule!r}", four_key_form=False)
        except SeedOriginError as error:
            raise ExercisedSetError(str(error)) from error
    for key in ("exercised_systems", "invocation_rules", "mixed_systems"):
        value = document[key]
        if not isinstance(value, list) or not all(isinstance(item, str) for item in value):
            raise ExercisedSetError(f"provenance file {path} key {key!r} is {value!r}, not a list of text")
    rule_identities_value = document["rule_identities"]
    if rule_identities_value is not None and not isinstance(rule_identities_value, dict):
        raise ExercisedSetError(
            f"provenance file {path} key 'rule_identities' is {rule_identities_value!r}, neither a mapping nor null"
        )
    for key in ("identities", "rule_identities"):
        for name, identity in (document[key] or {}).items():
            if not isinstance(identity, dict) or tuple(sorted(identity)) != tuple(sorted(_IDENTITY_KEYS)):
                raise ExercisedSetError(
                    f"provenance file {path} key {key!r} entry {name!r} is {identity!r}: each identity is "
                    "a mapping of exactly " + " and ".join(repr(identity_key) for identity_key in _IDENTITY_KEYS)
                )
            packages = identity["package_versions"]
            if not isinstance(packages, dict) or not all(
                isinstance(version, str) and version for version in packages.values()
            ):
                raise ExercisedSetError(
                    f"provenance file {path} key {key!r} entry {name!r} gives 'package_versions' "
                    f"{packages!r}: the field is one object of distribution name to installed version, empty "
                    "for a producer that used no third-party package, and a version that is not non-empty "
                    "text names no installed package"
                )
    return document
