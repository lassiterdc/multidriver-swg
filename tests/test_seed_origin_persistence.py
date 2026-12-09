"""Check that a drawing rule's seed origin is persisted beside its identity and never inside the compared identity.

A seed origin answers a question an integer cannot: `12` says nothing about which rule drew or which job
of it, so a record naming the integer replays no stream. The origin is therefore a value with four parts,
it is written beside the identity rather than into it, and the compared identity deliberately excludes it
— the spawn keys of two drawing rules differ by construction, so a system whose two rules drew would be
refused as mixed the moment its origins joined its identities. Each check below is written against the
wrong implementation that would pass every other check in the package: an origin read as a bare integer,
an origin that is a field of the identity, a seeds table that refuses to be empty, and a provenance or
stamp reader that type-tests a seeds entry instead of parsing it.

The checks are independent of the build tests: they reach the same behaviour through the public readers
and writers of the identity file, the provenance file and the selection document, and through
`build_provenance` over a synthetic run, so a defect the build tests share with the code is still caught.

Every check names the wrong implementation it is red under, because a check that cannot fail for the
reason it claims constrains nothing.
"""

from __future__ import annotations

import json
import tomllib
from base64 import urlsafe_b64encode
from pathlib import Path

import pytest

from multidriver_swg.run_configuration import (
    ComputeSystemTables,
    EventOccurrenceModellingConfiguration,
    ImplementationIdentity,
    MarginalDistributionFittingConfiguration,
    PersistedIdentity,
    ProvenanceError,
    SeedOrigin,
    load_selection,
    persist_identity,
    read_identity,
    seeded_generator,
)
from multidriver_swg.run_configuration.provenance import IDENTITY_RULE
from multidriver_swg.run_configuration.selection_artifact import SelectionArtifactError
from multidriver_swg.side_record import SideRecord
from multidriver_swg.workflow.exercised_set import (
    METADATA_FORMAT_VERSION,
    PROVENANCE_FILE,
    ExercisedSetError,
    build_provenance,
    mixed_systems,
    read_provenance,
    rule_identities,
    write_provenance,
)
from multidriver_swg.workflow.graph import GRAPH, IDENTITY_FILE
from multidriver_swg.workflow.run_start import RunStart

# Two rows of ONE system, so the mixed check has a pair to compare and the same files can report one
# origin and one absent origin: the first draws, the second is a stub.
DRAWING_RULE = "observed_record_pre_selection"
STUB_RULE = "observed_record_licence"
SYSTEM = "observed-record-assembly"

SYSTEM_OF = {rule.name: rule.system for rule in GRAPH}
OUTPUT_OF = {rule.name: rule.outputs[0] for rule in GRAPH}

# The compute-system tables every record here carries. These checks measure origins, so the tables' values
# are irrelevant to them; one value serves every construction, and the record cannot be built without it.
_COMPUTE_SYSTEM_TABLES = ComputeSystemTables(
    marginal_distribution_fitting=MarginalDistributionFittingConfiguration(
        fit_metric_set="legacy-scales",
        gof_pvalue_calibration="legacy-screen",
        pvalue_thresholds=(0.05, 0.1),
    ),
    event_occurrence_modelling=EventOccurrenceModellingConfiguration(
        year_start="01-01",
        missing_day_limit=10,
        synthetic_years=1000,
        reserve=0.5,
        draw_limit=1000000,
    ),
)

# One drawing rule's origin, built by the module that builds a drawing rule's generator rather than by a
# hand-written object, so the value a test persists is the value a rule persists.
_SEED = seeded_generator(12345, "fit_marginals", {"event_class": "compound"})[1]


def _origin() -> SeedOrigin:
    """Return the drawing rule's origin, built once at import so a document and a value share one source."""
    return _SEED


def _identity(system: str = SYSTEM) -> ImplementationIdentity:
    """Return the compared identity both rules persist: equal, so only the origins differ."""
    return ImplementationIdentity(system=system, implementation="stub", code_version="abc123", package_versions=())


def _write_record(working_directory: Path, rule: str) -> str:
    """Write one engine metadata record for `rule`, and return the target it names."""
    target = f"{rule}/{OUTPUT_OF[rule]}"
    metadata = working_directory / ".snakemake" / "metadata"
    metadata.mkdir(parents=True, exist_ok=True)
    record = {
        "record_format_version": METADATA_FORMAT_VERSION,
        "rule": rule,
        "incomplete": False,
        "starttime": None,
        "endtime": 1.0,
    }
    (metadata / urlsafe_b64encode(target.encode()).decode()).write_text(json.dumps(record), encoding="utf-8")
    return target


def _write_identity(working_directory: Path, rule: str, seed_origin: SeedOrigin | None) -> None:
    """Persist `rule`'s identity beside its outputs, with `seed_origin` as the rule's own origin."""
    directory = working_directory / rule
    directory.mkdir(parents=True, exist_ok=True)
    persist_identity(directory / IDENTITY_FILE, _identity(SYSTEM_OF[rule]), seed_origin=seed_origin)


def _synthetic_run(working_directory: Path) -> tuple[str, str]:
    """Write one drawing rule and one stub of the same system, and return their two targets."""
    targets = (_write_record(working_directory, DRAWING_RULE), _write_record(working_directory, STUB_RULE))
    _write_identity(working_directory, DRAWING_RULE, _origin())
    _write_identity(working_directory, STUB_RULE, None)
    return targets


def _run_start(targets: tuple[str, ...]) -> RunStart:
    """Return a run-start record that refuses a mixed system, which is the default the checks want."""
    return RunStart(
        main_configuration="/estate/run.toml",
        targets=targets,
        selection=None,
        judgement="kept-absent",
        compute_system_tables=_COMPUTE_SYSTEM_TABLES,
        allow_mixed_versions=False,
    )


def test_two_rules_of_one_system_with_different_origins_are_not_mixed(tmp_path: Path):
    """Property: two rules of one system that persisted equal identities and DIFFERENT seed origins are not mixed, and their record carries the drawing rule's origin alone.

    Class: the drawing rule writes an origin, the stub writes `None`, and the compared identities are equal.
    Why it is required: the origins are persisted in the same file as the identity, so an implementation
    that made the origin a field of `ImplementationIdentity` would make frozen-dataclass equality read it,
    and a system that drew would be refused as mixed for drawing — the refusal exists for two builds, not
    for two streams. The mapping arm proves the same fact from the record's side: a seeds table that held
    the stub too would report an origin the stub never had.
    Reachability: `mixed_systems` and `build_provenance` are both exercised over the same files, so the
    admitted fact and the record built from it are shown against one run.
    Both-states anchor: the two origins differ and the two identities do not, so a mixed answer can come
    only from the origins.
    Killed by: adding `seed_origin` to `ImplementationIdentity`, grouping the whole `PersistedIdentity` in
    `mixed_systems`, or capturing a seeds entry for a rule whose origin is `None`.
    Second correct implementation: grouping the identity alone and capturing `{rule: origin}` for each
    non-`None` origin — the test reads the two answers, never how they are computed.
    """
    targets = _synthetic_run(tmp_path)
    persisted = rule_identities(tmp_path, {target: target.split("/", 1)[0] for target in targets})

    assert mixed_systems(persisted) == ()
    assert persisted[DRAWING_RULE].seed_origin == _origin()
    assert persisted[STUB_RULE].seed_origin is None

    record = build_provenance(tmp_path, targets, _run_start(targets), SideRecord({}))

    assert record.seeds == {DRAWING_RULE: _origin()}
    assert set(record.identities) == {SYSTEM}


def test_persist_identity_without_a_seed_origin_is_refused(tmp_path: Path):
    """Property: `persist_identity` called with no `seed_origin` raises `TypeError` and writes no file, and the same call with `None` writes one.

    Class: the required keyword omitted, then supplied explicitly.
    Why it is required: the keyword has no default on purpose. A default would let a rule body that
    stopped drawing go on writing the origin it used to have, which records a stream that no longer runs;
    and a rule that draws nothing has to say so rather than leave the file silent about it.
    Reachability: both calls are made on the same temporary path, so the absence of the file is shown
    against a writer that writes when it is given the argument.
    Both-states anchor: the two calls differ only in the argument, and one of them produces a file.
    Killed by: giving `seed_origin` a default, or accepting the omission and writing `null` for it.
    Second correct implementation: a keyword-only argument of any name carrying the same value — the test
    calls the documented one, so the name is part of the contract rather than of the assertion.
    """
    path = tmp_path / IDENTITY_FILE

    with pytest.raises(TypeError):
        persist_identity(path, _identity())  # type: ignore[call-arg]

    assert not path.exists()

    persist_identity(path, _identity(), seed_origin=None)

    assert path.is_file()


def test_the_persisted_identity_carries_the_origin_beside_the_compared_fields(tmp_path: Path):
    """Property: `read_identity` returns a `PersistedIdentity` whose origin round-trips, whose identity is the compared one, and whose file holds the origin as its own key; the same file with the key removed or the origin replaced by an integer is refused.

    Class: a conforming file, the same file without `seed_origin`, and the same file whose origin is `24`.
    Why it is required: both parts come from one file, and a reader that returned the identity alone would
    drop every origin in the run with nothing saying so. The absence arm is the form's closed key set: a
    file written before the key existed must be refused rather than read as "no origin", because that is
    the answer a stub's file gives deliberately.
    Reachability: every member is a file this test writes and reads through the public functions.
    Both-states anchor: the refused files differ from the admitted one in the origin's presence and kind
    alone, so the refusal is attributable to it.
    Killed by: returning the identity alone; making the key optional; type-testing the origin for
    `dict` instead of parsing it; or writing the origin inside the identity's own object.
    Second correct implementation: any placement of the origin under the form's own key, and any parse
    that reaches the shared parser — the test reads the returned value and the file's keys.
    """
    identity = _identity()
    path = tmp_path / IDENTITY_FILE
    persist_identity(path, identity, seed_origin=_origin())

    persisted = read_identity(path)

    assert persisted == PersistedIdentity(identity=identity, seed_origin=_origin())
    document = json.loads(path.read_text(encoding="utf-8"))
    assert document["format"] == IDENTITY_RULE
    assert document["seed_origin"] == _origin().to_document()
    assert set(document) == {"format", "system", "implementation", "code_version", "package_versions", "seed_origin"}

    absent = dict(document)
    del absent["seed_origin"]
    path.write_text(json.dumps(absent), encoding="utf-8")
    with pytest.raises(ProvenanceError) as missing:
        read_identity(path)
    assert "seed_origin" in str(missing.value), str(missing.value)

    misread = dict(document, seed_origin=24)
    path.write_text(json.dumps(misread), encoding="utf-8")
    with pytest.raises(ProvenanceError) as integer:
        read_identity(path)
    assert "seed_origin" in str(integer.value), str(integer.value)


def test_the_provenance_file_carries_the_drawing_rules_origin_and_no_entry_for_the_stub(tmp_path: Path):
    """Property: a provenance file built over one drawing rule and one stub carries `seeds` with exactly the drawing rule's key and its origin document, the empty case included; `read_provenance` refuses a seeds entry that is an integer.

    Class: a synthetic run of two rules of one system, then the same document with its one seeds entry
    replaced by an integer.
    Why it is required: the file is the run's closing record, so the origin it carries is what a later
    run replays from; an entry written as the bare integer would read as a seed and replay nothing, which
    is exactly the defect the origin form exists to close. The stub's absence is the second half: a rule
    that drew nothing must not be reported as having drawn.
    Reachability: the file is written by `write_provenance` from a record `build_provenance` returned and
    read by `read_provenance`, so both ends of the form are exercised.
    Both-states anchor: the refused document differs from the admitted one in one seeds entry's kind.
    Killed by: writing `record.seeds` as-is (a `SeedOrigin` is not JSON), dropping the entry, capturing
    an entry for the stub, or type-testing a seeds entry instead of parsing it.
    Second correct implementation: any layout the reader accepts that keeps the four-key object — the
    test compares the parsed document.
    """
    targets = _synthetic_run(tmp_path)
    record = build_provenance(tmp_path, targets, _run_start(targets), SideRecord({}))
    path = tmp_path / "end_of_run" / PROVENANCE_FILE
    path.parent.mkdir(parents=True)
    write_provenance(
        path,
        record,
        exercised=[SYSTEM],
        invocations=[DRAWING_RULE],
        side_record=SideRecord({}),
        rule_identities=rule_identities(tmp_path, {target: target.split("/", 1)[0] for target in targets}),
    )

    document = read_provenance(path)

    assert document["seeds"] == {DRAWING_RULE: _origin().to_document()}
    seeds = document["seeds"]
    assert isinstance(seeds, dict)
    assert set(seeds) == {DRAWING_RULE}

    broken = json.loads(json.dumps(document))
    broken["seeds"] = {DRAWING_RULE: 24}
    path.write_text(json.dumps(broken), encoding="utf-8")

    with pytest.raises(ExercisedSetError) as refused:
        read_provenance(path)
    assert DRAWING_RULE in str(refused.value), str(refused.value)


# The same origin as TOML, rendered from the value itself so the document and the value a rule builds
# cannot disagree about a key integer this file would otherwise have to restate.
_ORIGIN_TOML = (
    "[stamp.seeds.fit_marginals]\n"
    f"run_seed = {_origin().run_seed}\n"
    f"spawn_key = [{_origin().spawn_key[0]}, {_origin().spawn_key[1]}]\n"
    'wildcards = { event_class = "compound" }\n'
    f'bit_generator = "{_origin().bit_generator}"\n'
    "extensions = []\n"
)


def test_an_empty_seeds_table_in_a_stamp_loads_and_an_integer_entry_is_refused(tmp_path: Path):
    """Property: a `modelled-selection:4` document whose stamp carries an empty `seeds` table loads and its record carries no origin; the same document with an integer seeds entry is refused, and one with a whole origin entry carries the parsed `SeedOrigin`.

    Class: three documents over one conforming selection and dependence block, differing only in the
    stamp's seeds section.
    Why it is required: only a drawing rule records an origin, so an empty table is a conforming
    document — the refusal it used to meet made a hand-written selection, which has no producer and no
    stream, unwritable. The integer arm is the form's sharpest defect: an integer is what the earlier
    reading accepted, so admitting one is the silent misread the origin form exists to prevent.
    Reachability: all three documents are files read through `load_selection`, and the two admitted ones
    have their stamp read back.
    Both-states anchor: the documents differ in one section's content alone, so each answer is
    attributable to the seeds table.
    Killed by: refusing an empty `seeds` table; assembling the record from the raw tables so the integer
    reaches the record as an `int`; or parsing an origin without the `where` text that names the entry.
    Second correct implementation: any parse reaching the shared origin parser, and any empty mapping as
    the record's seeds — the test reads the record and the raised class.
    """
    empty = tmp_path / "empty.toml"
    empty.write_text(_selection_document(""), encoding="utf-8")
    artifact = load_selection(empty)
    assert artifact.stamp.seeds == {}

    whole = tmp_path / "whole.toml"
    whole.write_text(_selection_document(_ORIGIN_TOML), encoding="utf-8")
    assert load_selection(whole).stamp.seeds == {"fit_marginals": _origin()}

    integer = tmp_path / "integer.toml"
    integer.write_text(_selection_document("fit_marginals = 24\n"), encoding="utf-8")
    with pytest.raises(SelectionArtifactError) as refused:
        load_selection(integer)
    assert "fit_marginals" in str(refused.value), str(refused.value)


def _selection_document(seeds: str) -> str:
    """Return one conforming selection document whose stamp holds `seeds` as the text of its seeds section.

    `seeds` is the body under `[stamp.seeds]`, so the empty string declares the table with no entry in it.
    """
    return (
        'rule = "modelled-selection:4"\n'
        'selection = ["compound.rainfall_depth.gamma.identity", "compound.surge_height.lognormal.identity"]\n'
        "\n"
        '[copula_input]\ncopula_input_values = "rank"\n\n'
        "[[dependence]]\n"
        'event_class = "compound"\n'
        'marginals = ["compound.rainfall_depth.gamma.identity", "compound.surge_height.lognormal.identity"]\n'
        "\n"
        "[dependence.fit_setting]\n"
        'selection_criterion = "aic"\n'
        'parametric_method = "mle"\n'
        'tree_criterion = "tau"\n'
        "select_trunc_lvl = true\n"
        "\n"
        "[stamp.inputs]\n"
        'source = "test"\n'
        "\n"
        "[stamp.seeds]\n"
        f"{seeds}\n"
        "[stamp.identities.swg]\n"
        'system = "swg"\n'
        'implementation = "vine"\n'
        'code_version = "0"\n'
        'package_versions = { numpy = "2.4.6" }\n'
    )


def test_the_selection_document_fixture_is_valid_toml_and_carries_the_origin_it_states():
    """Property: the document builder's empty and whole forms both parse as TOML and declare the seeds table the stamp form requires.

    Class: the two fixtures the stamp check builds, parsed directly.
    Why it is required: a TOML document that failed to parse would be refused for its syntax rather than
    for its seeds table, and the stamp check would then pass while proving nothing about the form.
    Reachability: both fixtures are parsed here and asserted on their own keys.
    Both-states anchor: the empty form declares `seeds` with no entry and the whole form with one, which
    is the difference the stamp check turns on.
    Killed by: emitting `[stamp.seeds]` under a missing parent, or an entry whose every key is present
    but whose section is spelled another way.
    Second correct implementation: any spelling of the same document — the assertions read the parsed
    tables.
    """
    empty = tomllib.loads(_selection_document(""))
    whole = tomllib.loads(_selection_document(_ORIGIN_TOML))

    assert empty["stamp"]["seeds"] == {}
    assert whole["stamp"]["seeds"]["fit_marginals"]["run_seed"] == 12345
    assert whole["stamp"]["seeds"]["fit_marginals"]["bit_generator"] == "PCG64"
