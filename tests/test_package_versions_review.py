"""Check, from the criterion's side, that package versions are part of every identity form and that each previous form is refused with its repair.

The checks here are written independently of the build tests: they approach the same behaviour through
other doors (an unordered or lazy declaration, a file whose object order differs from the sorted one, the
override path that records a mixed system, the provenance and selection readers, and the three version
literals) so that a defect the build tests share with the code is still caught.
"""

from __future__ import annotations

import importlib.metadata
import json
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
    load_selection,
    persist_identity,
    read_identity,
    resolve_package_versions,
)
from multidriver_swg.run_configuration.provenance import IDENTITY_RULE
from multidriver_swg.run_configuration.selection_artifact import (
    SELECTION_RULE,
    SelectionArtifactError,
    UnsupportedSelectionVersionError,
)
from multidriver_swg.side_record import SideRecord
from multidriver_swg.workflow.exercised_set import (
    METADATA_FORMAT_VERSION,
    PROVENANCE_RULE,
    ExercisedSetError,
    build_provenance,
    mixed_systems,
    read_provenance,
    write_provenance,
)
from multidriver_swg.workflow.graph import GRAPH, IDENTITY_FILE
from multidriver_swg.workflow.run_start import RunStart

SYSTEM = "observed-record-assembly"

RULES = ("observed_record_pre_selection", "observed_record_assembly")

_SYSTEM_OF = {rule.name: rule.system for rule in GRAPH}

_OUTPUT_OF = {rule.name: rule.outputs[0] for rule in GRAPH}

# The compute-system tables every record here carries. These checks measure identities, so the tables'
# values are irrelevant; one value serves every construction, and the record cannot be built without it.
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


def _identity(packages: tuple[tuple[str, str], ...], system: str = SYSTEM) -> ImplementationIdentity:
    """Return an identity that differs from another only in the package versions it is given."""
    return ImplementationIdentity(system=system, implementation="stub", code_version="abc", package_versions=packages)


def _stage(working_directory: Path, rule: str, packages: tuple[tuple[str, str], ...]) -> str:
    """Write the engine record and the persisted identity of `rule`, and return the target the record names."""
    target = f"{rule}/{_OUTPUT_OF[rule]}"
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
    (working_directory / rule).mkdir(parents=True, exist_ok=True)
    persist_identity(working_directory / rule / IDENTITY_FILE, _identity(packages, _SYSTEM_OF[rule]), seed_origin=None)
    return target


def _run_start(targets: tuple[str, ...], *, allow_mixed: bool = False) -> RunStart:
    """Return a run-start record whose mixed-version override is `allow_mixed`."""
    return RunStart(
        main_configuration="/estate/run.toml",
        targets=targets,
        selection=None,
        judgement="kept-absent",
        compute_system_tables=_COMPUTE_SYSTEM_TABLES,
        allow_mixed_versions=allow_mixed,
    )


def test_resolution_accepts_any_collection_and_returns_the_sorted_installed_pairs():
    """Property: a tuple, a set and a generator of the same two names resolve to one sorted tuple of the environment's own versions.

    Class: the resolution criterion's positive arm, through three collection kinds the build test does not use.
    Why it is required: a declaration is a module constant, but nothing makes it a tuple; a resolution
    that depended on the order or the kind of the collection would record two different identities for
    one declaration.
    Reachability: the two distributions are ones the test environment must hold to import this package.
    Both-states anchor: the three inputs are one declaration in three containers and the output is one value.
    Killed by: returning the declaration's own order, or reading only a sequence.
    Second correct implementation: sorting before or after the lookup; the assertion reads the result.
    """
    expected = tuple(sorted((name, importlib.metadata.version(name)) for name in ("numpy", "pytest")))

    assert resolve_package_versions(("pytest", "numpy")) == expected
    assert resolve_package_versions({"pytest", "numpy"}) == expected
    assert resolve_package_versions(name for name in ("pytest", "numpy")) == expected
    assert resolve_package_versions(()) == ()


def test_a_persisted_identity_reads_back_equal_whatever_order_the_file_holds_its_packages(tmp_path: Path):
    """Property: an identity persisted with two packages reads back equal to itself, and the same file with its package object reversed reads back equal too.

    Class: the compared-identity criterion at the persistence boundary.
    Why it is required: equality over a tuple of pairs is order-sensitive, while a JSON object's key order
    is not part of its meaning; a reader that kept the file's order would call two rules built under the
    same libraries mixed.
    Reachability: the file is written by the public writer and read by the public reader.
    Both-states anchor: the two files hold the same two packages and differ only in key order.
    Killed by: a reader that builds the tuple in file order.
    Second correct implementation: sorting at read or at compare; the assertion reads the result.
    """
    identity = _identity((("numpy", "2.4.6"), ("pandas", "2.3.0")))
    path = tmp_path / IDENTITY_FILE
    persist_identity(path, identity, seed_origin=None)

    assert read_identity(path) == PersistedIdentity(identity=identity, seed_origin=None)

    document = json.loads(path.read_text(encoding="utf-8"))
    document["package_versions"] = dict(reversed(list(document["package_versions"].items())))
    path.write_text(json.dumps(document), encoding="utf-8")

    assert read_identity(path) == PersistedIdentity(identity=identity, seed_origin=None)


def test_a_declaration_that_names_a_distribution_twice_is_not_silently_changed_by_persisting(tmp_path: Path):
    """Property: an identity whose package versions name one distribution twice either is refused when persisted or reads back equal to what was persisted.

    Class: the resolution criterion's declared bound against the persisted form.
    Why it is required: the resolver reports a duplicated declaration twice by design, so the identity it
    builds can hold the same name twice; a writer that turns the pairs into a JSON object collapses them
    into one, and the identity read back would then differ from the one the producer declared without any
    refusal saying so.
    Reachability: the value is built by the public resolver from a declaration with a repeated name.
    Both-states anchor: the declaration is the same name twice, so any difference is the writer's collapse.
    Killed by: `dict(...)` over the pairs with no duplicate check.
    Second correct implementation: refusing at write, refusing at resolution, or writing a list.
    """
    declared = resolve_package_versions(["numpy", "numpy"])
    path = tmp_path / IDENTITY_FILE

    try:
        persist_identity(path, _identity(declared), seed_origin=None)
    except (ProvenanceError, ValueError):
        return

    assert read_identity(path).identity.package_versions == declared


def test_the_refusal_of_a_mixed_system_names_the_package_versions_of_both_rules(tmp_path: Path):
    """Property: the refusal for two rules that differ in package versions alone prints both rules' versions.

    Class: the mixed-system criterion's message arm.
    Why it is required: the operator reading the refusal has to see which libraries differ; a message that
    said only "unequal identities" with equal code versions printed beside it would point at nothing.
    Reachability: the refusal comes from `build_provenance` over files the test writes.
    Both-states anchor: every field but the package version is equal across the two rules.
    Killed by: a message built before the package versions joined the identity.
    Second correct implementation: any wording that contains both version strings.
    """
    targets = (
        _stage(tmp_path, "observed_record_pre_selection", (("numpy", "2.1.0"),)),
        _stage(tmp_path, "observed_record_assembly", (("numpy", "2.4.6"),)),
    )

    with pytest.raises(ExercisedSetError) as refused:
        build_provenance(tmp_path, targets, _run_start(targets), SideRecord({}))

    message = str(refused.value)
    assert "2.1.0" in message and "2.4.6" in message, message
    assert "allow_mixed_versions" in message, message


def test_the_override_records_each_rules_package_versions_and_names_the_mixed_system(tmp_path: Path):
    """Property: with the override on, the provenance file carries each rule's package versions, lists the system as mixed, and reads back through the file's reader.

    Class: the provenance-form criterion, through the override path the refusal tests do not take.
    Why it is required: under the override the file is the only place the two builds' libraries are
    recorded; a file that wrote the versions into the per-system entry alone would lose the difference.
    Reachability: the file is written by `write_provenance` from a record `build_provenance` returned.
    Both-states anchor: the two rules differ in one package version and the file shows both values.
    Killed by: omitting `package_versions` from the per-rule entries, or from the reader's key set.
    Second correct implementation: any layout the reader accepts that keeps both versions.
    """
    targets = (
        _stage(tmp_path, "observed_record_pre_selection", (("numpy", "2.1.0"),)),
        _stage(tmp_path, "observed_record_assembly", (("numpy", "2.4.6"),)),
    )
    persisted = {
        "observed_record_pre_selection": PersistedIdentity(_identity((("numpy", "2.1.0"),)), None),
        "observed_record_assembly": PersistedIdentity(_identity((("numpy", "2.4.6"),)), None),
    }
    record = build_provenance(tmp_path, targets, _run_start(targets, allow_mixed=True), SideRecord({}))
    path = tmp_path / "provenance.json"

    write_provenance(
        path,
        record,
        exercised=[SYSTEM],
        invocations=list(RULES),
        side_record=SideRecord({}),
        rule_identities=persisted,
        mixed_systems=mixed_systems(persisted),
    )
    document = read_provenance(path)

    assert document["format"] == PROVENANCE_RULE
    assert document["mixed_systems"] == [SYSTEM]
    rule_entries = document["rule_identities"]
    assert isinstance(rule_entries, dict)
    assert rule_entries["observed_record_pre_selection"]["package_versions"] == {"numpy": "2.1.0"}
    assert rule_entries["observed_record_assembly"]["package_versions"] == {"numpy": "2.4.6"}
    assert set(document["identities"][SYSTEM]) == {"implementation", "code_version", "package_versions"}


def test_the_provenance_reader_refuses_the_previous_form_and_an_identity_without_package_versions(tmp_path: Path):
    """Property: a provenance file whose format is the previous literal is refused, and a current-form file whose identity omits `package_versions` is refused naming the field.

    Class: the provenance-form criterion's refusal arms.
    Why it is required: a previous-form file read as the current one would drop the package versions
    silently, which is the defect the new literal exists to prevent.
    Reachability: both files are derived from one file the public writer produced and the public reader reads.
    Both-states anchor: each broken file differs from the valid one in exactly one place.
    Killed by: a reader that accepts the previous literal, or one that treats the third identity key as optional.
    Second correct implementation: any refusal that names the file; the assertions read the message.
    """
    target = _stage(tmp_path, "observed_record_assembly", (("numpy", "2.4.6"),))
    persisted = {"observed_record_assembly": PersistedIdentity(_identity((("numpy", "2.4.6"),)), None)}
    record = build_provenance(tmp_path, (target,), _run_start((target,)), SideRecord({}))
    path = tmp_path / "provenance.json"
    write_provenance(
        path,
        record,
        exercised=[SYSTEM],
        invocations=["observed_record_assembly"],
        side_record=SideRecord({}),
        rule_identities=persisted,
    )
    read_provenance(path)
    valid = json.loads(path.read_text(encoding="utf-8"))

    previous = dict(valid, format="end-of-run-provenance:2")
    path.write_text(json.dumps(previous), encoding="utf-8")
    with pytest.raises(ExercisedSetError) as refused_format:
        read_provenance(path)
    assert "end-of-run-provenance:4" in str(refused_format.value), str(refused_format.value)

    stripped = json.loads(json.dumps(valid))
    del stripped["identities"][SYSTEM]["package_versions"]
    path.write_text(json.dumps(stripped), encoding="utf-8")
    with pytest.raises(ExercisedSetError) as refused_field:
        read_provenance(path)
    assert "package_versions" in str(refused_field.value), str(refused_field.value)


def test_a_previous_form_identity_in_a_working_directory_reaches_the_end_of_run_step_with_its_repair(tmp_path: Path):
    """Property: an `implementation-identity:1` file beside a rule's outputs makes `build_provenance` refuse, and the refusal still names the rebuild that repairs it.

    Class: the identity-form criterion reached through the end-of-run reader instead of the file reader.
    Why it is required: the refusal is only useful where an operator meets it; the end-of-run step wraps
    unreadable files, and a wrap that replaced the message would drop the repair.
    Reachability: the file is the one the end-of-run step reads for the rule's producing record.
    Both-states anchor: the same rule's identity is first written validly, then replaced by the old form.
    Killed by: wrapping the reader's refusal in a message without the repair.
    Second correct implementation: letting the reader's own error through, or wrapping and quoting it.
    """
    target = _stage(tmp_path, "observed_record_assembly", ())
    identity_path = tmp_path / "observed_record_assembly" / IDENTITY_FILE
    document = json.loads(identity_path.read_text(encoding="utf-8"))
    document["format"] = "implementation-identity:1"
    del document["package_versions"]
    identity_path.write_text(json.dumps(document), encoding="utf-8")

    with pytest.raises((ProvenanceError, ExercisedSetError)) as refused:
        build_provenance(tmp_path, (target,), _run_start((target,)), SideRecord({}))

    assert "version_stacking.rerun_rules" in str(refused.value), str(refused.value)


def test_the_three_forms_carry_their_moved_literals():
    """Property: the persisted identity, the end-of-run provenance and the selection document declare the literals the form table gives.

    Class: the form-literal criterion, read from each form's own constant.
    Why it is required: the literal is the one thing a reader of an old file compares; a form moved in
    behaviour but not in literal would be read optimistically.
    Reachability: each constant is the one its reader compares against.
    Both-states anchor: the three literals differ from their previous values, which the other tests refuse.
    Killed by: moving a form's fields without moving its header.
    Second correct implementation: none; the literals are the table's.
    """
    assert IDENTITY_RULE == "implementation-identity:3"
    assert PROVENANCE_RULE == "end-of-run-provenance:4"
    assert SELECTION_RULE == "modelled-selection:4"


_STAMPED = """rule = "modelled-selection:4"
selection = ["compound.rainfall_depth.gamma.identity", "compound.surge_height.lognormal.identity"]

[copula_input]
copula_input_values = "rank"

[[dependence]]
event_class = "compound"
marginals = ["compound.rainfall_depth.gamma.identity", "compound.surge_height.lognormal.identity"]

[dependence.fit_setting]
selection_criterion = "aic"
parametric_method = "mle"
tree_criterion = "tau"
select_trunc_lvl = true

[stamp.inputs]
source = "test"

[stamp.seeds.swg]
run_seed = 1
spawn_key = [458101277, 1142124451]
wildcards = {}
bit_generator = "PCG64"
extensions = []

[stamp.identities.swg]
system = "swg"
implementation = "vine"
code_version = "0"
"""


def test_a_current_selection_stamp_carries_package_versions_and_refuses_a_stamp_without_them(tmp_path: Path):
    """Property: a `modelled-selection:4` document whose stamp identity holds a package table loads and exposes the parsed pairs, and the same document without the table is refused naming the field.

    Class: the selection-form criterion's positive and negative arms through the public loader.
    Why it is required: the stamp is what says which libraries produced the selection; a document that
    could omit the table would be indistinguishable from one written by a producer that used none.
    Reachability: both documents are files read by `load_selection`.
    Both-states anchor: the two documents differ by the one `package_versions` line.
    Killed by: making the stamp's fourth identity field optional, or reading it without a type check.
    Second correct implementation: any refusal that names the field; the assertions read the message.
    """
    with_packages = tmp_path / "with.toml"
    with_packages.write_text(_STAMPED + 'package_versions = { pandas = "2.3.0", numpy = "2.4.6" }\n', encoding="utf-8")

    artifact = load_selection(with_packages)

    assert artifact.stamp.identities["swg"].package_versions == (("numpy", "2.4.6"), ("pandas", "2.3.0"))

    without = tmp_path / "without.toml"
    without.write_text(_STAMPED, encoding="utf-8")

    with pytest.raises(SelectionArtifactError) as refused:
        load_selection(without)
    assert "package_versions" in str(refused.value), str(refused.value)
    assert not isinstance(refused.value, UnsupportedSelectionVersionError)
