"""Check the persisted seed origin from outside the module that wrote it: two drawing rules, closed refusals, the stamp's typed table.

The module's own test file shows one drawing rule beside one stub. These nodes widen it to the cases a
second correct implementation could still get wrong: two rules that both draw, an identity that differs
while the origin does not, every defect the shared parser must refuse in each of the three forms, and the
stub's own file.
"""

from __future__ import annotations

import dataclasses
import json
from base64 import urlsafe_b64encode
from pathlib import Path

import pytest

import multidriver_swg.run_configuration as run_configuration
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
from multidriver_swg.run_configuration.selection_artifact import SelectionArtifactError, UnstampedSelectionError
from multidriver_swg.side_record import SideRecord
from multidriver_swg.workflow import rule_runner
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
from multidriver_swg.workflow.rule_bodies import RULE_BODIES
from multidriver_swg.workflow.run_start import RUN_START_FILE, RunStart

SYSTEM = "observed-record-assembly"
FIRST = "observed_record_pre_selection"
SECOND = "observed_record_assembly"
THIRD = "observed_record_licence"

SYSTEM_OF = {rule.name: rule.system for rule in GRAPH}
OUTPUT_OF = {rule.name: rule.outputs[0] for rule in GRAPH}

# The compute-system tables every record here carries: these checks measure origins, so the tables' values
# are irrelevant to them, and one value serves every construction.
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

# Two origins from the one builder, for two rules of one system: the run seed is shared, the spawn keys differ.
ORIGIN_A = seeded_generator(7, FIRST, {})[1]
ORIGIN_B = seeded_generator(7, SECOND, {"event_class": "combined", "block": "3"})[1]


def _identity(code_version: str = "abc123", packages: tuple[tuple[str, str], ...] = ()) -> ImplementationIdentity:
    """Return an identity of the shared system with the given build and packages."""
    return ImplementationIdentity(
        system=SYSTEM, implementation="stub", code_version=code_version, package_versions=packages
    )


def _write_rule(working_directory: Path, rule: str, identity: ImplementationIdentity, origin: SeedOrigin | None) -> str:
    """Write an engine metadata record and an identity file for `rule`, and return the target the record names."""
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
    (working_directory / rule).mkdir(parents=True, exist_ok=True)
    persist_identity(working_directory / rule / IDENTITY_FILE, identity, seed_origin=origin)
    return target


def _run_start(targets: tuple[str, ...], *, allow_mixed: bool = False) -> RunStart:
    """Return a run-start record over `targets`."""
    return RunStart(
        main_configuration="/estate/run.toml",
        targets=targets,
        selection=None,
        judgement="kept-absent",
        compute_system_tables=_COMPUTE_SYSTEM_TABLES,
        allow_mixed_versions=allow_mixed,
    )


def _producers(targets: tuple[str, ...]) -> dict[str, str]:
    """Return the target-to-rule table the targets' records name."""
    return {target: target.split("/", 1)[0] for target in targets}


def test_two_drawing_rules_of_one_system_are_not_mixed_and_each_keeps_its_own_origin(tmp_path: Path):
    """Two rules of one system that both drew, with different origins and equal identities, are not mixed and the record keys each origin by its rule."""
    targets = (
        _write_rule(tmp_path, FIRST, _identity(), ORIGIN_A),
        _write_rule(tmp_path, SECOND, _identity(), ORIGIN_B),
    )
    assert ORIGIN_A != ORIGIN_B

    persisted = rule_identities(tmp_path, _producers(targets))
    record = build_provenance(tmp_path, targets, _run_start(targets), SideRecord({}))

    assert mixed_systems(persisted) == ()
    assert persisted[FIRST].seed_origin == ORIGIN_A
    assert persisted[SECOND].seed_origin == ORIGIN_B
    assert dict(record.seeds) == {FIRST: ORIGIN_A, SECOND: ORIGIN_B}


def test_an_identity_that_differs_is_still_mixed_whatever_the_origins_say(tmp_path: Path):
    """Two rules of one system that differ in code version are mixed whether their origins are equal or different, and a package difference is mixed too."""
    for origin_pair in ((ORIGIN_A, ORIGIN_A), (ORIGIN_A, ORIGIN_B), (None, ORIGIN_A)):
        directory = tmp_path / f"build-{len(list(tmp_path.iterdir()))}"
        directory.mkdir()
        targets = (
            _write_rule(directory, FIRST, _identity("abc123"), origin_pair[0]),
            _write_rule(directory, SECOND, _identity("def456"), origin_pair[1]),
        )
        assert mixed_systems(rule_identities(directory, _producers(targets))) == (SYSTEM,)
        with pytest.raises(ExercisedSetError) as refused:
            build_provenance(directory, targets, _run_start(targets), SideRecord({}))
        assert SYSTEM in str(refused.value) or FIRST in str(refused.value), str(refused.value)

    packages = tmp_path / "packages"
    packages.mkdir()
    targets = (
        _write_rule(packages, FIRST, _identity(packages=(("numpy", "2.4.6"),)), ORIGIN_A),
        _write_rule(packages, SECOND, _identity(packages=(("numpy", "2.4.7"),)), ORIGIN_A),
    )
    assert mixed_systems(rule_identities(packages, _producers(targets))) == (SYSTEM,)


def test_the_override_for_a_mixed_system_still_carries_every_drawing_rules_origin(tmp_path: Path):
    """With the mixed-version override the record is built and keeps the origin of each drawing rule beside the unequal identities."""
    targets = (
        _write_rule(tmp_path, FIRST, _identity("abc123"), ORIGIN_A),
        _write_rule(tmp_path, SECOND, _identity("def456"), ORIGIN_B),
        _write_rule(tmp_path, THIRD, _identity("abc123"), None),
    )

    record = build_provenance(tmp_path, targets, _run_start(targets, allow_mixed=True), SideRecord({}))

    assert dict(record.seeds) == {FIRST: ORIGIN_A, SECOND: ORIGIN_B}


def test_the_compared_identity_has_exactly_its_four_fields_and_the_pair_is_frozen():
    """The origin is not a field of the compared identity, and the pair the reader returns cannot be rebound."""
    names = [field.name for field in dataclasses.fields(ImplementationIdentity)]
    assert names == ["system", "implementation", "code_version", "package_versions"]

    pair = PersistedIdentity(identity=_identity(), seed_origin=None)
    with pytest.raises(dataclasses.FrozenInstanceError):
        pair.seed_origin = ORIGIN_A  # type: ignore[misc]
    assert "PersistedIdentity" in run_configuration.__all__


@pytest.mark.parametrize("value", [24, True, "origin", ["run_seed"], 0.5])
def test_persist_identity_refuses_a_seed_origin_that_is_neither_an_origin_nor_none(tmp_path: Path, value: object):
    """A value of another kind as `seed_origin` raises `TypeError` and writes no file."""
    path = tmp_path / IDENTITY_FILE

    with pytest.raises(TypeError):
        persist_identity(path, _identity(), seed_origin=value)  # type: ignore[arg-type]

    assert not path.exists()


def test_the_seed_origin_is_keyword_only_and_a_document_dict_is_not_an_origin(tmp_path: Path):
    """The origin cannot be passed positionally, and the dict form an origin serialises to is refused as the argument."""
    path = tmp_path / IDENTITY_FILE

    with pytest.raises(TypeError):
        persist_identity(path, _identity(), None)  # type: ignore[misc]
    with pytest.raises(TypeError):
        persist_identity(path, _identity(), seed_origin=ORIGIN_A.to_document())  # type: ignore[arg-type]

    assert not path.exists()


def test_an_origin_with_wildcards_given_out_of_order_round_trips_through_the_identity_file(tmp_path: Path):
    """An origin built from unsorted wildcards reads back equal, the file holds the wildcards as one object, and an empty set reads back empty."""
    _, origin = seeded_generator(99, "fit_marginals", {"z_last": "9", "a_first": "1"})
    path = tmp_path / IDENTITY_FILE

    persist_identity(path, _identity(), seed_origin=origin)

    document = json.loads(path.read_text(encoding="utf-8"))
    assert document["seed_origin"]["wildcards"] == {"a_first": "1", "z_last": "9"}
    assert document["seed_origin"]["spawn_key"] == list(origin.spawn_key)
    assert read_identity(path).seed_origin == origin
    assert read_identity(path).seed_origin.wildcards == (("a_first", "1"), ("z_last", "9"))  # type: ignore[union-attr]

    persist_identity(path, _identity(), seed_origin=ORIGIN_A)
    assert read_identity(path).seed_origin == ORIGIN_A
    assert read_identity(path).seed_origin.wildcards == ()  # type: ignore[union-attr]


def _defective_origins() -> dict[str, object]:
    """Return one origin document per defect the shared parser refuses, keyed by a readable name."""
    good = ORIGIN_A.to_document()
    return {
        "extra-key": {**good, "stream": "x"},
        "missing-run-seed": {key: value for key, value in good.items() if key != "run_seed"},
        "missing-bit-generator": {key: value for key, value in good.items() if key != "bit_generator"},
        "boolean-run-seed": {**good, "run_seed": True},
        "negative-run-seed": {**good, "run_seed": -1},
        "text-run-seed": {**good, "run_seed": "7"},
        "short-spawn-key": {**good, "spawn_key": [1]},
        "long-spawn-key": {**good, "spawn_key": [1, 2, 3]},
        "negative-spawn-key": {**good, "spawn_key": [1, -2]},
        "boolean-spawn-key": {**good, "spawn_key": [True, 2]},
        "numeric-wildcard-value": {**good, "wildcards": {"block": 3}},
        "list-wildcards": {**good, "wildcards": [["block", "3"]]},
        "empty-bit-generator": {**good, "bit_generator": ""},
        "scalar-origin": 24,
        "array-origin": [7, 1, 2],
        "text-origin": "PCG64",
        "boolean-origin": True,
    }


@pytest.mark.parametrize("name", sorted(_defective_origins()))
def test_a_defective_origin_in_an_identity_file_is_refused_naming_the_file_and_the_key(tmp_path: Path, name: str):
    """Each defect of the origin object is a provenance refusal that names the identity file and `seed_origin`."""
    path = tmp_path / IDENTITY_FILE
    persist_identity(path, _identity(), seed_origin=None)
    document = json.loads(path.read_text(encoding="utf-8"))
    document["seed_origin"] = _defective_origins()[name]
    path.write_text(json.dumps(document), encoding="utf-8")

    with pytest.raises(ProvenanceError) as refused:
        read_identity(path)

    assert IDENTITY_FILE in str(refused.value), str(refused.value)
    assert "seed_origin" in str(refused.value), str(refused.value)


def _provenance_file(working_directory: Path) -> Path:
    """Write a provenance file over two drawing rules and a stub of one system, and return its path."""
    targets = (
        _write_rule(working_directory, FIRST, _identity(), ORIGIN_A),
        _write_rule(working_directory, SECOND, _identity(), ORIGIN_B),
        _write_rule(working_directory, THIRD, _identity(), None),
    )
    record = build_provenance(working_directory, targets, _run_start(targets), SideRecord({}))
    path = working_directory / "end_of_run" / PROVENANCE_FILE
    path.parent.mkdir(parents=True)
    write_provenance(
        path,
        record,
        exercised=[SYSTEM],
        invocations=[FIRST, SECOND, THIRD],
        side_record=SideRecord({}),
        rule_identities=rule_identities(working_directory, _producers(targets)),
    )
    return path


def test_the_provenance_file_holds_one_origin_object_per_drawing_rule_and_none_for_the_stub(tmp_path: Path):
    """The written seeds table is the origin documents of the two drawing rules, keyed by rule, and the stub has no entry."""
    path = _provenance_file(tmp_path)

    document = read_provenance(path)

    assert document["seeds"] == {FIRST: ORIGIN_A.to_document(), SECOND: ORIGIN_B.to_document()}
    parsed = {
        rule: SeedOrigin.from_document(entry, "test", four_key_form=False) for rule, entry in document["seeds"].items()
    }
    assert parsed == {FIRST: ORIGIN_A, SECOND: ORIGIN_B}


@pytest.mark.parametrize("name", sorted(_defective_origins()))
def test_a_defective_origin_in_the_provenance_file_is_refused_naming_the_entry(tmp_path: Path, name: str):
    """The provenance reader refuses each defect the shared parser refuses, with the rule's entry named."""
    path = _provenance_file(tmp_path)
    document = json.loads(path.read_text(encoding="utf-8"))
    document["seeds"][FIRST] = _defective_origins()[name]
    path.write_text(json.dumps(document), encoding="utf-8")

    with pytest.raises(ExercisedSetError) as refused:
        read_provenance(path)

    assert FIRST in str(refused.value), str(refused.value)


def test_a_provenance_file_with_an_empty_seeds_table_is_read(tmp_path: Path):
    """A file whose seeds table is empty is a conforming file, because a run of rules that drew nothing records none."""
    path = _provenance_file(tmp_path)
    document = json.loads(path.read_text(encoding="utf-8"))
    document["seeds"] = {}
    path.write_text(json.dumps(document), encoding="utf-8")

    assert read_provenance(path)["seeds"] == {}


def _stamped_selection(
    seeds: str,
    identities: str = '[stamp.identities.swg]\nsystem = "swg"\nimplementation = "vine"\ncode_version = "0"\npackage_versions = { numpy = "2.4.6" }\n',
) -> str:
    """Return a selection document with a dependence block whose stamp holds `seeds` and `identities` as section text."""
    return (
        'rule = "modelled-selection:4"\n'
        'selection = ["combined.rainfall_depth.gamma.identity", "combined.surge_height.lognormal.identity"]\n'
        "\n"
        '[copula_input]\ncopula_input_values = "rank"\n\n'
        "[[dependence]]\n"
        'event_class = "combined"\n'
        'marginals = ["combined.rainfall_depth.gamma.identity", "combined.surge_height.lognormal.identity"]\n'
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
        f"{seeds}\n"
        f"{identities}"
    )


def _toml_value(value: object) -> str:
    """Return `value` as TOML inline text: tables as inline tables, lists, booleans, integers and text."""
    if isinstance(value, dict):
        return "{ " + ", ".join(f"{json.dumps(key)} = {_toml_value(item)}" for key, item in value.items()) + " }"
    if isinstance(value, list):
        return "[" + ", ".join(_toml_value(item) for item in value) + "]"
    return json.dumps(value)


def _origin_toml(origin: SeedOrigin, name: str = "fit_marginals", wildcard_text: str | None = None) -> str:
    """Return `origin` as a stamp seeds entry, with the wildcards table spelled as `wildcard_text` when given."""
    wildcards = (
        wildcard_text
        if wildcard_text is not None
        else "{ " + ", ".join(f'{k} = "{v}"' for k, v in origin.wildcards) + " }"
    )
    return (
        f"[stamp.seeds.{name}]\n"
        f"run_seed = {origin.run_seed}\n"
        f"spawn_key = [{origin.spawn_key[0]}, {origin.spawn_key[1]}]\n"
        f"wildcards = {wildcards}\n"
        f'bit_generator = "{origin.bit_generator}"\n'
        "extensions = []\n"
    )


def test_a_stamp_entry_is_carried_as_a_typed_origin_whatever_order_its_wildcards_are_written_in(tmp_path: Path):
    """A stamp entry loads as a `SeedOrigin` equal to the one the builder returns, in a read-only table, with two entries kept apart."""
    _, expected = seeded_generator(7, "fit_marginals", {"a_first": "1", "z_last": "9"})
    path = tmp_path / "selection.toml"
    seeds = _origin_toml(expected, wildcard_text='{ z_last = "9", a_first = "1" }')
    seeds += _origin_toml(ORIGIN_A, name="second_rule")
    path.write_text(_stamped_selection(seeds), encoding="utf-8")

    stamp = load_selection(path).stamp

    assert dict(stamp.seeds) == {"fit_marginals": expected, "second_rule": ORIGIN_A}
    assert all(isinstance(entry, SeedOrigin) for entry in stamp.seeds.values())
    with pytest.raises(TypeError):
        stamp.seeds["extra"] = ORIGIN_A  # type: ignore[index]


@pytest.mark.parametrize("name", sorted(_defective_origins()))
def test_a_defective_origin_in_a_stamp_is_refused_as_a_selection_error_naming_the_entry(tmp_path: Path, name: str):
    """Each defect of the origin object is a `SelectionArtifactError` naming the entry, so every refusal of the module is still one class."""
    entry = _defective_origins()[name]
    path = tmp_path / "selection.toml"
    path.write_text(_stamped_selection(f"[stamp.seeds]\nfit_marginals = {_toml_value(entry)}\n"), encoding="utf-8")

    with pytest.raises(SelectionArtifactError) as refused:
        load_selection(path)

    assert "fit_marginals" in str(refused.value), str(refused.value)


def test_an_empty_identities_table_beside_a_selection_is_still_refused_and_an_absent_seeds_table_too(tmp_path: Path):
    """Admitting an empty seeds table does not admit an empty identities table beside a selection, nor a stamp that omits `seeds`."""
    empty_identities = tmp_path / "no-identities.toml"
    empty_identities.write_text(
        _stamped_selection("[stamp.seeds]\n", identities="[stamp.identities]\n"), encoding="utf-8"
    )
    with pytest.raises(UnstampedSelectionError):
        load_selection(empty_identities)

    no_seeds = tmp_path / "no-seeds.toml"
    no_seeds.write_text(_stamped_selection(""), encoding="utf-8")
    with pytest.raises(SelectionArtifactError):
        load_selection(no_seeds)

    admitted = tmp_path / "admitted.toml"
    admitted.write_text(_stamped_selection("[stamp.seeds]\n"), encoding="utf-8")
    assert load_selection(admitted).stamp.seeds == {}


def test_a_stub_writes_an_explicit_null_origin_and_the_file_reads_back_as_drawing_nothing(tmp_path: Path, monkeypatch):
    """The stub's identity file carries `seed_origin` as a present null key, and the reader returns no origin for it.

    The pre-selection row's registered body is removed for this check, because the row now runs a real body over the
    run's product files and a stub is what the table answers for a row that holds none.
    """
    monkeypatch.chdir(tmp_path)
    monkeypatch.delitem(RULE_BODIES, FIRST)
    RunStart(
        main_configuration="/estate/run.toml",
        targets=(f"{FIRST}/{OUTPUT_OF[FIRST]}",),
        selection=None,
        judgement="kept-absent",
        compute_system_tables=_COMPUTE_SYSTEM_TABLES,
        stub_graph=True,
    ).write(tmp_path / RUN_START_FILE)

    rule_runner.run_rule(FIRST, SYSTEM, [], [f"{FIRST}/{OUTPUT_OF[FIRST]}"])

    path = tmp_path / FIRST / IDENTITY_FILE
    document = json.loads(path.read_text(encoding="utf-8"))
    assert "seed_origin" in document
    assert document["seed_origin"] is None
    persisted = read_identity(path)
    assert persisted.seed_origin is None
    assert persisted.identity.system == SYSTEM
    assert persisted.identity.package_versions == ()


def test_an_identity_file_naming_another_system_is_refused_even_when_it_carries_an_origin(tmp_path: Path):
    """The system check reads the identity inside the pair: a file of another system with an origin is refused naming the rule."""
    other = ImplementationIdentity(system="swg", implementation="stub", code_version="abc123", package_versions=())
    (tmp_path / FIRST).mkdir()
    persist_identity(tmp_path / FIRST / IDENTITY_FILE, other, seed_origin=ORIGIN_A)

    with pytest.raises(ExercisedSetError) as refused:
        rule_identities(tmp_path, {f"{FIRST}/{OUTPUT_OF[FIRST]}": FIRST})

    assert FIRST in str(refused.value), str(refused.value)
