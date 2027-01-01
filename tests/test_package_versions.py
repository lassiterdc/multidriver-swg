"""Check that a system's third-party package versions are part of the identity the mixed-version check compares.

Three facts make the chunk: an installed distribution resolves to its version, two rules of one system
that persisted identities differing only in package versions are refused as mixed, and the three forms
that carry an identity moved with the field — an old persisted identity and an old selection document are
refused with their repairs named, and a stub records the empty set.

Every check names the wrong implementation it is red under, because a check that cannot fail for the
reason it claims constrains nothing.

Invocation isolation. Every test here is NEW CAPABILITY over a field this turn adds, so the pre-change tree
holds no such field to invoke and the tree-substitution arm is unreachable: the package-versions-only
mixed arm reads `()` for both rules there, so the system is not mixed and the refusal never fires. The
discrimination arm applies: each test's `Killed by:` names a change to what the code DOES on that test's
input, and that is the discrimination this suite is run forward on.

The names are imported from `multidriver_swg.run_configuration` rather than from `provenance` directly, so
collection itself exercises the package's re-export of the resolver.
"""

from __future__ import annotations

import importlib.metadata
import json
from base64 import urlsafe_b64encode
from dataclasses import replace
from pathlib import Path

import pytest

import multidriver_swg.workflow.rule_runner as rule_runner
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
from multidriver_swg.run_configuration.selection_artifact import (
    SelectionArtifactError,
    UnsupportedSelectionVersionError,
)
from multidriver_swg.side_record import SideRecord
from multidriver_swg.workflow.exercised_set import (
    METADATA_FORMAT_VERSION,
    ExercisedSetError,
    build_provenance,
    mixed_systems,
)
from multidriver_swg.workflow.graph import GRAPH, IDENTITY_FILE
from multidriver_swg.workflow.run_start import RUN_START_FILE, RunStart

# The three rows `observed-record-assembly` owns: one system with several rules is the ordinary case the
# mixed-version check exists for, and three rows reach it without a fixture row of this test's own.
ORA_RULES = ("observed_record_pre_selection", "observed_record_licence", "observed_record_assembly")

_SYSTEM_OF = {rule.name: rule.system for rule in GRAPH}

_OUTPUT_OF = {rule.name: rule.outputs[0] for rule in GRAPH}

# The compute-system tables every record here carries. These checks read identities and origins, so the
# tables' values are irrelevant to them; a record cannot be built without the field, and one value serves
# every construction in the module so no check accidentally measures the table's contents.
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


def _target(rule: str) -> str:
    """Return the relative path of `rule`'s first declared output, which is what a target list holds."""
    return f"{rule}/{_OUTPUT_OF[rule]}"


def _write_record(working_directory: Path, target: str, rule: str) -> None:
    """Write the engine's metadata record for `target` in the short form of its identifier, naming `rule`."""
    directory = working_directory / ".snakemake" / "metadata"
    directory.mkdir(parents=True, exist_ok=True)
    document = {
        "record_format_version": METADATA_FORMAT_VERSION,
        "rule": rule,
        "incomplete": False,
        "starttime": None,
        "endtime": 1.0,
    }
    (directory / urlsafe_b64encode(target.encode()).decode()).write_text(json.dumps(document), encoding="utf-8")


def _persist_rule_identity(working_directory: Path, rule: str, packages: tuple[tuple[str, str], ...]) -> None:
    """Persist `rule`'s identity with `packages` as its package versions, in the directory the reader reads."""
    directory = working_directory / rule
    directory.mkdir(parents=True, exist_ok=True)
    persist_identity(
        directory / IDENTITY_FILE,
        ImplementationIdentity(
            system=_SYSTEM_OF[rule],
            implementation="stub",
            code_version="abc123",
            package_versions=packages,
        ),
        seed_origin=None,
    )


def _run_start(targets: tuple[str, ...]) -> RunStart:
    """Return a run-start record that refuses a mixed system, since the override stays false by default."""
    return RunStart(
        main_configuration="/estate/run.toml",
        targets=targets,
        selection=None,
        judgement="kept-absent",
        compute_system_tables=_COMPUTE_SYSTEM_TABLES,
    )


def test_resolve_package_versions_returns_the_installed_versions_sorted_by_distribution():
    """Property: `resolve_package_versions(["numpy"])` equals `(("numpy", importlib.metadata.version("numpy")),)`, a longer declaration comes back sorted by distribution whatever order it was given, a name declared twice comes back twice, and the installed version is the value the environment reports.

    Class: the package-versions criterion's admitted arm — one distribution, then two given out of order,
    then one name given twice.
    Why it is required: the field is only worth comparing if it names the version the environment actually
    installed. A resolver that read a declaration's own text, a lock file's pin or nothing at all would
    record a version no output was produced under, and the mixed check would then agree about a fact it
    never read. The repeated-name arm pins the resolver's stated bound — it reports the declaration it was
    given — which is what makes the refusal of a repeated name belong to `persist_identity`, the one place
    the value becomes a JSON object that cannot hold two entries for one key.
    Reachability: the resolution runs against the real environment both calls execute in, so the expected
    version is read from the same place the code reads it.
    Both-states anchor: the equality is against `importlib.metadata.version`, the environment's own answer,
    rather than against a literal this test introduced; the ordering arm turns on the input's order, and
    the repeated arm on the declaration's repetition.
    Killed by: returning the declaration's order unchanged (the two-name arm), returning a mapping instead
    of a tuple of pairs, reading the version from anything but the environment, or deduplicating a name
    that was declared twice.
    Second correct implementation: resolving into a list and sorting it, or a dict that is sorted into
    pairs at the end — the test asserts the value, never the expression.
    """
    numpy = importlib.metadata.version("numpy")

    assert resolve_package_versions(["numpy"]) == (("numpy", numpy),)
    assert resolve_package_versions(["pandas", "numpy"]) == (
        ("numpy", numpy),
        ("pandas", importlib.metadata.version("pandas")),
    )
    assert resolve_package_versions(["numpy", "numpy"]) == (("numpy", numpy), ("numpy", numpy))


def test_resolve_package_versions_refuses_an_uninstalled_name_and_a_bare_string():
    """Property: a distribution the environment does not hold is refused with `ProvenanceError` naming it, a bare string is refused with `ProvenanceError`, a non-text member is refused, and an argument that is not a collection is refused with `TypeError`.

    Class: the same criterion's negative half — a name nothing installed, the string `"numpy"`, an integer member, and
    `None`.
    Why it is required: an unresolvable name would otherwise be a field stamped with the environment's
    absence, and a bare string would be read as one distribution per character, so a system declaring
    `"numpy"` would record five failures instead of one answer.
    Reachability: every member is a real call against the real environment, and the admitted call in the
    test beside this one is the control that shows the resolver answers for a name that does exist.
    Both-states anchor: the refused members differ from the admitted one only in the argument, so the
    refusal is attributable to the argument and not to the environment.
    Killed by: defaulting an unresolvable name to `""` or `"unknown"`, accepting a string because it is
    iterable, or raising the operating system's error instead of this module's class.
    Second correct implementation: resolving in a comprehension inside a `try`, or checking `isinstance`
    before iterating — the test asserts the class and that the refused name appears in the message.
    """
    with pytest.raises(ProvenanceError) as absent:
        resolve_package_versions(["multidriver-swg-no-such-distribution"])
    assert "multidriver-swg-no-such-distribution" in str(absent.value)

    with pytest.raises(ProvenanceError):
        resolve_package_versions("numpy")

    with pytest.raises(ProvenanceError):
        resolve_package_versions(["numpy", 7])  # type: ignore[list-item]

    with pytest.raises(TypeError):
        resolve_package_versions(None)  # type: ignore[arg-type]


def _rule_identity(packages: tuple[tuple[str, str], ...]) -> PersistedIdentity:
    """One `observed-record-assembly` rule's persisted identity, so a test states only the package versions it moves."""
    return PersistedIdentity(
        identity=ImplementationIdentity(
            system="observed-record-assembly",
            implementation="stub",
            code_version="abc123",
            package_versions=packages,
        ),
        seed_origin=None,
    )


def test_two_rules_of_one_system_differing_only_in_package_versions_are_mixed(tmp_path: Path):
    """Property: two rules of one system whose identities differ only in `package_versions` make `mixed_systems` return that system, `build_provenance` refuse naming package versions, and the same rules with equal package versions return `()` and build.

    Class: the mixed-system criterion — the three rows of `observed-record-assembly`, with one row's package versions moved and
    every other field held equal.
    Why it is required: the compared identity is implementation, code version and package versions, so a
    system whose rules ran under two NumPys produced outputs no single identity describes. A check that
    compared only the code version would admit it silently, which is the whole class of defect the field
    was added for.
    Reachability: the refusal is exercised through `build_provenance` over a working directory the test
    writes — metadata records and identity files, the same two sources the end-of-run step reads — and the
    admitted control is the same directory with the packages made equal.
    Both-states anchor: the two members differ in ONE field's value and nothing else, so the refusal is
    attributable to the package versions rather than to the system owning several rules.
    Killed by: leaving `package_versions` out of the equality (a hand-written `__eq__` on three fields), or
    comparing only the code versions in `mixed_systems`.
    Second correct implementation: any equality over the dataclass's fields, or a comparison of
    `dataclasses.astuple` values — the test asserts the tuple `mixed_systems` returns and the refusal.
    """
    targets = tuple(_target(rule) for rule in ORA_RULES)
    for rule in ORA_RULES:
        _write_record(tmp_path, _target(rule), rule)
        _persist_rule_identity(tmp_path, rule, (("numpy", "2.1.0"),))

    _persist_rule_identity(tmp_path, "observed_record_assembly", (("numpy", "2.4.6"),))

    assert mixed_systems(
        {
            "observed_record_pre_selection": _rule_identity((("numpy", "2.1.0"),)),
            "observed_record_assembly": _rule_identity((("numpy", "2.4.6"),)),
        }
    ) == ("observed-record-assembly",)

    with pytest.raises(ExercisedSetError) as refused:
        build_provenance(tmp_path, targets, _run_start(targets), SideRecord({}))
    assert "package versions" in str(refused.value), str(refused.value)

    for rule in ORA_RULES:
        _persist_rule_identity(tmp_path, rule, (("numpy", "2.4.6"),))

    assert (
        mixed_systems(
            {
                "observed_record_pre_selection": _rule_identity((("numpy", "2.4.6"),)),
                "observed_record_assembly": _rule_identity((("numpy", "2.4.6"),)),
            }
        )
        == ()
    )

    record = build_provenance(tmp_path, targets, _run_start(targets), SideRecord({}))

    assert record.identities["observed-record-assembly"].package_versions == (("numpy", "2.4.6"),)


def test_an_old_persisted_identity_is_refused_naming_the_rerun_rules_repair(tmp_path: Path):
    """Property: an `implementation-identity:1` file is refused with `ProvenanceError`, and the refusal names `version_stacking.rerun_rules`; the same document at the current literal is admitted.

    Class: the form-refusal criterion's first arm — the previous form's four keys, then the same fields under the current
    header (where the missing `package_versions` is refused on its own account, so the admitted control is
    the round trip in `tests/test_provenance.py`).
    Why it is required: the previous form cannot say which libraries produced its output, and the reader is
    looking at a generated file it did not write. A refusal that named only the version would leave the
    operator with a file to guess about; naming the rebuild is the repair, and the rebuild loses nothing
    because every rule at that commit persists `implementation = "stub"`.
    Reachability: the file is written and read through the public reader, so the refusal is exercised on the
    boundary every consumer crosses.
    Both-states anchor: the document differs from the current form only in its header and in the field that
    header introduced, so the refusal is attributable to the form rather than to a malformed document.
    Killed by: refusing the previous literal without naming the repair, or accepting it and reading a
    four-field record as a five-field one.
    Second correct implementation: one branch per known literal, or a mapping from a known literal to its
    repair sentence — the test asserts the class and the repair's name.
    """
    document = {
        "format": "implementation-identity:1",
        "system": "swg",
        "implementation": "stub",
        "code_version": "0" * 40,
    }
    path = tmp_path / IDENTITY_FILE
    path.write_text(json.dumps(document), encoding="utf-8")

    with pytest.raises(ProvenanceError) as refused:
        read_identity(path)

    assert "version_stacking.rerun_rules" in str(refused.value), str(refused.value)


def test_an_old_selection_document_is_refused_naming_the_selection_session(tmp_path: Path):
    """Property: a `modelled-selection:1` document is refused with `UnsupportedSelectionVersionError`, and the refusal names the selection session that re-writes it; the same document at the current literal is refused only for its missing stamp, not for its header.

    Class: the same criterion's second arm — the previous header on the shortest document the loader will parse.
    Why it is required: the previous form's stamp identities could not carry package versions, so a
    document read optimistically would be compared against current identities on fewer fields than the
    comparison reads. The repair is a session's act rather than an edit, and the holder of the file needs
    to know which.
    Reachability: the document is a real file read through `load_selection`, so the refusal is shown at the
    boundary every consumer crosses; the second arm shows the same bytes reaching a DIFFERENT refusal when
    only the header is changed, so the first refusal is attributable to the header.
    Both-states anchor: the two documents differ in one literal, and the second is refused for its stamp,
    which proves the loader read past the header arm.
    Killed by: refusing the previous literal with the generic unsupported-version message, or accepting the
    prefix and reading the document.
    Second correct implementation: naming the session in a message built from any constant holding its
    name; the test asserts the class and the session's name.
    """
    previous = tmp_path / "previous.toml"
    previous.write_text('rule = "modelled-selection:1"\n', encoding="utf-8")

    with pytest.raises(UnsupportedSelectionVersionError) as refused:
        load_selection(previous)
    assert "selection session" in str(refused.value), str(refused.value)

    current = tmp_path / "current.toml"
    current.write_text('rule = "modelled-selection:4"\n', encoding="utf-8")

    with pytest.raises(SelectionArtifactError) as refused_current:
        load_selection(current)
    assert "selection session" not in str(refused_current.value), str(refused_current.value)


def test_the_stub_writes_an_empty_package_set(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    """Property: a stub rule's persisted identity carries `package_versions` `()`, written as one empty JSON object, and a `seed_origin` of `None`.

    Class: the same criterion's third arm — one rule's declared output, written into a directory of the test's own.
    Why it is required: a stub's identity is the value every other identity is compared against while the
    graph is unbuilt, and a stub that omitted the field could not be read at all; an empty tuple is the
    honest value, because no third-party package produced the zero bytes a stub writes. A defaulted field
    would make the record silent about which packages it did not use.
    Reachability: the identity is written by `run_rule`, which owns it for every body alike, so this arm
    drives the runner over a rule the body table does not name — which runs the stub — and reads the file
    back through the public reader.
    Both-states anchor: the assertion reads the same file the engine's rules would read, and the populated
    arm is the round trip in `tests/test_provenance.py`, so the empty value is shown to be a value and not
    a writer that wrote nothing.
    Killed by: omitting `package_versions` from the identity `run_rule` builds, defaulting the resolver at
    that site, or writing `None` where the field expects a tuple.
    Second correct implementation: passing `resolve_package_versions([])`, or a module constant holding the
    empty tuple — the test asserts the field's value, never the expression.
    """
    monkeypatch.setattr(rule_runner, "running_revision", lambda: "0" * 40)
    monkeypatch.chdir(tmp_path)
    replace(_run_start(("rule/output.json",)), stub_graph=True).write(tmp_path / RUN_START_FILE)
    output = tmp_path / "rule" / "output.json"

    rule_runner.run_rule("rule", "observed-record-assembly", [], [str(output)])

    persisted = read_identity(tmp_path / "rule" / IDENTITY_FILE)

    assert persisted.identity.package_versions == ()
    assert persisted.identity.implementation == "stub"
    assert persisted.seed_origin is None
    assert json.loads((tmp_path / "rule" / IDENTITY_FILE).read_text(encoding="utf-8"))["package_versions"] == {}
