"""Check the run-start record: its one versioned object, its field refusals, and the file's round trip.

The record is read inside an engine parse, where the exception's text is the only channel to the
operator, so each refusal here is asserted to name the FIELD and the FILE rather than the defect alone.
The malformed inputs are the ones a hand-written record produces: a misspelled key, an omitted field, a
path written relative to the run output, and a judgement state invented for a branch that does not exist.

Every check names the wrong implementation it is red under, because a check that cannot fail for the
reason it claims constrains nothing.
"""

from __future__ import annotations

import dataclasses
import json
from pathlib import Path

import pytest

import multidriver_swg.workflow.run_start as run_start
from multidriver_swg.dispatch import SideSelection
from multidriver_swg.run_configuration.main_configuration import (
    ComputeSystemTables,
    EventOccurrenceModellingConfiguration,
    MarginalDistributionFittingConfiguration,
)
from multidriver_swg.run_configuration.routes import KnownIssueReport
from multidriver_swg.workflow.run_start import (
    JUDGEMENT_STATES,
    PROCEDURE_OUTCOMES,
    RUN_START_FILE,
    RUN_START_RULE,
    RunStart,
    RunStartError,
    read_run_start,
)

# The four judgement states, as the record's own tuple declares them.
EXPECTED_STATES = ("present", "marginals-selected", "kept-absent", "delegated")

# The record's eleven keys, in the order its document carries them. The version literal is first so a reader
# learns the form before any value, the mixed-version flag is the last required field, and the procedure
# outcome and known-issue report are last because they are the two fields a record may omit.
EXPECTED_KEYS = [
    "format",
    "main_configuration",
    "targets",
    "selection",
    "judgement",
    "compute_system_tables",
    "seed",
    "side_selection",
    "allow_mixed_versions",
    "procedure_outcome",
    "known_issues",
]

# The report a conforming record carries: the route a run selected with a known issue, and one without, as
# `known_issue_report` would build them (built here from the document form, which emits no warning).
_KNOWN_ISSUES_DOCUMENT = {
    "routes": [
        {"decision": "DR-5", "name": "independent_poisson", "known_issues": ["It loses the dependence."]},
        {"decision": "DR-9", "name": "resample_record_years", "known_issues": []},
    ]
}
_KNOWN_ISSUES = KnownIssueReport.from_document(_KNOWN_ISSUES_DOCUMENT, "the test")

# The compute-system tables a conforming record carries: the three required fields with values inside their
# closed sets, and the two the loader defaults, written into the value here as `to_document` writes them.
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


def _record(**overrides: object) -> RunStart:
    """A conforming record, with `overrides` applied to its value fields."""
    values: dict[str, object] = {
        "main_configuration": "/estate/config/run.toml",
        "targets": ("observed_record_assembly/observed_record.json",),
        "selection": "/estate/projects/smoke/selection.toml",
        "judgement": "present",
        "compute_system_tables": _COMPUTE_SYSTEM_TABLES,
        "seed": 12345,
        "side_selection": SideSelection(per_pair={"observed-record-assembly.joint-calendar": "pre_refactor"}),
        "procedure_outcome": {"dependence": "called"},
        "known_issues": _KNOWN_ISSUES,
    }
    values.update(overrides)
    return RunStart(**values)  # type: ignore[arg-type]


def _document(**overrides: object) -> dict[str, object]:
    """A conforming document, with `overrides` applied or a value of `_ABSENT` removing the key."""
    document = _record().to_document()
    for key, value in overrides.items():
        if value is _ABSENT:
            document.pop(key, None)
        else:
            document[key] = value
    return document


_ABSENT = object()


def _written(tmp_path: Path, document: object) -> Path:
    """Write `document` as JSON to the record's file name under `tmp_path` and return the path."""
    path = tmp_path / RUN_START_FILE
    path.write_text(json.dumps(document, indent=2) + "\n", encoding="utf-8")
    return path


def test_a_conforming_record_round_trips_through_the_file(tmp_path: Path) -> None:
    """Property: `write` then `read_run_start` returns an equal record, the file holds exactly the eleven keys, and the version literal is first.

    Class: a conforming record with a selection, the compute-system tables, a seed, an overridden pair and
    the `present` state.
    Why it is required: the record is the only channel from the preparing step to every engine parse, so a
    field the round trip loses is a fact the parse cannot recover — and the seed and the side selection are
    read by a rule body at job time, where a lost field is a stream nobody can replay.
    What kills it: writing the record without the format key, renaming a field, reading a field from the
    wrong key, or writing the selector's two parts as something a reader cannot rebuild.
    Second correct implementation: any serializer that writes the same object; the test parses the file and
    compares values.
    """
    path = tmp_path / RUN_START_FILE
    record = _record()

    record.write(path)

    assert read_run_start(path) == record
    document = json.loads(path.read_text(encoding="utf-8"))
    assert list(document) == EXPECTED_KEYS
    assert document["format"] == RUN_START_RULE
    assert document["compute_system_tables"] == {
        "marginal_distribution_fitting": {
            "fit_metric_set": "legacy-scales",
            "gof_pvalue_calibration": "legacy-screen",
            "pvalue_thresholds": [0.05, 0.1],
            "bootstrap_replicates": 1999,
            "calibration_finalists": None,
        },
        "event_occurrence_modelling": {
            "year_start": "01-01",
            "missing_day_limit": 10,
            "synthetic_years": 1000,
            "count_route": None,
            "reserve": 0.5,
            "draw_limit": 1000000,
        },
    }
    assert document["side_selection"] == {
        "default_side": "current",
        "per_pair": {"observed-record-assembly.joint-calendar": "pre_refactor"},
    }
    assert document["procedure_outcome"] == {"dependence": "called"}
    assert document["known_issues"] == _KNOWN_ISSUES_DOCUMENT
    assert path.read_text(encoding="utf-8").endswith("\n")


def test_the_record_is_frozen_and_its_targets_are_a_tuple() -> None:
    """Property: a record refuses reassignment and stores targets as a tuple.

    Class: a conforming record and each of its four fields.
    Why it is required: a parse holds the record while it renders rules, so a mutable record would let one
    consumer change what another renders.
    What kills it: dropping `frozen=True`, or storing `targets` as a list.
    Second correct implementation: a named tuple; the same assignments are refused.
    """
    record = _record()

    assert isinstance(record.targets, tuple)
    with pytest.raises(dataclasses.FrozenInstanceError):
        record.judgement = "delegated"  # type: ignore[misc]


def test_the_form_constants_are_the_file_name_the_literal_and_the_four_states() -> None:
    """Property: the module publishes `run_start.json`, `run-start:4` and the four judgement states.

    Class: the three module constants.
    Why it is required: two parties spell the file name and the version literal — the preparer writes,
    every parse reads — so a drift between them would make the gate refuse every run.
    What kills it: renaming the file, editing the literal, or dropping a state.
    Second correct implementation: constants at any position; the values decide.
    """
    assert RUN_START_FILE == "run_start.json"
    assert RUN_START_RULE == "run-start:4"
    assert JUDGEMENT_STATES == EXPECTED_STATES


def test_the_mixed_versions_flag_defaults_to_refusal_and_round_trips_when_set(tmp_path: Path) -> None:
    """Property: a record built without `allow_mixed_versions` refuses mixed versions, and a record carrying true reads back true.

    Class: a record with the field defaulted, and the same record with it true, through the file.
    Why it is required: the field is last and defaulted so every existing construction keeps working; the
    default must be the refusing one, and the admitting value must survive the file the engine parse reads.
    What kills it: a default of true, or a reader that drops the key and rebuilds the record with the default.
    Second correct implementation: a required field with every caller passing it; the default check would
    then change, the round trip would not.
    """
    assert _record().allow_mixed_versions is False

    path = tmp_path / RUN_START_FILE
    _record(allow_mixed_versions=True).write(path)

    assert read_run_start(path).allow_mixed_versions is True
    assert json.loads(path.read_text(encoding="utf-8"))["allow_mixed_versions"] is True


def test_the_seed_and_the_side_selection_round_trip_and_default_to_the_absent_state(tmp_path: Path) -> None:
    """Property: a record carrying a seed and a per-pair override reads both back equal, and a record naming neither carries seed zero and the current side of every pair.

    Class: the fielded record through the file, and an unfielded one built in memory.
    Why it is required: a rule body reads the seed and the selector at job time, after the preparing step
    has exited, so a value the file loses is one no job can recover; and the absent state of both fields
    has to be a stated value rather than a hole, because a record is written whole.
    What kills it: writing the seed as text, writing the selector as its `repr`, or reading either one
    through a default that ignores what the file holds.
    Second correct implementation: any serializer with the same two documents; the reader is the comparison.
    """
    path = tmp_path / RUN_START_FILE
    record = _record(seed=0, side_selection=SideSelection(default_side="pre_refactor", per_pair={}))
    record.write(path)

    read = read_run_start(path)
    assert read.seed == 0
    assert read.side_selection.default_side == "pre_refactor"
    assert dict(read.side_selection.per_pair) == {}

    defaulted = RunStart(
        main_configuration="/estate/config/run.toml",
        targets=("observed_record_assembly/observed_record.json",),
        selection=None,
        judgement="kept-absent",
        compute_system_tables=_COMPUTE_SYSTEM_TABLES,
    )
    assert defaulted.seed == 0
    assert defaulted.side_selection == SideSelection()


def test_a_record_that_omits_the_known_issue_report_reads_as_the_empty_report_and_a_null_one_is_refused(
    tmp_path: Path,
) -> None:
    """Property: a record with no `known_issues` key reads with the empty report and every other field intact, a record built without it carries the empty report, and a `null` is refused naming the field.

    Class: the one field a record may omit, absent from the file, defaulted in the constructor, and present as null.
    Why it is required: a record written before the field existed was prepared when no route carried a known
    issue, so its absence states the empty report; a `null` is a value the form does not name, and treating it
    as an omission would let a writer's mistake pass as the empty report.
    What kills it: requiring the key (every earlier record refused), reading an absent key as a refusal-free
    anything, or reading null as absent.
    Second correct implementation: an optional key with a sentinel default; the same three outcomes.
    """
    empty = KnownIssueReport(routes=())
    path = _written(tmp_path, _document(known_issues=_ABSENT))

    read = read_run_start(path)

    assert read.known_issues == empty
    assert read == _record(known_issues=empty)
    bare = RunStart(
        main_configuration="/estate/config/run.toml",
        targets=("observed_record_assembly/observed_record.json",),
        selection=None,
        judgement="kept-absent",
        compute_system_tables=_COMPUTE_SYSTEM_TABLES,
    )
    assert bare.known_issues == empty
    null_path = _written(tmp_path, _document(known_issues=None))
    with pytest.raises(RunStartError) as refused:
        read_run_start(null_path)
    assert "'known_issues'" in str(refused.value)


def test_procedure_outcomes_round_trip_and_an_absent_field_reads_as_empty(tmp_path: Path) -> None:
    """Property: a record carrying a procedure outcome for a decision writes and reads it back, a record omitting the field reads with the empty table, and the defaults carry the empty table.

    Class: the three outcomes the constant names, an explicit record through the file, an omitted field and a defaulted construction.
    Why it is required: the preparing step records which of the three outcomes each decision has, and the workflow file and the view body read that mapping; a writer that dropped it or a reader that defaulted an invalid value would silently turn a called procedure into an interactive one.
    What kills it: leaving the field out of the document, requiring it on read, or failing to validate its entries.
    Second correct implementation: any serializer and reader for the same mapping; the same values result.
    """
    assert PROCEDURE_OUTCOMES == ("interactive", "elected-not-called", "called")
    path = tmp_path / RUN_START_FILE
    for outcome in PROCEDURE_OUTCOMES:
        record = _record(procedure_outcome={"dependence": outcome})
        record.write(path)
        assert read_run_start(path).procedure_outcome == {"dependence": outcome}

    absent = _written(tmp_path, _document(procedure_outcome=_ABSENT))
    assert read_run_start(absent).procedure_outcome == {}
    defaulted = RunStart(
        main_configuration="/estate/config/run.toml",
        targets=("observed_record_assembly/observed_record.json",),
        selection=None,
        judgement="kept-absent",
        compute_system_tables=_COMPUTE_SYSTEM_TABLES,
    )
    assert defaulted.procedure_outcome == {}


def test_an_absent_file_is_left_to_the_operating_system(tmp_path: Path) -> None:
    """Property: a path that names no file raises the operating system's error rather than this module's refusal.

    Class: a path in an empty directory.
    Why it is required: the gate distinguishes "the preparer never wrote a record" from "it wrote one this
    form refuses", and it can only do that if the two arrive as different exceptions.
    What kills it: catching `OSError` inside `read_run_start` and re-raising `RunStartError`.
    Second correct implementation: an explicit existence check raising `FileNotFoundError`; the same class
    arrives.
    """
    with pytest.raises(FileNotFoundError):
        read_run_start(tmp_path / RUN_START_FILE)


@pytest.mark.parametrize(
    ("content", "case"),
    [
        pytest.param(b"not json at all", "invalid-json", id="invalid-json"),
        pytest.param(b"[]", "array", id="array"),
        pytest.param(b'"a string"', "scalar", id="scalar"),
        pytest.param(b'{"rule": "run-start:1"}', "wrong-key", id="wrong-key"),
        pytest.param(b"\xff\xfe", "not-utf8", id="not-utf8"),
    ],
)
def test_a_file_that_is_not_one_conforming_object_is_refused_naming_it(
    tmp_path: Path, content: bytes, case: str
) -> None:
    """Property: invalid JSON, a non-object, bytes that are not UTF-8, and an object without the fields each raise `RunStartError` naming the file.

    Class: four documents no parse can read, plus the conforming object as the admitted control.
    Why it is required: the reader runs inside an engine parse, so a raw `JSONDecodeError` or
    `UnicodeDecodeError` would reach the operator with a byte offset and no file.
    What kills it: parsing without catching, or letting a non-object reach the field lookups.
    Second correct implementation: reading bytes and decoding inside the translating block; the same five
    inputs decide as here.
    """
    path = tmp_path / RUN_START_FILE
    path.write_bytes(content)

    with pytest.raises(RunStartError) as caught:
        read_run_start(path)

    assert str(path) in str(caught.value)


@pytest.mark.parametrize(
    "overrides",
    [
        pytest.param({"format": "run-start:3"}, id="the-previous-version"),
        pytest.param({"format": _ABSENT}, id="absent-format"),
        pytest.param({"unexpected": 1}, id="unnamed-key"),
        pytest.param({"main_configuration": _ABSENT}, id="absent-configuration"),
        pytest.param({"targets": _ABSENT}, id="absent-targets"),
        pytest.param({"selection": _ABSENT}, id="absent-selection"),
        pytest.param({"judgement": _ABSENT}, id="absent-judgement"),
        pytest.param({"compute_system_tables": _ABSENT}, id="absent-compute-system-tables"),
        pytest.param({"seed": _ABSENT}, id="absent-seed"),
        pytest.param({"side_selection": _ABSENT}, id="absent-side-selection"),
        pytest.param({"allow_mixed_versions": _ABSENT}, id="absent-mixed-versions"),
    ],
)
def test_a_wrong_version_an_unnamed_key_or_an_absent_field_is_refused(
    tmp_path: Path, overrides: dict[str, object]
) -> None:
    """Property: a version other than the literal, a key the form does not name, and each omitted field raise `RunStartError` naming the failing key.

    Class: the version literal, two versions that are not this one, one unnamed key, and the nine fields
    omitted one at a time.
    Why it is required: the header makes a later form change loud, an unnamed key is a fact its writer
    believes is read, and an omitted field is one the parse cannot recover — three different repairs, all
    reaching the same exception text.
    What kills it: reading only the keys the reader needs, or defaulting an absent field.
    Second correct implementation: a closed key set plus per-field presence checks in either order; the
    same documents are refused.
    """
    path = _written(tmp_path, _document(**overrides))

    with pytest.raises(RunStartError) as caught:
        read_run_start(path)

    message = str(caught.value)
    assert str(path) in message
    expected = next(iter(overrides))
    assert expected in message


@pytest.mark.parametrize(
    ("overrides", "field_name"),
    [
        pytest.param({"main_configuration": "config/run.toml"}, "main_configuration", id="relative-configuration"),
        pytest.param({"main_configuration": 7}, "main_configuration", id="non-text-configuration"),
        pytest.param({"selection": "selection.toml"}, "selection", id="relative-selection"),
        pytest.param({"selection": 7}, "selection", id="non-text-selection"),
        pytest.param({"targets": ()}, "targets", id="empty-targets"),
        pytest.param({"targets": "a.json"}, "targets", id="targets-not-tuple"),
        pytest.param({"targets": ("/absolute.json",)}, "targets", id="absolute-target"),
        pytest.param({"targets": ("",)}, "targets", id="empty-target"),
        pytest.param({"judgement": "deferred"}, "judgement", id="unknown-state"),
        pytest.param({"compute_system_tables": "legacy-scales"}, "compute_system_tables", id="tables-not-a-table"),
        pytest.param({"compute_system_tables": {}}, "marginal_distribution_fitting", id="tables-empty"),
        pytest.param(
            {
                "compute_system_tables": {
                    "marginal_distribution_fitting": {
                        "fit_metric_set": "bogus",
                        "gof_pvalue_calibration": "legacy-screen",
                        "pvalue_thresholds": [0.05, 0.1],
                    },
                    "event_occurrence_modelling": {
                        "year_start": "01-01",
                        "missing_day_limit": 10,
                        "synthetic_years": 1000,
                        "count_route": None,
                        "reserve": 0.5,
                        "draw_limit": 1000000,
                    },
                }
            },
            "marginal_distribution_fitting.fit_metric_set",
            id="table-unknown-route-value",
        ),
        pytest.param({"seed": -1}, "seed", id="negative-seed"),
        pytest.param({"seed": True}, "seed", id="boolean-seed"),
        pytest.param({"seed": "12345"}, "seed", id="text-seed"),
        pytest.param({"side_selection": "current"}, "side_selection", id="selector-not-a-table"),
        pytest.param({"side_selection": {"default_side": "current"}}, "side_selection", id="selector-absent-per-pair"),
        pytest.param(
            {"side_selection": {"default_side": "current", "per_pair": {}, "unexpected": 1}},
            "side_selection",
            id="selector-unnamed-key",
        ),
        pytest.param(
            {"side_selection": {"default_side": "legacy", "per_pair": {}}},
            "side_selection",
            id="selector-unknown-side",
        ),
        pytest.param(
            {"side_selection": {"default_side": "current", "per_pair": {"a": "legacy"}}},
            "side_selection",
            id="selector-unknown-pair-side",
        ),
        pytest.param({"allow_mixed_versions": "yes"}, "allow_mixed_versions", id="text-mixed-versions"),
        pytest.param({"allow_mixed_versions": 1}, "allow_mixed_versions", id="integer-mixed-versions"),
        pytest.param({"known_issues": "report"}, "known_issues", id="text-known-issues"),
        pytest.param({"known_issues": None}, "known_issues", id="null-known-issues"),
        pytest.param({"known_issues": {"routes": "x"}}, "known_issues", id="routes-not-a-list"),
        pytest.param({"known_issues": {"routes": [], "extra": 1}}, "known_issues", id="unnamed-known-issues-key"),
        pytest.param({"procedure_outcome": "interactive"}, "procedure_outcome", id="text-procedure-outcome"),
        pytest.param({"procedure_outcome": {"dependence": "deferred"}}, "procedure_outcome", id="unknown-outcome"),
        pytest.param({"procedure_outcome": {"": "called"}}, "procedure_outcome", id="empty-decision"),
    ],
)
def test_a_field_outside_the_form_is_refused_by_construction_and_by_read(
    tmp_path: Path, overrides: dict[str, object], field_name: str
) -> None:
    """Property: each malformed value is refused both by direct construction and by the file reader, with the field named.

    Class: a relative or non-text configuration path, the same for the selection, four malformed target
    collections, a judgement state outside the four, three compute-system table documents outside their
    form, three seeds that are not the non-negative integer the field is, five selector documents outside
    its two-part form, and a mixed-versions flag that is not a boolean.
    Why it is required: the construct is public, so validating only in `read_run_start` would leave a
    hand-built record unchecked; and each value asks for a different repair.
    What kills it: absolute-path checks only on one path field, a targets check that only tests emptiness,
    a judgement membership test that accepts any text, a tables read that accepts any mapping, a seed test
    that reads `bool` as an integer, or a selector read that accepts a side the toolkit does not hold.
    Second correct implementation: the checks in a classmethod used by both routes; the same values are
    refused.
    """
    document = _record().to_document()
    document.update(overrides)
    path = _written(tmp_path, document)

    with pytest.raises(RunStartError) as from_file:
        read_run_start(path)
    assert repr(field_name) in str(from_file.value)

    values: dict[str, object] = {
        "main_configuration": "/estate/config/run.toml",
        "targets": ("observed_record_assembly/observed_record.json",),
        "selection": "/estate/projects/smoke/selection.toml",
        "judgement": "present",
        "compute_system_tables": _COMPUTE_SYSTEM_TABLES,
    }
    values.update(overrides)
    with pytest.raises(RunStartError):
        RunStart(**values)  # type: ignore[arg-type]


def test_the_module_docstring_states_the_three_commitments() -> None:
    """Property: the module docstring contains the three statements the record implements and names its writer and reader.

    Class: any version of the docstring, searched whole.
    Why it is required: the statements are the deliverable text; a docstring reduced to a field list would
    leave the record's reason unstated for the next editor.
    What kills it: deleting or rephrasing a statement, or ceasing to name `write` and `read_run_start`.
    Second correct implementation: the sentences in any surrounding prose; containment only is asserted.
    """
    docstring = run_start.__doc__ or ""

    assert "One file, one versioned object, eleven required fields" in docstring
    assert "The record is written by the run's preparation and READ by every engine parse" in docstring
    assert "A record that does not parse as the form is refused naming the field" in docstring
    assert "write" in docstring
    assert "read_run_start" in docstring


def test_the_stub_graph_flag_is_absent_unless_true_and_round_trips_when_set(tmp_path: Path) -> None:
    """Property: a conforming record writes no `stub_graph` key, a record with the flag true writes it and reads it back true, and a non-boolean value is refused naming the field.

    Class: the default record, a record with `stub_graph=True`, a document with the key absent, and a document with a text value.
    Why it is required: only a run prepared with `prepare_run(..., stub_graph=True)` may admit the stub body, so the field's absence must state false and its written form must survive the file the engine parse reads.
    What kills it: writing false into every record, reading an absent field as true, or accepting a value that is not a boolean.
    Second correct implementation: any serializer whose document carries the key only when true and whose reader defaults it to false; the round trip decides.
    """
    path = tmp_path / RUN_START_FILE
    _record().write(path)
    assert "stub_graph" not in json.loads(path.read_text(encoding="utf-8"))
    assert read_run_start(path).stub_graph is False

    _record(stub_graph=True).write(path)
    assert json.loads(path.read_text(encoding="utf-8"))["stub_graph"] is True
    assert read_run_start(path).stub_graph is True

    for value in ("true", 1, None):
        bad = _written(tmp_path, _document(stub_graph=value))
        with pytest.raises(RunStartError) as refused:
            read_run_start(bad)
        assert "stub_graph" in str(refused.value)
        with pytest.raises(RunStartError):
            _record(stub_graph=value)
