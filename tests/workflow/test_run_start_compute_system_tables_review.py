"""Check the run-start record's compute-system tables against the cases the primary checks leave open.

The primary checks round-trip one record and edit the configuration after preparation. These checks read the
record file the preparing step actually wrote, refuse each kind of malformed table the reader can meet, pin the
record's field order, and rewrite the record's tables after preparation to show the provenance file states the
record and never the configuration.
"""

from __future__ import annotations

import hashlib
import json
from dataclasses import replace
from pathlib import Path

import pytest

import multidriver_swg.workflow.pre_run as pre_run
from multidriver_swg.dispatch import SideSelection
from multidriver_swg.run_configuration.main_configuration import ComputeSystemTables, MainConfiguration
from multidriver_swg.workflow.end_of_run import END_OF_RUN_RECORD
from multidriver_swg.workflow.exercised_set import PROVENANCE_FILE, read_provenance
from multidriver_swg.workflow.pre_run import prepare_run
from multidriver_swg.workflow.run_start import RUN_START_FILE, RunStart, RunStartError, read_run_start
from tests.workflow.conftest import (
    Estate,
    ToolkitCopy,
    baseline_compute_system_tables,
    bind_three_keys,
    write_assembly_products,
)
from tests.workflow.test_ruling_stop import stubbed_merge_row


@pytest.fixture
def toolkit_copy(toolkit_copy: ToolkitCopy) -> ToolkitCopy:
    """The committed copy with the merge row's registered body removed, so the fit samples the shared stub record's candidates."""
    return stubbed_merge_row(toolkit_copy)


_TABLES = ComputeSystemTables.from_document(
    {
        **baseline_compute_system_tables(),
        "marginal_distribution_fitting": {
            "fit_metric_set": "real-space-likelihood",
            "gof_pvalue_calibration": "parametric-bootstrap",
            "pvalue_thresholds": [0.02, 0.3],
            "bootstrap_replicates": 333,
            "calibration_finalists": 4,
        },
        "event_occurrence_modelling": {
            "year_start": "01-01",
            "missing_day_limit": 10,
            "synthetic_years": 1000,
            "count_route": None,
            "reserve": 0.5,
            "draw_limit": 1000000,
        },
    },
    "_TABLES in test_run_start_compute_system_tables_review",
)


def _record(**overrides: object) -> RunStart:
    """A conforming record, with `overrides` applied to its value fields."""
    values: dict[str, object] = {
        "main_configuration": "/estate/config/run.toml",
        "targets": ("observed_record_assembly/observed_record.json",),
        "selection": None,
        "judgement": "kept-absent",
        "compute_system_tables": _TABLES,
        "side_selection": SideSelection(),
    }
    values.update(overrides)
    return RunStart(**values)  # type: ignore[arg-type]


def _document_at(tmp_path: Path, mutate) -> Path:
    """Write a conforming record's document, mutated by `mutate`, and return its path."""
    document = _record().to_document()
    mutate(document)
    path = tmp_path / RUN_START_FILE
    path.write_text(json.dumps(document), encoding="utf-8")
    return path


def _prepare(monkeypatch: pytest.MonkeyPatch, toolkit: ToolkitCopy, estate: Estate) -> RunStart:
    """Run the preparing step over the committed copy the estate declares."""
    monkeypatch.setattr(pre_run, "running_package_directory", lambda: toolkit.package)
    return prepare_run(MainConfiguration.load(estate.configuration), estate.configuration, stub_graph=True)


def test_the_record_the_preparing_step_wrote_holds_the_configurations_tables_in_the_judgement_slot(
    toolkit_copy: ToolkitCopy, estate: Estate, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Property: the file the preparing step writes carries the configuration's tables document verbatim, directly after `judgement`.

    Class: the estate's configuration prepared, then the written file read as plain JSON.
    Why it is required: the primary checks read the in-memory return value or the provenance file, so a
    preparing step that returned the right value but wrote another, or a serializer that moved the field,
    passes them.
    What kills it: a record written without the tables, or with them placed after the seed.
    Second correct implementation: any serializer producing the same nested document in the same order.
    """
    bind_three_keys(estate, estate.project_directory / "selection.toml")
    _prepare(monkeypatch, toolkit_copy, estate)

    document = json.loads((estate.run_output / RUN_START_FILE).read_text(encoding="utf-8"))
    products = write_assembly_products(estate.project_directory)

    configured = MainConfiguration.load(estate.configuration).compute_system_tables().to_document()
    # The preparing step resolves each product's path and records the digest of the file it names.
    for key, entry in configured["observed_record_assembly"]["products"].items():
        entry["resolved_path"] = str(products[key])
        entry["sha256"] = hashlib.sha256(products[key].read_bytes()).hexdigest()
    assert document["compute_system_tables"] == configured
    keys = list(document)
    assert keys.index("compute_system_tables") == keys.index("judgement") + 1
    assert read_run_start(estate.run_output / RUN_START_FILE).compute_system_tables.to_document() == configured


@pytest.mark.parametrize("value", [None, 3, "text", [], [{"marginal_distribution_fitting": {}}], True])
def test_a_tables_field_that_is_not_a_table_is_refused_naming_the_field_and_the_file(
    tmp_path: Path, value: object
) -> None:
    """Property: a `compute_system_tables` value that is not a JSON object is refused as a record defect naming the field and the file.

    Class: null, a number, a string, an empty array, an array holding a table, and a boolean.
    Why it is required: the reader walks the value's keys, so each of these would otherwise surface as the
    interpreter's own exception, or as a silent acceptance of an empty list, rather than the record's refusal.
    What kills it: a reader that passes the raw value to the tables' reader, or that tests truthiness.
    Second correct implementation: any kind check before the tables' reader; the same field and path decide.
    """
    path = _document_at(tmp_path, lambda document: document.update(compute_system_tables=value))

    with pytest.raises(RunStartError) as refused:
        read_run_start(path)

    assert "'compute_system_tables'" in str(refused.value)
    assert str(path) in str(refused.value)


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("fit_metric_set", "no-such-set"),
        ("gof_pvalue_calibration", 5),
        ("bootstrap_replicates", 0),
        ("bootstrap_replicates", "many"),
        ("pvalue_thresholds", [0.5]),
        ("pvalue_thresholds", [0.5, 0.1]),
        ("calibration_finalists", -2),
    ],
)
def test_a_table_field_outside_its_form_is_refused_as_a_record_defect(
    tmp_path: Path, field: str, value: object
) -> None:
    """Property: a table field the configuration would refuse is refused by the record's reader as a `RunStartError` naming the field and the file.

    Class: one bad value for each of the five fields in turn, written into an otherwise conforming record.
    Why it is required: the record is read by every parse, so a value its reader admitted would reach a job
    that the loader would have stopped; and the refusal must be the record's own type, which the graph-start
    gate catches.
    What kills it: a reader that rebuilds the table field by field without the form's checks, or one that
    lets the configuration's error type escape.
    Second correct implementation: any reader built on the tables' own reader; the same field decides.
    """

    def corrupt(document: dict[str, object]) -> None:
        tables = document["compute_system_tables"]
        assert isinstance(tables, dict)
        fitting = tables["marginal_distribution_fitting"]
        assert isinstance(fitting, dict)
        fitting[field] = value

    path = _document_at(tmp_path, corrupt)

    with pytest.raises(RunStartError) as refused:
        read_run_start(path)

    assert field in str(refused.value)
    assert str(path) in str(refused.value)


def test_a_table_field_the_record_omits_is_refused_and_a_record_with_an_unnamed_top_level_key_is_refused(
    tmp_path: Path,
) -> None:
    """Property: a record whose fitting table omits a required field, and one carrying a tenth key, are each refused.

    Class: the fitting table without `fit_metric_set`, then the document with an extra top-level key.
    Why it is required: the closed key set is what makes a misspelled field loud; a nine-field form that
    admitted a tenth would let a writer state a fact nothing reads.
    What kills it: a `_FIELDS` that was not extended, or a reader that defaults a missing required field.
    Second correct implementation: any closed key check; the same two refusals result.
    """

    def drop(document: dict[str, object]) -> None:
        tables = document["compute_system_tables"]
        assert isinstance(tables, dict)
        fitting = tables["marginal_distribution_fitting"]
        assert isinstance(fitting, dict)
        del fitting["fit_metric_set"]

    path = _document_at(tmp_path, drop)
    with pytest.raises(RunStartError) as missing:
        read_run_start(path)
    assert "fit_metric_set" in str(missing.value)

    path = _document_at(tmp_path, lambda document: document.update(compute_system_table=1))
    with pytest.raises(RunStartError) as extra:
        read_run_start(path)
    assert "compute_system_table" in str(extra.value)


@pytest.mark.parametrize("value", [None, {}, _TABLES.to_document(), "tables"])
def test_a_record_built_with_anything_but_the_tables_type_is_refused(value: object) -> None:
    """Property: constructing a record with a value that is not a `ComputeSystemTables` is refused naming the field, even when it is the tables' own document.

    Class: null, an empty mapping, the tables' document, and a string.
    Why it is required: the in-memory record is the type the writer serializes, so a document passed in its
    place would be written through a method it lacks, or written as it stands and read back as a different
    type.
    What kills it: a construction that stores whatever it is given.
    Second correct implementation: a type check at construction or at write; both refuse before any file.
    """
    with pytest.raises(RunStartError) as refused:
        _record(compute_system_tables=value)

    assert "'compute_system_tables'" in str(refused.value)


def test_the_provenance_file_states_the_record_and_not_the_configuration(
    toolkit_copy: ToolkitCopy, estate: Estate, monkeypatch: pytest.MonkeyPatch, engine
) -> None:
    """Property: tables rewritten into the record after preparation, differing from every value the configuration holds, are the ones the provenance file's inputs state.

    Class: the estate prepared, then the record's file rewritten with distinct tables, then the engine run.
    Why it is required: the primary check edits the configuration and shows the value did not follow it; a
    provenance step that captured the tables once at preparation, from the configuration, into some other
    place passes that and still does not read the record the jobs read.
    What kills it: any provenance route other than the record the engine parsed.
    Second correct implementation: any route that reads the record; the five distinct values decide.
    """
    bind_three_keys(estate, estate.project_directory / "selection.toml")
    prepared = _prepare(monkeypatch, toolkit_copy, estate)
    record_path = estate.run_output / RUN_START_FILE
    # The pre-selection row reads the products the preparing step resolved, so the replacement keeps that table.
    tables = replace(_TABLES, observed_record_assembly=prepared.compute_system_tables.observed_record_assembly)
    assert prepared.compute_system_tables != tables
    replaced = RunStart(
        main_configuration=prepared.main_configuration,
        targets=prepared.targets,
        selection=prepared.selection,
        judgement=prepared.judgement,
        compute_system_tables=tables,
        seed=prepared.seed,
        side_selection=prepared.side_selection,
        allow_mixed_versions=prepared.allow_mixed_versions,
        stub_graph=prepared.stub_graph,
    )
    replaced.write(record_path)

    completed = engine(toolkit_copy, estate)

    assert completed.returncode == 0, completed.stderr
    provenance = read_provenance(estate.run_output / END_OF_RUN_RECORD / PROVENANCE_FILE)
    inputs = provenance["inputs"]
    assert isinstance(inputs, dict)
    assert inputs["compute_system_tables"] == tables.to_document()
    assert set(inputs) >= {"main_configuration", "targets", "selection", "judgement", "compute_system_tables"}
