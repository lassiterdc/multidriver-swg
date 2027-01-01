"""Check the run-start record's compute-system tables: its form, and the values a prepared run states.

The tables exist so a job reads its system's run-level values from the record the preparing step wrote,
rather than parsing the configuration file a second time — a read of a file the operator may have edited
since preparation. These checks therefore read the record's file, then run the real engine over it, and edit
the configuration between the two steps to show which file the values came from.

Every check names the wrong implementation it is red under: a record whose version literal did not move, a
reader that defaults a missing table, a reader that parses the table itself instead of the tables' one
reader, a preparing step that does not copy the tables, and a provenance step that reads the configuration
rather than the record.
"""

from __future__ import annotations

import json
from pathlib import Path

import pytest

import multidriver_swg.workflow.pre_run as pre_run
from multidriver_swg.dispatch import SideSelection
from multidriver_swg.run_configuration.main_configuration import (
    ComputeSystemTables,
    EventOccurrenceModellingConfiguration,
    MainConfiguration,
    MarginalDistributionFittingConfiguration,
)
from multidriver_swg.workflow.end_of_run import END_OF_RUN_RECORD
from multidriver_swg.workflow.exercised_set import PROVENANCE_FILE, read_provenance
from multidriver_swg.workflow.pre_run import prepare_run
from multidriver_swg.workflow.run_start import (
    RUN_START_FILE,
    RUN_START_RULE,
    RunStart,
    RunStartError,
    read_run_start,
)
from tests.workflow.conftest import Estate, ToolkitCopy, bind_three_keys
from tests.workflow.test_ruling_stop import stubbed_merge_row


@pytest.fixture
def toolkit_copy(toolkit_copy: ToolkitCopy) -> ToolkitCopy:
    """The committed copy with the merge row's registered body removed, so the fit samples the shared stub record's candidates."""
    return stubbed_merge_row(toolkit_copy)


# The tables a record built here carries, with values the estate's configuration does not hold: a round trip
# that defaulted the record's field, or read the configuration instead, cannot reproduce them.
_TABLES = ComputeSystemTables(
    marginal_distribution_fitting=MarginalDistributionFittingConfiguration(
        fit_metric_set="real-space-likelihood",
        gof_pvalue_calibration="parametric-bootstrap",
        pvalue_thresholds=(0.01, 0.25),
        bootstrap_replicates=250,
        calibration_finalists=7,
    ),
    event_occurrence_modelling=EventOccurrenceModellingConfiguration(
        year_start="01-01",
        missing_day_limit=10,
        synthetic_years=1000,
        reserve=0.5,
        draw_limit=1000000,
    ),
)

# The value the estate's own configuration carries, which the preparing step must copy into the record.
_ESTATE_FIT_METRIC_SET = "legacy-scales"

# The value the configuration is edited to AFTER preparation, in the second run below. It names the other
# side of the same pair, so a provenance file that read the configuration would state it.
_EDITED_FIT_METRIC_SET = "real-space-likelihood"

# The bootstrap count the estate's table omits: the loader writes the design's default into the value, so a
# record and a provenance file that carried the absence instead would not read as this number.
_DEFAULT_BOOTSTRAP_REPLICATES = 1999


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


def _written(tmp_path: Path, document: object) -> Path:
    """Write `document` as JSON to the record's file name under `tmp_path` and return the path."""
    path = tmp_path / RUN_START_FILE
    path.write_text(json.dumps(document, indent=2) + "\n", encoding="utf-8")
    return path


def _prepare(monkeypatch: pytest.MonkeyPatch, toolkit: ToolkitCopy, estate: Estate) -> RunStart:
    """Run the preparing step as the command does, over the committed copy the estate declares."""
    monkeypatch.setattr(pre_run, "running_package_directory", lambda: toolkit.package)
    return prepare_run(MainConfiguration.load(estate.configuration), estate.configuration, stub_graph=True)


def _provenance(estate: Estate) -> dict[str, object]:
    """Read the run's provenance file out of its end-of-run record."""
    return read_provenance(estate.run_output / END_OF_RUN_RECORD / PROVENANCE_FILE)


def _tables_of(document: dict[str, object]) -> dict[str, object]:
    """Return the `compute_system_tables` entry of a provenance document, refusing a file that carries none."""
    inputs = document["inputs"]
    assert isinstance(inputs, dict)
    tables = inputs["compute_system_tables"]
    assert isinstance(tables, dict)
    return tables


def _edit_configuration(estate: Estate, old: str, new: str) -> None:
    """Replace the one configuration line `old` with `new`, refusing a file that holds it twice."""
    text = estate.configuration.read_text(encoding="utf-8")
    assert text.count(old) == 1, text
    estate.configuration.write_text(text.replace(old, new), encoding="utf-8")


def test_a_record_round_trips_the_tables_and_refuses_the_two_defects(tmp_path: Path) -> None:
    """Property: a record carrying the tables writes them as one nested document and reads back equal, while the previous form and a `:4` record without the field are each refused.

    Class: one conforming record with values the defaults cannot produce, then the same file with its
    version literal set to the previous form, then the same file with the field removed.
    Why it is required: the tables are the run's copy of the values its jobs read at a time when the
    configuration may already have been edited, so a record that lost them, or read them back defaulted,
    would state a run nobody prepared; and a record of the previous form names no such field at all.
    What kills it: leaving the literal at `run-start:3`, defaulting an absent field, writing the table flat
    rather than nested, or reading it back through `MarginalDistributionFittingConfiguration` alone.
    Second correct implementation: any serializer for the same value, with the reader's closed key set and
    `ComputeSystemTables.from_document` doing the refusal; the same three outcomes result.
    """
    path = tmp_path / RUN_START_FILE
    record = _record()

    record.write(path)
    read = read_run_start(path)

    assert read == record
    assert read.compute_system_tables == _TABLES
    document = json.loads(path.read_text(encoding="utf-8"))
    assert document["compute_system_tables"] == _TABLES.to_document()
    assert document["format"] == RUN_START_RULE

    document["format"] = "run-start:3"
    _written(tmp_path, document)
    with pytest.raises(RunStartError) as older:
        read_run_start(path)
    assert "'format'" in str(older.value)

    document["format"] = RUN_START_RULE
    document.pop("compute_system_tables")
    _written(tmp_path, document)
    with pytest.raises(RunStartError) as absent:
        read_run_start(path)
    assert "'compute_system_tables'" in str(absent.value)


def test_the_reader_uses_the_tables_own_reader_and_names_the_record(tmp_path: Path) -> None:
    """Property: a record whose table names a field the form does not, or omits the table, is refused naming that field and the record's path.

    Class: a `:4` document whose `marginal_distribution_fitting` table carries an unnamed key, and the same
    document with no table at all.
    Why it is required: the tables' shape has one reader, and a record that carried its own copy of the
    table's fields would accept a key the configuration refuses — so a value live in no job would read as
    prepared. The path belongs in the message because the repair is an edit to that file.
    What kills it: a record-level parse of the table, or a refusal that names the field alone.
    Second correct implementation: any call into `ComputeSystemTables.from_document`; the same field and
    the same path decide.
    """
    document = _record().to_document()
    table = document["compute_system_tables"]
    assert isinstance(table, dict)
    fitting = table["marginal_distribution_fitting"]
    assert isinstance(fitting, dict)
    fitting["unexpected"] = 1
    path = _written(tmp_path, document)

    with pytest.raises(RunStartError) as unnamed:
        read_run_start(path)
    assert "unexpected" in str(unnamed.value)
    assert str(path) in str(unnamed.value)

    document["compute_system_tables"] = {}
    _written(tmp_path, document)
    with pytest.raises(RunStartError) as missing:
        read_run_start(path)
    assert "marginal_distribution_fitting" in str(missing.value)
    assert str(path) in str(missing.value)


def test_a_prepared_run_writes_the_prepared_tables_into_provenance(
    tmp_path: Path, toolkit_copy: ToolkitCopy, estate: Estate, monkeypatch: pytest.MonkeyPatch, engine
) -> None:
    """Property: a run prepared from a configuration whose fit metric set is `legacy-scales` writes a provenance file whose `inputs` name that value and the bootstrap count the loader defaulted.

    Class: the estate's own configuration, prepared and then run over the committed copy.
    Why it is required: this is the whole route the tables travel — configuration, preparing step, record,
    end-of-run step, provenance file — and the file is how a reader of a finished run learns which run-level
    values produced it. The bootstrap count is 1999 although the file omits it, so the route carries the
    value the loader wrote rather than the file's absence.
    What kills it: a preparing step that does not copy the tables, a reader that drops the field, or a
    provenance step that builds its inputs from the configuration's own text.
    Second correct implementation: the same values copied by any other route, so long as they come from the
    record; the same two numbers decide.
    """
    bind_three_keys(estate, estate.project_directory / "selection.toml")
    record = _prepare(monkeypatch, toolkit_copy, estate)
    assert record.compute_system_tables.marginal_distribution_fitting.fit_metric_set == _ESTATE_FIT_METRIC_SET

    completed = engine(toolkit_copy, estate)

    assert completed.returncode == 0, completed.stderr
    tables = _tables_of(_provenance(estate))
    fitting = tables["marginal_distribution_fitting"]
    assert isinstance(fitting, dict)
    assert fitting["fit_metric_set"] == _ESTATE_FIT_METRIC_SET
    assert fitting["bootstrap_replicates"] == _DEFAULT_BOOTSTRAP_REPLICATES


def test_a_configuration_edited_after_preparation_leaves_the_prepared_values_in_provenance(
    tmp_path: Path, toolkit_copy: ToolkitCopy, estate: Estate, monkeypatch: pytest.MonkeyPatch, engine
) -> None:
    """Property: a configuration edited to the other fit metric set after the run was prepared leaves the prepared value in the provenance file.

    Class: the same run as above, with the configuration rewritten between preparation and the engine.
    Why it is required: the record exists so every job states the values the run started with; the primary
    check leaves the configuration alone, so a provenance step that re-read the file it names passes there.
    What kills it: a provenance step that loads the configuration the record names, or a preparation that
    records a path where the values themselves belong.
    Second correct implementation: any copy of the values taken once at preparation; the record's value and
    the edited file's value decide.
    """
    bind_three_keys(estate, estate.project_directory / "selection.toml")
    _prepare(monkeypatch, toolkit_copy, estate)
    _edit_configuration(
        estate,
        f'fit_metric_set = "{_ESTATE_FIT_METRIC_SET}"',
        f'fit_metric_set = "{_EDITED_FIT_METRIC_SET}"',
    )
    assert f'fit_metric_set = "{_EDITED_FIT_METRIC_SET}"' in estate.configuration.read_text(encoding="utf-8")

    completed = engine(toolkit_copy, estate)

    assert completed.returncode == 0, completed.stderr
    tables = _tables_of(_provenance(estate))
    fitting = tables["marginal_distribution_fitting"]
    assert isinstance(fitting, dict)
    assert fitting["fit_metric_set"] == _ESTATE_FIT_METRIC_SET
