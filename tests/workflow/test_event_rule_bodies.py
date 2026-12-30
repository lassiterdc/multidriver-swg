"""Check the two event rows' registered bodies through the engine, and the fingerprint their configuration table gives them.

The engine runs as a subprocess on the committed toolkit copy `conftest.committed_copy` builds, with the shared stub
documents standing in for `observed_record_pre_selection` and `observed_record_assembly` only: the per-source row, the
fit row, the assembled-record row and the candidate-fitting row run as shipped. A run with no stub documents stops at
the first refused read, because the stubs write empty files and both event bodies read real documents; every case
here installs the shared baseline documents first, through the estate fixture.
"""

from __future__ import annotations

import hashlib
import re
from dataclasses import replace

import pytest

from multidriver_swg.combined_event_identification.event_set import read_event_set
from multidriver_swg.combined_event_identification.source_documents import read_per_source_event_sets
from multidriver_swg.event_frequency_assessment import artifact
from multidriver_swg.run_configuration.main_configuration import MainConfiguration
from multidriver_swg.workflow.fingerprint import row_fingerprint
from multidriver_swg.workflow.graph import GRAPH, IDENTITY_FILE, rule_named
from multidriver_swg.workflow.rule_bodies import COMBINED_EVENT_RULE, PER_SOURCE_RULE, RULE_BODIES
from tests.workflow.conftest import (
    BASELINE_TABLES,
    Estate,
    ToolkitCopy,
    commit_all,
    configuration_text,
    write_record,
)
from tests.workflow.test_ruling_stop import stubbed_merge_row


@pytest.fixture
def toolkit_copy(toolkit_copy: ToolkitCopy) -> ToolkitCopy:
    """The committed copy with the merge row's registered body removed, so the fit samples the shared stub record's candidates."""
    return stubbed_merge_row(toolkit_copy)


PER_SOURCE = f"{PER_SOURCE_RULE}/per_source_event_sets.json"
EVENT_SET = f"{COMBINED_EVENT_RULE}/event_set.json"
CANDIDATES = "marginal_distribution_fitting/candidate_marginals.json"
EVENT_ROWS = (PER_SOURCE_RULE, COMBINED_EVENT_RULE)


def _reported(completed, estate: Estate) -> str:
    """Everything an engine run reported: its two streams and the logs it wrote under the run output."""
    directory = estate.run_output / ".snakemake" / "log"
    logs = [log.read_text(encoding="utf-8") for log in sorted(directory.glob("*.log"))] if directory.is_dir() else []
    return "\n".join([completed.stdout, completed.stderr, *logs])


def test_the_engine_run_writes_both_event_documents_and_the_event_set_names_the_bytes_it_read(
    toolkit_copy: ToolkitCopy, estate: Estate, engine
) -> None:
    """Property: a run over the shared baseline writes both event documents, and the event set's record section is the sha256 of the observed record's bytes and its fits section names fits of the artifact the fit row wrote.

    Class: the engine over a copy whose pre-selection and assembly rows write the shared documents, with both event rows
    and the fit row running their registered bodies.
    Why it is required: the bodies read their documents by path and the run-start record by the working directory, so
    only a real engine run shows that the paths the rows are handed are the paths the bodies read, and that the record
    id and fit identifiers written are those of the files on disk rather than of a fixture.
    What kills it: a body that composes from a different file than its input, a record id computed from anything but the
    record's bytes, or a fits section that is empty or names fits the fit artifact does not hold.
    Second correct implementation: a body that hashes the bytes itself; the same record id results.
    """
    write_record(estate, (PER_SOURCE, EVENT_SET), stub_graph=True)

    completed = engine(toolkit_copy, estate)

    assert completed.returncode == 0, _reported(completed, estate)[-3000:]
    per_source = read_per_source_event_sets(estate.run_output / PER_SOURCE)
    assert per_source.rain
    assert per_source.surge
    record_path = estate.run_output / "observed_record_assembly" / "observed_record.json"
    fits_path = estate.run_output / "event_frequency_fit" / "exceedance_fits.json"
    document = read_event_set(estate.run_output / EVENT_SET)
    assert document.record == hashlib.sha256(record_path.read_bytes()).hexdigest()
    written = artifact.read(fits_path)
    assert written.record == document.record
    fit_identifiers = {fit.identifier for by_method in written.fits.values() for fit in by_method.values()}
    assert document.fits
    assert set(document.fits) <= fit_identifiers
    for row in EVENT_ROWS:
        assert (estate.run_output / row / IDENTITY_FILE).is_file(), row


def test_a_run_without_the_assembled_rows_registration_fails_in_the_candidate_fitting_body_on_the_empty_event_set(
    toolkit_copy: ToolkitCopy, estate: Estate, engine
) -> None:
    """Property: with the `combined_event_identification` entry removed from the copy's registry, the stub writes a zero-byte `event_set.json` and the run fails in `marginal_distribution_fitting`, whose reader refuses that file by `CandidateFittingError` naming its path.

    Class: the same estate and record as the passing run, in a copy whose `RULE_BODIES` lacks the assembled row.
    Why it is required: it shows the passing run's event set came from the registered body and not from some other row,
    and that the downstream reader refuses an empty event set rather than treating it as no events.
    What kills it: a stub that writes a parseable event set, a reader that reads zero bytes as an empty document, or a
    failure in another row.
    Second correct implementation: removing the entry by text edit instead of appending a `del`; the same refusal.
    """
    bodies = toolkit_copy.package / "workflow" / "rule_bodies.py"
    bodies.write_text(
        bodies.read_text(encoding="utf-8") + f"\n\ndel RULE_BODIES[{COMBINED_EVENT_RULE!r}]\n", encoding="utf-8"
    )
    commit = commit_all(toolkit_copy.root, "drop the assembled row's registration")
    (estate.project_directory / "toolkit_revision.toml").write_text(
        f'rule = "toolkit-revision:1"\ncommit = "{commit}"\n', encoding="utf-8"
    )
    write_record(estate, (CANDIDATES,), stub_graph=True)

    completed = engine(replace(toolkit_copy, commit=commit), estate)

    assert completed.returncode != 0
    assert (estate.run_output / EVENT_SET).stat().st_size == 0
    reported = _reported(completed, estate)
    assert "CandidateFittingError" in reported, reported[-6000:]
    assert "event_set.json" in reported, reported[-6000:]
    assert not (estate.run_output / CANDIDATES).exists()


def test_a_dry_run_plans_the_per_source_row_between_pre_selection_and_the_licence_and_builds_nothing(
    toolkit_copy: ToolkitCopy, estate: Estate, engine
) -> None:
    """Property: a dry run over the event-set record plans the per-source row after the pre-selection row and before the licence row, and builds nothing.

    Class: the engine's planning pass over the same record as the passing run. The licence row is the run's first
    checkpoint, so the engine plans no row after it until that row has run; the rows after the licence are therefore
    ordered by the table's reads in the next case and not by a planning pass.
    Why it is required: the order is the engine's reading of each row's declared reads, so a per-source row that read
    the wrong artifact would run in another place while every file still came out right.
    What kills it: a per-source row that reads the merged record, or a row that is planned after the licence row.
    Second correct implementation: any planner that orders by the same reads; the same relative order results.
    """
    write_record(estate, (PER_SOURCE, EVENT_SET), stub_graph=True)

    completed = engine(toolkit_copy, estate, extra_arguments=("--dry-run",))

    assert completed.returncode == 0, _reported(completed, estate)[-3000:]
    planned = re.findall(r"^(?:local)?(?:rule|checkpoint) (\w+):", completed.stdout, flags=re.MULTILINE)
    assert planned.index("observed_record_pre_selection") < planned.index(PER_SOURCE_RULE)
    assert planned.index(PER_SOURCE_RULE) < planned.index("observed_record_licence")
    assert COMBINED_EVENT_RULE not in planned
    assert not any((estate.run_output / row).exists() for row in (PER_SOURCE_RULE, "observed_record_licence"))


def test_the_table_orders_the_event_rows_around_the_merge_and_fit_rows_and_registers_both_bodies() -> None:
    """Property: the per-source row precedes the merge row, the fit row follows it, the assembled row follows the fit row and reads its fits, and both event bodies are registered.

    Class: the constant table and the registry, read as the workflow file's rendering loop reads them.
    Why it is required: the engine orders rows by their reads, so a row reading the wrong artifact would still run but
    in another place; the registry entry is what makes the row run a body at all.
    What kills it: an assembled row that does not read the fits, or a registry missing either entry.
    Second correct implementation: any order of the table's rows that keeps every read after its producer.
    """
    names = [rule.name for rule in GRAPH]
    assert names.index(PER_SOURCE_RULE) < names.index("observed_record_assembly")
    assert (
        names.index("observed_record_assembly") < names.index("event_frequency_fit") < names.index(COMBINED_EVENT_RULE)
    )
    assert "exceedance_fits.json" in rule_named(COMBINED_EVENT_RULE).reads
    assert {PER_SOURCE_RULE, COMBINED_EVENT_RULE} <= set(RULE_BODIES)


def _configuration_with_separation(estate: Estate, separation: str) -> MainConfiguration:
    """Return the estate's configuration reloaded with the rain separation set to `separation` and everything else fixed."""
    fragment = BASELINE_TABLES["combined_event_identification"].replace(
        '[combined_event_identification.rain]\nseparation = "12h"',
        f'[combined_event_identification.rain]\nseparation = "{separation}"',
    )
    estate.configuration.write_text(
        configuration_text(estate_root=estate.root, overlay={"combined_event_identification": fragment}),
        encoding="utf-8",
    )
    return MainConfiguration.load(estate.configuration)


def test_the_row_fingerprint_of_both_event_rows_moves_with_the_rain_separation_alone(estate: Estate) -> None:
    """Property: changing `combined_event_identification.rain.separation` and nothing else changes the fingerprint of both event rows, and leaves the licence row's unchanged.

    Class: two loaded configurations over the same seed that differ in one table value.
    Why it is required: both bodies read the run's event definitions from the run-start record, so a row whose digest
    ignored the table would not rerun when a definition moved, and a digest that moved a row that reads no table would
    rerun it for nothing.
    What kills it: a missing `configuration_table` on either row, or one naming another table.
    Second correct implementation: digesting the table through `configuration_reads` key by key; both rows still move.
    """
    before = _configuration_with_separation(estate, "12h")
    after = _configuration_with_separation(estate, "6h")

    for row in EVENT_ROWS:
        assert row_fingerprint(rule_named(row), before) != row_fingerprint(rule_named(row), after), row
    licence = rule_named("observed_record_licence")
    assert row_fingerprint(licence, before) == row_fingerprint(licence, after)
