"""The fit row's declared settings, the params the workflow binds from them, and the reruns they cause.

Two halves make the trigger work: a row's non-file settings are digested into one value, and the workflow file
binds that value into the row's `params` so the engine rebuilds the row when a setting moves.
`test_row_fingerprint.py` owns the digest's properties over rows a case declares; this file owns the one row the
criterion is about — what `event_frequency_fit` declares, that those names are the ones the run's own
configuration document carries, and that a changed setting actually schedules the row.

THE RERUN CASES RUN THE ENGINE, because a binding nothing acts on passes every assertion made over its text. Each
case gets its own small run built to the fit row, and then either dry-runs it — the unchanged case, which must
plan nothing — or runs it for real, which must reach the row. The year-start case is the isolating one: this row
is the ONLY row that declares the year settings, so its input is untouched and the engine names its params as
the reason. No body of the fit row itself is needed — its ancestors build through the stub body every row
already has, and a changed setting is judged before any body is reached.

The helpers are `test_row_fingerprint.py`'s and `test_pre_run.py`'s, imported rather than restated: one
configuration writer, one record stand-in, and one prepared estate serve both files.
"""

from __future__ import annotations

import json
import os
import re
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

import pytest

from multidriver_swg.event_frequency_assessment.artifact import assembled_candidates, record_id
from multidriver_swg.event_frequency_assessment.artifact import read as read_artifact
from multidriver_swg.event_frequency_assessment.fit import fit_identifier
from multidriver_swg.run_configuration.main_configuration import MainConfiguration
from multidriver_swg.workflow import pre_run, rule_bodies
from multidriver_swg.workflow.fingerprint import row_fingerprint
from multidriver_swg.workflow.graph import rule_named
from multidriver_swg.workflow.pre_run import PreRunError, prepare_run
from multidriver_swg.workflow.rule_bodies import RuleContext, event_frequency_fit_body
from tests.workflow.conftest import ToolkitCopy, commit_stub_documents, committed_copy, run_engine
from tests.workflow.test_pre_run import _Estate, _estate
from tests.workflow.test_row_fingerprint import _configuration, _Record, _Tables
from tests.workflow.test_ruling_stop import stubbed_merge_row

FIT_ROW = "event_frequency_fit"

#: The row's declaration as the criterion states it: the table its own settings live in, and the two keys a
#: record year is read under. Every case below reads this pair, so a case cannot pass against a spelling the
#: row does not carry.
DECLARED_TABLE = "event_frequency_assessment"
DECLARED_READS = (
    "event_occurrence_modelling.year_start",
    "event_occurrence_modelling.missing_day_limit",
)

#: The artifact the row reads, whose candidate group carries the floors its declaration leaves out.
RECORD_FIXTURE = (
    Path(__file__).resolve().parents[1] / "event_frequency_assessment" / "fixtures" / "observed_record_candidates.json"
)

#: The output the rerun cases plan for, so the run is the fit row and its ancestors and not the whole graph.
TARGET = "event_frequency_fit/exceedance_fits.json"

#: The fit row's input, whose target builds the rows above the fit and not the fit itself.
RECORD_TARGET = "observed_record_assembly/observed_record.json"

#: A run's own seed and year start, as the prepared estate states them and as every rerun case starts from.
SEED = 12345
YEAR_START = "01-01"


def _document(configuration: MainConfiguration) -> dict[str, object]:
    """Return the configuration's tables in the one-level document form the run-start record carries."""
    return configuration.compute_system_tables().to_document()


def _stated(estate: _Estate, *, seed: int, year_start: str) -> None:
    """Rewrite the prepared estate's configuration with the stated seed and year start, so one case changes one setting."""
    text = estate.configuration.read_text(encoding="utf-8")
    text = re.sub(r"^seed = \d+$", f"seed = {seed}", text, flags=re.MULTILINE)
    text = re.sub(r'^year_start = "\d\d-\d\d"$', f'year_start = "{year_start}"', text, flags=re.MULTILINE)
    estate.configuration.write_text(text, encoding="utf-8")


def _record(toolkit: ToolkitCopy, estate: _Estate) -> None:
    """Write the run's start record as the command would, with the revision gate's package pointed at the copy."""
    with patch.object(pre_run, "running_package_directory", lambda: toolkit.package):
        prepare_run(MainConfiguration.load(estate.configuration), estate.configuration, stub_graph=True)


def _jobs(logged: str) -> dict[str, str]:
    """Return each job the engine reported, its rule's name mapped to the block of lines it logged for it.

    A job's block opens with a header naming the kind of job — `localrule` or `localcheckpoint` for a row,
    bare `rule` or `checkpoint` under another executor — and the block's own lines follow, so the header's
    shape is what decides a job from the rest of the log rather than a rule name appearing somewhere in it.
    """
    reported: dict[str, str] = {}
    current: str | None = None
    for line in logged.splitlines():
        stripped = line.strip()
        kind, _, name = stripped.partition(" ")
        if name.endswith(":") and (kind.endswith("rule") or kind.endswith("checkpoint")):
            current = name[:-1]
            reported[current] = ""
        elif current is not None:
            reported[current] += stripped + "\n"
    return reported


def _engine_jobs(
    toolkit: ToolkitCopy, estate: _Estate, cache_root: Path, *, dry_run: bool = False, target: str = TARGET
) -> dict[str, str]:
    """Run the engine at `target`, the fit row's output unless named — planning only when `dry_run` — and return the jobs.

    A run that executes jobs writes their blocks, with the reason the engine gives for each, to the run's own
    log file and leaves the console with the pointer to it; a run that only plans reports the blocks on the
    console and writes no log at all. The check reads whichever the engine produced.
    """
    logs = estate.run_output / ".snakemake" / "log"
    written = {log.name for log in logs.glob("*.log")} if logs.is_dir() else set()
    arguments = ("--dry-run", target) if dry_run else (target,)
    result = run_engine(toolkit, estate, cache_root=cache_root, extra_arguments=arguments)
    assert result.returncode == 0, result.stderr[-3000:]

    fresh = sorted(log for log in logs.glob("*.log") if log.name not in written) if logs.is_dir() else []
    report = fresh[-1].read_text(encoding="utf-8") if fresh else f"{result.stdout}\n{result.stderr}"
    return _jobs(report)


@pytest.fixture
def built_run(tmp_path: Path) -> tuple[ToolkitCopy, _Estate, Path]:
    """A committed copy, one estate, and a run built as far as the fit row, one per rerun case.

    A case gets its own built run because each one re-prepares the record and the metadata the next case
    compares against would then be that case's, not the build's; the build is the fit row and its ancestors,
    not the graph.

    The merge row runs the stub, so the fit samples the shared record's eight years of candidates: the five days of
    product series the estate holds merge to no candidate in a kept record year.
    """
    toolkit = commit_stub_documents(stubbed_merge_row(committed_copy(tmp_path / "toolkit")))
    estate = _estate(tmp_path, toolkit)
    _record(toolkit, estate)
    cache_root = tmp_path / "cache"
    assert FIT_ROW in _engine_jobs(toolkit, estate, cache_root)
    return toolkit, estate, cache_root


def test_the_fit_rows_declaration_names_the_table_and_the_two_keys_the_run_carries(tmp_path: Path) -> None:
    """Property: the fit row declares the assessment table and the two year keys, and the run's own configuration document states every one of them.

    Class: the row's two configuration fields, and the loaded configuration they are resolved against.
    Why it is required: a row's params are evaluated at parse time, so a declared read the document does not
    carry is refused there and every run fails to parse; declaring a name the run never states is therefore
    not a harmless typo but a run that cannot start.
    Killed by: dropping either year read, naming another table, or naming a key of that table the
    configuration does not carry.
    Second correct implementation: the same two fields stated in another order, since the payload sorts the
    reads; the document check then reads each name the row states rather than a fixed pair.
    """
    row = rule_named(FIT_ROW)
    assert (row.configuration_table, row.configuration_reads) == (DECLARED_TABLE, DECLARED_READS)

    document = _document(_configuration(tmp_path))
    for read in row.configuration_reads:
        table, key = read.split(".")
        assert key in document[table], read


def test_the_candidate_floors_need_no_read_because_the_rows_own_input_carries_them(tmp_path: Path) -> None:
    """Property: the row declares no floor read, no configuration key is a floor, and the record the row reads states one per variable.

    Class: the row's declaration, the configuration document, and the observed record's candidate group as the
    artifact's own reader returns it.
    Why it is required: the digest covers every setting a row reads, and the floors a fit applies are settings
    of exactly that kind — so their absence from the declaration is only right because they arrive inside
    `observed_record.json`, a file input the engine already tracks. Stated nowhere, the omission is
    indistinguishable from a setting the row reads and nothing watches.
    Killed by: declaring a floor as a configuration read, digesting a floor under the row's own table, or the
    artifact's candidate group losing `floor` while the declaration still leaves it out — including a group
    that omits the field for a variable whose method applied no floor, which is stated as null instead.
    Second correct implementation: the floor carried in a field of its own outside the candidate group, provided
    the reader returns it per variable; the two assertions still hold.
    """
    row = rule_named(FIT_ROW)
    assert not any("floor" in read for read in row.configuration_reads)
    assert not any("floor" in name for table in _document(_configuration(tmp_path)).values() for name in table)

    candidates = assembled_candidates(RECORD_FIXTURE)
    assert set(candidates) == {"rain", "surge"}
    assert candidates["rain"].floor == pytest.approx(12.7)
    assert candidates["surge"].floor is None


def test_a_field_of_the_fits_own_table_rebuilds_the_row_where_the_table_is_absent_from_the_record(
    tmp_path: Path,
) -> None:
    """Property: the fit row digests its own table as an absent value in a run that states none, and as its fields when one is stated.

    Class: the run-start record's table document, with and without the row's own table.
    Why it is required: the assessment table is optional in the configuration form, so a run prepared without
    it must still build the row; digesting a missing value as `None` would make the row blind to the table
    being added later, which is exactly the setting change the trigger exists for.
    Killed by: skipping the table when it is absent, or digesting a table the row does not own.
    Second correct implementation: any payload that carries the presence flag and each field; the two digests
    still differ.
    """
    row = rule_named(FIT_ROW)
    configuration = _configuration(tmp_path)
    document = _document(configuration)
    assert DECLARED_TABLE not in document

    absent = _Record(seed=configuration.seed, compute_system_tables=_Tables(dict(document)))
    stated = _Record(
        seed=configuration.seed,
        compute_system_tables=_Tables({**document, DECLARED_TABLE: {"fit_metric": "glo"}}),
    )
    assert row_fingerprint(row, absent) != row_fingerprint(row, stated)


def test_each_declared_key_moves_the_fits_digest_and_an_undeclared_key_of_that_table_does_not(
    tmp_path: Path,
) -> None:
    """Property: either year key rebuilds the fit row, and another key of the same table leaves it alone.

    Class: one setting changed per case, once through the configuration writer and once through the record's
    document.
    Why it is required: the two keys are the whole of what the row reads of another system's table, so a
    payload that digested the table wholesale would rebuild the row for a setting it never reads, and one that
    digested the table's name alone would miss both.
    Killed by: digesting every field of a named table, or digesting the read's table name without its value.
    Second correct implementation: the reads resolved as a sorted list of name and value pairs.
    """
    row = rule_named(FIT_ROW)
    base = row_fingerprint(row, _configuration(tmp_path))
    assert base != row_fingerprint(row, _configuration(tmp_path, year_start="07-01"))
    assert base != row_fingerprint(row, _configuration(tmp_path, missing_day_limit=400))

    configuration = _configuration(tmp_path)
    document = _document(configuration)
    undeclared = {
        **document,
        "event_occurrence_modelling": {**document["event_occurrence_modelling"], "synthetic_years": 2000},
    }
    assert row_fingerprint(row, _Record(seed=configuration.seed, compute_system_tables=_Tables(dict(document)))) == (
        row_fingerprint(row, _Record(seed=configuration.seed, compute_system_tables=_Tables(undeclared)))
    )


def test_an_unchanged_configuration_schedules_no_rule(built_run: tuple[ToolkitCopy, _Estate, Path]) -> None:
    """Property: a dry run after a build whose configuration is unchanged plans nothing.

    Class: a built run, its record rewritten with the settings it was built under.
    Why it is required: the trigger is only a trigger if it is silent when nothing moved; a digest that varied
    with the record's bytes, the clock or the directory would rebuild the run on every invocation.
    Killed by: digesting anything but the settings — a timestamp, a path, a record id.
    Second correct implementation: any payload that is a function of the settings alone.
    """
    toolkit, estate, cache_root = built_run
    _stated(estate, seed=SEED, year_start=YEAR_START)
    _record(toolkit, estate)

    assert _engine_jobs(toolkit, estate, cache_root, dry_run=True) == {}


def test_changing_only_the_seed_runs_the_fit_row_again(built_run: tuple[ToolkitCopy, _Estate, Path]) -> None:
    """Property: with every input file untouched, a changed seed makes the engine run the fit row again.

    Class: a built run whose record carries one different seed, run for real at the fit row's output.
    Why it is required: the seed is a setting every row reads and no file carries, and the criterion is that a
    change to it schedules this row; a digest the engine never compares leaves the built output in place.
    Killed by: leaving the seed out of the payload, or binding the digest into a branch this row is not
    rendered by.
    Second correct implementation: any payload that includes the seed; the row still runs.
    """
    toolkit, estate, cache_root = built_run
    output = estate.run_output / TARGET
    built_at = output.stat().st_mtime_ns
    _stated(estate, seed=SEED + 1, year_start=YEAR_START)
    _record(toolkit, estate)

    assert FIT_ROW in _engine_jobs(toolkit, estate, cache_root)
    assert output.stat().st_mtime_ns > built_at


def test_changing_only_the_year_start_runs_the_fit_row_and_the_engine_names_its_params(
    built_run: tuple[ToolkitCopy, _Estate, Path],
) -> None:
    """Property: a changed year start runs the fit row and no other row, and the engine states its params as the reason.

    Class: a built run whose record carries one different year start — a setting only this row declares, so no
    producer of the row's input is stale.
    Why it is required: every input of the row is untouched here, so the engine naming the params as the reason
    is what shows the digest bound into `params` ACTING rather than merely stored; a binding the engine never
    reads would leave the row unscheduled and unnamed.
    Killed by: dropping the year reads from the declaration, binding the digest outside `params`, or reading
    the year settings into another row's payload, which shows up as a longer run.
    Second correct implementation: any binding the engine reads at render time as params.
    """
    toolkit, estate, cache_root = built_run
    _stated(estate, seed=SEED, year_start="07-01")
    _record(toolkit, estate)

    jobs = _engine_jobs(toolkit, estate, cache_root)
    assert set(jobs) == {FIT_ROW}
    assert "Params have changed since last execution" in jobs[FIT_ROW]


EVENT_DEFINITIONS = """
[combined_event_identification.rain]
separation = "12h"
inactive_level = 0.0
missing_step = "inactive"
long_event = { treatment = "none" }

[combined_event_identification.surge]
separation = "12h"
inactive_level = 0.0
missing_step = "inactive"
long_event = { treatment = "none" }

[combined_event_identification.combination]
rule = "time_step_overlap"

[combined_event_identification.commensurability]
interval = "exact"
confidence_level = 0.95
unmodelled_count = "re_resolve"
"""


def _rain_definition(estate: _Estate, base: str, key: str, line: str) -> None:
    """Rewrite the estate's configuration as `base` with the rain definition's `key` line replaced by `line`."""
    text, replaced = re.subn(
        rf"(\[combined_event_identification\.rain\]\n(?:(?!\[).*\n)*?){key} = .*\n", rf"\g<1>{line}", base
    )
    assert replaced == 1, key
    estate.configuration.write_text(text, encoding="utf-8")


@pytest.mark.parametrize(
    ("changed", "value"),
    [
        pytest.param("separation", '"6h"', id="separation"),
        pytest.param("inactive_level", "0.5", id="inactive-level"),
    ],
)
def test_changing_an_event_definition_the_fit_reads_runs_the_fit_row_and_an_unchanged_one_does_not(
    built_run: tuple[ToolkitCopy, _Estate, Path], changed: str, value: str
) -> None:
    """Property: the fit row reruns when the combined-event-identification table it reads moves, and not when it is restated unchanged.

    Class: a built run whose configuration restates the table unchanged and then changes one of its two settings the
    fit body reads, each run through the engine; and the row's digest of a record with and without the table, which
    no prepared run can lack.
    Why it is required: the body thins a sample at a variable's separation and censors it at its inactive level,
    neither of which is in any file the row declares, so without a declared read `exceedance_fits.json` would stay
    as built from the old definitions; and a digest that moved on a restatement would rebuild every run.
    Killed by: leaving the table out of the row's declaration, digesting it only when present, or digesting
    anything but its fields.
    Second correct implementation: one read per key of each variable's table; the same reruns.
    """
    toolkit, estate, cache_root = built_run
    base = estate.configuration.read_text(encoding="utf-8")
    row = rule_named(FIT_ROW)
    stated = _document(MainConfiguration.load(estate.configuration))
    unstated = {name: table for name, table in stated.items() if name != "combined_event_identification"}
    assert row_fingerprint(row, _Record(seed=SEED, compute_system_tables=_Tables(unstated))) != row_fingerprint(
        row, _Record(seed=SEED, compute_system_tables=_Tables(stated))
    )

    estate.configuration.write_text(base, encoding="utf-8")
    _record(toolkit, estate)
    assert _engine_jobs(toolkit, estate, cache_root, dry_run=True) == {}

    _rain_definition(estate, base, changed, f"{changed} = {value}\n")
    _record(toolkit, estate)
    # The rows above the fit read the definitions too, and the engine names a rebuilt input ahead of the fit row's own
    # params. So they are built first and the fit's output is stamped newer than its input, which leaves its params.
    assert FIT_ROW not in _engine_jobs(toolkit, estate, cache_root, target=RECORD_TARGET)
    os.utime(estate.run_output / TARGET)
    jobs = _engine_jobs(toolkit, estate, cache_root)
    assert set(jobs) == {FIT_ROW}
    assert "Params have changed since last execution" in jobs[FIT_ROW]


FIT_TABLE = """
[event_frequency_assessment]
members = { rain = true }
methods = { rain = { "24h" = ["annual_maxima"] } }
plotting_convention = [0.44, 0.44]
min_valid_replicate_share = 0.5
bootstrap_replicates = 2
"""


def test_the_fit_rows_body_writes_the_sample_measures_and_levels_under_the_identifier_its_settings_name(
    tmp_path: Path,
) -> None:
    """Property: the row's artifact states each fit's sample, measures and return levels, under an unchanged identifier.

    Class: the real body run over the fixture record with one annual-maxima member.
    Why it is required: the frequency view draws and compares from these members alone, and a selection names a fit
    by its identifier, which no setting changed by publishing them.
    Killed by: a writer that drops a member, or a member entering the identifier digest.
    """
    configuration = _configuration(tmp_path)
    path = tmp_path / "run.toml"
    path.write_text(path.read_text(encoding="utf-8") + EVENT_DEFINITIONS + FIT_TABLE, encoding="utf-8")
    configuration = MainConfiguration.load(path)
    run = SimpleNamespace(seed=configuration.seed, compute_system_tables=configuration.compute_system_tables())
    output = tmp_path / FIT_ROW / "exceedance_fits.json"
    output.parent.mkdir()
    context = RuleContext(
        rule_name=FIT_ROW,
        system="event-frequency-assessment",
        inputs=(RECORD_FIXTURE,),
        outputs=(output,),
        identity=None,
    )
    with patch.object(rule_bodies, "read_run_start", lambda _: run):
        event_frequency_fit_body(context)

    (entry,) = json.loads(output.read_text(encoding="utf-8"))["fits"]
    ((key, by_method),) = read_artifact(output).fits.items()
    stored = by_method["annual_maxima"]
    assert entry["fitted_sample"] and entry["measures"] and entry["return_levels"]
    assert stored.identifier == fit_identifier(
        record_id=record_id(RECORD_FIXTURE),
        key=key,
        method="annual_maxima",
        family="genextreme",
        year_rule=stored.year_rule,
        estimator="mle",
        interval_method="record_year_bootstrap",
    )


def test_a_malformed_event_definition_table_is_refused_when_the_run_is_prepared(
    built_run: tuple[ToolkitCopy, _Estate, Path],
) -> None:
    """Property: a [combined_event_identification] table the system's own reader refuses is refused by the pre-run step.

    Class: a table whose rain definition carries no separation, in a run that fits no member at all.
    Why it is required: the table is held as a plain mapping and only the fit body read it, so a run with no member
    never checked it and a malformed one reached a job; the refusal now comes before any rule runs.
    Killed by: reading the table only inside the fit body.
    Second correct implementation: the same read in the configuration's own loader; the refusal then names the file.
    """
    toolkit, estate, _ = built_run
    base = estate.configuration.read_text(encoding="utf-8")
    _rain_definition(estate, base, "separation", "")
    with (
        patch.object(pre_run, "running_package_directory", lambda: toolkit.package),
        pytest.raises(PreRunError, match="combined_event_identification"),
    ):
        prepare_run(MainConfiguration.load(estate.configuration), estate.configuration, stub_graph=True)
