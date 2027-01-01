"""The apply command over a temporary estate: what it checks, what it stages and what it writes.

Each test builds a run (a main configuration, a selection document, a run-start record and the evidence records a page
reads) and applies a fragment written in the form the page emits. A refusal is asserted on the exit band, the message and the
sha256 of every target, because a refusal that wrote half a change is the defect the staged commit exists to prevent.
"""

from __future__ import annotations

import dataclasses
import hashlib
import json
import tomllib
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path

import pytest

from multidriver_swg import dispatch
from multidriver_swg.combined_event_identification import rules
from multidriver_swg.event_frequency_assessment.checkpoint import read_event_definitions
from multidriver_swg.interactive_decision_support import apply as apply_module
from multidriver_swg.interactive_decision_support.apply import apply_fragment
from multidriver_swg.run_configuration import load_selection
from multidriver_swg.run_configuration.main_configuration import MainConfiguration
from multidriver_swg.run_configuration.selection_update import StagedWrite, canonical_choice
from multidriver_swg.workflow.cli import EXIT_COMPLETED, EXIT_REFUSED, EXIT_WRITE_FAILED
from multidriver_swg.workflow.run_start import RUN_START_FILE, RunStart
from tests.combined_event_identification import test_rules as rules_fixture
from tests.combined_event_identification.test_exclusion_scopes import _kept, _two_radars
from tests.interactive_decision_support.test_candidates import written_licence
from tests.workflow.conftest import BASELINE_TABLES, configuration_text

PROJECT = "smoke.run"
RAIN_1 = "rain:radar:2020-01-01T00:00:00"
RAIN_2 = "rain:radar:2020-01-02T00:00:00"
BAD_IDENTIFIER = "rain:radar:x:2020-01-01T00:00:00"

EVENT_DEFINITIONS = """\
# The run's event definitions. Operator notes live here.
[combined_event_identification.rain]
separation = "12h"
inactive_level = 0.0
missing_step = "inactive"
long_event = { treatment = "none" }
method = "single_duration"

[combined_event_identification.rain.methods.single_duration]
threshold_duration = "6h"
threshold = 25.0  # millimetres

[combined_event_identification.surge]
separation = "12h"
inactive_level = 0.0
missing_step = "inactive"
long_event = { treatment = "none" }
method = "peak_threshold"

[combined_event_identification.surge.methods.peak_threshold]
threshold = 3.5

[combined_event_identification.combination]
rule = "time_step_overlap"

[combined_event_identification.commensurability]
interval = "exact"
confidence_level = 0.95
unmodelled_count = "re_resolve"

[combined_event_identification.exclusions]
percent_missing = 10
"""

# The baseline event definitions a run can read end to end, with the exclusions table the exclusion row replaces.
EXCLUSION_DEFINITIONS = (
    BASELINE_TABLES["combined_event_identification"]
    + "\n[combined_event_identification.exclusions]\npercent_missing = 10\n"
)

SELECTION = """\
rule = "modelled-selection:4"
selection = ["combined.rainfall_depth.gamma.identity", "combined.surge_height.lognormal.identity"]

[statistics]
combined = ["rainfall_depth", "surge_height", "wind"]

[copula_input]
copula_input_values = "rank"

[[dependence]]
event_class = "combined"
marginals = ["combined.rainfall_depth.gamma.identity", "combined.surge_height.lognormal.identity"]

[dependence.fit_setting]
selection_criterion = "aic"
parametric_method = "mle"
tree_criterion = "tau"
select_trunc_lvl = true

[frequency.trailing_mean.24h]
family = "genextreme"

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
package_versions = { numpy = "2.4.6" }
"""

EVIDENCE_DIRECTORY = "evidence"


@dataclass(frozen=True)
class Run:
    """A temporary run: its directory, the two documents the apply command writes, and the evidence it reads."""

    directory: Path
    configuration: Path
    selection: Path

    def evidence(self, name: str, document: object) -> Path:
        """Write the evidence record `name` and return its path; the same name replaces the earlier record."""
        path = self.directory / EVIDENCE_DIRECTORY / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(document, indent=2) + "\n", encoding="utf-8")
        return path

    def fragment(
        self,
        judgement: str,
        records: Mapping[str, str],
        choice: Mapping[str, str],
        selected: list[str],
        justification: str | None = None,
    ) -> Path:
        """Write a fragment in the form the page emits, its header digesting each named record as it is now.

        `records` maps each record name to its run-relative path.
        """
        lines = ["[header]", f'judgement = "{judgement}"', 'writer = "interactive"', "evidence = ["]
        for relative in records.values():
            lines.append(f'  {{ path = "{relative}", sha256 = "{sha256(self.directory / relative)}" }},')
        lines += ["]", "", "[body]", 'entry_type = "test"']
        lines.append("selected = [" + ", ".join(json.dumps(item) for item in selected) + "]")
        if justification is not None:
            lines.append(f"justification = {json.dumps(justification)}")
        lines += ["", "[body.choice]"]
        lines += [f"{json.dumps(field)} = {json.dumps(value)}" for field, value in choice.items()]
        path = self.directory / f"{judgement}-fragment.toml"
        path.write_text("\n".join(lines) + "\n", encoding="utf-8")
        return path


def sha256(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def make_run(tmp_path: Path, *, selection: bool = True, event_definitions: str = EVENT_DEFINITIONS) -> Run:
    """Write an estate, a main configuration over `event_definitions`, a selection document and the run-start record."""
    root = tmp_path / "estate"
    project_directory = root / "projects" / "smoke"
    project_directory.mkdir(parents=True)
    (root / "config").mkdir()
    directory = tmp_path / "run"
    directory.mkdir()
    selection_path = project_directory / "selection.toml"
    (root / "config" / "paths_test.toml").write_text(
        "\n".join(
            [
                'rule = "path-bindings:1"',
                "",
                "[paths]",
                f'"{PROJECT}.project_directory" = "{project_directory}"',
                f'"{PROJECT}.run_output" = "{directory}"',
                f'"{PROJECT}.selection" = "{selection_path}"',
            ]
        )
        + "\n",
        encoding="utf-8",
    )
    configuration = root / "config" / "run.toml"
    configuration.write_text(
        configuration_text(
            estate_root=root,
            bindings="config/paths_test.toml",
            project=PROJECT,
            overlay={"combined_event_identification": event_definitions},
        ),
        encoding="utf-8",
    )
    if selection:
        selection_path.write_text(SELECTION, encoding="utf-8")
    RunStart(
        main_configuration=str(configuration),
        targets=("report.html",),
        selection=str(selection_path) if selection else None,
        judgement="present",
        compute_system_tables=MainConfiguration.load(configuration).compute_system_tables(),
    ).write(directory / RUN_START_FILE)
    return Run(directory=directory, configuration=configuration, selection=selection_path)


def event_set(*, rain: list[str] | None = None, marker: str = "a") -> dict[str, object]:
    """An event set whose `missing_data.selections` lists the rain events `rain`; `marker` makes two sets differ."""
    measure = {"missing_steps": 0, "span_steps": 24, "fraction": 0.0}
    return {
        "schema": 1,
        "events": [],
        "marker": marker,
        "missing_data": {"selections": {"rain": dict.fromkeys(rain or [RAIN_1, RAIN_2], measure)}},
    }


def digests(*paths: Path) -> list[str]:
    return [sha256(path) for path in paths]


def stray_partials(run: Run) -> list[Path]:
    return list(run.configuration.parent.glob("*.partial")) + list(run.selection.parent.glob("*.partial"))


EXCLUSION_RECORDS = {"event_set.json": f"{EVIDENCE_DIRECTORY}/event_set.json"}
SWEEP_RECORDS = {"threshold_sweep.json": f"{EVIDENCE_DIRECTORY}/threshold_sweep.json"}
EXCLUSION_CHOICE = {"run": "run"}


def sweep(run: Run, *thresholds: float) -> None:
    rows = [{"threshold": value, "events": 3, "events_per_year": 1.5} for value in thresholds]
    run.evidence("threshold_sweep.json", {"rain": {"radar": rows}})


def threshold(run: Run, value: str, note: str | None = None) -> int:
    fragment = run.fragment("thresholds", SWEEP_RECORDS, {"variable": "rain"}, [value], note)
    return apply_fragment(fragment, run.directory)


def exclusion(run: Run, *selected: str) -> int:
    return apply_fragment(run.fragment("exclusion", EXCLUSION_RECORDS, EXCLUSION_CHOICE, list(selected)), run.directory)


def configured_threshold(run: Run) -> float:
    held = tomllib.loads(run.configuration.read_text())["combined_event_identification"]
    return held["rain"]["methods"]["single_duration"]["threshold"]


@pytest.fixture
def event_definitions_read(monkeypatch: pytest.MonkeyPatch) -> list[float]:
    """Record the rain threshold each proposed file states, in place of the owner's event-definition reader.

    The staging-order test needs the validator's call of the reader seen with the proposed file, so it replaces the
    reader with a recorder. The other threshold tests and the exclusion tests run the real reader, which accepts a
    configuration whose rain method is `single_duration` and whose surge method is `peak_threshold`.
    """
    seen: list[float] = []

    def read(tables: object) -> None:
        seen.append(tables.combined_event_identification["rain"]["methods"]["single_duration"]["threshold"])  # type: ignore[attr-defined]

    monkeypatch.setattr(apply_module, "read_event_definitions", read)
    return seen


# --- the check phase -----------------------------------------------------------------------------------------------------


def test_a_fragment_made_on_another_runs_evidence_is_refused_naming_the_record_and_both_digests(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """Marginals evidence from run A, applied where only event_set.json differs, writes nothing."""
    run = make_run(tmp_path)
    marginals = run.evidence("candidate_marginals.json", {"classes": {}})
    other = run.evidence("event_set.json", event_set(marker="a"))
    records = {
        "candidate_marginals.json": f"{EVIDENCE_DIRECTORY}/candidate_marginals.json",
        "event_set.json": f"{EVIDENCE_DIRECTORY}/event_set.json",
    }
    fragment = run.fragment("marginals", records, {"event class": "combined", "statistic": "rainfall_depth"}, ["x"])
    made_on = sha256(other)
    run.evidence("event_set.json", event_set(marker="b"))
    before = digests(run.configuration, run.selection, marginals)

    assert apply_fragment(fragment, run.directory) == EXIT_REFUSED

    message = capsys.readouterr().err
    assert "event_set.json" in message
    assert made_on in message
    assert sha256(other) in message
    assert digests(run.configuration, run.selection, marginals) == before
    assert not stray_partials(run)


def test_a_fragment_whose_evidence_is_not_the_rows_records_is_refused(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    run = make_run(tmp_path)
    sweep(run, 10.0)
    fragment = run.fragment("pooling", SWEEP_RECORDS, {"statistic": "rainfall_depth"}, ["pool"])

    assert apply_fragment(fragment, run.directory) == EXIT_REFUSED
    assert "licence.json" in capsys.readouterr().err


def test_apply_with_no_run_start_record_is_refused_naming_its_path(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    run = make_run(tmp_path)
    sweep(run, 10.0)
    fragment = run.fragment("thresholds", SWEEP_RECORDS, {"variable": "rain"}, ["10"])
    (run.directory / RUN_START_FILE).unlink()

    assert apply_fragment(fragment, run.directory) == EXIT_REFUSED
    assert str(run.directory / RUN_START_FILE) in capsys.readouterr().err


@pytest.mark.parametrize("text", ["not toml [", '[header]\njudgement = "thresholds"\n', "[header]\n[body]\n"])
def test_a_fragment_that_is_no_fragment_is_refused(tmp_path: Path, text: str) -> None:
    run = make_run(tmp_path)
    path = run.directory / "bad.toml"
    path.write_text(text, encoding="utf-8")
    before = digests(run.configuration, run.selection)

    assert apply_fragment(path, run.directory) == EXIT_REFUSED
    assert digests(run.configuration, run.selection) == before


def test_an_identifier_that_is_a_candidate_under_another_key_is_refused_naming_that_key(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    run = make_run(tmp_path)
    document = {"classes": {"combined": {"statistics": ["x"]}, "rain": {"statistics": ["y"]}}}
    run.evidence("statistic_evidence.json", document)
    records = {"statistic_evidence.json": f"{EVIDENCE_DIRECTORY}/statistic_evidence.json"}
    fragment = run.fragment("statistics", records, {"event class": "rain"}, ["x"])

    assert apply_fragment(fragment, run.directory) == EXIT_REFUSED
    message = capsys.readouterr().err
    assert "'x'" in message
    assert "'combined'" in message


def test_a_non_composite_row_chooses_one_value(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    """A thresholds fragment names one rain threshold; two are refused and neither is written."""
    run = make_run(tmp_path)
    sweep(run, 10.0, 20.0)
    fragment = run.fragment("thresholds", SWEEP_RECORDS, {"variable": "rain"}, ["10", "20"])
    before = digests(run.configuration, run.selection)

    assert apply_fragment(fragment, run.directory) == EXIT_REFUSED
    assert "chooses one value" in capsys.readouterr().err
    assert digests(run.configuration, run.selection) == before


# --- exclusions ---


def test_an_exclusion_naming_a_published_event_is_written_and_replaces_the_whole_table(tmp_path: Path) -> None:
    run = make_run(tmp_path, event_definitions=EXCLUSION_DEFINITIONS)
    run.evidence("event_set.json", event_set())

    assert exclusion(run, RAIN_1) == EXIT_COMPLETED

    held = tomllib.loads(run.configuration.read_text())["combined_event_identification"]
    assert held["exclusions"] == {"events": [RAIN_1]}
    assert not stray_partials(run)


def test_an_unknown_event_is_refused_naming_it_and_writes_nothing(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    run = make_run(tmp_path, event_definitions=EXCLUSION_DEFINITIONS)
    run.evidence("event_set.json", event_set())
    before = digests(run.configuration, run.selection)

    assert exclusion(run, "unknown") == EXIT_REFUSED

    assert "unknown" in capsys.readouterr().err
    assert digests(run.configuration, run.selection) == before


def test_a_percent_is_written_and_a_percent_outside_the_range_is_refused_naming_it(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    run = make_run(tmp_path, event_definitions=EXCLUSION_DEFINITIONS)
    run.evidence("event_set.json", event_set())

    assert exclusion(run, "17.125") == EXIT_COMPLETED
    held = tomllib.loads(run.configuration.read_text())["combined_event_identification"]
    assert held["exclusions"] == {"percent_missing": 17.125}

    before = digests(run.configuration, run.selection)
    assert exclusion(run, "101") == EXIT_REFUSED
    assert "[0, 100]" in capsys.readouterr().err
    assert digests(run.configuration, run.selection) == before


def test_a_percent_mixed_with_events_is_refused(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    run = make_run(tmp_path, event_definitions=EXCLUSION_DEFINITIONS)
    run.evidence("event_set.json", event_set())
    before = digests(run.configuration, run.selection)

    assert exclusion(run, RAIN_1, "5") == EXIT_REFUSED

    assert "mixes a percent" in capsys.readouterr().err
    assert digests(run.configuration, run.selection) == before


def test_an_identifier_the_owners_grammar_refuses_is_published_but_no_candidate(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    run = make_run(tmp_path, event_definitions=EXCLUSION_DEFINITIONS)
    run.evidence("event_set.json", event_set(rain=[RAIN_1, BAD_IDENTIFIER]))

    assert exclusion(run, BAD_IDENTIFIER) == EXIT_REFUSED
    assert BAD_IDENTIFIER in capsys.readouterr().err
    assert exclusion(run, RAIN_1) == EXIT_COMPLETED


def test_an_exclusion_applied_to_a_two_product_run_excludes_only_that_products_event(tmp_path: Path) -> None:
    """The written exclusion, read back through the owner's loader, drops the radar event and leaves the gauge's."""
    run = make_run(tmp_path, event_definitions=EXCLUSION_DEFINITIONS)
    configuration = rules_fixture._configuration(rules_fixture.SINGLE, rules_fixture.PEAK_THRESHOLD)
    baseline = rules.compose_per_source_event_sets(_two_radars(), configuration, dispatch.SideSelection())
    radar_events, gauge_events = _kept(baseline.rain["radar"]), _kept(baseline.rain["gauge"])
    run.evidence("event_set.json", event_set(rain=radar_events))

    assert exclusion(run, radar_events[0]) == EXIT_COMPLETED

    written = read_event_definitions(MainConfiguration.load(run.configuration).compute_system_tables())
    assert written is not None
    assert written.exclusion_identifiers == (radar_events[0],)
    document = rules.compose_per_source_event_sets(
        _two_radars(),
        dataclasses.replace(configuration, exclusion_identifiers=written.exclusion_identifiers),
        dispatch.SideSelection(),
    )
    assert _kept(document.rain["radar"]) == radar_events[1:]
    assert _kept(document.rain["gauge"]) == gauge_events


# --- thresholds and their notes ---


def test_a_threshold_with_a_note_and_then_another_without_leaves_the_new_value_and_no_note(
    tmp_path: Path, event_definitions_read: list[float]
) -> None:
    run = make_run(tmp_path)
    sweep(run, 10.0, 20.0)

    assert threshold(run, "10", "note A") == EXIT_COMPLETED
    assert configured_threshold(run) == 10.0
    document = tomllib.loads(run.selection.read_text())
    assert document["justifications"]["thresholds.rain"]["text"] == "note A"

    assert threshold(run, "20") == EXIT_COMPLETED
    assert configured_threshold(run) == 20.0
    document = tomllib.loads(run.selection.read_text())
    assert "thresholds.rain" not in document.get("justifications", {})
    relative = f"{EVIDENCE_DIRECTORY}/threshold_sweep.json"
    assert document["stamp"]["inputs"]["thresholds.rain"] == [
        {"path": relative, "sha256": sha256(run.directory / relative)}
    ]
    assert event_definitions_read == [10.0, 20.0]
    assert not stray_partials(run)


def test_the_note_records_the_choice_in_force_so_a_reader_can_tell_a_stale_one(tmp_path: Path) -> None:
    run = make_run(tmp_path)
    sweep(run, 10.0)

    assert threshold(run, "10", "note A") == EXIT_COMPLETED

    held = tomllib.loads(run.selection.read_text())["justifications"]["thresholds.rain"]
    assert held["choice"] == canonical_choice(configured_threshold(run))
    assert held["writer"] == "interactive"
    assert load_selection(run.selection).justification("thresholds.rain") == held


def test_the_value_already_in_force_with_a_new_note_stages_no_table_edit_and_replaces_only_the_note(
    tmp_path: Path,
) -> None:
    run = make_run(tmp_path)
    sweep(run, 10.0)
    assert threshold(run, "10", "note A") == EXIT_COMPLETED
    configuration_before = run.configuration.read_bytes()
    stamp = tomllib.loads(run.selection.read_text())["stamp"]["inputs"]["thresholds.rain"]

    assert threshold(run, "10", "note B") == EXIT_COMPLETED

    assert run.configuration.read_bytes() == configuration_before
    held = tomllib.loads(run.selection.read_text())
    assert held["justifications"]["thresholds.rain"]["text"] == "note B"
    assert held["justifications"]["thresholds.rain"]["choice"] == canonical_choice(configured_threshold(run))
    assert held["stamp"]["inputs"]["thresholds.rain"] == stamp


def test_applying_the_unchanged_threshold_without_a_note_records_the_evidence_and_changes_no_setting(
    tmp_path: Path,
) -> None:
    run = make_run(tmp_path)
    sweep(run, 25.0, 10.0)
    configuration_before = run.configuration.read_bytes()

    assert threshold(run, "25") == EXIT_COMPLETED

    assert run.configuration.read_bytes() == configuration_before
    document = tomllib.loads(run.selection.read_text())
    relative = f"{EVIDENCE_DIRECTORY}/threshold_sweep.json"
    assert document["stamp"]["inputs"]["thresholds.rain"] == [
        {"path": relative, "sha256": sha256(run.directory / relative)}
    ]
    assert "thresholds.rain" not in document.get("justifications", {})
    assert not stray_partials(run)


def test_applying_the_unchanged_exclusions_without_a_note_records_the_evidence_and_changes_no_setting(
    tmp_path: Path,
) -> None:
    run = make_run(tmp_path, event_definitions=EXCLUSION_DEFINITIONS)
    run.evidence("event_set.json", event_set())
    configuration_before = run.configuration.read_bytes()

    assert exclusion(run, "10") == EXIT_COMPLETED

    assert run.configuration.read_bytes() == configuration_before
    document = tomllib.loads(run.selection.read_text())
    relative = f"{EVIDENCE_DIRECTORY}/event_set.json"
    assert document["stamp"]["inputs"]["exclusion.run"] == [
        {"path": relative, "sha256": sha256(run.directory / relative)}
    ]
    assert "exclusion.run" not in document.get("justifications", {})
    assert not stray_partials(run)


def test_a_threshold_edit_keeps_every_other_byte_of_the_commented_configuration(tmp_path: Path) -> None:
    run = make_run(tmp_path)
    sweep(run, 10.5)
    before = run.configuration.read_text()

    assert threshold(run, "10.5") == EXIT_COMPLETED

    expected = before.replace("threshold = 25.0  # millimetres", "threshold = 10.5  # millimetres")
    assert run.configuration.read_text() == expected


def test_a_configuration_edit_whose_validator_fails_returns_refused_and_leaves_both_files(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    run = make_run(tmp_path)
    sweep(run, 10.0)
    before = digests(run.configuration, run.selection)

    def refuse(_: Path) -> None:
        raise ValueError("the proposed configuration is refused")

    monkeypatch.setattr(apply_module, "_validate_configuration", refuse)

    assert threshold(run, "10", "note A") == EXIT_REFUSED

    assert "the proposed configuration is refused" in capsys.readouterr().err
    assert digests(run.configuration, run.selection) == before
    assert not stray_partials(run)


def test_a_configuration_commit_that_fails_after_the_selection_commit_returns_write_failed_naming_the_target(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """The one state left is a note whose choice (20) differs from the value in force (10), which a report shows as no note."""
    run = make_run(tmp_path)
    sweep(run, 10.0, 20.0)
    assert threshold(run, "10", "note A") == EXIT_COMPLETED
    commit = StagedWrite.commit

    def failing_commit(self: StagedWrite) -> None:
        if self.target == run.configuration:
            raise OSError("the disk refuses the rename")
        commit(self)

    monkeypatch.setattr(StagedWrite, "commit", failing_commit)

    assert threshold(run, "20", "note C") == EXIT_WRITE_FAILED

    assert str(run.configuration) in capsys.readouterr().err
    assert configured_threshold(run) == 10.0
    held = tomllib.loads(run.selection.read_text())["justifications"]["thresholds.rain"]
    assert held["choice"] == canonical_choice(20.0)
    assert held["choice"] != canonical_choice(configured_threshold(run))
    assert not stray_partials(run)


def test_a_note_for_a_run_with_no_selection_document_is_refused_and_a_bare_choice_is_written(tmp_path: Path) -> None:
    run = make_run(tmp_path, selection=False)
    sweep(run, 10.0)

    assert threshold(run, "10", "note A") == EXIT_REFUSED
    assert configured_threshold(run) == 25.0

    assert threshold(run, "10") == EXIT_COMPLETED
    assert configured_threshold(run) == 10.0
    assert not run.selection.exists()


# --- the selection-document rows -----------------------------------------------------------------------------------------


def test_a_statistics_choice_replaces_the_class_set_and_records_its_evidence(tmp_path: Path) -> None:
    run = make_run(tmp_path)
    run.evidence(
        "statistic_evidence.json", {"classes": {"combined": {"statistics": ["rainfall_depth", "surge_height", "wind"]}}}
    )
    relative = f"{EVIDENCE_DIRECTORY}/statistic_evidence.json"
    fragment = run.fragment(
        "statistics",
        {"statistic_evidence.json": relative},
        {"event class": "combined"},
        ["rainfall_depth", "surge_height"],
        "no wind",
    )

    assert apply_fragment(fragment, run.directory) == EXIT_COMPLETED

    artifact = load_selection(run.selection)
    assert artifact.statistics("combined") == ("rainfall_depth", "surge_height")
    assert artifact.justification("statistics.combined")["text"] == "no wind"
    inputs = tomllib.loads(run.selection.read_text())["stamp"]["inputs"]["statistics.combined"]
    assert inputs == [{"path": relative, "sha256": sha256(run.directory / relative)}]


def test_a_statistic_no_evidence_offers_is_refused(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    run = make_run(tmp_path)
    run.evidence("statistic_evidence.json", {"classes": {"combined": {"statistics": ["x"]}}})
    records = {"statistic_evidence.json": f"{EVIDENCE_DIRECTORY}/statistic_evidence.json"}
    before = digests(run.configuration, run.selection)

    fragment = run.fragment("statistics", records, {"event class": "combined"}, ["x", "ghost"])
    assert apply_fragment(fragment, run.directory) == EXIT_REFUSED

    assert "ghost" in capsys.readouterr().err
    assert digests(run.configuration, run.selection) == before


def test_a_pooling_decision_is_written_as_a_ruling_with_its_writer_and_note(tmp_path: Path) -> None:
    run = make_run(tmp_path)
    run.evidence("licence.json", written_licence(("rain", "trailing_mean@24h")))
    run.evidence("licence_pairs.json", {})
    records = {
        "licence.json": f"{EVIDENCE_DIRECTORY}/licence.json",
        "licence_pairs.json": f"{EVIDENCE_DIRECTORY}/licence_pairs.json",
    }
    fragment = run.fragment(
        "pooling", records, {"statistic": "rain_trailing_mean_24h"}, ["do-not-pool"], "the products disagree"
    )

    assert apply_fragment(fragment, run.directory) == EXIT_COMPLETED

    ruling = load_selection(run.selection).pooling_ruling("rain_trailing_mean_24h")
    assert ruling is not None
    assert (ruling.decision, ruling.writer, ruling.justification) == (
        "do-not-pool",
        "interactive",
        "the products disagree",
    )


def test_a_frequency_family_is_written_at_its_statistic_and_duration(tmp_path: Path) -> None:
    run = make_run(tmp_path)
    fit = {"statistic": "trailing_mean@24h", "method": "annual-maxima", "family": "gumbel_r"}
    run.evidence("exceedance_fits.json", {"fits": [fit]})
    records = {"exceedance_fits.json": f"{EVIDENCE_DIRECTORY}/exceedance_fits.json"}
    fragment = run.fragment("frequency", records, {"statistic": "trailing_mean", "duration": "24h"}, ["gumbel_r"])

    assert apply_fragment(fragment, run.directory) == EXIT_COMPLETED

    assert tomllib.loads(run.selection.read_text())["frequency"]["trailing_mean"]["24h"] == {"family": "gumbel_r"}


def test_a_marginal_that_leaves_a_dependence_entry_dangling_is_refused_and_writes_nothing(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    run = make_run(tmp_path)
    fit = "combined.rainfall_depth.weibull_min.identity"
    candidates = {"rainfall_depth": {"candidates": [{"fit_identifier": fit}]}}
    run.evidence("candidate_marginals.json", {"classes": {"combined": {"statistics": candidates}}})
    run.evidence("event_set.json", event_set())
    records = {
        "candidate_marginals.json": f"{EVIDENCE_DIRECTORY}/candidate_marginals.json",
        "event_set.json": f"{EVIDENCE_DIRECTORY}/event_set.json",
    }
    before = digests(run.configuration, run.selection)

    fragment = run.fragment("marginals", records, {"event class": "combined", "statistic": "rainfall_depth"}, [fit])
    assert apply_fragment(fragment, run.directory) == EXIT_REFUSED

    assert "nothing was written" in capsys.readouterr().err
    assert digests(run.configuration, run.selection) == before
    assert not stray_partials(run)


def as_run_entry(run: Run, tmp_path: Path) -> tuple[Run, dict[Path, str]]:
    """Restate `run`'s configuration as a run entry, a machine file and a run definition, and point the run at the entry.

    The returned run's `configuration` is the run definition, which holds the event definitions; the mapping is the text
    of the entry and of the machine file.
    """
    root = tmp_path / "estate"
    domain, name = PROJECT.split(".")
    project_directory = root / domain / name
    (project_directory / "machines").mkdir(parents=True)
    entry = project_directory / "machines" / "desk.toml"
    entry.write_text(
        'rule = "run-entry:1"\nestate = "../../.."\nmachine = "config/desk.toml"\nrun = "../run.toml"\n',
        encoding="utf-8",
    )
    machine = root / "config" / "desk.toml"
    machine.write_text(
        'rule = "machine:1"\nmode = "local"\n\n[local]\ncores = 1\n\n'
        '[bindings]\nrule = "path-bindings:1"\n\n[bindings.paths]\n'
        f'"{PROJECT}.project_directory" = "{project_directory}"\n'
        f'"{PROJECT}.run_output" = "{run.directory}"\n'
        f'"{PROJECT}.selection" = "{run.selection}"\n',
        encoding="utf-8",
    )
    flat = configuration_text(
        estate_root=root,
        project=PROJECT,
        overlay={"local": None, "combined_event_identification": EVENT_DEFINITIONS},
    )
    definition = project_directory / "run.toml"
    definition.write_text(
        f'rule = "run-definition:1"\nproject = "{PROJECT}"\nseed = 12345\n\n{flat.split(chr(10) * 2, 1)[1]}',
        encoding="utf-8",
    )
    RunStart(
        main_configuration=str(entry),
        targets=("report.html",),
        selection=str(run.selection),
        judgement="present",
        compute_system_tables=MainConfiguration.load(entry).compute_system_tables(),
    ).write(run.directory / RUN_START_FILE)
    pointers = {path: path.read_text(encoding="utf-8") for path in (entry, machine)}
    return Run(directory=run.directory, configuration=definition, selection=run.selection), pointers


def test_a_run_entry_configuration_has_its_threshold_and_exclusions_applied_to_the_run_definition(
    tmp_path: Path,
) -> None:
    run, pointers = as_run_entry(make_run(tmp_path), tmp_path)
    before = run.configuration.read_text(encoding="utf-8")
    sweep(run, 10.0, 20.0)
    run.evidence("event_set.json", event_set())

    assert threshold(run, "10") == EXIT_COMPLETED
    assert run.configuration.read_text(encoding="utf-8") == before.replace("threshold = 25.0", "threshold = 10.0")

    assert exclusion(run, RAIN_1) == EXIT_COMPLETED
    held = tomllib.loads(run.configuration.read_text(encoding="utf-8"))["combined_event_identification"]
    assert held["exclusions"] == {"events": [RAIN_1]}
    assert {path: path.read_text(encoding="utf-8") for path in pointers} == pointers
    assert not list((tmp_path / "estate").rglob("*.partial"))
