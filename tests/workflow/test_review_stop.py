"""Engine checks of the review stop: each unconfirmed judgement, its cut and its confirmation in one start."""

from __future__ import annotations

import hashlib
import json
from dataclasses import replace
from pathlib import Path
from zipfile import ZipFile

import pytest
import tomlkit

import multidriver_swg.workflow.pre_run as pre_run
from multidriver_swg.interactive_decision_support.judgements import JUDGEMENTS
from multidriver_swg.run_configuration.main_configuration import MainConfiguration
from multidriver_swg.run_configuration.selection_update import update_selection
from multidriver_swg.workflow.end_of_run import END_OF_RUN_RECORD
from multidriver_swg.workflow.graph import GRAPH, IDENTITY_FILE, downstream_of
from multidriver_swg.workflow.pre_run import PreRunError, prepare_run
from multidriver_swg.workflow.ruling_stop import evidence_rows
from tests.workflow.conftest import (
    Estate,
    ToolkitCopy,
    bind_three_keys,
    commit_all,
    configuration_text,
    write_record,
)

EVENT_DEFINITIONS = {
    "rain": {"method": "single_duration", "methods": {"single_duration": {"threshold": 40.0}}},
    "surge": {"method": "peak_threshold", "methods": {"peak_threshold": {"threshold": 2.0}}},
    "exclusions": {"percent_missing": 10},
}

SELECTION_TEXT = """rule = "modelled-selection:4"
selection = [
  "rain.window_depth_24h.genpareto_fixed_loc.identity",
  "rain.surge_peak.norm.identity",
  "surge.peak.genpareto_fixed_loc.identity",
  "combined.rain_window_depth_24h.genpareto_fixed_loc.identity",
]

[statistics]
rain = ["window_depth_24h", "surge_peak"]
surge = ["peak"]
combined = ["rain_window_depth_24h"]

[copula_input]
copula_input_values = "rank"

[[dependence]]
event_class = "rain"
marginals = ["rain.window_depth_24h.genpareto_fixed_loc.identity", "rain.surge_peak.norm.identity"]

[dependence.fit_setting]
selection_criterion = "aic"
parametric_method = "mle"
tree_criterion = "tau"
select_trunc_lvl = true

[[lag_supports]]
key = "peak_lag"
class = "rain"
statistic = "window_depth_24h"

[frequency.trailing_mean.24h]
family = "genextreme"

[pooling.rain_window_depth_24h]
decision = "pool"
writer = "tester"

[stamp.inputs]
source = "test"

[stamp.seeds]

[stamp.identities.swg]
system = "swg"
implementation = "vine"
code_version = "0"
package_versions = { numpy = "2.4.6" }
"""

ADDRESSES = {
    "thresholds": ("thresholds.rain", "thresholds.surge"),
    "pooling": ("pooling.rain_window_depth_24h",),
    "exclusion": ("exclusion.run",),
    "statistics": ("statistics.rain", "statistics.surge", "statistics.combined"),
    "marginals": (
        "selection.rain.window_depth_24h",
        "selection.rain.surge_peak",
        "selection.surge.peak",
        "selection.combined.rain_window_depth_24h",
    ),
    "lag-supports": ("lag_supports.rain.window_depth_24h",),
    "dependence": ("dependence.rain",),
    "frequency": ("frequency.trailing_mean.24h",),
}

ORDER = (
    "thresholds",
    "pooling",
    "frequency",
    "exclusion",
    "statistics",
    "marginals",
    "lag-supports",
    "dependence",
)

TARGETS = tuple(f"{rule.name}/{output}" for rule in GRAPH for output in rule.outputs) + (END_OF_RUN_RECORD,)

_BODY_APPENDIX = """

RULE_BODIES.clear()


def _review_combined_evidence(context):
    import json
    from pathlib import Path

    root = Path(context.outputs[0]).parent.parent
    run = json.loads((root / "run_start.json").read_text(encoding="utf-8"))
    first = Path(context.outputs[0])
    first.parent.mkdir(parents=True, exist_ok=True)
    first.write_text(
        json.dumps(run["compute_system_tables"]["combined_event_identification"], sort_keys=True),
        encoding="utf-8",
    )
    for extra in context.outputs[1:]:
        target = Path(extra)
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(b"")


RULE_BODIES["combined_event_identification"] = RuleBody("event-rules", _review_combined_evidence)
"""


@pytest.fixture
def toolkit_copy(toolkit_copy: ToolkitCopy) -> ToolkitCopy:
    workflow = toolkit_copy.package / "workflow"
    bodies = workflow / "rule_bodies.py"
    bodies.write_text(bodies.read_text(encoding="utf-8") + _BODY_APPENDIX, encoding="utf-8")
    graph = workflow / "graph.py"
    text = graph.read_text(encoding="utf-8")
    replacements = {
        '_LICENCE_CHECKPOINT_READER = "multidriver_swg.observed_record_assembly.pooling_licence:licence_checkpoint_reader"': '_LICENCE_CHECKPOINT_READER = "multidriver_swg.workflow.ruling_stop:stub_checkpoint_reader"',
        '_FIT_CHECKPOINT_READER = "multidriver_swg.event_frequency_assessment.checkpoint:fit_checkpoint_reader"': '_FIT_CHECKPOINT_READER = "multidriver_swg.workflow.ruling_stop:stub_checkpoint_reader"',
    }
    for old, new in replacements.items():
        assert old in text
        text = text.replace(old, new)
    graph.write_text(text, encoding="utf-8")
    stubs = workflow / "stubs.py"
    stubs_text = stubs.read_text(encoding="utf-8")
    old_entries = "STUB_REQUIRED_ENTRIES: dict[str, tuple[str, ...]] = {}"
    assert old_entries in stubs_text
    stubs_text = stubs_text.replace(
        old_entries,
        'STUB_REQUIRED_ENTRIES: dict[str, tuple[str, ...]] = {"observed_record_licence": ("rain.rain_window_depth_24h",)}',
    )
    stubs.write_text(stubs_text, encoding="utf-8")
    return replace(toolkit_copy, commit=commit_all(toolkit_copy.root, "stub every review row"))


def _make_record(
    estate: Estate,
    *,
    review: bool = True,
    procedure: dict[str, str] | None = None,
) -> Path:
    path = write_record(estate, TARGETS, judgement="present", selection=SELECTION_TEXT, stub_graph=True)
    document = json.loads(path.read_text(encoding="utf-8"))
    document["review"] = review
    document["compute_system_tables"]["combined_event_identification"] = json.loads(json.dumps(EVENT_DEFINITIONS))
    if procedure is not None:
        document["procedure_outcome"] = procedure
    path.write_text(json.dumps(document, indent=2) + "\n", encoding="utf-8")
    return path


def _built(estate: Estate) -> set[str]:
    return {
        path.name
        for path in estate.run_output.iterdir()
        if path.is_dir() and not path.name.startswith(".") and (path / IDENTITY_FILE).is_file()
    }


def _producers() -> dict[str, str]:
    return {output: rule.name for rule in GRAPH for output in rule.outputs}


def _confirm(estate: Estate, keys: tuple[str, ...] | list[str]) -> None:
    selection_path = estate.project_directory / "selection.toml"
    replacements: dict[tuple[str, ...], object] = {}
    producers = _producers()
    for key in keys:
        judgement = next(row for row in JUDGEMENTS if row.key == key)
        records = []
        for record in judgement.evidence_records:
            relative = f"{producers[record]}/{record}"
            raw = (estate.run_output / relative).read_bytes()
            records.append({"path": relative, "sha256": hashlib.sha256(raw).hexdigest()})
        for address in ADDRESSES[key]:
            replacements[("stamp", "inputs", address)] = [dict(item) for item in records]
    update_selection(selection_path, replacements)


def _mtimes(estate: Estate) -> dict[str, int]:
    return {rule.name: (estate.run_output / rule.name / IDENTITY_FILE).stat().st_mtime_ns for rule in GRAPH}


def _report_text(path: Path) -> str:
    with ZipFile(path) as archive:
        return archive.read(f"{path.stem}/report.html").decode("utf-8")


def test_each_start_stops_at_the_next_unconfirmed_judgement_and_confirming_all_completes_the_run(
    tmp_path: Path, toolkit_copy: ToolkitCopy, estate: Estate, engine
) -> None:
    _make_record(estate)
    confirmed: set[str] = set()
    report = tmp_path / "report.zip"
    for _ in range(12):
        completed = engine(toolkit_copy, estate, extra_arguments=("--report", str(report), "--report-after-run"))
        assert completed.returncode == 0, completed.stdout + completed.stderr
        built = _built(estate)
        if {rule.name for rule in GRAPH} <= built:
            break
        active = [key for key in ORDER if key not in confirmed and evidence_rows()[key] in built]
        assert active, f"the run ended with no unconfirmed judgement to confirm; built={sorted(built)}"
        for key in active:
            judgement = next(row for row in JUDGEMENTS if row.key == key)
            assert judgement.rule in built
            page = estate.run_output / judgement.rule / f"{judgement.rule}_view" / "index.html"
            assert page.is_file()
        text = _report_text(report)
        assert any(next(row for row in JUDGEMENTS if row.key == key).rule + "_view" in text for key in active)
        _confirm(estate, active)
        confirmed.update(active)
    assert confirmed == set(ADDRESSES)
    assert {rule.name for rule in GRAPH} <= _built(estate)


def test_another_choice_rebuilds_only_the_rows_made_from_it(
    tmp_path: Path, toolkit_copy: ToolkitCopy, estate: Estate, engine
) -> None:
    record = _make_record(estate, review=False)
    completed = engine(toolkit_copy, estate)
    assert completed.returncode == 0, completed.stdout + completed.stderr
    assert {rule.name for rule in GRAPH} <= _built(estate)
    _confirm(estate, list(ADDRESSES))
    document = json.loads(record.read_text(encoding="utf-8"))
    document["review"] = True
    record.write_text(json.dumps(document, indent=2) + "\n", encoding="utf-8")
    settled = engine(toolkit_copy, estate)
    assert settled.returncode == 0, settled.stdout + settled.stderr
    before = _mtimes(estate)

    selection_path = estate.project_directory / "selection.toml"
    document = tomlkit.parse(selection_path.read_text(encoding="utf-8"))
    document["dependence"][0]["fit_setting"]["tree_criterion"] = "hoeffd"
    selection_path.write_text(tomlkit.dumps(document), encoding="utf-8")

    completed = engine(toolkit_copy, estate)
    assert completed.returncode == 0, completed.stdout + completed.stderr
    changed = {name for name, mtime in _mtimes(estate).items() if before.get(name) != mtime}
    made = {rule.name for rule in GRAPH if "dependence" in rule.selection_parts for _ in (0,)}
    for name in list(made):
        made |= {rule.name for rule in downstream_of(name)}
    made.update({"selection_summary", "method_attribution"})
    assert changed == made


def test_evidence_rebuilt_during_a_start_makes_its_confirmation_invalid_in_that_same_start(
    tmp_path: Path, toolkit_copy: ToolkitCopy, estate: Estate, engine
) -> None:
    record = _make_record(estate, review=False)
    completed = engine(toolkit_copy, estate)
    assert completed.returncode == 0, completed.stdout + completed.stderr
    _confirm(estate, list(ADDRESSES))
    document = json.loads(record.read_text(encoding="utf-8"))
    document["review"] = True
    record.write_text(json.dumps(document, indent=2) + "\n", encoding="utf-8")
    before_identity = _mtimes(estate)
    before_evidence = (estate.run_output / "combined_event_identification" / "event_set.json").read_bytes()

    document = json.loads(record.read_text(encoding="utf-8"))
    document["compute_system_tables"]["combined_event_identification"]["exclusions"]["percent_missing"] = 20
    record.write_text(json.dumps(document, indent=2) + "\n", encoding="utf-8")
    completed = engine(toolkit_copy, estate)
    assert completed.returncode == 0, completed.stdout + completed.stderr

    after_evidence = (estate.run_output / "combined_event_identification" / "event_set.json").read_bytes()
    assert after_evidence != before_evidence
    after_identity = _mtimes(estate)
    assert after_identity["combined_event_identification"] != before_identity["combined_event_identification"]
    # The event set's readers are cut by the invalidated exclusion confirmation, though their input changed.
    assert after_identity["marginal_distribution_fitting"] == before_identity["marginal_distribution_fitting"]
    assert after_identity["event_occurrence_counts"] == before_identity["event_occurrence_counts"]
    assert (estate.run_output / "ids_exclusion" / "ids_exclusion_view" / "index.html").is_file()


def test_turning_the_review_setting_on_or_off_rebuilds_nothing(
    tmp_path: Path, toolkit_copy: ToolkitCopy, estate: Estate, engine
) -> None:
    record = _make_record(estate, review=False)
    completed = engine(toolkit_copy, estate)
    assert completed.returncode == 0, completed.stdout + completed.stderr
    assert {rule.name for rule in GRAPH} <= _built(estate)
    _confirm(estate, list(ADDRESSES))
    settled = engine(toolkit_copy, estate)
    assert settled.returncode == 0, settled.stdout + settled.stderr
    before = _mtimes(estate)

    document = json.loads(record.read_text(encoding="utf-8"))
    document["review"] = True
    record.write_text(json.dumps(document, indent=2) + "\n", encoding="utf-8")
    completed = engine(toolkit_copy, estate)
    assert completed.returncode == 0, completed.stdout + completed.stderr
    assert _mtimes(estate) == before

    document["review"] = False
    record.write_text(json.dumps(document, indent=2) + "\n", encoding="utf-8")
    completed = engine(toolkit_copy, estate)
    assert completed.returncode == 0, completed.stdout + completed.stderr
    assert _mtimes(estate) == before


def test_a_judgement_left_to_a_procedure_does_not_stop(
    tmp_path: Path, toolkit_copy: ToolkitCopy, estate: Estate, engine
) -> None:
    _make_record(estate, procedure={"dependence": "called"})
    confirmed: set[str] = set()
    for _ in range(12):
        completed = engine(toolkit_copy, estate)
        assert completed.returncode == 0, completed.stdout + completed.stderr
        built = _built(estate)
        if {rule.name for rule in GRAPH} <= built:
            break
        active = [key for key in ORDER if key not in confirmed and evidence_rows()[key] in built]
        confirmable = [key for key in active if key != "dependence"]
        assert confirmable, f"struck at an automatic procedure: {active}"
        _confirm(estate, confirmable)
        confirmed.update(confirmable)
    assert "dependence" not in confirmed
    assert {rule.name for rule in GRAPH} <= _built(estate)
    selection = tomlkit.parse((estate.project_directory / "selection.toml").read_text(encoding="utf-8"))
    assert "dependence.rain" not in selection["stamp"]["inputs"]


def test_a_review_with_no_selection_document_is_refused_before_the_start(
    toolkit_copy: ToolkitCopy, estate: Estate, monkeypatch: pytest.MonkeyPatch
) -> None:
    estate.configuration.write_text(
        configuration_text(
            estate_root=estate.root,
            overlay={"judgement": "[judgement]\nreview = true\n"},
        ),
        encoding="utf-8",
    )
    selection = estate.project_directory / "selection.toml"
    bind_three_keys(estate, selection)
    assert not selection.exists()
    monkeypatch.setattr(pre_run, "running_package_directory", lambda: toolkit_copy.package)
    with pytest.raises(PreRunError) as refused:
        prepare_run(MainConfiguration.load(estate.configuration), estate.configuration, stub_graph=True)
    assert "judgement.review" in str(refused.value)
    assert str(selection) in str(refused.value)
