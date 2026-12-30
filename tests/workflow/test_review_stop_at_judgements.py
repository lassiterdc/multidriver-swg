"""Check the review stop at each judgement: every evidence row, address, cut, and skip is decided on the table."""

from __future__ import annotations

import hashlib
import json
from pathlib import Path

import pytest

from multidriver_swg.interactive_decision_support.judgements import JUDGEMENTS
from multidriver_swg.run_configuration.main_configuration import ComputeSystemTables
from multidriver_swg.workflow.graph import GRAPH, downstream_of
from multidriver_swg.workflow.ruling_stop import (
    evidence_rows,
    judgement_evidence_row,
    review_cut,
    review_evidence_rows,
    stop_targets,
)
from multidriver_swg.workflow.run_start import RunStart
from tests.workflow.conftest import baseline_compute_system_tables

EVENT_DEFINITIONS = {
    "rain": {"method": "single_duration", "methods": {"single_duration": {"threshold": 40.0}}},
    "surge": {"method": "peak_threshold", "methods": {"peak_threshold": {"threshold": 2.0}}},
    "exclusions": {"percent_missing": 10},
}

SELECTION: dict[str, object] = {
    "pooling": {"rain_window_depth_24h": {"decision": "pool", "writer": "tester"}},
    "statistics": {"rain": ["window_depth_24h"]},
    "selection": ["rain.window_depth_24h.genpareto_fixed_loc.identity"],
    "lag_supports": [{"key": "peak_lag", "class": "rain", "statistic": "window_depth_24h"}],
    "dependence": [
        {
            "event_class": "rain",
            "marginals": ["rain.window_depth_24h.genpareto_fixed_loc.identity"],
            "fit_setting": {
                "selection_criterion": "aic",
                "parametric_method": "mle",
                "tree_criterion": "tau",
                "select_trunc_lvl": True,
            },
        }
    ],
    "frequency": {"trailing_mean": {"24h": {"family": "genextreme"}}},
    "stamp": {"inputs": {}},
}

ADDRESSES = {
    "thresholds": ("thresholds.rain", "thresholds.surge"),
    "pooling": ("pooling.rain_window_depth_24h",),
    "exclusion": ("exclusion.run",),
    "statistics": ("statistics.rain",),
    "marginals": ("selection.rain.window_depth_24h",),
    "lag-supports": ("lag_supports.rain.window_depth_24h",),
    "dependence": ("dependence.rain",),
    "frequency": ("frequency.trailing_mean.24h",),
}

EXPECTED_EVIDENCE_ROWS = {
    "thresholds": "threshold_sweep",
    "pooling": "observed_record_licence",
    "exclusion": "combined_event_identification",
    "statistics": "ids_statistic_evidence",
    "marginals": "marginal_distribution_fitting",
    "lag-supports": "marginal_distribution_fitting",
    "dependence": "dependence_diagnostics",
    "frequency": "event_frequency_fit",
}


def _producers() -> dict[str, str]:
    return {output: rule.name for rule in GRAPH for output in rule.outputs}


def _record(*, targets: tuple[str, ...] | None = None, procedure: dict[str, str] | None = None) -> RunStart:
    document = baseline_compute_system_tables()
    document["combined_event_identification"] = EVENT_DEFINITIONS
    tables = ComputeSystemTables.from_document(document, "review test")
    if targets is None:
        targets = tuple(f"{rule.name}/{output}" for rule in GRAPH for output in rule.outputs)
    return RunStart(
        main_configuration="/estate/config/run.toml",
        targets=targets,
        selection="/estate/projects/smoke/selection.toml",
        judgement="present",
        compute_system_tables=tables,
        procedure_outcome=procedure or {},
        review=True,
    )


def _write_evidence(root: Path, key: str, content: bytes | None = None) -> dict[str, str]:
    judgement = next(row for row in JUDGEMENTS if row.key == key)
    producers = _producers()
    digests: dict[str, str] = {}
    for record in judgement.evidence_records:
        directory = root / producers[record]
        directory.mkdir(parents=True, exist_ok=True)
        raw = content if content is not None else f"{key}:{record}".encode()
        target = directory / record
        target.write_bytes(raw)
        digests[record] = hashlib.sha256(raw).hexdigest()
    return digests


def _selection_with_records(root: Path, keys: tuple[str, ...]) -> dict[str, object]:
    selection = json.loads(json.dumps(SELECTION))
    producers = _producers()
    inputs: dict[str, object] = {}
    for key in keys:
        judgement = next(row for row in JUDGEMENTS if row.key == key)
        records = []
        for record in judgement.evidence_records:
            path = f"{producers[record]}/{record}"
            digest = hashlib.sha256((root / path).read_bytes()).hexdigest()
            records.append({"path": path, "sha256": digest})
        for address in ADDRESSES[key]:
            inputs[address] = records
    selection["stamp"] = {"inputs": inputs}
    return selection


def _cut(key: str) -> set[str]:
    judgement = next(row for row in JUDGEMENTS if row.key == key)
    expected = set(judgement.used_by)
    for used in judgement.used_by:
        expected |= {rule.name for rule in downstream_of(used)}
    producers = _producers()
    expected -= {producers[record] for record in judgement.evidence_records}
    return expected


def test_every_judgement_evidence_row_matches_the_table() -> None:
    assert evidence_rows(GRAPH) == EXPECTED_EVIDENCE_ROWS
    assert review_evidence_rows(GRAPH) == frozenset(EXPECTED_EVIDENCE_ROWS.values())


@pytest.mark.parametrize("key", sorted(EXPECTED_EVIDENCE_ROWS))
def test_an_unconfirmed_judgement_cuts_its_used_by_rows_and_keeps_its_evidence_producers(
    tmp_path: Path, key: str
) -> None:
    rule = next(row for row in GRAPH if row.name == EXPECTED_EVIDENCE_ROWS[key])
    _write_evidence(tmp_path, key)
    selection = _selection_with_records(tmp_path, ())
    cut = review_cut(rule, run_output=tmp_path, run_start=_record(), selection_document=selection)
    assert cut == _cut(key)
    assert judgement_evidence_row(next(row for row in JUDGEMENTS if row.key == key)) not in cut


@pytest.mark.parametrize("key", sorted(EXPECTED_EVIDENCE_ROWS))
def test_a_matching_record_confirms_the_judgement(tmp_path: Path, key: str) -> None:
    rule = next(row for row in GRAPH if row.name == EXPECTED_EVIDENCE_ROWS[key])
    _write_evidence(tmp_path, key)
    confirmed = [other for other, row in EXPECTED_EVIDENCE_ROWS.items() if row == rule.name]
    for other in confirmed:
        if other != key:
            _write_evidence(tmp_path, other)
    selection = _selection_with_records(tmp_path, tuple(confirmed))
    assert review_cut(rule, run_output=tmp_path, run_start=_record(), selection_document=selection) == set()


def test_a_different_digest_cuts_and_evidence_rebuilt_during_a_start_is_unconfirmed(tmp_path: Path) -> None:
    _write_evidence(tmp_path, "thresholds")
    selection = _selection_with_records(tmp_path, ("thresholds",))
    threshold_sweep = next(row for row in GRAPH if row.name == "threshold_sweep")
    assert review_cut(threshold_sweep, run_output=tmp_path, run_start=_record(), selection_document=selection) == set()
    (tmp_path / "threshold_sweep" / "threshold_sweep.json").write_bytes(b"rebuilt during the start")
    assert review_cut(threshold_sweep, run_output=tmp_path, run_start=_record(), selection_document=selection) == _cut(
        "thresholds"
    )


def test_thresholds_and_exclusion_addresses_come_from_the_configuration(tmp_path: Path) -> None:
    _write_evidence(tmp_path, "thresholds")
    _write_evidence(tmp_path, "exclusion")
    selection = {"stamp": {"inputs": {}}}
    assert review_cut(
        next(row for row in GRAPH if row.name == "threshold_sweep"),
        run_output=tmp_path,
        run_start=_record(),
        selection_document=selection,
    ) == _cut("thresholds")
    document = baseline_compute_system_tables()
    tables = ComputeSystemTables.from_document(document, "review test")
    no_choices = RunStart(
        main_configuration="/estate/config/run.toml",
        targets=_record().targets,
        selection="/estate/projects/smoke/selection.toml",
        judgement="present",
        compute_system_tables=tables,
        review=True,
    )
    assert (
        review_cut(
            next(row for row in GRAPH if row.name == "threshold_sweep"),
            run_output=tmp_path,
            run_start=no_choices,
            selection_document=selection,
        )
        == set()
    )
    assert (
        review_cut(
            next(row for row in GRAPH if row.name == "combined_event_identification"),
            run_output=tmp_path,
            run_start=no_choices,
            selection_document=selection,
        )
        == set()
    )


def test_a_choice_the_run_does_not_need_asks_for_no_confirmation(tmp_path: Path) -> None:
    _write_evidence(tmp_path, "dependence")
    selection = _selection_with_records(tmp_path, ())
    targets = tuple(
        f"{rule.name}/{output}" for rule in GRAPH for output in rule.outputs if rule.name != "dependence_modelling"
    )
    record = _record(targets=targets)
    assert (
        review_cut(
            next(row for row in GRAPH if row.name == "dependence_diagnostics"),
            run_output=tmp_path,
            run_start=record,
            selection_document=selection,
        )
        == set()
    )


def test_a_judgement_left_to_a_procedure_does_not_stop(tmp_path: Path) -> None:
    _write_evidence(tmp_path, "dependence")
    selection = _selection_with_records(tmp_path, ())
    rule = next(row for row in GRAPH if row.name == "dependence_diagnostics")
    interactive = _record()
    uncalled = _record(procedure={"dependence": "elected-not-called"})
    called = _record(procedure={"dependence": "called"})
    assert review_cut(rule, run_output=tmp_path, run_start=interactive, selection_document=selection) == _cut(
        "dependence"
    )
    assert review_cut(rule, run_output=tmp_path, run_start=uncalled, selection_document=selection) == set()
    assert review_cut(rule, run_output=tmp_path, run_start=called, selection_document=selection) == set()


def test_marginals_and_lag_supports_ready_together_stop_together(tmp_path: Path) -> None:
    _write_evidence(tmp_path, "marginals")
    _write_evidence(tmp_path, "lag-supports")
    rule = next(row for row in GRAPH if row.name == "marginal_distribution_fitting")
    only_marginals = json.loads(json.dumps(SELECTION))
    inputs = _selection_with_records(tmp_path, ("marginals",))["stamp"]["inputs"]
    only_marginals["stamp"] = {"inputs": {k: v for k, v in inputs.items() if k.startswith("selection.")}}
    assert review_cut(rule, run_output=tmp_path, run_start=_record(), selection_document=only_marginals) == _cut(
        "lag-supports"
    )
    both = _selection_with_records(tmp_path, ("marginals", "lag-supports"))
    assert review_cut(rule, run_output=tmp_path, run_start=_record(), selection_document=both) == set()


def test_stop_targets_keeps_the_evidence_row_and_page_and_cuts_the_used_by_rows(tmp_path: Path) -> None:
    _write_evidence(tmp_path, "thresholds")
    selection = _selection_with_records(tmp_path, ())
    record = _record()
    targets = (*record.targets, "end_of_run/record")
    page = next(row.rule for row in JUDGEMENTS if row.key == "thresholds")
    cut = review_cut(
        next(row for row in GRAPH if row.name == "threshold_sweep"),
        run_output=tmp_path,
        run_start=record,
        selection_document=selection,
    )

    def review(rule):
        return cut if rule.name == "threshold_sweep" else set()

    stopped = stop_targets(targets, lambda rule: (), table=GRAPH, review=review)
    kept = {target.split("/", 1)[0] for target in stopped}
    assert "threshold_sweep" in kept
    assert f"{page}" in kept
    assert set(stopped) & {t for t in targets if t.split("/", 1)[0] in cut} == set()
    assert "end_of_run" in kept
