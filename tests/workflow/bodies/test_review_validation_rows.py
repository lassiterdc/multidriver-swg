"""Further cases for the validation rows: side selection (DR-5) and the observed-side evidence (DR-7)."""

from __future__ import annotations

import dataclasses
import json
from pathlib import Path

import pandas as pd
import pytest

from multidriver_swg.combined_event_identification import rules
from multidriver_swg.combined_event_identification.configuration import RAIN, SURGE
from multidriver_swg.combined_event_identification.event_set import read_event_set, write_event_set
from multidriver_swg.combined_event_identification.simulated_labels import read_commensurability
from multidriver_swg.event_frequency_assessment.checkpoint import read_event_definitions
from multidriver_swg.workflow.run_start import RUN_START_FILE, read_run_start
from tests.workflow.bodies import test_validation_rows as rows

# The fixtures of test_validation_rows: the pair registry, the shrunken battery and one published run copied per test.
_registered_pairs = rows._registered_pairs
_small_battery = rows._small_battery
published = rows.published
run_dir = rows.run_dir


@pytest.mark.parametrize("pair", ["generator-validation.pairwise-tau-test", "generator-validation.two-sample-tests"])
def test_the_validation_row_refuses_a_pre_refactor_side_it_cannot_run(run_dir: Path, pair: str) -> None:
    """DR-5: a side the row cannot run is refused naming the pair; it is never replaced by the current side.

    Killed by: the body calling `run_validation` without reading the run's side selection, which writes a record from
    the current tests for a run that asked for the pre-refactor ones.
    """
    start = run_dir / RUN_START_FILE
    document = json.loads(start.read_text(encoding="utf-8"))
    document["side_selection"] = {"default_side": "current", "per_pair": {pair: "pre_refactor"}}
    start.write_text(json.dumps(document, indent=2) + "\n", encoding="utf-8")

    with pytest.raises(ValueError, match=pair):
        rows._run_validation(run_dir)
    assert not (run_dir / rows.VALIDATION_RULE / "validation_results.json").exists()


def test_the_observed_agreement_is_the_one_the_event_set_states(run_dir: Path) -> None:
    """DR-7: the observed side of `commensurability.json` is the event set's own result over its full vectors.

    The observed labelling evaluates both criteria over both vectors of every event, while the event set publishes only
    the own-variable statistics of a rain or surge event. Every other-variable value here is below its threshold.

    Killed by: the typing row recomputing the observed side from the published statistics, which counts every rain and
    surge event as holding an unevaluated entry.
    """
    path = run_dir / "inputs" / "event_set.json"
    document = read_event_set(path)
    quiet = {RAIN: {"window_depth@24h": 1.0}, SURGE: {"peak": 0.5}}
    outputs = []
    for event in document.events:
        statistics = dict(event.statistics)
        if event.event_class == RAIN:
            vectors = {RAIN: {"window_depth@24h": statistics["window_depth_24h"]}, SURGE: quiet[SURGE]}
        elif event.event_class == SURGE:
            vectors = {RAIN: quiet[RAIN], SURGE: {"peak": statistics["peak"]}}
        else:
            vectors = {
                RAIN: {"window_depth@24h": statistics["rain_window_depth_24h"]},
                SURGE: {"peak": statistics["surge_peak"]},
            }
        outputs.append(
            rules._OutputEvent(
                identifier=event.identifier,
                event_class=event.event_class,
                start=pd.Timestamp(event.start),
                end=pd.Timestamp(event.end),
                product=event.product,
                rain_events=(),
                surge_events=(),
                rain_statistics=vectors[RAIN],
                surge_statistics=vectors[SURGE],
            )
        )
    configuration = read_event_definitions(read_run_start(run_dir / RUN_START_FILE).compute_system_tables)
    assert configuration is not None
    section = rules._commensurability_section(outputs, rows.RAIN_CRITERION, rows.SURGE_CRITERION, configuration)
    assert section["undefined_entry_count"] == 0
    write_event_set(path, dataclasses.replace(document, commensurability=section))

    _, evidence_path = rows._run_typing(run_dir)

    evidence = read_commensurability(evidence_path)
    assert evidence.undefined_entry_count == section["undefined_entry_count"]
    assert evidence.matrix.to_dict("index") == section["matrix"]
