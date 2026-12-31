"""Which surge means `build_run_inputs` takes as the surge peak, against an hourly surge record."""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from multidriver_swg.combined_event_identification.event_set import build_donor_index, write_donor_index
from multidriver_swg.event_occurrence_modelling.candidate_supply import CandidatePool
from multidriver_swg.event_occurrence_modelling.slot_files import read_candidate_pools, write_candidate_pools
from multidriver_swg.run_configuration.seed_propagation import seed_keyring
from multidriver_swg.timeseries_synthesis.orchestrator import synthesize
from multidriver_swg.timeseries_synthesis.run_inputs import RunInputsError, build_run_inputs

from .test_run_inputs import _configuration, _write_published


def _publish_surge_statistic(root: Path, segment: str) -> dict[str, Path]:
    """The published files with every surge `peak` statistic renamed to `segment`."""
    paths = _write_published(root)

    def renamed(name: str) -> str:
        return name.removesuffix("peak") + segment if name.endswith("peak") else name

    document = json.loads(paths["event_set.json"].read_text(encoding="utf-8"))
    for event in document["events"]:
        event["statistics"] = {renamed(name): value for name, value in event["statistics"].items()}
    paths["event_set.json"].write_text(json.dumps(document), encoding="utf-8")
    write_donor_index(paths["observed_donor_index.json"], build_donor_index(paths["event_set.json"]))
    pools = read_candidate_pools(paths["candidate_pools.json"])
    write_candidate_pools(
        {name: CandidatePool(name, pool.vectors.rename(columns=renamed), 2, 0, 0) for name, pool in pools.items()},
        paths["candidate_pools.json"],
    )
    return paths


def test_a_one_step_window_mean_of_surge_is_attained_as_the_peak(tmp_path: Path) -> None:
    paths = _publish_surge_statistic(tmp_path, "window_mean_1h")
    configuration = _configuration()
    keyring = seed_keyring(7, "timeseries_synthesis", {})

    result = synthesize(build_run_inputs(paths, configuration, keyring), configuration, keyring)

    assigned = result.statistics[result.statistics["candidate_outcome"] == "assigned"]
    assert sorted(assigned["emission_identity"]) == ["combined_0_1", "rain_0_1", "surge_0_1"]


@pytest.mark.parametrize("segment", ["trailing_mean_2h", "window_mean_2h"])
def test_a_surge_mean_over_more_than_one_step_is_refused(tmp_path: Path, segment: str) -> None:
    paths = _publish_surge_statistic(tmp_path, segment)
    with pytest.raises(RunInputsError, match="only surge statistic is the peak"):
        build_run_inputs(paths, _configuration(), seed_keyring(7, "timeseries_synthesis", {}))
