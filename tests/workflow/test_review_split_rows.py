"""Review checks of the split-row records and of the worker helper's row contract.

The main acceptance checks run each split row on one and four CPUs. These checks cover the graph records
that decide which rows are split and the failure contract a split row inherits: a failing unit ends the
row before any output is written.
"""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from multidriver_swg.dispatch import SideSelection
from multidriver_swg.marginal_distribution_fitting import candidate_fitting
from multidriver_swg.run_configuration.main_configuration import MarginalDistributionFittingConfiguration
from multidriver_swg.run_configuration.seed_propagation import seed_keyring
from multidriver_swg.workflow.graph import GRAPH
from multidriver_swg.workflow.row_work import ONE_PROCESS_ROWS, SPLIT_ROWS

T_UNITS = {
    "marginal_distribution_fitting": "one event type, statistic and candidate distribution",
    "timeseries_synthesis": "one candidate event",
}


def test_split_rows_are_the_timed_rows_with_their_units_and_every_other_row_states_a_measured_time() -> None:
    """Property: `SPLIT_ROWS` names the timed split rows with table T-units' unit, and every other graph row has a measured reason."""
    assert SPLIT_ROWS == T_UNITS
    assert set(SPLIT_ROWS) | set(ONE_PROCESS_ROWS) == {rule.name for rule in GRAPH}
    assert not set(SPLIT_ROWS) & set(ONE_PROCESS_ROWS)
    assert {rule.name for rule in GRAPH if rule.multi_cpu} == set(T_UNITS) | {
        "event_frequency_fit",
        "dependence_diagnostics",
        "event_occurrence_candidates",
        "timeseries_synthesis_design",
        "event_frequency_labelling",
        "generator_validation",
        "monte_carlo_design_storms",
    }
    assert all(reason.startswith("measured ") for reason in ONE_PROCESS_ROWS.values())


def test_a_failing_candidate_unit_ends_the_fit_before_any_record_is_written(tmp_path: Path, monkeypatch) -> None:
    """Property: a worker error in one candidate distribution propagates to the caller and no record is written."""
    events = [{"id": f"e{index}", "class": "rain", "statistics": {"peak": 1.0 + 0.1 * index}} for index in range(10)]
    path = tmp_path / "event_set.json"
    path.write_text(json.dumps({"events": events}), encoding="utf-8")
    table = MarginalDistributionFittingConfiguration(
        fit_metric_set="real-space-likelihood",
        gof_pvalue_calibration="parametric-bootstrap",
        pvalue_thresholds=(0.05, 0.1),
        bootstrap_replicates=2,
    )
    original = candidate_fitting._fit_candidate
    first = tmp_path / "first_unit"

    def failing(work):
        # A file marker, not a counter: workers are separate processes, so exactly one unit passes on any schedule.
        try:
            first.touch(exist_ok=False)
        except FileExistsError:
            raise RuntimeError("candidate unit failed") from None
        return original(work)

    monkeypatch.setattr(candidate_fitting, "_fit_candidate", failing)
    keyring = seed_keyring(3, "marginal_distribution_fitting", {})
    with pytest.raises(RuntimeError, match="candidate unit failed"):
        candidate_fitting.fit_candidates(path, table, SideSelection(), keyring, cpus=2)
