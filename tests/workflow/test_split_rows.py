"""Check that every row has a unit of work or a measured reason, and split rows give equal outputs on one and four CPUs.

The units recorded in the graph are checked against the approved table T-units; the rows that are split have
already been timed on the worked example and are recorded in `SPLIT_ROWS`, while every other row carries its
measured time and the reason it runs in one process. The split rows are run through their owning system
functions with one CPU and with four, and their outputs are compared by value.
"""

from __future__ import annotations

import json
from pathlib import Path

import pandas

from multidriver_swg.dispatch import SideSelection
from multidriver_swg.marginal_distribution_fitting.candidate_fitting import fit_candidates
from multidriver_swg.run_configuration.main_configuration import MarginalDistributionFittingConfiguration
from multidriver_swg.run_configuration.seed_propagation import seed_keyring
from multidriver_swg.timeseries_synthesis.orchestrator import synthesize
from multidriver_swg.timeseries_synthesis.run_inputs import build_run_inputs
from multidriver_swg.workflow.graph import GRAPH
from multidriver_swg.workflow.row_work import ONE_PROCESS_ROWS, SPLIT_ROWS
from tests.timeseries_synthesis.test_run_inputs import _configuration, _write_published

# Table T-units: the unit of work of each row that may be split.
T_UNITS = {
    "event_frequency_fit": "one statistic with one duration",
    "marginal_distribution_fitting": "one event type, statistic and candidate distribution",
    "dependence_diagnostics": "one event type with one fit setting",
    "event_occurrence_candidates": "one event type",
    "timeseries_synthesis": "one candidate event",
    "timeseries_synthesis_design": "one design event",
    "event_frequency_labelling": "one statistic subset",
    "generator_validation": "one comparison cell",
    "monte_carlo_design_storms": "one target",
}


def _event_set(path: Path) -> Path:
    """Write a small event set with one class and one statistic."""
    values = [1.1, 1.3, 1.2, 1.5, 1.4, 1.7, 1.6, 1.9, 1.8, 2.1, 2.0, 2.3]
    events = [{"id": f"e{index}", "class": "rain", "statistics": {"peak": value}} for index, value in enumerate(values)]
    path.write_text(json.dumps({"events": events}), encoding="utf-8")
    return path


def test_every_row_of_the_graph_has_a_unit_or_a_measured_reason() -> None:
    """Property: the two records partition `GRAPH`, each split row carries its table T-units unit and each other row a measured time and reason."""
    names = {rule.name for rule in GRAPH}
    split = set(SPLIT_ROWS)
    one_process = set(ONE_PROCESS_ROWS)
    assert split | one_process == names
    assert not split & one_process
    multi_cpu = {rule.name for rule in GRAPH if rule.multi_cpu}
    assert split <= multi_cpu
    assert set(T_UNITS) == multi_cpu
    for name, unit in SPLIT_ROWS.items():
        assert unit == T_UNITS[name], name
    for name, reason in ONE_PROCESS_ROWS.items():
        assert reason.startswith("measured "), (name, reason)
        assert " s " in reason, (name, reason)


def test_marginal_distribution_fitting_gives_equal_output_on_one_and_four_cpus(tmp_path: Path) -> None:
    """Property: fitting and calibrating every candidate distribution with one CPU or four returns the same record and seed origin."""
    path = _event_set(tmp_path / "event_set.json")
    table = MarginalDistributionFittingConfiguration(
        fit_metric_set="real-space-likelihood",
        gof_pvalue_calibration="parametric-bootstrap",
        pvalue_thresholds=(0.05, 0.1),
        bootstrap_replicates=2,
        calibration_finalists=2,
    )
    one_keyring = seed_keyring(7, "marginal_distribution_fitting", {})
    four_keyring = seed_keyring(7, "marginal_distribution_fitting", {})
    one = fit_candidates(path, table, SideSelection(), one_keyring, cpus=1)
    four = fit_candidates(path, table, SideSelection(), four_keyring, cpus=4)
    assert one == four
    assert one_keyring.origin() == four_keyring.origin()


def test_timeseries_synthesis_gives_equal_output_on_one_and_four_cpus(tmp_path: Path) -> None:
    """Property: walking the candidates in one process or four returns the same series, statistics and seed origin."""
    paths = _write_published(tmp_path)
    configuration = _configuration()
    results, origins = [], []
    for cpus in (1, 4):
        keyring = seed_keyring(7, "timeseries_synthesis", {})
        inputs = build_run_inputs(paths, configuration, keyring)
        results.append(synthesize(inputs, configuration, keyring, cpus=cpus))
        origins.append(keyring.origin())
    one, four = results
    assert one.series.identical(four.series)
    pandas.testing.assert_frame_equal(one.statistics, four.statistics, check_exact=True)
    assert origins[0] == origins[1]
