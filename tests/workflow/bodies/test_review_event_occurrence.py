"""Reviewer's tests of the event-occurrence row bodies: what the comparison figure marks, and a type with no model."""

from __future__ import annotations

import json
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

from multidriver_swg.dependence_modelling import artifact as artifact_module
from multidriver_swg.event_occurrence_modelling import write_slot_table
from multidriver_swg.event_occurrence_modelling.candidate_supply import event_statistics_comparison
from multidriver_swg.run_configuration.main_configuration import populate_pair_registry
from multidriver_swg.workflow.bodies.event_occurrence import _comparison_figure
from multidriver_swg.workflow.rule_bodies import body_for
from tests.workflow.bodies.test_event_occurrence import (
    CANDIDATES_RULE,
    SLOTS,
    _candidates_inputs,
    _context,
    _record,
)


@pytest.fixture(autouse=True, scope="module")
def _registered_pairs() -> None:
    populate_pair_registry()


def test_the_comparison_figure_marks_the_threshold_and_not_the_test_p_values() -> None:
    """A vertical line on a statistic's axis stands at the event threshold; a p-value is not a value of the statistic.

    Killed by: drawing the chart's `test` rows, whose `position` is a p-value, in place of its `threshold` row.
    """
    observed = pd.DataFrame({"surge_peak_ft": np.linspace(2.6, 6.0, 12)})
    simulated = pd.DataFrame({"surge_peak_ft": np.linspace(2.7, 5.5, 20)})
    chart = event_statistics_comparison("surge", observed, simulated, ["surge_peak_ft"], 2.5, 40.0)

    figure = _comparison_figure(chart, ["surge_peak_ft"])

    marked = [float(line.get_xdata()[0]) for line in figure.axes[0].lines if line.get_linestyle() == ":"]
    assert marked == [2.5]


def test_a_type_with_slots_and_no_joint_model_is_refused_naming_the_type(tmp_path: Path) -> None:
    """A slot type the joint models do not hold has no pool, so the row may not report success.

    Killed by: supplying pools for the modelled classes alone and dropping the other types' slots.
    """
    _record(tmp_path)
    inputs = _candidates_inputs(tmp_path)
    extra = pd.DataFrame({"event_type": ["surge"], "year": [3], "event_number": [1]})
    write_slot_table(pd.concat([SLOTS, extra], ignore_index=True), inputs[0])
    joint = inputs[1]
    document = json.loads(joint.read_text(encoding="utf-8"))
    classes = document.get("classes", document)
    del classes["surge"]
    joint.write_bytes(artifact_module.serialise(classes).encode("utf-8"))

    with pytest.raises(ValueError, match="surge"):
        body_for(CANDIDATES_RULE).run(_context(tmp_path, CANDIDATES_RULE, inputs))
