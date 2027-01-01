"""Reviewer witnesses of the synthesis row: side selection, lag draws, lag coverage, peak placement and replay."""

from __future__ import annotations

import dataclasses
import json
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

from multidriver_swg.dispatch import SideSelection
from multidriver_swg.event_occurrence_modelling.slot_files import write_candidate_pools
from multidriver_swg.run_configuration.seed_propagation import seed_keyring
from multidriver_swg.timeseries_synthesis import donors, forms, timing
from multidriver_swg.timeseries_synthesis.admission import PreflightError
from multidriver_swg.timeseries_synthesis.attempt import CompositionOutcomes
from multidriver_swg.timeseries_synthesis.decisions import DecisionRegistry
from multidriver_swg.timeseries_synthesis.donor_attempt import ObservedDonors, donor_attempt
from multidriver_swg.timeseries_synthesis.orchestrator import synthesize
from multidriver_swg.timeseries_synthesis.rain import register_rainfall_decision
from multidriver_swg.timeseries_synthesis.run_inputs import build_run_inputs
from multidriver_swg.workflow.graph import rule_named
from multidriver_swg.workflow.rule_bodies import body_for
from multidriver_swg.workflow.run_start import RUN_START_FILE, read_run_start
from tests.timeseries_synthesis.test_donor_attempt import DEPTH, ROLES, _input, _observed, _selection
from tests.timeseries_synthesis.test_run_inputs import _configuration, _write_published
from tests.workflow.bodies.test_timeseries_synthesis import RULE, _prepare

KEYS = ("window_depth_2h", "window_mean_2h", "peak")


@pytest.mark.parametrize("pair", ["timeseries-synthesis.fill_and_extend", "timeseries-synthesis.finalising_cell"])
def test_a_pre_refactor_side_the_row_cannot_run_is_refused_naming_the_pair(tmp_path: Path, pair: str) -> None:
    context = _prepare(tmp_path)
    record = context.outputs[0].parent.parent / RUN_START_FILE
    dataclasses.replace(read_run_start(record), side_selection=SideSelection(per_pair={pair: "pre_refactor"})).write(
        record
    )
    with pytest.raises(ValueError, match=pair):
        body_for(RULE).run(context)
    assert not any(path.exists() for path in context.outputs)


def _synthesize(tmp_path: Path, methods: tuple[str, ...]):
    paths = _write_published(tmp_path)
    declarations = {
        "peak_definition": "instantaneous_peak",
        "sign_convention": timing.SIGN_NTR_MINUS_RAIN,
        "ntr_basis": "raw",
        "units": timing.HOURS,
    }
    samples = [
        {"key": key, "sample_identity": f"sample-{key}", "values": [0.0, 1.0], "declarations": declarations}
        for key in ("rain", "surge", "combined")
    ]
    paths["lag_supports.json"] = tmp_path / "lag_supports.json"
    paths["lag_supports.json"].write_text(
        json.dumps({"format": "lag-supports:1", "samples": samples, "fits": []}), encoding="utf-8"
    )
    configuration = dataclasses.replace(_configuration(), lag_supply_methods=methods)
    keyring = seed_keyring(7, "timeseries_synthesis", {})
    return synthesize(build_run_inputs(paths, configuration, keyring), configuration, keyring)


def test_a_lag_draw_reads_the_support_of_the_event_type(tmp_path: Path) -> None:
    result = _synthesize(tmp_path, ("empirical_lag_draw",))
    assert (result.statistics["candidate_outcome"] == "assigned").sum() == 3


def test_a_unit_no_lag_method_covers_is_refused_before_any_draw(tmp_path: Path) -> None:
    with pytest.raises(PreflightError, match="configured_lag"):
        _synthesize(tmp_path, ("configured_lag",))


def test_the_peaks_are_apart_by_the_lag_under_a_moving_window_peak() -> None:
    """One donor for both drivers keeps its observed alignment, whichever peak definition measures the lag."""
    base = _observed()
    start, end = base.spans["e0"]
    rain = base.rain.copy()
    rain.loc[start:end] = np.array([0, 1, 12, 1, 1, 8, 8, 8, 0, 0, 0, 0], dtype=float)
    observed = ObservedDonors(rain, base.residual, base.tide, base.spans)
    # One multiplier keeps the donor's shape, so its observed alignment can be read back from the composed series.
    registry = DecisionRegistry()
    register_rainfall_decision(ROLES, DEPTH, registry)
    selection = _selection("legacy_recent_years")
    selection = dataclasses.replace(
        selection,
        rainfall=registry.select("rainfall", "single_multiplier", {}),
        lag_sequence=timing.LagSequence(
            ("donor_event_peak_lag",), timing.peak_definition_label("moving_window_peak", 4.0), "no_truncation"
        ),
    )
    result = donor_attempt(
        donors.DonorUnit("e0", "e0"), _input(forms.LEGACY_COMPONENTS, observed, KEYS), selection, observed
    )
    forcing = result.composition.forcing
    composed = forcing["raw_ntr"].idxmax() - forcing["rainfall"].idxmax()
    donor = observed.residual.loc[start:end].idxmax() - rain.loc[start:end].idxmax()
    assert abs(composed - donor) <= pd.Timedelta(hours=1)


def test_replayed_outcomes_reproduce_the_donor_series_without_a_draw() -> None:
    observed = _observed()
    selection = _selection("legacy_recent_years")
    gate_input = _input(forms.LEGACY_COMPONENTS, observed, KEYS)
    unit = donors.DonorUnit("e0", "e1")
    first = donor_attempt(unit, gate_input, selection, observed).composition
    silent = dataclasses.replace(selection, tide_route=dataclasses.replace(selection.tide_route, generator=None))
    outcomes = CompositionOutcomes(tide=first.tide_resolution.outcome, lag=first.lag_token)
    again = donor_attempt(unit, gate_input, silent, observed, outcomes).composition
    pd.testing.assert_frame_equal(first.forcing, again.forcing)


def test_pools_of_no_event_type_are_refused_and_nothing_is_written(tmp_path: Path) -> None:
    context = _prepare(tmp_path)
    pools = dict(zip(rule_named(RULE).reads, context.inputs, strict=True))["candidate_pools.json"]
    write_candidate_pools({}, pools)
    with pytest.raises(ValueError, match="no event type"):
        body_for(RULE).run(context)
    assert not any(path.exists() for path in context.outputs)
