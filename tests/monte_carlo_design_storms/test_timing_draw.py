"""Tests of the timing draw: the lag drawn given the placed values, on its own keyed substream."""

from __future__ import annotations

import math
from dataclasses import replace

import numpy as np
import pytest
from scipy import stats

from multidriver_swg.dependence_modelling import sampling
from multidriver_swg.monte_carlo_design_storms import routes, timing_draw
from multidriver_swg.monte_carlo_design_storms.companions import sample_target
from multidriver_swg.monte_carlo_design_storms.sampling_config import (
    COMPANION_SUBSTREAM,
    PLACEMENT_SUBSTREAM,
    TIMING_SUBSTREAM,
    substream,
)
from multidriver_swg.monte_carlo_design_storms.timing_draw import (
    DRAWN,
    NOT_APPLICABLE,
    REFUSED,
    TIMING_DRAW_REFUSED,
    TimingInputError,
    TimingInputs,
    draw_timing,
    prepare_timing,
)
from multidriver_swg.monte_carlo_design_storms.vectors import HANDED_ON, bind_target, complete_attempt
from multidriver_swg.timeseries_synthesis.timing import SIGN_NTR_MINUS_RAIN, SIGN_RAIN_MINUS_NTR, CarriedDelay
from tests.monte_carlo_design_storms import (
    LAG,
    NTR,
    RAIN,
    SEED,
    TIMING_COPULA,
    VOLUME,
    admitted,
    design_inputs,
    margin,
    target,
    timing_triple,
)
from tests.monte_carlo_design_storms.test_vectors import LAG_INPUTS, ROLES, SPECS, complete_all, timing_fields


def _timed(realizations: int = 4, **fields):
    return target(routes.MCDS_OR, realizations=realizations, **timing_fields(), **fields)


def _prepared(raw=None, **kwargs):
    prepared = admitted(raw or _timed(), **kwargs)
    return prepared, prepare_timing(prepared, LAG_INPUTS)


def test_a_target_whose_structure_reads_no_timing_copula_has_no_plan_and_every_draw_is_not_applicable():
    """the conventional structure draws no timing value."""
    prepared = admitted(target(routes.MCDS_OR, realizations=2))
    assert prepare_timing(prepared, LAG_INPUTS) is None
    for envelope in sample_target(prepared, SEED):
        result = draw_timing(prepared, None, envelope, SEED)
        assert result.outcome == NOT_APPLICABLE and result.delay is None and result.lag_hours is None


def test_the_plan_names_the_lag_statistic_and_the_placed_statistics_it_conditions_on():
    """The lag is conditioned on the timing copula's statistics the target carries, and never on itself."""
    _, plan = _prepared()
    assert (
        plan.lag_statistic == LAG and plan.conditioning == (RAIN, NTR) and plan.sign_convention == SIGN_NTR_MINUS_RAIN
    )


def test_each_attempt_draws_a_finite_lag_recorded_as_a_carried_delay_with_its_sign_convention():
    """T-14: under timing_copula each attempt carries its drawn lag, with the convention it was declared under."""
    prepared, plan = _prepared()
    envelopes = sample_target(prepared, SEED)
    results = [draw_timing(prepared, plan, envelope, SEED) for envelope in envelopes]
    assert {r.outcome for r in results} == {DRAWN}
    assert all(math.isfinite(r.lag_hours) and 0.0 < r.coordinate < 1.0 for r in results)
    assert all(r.delay == CarriedDelay(r.lag_hours, SIGN_NTR_MINUS_RAIN) for r in results)
    assert len({r.lag_hours for r in results}) == len(results)
    flipped = prepare_timing(prepared, TimingInputs(LAG_INPUTS.margin, SIGN_RAIN_MINUS_NTR))
    assert draw_timing(prepared, flipped, envelopes[0], SEED).delay.sign_convention == SIGN_RAIN_MINUS_NTR
    assert draw_timing(prepared, flipped, envelopes[0], SEED).lag_hours == results[0].lag_hours


def test_the_lag_is_the_margins_quantile_of_the_coordinate_drawn_and_reproduces_from_the_seed():
    """The recorded hours are the lag margin's quantile of the recorded coordinate, and a rerun reproduces them."""
    prepared, plan = _prepared()
    envelope = sample_target(prepared, SEED)[0]
    first = draw_timing(prepared, plan, envelope, SEED)
    assert first.lag_hours == pytest.approx(stats.norm(loc=1.0, scale=3.0).ppf(first.coordinate))
    again = draw_timing(prepared, plan, envelope, SEED)
    assert again == first and draw_timing(prepared, plan, envelope, SEED + 1).lag_hours != first.lag_hours


def test_the_lag_is_drawn_conditionally_on_the_placed_values():
    """The draw is the timing copula's conditional draw: a high placed NTR coordinate lifts the lag's coordinate."""
    prepared, plan = _prepared()
    base = sample_target(prepared, SEED)[0]

    def mean_lag_coordinate(ntr_coordinate: float) -> float:
        coordinates = {RAIN: 0.5, NTR: ntr_coordinate}
        draws = [
            draw_timing(prepared, plan, replace(base, attempt_index=index, coordinates=coordinates), SEED).coordinate
            for index in range(300)
        ]
        return float(np.mean(draws))

    assert mean_lag_coordinate(0.95) > mean_lag_coordinate(0.05) + 0.1


def test_a_timing_draw_leaves_every_placement_and_companion_variate_unchanged():
    """T-14 (timing half): the second attempt's placement and companion variates are the same with a timing draw interleaved."""
    prepared, plan = _prepared(_timed(2, companions=[VOLUME], copula="design-storm-copula"))
    target_config = prepared.target

    def variates():
        return [
            substream(SEED, target_config, name, 1)[0].random(3) for name in (PLACEMENT_SUBSTREAM, COMPANION_SUBSTREAM)
        ]

    baseline = variates()
    plain = sample_target(prepared, SEED)
    for envelope in plain:
        assert draw_timing(prepared, plan, envelope, SEED).outcome == DRAWN
    interleaved = variates()
    assert all(np.array_equal(a, b) for a, b in zip(baseline, interleaved, strict=True))
    assert sample_target(prepared, SEED) == plain
    timing = substream(SEED, target_config, TIMING_SUBSTREAM, 1)[0].random(3)
    assert not any(np.array_equal(timing, other) for other in baseline)


def test_targets_that_differ_only_in_temporal_structure_share_their_magnitudes_and_return_periods():
    """T-14: the timing structure changes no placement, companion value or return period, and a lag is carried only where read."""
    conventional = complete_all(target(routes.MCDS_OR, realizations=4))
    timed = complete_all(_timed())
    assert [a.envelope.magnitude_key for a in conventional] == [a.envelope.magnitude_key for a in timed]
    assert conventional[0].envelope.target_id != timed[0].envelope.target_id
    for plain, with_lag in zip(conventional, timed, strict=True):
        a, b = plain.envelope, with_lag.envelope
        assert (a.target_values, a.companion_values, a.coordinates, a.return_period) == (
            b.target_values,
            b.companion_values,
            b.coordinates,
            b.return_period,
        )
        assert plain.timing.outcome == NOT_APPLICABLE and with_lag.timing.outcome == DRAWN
        assert plain.vector.delay is None and with_lag.vector.delay is not None


def test_two_targets_with_different_timing_copulas_draw_on_different_timing_streams():
    """The `timing` substream is keyed on the `target_id`, which differs where the timing copula identifier does."""
    inputs = design_inputs()
    other = replace(timing_triple(), statistics=(RAIN, NTR, LAG))
    inputs = replace(inputs, copulas={**inputs.copulas, "timing-copula-b": other})
    first, plan_a = _prepared(_timed(2), inputs=inputs)
    second, plan_b = _prepared(
        target(
            routes.MCDS_OR,
            realizations=2,
            temporal_structure=routes.TIMING_COPULA,
            timing_copula_identifier="timing-copula-b",
        ),
        inputs=inputs,
    )
    assert (
        first.target.magnitude_key == second.target.magnitude_key and first.target.target_id != second.target.target_id
    )
    envelope_a, envelope_b = sample_target(first, SEED)[0], sample_target(second, SEED)[0]
    assert (
        draw_timing(first, plan_a, envelope_a, SEED).lag_hours
        != draw_timing(second, plan_b, envelope_b, SEED).lag_hours
    )


def test_a_timing_draw_refusal_is_recorded_not_replaced_and_leaves_later_attempts_alone(monkeypatch):
    """`timing_draw_refused` keeps identity and values in the one terminal row and later attempts are unchanged."""
    baseline = complete_all(_timed(4))
    original = sampling.sample_conditional
    calls = []

    def refuse_second(*args, **kwargs):
        calls.append(1)
        if len(calls) == 2:
            raise sampling.SamplingError("the library returned a given value that moved")
        return original(*args, **kwargs)

    monkeypatch.setattr(timing_draw.sampling, "sample_conditional", refuse_second)
    refused = complete_all(_timed(4))
    assert [a.outcome for a in refused] == [HANDED_ON, "refused", HANDED_ON, HANDED_ON]
    second = refused[1]
    assert (second.reason, second.timing.outcome) == (TIMING_DRAW_REFUSED, REFUSED)
    assert "moved" in second.detail and second.timing.lag_hours is None and second.timing.delay is None
    assert second.vector is None and second.envelope == baseline[1].envelope
    assert second.envelope.target_values == baseline[1].envelope.target_values
    for index in (0, 2, 3):
        assert refused[index].timing == baseline[index].timing and refused[index].envelope == baseline[index].envelope


def test_a_lag_margin_that_returns_no_finite_hours_refuses_the_draw_by_name():
    """A non-finite lag is a refusal of the draw, never a delay."""
    broken = replace(LAG_INPUTS.margin, quantile=lambda u: float("inf"))
    prepared = admitted(_timed(2))
    plan = prepare_timing(prepared, TimingInputs(broken, SIGN_NTR_MINUS_RAIN))
    for envelope in sample_target(prepared, SEED):
        result = draw_timing(prepared, plan, envelope, SEED)
        assert result.outcome == REFUSED and "inf" in result.reason and result.delay is None


def test_an_envelope_the_sampler_refused_draws_no_timing_value():
    """Nothing is drawn for an attempt that was never placed."""
    prepared, plan = _prepared(_timed(1))
    envelope = replace(sample_target(prepared, SEED)[0], outcome="placement_refused")
    assert draw_timing(prepared, plan, envelope, SEED).outcome == NOT_APPLICABLE


@pytest.mark.parametrize(
    ("inputs", "match"),
    [
        (None, "no lag margin"),
        (TimingInputs(LAG_INPUTS.margin, "sideways"), "sign convention"),
        (TimingInputs(margin(RAIN, stats.norm()), SIGN_NTR_MINUS_RAIN), "lag margin is for statistic"),
        (TimingInputs(replace(LAG_INPUTS.margin, quantile=None), SIGN_NTR_MINUS_RAIN), "states no quantile"),
    ],
    ids=["no margin", "unknown convention", "wrong statistic", "no quantile"],
)
def test_a_timing_input_that_cannot_serve_the_draw_is_refused_by_name_before_any_draw(inputs, match):
    """The lag margin and the sign convention are checked once per target, ahead of every attempt."""
    with pytest.raises(TimingInputError, match=match):
        prepare_timing(admitted(_timed(1)), inputs)


def test_a_conditioning_set_the_timing_copula_does_not_admit_is_refused_before_any_draw():
    """The lag cannot be drawn given a set the timing copula's conditional operation does not admit."""
    inputs = design_inputs()
    not_admitting = replace(inputs.copulas[TIMING_COPULA], admissible_sets=((RAIN,),))
    inputs = replace(inputs, copulas={**inputs.copulas, TIMING_COPULA: not_admitting})
    with pytest.raises(TimingInputError, match="admissible sets"):
        prepare_timing(admitted(_timed(1), inputs=inputs), LAG_INPUTS)


def test_the_lag_of_a_completed_attempt_is_the_timing_draw_and_the_ledger_row_records_its_substream_key():
    """The entry's carried delay and the row's timing block read the one draw, and the row keeps the substream key."""
    prepared = admitted(_timed(2))
    binding = bind_target(prepared, SPECS, ROLES)
    plan = prepare_timing(prepared, LAG_INPUTS)
    for envelope in sample_target(prepared, SEED):
        done = complete_attempt(prepared, envelope, binding, SEED, plan)
        assert done.vector.delay.value_hours == done.timing.lag_hours
        assert done.timing.substream_key == envelope.timing["substream_key"]
        assert done.timing.timing_copula_identifier == TIMING_COPULA
