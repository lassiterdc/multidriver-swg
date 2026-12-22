"""Tests of the companion draw and of the hand-off envelope each attempt emits: T-6, the envelope half of T-7, T-14's variates.

Each envelope is compared with an expectation rebuilt from the same keyed stream without the driver: the placement law
is run on the attempt's `placement` substream and the conditional draw on its `companion` substream, so a driver that
drew from another stream, or in another order, would differ. Byte comparisons are on the canonical serialisation.
"""

from __future__ import annotations

import json
import math
from dataclasses import replace

import numpy as np
import pytest

from multidriver_swg.dependence_modelling import regular_exceedance, sampling
from multidriver_swg.event_frequency_assessment import conversions
from multidriver_swg.monte_carlo_design_storms import companions, routes, sampling_config
from multidriver_swg.monte_carlo_design_storms.companions import (
    ADMITTED,
    CONDITIONAL_DRAW_REFUSED,
    NOT_DRAWN,
    NOT_PLACED,
    PLACEMENT_REFUSED,
    sample_target,
    solve_target_level_set,
)
from multidriver_swg.monte_carlo_design_storms.design_inputs import admit_target
from multidriver_swg.monte_carlo_design_storms.sampling_config import design_event_id, substream
from multidriver_swg.monte_carlo_design_storms.target_level import resolve_target_level
from tests.monte_carlo_design_storms import (
    DESIGN_COPULA,
    NTR,
    OCCURRENCE,
    PAIR_COPULA,
    RAIN,
    RATE,
    SEED,
    TIMING_COPULA,
    VOLUME,
    admitted,
    config,
    design_inputs,
    design_triple,
    target,
)

IDENTITY_FIELDS = ("design_event_id", "target_id", "timing")


def _serialised(envelopes):
    return [envelope.serialize() for envelope in envelopes]


def _run(raws, *, seed=SEED, inputs=None):
    """Every target of a design admitted and sampled, in the design's order, keyed by `target_id`."""
    parsed = config(raws, seed=seed)
    inputs = inputs or design_inputs()
    return {item.target_id: sample_target(admit_target(item, inputs), seed) for item in parsed.targets}


def _magnitudes(envelope):
    """The envelope less its identity, its timing inputs and the temporal route, which is all a timing route may change."""
    fields = {key: value for key, value in envelope.to_dict().items() if key not in IDENTITY_FIELDS}
    fields["routes"] = {key: value for key, value in fields["routes"].items() if key != routes.TEMPORAL_STRUCTURE}
    return fields


def test_companions_vary_under_one_target_and_the_target_value_is_shared():
    """T-6: two realizations of an MCDS-U target with a companion share the target value and differ in the companion."""
    raw = target(routes.MCDS_U, companions=[NTR], copula=PAIR_COPULA, realizations=6)
    envelopes = sample_target(admitted(raw), SEED)
    assert {envelope.outcome for envelope in envelopes} == {ADMITTED}
    expected = admitted(raw).margins[RAIN].annual_inverse(50.0)
    assert {envelope.target_values[RAIN] for envelope in envelopes} == {expected}
    companion_values = [envelope.companion_values[NTR] for envelope in envelopes]
    assert len(set(companion_values)) == len(companion_values)
    assert all(value > 0.0 for value in companion_values)


def test_a_companion_is_drawn_from_its_conditional_law_on_its_own_substream():
    """Each companion equals the conditional draw of the attempt's `companion` stream, converted by the margin's quantile."""
    raw = target(routes.MCDS_U, companions=[NTR], copula=PAIR_COPULA, realizations=4)
    prepared = admitted(raw)
    for index, envelope in enumerate(sample_target(prepared, SEED)):
        generator, _ = substream(SEED, prepared.target, sampling_config.COMPANION_SUBSTREAM, index)
        u_rain = prepared.margins[RAIN].cdf(envelope.target_values[RAIN])
        drawn = sampling.sample_conditional(prepared.copula, {RAIN: u_rain}, 1, generator)
        assert envelope.coordinates[NTR] == float(drawn[0, 1])
        assert envelope.companion_values[NTR] == pytest.approx(
            prepared.margins[NTR].quantile(float(drawn[0, 1])), rel=1e-12
        )


def test_the_conditional_law_of_a_companion_follows_the_dependence_of_the_copula():
    """With strong positive dependence a high target value draws companions above those a low target value draws."""
    prepared_high = admitted(
        target(routes.MCDS_U, companions=[NTR], copula=PAIR_COPULA, realizations=200, return_period=100.0)
    )
    prepared_low = admitted(
        target(routes.MCDS_U, companions=[NTR], copula=PAIR_COPULA, realizations=200, return_period=2.0)
    )
    high = np.mean([e.coordinates[NTR] for e in sample_target(prepared_high, SEED)])
    low = np.mean([e.coordinates[NTR] for e in sample_target(prepared_low, SEED)])
    assert high > low + 0.15


def test_a_conditional_draw_refusal_keeps_the_target_values_marks_the_companion_not_drawn_and_leaves_other_attempts_alone(
    monkeypatch,
):
    """T-6: refused with `conditional_draw_refused`, values kept, companion `not_drawn`, not replaced, later attempts unchanged."""
    raw = target(routes.MCDS_OR, companions=[VOLUME], copula=DESIGN_COPULA, realizations=4)
    prepared = admitted(raw, inputs=design_inputs(copulas={DESIGN_COPULA: design_triple()}))
    baseline = sample_target(prepared, SEED)
    original = sampling.sample_conditional
    calls = []

    def refuse_second(*args, **kwargs):
        calls.append(1)
        if len(calls) == 2:
            raise sampling.SamplingError("the library returned a given value that moved")
        return original(*args, **kwargs)

    monkeypatch.setattr(companions.sampling, "sample_conditional", refuse_second)
    refused = sample_target(prepared, SEED)
    assert len(refused) == len(baseline) == 4
    assert refused[1].outcome == CONDITIONAL_DRAW_REFUSED and "moved" in refused[1].reason
    assert refused[1].companion_values == {VOLUME: NOT_DRAWN}
    assert refused[1].target_values == baseline[1].target_values
    assert refused[1].coordinates == {name: baseline[1].coordinates[name] for name in (RAIN, NTR)}
    assert refused[1].design_event_id == baseline[1].design_event_id
    for index in (0, 2, 3):
        assert refused[index].serialize() == baseline[index].serialize()


def test_a_given_value_at_the_edge_of_the_unit_interval_is_a_real_conditional_draw_refusal():
    """A target value the margin places at probability one cannot be conditioned on, and the library's refusal is recorded."""
    saturated = replace(
        admitted(target(routes.MCDS_U, companions=[NTR], copula=PAIR_COPULA)).margins[RAIN], cdf=lambda x: 1.0
    )
    inputs = design_inputs()
    inputs = replace(inputs, margins={**inputs.margins, saturated.identifier: saturated})
    envelopes = sample_target(
        admitted(target(routes.MCDS_U, companions=[NTR], copula=PAIR_COPULA), inputs=inputs), SEED
    )
    assert {e.outcome for e in envelopes} == {CONDITIONAL_DRAW_REFUSED}
    assert all(e.companion_values == {NTR: NOT_DRAWN} and math.isfinite(e.target_values[RAIN]) for e in envelopes)


def _irregular_inputs():
    """A registered evaluator whose gradient is zero, so the level set is flat and refused."""
    name = "flat_evaluator"
    regular_exceedance.register(
        regular_exceedance.Evaluator(
            name=name,
            admits=lambda artifact, subset: True,
            error_bound=0.0,
            evaluate=lambda artifact, subset, kind, u: (1.0 - u[0] * u[1], np.zeros(2)),
        )
    )
    return name


def test_a_level_that_is_not_regular_refuses_every_attempt_as_placement_refused_and_keeps_every_identity():
    """The identities are allocated before the placement draw, so a refusal leaves them as a regular run's are."""
    raw = target(routes.MCDS_OR, realizations=3, companions=[VOLUME], copula=DESIGN_COPULA)
    inputs = design_inputs()
    regular = sample_target(admitted(raw, inputs=inputs), SEED)
    name = _irregular_inputs()
    try:
        parsed = config([raw])
        refused = sample_target(admit_target(parsed.targets[0], inputs, evaluator=name), SEED)
    finally:
        regular_exceedance.unregister(name)
    assert {e.outcome for e in refused} == {PLACEMENT_REFUSED}
    assert all(
        e.target_values == {RAIN: NOT_PLACED, NTR: NOT_PLACED} and e.companion_values == {VOLUME: NOT_DRAWN}
        for e in refused
    )
    assert [e.design_event_id for e in refused] == [e.design_event_id for e in regular]
    assert all("flat or singular" in e.reason for e in refused)


def test_an_envelope_is_reproduced_byte_for_byte_by_a_rerun_with_the_recorded_seed():
    """T-7: the same design and seed give the same bytes, and another seed does not."""
    raw = target(routes.MCDS_OR, companions=[VOLUME], copula=DESIGN_COPULA, realizations=4)
    inputs = design_inputs(copulas={DESIGN_COPULA: design_triple()})
    (first,) = _run([raw], inputs=inputs).values()
    (again,) = _run([raw], inputs=inputs).values()
    (other,) = _run([raw], seed=SEED + 1, inputs=inputs).values()
    assert _serialised(first) == _serialised(again)
    assert _serialised(first) != _serialised(other)


def test_adding_a_target_ahead_or_permuting_the_order_leaves_a_targets_envelopes_byte_identical():
    """T-7: target A's hand-off envelopes do not depend on the targets beside it or on the order they run in."""
    a = target(routes.MCDS_OR, realizations=3)
    b = target(routes.MCDS_AND, return_period=20.0, realizations=3)
    c = target(routes.MCDS_U, return_period=100.0, companions=[NTR], copula=PAIR_COPULA, realizations=3)
    alone = _run([a])
    key = config([a]).targets[0].target_id
    for order in ([b, a], [a, b], [c, b, a], [a, c, b], [b, c, a]):
        assert _serialised(_run(order)[key]) == _serialised(alone[key])


def test_each_attempt_is_placed_on_its_own_keyed_placement_stream():
    """The placement of attempt `i` is the law run on the `placement` substream of `i`, whatever ran before it."""
    prepared = admitted(target(routes.MCDS_OR, realizations=4))
    level = resolve_target_level(prepared)
    level_set, refusal = solve_target_level_set(prepared, level)
    assert refusal is None
    law = routes.PLACEMENT_LAWS.get(prepared.target.placement.value)
    envelopes = sample_target(prepared, SEED)
    for index in (3, 0, 2, 1):
        generator, _ = substream(SEED, prepared.target, sampling_config.PLACEMENT_SUBSTREAM, index)
        expected = law.place(level_set, generator)
        assert tuple(envelopes[index].coordinates[name] for name in (RAIN, NTR)) == expected.u
        assert envelopes[index].solver["residual"] == expected.residual


def test_a_joint_envelope_records_the_residual_and_the_realised_return_period_and_publishes_every_route():
    """Each joint attempt is on the level set to the solver tolerance, returns `T` through the forward function, and names its routes."""
    envelopes = sample_target(admitted(target(routes.MCDS_OR, realizations=5)), SEED)
    p_star = conversions.inverse(conversions.POISSON_ANNUAL, 50.0, RATE)
    slack = abs(conversions.forward(conversions.POISSON_ANNUAL, p_star + 1e-10, RATE) - 50.0)
    for envelope in envelopes:
        assert abs(envelope.solver["residual"]) <= 1e-10
        assert abs(envelope.solver["realised_return_period"] - 50.0) <= slack * 1.01
        assert envelope.return_period == 50.0 and envelope.labels is None and envelope.formulation == routes.MCDS_OR
        assert envelope.routes == {
            routes.FORMULATION: routes.MCDS_OR,
            routes.TARGET_DEFINITION: routes.FITTED_LEVEL,
            routes.PLACEMENT_LAW: routes.CONDITIONAL_THIN_BAND,
            routes.COORDINATE_SCOPE: routes.ATTAINED_ROLES,
            routes.TEMPORAL_STRUCTURE: routes.CONVENTIONAL_SHAPES,
            routes.OCCURRENCE_CONVERSION: conversions.POISSON_ANNUAL,
            routes.RETURN_PERIOD_SCALE: routes.ANNUAL_EXCEEDANCE,
        }


def test_a_componentwise_envelope_carries_marginal_labels_and_no_joint_return_period_and_draws_no_placement():
    """Every attempt of a component-wise target is the same marginal vector, labelled per statistic, with no solver record."""
    raw = target(
        routes.MCDS_AND, target_definition=routes.COMPONENTWISE_MARGINAL_LEVELS, occurrence_record=None, copula=None
    )
    prepared = admitted(raw)
    envelopes = sample_target(prepared, SEED)
    for envelope in envelopes:
        assert envelope.return_period is None and set(envelope.labels) == {RAIN, NTR}
        assert envelope.target_values == {name: prepared.margins[name].annual_inverse(50.0) for name in (RAIN, NTR)}
        assert envelope.solver == {"residual": None, "iterations": None, "realised_return_period": None}
        assert envelope.routes[routes.PLACEMENT_LAW] is None and envelope.routes[routes.OCCURRENCE_CONVERSION] is None


def test_the_timing_route_changes_no_placement_or_companion_variate_and_only_the_timing_inputs():
    """T-14: a target under `conventional_shapes` and under `timing_copula` has identical magnitudes and distinct timing inputs."""
    inputs = design_inputs(
        copulas={DESIGN_COPULA: design_triple(), TIMING_COPULA: design_inputs().copulas[TIMING_COPULA]}
    )
    base = target(routes.MCDS_OR, companions=[VOLUME], copula=DESIGN_COPULA, realizations=4)
    timed = {**base, "temporal_structure": routes.TIMING_COPULA, "timing_copula_identifier": TIMING_COPULA}
    plain_envelopes, timed_envelopes = (list(group) for group in _run([base, timed], inputs=inputs).values())
    for plain, with_timing in zip(plain_envelopes, timed_envelopes, strict=True):
        assert _magnitudes(plain) == _magnitudes(with_timing)
        assert plain.design_event_id != with_timing.design_event_id and plain.target_id != with_timing.target_id
        assert plain.timing["timing_copula_identifier"] is None and plain.timing["substream_key"] is None
        assert with_timing.timing["timing_copula_identifier"] == TIMING_COPULA
        key = with_timing.timing["substream_key"]
        assert (
            key["substream"] == "timing"
            and key["target_id"] == with_timing.target_id
            and key["rule"] == sampling_config.RULE_NAME
        )


def test_a_timing_draw_between_two_attempts_leaves_the_second_attempts_placement_unchanged():
    """T-14: with a seeded witness of two attempts and one interleaved timing draw, attempt two's placement is the same."""
    prepared = admitted(
        target(
            routes.MCDS_OR,
            realizations=2,
            temporal_structure=routes.TIMING_COPULA,
            timing_copula_identifier=TIMING_COPULA,
        )
    )
    baseline = sample_target(prepared, SEED)
    interleaved_draw = substream(SEED, prepared.target, sampling_config.TIMING_SUBSTREAM, 0)[0].random(3)
    again = sample_target(prepared, SEED)
    assert interleaved_draw.shape == (3,)
    assert _serialised(again) == _serialised(baseline)
    placement_stream = substream(SEED, prepared.target, sampling_config.PLACEMENT_SUBSTREAM, 1)[0]
    timing_stream = substream(SEED, prepared.target, sampling_config.TIMING_SUBSTREAM, 1)[0]
    before = placement_stream.bit_generator.state
    timing_stream.random(5)
    assert placement_stream.bit_generator.state == before


def test_the_envelope_carries_no_timing_value_no_attainability_result_and_no_synthesis_outcome():
    """The hand-off holds identity, values, outcome and timing inputs only; ledger, synthesis and interval fields join later."""
    (envelope,) = sample_target(admitted(target(routes.MCDS_OR, realizations=1)), SEED)
    assert set(envelope.to_dict()) == {
        "design_event_id", "target_id", "attempt_index", "magnitude_key", "formulation", "outcome", "reason",
        "target_values", "companion_values", "coordinates", "routes", "return_period", "labels", "solver", "timing",
    }  # fmt: skip
    assert set(envelope.timing) == {"temporal_structure", "timing_copula_identifier", "substream_key"}
    payload = envelope.serialize()
    assert payload.endswith(b"\n") and json.loads(payload) == json.loads(json.dumps(envelope.to_dict()))


def test_the_identity_of_an_attempt_is_derived_from_the_target_and_the_index_alone():
    """The identity does not depend on placement, the companion draw or the seed."""
    prepared = admitted(target(routes.MCDS_OR, realizations=3))
    for seed in (SEED, SEED + 5):
        envelopes = sample_target(prepared, seed)
        assert [e.design_event_id for e in envelopes] == [design_event_id(prepared.target, i) for i in range(3)]
        assert [e.attempt_index for e in envelopes] == [0, 1, 2]


def test_a_target_selecting_the_modal_product_alone_draws_no_attempt():
    """`most_likely_design_storm` alone has no realizations, so no envelope is emitted for it."""
    raw = target(routes.MCDS_OR, design_products=[routes.MOST_LIKELY_DESIGN_STORM], realizations=0)
    assert sample_target(admitted(raw), SEED) == ()


def test_the_occurrence_scale_is_the_records_rate_for_a_rate_conversion():
    """The joint level reads the record's event rate: a record at twice the rate places on a smaller `p*`."""
    fast = design_inputs(
        occurrence_records={OCCURRENCE: replace(design_inputs().occurrence_records[OCCURRENCE], rate=2 * RATE)}
    )
    slow = resolve_target_level(admitted(target(routes.MCDS_OR)))
    quick = resolve_target_level(admitted(target(routes.MCDS_OR), inputs=fast))
    assert quick.p_star == pytest.approx(slow.p_star / 2.0, rel=1e-12)
