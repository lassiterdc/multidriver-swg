"""Tests of the outcome types: what they refuse at construction and how a consumer tells absent from a typed failure."""

from __future__ import annotations

import dataclasses
import math

import pytest

from multidriver_swg.timeseries_synthesis.outcomes import (
    DonorSequence,
    DonorUnitOutcome,
    LagDraw,
    OutcomeError,
    TideFailure,
    TideOffset,
    ensure_outcome,
    is_absent,
)


def _lag(**overrides):
    fields = {
        "value": 1.5,
        "method": "fitted_lag_draw",
        "lag_key": "coast",
        "sample_identity": "sample-1",
        "fit_identifier": "fit-1",
    }
    fields.update(overrides)
    return LagDraw(**fields)


def test_a_typed_failure_is_never_read_as_absent():
    assert is_absent(None)
    assert not is_absent(TideFailure(rejected_offsets=(3, 9)))
    assert not is_absent(TideOffset(start_offset=0))


def test_outcomes_are_frozen_and_equal_by_value():
    offset = TideOffset(start_offset=12)
    with pytest.raises(dataclasses.FrozenInstanceError):
        offset.start_offset = 13
    assert TideOffset(start_offset=12) == offset
    assert DonorSequence((DonorUnitOutcome("a", 1),)) == DonorSequence([DonorUnitOutcome("a", 1)])


@pytest.mark.parametrize("attempt", [0, -1, 1.5, True, "1"])
def test_donor_attempt_index_is_a_positive_integer(attempt):
    with pytest.raises(OutcomeError) as caught:
        DonorUnitOutcome("a", attempt)
    assert (caught.value.decision, caught.value.field) == ("donor", "attempt_index")


@pytest.mark.parametrize("unit", ["", True, None, 1.5])
def test_donor_unit_identity_is_text_or_an_integer(unit):
    with pytest.raises(OutcomeError) as caught:
        DonorUnitOutcome(unit, 1)
    assert caught.value.field == "unit"


def test_donor_sequence_holds_donor_unit_outcomes_in_order():
    with pytest.raises(OutcomeError):
        DonorSequence(())
    with pytest.raises(OutcomeError):
        DonorSequence(("a",))
    sequence = DonorSequence([DonorUnitOutcome("b", 1), DonorUnitOutcome("a", 2)])
    assert [u.unit for u in sequence.units] == ["b", "a"]


@pytest.mark.parametrize("offset", [math.nan, math.inf, True, "3"])
def test_tide_offset_is_a_finite_number(offset):
    with pytest.raises(OutcomeError):
        TideOffset(offset)


def test_tide_failure_states_exhaustion_and_finite_rejected_offsets():
    assert TideFailure((1, 2.5)).exhausted is True
    with pytest.raises(OutcomeError) as caught:
        TideFailure((1,), exhausted=False)
    assert caught.value.field == "exhausted"
    with pytest.raises(OutcomeError):
        TideFailure((math.nan,))


def test_a_fitted_draw_names_its_fit_and_an_empirical_draw_names_none():
    assert _lag().fit_identifier == "fit-1"
    assert _lag(method="empirical_lag_draw", fit_identifier=None).fit_identifier is None
    with pytest.raises(OutcomeError) as caught:
        _lag(fit_identifier=None)
    assert caught.value.field == "fit_identifier"
    with pytest.raises(OutcomeError) as caught:
        _lag(method="empirical_lag_draw")
    assert caught.value.field == "fit_identifier"


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("value", math.nan),
        ("value", math.inf),
        ("method", "configured_lag"),
        ("lag_key", ""),
        ("lag_key", ()),
        ("lag_key", ("a", " ")),
        ("sample_identity", ""),
    ],
)
def test_a_lag_draw_refuses_a_malformed_field(field, value):
    with pytest.raises(OutcomeError) as caught:
        _lag(**{field: value})
    assert caught.value.field == field


def test_ensure_outcome_accepts_absent_and_accepted_types_and_refuses_others():
    ensure_outcome(None, "tide", TideOffset)
    ensure_outcome(TideOffset(1), "tide", TideOffset)
    ensure_outcome(TideFailure((1,)), "tide", (TideOffset, TideFailure))
    with pytest.raises(OutcomeError) as caught:
        ensure_outcome(TideFailure((1,)), "tide", TideOffset)
    assert (caught.value.decision, caught.value.field) == ("tide", "outcome")
    with pytest.raises(OutcomeError):
        ensure_outcome(4, "donor", DonorSequence)
