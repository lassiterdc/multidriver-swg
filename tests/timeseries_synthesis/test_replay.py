"""Tests of the replay registration point: one handler per `(form, arm)` pair, looked up by form and arm.

The forms, arms and handlers below are invented; the expected refusals come from the design (a second handler for one
pair is refused, an unregistered pair is refused naming the form and the arm), not from the module's own strings.
"""

from __future__ import annotations

import pytest

from multidriver_swg.timeseries_synthesis import replay
from multidriver_swg.timeseries_synthesis.replay import ReplayError, rebuild_handler, register_rebuild


@pytest.fixture(autouse=True)
def _empty_table(monkeypatch: pytest.MonkeyPatch) -> None:
    """Give every test its own empty pair-to-handler table so registrations never leak between tests."""
    monkeypatch.setattr(replay, "_HANDLERS", {})


def _handler_a() -> str:
    return "a"


def _handler_b() -> str:
    return "b"


def test_registered_handler_is_returned_for_its_pair_only() -> None:
    register_rebuild("form_a", "arm_1", _handler_a)
    register_rebuild("form_b", "arm_1", _handler_b)

    assert rebuild_handler("form_a", "arm_1") is _handler_a
    assert rebuild_handler("form_b", "arm_1") is _handler_b


def test_one_form_registers_a_separate_handler_for_each_arm_with_no_collision() -> None:
    """A stochastic donor token and a conventional pattern token of one form reach separate handlers (G1 Q7)."""
    register_rebuild("sampled", "stochastic", _handler_a)
    register_rebuild("sampled", "conventional_rainfall_target", _handler_b)

    assert rebuild_handler("sampled", "stochastic") is _handler_a
    assert rebuild_handler("sampled", "conventional_rainfall_target") is _handler_b


def test_second_handler_for_one_pair_is_refused_naming_form_and_arm_and_first_is_kept() -> None:
    register_rebuild("form_a", "arm_1", _handler_a)

    with pytest.raises(ReplayError, match=r"form_a.*arm_1") as excinfo:
        register_rebuild("form_a", "arm_1", _handler_b)

    assert (excinfo.value.form, excinfo.value.arm) == ("form_a", "arm_1")
    assert rebuild_handler("form_a", "arm_1") is _handler_a


def test_registering_the_same_handler_twice_for_one_pair_is_also_refused() -> None:
    register_rebuild("form_a", "arm_1", _handler_a)

    with pytest.raises(ReplayError, match=r"form_a.*arm_1"):
        register_rebuild("form_a", "arm_1", _handler_a)


def test_unregistered_pair_is_refused_naming_form_and_arm() -> None:
    register_rebuild("form_a", "arm_1", _handler_a)

    with pytest.raises(ReplayError, match=r"form_a.*arm_2") as excinfo:
        rebuild_handler("form_a", "arm_2")

    assert (excinfo.value.form, excinfo.value.arm) == ("form_a", "arm_2")
    with pytest.raises(ReplayError, match=r"form_missing"):
        rebuild_handler("form_missing", "arm_1")


def test_refused_registration_does_not_register_the_pair_it_collided_on_with_another() -> None:
    register_rebuild("form_a", "arm_1", _handler_a)
    with pytest.raises(ReplayError):
        register_rebuild("form_a", "arm_1", _handler_b)

    with pytest.raises(ReplayError, match=r"form_b"):
        rebuild_handler("form_b", "arm_1")
