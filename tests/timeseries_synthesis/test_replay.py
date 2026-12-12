"""Tests of the replay registration point: one handler per form, looked up by form name.

The forms and handlers below are invented; the expected refusals come from the design (a second handler for one form is
refused, an unregistered form is refused naming it), not from the module's own strings.
"""

from __future__ import annotations

import pytest

from multidriver_swg.timeseries_synthesis import replay
from multidriver_swg.timeseries_synthesis.replay import ReplayError, rebuild_handler, register_rebuild


@pytest.fixture(autouse=True)
def _empty_table(monkeypatch: pytest.MonkeyPatch) -> None:
    """Give every test its own empty form-to-handler table so registrations never leak between tests."""
    monkeypatch.setattr(replay, "_HANDLERS", {})


def _handler_a() -> str:
    return "a"


def _handler_b() -> str:
    return "b"


def test_registered_handler_is_returned_for_its_form_only() -> None:
    register_rebuild("form_a", _handler_a)
    register_rebuild("form_b", _handler_b)

    assert rebuild_handler("form_a") is _handler_a
    assert rebuild_handler("form_b") is _handler_b


def test_second_handler_for_one_form_is_refused_naming_it_and_first_is_kept() -> None:
    register_rebuild("form_a", _handler_a)

    with pytest.raises(ReplayError, match="form_a") as excinfo:
        register_rebuild("form_a", _handler_b)

    assert excinfo.value.form == "form_a"
    assert rebuild_handler("form_a") is _handler_a


def test_registering_the_same_handler_twice_is_also_refused() -> None:
    register_rebuild("form_a", _handler_a)

    with pytest.raises(ReplayError, match="form_a"):
        register_rebuild("form_a", _handler_a)


def test_unregistered_form_is_refused_naming_it() -> None:
    register_rebuild("form_a", _handler_a)

    with pytest.raises(ReplayError, match="form_missing") as excinfo:
        rebuild_handler("form_missing")

    assert excinfo.value.form == "form_missing"


def test_refused_registration_does_not_register_the_form_it_collided_on_with_another() -> None:
    register_rebuild("form_a", _handler_a)
    with pytest.raises(ReplayError):
        register_rebuild("form_a", _handler_b)

    with pytest.raises(ReplayError, match="form_b"):
        rebuild_handler("form_b")
