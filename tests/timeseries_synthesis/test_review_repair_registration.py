"""Probes of the replay driver's rebuild registration and of the parameter-table value type.

The driver module is executed afresh against an empty registration table, so each probe sees exactly what loading the
module registers, whatever other test modules have already imported or registered.
"""

from __future__ import annotations

import ast
import importlib.util
import sys
from pathlib import Path
from types import ModuleType

import pytest

from multidriver_swg.run_configuration.main_configuration import (
    MainConfigurationError,
    TimeseriesSynthesisDecisionConfiguration,
)
from multidriver_swg.timeseries_synthesis import forms, replay, replay_driver

_DONOR_PAIRS = {(forms.SAMPLED_COMPONENTS, "stochastic"), (forms.LEGACY_COMPONENTS, "legacy")}


def _driver_module(name: str, monkeypatch: pytest.MonkeyPatch) -> ModuleType:
    """Execute the driver's source as a separate module, visible in `sys.modules` only for the test."""
    spec = importlib.util.spec_from_file_location(name, Path(replay_driver.__file__))
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    monkeypatch.setitem(sys.modules, name, module)
    spec.loader.exec_module(module)
    return module


def _load_driver_afresh(monkeypatch: pytest.MonkeyPatch) -> ModuleType:
    """Execute the driver's source against an empty registration table."""
    monkeypatch.setattr(replay, "_HANDLERS", {})
    return _driver_module("_replay_driver_probe", monkeypatch)


def test_loading_the_driver_registers_exactly_the_two_donor_pairs(monkeypatch: pytest.MonkeyPatch) -> None:
    """Property: loading the module adds a handler for the sampled stochastic pair and the legacy pair, and for no other pair.

    Class: a registration that skips a donor pair, claims a pair a catalog entry owns, or registers by form alone.
    Why it is required: a donor token's replay looks its handler up by form and arm, and the entry pairs belong to another module.
    What kills it: looping over every arm of the sampled form, or dropping either registration.
    Second correct implementation: the two calls made inside a helper the module runs at load.
    """
    _load_driver_afresh(monkeypatch)

    assert set(replay._HANDLERS) == _DONOR_PAIRS


def test_both_donor_pairs_hand_the_unit_and_the_recorded_outcomes_to_compose(monkeypatch: pytest.MonkeyPatch) -> None:
    """Property: the handler of each donor pair returns what `compose` returns for the unit and the recorded outcomes, and uses nothing else.

    Class: a handler that drops the outcomes, passes the gate input in their place, or differs between the two pairs.
    Why it is required: replay draws nothing, so the composed result must come from the outcomes the token recorded.
    What kills it: calling compose with the unit alone, or returning the unit.
    Second correct implementation: a handler per pair, each delegating the same way.
    """
    _load_driver_afresh(monkeypatch)
    seen: list[tuple[object, object]] = []

    def compose(unit: object, outcomes: object) -> str:
        seen.append((unit, outcomes))
        return "composed"

    for form, arm in sorted(_DONOR_PAIRS):
        handler = replay.rebuild_handler(form, arm)
        assert handler("the-unit", "the-gate-input", compose, "the-outcomes") == "composed"

    assert seen == [("the-unit", "the-outcomes")] * 2


def test_a_second_load_of_the_driver_is_refused_and_keeps_the_first_handlers(monkeypatch: pytest.MonkeyPatch) -> None:
    """Property: registering a donor pair twice is refused rather than silently replacing the first handler.

    Class: a registration made tolerant of repeats to survive a re-import.
    Why it is required: two handlers for one pair would make the replay of a token depend on import order.
    What kills it: overwriting the table entry on a repeat.
    Second correct implementation: the refusal raised from a guard inside the driver; the same pair named.
    """
    _load_driver_afresh(monkeypatch)
    first = {pair: replay.rebuild_handler(*pair) for pair in _DONOR_PAIRS}
    with pytest.raises(replay.ReplayError, match="already registered"):
        _driver_module("_replay_driver_probe_again", monkeypatch)

    assert {pair: replay.rebuild_handler(*pair) for pair in _DONOR_PAIRS} == first


def test_every_registration_in_the_driver_passes_its_form_and_arm_without_unpacking() -> None:
    """Property: each `register_rebuild` call in the driver passes three plain arguments, so a reader of the source sees the pair registered.

    Class: a starred registration over a tuple of pairs, which hides the pair from a reader and from a source census.
    Why it is required: the package's census counts the arguments of every registration call and a starred call counts as one.
    What kills it: `register_rebuild(*pair, handler)`.
    Second correct implementation: a `for` loop over the pairs passing `form` and `arm` as two names.
    """
    tree = ast.parse(Path(replay_driver.__file__).read_text())
    calls = [
        node
        for node in ast.walk(tree)
        if isinstance(node, ast.Call)
        and getattr(node.func, "id", getattr(node.func, "attr", None)) == "register_rebuild"
    ]

    assert calls
    for call in calls:
        assert len(call.args) == 3 and not call.keywords, call.lineno
        assert not any(isinstance(argument, ast.Starred) for argument in call.args), call.lineno


@pytest.mark.parametrize(
    ("parameters", "admitted"),
    [
        pytest.param({"a": {"b": 1, "c": "x", "d": 1.5, "e": True}}, True, id="table-of-scalars"),
        pytest.param({"a": {}}, True, id="empty-table"),
        pytest.param({"a": {"b": {"c": 1}}}, False, id="table-in-table"),
        pytest.param({"a": {"b": None}}, False, id="table-with-null"),
        pytest.param({"a": {"b": [1]}}, False, id="table-with-list"),
        pytest.param({"a": {"b": float("nan")}}, False, id="table-with-nan"),
        pytest.param({"a": {"": 1}}, False, id="table-with-empty-name"),
    ],
)
def test_a_decision_parameter_may_be_a_table_of_scalars_and_nothing_deeper(
    parameters: dict[str, object], admitted: bool
) -> None:
    """Property: a parameter whose value is a table is admitted when every entry is a named scalar and refused for any other entry.

    Class: tables holding a table, a null, a list, a non-finite number or an unnamed entry.
    Why it is required: the older reader tests were rewritten to the table-valued parameter, so the line between admitted and refused moved to the depth of the table.
    What kills it: refusing every table, or admitting any entry the record could not write back.
    Second correct implementation: validation in the loader as well as the value type; the same outcomes.
    """
    if admitted:
        entry = TimeseriesSynthesisDecisionConfiguration("donor", "x", parameters)  # type: ignore[arg-type]
        assert dict(entry.parameters["a"]) == parameters["a"]  # type: ignore[arg-type]
    else:
        with pytest.raises(MainConfigurationError):
            TimeseriesSynthesisDecisionConfiguration("donor", "x", parameters)  # type: ignore[arg-type]
