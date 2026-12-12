"""The design-storm composition's decision names are selectable from a run configuration; an unknown name is still refused."""

from __future__ import annotations

import pytest

from multidriver_swg.run_configuration.main_configuration import (
    MainConfigurationError,
    TimeseriesSynthesisConfiguration,
    TimeseriesSynthesisDecisionConfiguration,
    _timeseries_synthesis_value,
)

_NEW_DECISIONS = ("pattern_resampling", "huff_derivation", "surge_shape_derivation", "surge_source")


@pytest.mark.parametrize("decision", _NEW_DECISIONS)
def test_a_configuration_naming_a_new_decision_is_accepted(decision: str) -> None:
    """Property: a `[timeseries_synthesis]` table naming a design-storm decision loads and keeps its route.

    Class: a decision name the run configuration's closed set omits.
    Why it is required: a real Configuration could not select the route of a decision the system registers.
    What kills it: leaving the closed set at its earlier members.
    Second correct implementation: deriving the closed set from the system's registered decisions.
    """
    table = {decision: {"route": "some_route", "parameters": {}}}
    loaded = _timeseries_synthesis_value(table)
    assert [(entry.decision, entry.route) for entry in loaded.decisions] == [(decision, "some_route")]
    assert TimeseriesSynthesisConfiguration(
        decisions=(TimeseriesSynthesisDecisionConfiguration(decision, "some_route"),)
    ).to_document() == {decision: {"route": "some_route", "parameters": {}}}


def test_an_unknown_decision_name_is_still_refused() -> None:
    """Property: a decision name outside the closed set is refused, in the table and in a hand-built entry.

    Class: widening the set into acceptance of any name.
    Why it is required: a sub-table naming no decision configures nothing a rule reads.
    What kills it: dropping the closed-name check when the set grew.
    Second correct implementation: a check against the registered decisions.
    """
    with pytest.raises(MainConfigurationError):
        _timeseries_synthesis_value({"not_a_decision": {"route": "some_route", "parameters": {}}})
    with pytest.raises(MainConfigurationError):
        TimeseriesSynthesisDecisionConfiguration("not_a_decision", "some_route")
