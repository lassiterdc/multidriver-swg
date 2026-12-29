"""Reviewer checks of the `dependence_modelling` row body on a design that names a copula."""

from __future__ import annotations

import json
from pathlib import Path

from multidriver_swg.dependence_modelling.artifact import read as read_artifact
from multidriver_swg.event_occurrence_modelling.observed_occurrence import ALL_EVENTS
from multidriver_swg.workflow.graph import GRAPH
from multidriver_swg.workflow.rule_bodies import STUB_BODY, body_for
from tests.workflow.bodies.test_dependence_modelling import EVENT_SET, RULE, _context, _prepare


def test_a_copula_fitted_on_one_class_is_not_stamped_as_drawn_from_every_event(tmp_path: Path) -> None:
    """`all_events` names a population drawn from every event of the event set (`observed_occurrence.ALL_EVENTS`).

    A `rain` copula is fitted on the rain events alone, and the design sampler's mixed-population refusal trusts
    the stamp when it pairs the copula with an occurrence record.
    """
    classes = {event["class"] for event in json.loads(EVENT_SET.read_text(encoding="utf-8"))["events"]}
    assert classes > {"rain"}
    joint, census = _prepare(tmp_path)
    joint.parent.mkdir(parents=True, exist_ok=True)
    copula = joint.parent / "rain.json"

    body_for(RULE).run(_context(tmp_path, (joint, census, copula)))

    assert read_artifact(copula).population != ALL_EVENTS


def test_the_computed_rows_of_the_system_record_one_implementation() -> None:
    """`end_of_run` refuses a system whose rows record different implementations, so every full run would stop there."""
    names = {
        body_for(rule.name).implementation
        for rule in GRAPH
        if rule.system == "dependence-modelling" and body_for(rule.name) is not STUB_BODY
    }
    assert len(names) == 1, names
