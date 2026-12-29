"""Tests of the simulated-side labels and the commensurability evidence: their writers, their readers and the agreement.

The observed events below are labelled and carry vectors the simulated-side criteria type as their labels, and the
simulated slots hold one event that reaches neither threshold and one that reaches both. The agreement is the matrix
and the intervals over the observed events alone; the failure fraction is the share of the simulated events typed
`none`, published apart from the agreement.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import cast

import pandas as pd
import pytest

from multidriver_swg.combined_event_identification import (
    NONE,
    AnyOf,
    CommensurabilityResult,
    DurationCriteria,
    EventType,
    EventVectors,
    ObservedEvent,
    Pair,
    SimulatedLabelsError,
    StatisticKey,
    commensurability_test,
    read_commensurability,
    read_simulated_labels,
    simulated_typing,
    write_commensurability,
    write_simulated_labels,
)
from multidriver_swg.combined_event_identification.event_set import (
    EventSetDocument,
    read_event_set,
    write_event_set,
)
from tests.combined_event_identification.test_configuration import _configuration, _read

RAIN_PEAK = StatisticKey("peak")
SURGE_PEAK = StatisticKey("peak")
RAIN_CRITERION = AnyOf((Pair(RAIN_PEAK, 10.0, "configured"),))
SURGE_CRITERION = AnyOf((Pair(SURGE_PEAK, 2.0, "configured"),))
UNMODELLED = {"rain": DurationCriteria(RAIN_CRITERION), "surge": DurationCriteria(SURGE_CRITERION)}

RAIN_HIT = {RAIN_PEAK: 12.0}
RAIN_MISS = {RAIN_PEAK: 1.0}
SURGE_HIT = {SURGE_PEAK: 3.0}
SURGE_MISS = {SURGE_PEAK: 0.5}

NEITHER = EventVectors(RAIN_MISS, SURGE_MISS)
BOTH = EventVectors(RAIN_HIT, SURGE_HIT)
RAIN_ONLY = EventVectors(RAIN_HIT, SURGE_MISS)
SURGE_ONLY = EventVectors(RAIN_MISS, SURGE_HIT)


def _observed() -> list[ObservedEvent]:
    """One event of each observed class, whose vectors the simulated-side criteria type as its label."""
    return [
        ObservedEvent("rain-1", EventType.RAIN, EventVectors(RAIN_HIT, SURGE_MISS)),
        ObservedEvent("surge-1", EventType.SURGE, EventVectors(RAIN_MISS, SURGE_HIT)),
        ObservedEvent("combined-1", EventType.COMBINED, EventVectors(RAIN_HIT, SURGE_HIT)),
    ]


def _run(simulated: tuple[EventVectors, ...] = ()) -> CommensurabilityResult:
    """The commensurability test over the observed events and the simulated vectors `simulated`."""
    return commensurability_test(
        _observed(),
        list(simulated),
        rain_criterion=RAIN_CRITERION,
        surge_criterion=SURGE_CRITERION,
        unmodelled=UNMODELLED,
        configuration=_read(_configuration()),
    )


def _label(vectors: EventVectors) -> str:
    """The published label word of one simulated vector: its event type, or `none` when neither criterion selects it."""
    typing = simulated_typing(
        vectors.rain, vectors.surge, rain_criterion=RAIN_CRITERION, surge_criterion=SURGE_CRITERION
    )
    return NONE if typing.label is None else typing.label.value


def _agreement(result: CommensurabilityResult) -> tuple[dict[str, dict[str, int]], dict[str, object]]:
    """The matrix's counts and the intervals of `result`, the agreement the evidence publishes."""
    matrix = {
        str(row): {str(column): int(result.matrix.loc[row, column]) for column in result.matrix.columns}
        for row in result.matrix.index
    }
    intervals = {
        member.value: None
        if interval is None
        else {
            "successes": int(interval.successes),
            "trials": int(interval.trials),
            "proportion": float(interval.proportion),
            "lower": float(interval.lower),
            "upper": float(interval.upper),
        }
        for member, interval in result.intervals.items()
    }
    return matrix, intervals


def test_the_labels_of_slots_reaching_neither_and_both_are_none_and_combined(tmp_path: Path) -> None:
    """The slot that reaches neither threshold is `none`; the slot that reaches both is `combined`."""
    slots = {"rain_0_1": NEITHER, "rain_0_2": BOTH}
    labels = {key: _label(vectors) for key, vectors in slots.items()}
    assert labels == {"rain_0_1": "none", "rain_0_2": "combined"}

    path = tmp_path / "simulated_labels.json"
    write_simulated_labels(labels, path)
    assert read_simulated_labels(path) == labels
    assert json.loads(path.read_text(encoding="utf-8")) == {"labels": labels}


def test_the_none_event_counts_in_the_failure_fraction_and_the_agreement_equals_the_event_set(tmp_path: Path) -> None:
    """With one event of two typed none, the failure fraction is one half and the agreement is the event set's.

    The event set is published before any simulated event exists, so its agreement is the test over the observed
    events alone; the evidence written after simulation carries the same agreement, unchanged when the simulated
    events change, and the failure fraction beside it.
    """
    observed_only = _run()
    event_set_section = {
        "matrix": {
            str(row): {
                str(column): int(observed_only.matrix.loc[row, column]) for column in observed_only.matrix.columns
            }
            for row in observed_only.matrix.index
        },
        "intervals": _agreement(observed_only)[1],
        "criterion_failure_fraction": None,
        "unmodelled_duration_count": observed_only.unmodelled_duration_count,
        "undefined_entry_count": observed_only.undefined_entry_count,
        "interval_route": observed_only.interval_route,
        "confidence_level": observed_only.confidence_level,
        "unmodelled_count_route": observed_only.unmodelled_count_route,
    }
    event_set_path = tmp_path / "event_set.json"
    write_event_set(event_set_path, EventSetDocument(events=(), commensurability=event_set_section))
    event_set = read_event_set(event_set_path)

    simulated = (NEITHER, BOTH)
    result = _run(simulated)
    assert result.criterion_failure_fraction == pytest.approx(0.5)

    evidence_path = tmp_path / "commensurability.json"
    write_commensurability(result, evidence_path)
    loaded = read_commensurability(evidence_path)
    assert loaded.criterion_failure_fraction == pytest.approx(0.5)
    matrix, intervals = _agreement(loaded)
    assert matrix == event_set.commensurability["matrix"]
    assert intervals == event_set.commensurability["intervals"]

    # The agreement reads no simulated event: changing the simulated population changes the fraction, never the matrix
    # or the intervals.
    changed = _run((RAIN_ONLY, SURGE_ONLY, NEITHER))
    assert changed.criterion_failure_fraction == pytest.approx(1 / 3)
    assert _agreement(changed) == _agreement(loaded)


def test_the_labels_reader_accepts_the_list_and_bare_forms_and_refuses_a_duplicate_slot(tmp_path: Path) -> None:
    """A list of label objects and a bare mapping read; a repeated slot key and a repeated object key are refused."""
    path = tmp_path / "simulated_labels.json"
    listed = [{"slot_key": "rain_0_1", "event_class": "none"}, {"slot_key": "rain_0_2", "event_class": "combined"}]
    path.write_text(json.dumps(listed), encoding="utf-8")
    assert read_simulated_labels(path) == {"rain_0_1": "none", "rain_0_2": "combined"}
    path.write_text(json.dumps([*listed, listed[0]]), encoding="utf-8")
    with pytest.raises(SimulatedLabelsError, match="repeats the label for slot key 'rain_0_1'"):
        read_simulated_labels(path)
    path.write_text(json.dumps({"rain_0_1": "rain"}), encoding="utf-8")
    assert read_simulated_labels(path) == {"rain_0_1": "rain"}
    path.write_text('{"labels": {"rain_0_1": "rain", "rain_0_1": "none"}}', encoding="utf-8")
    with pytest.raises(SimulatedLabelsError, match="repeats the JSON object key 'rain_0_1'"):
        read_simulated_labels(path)


def test_a_label_outside_the_four_words_is_refused_naming_its_slot_and_word(tmp_path: Path) -> None:
    path = tmp_path / "simulated_labels.json"
    path.write_text(json.dumps({"labels": {"rain_0_1": "hail"}}), encoding="utf-8")
    with pytest.raises(SimulatedLabelsError, match=r"rain_0_1.*hail"):
        read_simulated_labels(path)
    with pytest.raises(SimulatedLabelsError, match=r"rain_0_1.*hail"):
        write_simulated_labels({"rain_0_1": "hail"}, path)


@pytest.mark.parametrize(
    ("damage", "expected"),
    [
        ({"matrix": None}, "matrix"),
        ({"intervals": {}}, "intervals"),
        ({"criterion_failure_fraction": 1.5}, "criterion_failure_fraction"),
        ({"unmodelled_duration_count": -1}, "unmodelled_duration_count"),
        ({"interval_route": ""}, "interval_route"),
        ({"unknown_field": 1}, "unknown_field"),
    ],
)
def test_a_malformed_evidence_file_is_refused_naming_its_field(
    tmp_path: Path, damage: dict[str, object], expected: str
) -> None:
    path = tmp_path / "commensurability.json"
    write_commensurability(_run((NEITHER, BOTH)), path)
    document = json.loads(path.read_text(encoding="utf-8"))
    document.update(damage)
    path.write_text(json.dumps(document), encoding="utf-8")
    with pytest.raises(SimulatedLabelsError, match=expected):
        read_commensurability(path)


def test_an_interval_disagreeing_with_its_matrix_row_is_refused_naming_the_class(tmp_path: Path) -> None:
    """The interval counts and the matrix diagonal are one fact, so a file where they disagree is refused."""
    path = tmp_path / "commensurability.json"
    write_commensurability(_run((NEITHER, BOTH)), path)
    document = json.loads(path.read_text(encoding="utf-8"))
    document["intervals"]["combined"]["trials"] = 9
    path.write_text(json.dumps(document), encoding="utf-8")
    with pytest.raises(SimulatedLabelsError, match=r"intervals\.combined"):
        read_commensurability(path)


def test_the_evidence_round_trips_equal_what_was_written(tmp_path: Path) -> None:
    """Every field of the commensurability result survives its writer and reader."""
    result = _run((NEITHER, BOTH))
    path = tmp_path / "commensurability.json"
    write_commensurability(result, path)
    loaded = read_commensurability(path)
    pd.testing.assert_frame_equal(loaded.matrix, result.matrix)
    assert _agreement(loaded) == _agreement(result)
    assert loaded.unmodelled_duration_count == result.unmodelled_duration_count
    assert loaded.undefined_entry_count == result.undefined_entry_count
    assert loaded.interval_route == result.interval_route
    assert loaded.confidence_level == result.confidence_level
    assert loaded.unmodelled_count_route == result.unmodelled_count_route
    with pytest.raises(SimulatedLabelsError, match="CommensurabilityResult"):
        write_commensurability(cast(CommensurabilityResult, {"matrix": {}}), path)
