"""Findings against the missing-data measure, the identifier and the exclusions, each stated as a test that fails today.

A test here fails until the behaviour it names holds. The shared two-event material is computed once per module.
"""

from __future__ import annotations

from types import SimpleNamespace

import pandas as pd
import pytest

from multidriver_swg.combined_event_identification import (
    Event,
    ExclusionRecord,
    MissingDataReport,
    MissingMeasure,
    Pair,
    Selection,
    SelectionResult,
    StatisticKey,
    apply_exclusions,
    event_identifier,
    event_statistics,
    read_configuration,
)
from multidriver_swg.combined_event_identification.pairing import COMBINATION_RULES
from tests.combined_event_identification.test_configuration import COMMENSURABILITY_ROUTES, COMMENSURABILITY_TABLE

START = pd.Timestamp("2020-01-01T00:00")
HOUR = pd.Timedelta(hours=1)
DAY = pd.Timedelta(hours=24)


def _configuration(**exclusions: object):
    """A complete configuration of both variables whose `exclusions` table is `exclusions`."""
    variable = {
        "separation": "12h",
        "inactive_level": 0.0,
        "long_event": {"treatment": "none"},
        "missing_step": "inactive",
    }
    document: dict[str, object] = {"rain": dict(variable), "surge": dict(variable)}
    if exclusions:
        document["exclusions"] = exclusions
    return read_configuration(
        {"combination": {"rule": "time_step_overlap"}, "commensurability": COMMENSURABILITY_TABLE, **document},
        rain_methods={},
        surge_methods={},
        combination_rules=COMBINATION_RULES,
        **COMMENSURABILITY_ROUTES,
    )


@pytest.fixture(scope="module")
def material() -> SimpleNamespace:
    """A one-event and a two-event selection over a gap-free hourly record, built once for the module."""
    series = pd.Series(1.0, index=pd.date_range(START - 5 * HOUR, periods=2 * 24 + 10, freq=HOUR))
    first = Event(START, START + 6 * HOUR)
    second = Event(START + DAY, START + DAY + 6 * HOUR)
    first_id = event_identifier("rain", "radar", first.start)
    second_id = event_identifier("rain", "radar", second.start)
    single = event_statistics(series, (first,), (HOUR,), variable="rain", aggregation="mean")
    both = event_statistics(series, (first, second), (HOUR,), variable="rain", aggregation="mean")
    result = SelectionResult(
        method="single_duration",
        parameters=None,
        separation=12 * HOUR,
        events=((first_id, first.start, first.end), (second_id, second.start, second.end)),
        statistics=both,
        criterion=Pair(StatisticKey("window_depth", HOUR), 1.0, "configured"),
    )
    return SimpleNamespace(
        single=single,
        first_event=(first_id, first.start, first.end),
        result=result,
        first_id=first_id,
        second_id=second_id,
    )


def test_an_event_whose_percent_missing_equals_the_threshold_is_kept(material):
    """A threshold is the largest percentage a kept event may hold, so an event exactly at it is never excluded."""
    for span in (10, 20, 50, 100, 200, 300):
        for missing in range(span + 1):
            if (100 * missing) % span:
                continue
            threshold = 100 * missing // span
            kept, record = apply_exclusions(
                (material.first_event,),
                {material.first_id: MissingMeasure(missing, span)},
                material.single,
                _configuration(percent_missing=threshold),
                "rain",
                "radar",
            )
            assert kept == (material.first_id,), f"{missing} of {span} steps is {threshold} percent, not above it"
            assert len(record) == 0


def test_a_selection_refuses_a_result_event_that_is_neither_kept_nor_excluded(material):
    """Every event of the result is either kept or excluded, so a kept set that drops one no exclusion removed is refused."""
    measures = {material.first_id: MissingMeasure(0, 10), material.second_id: MissingMeasure(0, 10)}

    with pytest.raises(ValueError, match="neither kept nor excluded"):
        Selection(
            result=material.result,
            kept=(),
            report=MissingDataReport(measures=measures, exclusions=ExclusionRecord(records={})),
        )


def test_a_selection_refuses_an_exclusion_of_an_event_its_result_does_not_state(material):
    """The exclusions a report holds are removals of events of the result, so a record naming a foreign event is refused."""
    foreign = event_identifier("rain", "gauge", START)
    measures = {material.first_id: MissingMeasure(0, 10), material.second_id: MissingMeasure(0, 10)}
    _, record = apply_exclusions(
        (material.first_event,),
        {material.first_id: MissingMeasure(1, 10)},
        material.single,
        _configuration(percent_missing=5),
        "rain",
        "radar",
    )
    assert record.excluded() == (material.first_id,)
    renamed = ExclusionRecord(records={foreign: record.records[material.first_id]})

    with pytest.raises(ValueError, match="names no event of the result"):
        Selection(
            result=material.result,
            kept=(material.first_id, material.second_id),
            report=MissingDataReport(measures=measures, exclusions=renamed),
        )


def test_an_event_at_a_decimal_threshold_is_kept(material):
    """A threshold written as a decimal is the number its writer meant, so an event at exactly that percentage is kept."""
    for threshold, missing, span in ((10.1, 101, 1000), (0.7, 7, 1000), (2.3, 23, 1000), (4.35, 87, 2000)):
        kept, record = apply_exclusions(
            (material.first_event,),
            {material.first_id: MissingMeasure(missing, span)},
            material.single,
            _configuration(percent_missing=threshold),
            "rain",
            "radar",
        )
        assert kept == (material.first_id,), f"{missing} of {span} steps is {threshold} percent, not above it"
        assert len(record) == 0
