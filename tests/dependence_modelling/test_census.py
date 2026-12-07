"""Tests of the census of the events a fit leaves out, on the fixtures of the fit input.

`rain` holds 14 events, of which `rain-05` misses `duration` and `rain-10` misses `intensity`; `surge` holds 10 events,
of which `surge-07` misses `surge_volume`; one event of a class that is not fitted sits at the end of the event set.
"""

from __future__ import annotations

import dataclasses
import json
from pathlib import Path

import numpy as np
import pytest
from scipy import stats

from multidriver_swg.dependence_modelling.census import (
    NON_IGNORABILITY_SENTENCE,
    CensusError,
    build_census,
    census_record,
    read_event_set,
    write_census,
)
from multidriver_swg.dependence_modelling.fit_input import read_fit_input
from multidriver_swg.run_configuration import DependenceSelection, FitIdentifier, FitSetting

FIXTURES = Path(__file__).parent / "fixtures"
SETTING = FitSetting("aic", "mle", "tau", False)


def _load(name):
    return json.loads((FIXTURES / name).read_text(encoding="utf-8"))


def _fit_inputs(tmp_path, copula=None):
    vocabulary = _load("modelled_statistics.json")
    copula_path = tmp_path / "copula_input.json"
    copula_path.write_text(json.dumps(copula if copula is not None else _load("copula_input.json")), encoding="utf-8")
    selection = [
        DependenceSelection(name, tuple(FitIdentifier(name, s, "gamma", ("identity",)) for s in statistics), SETTING)
        for name, statistics in vocabulary.items()
    ]
    return read_fit_input(FIXTURES / "accepted_marginals.json", copula_path, vocabulary, selection)


def _event_set(tmp_path, events=None):
    path = tmp_path / "event_set.json"
    path.write_text(json.dumps({"events": events if events is not None else _load("event_set.json")["events"]}))
    return path


def _census(tmp_path, events=None, copula=None):
    inputs = _fit_inputs(tmp_path, copula)
    return build_census(_event_set(tmp_path, events), inputs), inputs


def test_each_class_publishes_its_events_its_fitted_count_and_their_ratio(tmp_path):
    census, _ = _census(tmp_path)
    assert (census["rain"].n_events, census["rain"].n_fitted) == (14, 12)
    assert (census["surge"].n_events, census["surge"].n_fitted) == (10, 9)
    assert census["rain"].variance_inflation_factor == pytest.approx(14 / 12)
    assert census["surge"].variance_inflation_factor == pytest.approx(10 / 9)
    assert set(census) == {"rain", "surge"}  # the class that is not fitted has no census


def test_the_incomplete_events_are_counted_by_the_statistic_they_lack(tmp_path):
    census, _ = _census(tmp_path)
    assert census["rain"].incomplete_per_statistic == {"volume": 0, "intensity": 1, "duration": 1}
    assert census["surge"].incomplete_per_statistic == {"surge_peak": 0, "surge_volume": 1}


def test_a_statistic_is_compared_with_the_exact_ks_test_of_the_incomplete_events_against_the_complete_ones(tmp_path):
    census, _ = _census(tmp_path)
    events = [e for e in _load("event_set.json")["events"] if e["class"] == "rain"]
    for statistic, n_incomplete in (("volume", 2), ("intensity", 1), ("duration", 1)):
        outside = [e["statistics"][statistic] for e in events if e["id"] in ("rain-05", "rain-10")]
        outside = [v for v in outside if v is not None]
        inside = [e["statistics"][statistic] for e in events if e["id"] not in ("rain-05", "rain-10")]
        expected = stats.ks_2samp(outside, inside, method="exact")
        comparison = census["rain"].comparisons[statistic]
        assert comparison.n_incomplete == n_incomplete == len(outside)
        assert comparison.n_complete == len(inside) == 12
        assert comparison.ks_distance == pytest.approx(expected.statistic)
        assert comparison.p_value == pytest.approx(expected.pvalue)
        assert 0 < comparison.ks_distance <= 1 and 0 < comparison.p_value <= 1


def test_a_statistic_no_incomplete_event_observed_has_no_comparison(tmp_path):
    census, _ = _census(tmp_path)
    assert set(census["surge"].comparisons) == {"surge_peak"}  # the one incomplete surge event lacks the volume
    assert census["surge"].comparisons["surge_peak"].n_incomplete == 1


def test_a_statistic_listed_as_null_not_a_number_or_left_out_is_missing_alike(tmp_path):
    events = _load("event_set.json")["events"]
    by_id = {e["id"]: e for e in events}
    by_id["rain-01"]["statistics"]["volume"] = None
    by_id["rain-02"]["statistics"]["volume"] = float("nan")
    del by_id["rain-03"]["statistics"]["volume"]
    census, _ = _census(tmp_path, events=events, copula=_without(tmp_path, "rain", {"rain-01", "rain-02", "rain-03"}))
    assert census["rain"].n_fitted == 9
    assert census["rain"].incomplete_per_statistic["volume"] == 3


def _without(tmp_path, event_class, dropped):
    """The copula input with the rows of the dropped events of the class removed, and the count with them."""
    copula = _load("copula_input.json")
    entry = copula["classes"][event_class]
    keep = [i for i, name in enumerate(entry["events"]) if name not in dropped]
    entry["events"] = [entry["events"][i] for i in keep]
    entry["rows"] = [entry["rows"][i] for i in keep]
    entry["count"] = len(keep)
    return copula


def test_the_record_carries_the_ratio_the_counts_the_comparisons_and_the_non_ignorability_sentence(tmp_path):
    census, _ = _census(tmp_path)
    record = census_record(census)
    assert record["non_ignorability"] == NON_IGNORABILITY_SENTENCE
    assert "does not establish that the missing values are ignorable" in NON_IGNORABILITY_SENTENCE
    rain = record["classes"]["rain"]
    assert rain["n_events"] == 14 and rain["n_fitted"] == 12
    assert rain["variance_inflation_factor"] == pytest.approx(14 / 12)
    assert rain["incomplete_per_statistic"] == {"volume": 0, "intensity": 1, "duration": 1}
    assert set(rain["comparisons"]["volume"]) == {"ks_distance", "p_value", "n_incomplete", "n_complete"}
    json.dumps(record)  # plain JSON values only


def test_writing_the_census_gives_the_same_bytes_for_the_same_input(tmp_path):
    census, inputs = _census(tmp_path)
    first, second = tmp_path / "first.json", tmp_path / "second.json"
    write_census(first, census, inputs)
    write_census(second, census, inputs)
    assert first.read_bytes() == second.read_bytes()
    assert first.read_text().endswith("\n")
    assert json.loads(first.read_text())["classes"]["surge"]["n_fitted"] == 9


def test_writing_refuses_a_count_fitted_that_is_not_the_number_of_rows_of_the_table(tmp_path):
    census, inputs = _census(tmp_path)
    census["rain"] = dataclasses.replace(census["rain"], n_fitted=13)
    target = tmp_path / "census.json"
    with pytest.raises(
        CensusError, match=r"class 'rain': the census counts 13 events fitted and the table has 12 rows"
    ):
        write_census(target, census, inputs)
    assert not target.exists()


def test_writing_refuses_a_census_and_fit_inputs_of_different_classes(tmp_path):
    census, inputs = _census(tmp_path)
    with pytest.raises(CensusError, match="they are the same classes"):
        write_census(tmp_path / "census.json", {"rain": census["rain"]}, inputs)


def test_a_table_cut_from_other_events_or_in_another_order_is_refused(tmp_path):
    copula = _load("copula_input.json")
    copula["classes"]["rain"]["events"][0], copula["classes"]["rain"]["events"][1] = (
        copula["classes"]["rain"]["events"][1],
        copula["classes"]["rain"]["events"][0],
    )
    with pytest.raises(CensusError, match=r"class 'rain': the copula input's 12 rows are not the 12 complete events"):
        _census(tmp_path, copula=copula)


def test_a_table_that_keeps_an_incomplete_event_is_refused_because_the_fit_is_on_complete_events(tmp_path):
    events = _load("event_set.json")["events"]
    next(e for e in events if e["id"] == "rain-02")["statistics"]["volume"] = None
    with pytest.raises(CensusError, match="not the 11 complete events"):
        _census(tmp_path, events=events)


def test_a_class_with_no_complete_event_is_refused_with_its_count(tmp_path):
    events = [e for e in _load("event_set.json")["events"] if e["class"] != "surge"]
    events += [
        {"id": f"surge-{i}", "class": "surge", "statistics": {"surge_peak": 1.0, "surge_volume": None}}
        for i in range(3)
    ]
    with pytest.raises(CensusError, match="class 'surge': the event set holds 3 events and none is complete"):
        _census(tmp_path, events=events)


def test_the_event_set_is_read_in_file_order_with_missing_values_as_none(tmp_path):
    events = read_event_set(_event_set(tmp_path))
    assert [e.identifier for e in events][:2] == ["rain-01", "rain-02"]
    assert events[-1].event_class == "other"
    by_id = {e.identifier: e for e in events}
    assert by_id["rain-05"].values["duration"] is None and by_id["rain-05"].values["volume"] is not None


@pytest.mark.parametrize(
    "item, message",
    [
        ({"id": "a", "class": "rain"}, "'id', 'class' and 'statistics'"),
        ({"id": "", "class": "rain", "statistics": {}}, "names no id and class"),
        ({"id": "a", "class": "rain", "statistics": {"volume": "high"}}, "neither a number nor null"),
        ({"id": "a", "class": "rain", "statistics": {"volume": float("inf")}}, "not finite"),
        ({"id": "rain-01", "class": "rain", "statistics": {}}, "more than once"),
    ],
)
def test_a_malformed_event_is_refused_with_the_reason_named(tmp_path, item, message):
    events = _load("event_set.json")["events"] + [item]
    with pytest.raises(CensusError, match=message):
        read_event_set(_event_set(tmp_path, events))


def test_a_file_that_is_not_an_event_list_is_refused(tmp_path):
    path = tmp_path / "event_set.json"
    path.write_text("{}", encoding="utf-8")
    with pytest.raises(CensusError, match="holds no 'events' list"):
        read_event_set(path)
    path.write_text("nope", encoding="utf-8")
    with pytest.raises(CensusError, match="cannot be read as JSON"):
        read_event_set(path)


def test_the_census_changes_neither_the_event_set_nor_the_fit_table(tmp_path):
    census, inputs = _census(tmp_path)
    before = {name: value.table.copy() for name, value in inputs.items()}
    path = _event_set(tmp_path)
    raw = path.read_bytes()
    build_census(path, inputs)
    assert path.read_bytes() == raw
    for name, table in before.items():
        np.testing.assert_array_equal(inputs[name].table, table)
