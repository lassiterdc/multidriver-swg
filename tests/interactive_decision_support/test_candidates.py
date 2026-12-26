"""The candidate readers: one per judgement row, each reading its evidence record in the form the producer states."""

from __future__ import annotations

import json
from collections.abc import Mapping
from pathlib import Path

import numpy as np
import pytest

from multidriver_swg.combined_event_identification.statistics import StatisticKey
from multidriver_swg.interactive_decision_support.candidates import (
    CANDIDATE_READERS,
    CandidateError,
    Domain,
    number_text,
    read_candidates,
)
from multidriver_swg.interactive_decision_support.judgements import JUDGEMENTS
from multidriver_swg.observed_record_assembly.pooling_licence import (
    StatisticComparison,
    compare_two_samples,
    compose_licence,
)

RAIN_1 = "rain:radar:2020-01-01T00:00:00"
BAD = "rain:radar:x:2020-01-01T00:00:00"
MEASURE = {"missing_steps": 0, "span_steps": 24, "fraction": 0.0}


def _row(key: str):
    return next(row for row in JUDGEMENTS if row.key == key)


def written_licence(*statistics: tuple[str, str]) -> dict[str, object]:
    """The licence `compose_licence` writes when two products disagree on each `(variable, statistic text)`."""
    compared = [
        StatisticComparison(
            variable,
            StatisticKey.parse(text),
            ("first", "second"),
            compare_two_samples(
                np.arange(20.0),
                np.arange(20.0) + 50.0,
                n_bootstrap=2,
                n_per_sample=10,
                alpha=0.05,
                rng=np.random.default_rng(0),
            ),
        )
        for variable, text in statistics
    ]
    return compose_licence(compared, [])


def _records(tmp_path: Path, **documents: object) -> Mapping[str, Path]:
    """Write each document as `{name}.json` and return the record-name-to-file mapping the readers take."""
    records: dict[str, Path] = {}
    for name, document in documents.items():
        path = tmp_path / f"{name}.json"
        path.write_text(json.dumps(document), encoding="utf-8")
        records[f"{name}.json"] = path
    return records


def test_every_judgement_row_has_exactly_one_reader() -> None:
    assert set(CANDIDATE_READERS) == {row.key for row in JUDGEMENTS}
    assert CANDIDATE_READERS


def test_a_threshold_is_a_candidate_whichever_source_lists_it_and_however_it_is_spelled(tmp_path: Path) -> None:
    sweep = {
        "rain": {
            "radar": [{"threshold": 10, "events": 5, "events_per_year": 2.5}],
            "gauge": [{"threshold": 12.5, "events": 4, "events_per_year": 2.0}],
        },
        "surge": {"buoy": [{"threshold": 3.5, "events": 2, "events_per_year": 1.0}]},
    }

    domains = read_candidates(_row("thresholds"), _records(tmp_path, threshold_sweep=sweep))

    assert set(domains) == {("rain",), ("surge",)}
    rain = domains[("rain",)]
    assert [rain.refusal(text) for text in ("10", "10.0", "1e1", "12.5")] == [None] * 4
    assert rain.refusal("3.5") is not None
    assert "not a number" in rain.refusal("high")
    assert domains[("surge",)].refusal("3.5") is None


def test_number_text_spells_one_number_one_way() -> None:
    assert number_text("10") == number_text("10.0") == number_text("1e1") == "10"
    assert number_text("0.1") == "0.1"
    with pytest.raises(ValueError, match="finite"):
        number_text("nan")


def test_a_threshold_sweep_whose_row_holds_no_number_is_refused_naming_the_record_and_the_key(tmp_path: Path) -> None:
    sweep = {"rain": {"radar": [{"threshold": "ten"}]}}

    with pytest.raises(CandidateError, match=r"threshold_sweep\.json.*rain\.radar\[0\]\.threshold"):
        read_candidates(_row("thresholds"), _records(tmp_path, threshold_sweep=sweep))


def test_an_absent_evidence_record_is_refused_naming_it(tmp_path: Path) -> None:
    with pytest.raises(CandidateError, match=r"'threshold_sweep\.json'.*absent"):
        read_candidates(_row("thresholds"), {})
    with pytest.raises(CandidateError, match="absent"):
        read_candidates(_row("thresholds"), {"threshold_sweep.json": tmp_path / "missing.json"})


def test_the_exclusion_offers_the_identifiers_the_owners_grammar_accepts_and_any_percent_in_range(
    tmp_path: Path,
) -> None:
    document = {"events": [], "missing_data": {"selections": {"rain": {RAIN_1: MEASURE, BAD: MEASURE}}}}

    domains = read_candidates(_row("exclusion"), _records(tmp_path, event_set=document))

    domain = domains[("run",)]
    assert domain.refusal(RAIN_1) is None
    assert BAD in (domain.refusal(BAD) or "")
    assert [domain.refusal(text) for text in ("0", "17.125", "100")] == [None] * 3
    assert "[0, 100]" in domain.refusal("101")
    assert "[0, 100]" in domain.refusal("-0.5")
    assert domain.refusal("nan") is not None


def test_an_event_set_published_without_selections_is_refused_naming_the_field(tmp_path: Path) -> None:
    with pytest.raises(CandidateError, match="missing_data.selections"):
        read_candidates(_row("exclusion"), _records(tmp_path, event_set={"events": [], "missing_data": {"events": {}}}))


def test_statistics_are_offered_per_event_class_and_a_class_with_none_offers_none(tmp_path: Path) -> None:
    evidence = {"classes": {"rain": {"statistics": ["a", "b"]}, "surge": {"statistics": []}}}

    domains = read_candidates(_row("statistics"), _records(tmp_path, statistic_evidence=evidence))

    assert domains[("rain",)].members == {"a", "b"}
    assert domains[("surge",)].members == frozenset()


def test_pooling_offers_both_decisions_for_each_statistic_the_licence_requires(tmp_path: Path) -> None:
    licence = {"required_entries": ["compound.rainfall_depth", "rain.rainfall_depth", "compound.surge_height"]}

    domains = read_candidates(_row("pooling"), _records(tmp_path, licence=licence, licence_pairs={}))

    assert set(domains) == {("rainfall_depth",), ("surge_height",)}
    assert domains[("surge_height",)].members == {"pool", "do-not-pool"}


def test_pooling_reads_the_licence_the_licence_rule_writes(tmp_path: Path) -> None:
    licence = written_licence(("rain", "trailing_mean@24h"), ("surge", "peak"))

    domains = read_candidates(_row("pooling"), _records(tmp_path, licence=licence, licence_pairs={}))

    assert set(domains) == {("rain_trailing_mean_24h",), ("surge_peak",)}
    assert domains[("surge_peak",)].members == {"pool", "do-not-pool"}


def test_a_licence_its_reader_refuses_is_refused_naming_the_record(tmp_path: Path) -> None:
    with pytest.raises(CandidateError, match=r"licence\.json"):
        read_candidates(_row("pooling"), _records(tmp_path, licence={"other": []}, licence_pairs={}))


def test_marginals_offer_every_statistics_fits_and_lag_supports_only_the_declared_lag_statistics(
    tmp_path: Path,
) -> None:
    def fits(identifier: str) -> dict:
        return {"candidates": [{"fit_identifier": identifier}]}

    depth, lag = "rain.depth.gamma.identity", "rain.lag.norm.identity"
    marginals = {
        "classes": {
            "rain": {"statistics": {"depth": fits(depth), "lag": fits(lag)}},
            "surge": {"statistics": {"lag": fits("surge.lag.norm.identity")}},
        }
    }
    event_set = {"events": [], "lag_declarations": {"rain": {"lag": {"units": "h"}}}}
    records = _records(tmp_path, candidate_marginals=marginals, event_set=event_set)

    every = read_candidates(_row("marginals"), records)
    assert set(every) == {("rain", "depth"), ("rain", "lag"), ("surge", "lag")}
    assert every[("rain", "depth")].members == {depth}
    lags = read_candidates(_row("lag-supports"), records)
    assert set(lags) == {("rain", "lag")}
    assert lags[("rain", "lag")].members == {lag}


def test_an_event_set_with_no_lag_declaration_offers_no_lag_support(tmp_path: Path) -> None:
    marginals = {"classes": {"rain": {"statistics": {"lag": {"candidates": [{"fit_identifier": "x"}]}}}}}
    records = _records(tmp_path, candidate_marginals=marginals, event_set={"events": []})

    assert read_candidates(_row("lag-supports"), records) == {}


def test_dependence_offers_the_setting_keys_of_the_classs_diagnostic_records(tmp_path: Path) -> None:
    setting = "aic|mle|tau|truncation=false|conditioning="

    domains = read_candidates(
        _row("dependence"), _records(tmp_path, dependence_diagnostics={"compound": [{"key": setting}]})
    )

    assert domains[("compound",)].members == {setting}


def test_frequency_offers_a_family_and_names_the_method_only_where_more_than_one_fits_the_statistic(
    tmp_path: Path,
) -> None:
    fits = {
        "fits": [
            {"statistic": "trailing_mean@24h", "method": "annual-maxima", "family": "gumbel_r"},
            {"statistic": "trailing_mean@12h", "method": "annual-maxima", "family": "genextreme"},
            {"statistic": "trailing_mean@12h", "method": "peaks-over-threshold", "family": "genpareto"},
            {"statistic": "peak", "method": "annual-maxima", "family": "gumbel_r"},
        ]
    }

    domains = read_candidates(_row("frequency"), _records(tmp_path, exceedance_fits=fits))

    assert domains[("trailing_mean", "24h")].members == {"gumbel_r"}
    assert domains[("trailing_mean", "12h")].members == {"annual-maxima:genextreme", "peaks-over-threshold:genpareto"}
    assert len(domains) == 2


def test_a_domain_refuses_what_it_does_not_hold_and_numbers_only_where_it_has_an_interval() -> None:
    plain = Domain(frozenset({"a"}))

    assert plain.refusal("a") is None
    assert "no candidate" in plain.refusal("5")
