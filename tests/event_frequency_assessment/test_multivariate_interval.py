"""Tests of the multivariate record-year bootstrap interval (DR-2, DR-3): same-seed reproducibility, per-label stream
independence (T-7), invalid and unsupported replicates, and the supported-share threshold."""

from __future__ import annotations

import json
from dataclasses import replace

import numpy as np
import pandas as pd
import pytest
import pyvinecopulib as pv
from scipy.stats import norm, rankdata

from multidriver_swg import dependence_modelling
from multidriver_swg.dependence_modelling import JointModelArtifact
from multidriver_swg.dependence_modelling.adapter import MarginalMap
from multidriver_swg.dependence_modelling.fit import FitError
from multidriver_swg.dependence_modelling.query import UNRESOLVED_PRECISION
from multidriver_swg.event_frequency_assessment import multivariate
from multidriver_swg.event_frequency_assessment.multivariate import (
    MultivariateError,
    multivariate_labels,
    record_year_bootstrap,
    record_year_refits,
    target_interval,
)
from multidriver_swg.event_occurrence_modelling.occurrence_record import OccurrenceRecord
from multidriver_swg.run_configuration import FitSetting
from multidriver_swg.run_configuration.seed_propagation import seed_keyring

STATISTICS = ("a", "b", "c")
YEARS = 30
PER_YEAR = 3
POINTS = 2000
REPLICATES = 8
REPLICATE_POINTS = 500
BOOTSTRAP = 6
FIT_SETTING = FitSetting("loglik", "mle", "tau", False)
PAIR_ONLY = {"a": True, "b": True, "c": False}
CHEAP = {"joint_query_points": 100, "joint_query_replicate_points": 100}


def _entry() -> dict:
    return {
        "family": "norm",
        "chain": ["identity"],
        "parameters": [0.0, 1.0],
        "chain_constants": {},
        "bound": None,
        "m_out": 0.0,
    }


DOCUMENT = {"classes": {"rain": {"accepted": {name: _entry() for name in STATISTICS}}}}


def _observed_events() -> list[dict]:
    rng = np.random.default_rng(3)
    cov = np.array([[1.0, 0.6, 0.3], [0.6, 1.0, 0.5], [0.3, 0.5, 1.0]])
    values = rng.multivariate_normal(np.zeros(3), cov, size=YEARS * PER_YEAR)
    return [
        {
            "event": f"obs{index:03d}",
            "year": index // PER_YEAR,
            "event_class": "rain",
            "statistics": dict(zip(STATISTICS, map(float, row), strict=True)),
        }
        for index, row in enumerate(values)
    ]


OBSERVED = _observed_events()


def _record() -> OccurrenceRecord:
    counts = pd.DataFrame({"rain": [PER_YEAR] * YEARS, "surge": [0] * YEARS, "compound": [0] * YEARS})
    counts["any"] = counts[["rain", "surge", "compound"]].sum(axis=1)
    return OccurrenceRecord("observed", counts, YEARS)


def _keyring():
    return seed_keyring(11, "event_frequency_labelling", {})


@pytest.fixture(scope="module")
def artifact() -> JointModelArtifact:
    rows = np.array([[event["statistics"][name] for name in STATISTICS] for event in OBSERVED])
    table = np.column_stack([rankdata(column) / (len(column) + 1) for column in rows.T])
    vine = pv.Vinecop.from_data(table, controls=pv.FitControlsVinecop(num_threads=1))
    return JointModelArtifact(
        event_class="rain",
        statistics=STATISTICS,
        fit_setting={},
        fit_controls={},
        fit_threads=1,
        model=json.loads(vine.to_json()),
    )


def _labels(artifact, events, *, share=0.5, members=None, **kwargs):
    maps = {name: MarginalMap(name, norm.ppf, norm.cdf, (-np.inf, np.inf), "increasing") for name in STATISTICS}
    arguments = {
        "rate": float(PER_YEAR),
        "event_rate_years": YEARS,
        "joint_query_points": POINTS,
        "joint_query_replicates": REPLICATES,
        "joint_query_replicate_points": REPLICATE_POINTS,
        "multivariate_bootstrap_replicates": BOOTSTRAP,
        "min_valid_replicate_share": share,
        "accepted_marginals": DOCUMENT,
        "fit_events": OBSERVED,
        "record": _record(),
        "fit_setting": FIT_SETTING,
        "copula_input_route": "rank",
        "keyring": _keyring(),
        "members": members,
    }
    arguments.update(kwargs)
    return multivariate_labels(artifact, maps, dict.fromkeys(STATISTICS, 0.0), events=events, **arguments)


def _refits(artifact, events, **kwargs):
    return record_year_refits(
        artifact, DOCUMENT, events, _record(), FIT_SETTING, "rank", replicates=BOOTSTRAP, keyring=_keyring(), **kwargs
    )


def _by_label(table) -> dict[tuple[str, str, str], tuple]:
    return {
        (row["event"], row["statistic_subset"], row["kind"]): (
            row["return_period"],
            row["interval_lower"],
            row["interval_upper"],
        )
        for row in table.rows
    }


def test_a_rerun_with_the_same_seed_reproduces_every_interval_exactly(artifact) -> None:
    first = _labels(artifact, OBSERVED[:2])
    second = _labels(artifact, OBSERVED[:2])

    assert first.rows == second.rows
    bounded = [row for row in first.rows if row["interval_lower"] is not None]
    assert bounded and all(row["interval_lower"] <= row["interval_upper"] for row in bounded)


def test_adding_a_subset_or_reordering_events_leaves_another_labels_interval_unchanged(artifact) -> None:
    pair_only = _by_label(_labels(artifact, OBSERVED[:2], members=PAIR_ONLY))
    with_triples = _by_label(_labels(artifact, OBSERVED[:2]))
    reordered = _by_label(_labels(artifact, list(reversed(OBSERVED[:2]))))

    shared = [key for key in pair_only if key in with_triples]
    assert len(with_triples) > len(pair_only) and shared
    assert all(pair_only[key] == with_triples[key] for key in shared)
    assert reordered == with_triples


def test_adding_an_event_leaves_another_labels_interval_unchanged(artifact) -> None:
    alone = _by_label(_labels(artifact, OBSERVED[:1], members=PAIR_ONLY))
    together = _by_label(_labels(artifact, OBSERVED[:5], members=PAIR_ONLY))

    first_event = [key for key in alone if key[0] == OBSERVED[0]["event"]]
    assert first_event and all(alone[key] == together[key] for key in first_event)


def test_a_replicate_whose_vine_refit_raises_fit_error_counts_invalid(artifact, monkeypatch) -> None:
    calls = {"count": 0}
    real = dependence_modelling.refit

    def alternating(*args, **kwargs):
        calls["count"] += 1
        if calls["count"] % 2 == 0:
            raise FitError("forced")
        return real(*args, **kwargs)

    monkeypatch.setattr(dependence_modelling, "refit", alternating)
    refits = _refits(artifact, OBSERVED)

    assert [replicate.valid for replicate in refits] == [True, False] * (BOOTSTRAP // 2)
    assert all("forced" in (replicate.reason or "") for replicate in refits if not replicate.valid)
    assert all(replicate.event_rate == pytest.approx(PER_YEAR) for replicate in refits)


def test_a_replicate_with_fewer_than_the_minimum_events_is_invalid(artifact) -> None:
    refits = _refits(artifact, OBSERVED[:1])

    invalid = [replicate for replicate in refits if not replicate.valid]
    assert invalid and all(replicate.reason for replicate in invalid)
    assert any("fewer than" in replicate.reason for replicate in invalid)


def test_the_replicate_draws_come_from_the_class_stream_whatever_the_event_order(artifact) -> None:
    first, second = _refits(artifact, OBSERVED), _refits(artifact, list(reversed(OBSERVED)))

    assert [r.event_rate for r in first] == [r.event_rate for r in second]
    assert [r.artifact.model for r in first] == [r.artifact.model for r in second]


def test_an_unresolved_replicate_query_is_unsupported_for_its_label_only(artifact, monkeypatch) -> None:
    real = multivariate.exceedance
    state = {"call": 0}

    def with_one_unresolved(*args, **kwargs):
        result = real(*args, **kwargs)
        state["call"] += 1
        # the first event's call 1 is the point query, calls 2-7 are the six replicates: replicate 3's AND query is unresolved
        if state["call"] == 4:
            return replace(result, joint_and=replace(result.joint_and, status=UNRESOLVED_PRECISION))
        return result

    monkeypatch.setattr(multivariate, "exceedance", with_one_unresolved)
    first = OBSERVED[0]["event"]
    kept_table = _labels(artifact, OBSERVED, members=PAIR_ONLY, share=0.8, **CHEAP)
    state["call"] = 0
    dropped_table = _labels(artifact, OBSERVED, members=PAIR_ONLY, share=0.9, **CHEAP)
    kept = {r["kind"]: r for r in kept_table.rows if r["event"] == first}
    dropped = {r["kind"]: r for r in dropped_table.rows if r["event"] == first}

    # AND is supported in 5 of 6 replicates (0.833): kept at 0.8, withheld at 0.9, with its point period kept
    assert kept["AND"]["interval_lower"] is not None
    assert dropped["AND"]["interval_lower"] is None and dropped["AND"]["interval_upper"] is None
    assert dropped["AND"]["return_period"] == kept["AND"]["return_period"]
    # OR is supported in all 6 replicates and keeps its interval at both thresholds
    assert dropped["OR"]["interval_lower"] is not None


def test_eight_supported_replicates_of_nine_at_threshold_nine_tenths_give_no_interval() -> None:
    periods = [10.0 + index for index in range(8)] + [None]

    assert record_year_bootstrap(periods, drawn=9, min_valid_share=0.9) == (None, None)
    lower, upper = record_year_bootstrap(periods, drawn=9, min_valid_share=0.8)
    assert lower is not None and upper is not None and lower <= upper
    with pytest.raises(MultivariateError):
        record_year_bootstrap(periods, drawn=9, min_valid_share=0.0)


def test_the_target_interval_picks_the_closest_event_per_subset_kind_and_target_with_its_interval() -> None:
    subset = '["a","b"]'
    rows = [
        {
            "event": "e1",
            "statistic_subset": subset,
            "kind": "AND",
            "return_period": 8.0,
            "interval_lower": 5.0,
            "interval_upper": 12.0,
        },
        {
            "event": "e2",
            "statistic_subset": subset,
            "kind": "AND",
            "return_period": 21.0,
            "interval_lower": None,
            "interval_upper": None,
        },
        {
            "event": "e3",
            "statistic_subset": subset,
            "kind": "AND",
            "return_period": 100.0,
            "interval_lower": 60.0,
            "interval_upper": 190.0,
        },
    ]

    chosen = {entry["target_return_period"]: entry for entry in target_interval(rows, [10.0, 25.0, 1000.0])}

    assert chosen[10.0]["event"] == "e1" and chosen[10.0]["interval_lower"] == 5.0
    assert chosen[25.0]["event"] == "e2" and chosen[25.0]["interval_lower"] is None
    assert chosen[1000.0]["event"] == "e3" and chosen[1000.0]["interval_upper"] == 190.0
