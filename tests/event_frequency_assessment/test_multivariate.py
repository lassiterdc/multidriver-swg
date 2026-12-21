"""Tests of the multivariate return-period function: the accepted marginal maps, the subsets, the annualised AND/OR
rows, the T-14 order, the unresolved-count policy, the query streams, the refusals and the planned draw work."""

from __future__ import annotations

import json
import math
from types import SimpleNamespace

import numpy as np
import pandas as pd
import pytest
import pyvinecopulib as pv
from scipy.stats import norm, rankdata

from multidriver_swg.dependence_modelling import JointModelArtifact
from multidriver_swg.dependence_modelling.adapter import MarginalMap
from multidriver_swg.dependence_modelling.query import RESOLVED, UNRESOLVED_PRECISION, exceedance
from multidriver_swg.event_frequency_assessment import multivariate
from multidriver_swg.event_frequency_assessment.multivariate import (
    CURRENT_GENERATED,
    MultivariateError,
    annual_period,
    marginal_maps,
    multivariate_labels,
    observed_rate,
    planned_work,
    report_unresolved,
    subset_key,
    subsets,
)
from multidriver_swg.event_occurrence_modelling.occurrence_record import OccurrenceRecord
from multidriver_swg.pairs import CURRENT, PRE_REFACTOR
from multidriver_swg.run_configuration.seed_propagation import seed_keyring

STATISTICS = ("peak", "volume", "duration")
RATE = 2.5
YEARS = 40
POINTS = 2000
REPLICATES = 8


def _artifact(vine: pv.Vinecop, statistics: tuple[str, ...] = STATISTICS, event_class: str = "rain"):
    return JointModelArtifact(
        event_class=event_class,
        statistics=statistics,
        fit_setting={},
        fit_controls={},
        fit_threads=1,
        model=json.loads(vine.to_json()),
    )


def _dependent(dimension: int = 3, statistics: tuple[str, ...] = STATISTICS, event_class: str = "rain"):
    raw = np.random.default_rng(0).uniform(size=(150, dimension))
    for column in range(1, dimension):
        raw[:, column] = (raw[:, column] + raw[:, column - 1]) / 2
    table = np.column_stack([rankdata(column) / (len(column) + 1) for column in raw.T])
    vine = pv.Vinecop.from_data(table, controls=pv.FitControlsVinecop(num_threads=1))
    return _artifact(vine, statistics, event_class)


@pytest.fixture(scope="module")
def dependent() -> JointModelArtifact:
    return _dependent()


@pytest.fixture(scope="module")
def independent() -> JointModelArtifact:
    return _artifact(pv.Vinecop.from_dimension(3))


def _normal_maps(names=STATISTICS):
    maps = {name: MarginalMap(name, norm.ppf, norm.cdf, (-np.inf, np.inf), "increasing") for name in names}
    return maps, dict.fromkeys(names, 0.0)


def _keyring():
    return seed_keyring(11, "event_frequency_labelling", {})


def _labels(artifact, events, **kwargs):
    maps, m_out = _normal_maps(artifact.statistics)
    arguments = {
        "rate": RATE,
        "event_rate_years": YEARS,
        "joint_query_points": POINTS,
        "joint_query_replicates": REPLICATES,
        "keyring": _keyring(),
    }
    arguments.update(kwargs)
    return multivariate_labels(artifact, maps, m_out, events=events, **arguments)


def _event(name: str, value: float, **overrides):
    values = dict.fromkeys(STATISTICS, value)
    values.update(overrides)
    return {"event": name, "statistics": values}


def _entry(parameters, chain, bound=None, m_out=0.0):
    return {
        "family": "norm",
        "chain": list(chain),
        "parameters": list(parameters),
        "chain_constants": {},
        "bound": bound,
        "m_out": m_out,
    }


def _document():
    return {
        "classes": {
            "rain": {
                "accepted": {
                    "peak": _entry((3.0, 2.0), ("identity",)),
                    "duration": _entry((5.0, 2.0), ("reflect",), bound=10.0, m_out=0.0062),
                }
            },
            "surge": {"accepted": {"peak": _entry((0.0, 1.0), ("identity",))}},
        }
    }


# ---- the accepted marginal -------------------------------------------------------------------------------------


def test_the_marginal_maps_are_the_classs_own_accepted_maps_with_the_stated_m_out_and_increasing_forwards() -> None:
    result = marginal_maps(_document(), "rain")

    assert set(result.maps) == {"peak", "duration"} and result.m_out == {"peak": 0.0, "duration": 0.0062}
    peak = result.maps["peak"]
    assert float(peak.forward(3.0)) == pytest.approx(0.5)
    assert float(peak.inverse(norm.cdf(1.0))) == pytest.approx(3.0 + 2.0 * 1.0)
    # the reflected chain is decreasing in the transformed value, yet the published forward increases in the real one
    duration = result.maps["duration"]
    probabilities = np.asarray(duration.forward(np.array([2.0, 5.0, 8.0])), dtype=float)
    assert np.all(np.diff(probabilities) > 0)
    assert duration.direction == "increasing"
    assert duration.interval[1] == pytest.approx(10.0)
    # the other class's entry is not read
    assert set(marginal_maps(_document(), "surge").maps) == {"peak"}


def test_a_missing_class_or_m_out_is_refused_naming_it() -> None:
    with pytest.raises(MultivariateError, match="compound"):
        marginal_maps(_document(), "compound")
    document = _document()
    del document["classes"]["rain"]["accepted"]["peak"]["m_out"]
    with pytest.raises(MultivariateError, match="peak.*m_out"):
        marginal_maps(document, "rain")


# ---- subsets ---------------------------------------------------------------------------------------------------


@pytest.mark.parametrize("k", [2, 3, 4, 7])
def test_the_subsets_are_every_two_to_min_k_m_subset_of_the_flagged_statistics(k: int) -> None:
    members = {"a": True, "b": True, "c": False, "d": True, "e": True}
    flagged = [name for name, flag in members.items() if flag]

    result = subsets(members, k)

    expected = sum(math.comb(len(flagged), size) for size in range(2, min(k, len(flagged)) + 1))
    assert len(result) == expected and len(set(result)) == expected
    assert all(2 <= len(subset) <= k and set(subset) <= set(flagged) for subset in result)
    # each subset keeps the mapping's statistic order
    assert all(list(subset) == [name for name in flagged if name in subset] for subset in result)


def test_a_class_with_fewer_than_two_members_has_no_subset_and_a_subset_size_below_two_is_refused() -> None:
    assert subsets({"a": True, "b": False}, 3) == ()
    assert subsets({"a": True, "b": True}, 3) == (("a", "b"),)
    with pytest.raises(MultivariateError, match="at least 2"):
        subsets({"a": True, "b": True}, 1)


def test_two_subsets_whose_names_join_alike_get_distinct_keys_and_distinct_query_streams() -> None:
    assert subset_key(["a", "b+c"]) != subset_key(["a+b", "c"])
    assert subset_key(["a", "b+c"]) == '["a","b+c"]'

    identifiers: dict[str, list[str]] = {}
    for names in (("a", "b+c"), ("a+b", "c")):
        recorded: list[str] = []
        real = _keyring()

        class Recording:
            def __init__(self, inner=real, sink=recorded) -> None:
                self.inner, self.sink = inner, sink

            def object_generator(self, identifier):
                self.sink.append(identifier)
                return self.inner.object_generator(identifier)

        artifact = _dependent(2, names)
        _labels(artifact, [{"event": "e1", "statistics": dict.fromkeys(names, 0.0)}], keyring=Recording())
        identifiers[names[0]] = recorded

    assert len(identifiers["a"]) == len(identifiers["a+b"]) == 1
    assert identifiers["a"] != identifiers["a+b"]


# ---- rows, annualisation and the stream ------------------------------------------------------------------------


def test_each_row_is_the_annualised_count_of_the_event_class_subset_stream_and_carries_its_rate(dependent) -> None:
    table = _labels(dependent, [_event("e1", 0.2)], members={"peak": True, "volume": True, "duration": False})

    assert [(row["statistic_subset"], row["kind"]) for row in table.rows] == [
        ('["peak","volume"]', "AND"),
        ('["peak","volume"]', "OR"),
    ]
    maps, m_out = _normal_maps()
    twin = _keyring().object_generator(json.dumps(["mv-query", "rain", ["peak", "volume"], "e1"]))
    direct = exceedance(dependent, {"peak": 0.2, "volume": 0.2}, POINTS, REPLICATES, twin, maps=maps, m_out=m_out)
    by_kind = {row["kind"]: row for row in table.rows}
    assert by_kind["AND"]["return_period"] == annual_period(direct.joint_and.mean, RATE)
    assert by_kind["OR"]["return_period"] == annual_period(direct.joint_or.mean, RATE)
    assert by_kind["AND"]["return_period"] > by_kind["OR"]["return_period"]
    for row in table.rows:
        assert row["event_rate"] == RATE and row["n_event_rate_years"] == YEARS
        assert row["n_synthetic_years"] is None and row["event"] == "e1"
    assert annual_period(0.25, 2.0) == pytest.approx(1.0 / (1.0 - math.exp(-0.5)))
    assert annual_period(0.0, 2.0) == math.inf


def test_a_query_stream_follows_the_event_not_its_place_among_the_events_or_the_other_subsets(dependent) -> None:
    first, second = _event("e1", 0.3), _event("e2", 0.6)

    def keyed(table):
        return {(row["event"], row["statistic_subset"], row["kind"]): row for row in table.rows}

    both = keyed(_labels(dependent, [first, second]))
    swapped = keyed(_labels(dependent, [second, first]))
    alone = keyed(_labels(dependent, [second], max_subset_size=2))

    pairs, triples = math.comb(3, 2), math.comb(3, 3)
    assert both == swapped and len(both) == 2 * (pairs + triples) * 2
    assert alone and all(both[key] == row for key, row in alone.items())


def test_a_generated_event_carries_the_synthetic_year_count_and_is_refused_without_one(dependent) -> None:
    event = {**_event("g1", 0.3), "row_class": CURRENT_GENERATED}

    table = _labels(dependent, [event], n_synthetic_years=1000, max_subset_size=2)
    assert {row["n_synthetic_years"] for row in table.rows} == {1000}
    with pytest.raises(MultivariateError, match="g1.*synthetic"):
        _labels(dependent, [event], max_subset_size=2)


def test_every_row_satisfies_the_t_i_arm_and_a_violating_estimate_is_refused_naming_the_event(
    dependent, monkeypatch
) -> None:
    table = _labels(dependent, [_event("e1", 0.4)], max_subset_size=2)
    assert table.rows
    maps, m_out = _normal_maps()
    for subset in (("peak", "volume"), ("peak", "duration"), ("volume", "duration")):
        generator = _keyring().object_generator(json.dumps(["mv-query", "rain", list(subset), "e1"]))
        direct = exceedance(
            dependent, dict.fromkeys(subset, 0.4), POINTS, REPLICATES, generator, maps=maps, m_out=m_out
        )
        periods = {name: annual_period(direct.single[name].mean, RATE) for name in subset}
        t_and, t_or = annual_period(direct.joint_and.mean, RATE), annual_period(direct.joint_or.mean, RATE)
        assert all(t_or <= period <= t_and for period in periods.values())

    def violating(artifact, thresholds, n, k, generator, *, maps, m_out):
        def estimate(mean):
            return SimpleNamespace(mean=mean, counts=(1,) * k, status=RESOLVED)

        return SimpleNamespace(
            joint_and=estimate(0.2), joint_or=estimate(0.1), single=dict.fromkeys(thresholds, estimate(0.15))
        )

    monkeypatch.setattr(multivariate, "exceedance", violating)
    with pytest.raises(MultivariateError, match="T-14.*e1"):
        _labels(dependent, [_event("e1", 0.4)], max_subset_size=2)


# ---- unresolved counts -----------------------------------------------------------------------------------------


def test_an_all_zero_and_gives_no_row_and_an_unlabelled_entry_while_its_or_is_still_a_row(independent) -> None:
    table = _labels(independent, [_event("rare", 3.1)], max_subset_size=2, joint_query_points=1000)

    assert {row["kind"] for row in table.rows} == {"OR"}
    assert len(table.unlabelled) == 3 and not table.unresolved
    entry = table.unlabelled[0]
    assert set(entry) == {"event", "statistic_subset", "kind", "reason", "counts", "N", "K"}
    assert entry["kind"] == "AND" and entry["reason"] == multivariate.REASON_ALL_ZERO
    assert entry["counts"] == (0,) * REPLICATES and entry["N"] == 1000 and entry["K"] == REPLICATES
    assert json.loads(table.unlabelled_json())[0]["counts"] == [0] * REPLICATES


def test_an_uncertified_all_n_gives_the_p_one_period_and_an_unresolved_entry_and_a_certified_one_no_entry(
    independent,
) -> None:
    p_one = 1.0 / (1.0 - math.exp(-RATE))
    uncertified = _labels(independent, [_event("common", -10.0)], max_subset_size=2, joint_query_points=500)
    assert len(uncertified.rows) == 6 and len(uncertified.unresolved) == 6 and not uncertified.unlabelled
    assert {row["return_period"] for row in uncertified.rows} == {p_one}
    entry = uncertified.unresolved[0]
    assert entry["reason"] == multivariate.REASON_ALL_N and entry["counts"] == (500,) * REPLICATES
    assert not any("bound" in key or "interval" in key for key in entry)
    published = {(row["event"], row["statistic_subset"], row["kind"]) for row in uncertified.rows}
    assert all((item["event"], item["statistic_subset"], item["kind"]) in published for item in uncertified.unresolved)

    certified = _labels(independent, [_event("sure", -40.0)], max_subset_size=2, joint_query_points=500)
    assert len(certified.rows) == 6 and not certified.unresolved and not certified.unlabelled
    assert {row["return_period"] for row in certified.rows} == {p_one}


def test_the_report_policy_reads_status_and_counts_and_never_a_number_beyond_the_mean() -> None:
    def estimate(counts, status, mean):
        return SimpleNamespace(counts=counts, status=status, mean=mean)

    zero = report_unresolved(estimate((0, 0), UNRESOLVED_PRECISION, 0.0), rate=2.0, n=10)
    assert (zero.row, zero.period, zero.entry, zero.reason) == (False, None, "unlabelled", multivariate.REASON_ALL_ZERO)
    full = report_unresolved(estimate((10, 10), UNRESOLVED_PRECISION, 1.0), rate=2.0, n=10)
    assert full.row and full.entry == "unresolved" and full.period == pytest.approx(1 / (1 - math.exp(-2.0)))
    mixed = report_unresolved(estimate((0, 3), UNRESOLVED_PRECISION, 0.15), rate=2.0, n=10)
    assert mixed.row and mixed.entry is None
    assert report_unresolved(estimate((0, 0), RESOLVED, 0.0), rate=2.0, n=10).period == math.inf


# ---- refusals --------------------------------------------------------------------------------------------------


def test_fewer_than_two_member_statistics_write_no_row_and_one_unlabelled_entry_without_any_query(
    dependent, monkeypatch
) -> None:
    def refuse(*args, **kwargs):
        raise AssertionError("no query is made for a class without a subset")

    monkeypatch.setattr(multivariate, "exceedance", refuse)
    table = _labels(dependent, [_event("e1", 0.3)], members={"peak": True, "volume": False, "duration": False})

    assert table.rows == () and not table.unresolved
    assert [entry["reason"] for entry in table.unlabelled] == [multivariate.REASON_FEWER_MEMBERS]


def test_a_subset_statistic_the_joint_model_does_not_hold_is_refused_naming_the_subset(dependent) -> None:
    with pytest.raises(MultivariateError, match=r"ghost.*\[\"peak\",\"ghost\"\]|\[\"peak\",\"ghost\"\].*ghost"):
        _labels(dependent, [_event("e1", 0.3)], members={"peak": True, "ghost": True}, max_subset_size=2)


def test_a_joint_model_whose_class_is_no_event_type_is_refused_by_name_before_any_query(monkeypatch) -> None:
    monkeypatch.setattr(multivariate, "exceedance", lambda *a, **k: pytest.fail("queried"))
    wet = _dependent(2, ("peak", "volume"), event_class="wet")

    with pytest.raises(MultivariateError, match="'wet'"):
        _labels(wet, [{"event": "e1", "statistics": {"peak": 0.3, "volume": 0.3}}])
    with pytest.raises(MultivariateError, match="'wet'"):
        observed_rate(SimpleNamespace(year_count=3), "wet")


def test_a_record_without_year_count_is_refused_naming_the_record_and_one_with_it_gives_the_class_rate() -> None:
    class Bare:
        def __repr__(self) -> str:
            return "BareRecord"

    with pytest.raises(MultivariateError, match="BareRecord.*year_count"):
        observed_rate(Bare(), "rain")

    counts = pd.DataFrame({"rain": [1, 0, 2, 3], "surge": [0, 0, 1, 0], "compound": [0, 0, 0, 0]})
    counts["any"] = counts[["rain", "surge", "compound"]].sum(axis=1)
    record = OccurrenceRecord("observed", counts, 4)
    result = observed_rate(record, "rain")
    assert (result.event_rate, result.year_count) == (1.5, 4)
    assert observed_rate(record, "surge").event_rate == 0.25


def test_a_rate_without_its_year_count_and_a_missing_statistic_map_are_refused(dependent) -> None:
    with pytest.raises(MultivariateError, match="event_rate_years"):
        _labels(dependent, [_event("e1", 0.3)], event_rate_years=None)
    maps, m_out = _normal_maps()
    del maps["volume"]
    with pytest.raises(MultivariateError, match="volume"):
        multivariate_labels(
            dependent,
            maps,
            m_out,
            RATE,
            [_event("e1", 0.3)],
            event_rate_years=YEARS,
            joint_query_points=POINTS,
            joint_query_replicates=REPLICATES,
            keyring=_keyring(),
        )


def test_an_event_missing_a_subset_statistic_gets_an_unlabelled_entry_per_kind_and_no_row(dependent) -> None:
    event = {"event": "e1", "statistics": {"peak": 0.3, "volume": None, "duration": None}}

    table = _labels(dependent, [event], max_subset_size=2)

    assert table.rows == ()
    assert {entry["reason"] for entry in table.unlabelled} == {multivariate.REASON_MISSING_STATISTIC}
    assert len(table.unlabelled) == math.comb(3, 2) * 2


# ---- the DR-7 registries and the planned work -----------------------------------------------------------------


@pytest.mark.parametrize("field_name", sorted(multivariate.REGISTRIES))
def test_each_selector_default_is_registered_and_an_unregistered_name_is_refused_listing_the_registered_ones(
    field_name: str,
) -> None:
    defaults = {
        "multivariate_marginal_source": multivariate.DEFAULT_MARGINAL_SOURCE,
        "multivariate_interval_method": multivariate.DEFAULT_INTERVAL_METHOD,
        "multivariate_subset_rule": multivariate.DEFAULT_SUBSET_RULE,
        "multivariate_unresolved_policy": multivariate.DEFAULT_UNRESOLVED_POLICY,
        "multivariate_rate_record": multivariate.DEFAULT_RATE_RECORD,
    }
    registry = multivariate.REGISTRIES[field_name]
    assert defaults[field_name] in registry and callable(registry[defaults[field_name]].function)
    with pytest.raises(MultivariateError) as caught:
        multivariate._resolve(registry, "not-registered", field_name)
    assert field_name in str(caught.value) and "'not-registered'" in str(caught.value)
    assert all(f"'{name}'" in str(caught.value) for name in registry)


def test_a_selected_unregistered_rule_or_policy_is_refused_before_any_query(dependent, monkeypatch) -> None:
    monkeypatch.setattr(multivariate, "exceedance", lambda *a, **k: pytest.fail("queried"))
    with pytest.raises(MultivariateError, match="multivariate_subset_rule"):
        _labels(dependent, [_event("e1", 0.3)], subset_rule="explicit-list")
    with pytest.raises(MultivariateError, match="multivariate_unresolved_policy"):
        _labels(dependent, [_event("e1", 0.3)], unresolved_policy="refuse")


def test_the_planned_work_is_the_class_local_sum_and_counts_only_the_sides_that_draw() -> None:
    classes = ("light", "heavy")
    subset_counts = {"light": 1, "heavy": 10}
    event_counts = {"light": 1, "heavy": 100}

    def work(assignment: str, interval: str) -> int:
        return planned_work(classes, subset_counts, event_counts, 1_000_000, 10_000, 199, 8, assignment, interval)

    assert work(CURRENT, CURRENT) == 23_943_920_000
    assert work(CURRENT, CURRENT) != (1 + 100) * (1 + 10) * 8 * (1_000_000 + 199 * 10_000)  # global counts multiplied
    assert work(CURRENT, PRE_REFACTOR) == (1 * 1 + 100 * 10) * 8 * 1_000_000
    assert work(PRE_REFACTOR, CURRENT) == (1 * 1 + 100 * 10) * 8 * 199 * 10_000
    assert work(PRE_REFACTOR, PRE_REFACTOR) == 0
    listed = planned_work(("light",), {"light": [1, 2]}, {"light": ["a"]}, 1_000, 10, 2, 8, CURRENT, PRE_REFACTOR)
    assert listed == 1 * 2 * 8 * 1_000
    with pytest.raises(MultivariateError, match="'sideways'"):
        planned_work(classes, subset_counts, event_counts, 1, 1, 1, 8, "sideways", CURRENT)


def test_a_supported_share_below_the_minimum_drops_the_interval_and_at_it_keeps_bounds_inside_the_periods() -> None:
    periods = [10.0, 11.0, 12.0, 13.0, 14.0, 15.0, 16.0, None]

    assert multivariate.record_year_bootstrap(periods, drawn=8, min_valid_share=0.9) == (None, None)
    lower, upper = multivariate.record_year_bootstrap(periods, drawn=8, min_valid_share=0.8)
    assert 10.0 <= lower < upper <= 16.0
    assert multivariate.record_year_bootstrap([None] * 8, drawn=8, min_valid_share=0.5) == (None, None)
