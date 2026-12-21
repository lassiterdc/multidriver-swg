"""The statistic evidence: the registries' rows, the legacy coefficient against the pairwise one, and the written record."""

from __future__ import annotations

import ast
import json
import subprocess
import sys
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import numpy as np
import pytest
from scipy.stats import kendalltau, spearmanr
from scipy.stats.mstats import plotting_positions

from multidriver_swg.combined_event_identification.event_set import EventSetDocument, EventSetEvent
from multidriver_swg.interactive_decision_support import statistic_evidence as module
from multidriver_swg.interactive_decision_support.candidates import CANDIDATE_READERS
from multidriver_swg.interactive_decision_support.statistic_evidence import (
    CORRELATION_METHODS,
    PLOTTING_POSITIONS,
    TIE_RULES,
    CorrelationMethod,
    StatisticEvidenceError,
    build_statistic_evidence,
    write_statistic_evidence,
)

REPO_ROOT = Path(__file__).resolve().parents[2]
PAIRWISE_LEGACY = CorrelationMethod(
    "Pearson over cunnane/scipy positions, pairwise", module._pearson, "cunnane", "scipy", "pairwise"
)

# Ranks of a and b over four events are (1, 2, 3, 4) and (1, 3, 4, 2): the four-event Pearson coefficient is 0.4. Dropping
# the event the third statistic misses leaves ranks (1, 2, 3) and (1, 3, 4), whose coefficient is 0.981981.
MISSING_ONE: list[dict[str, float | None]] = [
    {"a": 1.0, "b": 1.0, "c": 5.0},
    {"a": 2.0, "b": 3.0, "c": 9.0},
    {"a": 3.0, "b": 4.0, "c": 7.0},
    {"a": 4.0, "b": 2.0, "c": None},
]


def event_set(rows: list[dict[str, float | None]], event_class: str = "surge") -> Any:
    return SimpleNamespace(
        events=[
            SimpleNamespace(identifier=f"e{index}", event_class=event_class, statistics=row)
            for index, row in enumerate(rows)
        ]
    )


def pair(evidence: dict[str, Any], first: str, second: str, event_class: str = "surge") -> dict[str, Any]:
    (row,) = [item for item in evidence["classes"][event_class]["pairs"] if item["statistics"] == [first, second]]
    return row


def test_the_legacy_coefficient_is_over_complete_cases_where_pairwise_takes_every_event_of_the_pair() -> None:
    methods = {**CORRELATION_METHODS, "pairwise": PAIRWISE_LEGACY}
    evidence = build_statistic_evidence(event_set(MISSING_ONE), methods=methods)
    row = pair(evidence, "a", "b")
    assert row["coefficients"]["legacy"] == pytest.approx(0.981981, abs=5e-7)
    assert row["coefficients"]["pairwise"] == pytest.approx(0.4, abs=5e-7)
    assert set(row["events"]) == set(methods)
    assert row["events"]["legacy"] == len(evidence["classes"]["surge"]["complete_case_events"])
    assert row["events"]["pairwise"] == len(MISSING_ONE)
    assert evidence["classes"]["surge"]["complete_case_events"] == ["e0", "e1", "e2"]


def test_an_all_null_statistic_is_a_candidate_in_no_pair_and_leaves_the_legacy_coefficient_defined() -> None:
    rows: list[dict[str, float | None]] = [{**row, "c": None} for row in MISSING_ONE]
    evidence = build_statistic_evidence(event_set(rows))
    body = evidence["classes"]["surge"]
    assert body["statistics"] == ["a", "b", "c"]
    assert [item["statistics"] for item in body["pairs"]] == [["a", "b"]]
    assert pair(evidence, "a", "b")["coefficients"]["legacy"] == pytest.approx(0.4, abs=5e-7)
    assert body["complete_case_events"] == ["e0", "e1", "e2", "e3"]
    for by_rule in body["positions"].values():
        for by_statistic in by_rule.values():
            assert sorted(by_statistic) == ["a", "b"]


def test_every_registry_row_has_its_output_present_and_named() -> None:
    evidence = build_statistic_evidence(event_set(MISSING_ONE))
    registries = evidence["registries"]
    assert set(registries["plotting_positions"]) == set(PLOTTING_POSITIONS)
    assert set(registries["tie_rules"]) == set(TIE_RULES)
    assert set(registries["correlation_methods"]) == set(CORRELATION_METHODS)
    # The rows the standing rule names are shipped, and each carries its definition.
    assert {"weibull", "hazen", "cunnane", "gringorten", "blom"} <= set(PLOTTING_POSITIONS)
    assert {"scipy", "average", "max"} <= set(TIE_RULES)
    assert {"legacy", "spearman", "kendall"} <= set(CORRELATION_METHODS)
    for name, (alpha, beta) in PLOTTING_POSITIONS.items():
        assert registries["plotting_positions"][name]["alpha"] == alpha
        assert registries["plotting_positions"][name]["beta"] == beta
    for name, rule in TIE_RULES.items():
        assert registries["tie_rules"][name]["definition"] == rule.definition
    for name, method in CORRELATION_METHODS.items():
        recorded = registries["correlation_methods"][name]
        assert (recorded["positions"], recorded["ties"], recorded["mask"]) == (
            method.positions,
            method.ties,
            method.mask,
        )
        assert recorded["definition"] == method.definition
    legacy = CORRELATION_METHODS["legacy"]
    assert (legacy.positions, legacy.ties, legacy.mask) == ("cunnane", "scipy", "complete-case")
    body = evidence["classes"]["surge"]
    for convention in PLOTTING_POSITIONS:
        assert set(body["positions"][convention]) == set(TIE_RULES)
        for rule in TIE_RULES:
            assert set(body["positions"][convention][rule]) == {"a", "b", "c"}
    for row in body["pairs"]:
        assert set(row["coefficients"]) == set(CORRELATION_METHODS)
        assert all(value is not None for value in row["coefficients"].values())


def test_a_positions_row_gives_the_generalized_hazen_position_of_each_value_of_its_own_sample() -> None:
    evidence = build_statistic_evidence(event_set(MISSING_ONE))
    alpha, beta = PLOTTING_POSITIONS["blom"]
    denominator = 3 + 1 - alpha - beta  # c holds three values: its sample is three, not the class's four events
    assert evidence["classes"]["surge"]["positions"]["blom"]["scipy"]["c"] == pytest.approx(
        {"e0": (1 - alpha) / denominator, "e1": (3 - alpha) / denominator, "e2": (2 - alpha) / denominator}
    )


def test_the_tie_rules_rank_a_tie_group_by_its_scipy_order_mid_rank_or_largest_rank() -> None:
    values = [1.0, 2.0, 2.0, 3.0]
    evidence = build_statistic_evidence(event_set([{"a": value} for value in values]))
    alpha, beta = PLOTTING_POSITIONS["cunnane"]
    denominator = 4 + 1 - alpha - beta
    by_rule = evidence["classes"]["surge"]["positions"]["cunnane"]

    def ordered(rule: str) -> list[float]:
        return [by_rule[rule]["a"][f"e{index}"] for index in range(len(values))]

    assert ordered("average") == pytest.approx([(r - alpha) / denominator for r in (1, 2.5, 2.5, 4)])
    assert ordered("max") == pytest.approx([(r - alpha) / denominator for r in (1, 2, 2, 4)])
    assert ordered("scipy") == pytest.approx(np.asarray(plotting_positions(values, alpha=alpha, beta=beta)).tolist())


def test_the_scipy_tie_rule_keeps_the_order_scipy_gives_tied_values_on_a_larger_sample() -> None:
    values = np.random.default_rng(7).integers(0, 6, size=40).astype(float)
    alpha, beta = PLOTTING_POSITIONS["cunnane"]
    positions = TIE_RULES["scipy"].positions(values, alpha, beta)
    assert positions.tolist() == np.asarray(plotting_positions(values, alpha=alpha, beta=beta)).tolist()


def test_spearman_and_kendall_rows_are_the_rank_coefficients_of_the_values() -> None:
    rows: list[dict[str, float | None]] = [
        {"a": 1.0, "b": 2.0},
        {"a": 2.0, "b": 2.0},
        {"a": 2.0, "b": 5.0},
        {"a": 4.0, "b": 3.0},
        {"a": 5.0, "b": 9.0},
    ]
    row = pair(build_statistic_evidence(event_set(rows)), "a", "b")
    a = [item["a"] for item in rows]
    b = [item["b"] for item in rows]
    assert row["coefficients"]["spearman"] == pytest.approx(spearmanr(a, b).statistic)
    assert row["coefficients"]["kendall"] == pytest.approx(kendalltau(a, b).statistic)


def test_a_coefficient_over_fewer_than_two_events_or_a_constant_series_is_null() -> None:
    constant = build_statistic_evidence(event_set([{"a": 1.0, "b": float(i)} for i in range(1, 5)]))
    # a is constant, so under the average tie rule its positions are one value and the rank coefficients are undefined.
    assert pair(constant, "a", "b")["coefficients"]["spearman"] is None
    single = build_statistic_evidence(event_set([{"a": 1.0, "b": 2.0}]))
    assert set(pair(single, "a", "b")["coefficients"].values()) == {None}


def test_each_event_class_has_its_own_frame() -> None:
    surge: list[dict[str, float | None]] = [{"a": 1.0, "b": 2.0}, {"a": 2.0, "b": 1.0}]
    rain: list[dict[str, float | None]] = [
        {"a": 1.0, "b": 2.0, "r": 4.0},
        {"a": 2.0, "b": 3.0, "r": 1.0},
        {"a": 3.0, "b": 5.0, "r": 2.0},
    ]
    events = event_set(surge, "surge").events + [
        SimpleNamespace(identifier=f"r{index}", event_class="rain", statistics=row) for index, row in enumerate(rain)
    ]
    evidence = build_statistic_evidence(SimpleNamespace(events=events))
    assert list(evidence["classes"]) == ["surge", "rain"]
    assert evidence["classes"]["surge"]["statistics"] == ["a", "b"]
    assert evidence["classes"]["rain"]["statistics"] == ["a", "b", "r"]


def test_a_further_row_is_a_table_entry_and_its_output_is_keyed_by_its_name() -> None:
    conventions = {**PLOTTING_POSITIONS, "median": (0.3175, 0.3175)}
    evidence = build_statistic_evidence(event_set(MISSING_ONE), plotting_positions_table=conventions)
    assert evidence["registries"]["plotting_positions"]["median"]["alpha"] == 0.3175
    assert set(evidence["classes"]["surge"]["positions"]["median"]) == set(TIE_RULES)


@pytest.mark.parametrize(
    "broken",
    [
        CorrelationMethod("x", module._pearson, "nope", "scipy", "complete-case"),
        CorrelationMethod("x", module._pearson, "cunnane", "nope", "complete-case"),
        CorrelationMethod("x", module._pearson, "cunnane", "scipy", "nope"),
    ],
)
def test_a_method_naming_an_unknown_convention_rule_or_mask_is_refused(broken: CorrelationMethod) -> None:
    with pytest.raises(StatisticEvidenceError, match="'broken'"):
        build_statistic_evidence(event_set(MISSING_ONE), methods={"broken": broken})


def test_an_event_set_document_is_read_as_it_stands_and_its_record_round_trips(tmp_path: Path) -> None:
    document = EventSetDocument(
        events=tuple(
            EventSetEvent(identifier=f"e{index}", event_class="surge", statistics=row)
            for index, row in enumerate(MISSING_ONE)
        )
    )
    evidence = build_statistic_evidence(document)
    target = tmp_path / "statistic_evidence.json"
    write_statistic_evidence(target, evidence)
    assert json.loads(target.read_text(encoding="utf-8")) == evidence
    assert pair(evidence, "a", "b")["coefficients"]["legacy"] == pytest.approx(0.981981, abs=5e-7)


def test_the_written_record_is_what_the_statistics_candidate_reader_consumes(tmp_path: Path) -> None:
    rows: list[dict[str, float | None]] = [{**row, "d": None} for row in MISSING_ONE]
    target = tmp_path / "statistic_evidence.json"
    write_statistic_evidence(target, build_statistic_evidence(event_set(rows)))
    domains = CANDIDATE_READERS["statistics"]({"statistic_evidence.json": target})
    assert set(domains) == {("surge",)}
    assert domains[("surge",)].members == frozenset({"a", "b", "c", "d"})


def test_the_writer_refuses_a_value_json_cannot_hold(tmp_path: Path) -> None:
    with pytest.raises(StatisticEvidenceError, match="JSON"):
        write_statistic_evidence(tmp_path / "x.json", {"schema": 1, "classes": {"surge": float("nan")}})
    assert not (tmp_path / "x.json").exists()


def test_the_evidence_is_a_function_of_the_events_alone() -> None:
    assert build_statistic_evidence(event_set(MISSING_ONE)) == build_statistic_evidence(event_set(MISSING_ONE))


def test_no_module_imported_draws_a_random_number() -> None:
    script = (
        "import sys, json; "
        "import multidriver_swg.interactive_decision_support.statistic_evidence; "
        "print(json.dumps({name: getattr(mod, '__file__', None) for name, mod in sys.modules.items() "
        "if name.startswith('multidriver_swg')}))"
    )
    done = subprocess.run([sys.executable, "-c", script], capture_output=True, text=True, check=True, cwd=REPO_ROOT)
    loaded = {name: path for name, path in json.loads(done.stdout).items() if path}
    assert module.__name__ in loaded
    offenders: list[str] = []
    for name, path in loaded.items():
        for node in ast.walk(ast.parse(Path(path).read_text(encoding="utf-8"))):
            if isinstance(node, ast.Import):
                imported = [alias.name for alias in node.names]
            elif isinstance(node, ast.ImportFrom):
                imported = [node.module or "", *(f"{node.module}.{alias.name}" for alias in node.names)]
            else:
                continue
            if any(item == "random" or item.startswith(("random.", "numpy.random")) for item in imported):
                offenders.append(f"{name} imports {imported}")
    assert offenders == []


@pytest.mark.parametrize("ties", ["average", "max"])
def test_a_tie_rule_named_as_the_trees_gives_what_the_trees_empirical_cdf_gives(ties: str) -> None:
    from multidriver_swg.event_frequency_assessment.empirical import empirical_cdf

    values = np.random.default_rng(3).integers(0, 7, size=50).astype(float)
    alpha, beta = PLOTTING_POSITIONS["cunnane"]
    assert TIE_RULES[ties].positions(values, alpha, beta) == pytest.approx(empirical_cdf(values, alpha, beta, ties))
