"""Check the reuse-qualification registry, its descriptive route and each comparison kind's eligibility statement."""

from __future__ import annotations

import dataclasses
import json
from pathlib import Path

import numpy
import pytest

from multidriver_swg.generator_validation import routes as routes_module
from multidriver_swg.generator_validation.qualification import (
    COMPARISON_KINDS,
    ELIGIBILITY_STATEMENTS,
    STATISTIC_DISTRIBUTION,
    SYNTHESIZED_SERIES,
    EligibilityStatement,
    QualificationError,
    descriptive_qualify,
    eligibility_document,
    eligibility_statement,
)
from multidriver_swg.generator_validation.record import (
    RecordError,
    compose_contributions,
    record_document,
    validate_record,
    write_validation_results,
)
from multidriver_swg.generator_validation.routes import (
    DEFAULT_ROUTES,
    REGISTRIES,
    REUSE_QUALIFICATION_DECISION,
    Route,
    RouteSelectionError,
    registered_route_names,
    resolve_routes,
)
from multidriver_swg.run_configuration.routes import RouteEntry


def test_the_reuse_qualification_registry_lists_descriptive_as_its_only_route() -> None:
    """The registry holds `descriptive` under its decision, with its qualify interface and no known issue."""
    assert registered_route_names("reuse_qualification") == ("descriptive",)
    assert tuple(REGISTRIES[REUSE_QUALIFICATION_DECISION]) == ("descriptive",)
    route = REGISTRIES[REUSE_QUALIFICATION_DECISION]["descriptive"]
    assert route.decision == REUSE_QUALIFICATION_DECISION
    assert route.name == "descriptive"
    assert route.function is descriptive_qualify
    assert route.interface is descriptive_qualify
    assert route.known_issues == ()
    assert route.randomized is False


def test_resolve_routes_defaults_and_selects_reuse_qualification_by_key() -> None:
    """An omitted `reuse_qualification` resolves to `descriptive`, and naming it explicitly resolves the same record."""
    default = resolve_routes({"tau_statistic": "kendall_tau_b"})
    assert default.reuse_qualification.name == "descriptive"
    assert default.reuse_qualification.decision == REUSE_QUALIFICATION_DECISION
    assert default.reuse_qualification.interface is descriptive_qualify
    assert dict(default.reuse_qualification.settings) == {}
    assert default == DEFAULT_ROUTES
    explicit = resolve_routes({"tau_statistic": "kendall_tau_b", "reuse_qualification": "descriptive"})
    assert explicit == default
    configured = resolve_routes(
        {"tau_statistic": "kendall_tau_b", "reuse_qualification": {"route": "descriptive", "settings": {}}}
    )
    assert configured == default


def test_an_unknown_reuse_qualification_route_or_setting_is_refused_naming_decision_route_and_setting() -> None:
    """An unregistered route name and an undeclared setting are each refused naming the decision and value."""
    with pytest.raises(RouteSelectionError) as unknown:
        resolve_routes({"tau_statistic": "kendall_tau_b", "reuse_qualification": "held_out_years"})
    message = str(unknown.value)
    assert REUSE_QUALIFICATION_DECISION in message
    assert "held_out_years" in message
    assert "descriptive" in message
    with pytest.raises(RouteSelectionError) as refused:
        resolve_routes(
            {
                "tau_statistic": "kendall_tau_b",
                "reuse_qualification": {"route": "descriptive", "settings": {"years": [2000]}},
            }
        )
    settings_message = str(refused.value)
    assert REUSE_QUALIFICATION_DECISION in settings_message
    assert "descriptive" in settings_message
    assert "years" in settings_message


def test_descriptive_qualify_returns_no_reference_for_every_comparison_kind() -> None:
    """The descriptive route qualifies no cell: it returns none for every kind and does not use the generator."""
    resolved = resolve_routes({"tau_statistic": "kendall_tau_b"})
    qualify = resolved.reuse_qualification.interface
    assert callable(qualify)
    for kind in COMPARISON_KINDS:
        assert qualify(kind, {"cell_id": kind}, {"observed": {}}, numpy.random.default_rng(0)) is None
    assert descriptive_qualify("anything", None, None, None) is None


def test_a_further_route_registers_through_the_qualify_interface_without_changing_descriptive(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A further route on the decision resolves explicitly through its qualify callable while the default stays."""
    reference = object()
    seen: list[tuple[str, object, object, object]] = []

    def qualify(kind: str, cell: object, surfaces: object, generator: object) -> object | None:
        seen.append((kind, cell, surfaces, generator))
        return reference if kind == SYNTHESIZED_SERIES else None

    alternate = Route(
        RouteEntry(REUSE_QUALIFICATION_DECISION, "held_out_years", qualify),
        interface=qualify,
    )
    registries = {
        **REGISTRIES,
        REUSE_QUALIFICATION_DECISION: {**REGISTRIES[REUSE_QUALIFICATION_DECISION], "held_out_years": alternate},
    }
    monkeypatch.setattr(routes_module, "REGISTRIES", registries)
    assert registered_route_names("reuse_qualification") == ("descriptive", "held_out_years")
    resolved = resolve_routes({"tau_statistic": "kendall_tau_b", "reuse_qualification": "held_out_years"})
    assert resolved.reuse_qualification.interface is qualify
    assert qualify(SYNTHESIZED_SERIES, "cell", "surfaces", "generator") is reference
    assert seen == [(SYNTHESIZED_SERIES, "cell", "surfaces", "generator")]
    assert resolve_routes({"tau_statistic": "kendall_tau_b"}).reuse_qualification.name == "descriptive"


def test_every_comparison_kind_has_one_descriptive_eligibility_statement() -> None:
    """Each kind carries one frozen statement naming its population, replication unit, exposure, reuse and calibration."""
    assert tuple(ELIGIBILITY_STATEMENTS) == COMPARISON_KINDS
    for kind in COMPARISON_KINDS:
        statement = eligibility_statement(kind)
        assert statement is ELIGIBILITY_STATEMENTS[kind]
        assert statement.comparison_kind == kind
        for name in ("population", "replication_unit", "exposure", "reuse", "null_calibration"):
            value = getattr(statement, name)
            assert isinstance(value, str) and value.strip()
        assert statement.descriptive is True
        assert statement.to_document() == {
            "population": statement.population,
            "replication_unit": statement.replication_unit,
            "exposure": statement.exposure,
            "reuse": statement.reuse,
            "null_calibration": statement.null_calibration,
            "descriptive": True,
        }
    assert eligibility_document() == {kind: ELIGIBILITY_STATEMENTS[kind].to_document() for kind in COMPARISON_KINDS}


def test_an_unknown_comparison_kind_and_an_invalid_eligibility_statement_are_refused() -> None:
    """An unknown kind or an empty or mistyped statement field is refused, and a frozen statement cannot be mutated."""
    with pytest.raises(QualificationError) as unknown:
        eligibility_statement("no_such_kind")
    assert "no_such_kind" in str(unknown.value)
    with pytest.raises(QualificationError):
        EligibilityStatement("no_such_kind", "p", "r", "e", "u", "c")
    with pytest.raises(QualificationError):
        EligibilityStatement(STATISTIC_DISTRIBUTION, "", "r", "e", "u", "c")
    with pytest.raises(QualificationError):
        EligibilityStatement(STATISTIC_DISTRIBUTION, "p", "r", "e", "u", "c", descriptive="yes")  # type: ignore[arg-type]
    with pytest.raises(dataclasses.FrozenInstanceError):
        ELIGIBILITY_STATEMENTS[STATISTIC_DISTRIBUTION].population = "x"  # type: ignore[misc]


def test_the_record_document_carries_each_eligibility_statement_once_beside_the_rows() -> None:
    """The record builder embeds the one eligibility document under `comparison_kinds` and copies the rows."""
    rows = ({"row_kind": "test", "cell_id": "c"},)
    document = record_document(rows)
    assert document["comparison_kinds"] == eligibility_document()
    assert document["rows"] == [{"row_kind": "test", "cell_id": "c"}]


def _test_row(**overrides: object) -> dict[str, object]:
    row: dict[str, object] = {
        "row_kind": "test",
        "comparison_kind": "statistic_distribution",
        "event_class": "rain",
        "statistic": "peak",
        "cell_id": "rain:peak",
        "method_identity": {"side": "current", "divergences": []},
        "test": "Kolmogorov-Smirnov",
        "null_hypothesis": "the two samples come from one distribution",
        "decision_rule": "reject when p <= alpha",
        "reuse_qualification": "descriptive",
        "status": "tested",
        "statistic_value": 0.125,
        "sample_sizes": {"n_1": 10, "n_2": 12},
        "replicate_count": 0,
    }
    row.update(overrides)
    return row


def _statistic_row(**overrides: object) -> dict[str, object]:
    row: dict[str, object] = {
        "row_kind": "statistic",
        "comparison_kind": "synthesized_series",
        "event_class": "rain",
        "statistic": "donor_share",
        "cell_id": "rain:donor_share",
        "method_identity": {"side": "current", "divergences": []},
        "reuse_qualification": "descriptive",
        "status": "computed",
        "value": 0.6,
        "unit": "dimensionless",
        "counts": {"events": 5},
    }
    row.update(overrides)
    return row


def _summary(eligible: int) -> dict[str, object]:
    summary: dict[str, object] = {
        "attempted": 2,
        "tested": 2 if eligible else 1,
        "eligible": eligible,
        "replicate_design": {
            "description": "two independent simulated samples",
            "conditional_independence": True,
            "one_rejection_probability": True,
        },
        "target": "conditional on the observed record",
        "precision": "one binomial interval at the tested count",
    }
    if eligible:
        summary["rejection_count"] = 1
        summary["rate"] = 0.5
    else:
        summary["reason"] = "no replicate carries a decision"
    return summary


@pytest.mark.parametrize(
    ("label", "row", "pointer"),
    [
        ("descriptive-p-value", _test_row(p_value=0.5), "/rows/0/p_value"),
        ("descriptive-p-value-bound", _test_row(p_value_bound=[0.001, 0.25]), "/rows/0/p_value_bound"),
        ("descriptive-level", _test_row(level=0.05), "/rows/0/level"),
        ("descriptive-decision", _test_row(decision="reject"), "/rows/0/decision"),
        ("tested-reason", _test_row(reason="not applicable"), "/rows/0/reason"),
        ("paired-statistic", _test_row(paired_statistic="surge"), "/rows/0/paired_statistic"),
        ("statistic-reason", _statistic_row(reason="computed"), "/rows/0/reason"),
        (
            "summary-rate",
            _test_row(replication_summary={**_summary(0), "rate": 0.5}),
            "/rows/0/replication_summary/rate",
        ),
        (
            "summary-rate-interval",
            _test_row(replication_summary={**_summary(0), "rate_interval": [0.0, 0.5]}),
            "/rows/0/replication_summary/rate_interval",
        ),
        (
            "summary-reason",
            _test_row(replication_summary={**_summary(1), "reason": "extra"}),
            "/rows/0/replication_summary/reason",
        ),
    ],
)
def test_the_writer_refuses_a_forbidden_member_naming_that_member_in_a_pointer(
    tmp_path: Path, label: str, row: dict[str, object], pointer: str
) -> None:
    """Each forbidden row member is refused at its own JSON pointer, not at the parent row."""
    with pytest.raises(RecordError) as caught:
        write_validation_results(tmp_path / f"{label}.json", [row])
    assert pointer in str(caught.value)
    assert not (tmp_path / f"{label}.json").exists()


def test_record_document_and_contributor_rows_normalise_tuple_pairs_to_json_arrays(tmp_path: Path) -> None:
    """A contributor's tuple (lower, upper) bound becomes a JSON array, passes the schema and is written as one."""
    row = _test_row(
        reuse_qualification="held_out_years",
        p_value=0.05,
        p_value_bound=(0.001, 0.25),
    )
    document = record_document([row])
    assert document["rows"][0]["p_value_bound"] == [0.001, 0.25]
    assert isinstance(document["rows"][0]["p_value_bound"], list)
    assert isinstance(row["p_value_bound"], tuple)
    validate_record(document)

    path = tmp_path / "validation_results.json"
    write_validation_results(path, [row])
    written = json.loads(path.read_text(encoding="utf-8"))
    assert written["rows"][0]["p_value_bound"] == [0.001, 0.25]

    class Contributor:
        def contribute(
            self, inputs: object, generators: object
        ) -> tuple[tuple[dict[str, object], ...], tuple[object, ...]]:
            return (row,), ("figure",)

    rows, report_items = compose_contributions([Contributor()], "inputs", "generators")
    assert rows[0]["p_value_bound"] == [0.001, 0.25]
    assert isinstance(rows[0]["p_value_bound"], list)
    assert report_items == ("figure",)
