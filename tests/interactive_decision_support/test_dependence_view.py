"""The dependence row's page over a real diagnostics record: its candidates, its figures and the procedure mark.

The record is the one `pre_selection` writes for the dependence-modelling fixtures, and the called selection is the one
`lowest_bic_calibrated` makes from it, so the page reads the two documents their own writers produce. The Monte Carlo
sizes are small and the calibration threshold is zero, so the file runs in seconds.
"""

from __future__ import annotations

import hashlib
import html
import json
import re
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast

import pytest

from multidriver_swg.dependence_modelling import diagnostics, selection_procedure
from multidriver_swg.generator_validation.routes import resolve_routes
from multidriver_swg.interactive_decision_support.figures.vine_gof import vine_gof
from multidriver_swg.interactive_decision_support.views import run_view
from multidriver_swg.run_configuration import FitSetting, seeded_generator
from multidriver_swg.workflow.rule_bodies import RuleContext

FIXTURES = Path(__file__).parents[1] / "dependence_modelling" / "fixtures"
VOCABULARY = json.loads((FIXTURES / "modelled_statistics.json").read_text(encoding="utf-8"))
GRID = (FitSetting("aic", "mle", "tau", False), FitSetting("bic", "mle", "tau", True))
SEED = 7
RECORD_NAME = "dependence_diagnostics.json"


@pytest.fixture(scope="module")
def document(tmp_path_factory: pytest.TempPathFactory) -> Path:
    """The written diagnostics of the fixtures."""
    path = tmp_path_factory.mktemp("diagnostics") / RECORD_NAME
    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(diagnostics, "TAU_SAMPLES", 20)
        patch.setattr(diagnostics, "MARGIN_SAMPLES", 3)
        patch.setattr(diagnostics, "MARGIN_NULL", 2)
        diagnostics.pre_selection(
            FIXTURES / "accepted_marginals.json",
            FIXTURES / "copula_input.json",
            GRID,
            lambda name: seeded_generator(SEED, "dependence_modelling", {"event_class": name})[0],
            vocabulary=VOCABULARY,
            replicates=3,
            routes=resolve_routes({"tau_statistic": "kendall_tau_b"}),
            output=path,
        )
    return path


def _toml(value: object) -> str:
    if isinstance(value, dict):
        return "{" + ", ".join(f"{key} = {_toml(item)}" for key, item in value.items()) + "}"
    return json.dumps(value)


def _called_selection(record: Path, path: Path) -> dict[str, str]:
    """Write the selection the procedure makes from `record` and return the chosen setting key of each class."""
    records = json.loads(record.read_text(encoding="utf-8"))
    accepted = json.loads((FIXTURES / "accepted_marginals.json").read_text(encoding="utf-8"))
    selection = [fit["fit_identifier"] for held in accepted["classes"].values() for fit in held["accepted"].values()]
    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(selection_procedure, "CALIBRATION_REPLICATES", 3)
        patch.setattr(selection_procedure, "CALIBRATION_THRESHOLD", 0.0)
        replacements = selection_procedure.lowest_bic_calibrated(
            records,
            {"selection": selection},
            accepted_marginals=FIXTURES / "accepted_marginals.json",
            copula_input=FIXTURES / "copula_input.json",
            seed=SEED,
            diagnostics_evidence=(RECORD_NAME, hashlib.sha256(record.read_bytes()).hexdigest()),
        )
    lines = []
    for entry in cast("list[dict[str, Any]]", replacements[("dependence",)]):
        lines.append("[[dependence]]")
        lines += [f"{key} = {_toml(value)}" for key, value in entry.items()]
    lines.append("[stamp.inputs]")
    lines.append(f"dependence = {_toml(replacements[('stamp', 'inputs', 'dependence')])}")
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")
    best = {name: min(items, key=lambda item: item["bic"])["key"] for name, items in records.items()}
    return best


def _page(root: Path, inputs: list[Path], outcome: str) -> tuple[Path, dict]:
    directory = root / "ids_dependence_view"
    context = SimpleNamespace(
        rule_name="ids_dependence",
        system="interactive-decision-support",
        inputs=tuple(inputs),
        outputs=(directory,),
        display={"dependence": outcome},
    )
    run_view(cast(RuleContext, context))
    text = (directory / "index.html").read_text("utf-8")
    island = re.search(r'<script type="application/json" id="ids-data">(.*?)</script>', text, re.S)
    assert island is not None
    return directory, json.loads(island.group(1))


def _run_record(root: Path, document: Path) -> Path:
    record = root / RECORD_NAME
    record.write_bytes(document.read_bytes())
    return record


def test_the_page_lists_every_setting_with_its_diagnostics_and_draws_its_pairs(tmp_path: Path, document: Path) -> None:
    record = _run_record(tmp_path, document)
    records = json.loads(record.read_text(encoding="utf-8"))
    directory, data = _page(tmp_path, [record], "interactive")

    expected = [(name, item) for name, items in records.items() for item in items]
    assert [(c["key"], c["identifier"]) for c in data["candidates"]] == [
        ([name], item["key"]) for name, item in expected
    ]
    for candidate, (_, item) in zip(data["candidates"], expected, strict=True):
        metrics = candidate["metrics"]
        assert (metrics["log-likelihood"], metrics["AIC"], metrics["BIC"]) == (
            item["log_likelihood"],
            item["aic"],
            item["bic"],
        )
        assert (metrics["CVM statistic"], metrics["CVM p-value"], metrics["CVM verdict"]) == (
            item["cvm"]["statistic"],
            item["cvm"]["p_value"],
            item["cvm"]["verdict"],
        )
        screened = item["margin_screen"]["results"]
        assert metrics["margin results at or below 0.05"] == (
            sum(result["p_value"] is not None and result["p_value"] <= 0.05 for result in screened)
            if screened
            else None
        )
        for pair in item["pairwise_tau"]["pairs"]:
            name = " ~ ".join(pair["columns"])
            assert metrics[f"tau p-value {name}"] == pair["p_value"]
            assert metrics[f"tau result {name}"] == pair["result"]
        assert metrics["same model settings"] == "; ".join(item["same_model_settings"])

    assert [(u["key"], u["members"]) for u in data["comparison_units"]] == [
        ([name], [item["key"]]) for name, item in expected
    ]
    for unit, (_, item) in zip(data["comparison_units"], expected, strict=True):
        inputs = unit["figure_inputs"]
        svg = html.unescape((directory / inputs["variants"][inputs["default_variant"]]).read_text("utf-8"))
        assert "<image" in svg  # the simulated points are a raster layer
        for pair in item["pairwise_tau"]["pairs"]:
            first, second = pair["columns"]
            assert f"{first} against {second}" in svg
            assert f"observed Kendall's tau {pair['observed_tau']:.2f}" in svg


def test_a_called_procedure_marks_its_setting_of_each_class_when_the_digests_agree(
    tmp_path: Path, document: Path
) -> None:
    record = _run_record(tmp_path, document)
    selection = tmp_path / "selection.toml"
    chosen = _called_selection(record, selection)

    _, data = _page(tmp_path, [record, selection], "called")

    assert data["display"]["outcome"] == "called"
    assert data["display"]["evidence_matches"] is True
    assert data["display"]["chosen"] == [{"key": [name], "identifier": key} for name, key in chosen.items()]
    identifiers = [(c["key"], c["identifier"]) for c in data["candidates"]]
    assert all((entry["key"], entry["identifier"]) in identifiers for entry in data["display"]["chosen"])
    assert [Path(entry["path"]).name for entry in data["evidence"]] == [RECORD_NAME]


def test_a_procedure_result_made_on_other_diagnostics_is_said_to_be(tmp_path: Path, document: Path) -> None:
    record = _run_record(tmp_path, document)
    selection = tmp_path / "selection.toml"
    _called_selection(record, selection)
    record.write_bytes(record.read_bytes() + b"\n")  # the evidence rebuilt since the procedure read it

    _, data = _page(tmp_path, [record, selection], "called")

    assert data["display"]["outcome"] == "called"
    assert data["display"]["evidence_matches"] is False


@pytest.mark.parametrize("outcome", ["elected-not-called", "interactive"])
def test_a_run_with_no_procedure_result_marks_nothing(tmp_path: Path, document: Path, outcome: str) -> None:
    record = _run_record(tmp_path, document)

    _, data = _page(tmp_path, [record], outcome)

    assert data["display"] == {"outcome": outcome, "evidence_matches": None, "chosen": [], "recorded_evidence": []}


def test_a_stub_record_gives_a_page_with_no_candidate_and_no_figure(tmp_path: Path) -> None:
    record = tmp_path / RECORD_NAME
    record.write_bytes(b"")

    directory, data = _page(tmp_path, [record], "interactive")

    assert (data["candidates"], data["comparison_units"]) == ([], [])
    assert not list(directory.glob("figures/*"))


def test_a_panel_plots_the_first_statistic_across_and_the_second_up_for_both_samples() -> None:
    observed = {"peak": [0.1, 0.2], "volume": [0.3, 0.4], "duration": [0.5, 0.6]}
    simulated = {"peak": [0.7, 0.8, 0.9], "volume": [0.15, 0.25, 0.35], "duration": [0.45, 0.55, 0.65]}
    drawn: dict = {}

    vine_gof(observed, simulated, [("volume", "duration", None)], title="rain", record=drawn)

    (panel,) = drawn["panels"]
    assert (panel["xlabel"], panel["ylabel"]) == ("volume", "duration")
    assert panel["title"] == "volume against duration\nobserved Kendall's tau undefined"
    assert panel["observed"] == [0.3, 0.5, 0.4, 0.6]
    assert panel["simulated"] == [0.15, 0.45, 0.25, 0.55, 0.35, 0.65]
